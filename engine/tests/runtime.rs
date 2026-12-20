use std::{
    future::{pending, ready},
    time::Duration,
};
#[test]
fn retry_uses_one_absolute_clock_budget() {
    build(RuntimeConfig::new(1, 1).unwrap())
        .unwrap()
        .block_on(async {
            assert!(Deadline::after(Duration::MAX).is_none());
            let outer = Deadline::after(Duration::from_secs(30)).unwrap();
            assert!(outer.capped(Duration::ZERO).remaining().is_zero());
            assert!(!outer.remaining().is_zero());
            let deadline = Deadline::after(Duration::from_millis(5)).unwrap();
            assert!(deadline.run(pending::<()>()).await.is_err());
            assert_eq!(deadline.remaining(), Duration::ZERO);
            assert!(
                deadline
                    .capped(Duration::from_secs(1))
                    .remaining()
                    .is_zero()
            );
            assert!(deadline.capped(Duration::MAX).remaining().is_zero());
            assert!(deadline.run(pending::<()>()).await.is_err());
        });
}
use wssmux_engine::{buffer::Budget, config::RuntimeConfig, protocol::Error, runtime::*};

#[test]
fn explicit_setup_and_no_detached_spawn() {
    for (workers, tasks) in [(0, 2), (257, 1), (1, 0), (1, usize::MAX)] {
        assert!(RuntimeConfig::new(workers, tasks).is_err());
    }
    let cfg = RuntimeConfig::new(2, 1).unwrap();
    let mut g = Supervisor::new(cfg);
    assert_eq!(g.spawn(|_| async { Ok(()) }), Err(Admission::NoRuntime));
    let token = g.token();
    drop(g);
    assert!(token.requested());
}
#[test]
fn cooperative_stop_seals_new_work_and_is_sticky() {
    let cfg = RuntimeConfig::new(2, 2).unwrap();
    let rt = build(cfg).unwrap();
    assert_eq!(rt.metrics().num_workers(), 2);
    rt.block_on(async {
        let mut g = Supervisor::new(cfg);
        for _ in 0..2 {
            g.spawn(|mut stop| async move { stop.until(pending::<()>()).await })
                .unwrap()
        }
        assert_eq!(g.spawn(|_| async { Ok(()) }), Err(Admission::Full));
        g.request_stop();
        g.request_stop();
        assert!(matches!(
            g.token().until(ready(7)).await,
            Err(Fault::Cancelled)
        ));
        assert_eq!(g.spawn(|_| async { Ok(()) }), Err(Admission::Stopping));
        let end = g.shutdown(Duration::from_secs(2)).await;
        assert_eq!((end.cancelled, end.aborted, end.failures.len()), (2, 0, 0));
    });
}
#[test]
fn errors_cancel_siblings_and_preserve_cause() {
    let cfg = RuntimeConfig::new(1, 2).unwrap();
    build(cfg).unwrap().block_on(async {
        let mut g = Supervisor::new(cfg);
        g.spawn(|mut stop| async move {
            stop.cancelled().await;
            Ok(())
        })
        .unwrap();
        g.spawn(|_| async { Err(Error::Credit.into()) }).unwrap();
        assert!(matches!(
            g.join_next().await,
            Some(Err(Fault::Protocol(Error::Credit)))
        ));
        assert!(g.token().requested());
        assert_eq!(g.shutdown(Duration::from_secs(2)).await.completed, 1);
    });
}
#[test]
fn grace_expiry_joins_and_releases_captured_resources() {
    let cfg = RuntimeConfig::new(1, 1).unwrap();
    build(cfg).unwrap().block_on(async {
        let budget = Budget::new(64).unwrap();
        let mut g = Supervisor::new(cfg);
        let held = budget.try_buffer(64).unwrap();
        g.spawn(|_| async move {
            let _held = held;
            pending().await
        })
        .unwrap();
        let end = g.shutdown(Duration::from_millis(5)).await;
        assert_eq!(end.aborted, 1);
        assert!(end.failures.is_empty());
        assert_eq!(budget.used(), 0);
    });
}
#[test]
fn panic_is_a_join_error_and_returned_work_is_bounded() {
    let cfg = RuntimeConfig::new(1, 1).unwrap();
    build(cfg).unwrap().block_on(async {
        let mut g = Supervisor::new(cfg);
        for _ in 0..128 {
            g.spawn(|_| async { Ok(()) }).unwrap();
            assert_eq!(g.tracked(), 1);
            g.join_next().await.unwrap().unwrap();
        }
        g.spawn(|_| async { panic!("intentional panic in isolated child") })
            .unwrap();
        let report = g.shutdown(Duration::from_secs(2)).await;
        assert!(matches!(report.failures.as_slice(),[Fault::Task(e)] if e.is_panic()));
    });
}
