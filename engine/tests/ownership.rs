use std::{
    future::Future,
    task::{Context, Waker},
};
use wssmux_engine::{
    buffer::{Budget, Payload, ReserveError},
    channel::{Blocked, Write, channel},
    config::{RuntimeConfig, SessionLimits},
    io::{PendingWrite, read_once},
    protocol::{Role, Version},
    runtime::{Fault, Supervisor, build},
    session::{CarrierId, Session},
};
fn pending<F: Future>(f: std::pin::Pin<&mut F>) {
    assert!(f.poll(&mut Context::from_waker(Waker::noop())).is_pending());
}
fn filled(b: &Budget, n: usize) -> Payload {
    let mut buf = b.try_buffer(n).unwrap();
    for (i, p) in buf.writable().iter_mut().enumerate() {
        *p = i as u8
    }
    buf.freeze(n).unwrap()
}
fn write(b: &Budget, n: usize) -> Write {
    let mut session = Session::ordinary(
        CarrierId(1.try_into().unwrap()),
        Role::Server,
        Version::V2,
        SessionLimits::new(1, 1, 16, 16, 8).unwrap(),
    )
    .unwrap();
    Write {
        key: session.open().unwrap(),
        data: filled(b, n),
    }
}
#[test]
fn rejects_zero_and_overflow() {
    assert!(Budget::new(0).is_err());
    assert!(Budget::new(usize::MAX).is_err());
    assert!(channel(0, 2).is_err());
    assert!(channel(2, 0).is_err());
    assert!(channel(usize::MAX, 1).is_err());
    for (frame, recv, stream) in [
        (0, 1, 1),
        (65536, 1, 1),
        (1, 1, 2),
        (1, 0, 0),
        (1, u32::MAX, 1),
    ] {
        assert!(SessionLimits::new(1, 1, frame, recv, stream).is_err());
    }
    let m = Budget::new(8).unwrap();
    assert!(matches!(m.try_buffer(9), Err(ReserveError::InvalidSize)));
    assert!(m.try_buffer(8).unwrap().freeze(9).is_err());
    assert_eq!(m.used(), 0);
}
#[test]
fn clones_and_nested_ranges_cannot_evade_charge() {
    let b = Budget::new(4096).unwrap();
    let p = filled(&b, 4096);
    let s = p.slice(5..50).unwrap().slice(1..3).unwrap();
    assert_eq!(s.as_ref(), &[6, 7]);
    assert!(s.slice(0..usize::MAX).is_none());
    assert!(p.try_reuse().is_err());
    assert_eq!(b.used(), 4096);
    assert!(matches!(b.try_buffer(1), Err(ReserveError::Pressure)));
    let mut reused = s.try_reuse().unwrap();
    assert!(reused.writable().iter().all(|v| *v == 0));
    let partial = reused.freeze(2).unwrap();
    assert_eq!(partial.charged(), 4096);
    assert_eq!(partial.as_ref().len(), 2);
    std::thread::spawn(move || drop(partial)).join().unwrap();
    assert_eq!(b.used(), 0);
}
#[test]
fn bounded_admission_cancellation_and_drain() {
    let cfg = RuntimeConfig::new(1, 2).unwrap();
    build(cfg).unwrap().block_on(async {
        let b = Budget::new(32).unwrap();
        let (tx, mut rx) = channel(2, 5).unwrap();
        assert!(matches!(tx.try_send(write(&b,6)),Err(e) if e.0==Blocked::TooLarge));
        tx.try_send(write(&b, 4)).unwrap();
        let e = tx.try_send(write(&b, 2)).unwrap_err();
        assert_eq!(e.0, Blocked::Full);
        let mut send = Box::pin(tx.send(e.1));
        pending(send.as_mut());
        assert_eq!((tx.queued_items(), b.used()), (2, 6));
        drop(send);
        assert_eq!((tx.queued_items(), tx.queued_bytes(), b.used()), (1, 4, 4));
        tx.try_send(write(&b, 1)).unwrap();
        let first = rx.recv().await.unwrap();
        assert_eq!((b.used(), tx.queued_bytes()), (5, 1));
        drop(first);
        rx.close();
        assert!(matches!(tx.send(write(&b,1)).await,Err(e) if e.0==Blocked::Closed));
        assert_eq!(rx.recv().await.unwrap().data.as_ref(), &[0]);
        assert!(rx.recv().await.is_none());
        assert_eq!(b.used(), 0);
    });
}
#[test]
fn item_limit_and_waiter_release_on_drop() {
    build(RuntimeConfig::new(1, 1).unwrap())
        .unwrap()
        .block_on(async {
            let b = Budget::new(12).unwrap();
            let (tx, rx) = channel(1, 10).unwrap();
            tx.try_send(write(&b, 1)).unwrap();
            assert_eq!(tx.try_send(write(&b, 1)).unwrap_err().0, Blocked::Full);
            let mut waiting = Box::pin(tx.send(write(&b, 4)));
            pending(waiting.as_mut());
            drop(rx);
            assert_eq!(waiting.await.unwrap_err().0, Blocked::Closed);
            assert_eq!(b.used(), 0);
            let (tx, rx) = channel(2, 1).unwrap();
            tx.try_send(write(&b, 1)).unwrap();
            let mut waiting = Box::pin(tx.send(write(&b, 1)));
            pending(waiting.as_mut());
            drop(rx);
            assert_eq!(waiting.await.unwrap_err().0, Blocked::Closed);
            assert_eq!(b.used(), 0);
        });
}
#[test]
fn budget_wait_cancels_without_leaking_permits() {
    let b = Budget::new(8).unwrap();
    let held = b.try_buffer(6).unwrap();
    let mut waiter = Box::pin(b.buffer(8));
    pending(waiter.as_mut());
    drop(waiter);
    assert_eq!(b.used(), 6);
    drop(held);
    assert_eq!(b.used(), 0);
}
#[test]
fn blocked_write_preserves_progress_and_reverse_read() {
    let cfg = RuntimeConfig::new(1, 1).unwrap();
    build(cfg).unwrap().block_on(async {
        use tokio::io::{AsyncWriteExt, duplex};
        let (mut a, mut b) = duplex(3);
        let budget = Budget::new(16).unwrap();
        let mut progress = PendingWrite::new(filled(&budget, 6));
        assert_eq!(progress.advance(&mut a).await.unwrap(), 3);
        let mut stalled = Box::pin(progress.advance(&mut a));
        pending(stalled.as_mut());
        drop(stalled);
        assert_eq!(progress.committed(), 3);
        let mut scratch = budget.try_buffer(3).unwrap();
        b.write_all(b"ack").await.unwrap();
        assert_eq!(read_once(&mut a, &mut scratch).await.unwrap(), 3);
        assert_eq!(scratch.writable(), b"ack");
        assert_eq!(read_once(&mut b, &mut scratch).await.unwrap(), 3);
        assert_eq!(scratch.writable(), &[0, 1, 2]);
        assert_eq!(progress.advance(&mut a).await.unwrap(), 3);
        assert_eq!(progress.advance(&mut a).await.unwrap(), 0);
        assert_eq!(read_once(&mut b, &mut scratch).await.unwrap(), 3);
        assert_eq!(scratch.writable(), &[3, 4, 5]);
        a.shutdown().await.unwrap();
        assert_eq!(read_once(&mut b, &mut scratch).await.unwrap(), 0);
    });
}
#[test]
fn cancellation_releases_blocked_queue_item() {
    let cfg = RuntimeConfig::new(1, 2).unwrap();
    build(cfg).unwrap().block_on(async {
        let b = Budget::new(8).unwrap();
        let (tx, rx) = channel(2, 4).unwrap();
        tx.try_send(write(&b, 4)).unwrap();
        let supervisor = Supervisor::new(cfg);
        let mut stop = supervisor.token();
        let mut wait = Box::pin(stop.until(tx.send(write(&b, 4))));
        pending(wait.as_mut());
        supervisor.request_stop();
        assert!(matches!(wait.await, Err(Fault::Cancelled)));
        assert_eq!(b.used(), 4);
        drop(rx);
        assert_eq!(b.used(), 0);
    });
}
