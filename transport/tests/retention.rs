//! Run in a separate test process. Instrumentation is never linked into the library.
#[path = "../../fixtures/common.rs"]
mod common;
use common::*;
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};
use std::alloc::System;
use wssmux_transport::{tls::*, *};
#[global_allocator]
static COUNTS: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

#[test]
fn drained_tls_allocations_plateau() {
    let cfg = RuntimeConfig::new(2, 2).unwrap();
    let rt = runtime(cfg).unwrap();
    rt.block_on(async {
        let l = Listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let g = Supervisor::new(cfg);
        let mut s = scope(&g, 30000);
        let a = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
        let b = l.accept(&mut s).await.unwrap();
        let mut other = scope(&g, 30000);
        let job = tokio::spawn(async move {
            let (mut r, mut w) = server(CERT, KEY, Versions::V13, false)
                .unwrap()
                .accept(b, &mut other)
                .await
                .unwrap()
                .split();
            let mut scratch = [0; STEP];
            for _ in 0..5 {
                for _ in 0..512 {
                    exact(&mut r, &mut scratch, &mut other).await.unwrap();
                    assert!(scratch.iter().all(|v| *v == 9))
                }
                send(&mut w, b"!", &mut other).await.unwrap()
            }
            assert_eq!(r.read(&mut [0], &mut other).await.unwrap(), 0);
            w.finish(&mut other).await.unwrap();
        });
        let (mut r, mut w) = profile(ROOT, Versions::V13, false)
            .connect(a, "test.local".try_into().unwrap(), &mut s)
            .await
            .unwrap()
            .split();
        let payload = [9; STEP];
        let mut base = None;
        for round in 0..5 {
            for _ in 0..512 {
                send(&mut w, &payload, &mut s).await.unwrap()
            }
            let mut ack = [0];
            exact(&mut r, &mut ack, &mut s).await.unwrap();
            assert_eq!(ack[0], b'!');
            let now = COUNTS.stats();
            let first = base.get_or_insert(now);
            let delta = now - *first;
            let retained = delta.bytes_allocated as i64 - delta.bytes_deallocated as i64;
            println!(
                "post-warmup MiB={} allocated={} released={} delta={}",
                round * 8,
                delta.bytes_allocated,
                delta.bytes_deallocated,
                retained
            );
            assert!(retained.abs() <= 256 * 1024, "unexplained retained storage");
        }
        w.finish(&mut s).await.unwrap();
        assert_eq!(r.read(&mut [0], &mut s).await.unwrap(), 0);
        job.await.unwrap();
    });
}
