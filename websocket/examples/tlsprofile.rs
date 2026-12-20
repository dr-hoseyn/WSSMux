//! Diagnostic experiment only. Global allocator totals include both Rust endpoints.
mod common;
use common::*;
use rustls::HandshakeKind;
use std::time::Instant;
use wssmux_transport::{tls::*, *};

#[global_allocator]
static COUNTS: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
fn sample() -> (usize, usize) {
    let now = COUNTS.stats();
    (now.allocations + now.reallocations, now.bytes_allocated)
}
fn report(label: &str, count: usize, before: (usize, usize), start: Instant) -> usize {
    let us = start.elapsed().as_micros();
    let (calls, bytes) = sample();
    let calls = calls - before.0;
    println!(
        "PROFILE {label} n={count} us={us} calls={calls} bytes={}",
        bytes - before.1
    );
    calls
}
async fn records(block: usize, g: &Supervisor) -> usize {
    let l = Listener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let mut s = scope(g, 20000);
    let mut t = scope(g, 20000);
    let a = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
    let b = l.accept(&mut s).await.unwrap();
    let peer = tokio::spawn(async move {
        let (mut r, mut w) = server(CERT, KEY, Versions::V13, false)
            .unwrap()
            .accept(b, &mut t)
            .await
            .unwrap()
            .split();
        let mut buf = [0; STEP];
        for _ in 0..9 {
            for _ in 0..64 {
                exact(&mut r, &mut buf, &mut t).await.unwrap();
                assert!(buf.iter().all(|v| *v == 3))
            }
            send(&mut w, b"!", &mut t).await.unwrap()
        }
        assert_eq!(r.read(&mut [0], &mut t).await.unwrap(), 0);
        w.finish(&mut t).await.unwrap()
    });
    let (mut r, mut w) = profile(ROOT, Versions::V13, false)
        .connect(a, "test.local".try_into().unwrap(), &mut s)
        .await
        .unwrap()
        .split();
    let payload = [3; STEP];
    let label = format!("write_{block}");
    let mut before = sample();
    let mut start = Instant::now();
    for i in 0..9 {
        if i == 1 {
            before = sample();
            start = Instant::now()
        }
        for _ in 0..1048576 / block {
            send(&mut w, &payload[..block], &mut s).await.unwrap()
        }
        let mut b = [0];
        exact(&mut r, &mut b, &mut s).await.unwrap();
        assert_eq!(b, [33])
    }
    let calls = report(&label, 8, before, start);
    w.finish(&mut s).await.unwrap();
    peer.await.unwrap();
    calls
}

async fn handshakes(resume: bool, g: &Supervisor) {
    let l = Listener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = l.local_addr().unwrap();
    let mut s = scope(g, 20000);
    let mut t = scope(g, 20000);
    let serv = server(CERT, KEY, Versions::V13, resume).unwrap();
    let client = profile(ROOT, Versions::V13, resume);
    let peer = tokio::spawn(async move {
        for _ in 0..65 {
            let socket = l.accept(&mut t).await.unwrap();
            let (mut r, mut w) = serv.accept(socket, &mut t).await.unwrap().split();
            let mut v = [0; 64];
            exact(&mut r, &mut v, &mut t).await.unwrap();
            send(&mut w, &v, &mut t).await.unwrap();
            assert_eq!(r.read(&mut [0], &mut t).await.unwrap(), 0);
            w.finish(&mut t).await.unwrap()
        }
    });
    let mut before = sample();
    let mut start = Instant::now();
    let mut times = [0u128; 64];
    for i in 0..65 {
        if i == 1 {
            before = sample();
            start = Instant::now()
        }
        let sock = Tcp::connect(addr, &mut s).await.unwrap();
        let tick = Instant::now();
        let tls = client
            .connect(sock, "test.local".try_into().unwrap(), &mut s)
            .await
            .unwrap();
        if i > 0 {
            times[i - 1] = tick.elapsed().as_micros()
        }
        assert_eq!(
            tls.state().handshake_kind(),
            Some(if resume && i > 0 {
                HandshakeKind::Resumed
            } else {
                HandshakeKind::Full
            })
        );
        let (mut r, mut w) = tls.split();
        send(&mut w, &[3; 64], &mut s).await.unwrap();
        let mut v = [0; 64];
        exact(&mut r, &mut v, &mut s).await.unwrap();
        assert_eq!(v, [3; 64]);
        w.finish(&mut s).await.unwrap();
        assert_eq!(r.read(&mut [0], &mut s).await.unwrap(), 0)
    }
    peer.await.unwrap();
    report(if resume { "resumed" } else { "full" }, 64, before, start);
    times.sort_unstable();
    println!(
        "HANDSHAKE resume={resume} median_us={} p95_us={}",
        times[31], times[60]
    )
}
fn main() {
    let cfg = RuntimeConfig::new(2, 1).unwrap();
    runtime(cfg).unwrap().block_on(async {
        let g = Supervisor::new(cfg);
        let big = records(STEP, &g).await;
        let small = records(STEP / 4, &g).await;
        assert!(small > big * 3);
        handshakes(false, &g).await;
        handshakes(true, &g).await
    })
}
