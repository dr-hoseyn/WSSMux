#[path = "../../fixtures/common.rs"]
mod common;
use common::*;
use std::{
    future::{Future, poll_fn},
    io::ErrorKind as K,
    net::SocketAddr,
    pin::pin,
    task::Poll,
    time::Duration,
};
use tokio::{task::JoinSet, time::sleep};
use wssmux_engine::buffer::Budget;
use wssmux_transport::{tls::*, *};
fn cfg() -> RuntimeConfig {
    RuntimeConfig::new(2, 32).unwrap()
}
fn addr() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
#[cfg(target_os = "linux")]
#[test]
fn saturated_local_accept_queue_expires_connect() {
    runtime(cfg()).unwrap().block_on(async {
        let sock = tokio::net::TcpSocket::new_v4().unwrap();
        sock.bind(addr()).unwrap();
        let l = sock.listen(1).unwrap();
        let target = l.local_addr().unwrap();
        let g = group();
        let mut held = Vec::new();
        for _ in 0..8 {
            match Tcp::connect(target, &mut scope(&g, 100)).await {
                Ok(c) => held.push(c),
                Err(e) => {
                    assert_eq!(e.kind(), K::TimedOut);
                    assert!(!held.is_empty());
                    let mut s = scope(&g, 2000);
                    let mut job = pin!(Tcp::connect(target, &mut s));
                    pending_once(job.as_mut()).await;
                    g.request_stop();
                    assert_eq!(job.await.err().unwrap().kind(), K::Interrupted);
                    println!("timed out and cancelled with {} peers queued", held.len());
                    return;
                }
            }
        }
        panic!("listener never backpressured")
    })
}
fn group() -> Supervisor {
    Supervisor::new(cfg())
}
async fn pair() -> (Tcp, Tcp) {
    let l = Listener::bind(addr()).await.unwrap();
    let g = group();
    let mut s = scope(&g, 2000);
    let a = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
    let b = l.accept(&mut s).await.unwrap();
    assert_eq!(a.peer_addr().unwrap(), b.local_addr().unwrap());
    (a, b)
}
async fn handshake(client: &Client, server: &Server) -> (Tls, Tls) {
    let (a, b) = pair().await;
    let g = group();
    let mut s = scope(&g, 3000);
    let accept = server.clone();
    let mut other = scope(&g, 3000);
    let task = tokio::spawn(async move { accept.accept(b, &mut other).await.unwrap() });
    let c = client
        .connect(a, "test.local".try_into().unwrap(), &mut s)
        .await
        .unwrap();
    (c, task.await.unwrap())
}
async fn pending_once<F: Future>(mut f: std::pin::Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(f.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await
}
#[test]
fn connect_and_accept_deadlines_refusal_recovery() {
    // Drive readiness on the polling thread so a second worker cannot publish
    // loopback writability between registration and our first cancellation.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let l = Listener::bind(addr()).await.unwrap();
        let dest = l.local_addr().unwrap();
        let g = group();
        assert_eq!(
            l.accept(&mut scope(&g, 15)).await.err().unwrap().kind(),
            K::TimedOut
        );
        assert_eq!(
            Tcp::connect(dest, &mut scope(&g, 0))
                .await
                .err()
                .unwrap()
                .kind(),
            K::TimedOut
        );
        let mut s = scope(&g, 2000);
        {
            let mut f = pin!(Tcp::connect(dest, &mut s));
            pending_once(f.as_mut()).await;
            g.request_stop();
            assert_eq!(f.await.err().unwrap().kind(), K::Interrupted);
        }
        assert_eq!(l.accept(&mut s).await.err().unwrap().kind(), K::Interrupted);
        drop(l);
        let h = group();
        let e = Tcp::connect(dest, &mut scope(&h, 4000))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(e.kind(), K::ConnectionRefused | K::ConnectionReset),
            "{e:?}"
        );
        let _ = pair().await;
    })
}
#[test]
fn handshake_timeouts_and_cancel_close_socket() {
    runtime(cfg()).unwrap().block_on(async {
        for initiate in [true, false] {
            for cancel in [true, false] {
                let (a, b) = pair().await;
                let g = group();
                let mut s = scope(&g, if cancel { 3000 } else { 25 });
                let job = async {
                    if initiate {
                        profile(ROOT, Versions::Both, false)
                            .connect(a, "test.local".try_into().unwrap(), &mut s)
                            .await
                    } else {
                        server(CERT, KEY, Versions::Both, false)
                            .unwrap()
                            .accept(a, &mut s)
                            .await
                    }
                };
                let mut job = pin!(job);
                if cancel {
                    pending_once(job.as_mut()).await;
                    g.request_stop()
                }
                assert_eq!(
                    job.await.err().unwrap().kind(),
                    if cancel { K::Interrupted } else { K::TimedOut }
                );
                let (mut r, _w) = b.split();
                let other = group();
                let mut wait = scope(&other, 2000);
                loop {
                    match r.read(&mut [0; 4096], &mut wait).await {
                        Ok(0) => break,
                        Ok(_) => (),
                        Err(e) if e.kind() == K::ConnectionReset => break,
                        Err(e) => panic!("{e}"),
                    }
                }
            }
        }
    })
}
#[test]
fn certificate_rotation_resumption_and_context() {
    runtime(cfg()).unwrap().block_on(async {
        assert!(Client::new(rustls::RootCertStore::empty(), Versions::Both, false).is_err());
        let renewed = include_bytes!("../../fixtures/pki/renewed.der");
        let key = include_bytes!("../../fixtures/pki/renewed-key.der");
        for v in [Versions::V12, Versions::V13] {
            let client = profile(ROOT, v, true);
            let mut active = server(CERT, KEY, v, true).unwrap();
            let g = group();
            let mut s = scope(&g, 3000);
            let bad = server(renewed, KEY, v, true);
            assert!(bad.is_err());
            for i in 0..3 {
                if i == 2 {
                    active = server(renewed, key, v, true).unwrap()
                }
                let (c, b) = handshake(&client, &active).await;
                assert_eq!(
                    c.state().handshake_kind() == Some(rustls::HandshakeKind::Resumed),
                    i == 1
                );
                assert_eq!(
                    c.state().peer_certificates().unwrap()[0].as_ref(),
                    if i == 2 { renewed } else { CERT }
                );
                assert_eq!(b.received_sni(), Some("test.local"));
                assert_eq!(c.state().alpn_protocol(), Some(&b"http/1.1"[..]));
                let k = c.export(None).unwrap();
                assert!(k == b.export(None).unwrap());
                assert_eq!(
                    k == c.export(Some(b"")).unwrap(),
                    matches!(v, Versions::V13)
                );
                let (mut r, mut w) = c.split();
                let (mut rr, mut ww) = b.split();
                send(&mut ww, b"x", &mut s).await.unwrap();
                exact(&mut r, &mut [0], &mut s).await.unwrap();
                w.finish(&mut s).await.unwrap();
                assert_eq!(rr.read(&mut [0], &mut s).await.unwrap(), 0);
                ww.finish(&mut s).await.unwrap();
                assert_eq!(r.read(&mut [0], &mut s).await.unwrap(), 0);
                println!(
                    "resumption tls13={} round={} resumed={}",
                    matches!(v, Versions::V13),
                    i,
                    i == 1
                );
            }
        }
    })
}
#[test]
fn stalled_output_allows_reverse_progress_cancel_and_shutdown() {
    runtime(cfg()).unwrap().block_on(async {
        for secure in [false, true] {
            let ((mut r, mut w), (mut rr, mut ww)) = if secure {
                let (c, b) = handshake(
                    &profile(ROOT, Versions::Both, false),
                    &server(CERT, KEY, Versions::Both, false).unwrap(),
                )
                .await;
                (c.split(), b.split())
            } else {
                let (c, b) = pair().await;
                (c.split(), b.split())
            };
            let g = group();
            let mut s = scope(&g, 6000);
            assert_eq!(
                r.read(&mut [0], &mut scope(&g, 15))
                    .await
                    .unwrap_err()
                    .kind(),
                K::TimedOut
            );
            let cancel = group();
            let mut cs = scope(&cancel, 3000);
            let mut one = [0];
            {
                let mut f = pin!(r.read(&mut one, &mut cs));
                pending_once(f.as_mut()).await;
                cancel.request_stop();
                assert_eq!(f.await.unwrap_err().kind(), K::Interrupted);
            }
            let buf = [35; STEP + 5];
            let mut total = 0usize;
            let stop = group();
            let mut busy = scope(&stop, 5000);
            loop {
                let mut op = pin!(w.write(&buf, &mut busy));
                let now = poll_fn(|cx| Poll::Ready(op.as_mut().poll(cx))).await;
                if let Poll::Ready(result) = now {
                    let n = result.unwrap();
                    assert!((1..=STEP).contains(&n));
                    total += n;
                    assert!(total < 128 << 20);
                    continue;
                }
                send(&mut ww, b"R", &mut s).await.unwrap();
                exact(&mut r, &mut one, &mut s).await.unwrap();
                assert_eq!(one, *b"R");
                stop.request_stop();
                assert_eq!(op.await.unwrap_err().kind(), K::Interrupted);
                break;
            }
            let mut stall = scope(&g, 80);
            loop {
                match w.write(&buf, &mut stall).await {
                    Ok(n) => {
                        total += n;
                        assert!(total < 128 << 20)
                    }
                    Err(e) => {
                        assert_eq!(e.kind(), K::TimedOut);
                        break;
                    }
                }
            }
            let reader = tokio::spawn(async move {
                let mut data = [0; STEP];
                let mut received = 0;
                let h = group();
                let mut d = scope(&h, 6000);
                loop {
                    let n = rr.read(&mut data, &mut d).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    assert!(data[..n].iter().all(|x| *x == 35));
                    received += n
                }
                ww.finish(&mut d).await.unwrap();
                received
            });
            w.finish(&mut s).await.unwrap();
            w.finish(&mut s).await.unwrap();
            assert_eq!(
                w.write(b"x", &mut s).await.unwrap_err().kind(),
                K::BrokenPipe
            );
            assert_eq!(reader.await.unwrap(), total);
            assert_eq!(r.read(&mut one, &mut s).await.unwrap(), 0);
            println!("tls={secure} stalled, cancelled and drained {total} bytes");
        }
    })
}
fn fds() -> Option<usize> {
    std::fs::read_dir("/proc/self/fd").ok().map(|d| d.count())
}
#[test]
fn concurrent_churn_releases_leases_and_tasks() {
    runtime(cfg()).unwrap().block_on(async {
        let g = group();
        let budget = Budget::new(16 * 4096).unwrap();
        let server = server(CERT, KEY, Versions::Both, false).unwrap();
        let client = profile(ROOT, Versions::Both, false);
        let before = fds();
        for tls in [false, true] {
            let l = Listener::bind(addr()).await.unwrap();
            let dest = l.local_addr().unwrap();
            for _ in 0..if tls { 8 } else { 32 } {
                let mut jobs = JoinSet::new();
                for _ in 0..16 {
                    let c = client.clone();
                    let b = budget.clone();
                    let mut s = scope(&g, 10000);
                    jobs.spawn(async move {
                        let mut lease = b.buffer(4096).await.unwrap();
                        lease.writable().fill(42);
                        let a = Tcp::connect(dest, &mut s).await.unwrap();
                        let (mut r, mut w) = if tls {
                            c.connect(a, "test.local".try_into().unwrap(), &mut s)
                                .await
                                .unwrap()
                                .split()
                        } else {
                            a.split()
                        };
                        send(&mut w, lease.writable(), &mut s).await.unwrap();
                        w.finish(&mut s).await.unwrap();
                        lease.writable().fill(0);
                        exact(&mut r, lease.writable(), &mut s).await.unwrap();
                        assert!(lease.writable().iter().all(|v| *v == 42));
                        assert_eq!(r.read(&mut [0], &mut s).await.unwrap(), 0);
                    });
                }
                for _ in 0..16 {
                    let mut s = scope(&g, 10000);
                    let b = l.accept(&mut s).await.unwrap();
                    let profile = server.clone();
                    jobs.spawn(async move {
                        let (mut r, mut w) = if tls {
                            profile.accept(b, &mut s).await.unwrap().split()
                        } else {
                            b.split()
                        };
                        let mut data = [0; 4096];
                        exact(&mut r, &mut data, &mut s).await.unwrap();
                        assert_eq!(r.read(&mut [0], &mut s).await.unwrap(), 0);
                        send(&mut w, &data, &mut s).await.unwrap();
                        w.finish(&mut s).await.unwrap();
                    });
                }
                while let Some(j) = jobs.join_next().await {
                    j.unwrap()
                }
                assert!(jobs.is_empty());
                assert_eq!(budget.used(), 0);
            }
            drop(l);
            sleep(Duration::from_millis(25)).await;
            let after = fds();
            println!(
                "churn tls={tls} before={before:?} after={after:?} tracked=0 bytes={}",
                budget.used()
            );
            if let (Some(a), Some(b)) = (before, after) {
                assert!(b <= a)
            }
        }
    })
}
