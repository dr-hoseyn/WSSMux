use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::{Instant, sleep, timeout};
use wssmux_smux::*;
use wssmux_transport::{tls::Versions, *};
use wssmux_websocket::{self as ws, Kind, Link, Options, Socket};
#[allow(dead_code)]
#[path = "../../fixtures/common.rs"]
mod keys;
use keys::*;
const SEC: Duration = Duration::from_secs(3);
fn runtime_config() -> RuntimeConfig {
    RuntimeConfig::new(2, 8).unwrap()
}
fn run(f: impl Future<Output = ()>) {
    runtime(runtime_config())
        .unwrap()
        .block_on(async { timeout(Duration::from_secs(30), f).await.unwrap() })
}
fn config() -> Config {
    let mut c = Config::new(Version::V2, true);
    c.keepalive = None;
    c
}
async fn links(cfg: Config) -> (ws::Upgraded, ws::Upgraded) {
    negotiated_links(cfg, false, false).await
}
async fn negotiated_links(cfg: Config, offer: bool, accept: bool) -> (ws::Upgraded, ws::Upgraded) {
    let l = Listener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let g = Supervisor::new(runtime_config());
    let mut s = scope(&g, 5000);
    let mut t = scope(&g, 5000);
    let a = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
    let b = l.accept(&mut t).await.unwrap();
    let opt = Options {
        version: Some(cfg.version),
        ..Options::default()
    };
    let task = tokio::spawn(async move {
        let link = if cfg.secure {
            Link::secure(
                server(CERT, KEY, Versions::V13, false)
                    .unwrap()
                    .accept(b, &mut t)
                    .await
                    .unwrap(),
                true,
            )
            .unwrap()
        } else {
            Link::plain(b)
        };
        ws::accept(
            link,
            "fixture",
            Options {
                data_heartbeat_4s: accept,
                stream_reset: accept,
                stripe: accept,
                ..opt
            },
            &mut t,
        )
        .await
        .unwrap()
        .admit(true, &mut t)
        .await
        .unwrap()
    });
    let link = if cfg.secure {
        Link::secure(
            profile(ROOT, Versions::V13, false)
                .connect(a, "test.local".try_into().unwrap(), &mut s)
                .await
                .unwrap(),
            true,
        )
        .unwrap()
    } else {
        Link::plain(a)
    };
    let client = ws::connect(
        link,
        "test.local",
        "/tunnel/x",
        "fixture",
        Options {
            data_heartbeat_4s: offer,
            stream_reset: offer,
            stripe: offer,
            ..opt
        },
        &mut s,
    )
    .await
    .unwrap();
    (client, task.await.unwrap())
}
async fn pair(cfg: Config) -> (Session, Session) {
    let (a, b) = links(cfg).await;
    (
        Session::start(a, Role::Client, cfg).unwrap(),
        Session::start(b, Role::Server, cfg).unwrap(),
    )
}
async fn raw(cfg: Config) -> (Socket, Session) {
    let (a, b) = links(cfg).await;
    (
        a.framed().unwrap(),
        Session::start(b, Role::Server, cfg).unwrap(),
    )
}
async fn until(test: impl Fn() -> bool) {
    timeout(SEC, async {
        while !test() {
            sleep(Duration::from_millis(1)).await
        }
    })
    .await
    .unwrap()
}
async fn clean(a: &Session, b: &Session) {
    until(|| a.status().active == 0 && b.status().active == 0).await;
    for s in [a, b] {
        let x = s.status();
        assert_eq!(
            (x.buffered, x.ready, x.pending_accept, x.payloads, x.error),
            (0, 0, 0, 0, None)
        );
    }
    // Observe both peers while the shared carrier is still live.
    for s in [a, b] {
        s.shutdown().await.unwrap()
    }
}
#[test]
fn outbound_progress_without_load_tracking() {
    run(async {
        let (a, b) = pair(config()).await;
        let tx = a.open().await.unwrap();
        let rx = b.accept().await.unwrap();
        tx.write_relay(b"upload").await.unwrap();
        assert_eq!(a.progress(), 6);
        let mut data = [0; 6];
        assert_eq!(rx.read(&mut data).await.unwrap(), 6);
        assert_eq!(&data, b"upload");
        assert_eq!(b.progress(), 6);
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap();
    })
}

#[test]
fn managed_session_waits_for_driver_sync() {
    run(async {
        let (send, recv) = tokio::sync::oneshot::channel();
        let session = Session::start_managed(Role::Client, config(), true, false, |port| {
            send.send(port.recovering.clone()).unwrap();
            async move {
                let _port = port;
                std::future::pending::<()>().await
            }
        })
        .unwrap();
        let pending = recv.await.unwrap();
        assert!(session.recovering());
        assert!(session.deprioritized());
        pending.store(false, std::sync::atomic::Ordering::Relaxed);
        assert!(!session.recovering());
        session.shutdown().await.unwrap();
    })
}

#[test]
fn pending_fin_survives_recovery_but_still_has_a_deadline() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            for (recovering, complete) in [(false, false), (true, true), (true, false)] {
                let (send, recv) = tokio::sync::oneshot::channel();
                let session = Session::start_managed(Role::Client, config(), true, false, |port| {
                    assert!(send.send(port).is_ok());
                    std::future::pending()
                })
                .unwrap();
                let mut port = recv.await.unwrap();
                let set_recovering = |value| {
                    port.recovering
                        .store(value, std::sync::atomic::Ordering::Release);
                };
                set_recovering(false);
                let stream = session.open_for_write().unwrap();
                let mut fin = std::pin::pin!(stream.close_write());
                assert!(timeout(Duration::from_secs(5), &mut fin).await.is_err());
                assert!(port.outbound.try_batch().unwrap());
                set_recovering(recovering);
                if complete {
                    assert!(timeout(Duration::from_secs(26), &mut fin).await.is_err());
                    set_recovering(false);
                    while port.outbound.try_batch().unwrap() {
                        port.outbound.complete().unwrap();
                    }
                    fin.await.unwrap();
                } else {
                    let remaining = if recovering { 56 } else { 26 };
                    assert_eq!(
                        timeout(Duration::from_secs(remaining), fin).await.unwrap(),
                        Err(Error::Timeout)
                    );
                }
                // The managed reader waits for the driver's inbound sender to close.
                drop(port);
                session.shutdown().await.unwrap();
            }
        })
}

#[test]
fn frame_alignment_and_limits() {
    for (n, result) in [
        (16384, 16368),
        (32768, 32752),
        (32769, 32769),
        (65536, 65520),
        (1, 1),
    ] {
        assert_eq!(Config::frame_size(n, true), Ok(result))
    }
    assert!(Config::frame_size(65536, false).is_err());
    assert!(Config::frame_size(0, true).is_err())
}
#[test]
fn reverse_open_and_both_fin_before_drain() {
    run(async {
        let (a, b) = pair(config()).await;
        let x = b.open().await.unwrap();
        let y = a.accept().await.unwrap();
        assert_eq!(x.id(), 2);
        x.write_all(b"abcdef").await.unwrap();
        x.close_write().await.unwrap();
        assert!(x.write_all(b"after").await.is_err());
        y.write_all(b"z").await.unwrap();
        y.close_write().await.unwrap();
        until(|| b.status().buffered == 1 && a.status().buffered == 6).await;
        for (st, data) in [(&x, &b"z"[..]), (&y, b"abcdef")] {
            for byte in data {
                let mut out = [0];
                assert_eq!(st.read(&mut out).await, Ok(1));
                assert_eq!(*byte, out[0])
            }
            assert_eq!(st.read(&mut [0]).await, Ok(0))
        }
        clean(&a, &b).await
    })
}
#[test]
fn backlog_isolation_tracks_half_capacity_with_default_start() {
    run(async {
        let mut cfg = config();
        cfg.receive = 8;
        cfg.stream = 8;
        cfg.isolate_backlog = true;
        let (a, b) = pair(cfg).await;
        let x = a.open().await.unwrap();
        let y = b.accept().await.unwrap();
        x.write_all(&[1, 2, 3]).await.unwrap();
        until(|| b.status().buffered == 3).await;
        assert!(!b.deprioritized());
        x.write_all(&[4]).await.unwrap();
        until(|| b.status().buffered == 4).await;
        assert!(b.deprioritized());
        assert_eq!(y.read(&mut [0]).await, Ok(1));
        assert!(!b.deprioritized());
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap()
    })
}
#[test]
fn secure_full_bucket_control_discard_and_wakeup() {
    run(async {
        let mut cfg = config();
        cfg.stream = 1;
        cfg.receive = 1;
        cfg.keepalive = Some((Duration::from_millis(80), Duration::from_secs(2)));
        let (mut x, y) = raw(cfg).await;
        let g = Supervisor::new(runtime_config());
        let mut t = scope(&g, 3000);
        let mut bytes = vec![2, 0, 0, 0, 3, 0, 0, 0, 2, 2, 255, 255, 3, 0, 0, 0];
        bytes.resize(bytes.len() + 65535, 77);
        bytes.extend_from_slice(&[
            2, 2, 1, 0, 100, 0, 0, 0, 55, 2, 0, 0, 0, 5, 0, 0, 0, 2, 2, 1, 0, 5, 0, 0, 0, 1,
        ]);
        x.writer
            .send(Kind::Binary, true, &bytes, &mut t)
            .await
            .unwrap();
        let first = y.accept().await.unwrap();
        let second = y.accept().await.unwrap();
        until(|| y.status().blocked).await;
        until(|| y.deprioritized()).await;
        assert_eq!(y.status().buffered, 65535);
        first.reset();
        let mut b = [0];
        assert_eq!(second.read(&mut b).await, Ok(1));
        assert_eq!(b, [1]);
        assert_eq!(y.status().buffered, 0);
        until(|| !y.deprioritized()).await;
        y.shutdown().await.unwrap()
    })
}
#[test]
fn plain_waits_before_header() {
    run(async {
        let mut c = Config::new(Version::V1, false);
        c.stream = 1;
        c.receive = 1;
        let (a, b) = pair(c).await;
        let x = a.open().await.unwrap();
        let y = b.accept().await.unwrap();
        x.write_all(&[1, 2]).await.unwrap();
        let second = a.open().await.unwrap();
        until(|| b.status().blocked).await;
        assert!(
            timeout(Duration::from_millis(20), b.accept())
                .await
                .is_err()
        );
        assert_eq!(y.read(&mut [0; 2]).await, Ok(2));
        let s = b.accept().await.unwrap();
        assert_eq!(s.id(), second.id());
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap()
    })
}
#[test]
fn interleaved_ping_does_not_consume_bulk_payload() {
    run(async {
        let (mut socket, session) = raw(config()).await;
        let g = Supervisor::new(runtime_config());
        let mut s = scope(&g, 3000);
        let prefix = [2, 0, 0, 0, 3, 0, 0, 0, 2, 2, 0xff, 0xff, 3, 0, 0, 0];
        let payload: Vec<u8> = (0..65535).map(|i| (i % 251) as u8).collect();
        socket
            .writer
            .send(Kind::Binary, false, &prefix, &mut s)
            .await
            .unwrap();
        socket
            .writer
            .send(Kind::Ping, true, b"ack", &mut s)
            .await
            .unwrap();
        socket
            .writer
            .send(Kind::Continuation, true, &payload, &mut s)
            .await
            .unwrap();
        let stream = session.accept().await.unwrap();
        let mut buf = [0; 125];
        let pong = socket.next(&mut buf, &mut s).await.unwrap();
        assert_eq!((pong.kind, &buf[..pong.len]), (Kind::Pong, &b"ack"[..]));
        let mut received = vec![0; payload.len()];
        let mut pos = 0;
        while pos < received.len() {
            let n = stream.read(&mut received[pos..]).await.unwrap();
            assert!(n > 0);
            pos += n;
        }
        assert_eq!(received, payload);
        session.shutdown().await.unwrap();
    })
}

#[test]
fn duplicate_wrong_parity_zero_and_late_data() {
    run(async {
        let (mut x, y) = raw(config()).await;
        let g = Supervisor::new(runtime_config());
        let mut s = scope(&g, 3000);
        let payload = [
            2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 1, 0, 0, 0, 0, 0, 0, 2, 2, 1, 0, 0,
            0, 0, 0, 4, 2, 0, 0, 0, 2, 0, 0, 0,
        ];
        x.writer
            .send(Kind::Binary, false, &payload[..3], &mut s)
            .await
            .unwrap();
        x.writer.send(Kind::Ping, true, b"!", &mut s).await.unwrap();
        x.writer
            .send(Kind::Continuation, true, &payload[3..], &mut s)
            .await
            .unwrap();
        let a = y.accept().await.unwrap();
        let b = y.accept().await.unwrap();
        assert_eq!((a.id(), b.id()), (0, 2));
        assert_eq!(a.read(&mut [0]).await, Ok(0));
        assert_eq!(y.status().buffered, 0);
        let mut buf = [0; 125];
        let p = x.next(&mut buf, &mut s).await.unwrap();
        assert_eq!((p.kind, buf[0]), (Kind::Pong, 33));
        let local = y.open().await.unwrap();
        assert_eq!(local.id(), 4);
        y.shutdown().await.unwrap()
    })
}
#[test]
fn credit_threshold_and_update_wire() {
    run(async {
        let (mut x, y) = raw(config()).await;
        let g = Supervisor::new(runtime_config());
        let mut s = scope(&g, 3000);
        let mut b = vec![2, 0, 0, 0, 3, 0, 0, 0, 2, 2, 1, 1, 3, 0, 0, 0];
        b.resize(273, 17);
        x.writer.send(Kind::Binary, true, &b, &mut s).await.unwrap();
        let st = y.accept().await.unwrap();
        assert_eq!(st.read(&mut [0; 256]).await.unwrap(), 256);
        let mut out = [0; 125];
        assert!(
            timeout(Duration::from_millis(20), x.next(&mut out, &mut s))
                .await
                .is_err()
        );
        assert_eq!(st.read(&mut [0]).await.unwrap(), 1);
        let mut got = Vec::new();
        while got.len() < 16 {
            let n = x.binary(&mut out, &mut s).await.unwrap();
            got.extend_from_slice(&out[..n])
        }
        assert_eq!(got, [2, 4, 8, 0, 3, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 1]);
        y.shutdown().await.unwrap()
    })
}
#[test]
fn consumed_ahead_is_local_and_stale_ack_is_ignored() {
    run(async {
        let (mut x, y) = raw(config()).await;
        let g = Supervisor::new(runtime_config());
        let mut s = scope(&g, 3000);
        let st = y.open().await.unwrap();
        let bytes = [
            2, 4, 8, 0, 2, 0, 0, 0, 1, 0, 0, 0, 64, 0, 0, 0, 2, 4, 8, 0, 2, 0, 0, 0, 0, 0, 0, 0,
            64, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0,
        ];
        x.writer
            .send(Kind::Binary, true, &bytes, &mut s)
            .await
            .unwrap();
        let peer = y.accept().await.unwrap();
        assert_eq!(st.admit(&[1]).await, Err(Error::ConsumedAhead));
        peer.write_all(&[1]).await.unwrap();
        y.shutdown().await.unwrap()
    })
}
#[test]
fn bounded_admission_and_cancelled_waits() {
    run(async {
        let mut cfg = config();
        cfg.max_streams = 1;
        let (a, b) = pair(cfg).await;
        let x = Arc::new(a.open().await.unwrap());
        let y = b.accept().await.unwrap();
        assert!(matches!(a.open().await, Err(Error::Capacity)));
        let e = x
            .write_until(
                &vec![4; 262145],
                Instant::now() + Duration::from_millis(500),
            )
            .await
            .unwrap_err();
        assert_eq!(e.admitted, 262144);
        assert_eq!(e.cause, Error::Timeout);
        let q = x.clone();
        let pending = tokio::spawn(async move { q.write_all(&[1]).await });
        assert!(
            timeout(Duration::from_millis(20), x.read(&mut [0]))
                .await
                .is_err()
        );
        x.reset();
        assert_eq!(pending.await.unwrap(), Err(Error::Reset));
        y.reset();
        clean(&a, &b).await
    })
}
#[test]
fn shutdown_interrupts_every_waiter() {
    run(async {
        let (a, b) = pair(config()).await;
        let a = Arc::new(a);
        let mut jobs = JoinSet::new();
        let mut others = Vec::new();
        for _ in 0..64 {
            let x = a.open().await.unwrap();
            others.push(b.accept().await.unwrap());
            jobs.spawn(async move { assert!(x.read(&mut [0]).await.is_err()) });
        }
        let q = a.clone();
        jobs.spawn(async move { assert!(q.accept().await.is_err()) });
        a.shutdown().await.unwrap();
        while let Some(t) = jobs.join_next().await {
            t.unwrap()
        }
        assert_eq!(a.status().active, 0);
        b.shutdown().await.unwrap()
    })
}
#[test]
fn saturated_output_and_writer_cancellation() {
    run(async {
        let mut c = Config::new(Version::V1, false);
        c.output_slots = 1;
        let (_peer, s) = raw(c).await;
        let x = Arc::new(s.open().await.unwrap());
        let task = tokio::spawn(async move {
            let data = [1; 32768];
            loop {
                if x.write_all(&data).await.is_err() {
                    break;
                }
            }
        });
        sleep(Duration::from_millis(180)).await;
        assert!(s.status().payloads <= 1);
        s.shutdown().await.unwrap();
        task.await.unwrap();
        assert_eq!(s.status().payloads, 0)
    })
}
#[test]
fn data_features_require_mutual_wss_support() {
    run(async {
        for secure in [true, false] {
            for (offer, accept) in [(true, true), (true, false), (false, true)] {
                let mut cfg = config();
                cfg.secure = secure;
                let (a, b) = negotiated_links(cfg, offer, accept).await;
                assert_eq!(a.info.data_heartbeat_4s, secure && offer && accept);
                assert_eq!(b.info.data_heartbeat_4s, a.info.data_heartbeat_4s);
                assert_eq!(a.info.stream_reset, secure && offer && accept);
                assert_eq!(b.info.stream_reset, a.info.stream_reset);
                assert_eq!(a.info.stripe, secure && offer && accept);
                assert_eq!(b.info.stripe, a.info.stripe);
                cfg.version = Version::V1;
                let (a, b) = negotiated_links(cfg, offer, accept).await;
                assert!(!a.info.stripe && !b.info.stripe);
            }
        }
    })
}
#[test]
fn abort_is_distinct_from_eof_only_with_mutual_support() {
    run(async {
        for version in [Version::V1, Version::V2] {
            for negotiated in [false, true] {
                let mut cfg = config();
                cfg.version = version;
                let (x, y) = negotiated_links(cfg, true, negotiated).await;
                let a = Session::start(x, Role::Client, cfg).unwrap();
                let b = Session::start(y, Role::Server, cfg).unwrap();
                let tx = a.open().await.unwrap();
                let rx = b.accept().await.unwrap();
                tx.close_write().await.unwrap();
                assert_eq!(rx.read(&mut [0]).await, Ok(0));
                rx.write_all(b"x").await.unwrap();
                assert_eq!(tx.read(&mut [0]).await, Ok(1));
                rx.reset();
                let end = tx.read(&mut [0]).await;
                assert_eq!(end, if negotiated { Err(Error::Reset) } else { Ok(0) });
                until(|| a.status().active == 0 && b.status().active == 0).await;
                a.shutdown().await.unwrap();
                b.shutdown().await.unwrap();
            }
        }
    })
}
#[test]
fn reaped_stream_abort_wait_observes_session_close() {
    run(async {
        let (a, b) = pair(config()).await;
        let request = a.open().await.unwrap();
        let response = b.accept().await.unwrap();
        request.close_write().await.unwrap();
        response.close_write().await.unwrap();
        assert_eq!(request.read(&mut [0]).await, Ok(0));
        assert_eq!(response.read(&mut [0]).await, Ok(0));
        until(|| a.status().active == 0 && b.status().active == 0).await;

        let mut aborted = std::pin::pin!(request.aborted());
        assert!(
            timeout(Duration::from_millis(20), &mut aborted)
                .await
                .is_err()
        );
        a.close();
        assert_eq!(timeout(SEC, &mut aborted).await, Ok(Error::Closed));
    })
}
#[test]
fn abort_after_local_fin_releases_the_peer_and_reuses_capacity() {
    run(async {
        for version in [Version::V1, Version::V2] {
            let mut cfg = config();
            cfg.version = version;
            cfg.max_streams = 1;
            cfg.policy = Policy::Short;
            let (x, y) = negotiated_links(cfg, true, true).await;
            let a = Session::start(x, Role::Client, cfg).unwrap();
            let b = Session::start(y, Role::Server, cfg).unwrap();
            let request = a.open().await.unwrap();
            let response = b.accept().await.unwrap();
            request.close_write().await.unwrap();
            assert_eq!(response.read(&mut [0]).await, Ok(0));
            response.write_all(b"x").await.unwrap();
            assert_eq!(request.read(&mut [0]).await, Ok(1));
            drop(request);
            until(|| a.status().active == 0 && b.status().active == 0).await;
            assert_eq!(response.write_all(b"y").await, Err(Error::Reset));

            let next = a.open().await.unwrap();
            let peer = b.accept().await.unwrap();
            next.write_all(b"z").await.unwrap();
            let mut byte = [0];
            assert_eq!(peer.read(&mut byte).await, Ok(1));
            assert_eq!(byte, *b"z");
            next.close_write().await.unwrap();
            peer.close_write().await.unwrap();
            clean(&a, &b).await;
        }
    })
}
#[test]
fn simultaneous_aborts_reclaim_both_queues_and_keep_the_carrier_live() {
    run(async {
        for policy in [Policy::RoundRobin, Policy::Short, Policy::Batch] {
            let mut cfg = config();
            cfg.policy = policy;
            let (x, y) = negotiated_links(cfg, true, true).await;
            let a = Session::start(x, Role::Client, cfg).unwrap();
            let b = Session::start(y, Role::Server, cfg).unwrap();
            let healthy = a.open().await.unwrap();
            let peer = b.accept().await.unwrap();
            let mut pairs = Vec::new();
            for _ in 0..64 {
                let left = a.open().await.unwrap();
                let right = b.accept().await.unwrap();
                pairs.push((left, right));
            }
            for (left, right) in pairs {
                left.admit(&[1; 1024]).await.unwrap();
                right.admit(&[2; 1024]).await.unwrap();
                left.reset();
                right.reset();
            }
            until(|| a.status().active == 1 && b.status().active == 1).await;
            assert_eq!(a.status().buffered + b.status().buffered, 0);
            healthy.write_all(b"z").await.unwrap();
            let mut buf = [0];
            assert_eq!(peer.read(&mut buf).await, Ok(1));
            assert_eq!(buf, *b"z");
            a.shutdown().await.unwrap();
            b.shutdown().await.unwrap();
        }
    })
}
#[test]
fn reset_before_accept_releases_buffered_data_without_poisoning_next_stream() {
    run(async {
        let cfg = config();
        let (x, y) = negotiated_links(cfg, true, true).await;
        let a = Session::start(x, Role::Client, cfg).unwrap();
        let b = Session::start(y, Role::Server, cfg).unwrap();
        let aborted = a.open().await.unwrap();
        aborted.write_all(&[1; 8192]).await.unwrap();
        until(|| b.status().buffered == 8192).await;
        aborted.reset();
        until(|| b.status().active == 0).await;
        assert_eq!(b.status().buffered, 0);
        assert_eq!(b.status().pending_accept, 0);
        let tx = a.open().await.unwrap();
        let rx = b.accept().await.unwrap();
        assert_eq!(tx.id(), rx.id());
        tx.write_all(b"x").await.unwrap();
        tx.close_write().await.unwrap();
        assert_eq!(rx.read(&mut [0]).await, Ok(1));
        assert_eq!(rx.read(&mut [0]).await, Ok(0));
        rx.close_write().await.unwrap();
        assert_eq!(tx.read(&mut [0]).await, Ok(0));
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap();
    })
}
#[test]
fn a_silent_carrier_expires_independently_of_idle_healthy_carriers() {
    run(async {
        let mut cfg = config();
        cfg.keepalive = Some((Duration::from_millis(40), Duration::from_millis(400)));
        let (a, b) = pair(cfg).await;
        let x = a.open().await.unwrap();
        let y = b.accept().await.unwrap();
        let (_peer, silent) = raw(cfg).await;
        assert_eq!(timeout(SEC, silent.closed()).await.unwrap(), Error::Idle);
        x.write_all(b"a").await.unwrap();
        let mut buf = [0];
        assert_eq!(y.read(&mut buf).await, Ok(1));
        assert_eq!(buf, *b"a");
        silent.shutdown().await.unwrap();
        a.shutdown().await.unwrap();
        b.shutdown().await.unwrap()
    })
}
#[test]
fn peer_stall_hint_is_negotiated_and_cleared_by_regular_nop() {
    run(async {
        for negotiated in [false, true] {
            let cfg = config();
            let (a, b) = negotiated_links(cfg, true, negotiated).await;
            let mut socket = a.framed().unwrap();
            let session = Session::start(b, Role::Server, cfg).unwrap();
            let g = Supervisor::new(runtime_config());
            let mut t = scope(&g, 3000);
            for (id, marker) in [(3u8, *b"SLOW"), (5, [0; 4])] {
                // A following SYN serves as a barrier for the receive task.
                let mut bytes = vec![2, 3, 0, 0];
                bytes.extend_from_slice(&marker);
                bytes.extend_from_slice(&[2, 0, 0, 0, id, 0, 0, 0]);
                socket
                    .writer
                    .send(Kind::Binary, true, &bytes, &mut t)
                    .await
                    .unwrap();
                let stream = session.accept().await.unwrap();
                assert_eq!(stream.id(), u32::from(id));
                assert_eq!(session.deprioritized(), negotiated && id == 3);
            }
            session.shutdown().await.unwrap()
        }
    })
}
#[test]
fn cancelled_first_write_does_not_leave_a_pending_stream() {
    run(async {
        let mut cfg = config();
        cfg.policy = Policy::Short;
        let (x, y) = negotiated_links(cfg, true, true).await;
        let a = Session::start(x, Role::Client, cfg).unwrap();
        let b = Session::start(y, Role::Server, cfg).unwrap();
        drop(a.open_for_write().unwrap());
        until(|| a.status().active == 0).await;
        let tx = a.open_for_write().unwrap();
        tx.write_relay(b"x").await.unwrap();
        until(|| b.status().buffered == 1).await;
        assert_eq!(b.status().pending_accept, 1);
        let rx = b.accept().await.unwrap();
        assert_eq!(rx.id(), tx.id());
        assert_eq!(rx.read(&mut [0]).await, Ok(1));
        tx.reset();
        clean(&a, &b).await;
    })
}

#[test]
fn managed_response_can_cross_initial_window_before_first_read() {
    run(async {
        let cfg = config();
        let (x, y) = negotiated_links(cfg, true, true).await;
        let a = Session::start(x, Role::Client, cfg).unwrap();
        let b = Session::start(y, Role::Server, cfg).unwrap();
        let request = a.open_for_write().unwrap();
        request.write_relay(b"x").await.unwrap();
        let response = b.accept().await.unwrap();
        assert_eq!(response.read(&mut [0]).await, Ok(1));
        let data = vec![42; 512 * 1024];
        timeout(SEC, response.write_relay(&data))
            .await
            .unwrap()
            .unwrap();
        until(|| a.status().buffered as usize == data.len()).await;
        request.reset();
        clean(&a, &b).await;
    })
}

async fn check_first_batch(shared: bool) {
    let mut cfg = config();
    cfg.policy = Policy::Short;
    let (a, b) = negotiated_links(cfg, true, true).await;
    let mut peer = a.framed().unwrap();
    let session = Session::start(b, Role::Server, cfg).unwrap();
    assert!(session.supports_hints());
    let stream = session.open_for_write().unwrap();
    // Register competitors after the first reservation, before dispatch.
    let mut others = Vec::new();
    if shared {
        for _ in 0..3 {
            others.push(session.open_for_write().unwrap());
        }
    }
    let first = [42; 512];
    stream.write_relay(&first).await.unwrap();
    let mut expected = Vec::new();
    for header in [[2, 0, 0, 0], [2, 4, 8, 0], [2, 2, 0, 2]] {
        if shared && header[1] == 4 {
            continue;
        }
        expected.extend_from_slice(&header);
        expected.extend_from_slice(&stream.id().to_le_bytes());
        if header[1] == 4 {
            expected.extend_from_slice(&0u32.to_le_bytes());
            expected.extend_from_slice(&(2u32 << 20).to_le_bytes());
        }
    }
    expected.extend_from_slice(&first);
    let mut received = Vec::new();
    let g = Supervisor::new(runtime_config());
    let mut t = scope(&g, 3000);
    let mut buf = [0; 1024];
    loop {
        let chunk = peer.next(&mut buf, &mut t).await.unwrap();
        received.extend_from_slice(&buf[..chunk.len]);
        if chunk.message_end {
            break;
        }
    }
    assert_eq!(received, expected);
    session.shutdown().await.unwrap()
}

#[test]
fn short_first_write_shares_a_message_with_syn() {
    run(check_first_batch(false))
}

#[test]
fn shared_carrier_skips_early_credit_even_for_first_reservation() {
    run(check_first_batch(true))
}

#[test]
fn early_activity_does_not_mask_a_missing_negotiated_heartbeat() {
    run(async {
        let mut cfg = config();
        cfg.keepalive = Some((Duration::from_millis(400), SEC));
        let (a, b) = negotiated_links(cfg, true, true).await;
        let mut peer = a.framed().unwrap();
        let session = Session::start(b, Role::Server, cfg).unwrap();
        let g = Supervisor::new(runtime_config());
        let mut t = scope(&g, 3000);
        peer.writer
            .send(Kind::Binary, true, &[2, 0, 0, 0, 3, 0, 0, 0], &mut t)
            .await
            .unwrap();
        let _stream = session.accept().await.unwrap();
        // One ping plus jitter (500ms), before a second ping (800ms).
        timeout(
            Duration::from_millis(700),
            until(|| session.deprioritized()),
        )
        .await
        .unwrap();
        assert!(session.status().error.is_none());
        session.shutdown().await.unwrap()
    })
}

#[test]
fn quiet_carrier_recovers_its_priority_after_a_frame() {
    run(async {
        let mut cfg = config();
        cfg.keepalive = Some((Duration::from_millis(60), Duration::from_secs(2)));
        let (mut peer, session) = raw(cfg).await;
        until(|| session.deprioritized()).await;
        let g = Supervisor::new(runtime_config());
        let mut t = scope(&g, 3000);
        peer.writer
            .send(Kind::Binary, true, &[2, 3, 0, 0, 0, 0, 0, 0], &mut t)
            .await
            .unwrap();
        until(|| !session.deprioritized()).await;
        assert!(session.status().error.is_none());
        session.shutdown().await.unwrap()
    })
}
#[test]
fn idle_session_expires() {
    run(async {
        let mut cfg = config();
        cfg.keepalive = Some((Duration::from_millis(30), Duration::from_millis(120)));
        let (_peer, s) = raw(cfg).await;
        assert_eq!(s.closed().await, Error::Idle);
        s.shutdown().await.unwrap()
    })
}
#[test]
fn bounded_turns_and_repeated_cleanup() {
    run(async {
        for policy in [Policy::RoundRobin, Policy::Short, Policy::Batch] {
            let mut cfg = config();
            cfg.policy = policy;
            cfg.output_slots = 16;
            let (a, b) = pair(cfg).await;
            for _ in 0..3 {
                let mut jobs = JoinSet::new();
                for i in 0..128 {
                    let x = a.open().await.unwrap();
                    let y = b.accept().await.unwrap();
                    jobs.spawn(async move {
                        let payload = vec![i as u8; if i % 2 == 0 { 32752 } else { 1 }];
                        for _ in 0..4 {
                            x.write_all(&payload).await.unwrap();
                            let mut out = vec![0; payload.len()];
                            let mut k = 0;
                            while k < out.len() {
                                let n = y.read(&mut out[k..]).await.unwrap();
                                assert!(n > 0);
                                k += n
                            }
                            assert_eq!(out, payload)
                        }
                        x.close_write().await.unwrap();
                        y.close_write().await.unwrap();
                        assert_eq!(x.read(&mut [0]).await, Ok(0));
                        assert_eq!(y.read(&mut [0]).await, Ok(0))
                    });
                }
                while let Some(t) = jobs.join_next().await {
                    t.unwrap()
                }
                until(|| a.status().active == 0 && b.status().active == 0).await;
                assert_eq!(b.status().buffered, 0)
            }
            clean(&a, &b).await
        }
    })
}
use tokio::task::JoinSet;
#[test]
fn grouped_psh_respects_frame_credit_and_fin() {
    run(async {
        let mut cfg = config();
        cfg.frame = 7;
        cfg.group = 5;
        let (mut socket, session) = raw(cfg).await;
        let stream = session.open().await.unwrap();
        let data = [77u8; 36];
        assert_eq!(stream.admit(&data).await, Ok(35));
        assert_eq!(stream.available(), Ok(262144 - 35));
        stream.close_write().await.unwrap();
        let g = Supervisor::new(runtime_config());
        let mut t = scope(&g, 3000);
        let mut body = [0; 512];
        let mut wire = Vec::new();
        while wire.len() < 91 {
            let n = socket.binary(&mut body, &mut t).await.unwrap();
            assert!(n > 0);
            wire.extend_from_slice(&body[..n]);
        }
        let mut want = vec![2, 0, 0, 0, 2, 0, 0, 0];
        for _ in 0..5 {
            want.extend([2, 2, 7, 0, 2, 0, 0, 0]);
            want.extend([77; 7]);
        }
        want.extend([2, 1, 0, 0, 2, 0, 0, 0]);
        assert_eq!(wire, want);
        session.shutdown().await.unwrap()
    })
}

#[test]
fn receive_storage_reuse_preserves_changing_contents() {
    run(async {
        let (a, b) = pair(config()).await;
        for i in 0..32 {
            let x = a.open().await.unwrap();
            let y = b.accept().await.unwrap();
            let msg = vec![i; 131072];
            x.write_all(&msg).await.unwrap();
            x.close_write().await.unwrap();
            let mut out = vec![255; 131072];
            let mut off = 0;
            while off < out.len() {
                let n = y.read(&mut out[off..]).await.unwrap();
                assert_ne!(n, 0);
                off += n
            }
            assert_eq!(out, msg);
            assert_eq!(y.read(&mut [0]).await, Ok(0));
            y.close_write().await.unwrap();
            assert_eq!(x.read(&mut [0]).await, Ok(0))
        }
        clean(&a, &b).await
    })
}

#[test]
fn carrier_boundaries_masking_and_fin_with_short_reads() {
    run(async {
        for version in [Version::V1, Version::V2] {
            for secure in [false, true] {
                let (a, b) = pair(Config::new(version, secure)).await;
                for size in [
                    16383, 16384, 16385, 32768, 65535, 65536, 131071, 131072, 131073,
                ] {
                    let x = a.open().await.unwrap();
                    let y = b.accept().await.unwrap();
                    let body: Vec<u8> = (0..size).map(|i| ((i * 73 + size) % 251) as u8).collect();
                    x.write_all(&body).await.unwrap();
                    x.close_write().await.unwrap();
                    let mut received = Vec::new();
                    let mut buf = [0; 257];
                    loop {
                        let n = y.read(&mut buf).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        received.extend_from_slice(&buf[..n]);
                    }
                    assert_eq!(received, body);
                    y.write_all(&body).await.unwrap();
                    y.close_write().await.unwrap();
                    let mut data = vec![0; size];
                    let mut off = 0;
                    while off < size {
                        let n = x.read(&mut data[off..]).await.unwrap();
                        assert!(n > 0);
                        off += n;
                    }
                    assert_eq!(data, body);
                    assert_eq!(x.read(&mut buf).await.unwrap(), 0);
                }
                clean(&a, &b).await;
            }
        }
    })
}

#[test]
fn simultaneous_short_turns_do_not_mix_streams_or_fin() {
    run(async {
        let (a, b) = pair(config()).await;
        let mut jobs = tokio::task::JoinSet::new();
        for marker in 1..=64u8 {
            let x = a.open().await.unwrap();
            let y = b.accept().await.unwrap();
            jobs.spawn(async move {
                for round in 0..16u8 {
                    x.write_all(&[marker, round]).await.unwrap();
                    let mut incoming = [0; 2];
                    let n = y.read(&mut incoming).await.unwrap();
                    assert!(n > 0);
                    if n == 1 {
                        assert_eq!(y.read(&mut incoming[1..]).await.unwrap(), 1)
                    }
                    assert_eq!(incoming, [marker, round]);
                    y.write_all(&[round]).await.unwrap();
                    let mut reply = [0];
                    assert_eq!(x.read(&mut reply).await.unwrap(), 1);
                    assert_eq!(reply[0], round);
                }
                x.close_write().await.unwrap();
                assert_eq!(y.read(&mut [0]).await.unwrap(), 0);
                y.close_write().await.unwrap();
                assert_eq!(x.read(&mut [0]).await.unwrap(), 0);
            });
        }
        while let Some(out) = jobs.join_next().await {
            out.unwrap();
        }
        clean(&a, &b).await;
    })
}
#[test]
fn paused_responses_leave_room_for_an_interactive_stream_after_first_reads() {
    run(async {
        let mut cfg = config();
        cfg.receive = 4 << 20;
        cfg.stream = 2 << 20;
        let (a, b) = negotiated_links(cfg, true, true).await;
        let a = Session::start(a, Role::Client, cfg).unwrap();
        let b = Session::start(b, Role::Server, cfg).unwrap();
        let mut downloads = Vec::new();
        for _ in 0..4 {
            let client = a.open().await.unwrap();
            let server = b.accept().await.unwrap();
            downloads.push((client, server));
        }
        // Each client reads one small prefix, then stops reading entirely.
        for (client, server) in &downloads {
            server.write_all(&[7; 512]).await.unwrap();
            let mut prefix = [0; 512];
            let mut offset = 0;
            while offset < prefix.len() {
                offset += client.read(&mut prefix[offset..]).await.unwrap();
            }
            assert_eq!(prefix, [7; 512]);
            until(|| server.available().unwrap() >= 256 << 10).await;
        }
        let mut queued = 0;
        for (_, server) in &downloads {
            let credit = server.available().unwrap().min(1 << 20);
            queued += credit;
            server.write_all(&vec![9; credit as usize]).await.unwrap();
        }
        until(|| a.status().buffered == queued).await;
        let short = a.open().await.unwrap();
        let peer = b.accept().await.unwrap();
        peer.write_all(b"x").await.unwrap();
        let mut reply = [0];
        assert_eq!(timeout(SEC, short.read(&mut reply)).await.unwrap(), Ok(1));
        assert_eq!(reply, *b"x");
        assert_eq!(queued, 3 << 20);
        short.reset();
        for (client, _) in &downloads {
            client.reset();
        }
        clean(&a, &b).await;
    })
}

#[test]
fn stalled_windows_recover_together_without_corrupting_short_traffic() {
    run(async {
        let (a, b) = pair(config()).await;
        for epoch in 0..3u8 {
            let mut jobs = tokio::task::JoinSet::new();
            let mut waiting = Vec::new();
            for id in 0..16u8 {
                let x = a.open().await.unwrap();
                let y = b.accept().await.unwrap();
                let payload: Arc<[u8]> = (0..(393217 + usize::from(id)))
                    .map(|k| (k % 251) as u8 ^ id ^ epoch)
                    .collect();
                let data = payload.clone();
                jobs.spawn(async move {
                    x.write_all(&data).await.unwrap();
                    x.close_write().await.unwrap();
                    let mut reply = [0];
                    assert_eq!(x.read(&mut reply).await.unwrap(), 1);
                    assert_eq!(reply[0], id);
                    assert_eq!(x.read(&mut reply).await.unwrap(), 0);
                });
                waiting.push((y, payload, id));
            }
            until(|| b.status().buffered == 16 * 262144).await;
            assert!(jobs.try_join_next().is_none());
            let x = a.open().await.unwrap();
            let y = b.accept().await.unwrap();
            x.write_all(&[epoch]).await.unwrap();
            x.close_write().await.unwrap();
            let mut short = [0];
            assert_eq!(y.read(&mut short).await.unwrap(), 1);
            assert_eq!(short, [epoch]);
            assert_eq!(y.read(&mut short).await.unwrap(), 0);
            y.close_write().await.unwrap();
            assert_eq!(x.read(&mut short).await.unwrap(), 0);
            for (y, data, id) in waiting {
                jobs.spawn(async move {
                    let mut scratch = [0; 8191];
                    let mut offset = 0;
                    loop {
                        let n = y.read(&mut scratch).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        assert_eq!(&scratch[..n], &data[offset..offset + n]);
                        offset += n;
                    }
                    assert_eq!(offset, data.len());
                    y.write_all(&[id]).await.unwrap();
                    y.close_write().await.unwrap();
                });
            }
            while let Some(out) = jobs.join_next().await {
                out.unwrap();
            }
        }
        clean(&a, &b).await;
    })
}

#[test]
fn relay_producer_acknowledges_full_prefix_before_fin() {
    run(async {
        let (a, b) = pair(config()).await;
        let x = a.open().await.unwrap();
        let y = b.accept().await.unwrap();
        let data = (0..400003usize)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        let send = async {
            assert_eq!(x.write_relay(&[]).await, Ok(()));
            let mut admissions = 0;
            x.write_buffer_with_progress(&data, || admissions += 1)
                .await
                .unwrap();
            // The payload exceeds the maximum size of a single admission.
            assert!(admissions > 1);
            x.close_write().await.unwrap();
            assert!(x.write_relay(&[3]).await.is_err());
            assert_eq!(x.read(&mut [0]).await.unwrap(), 0);
        };
        let handle = tokio::spawn(async move {
            let mut got = Vec::new();
            let mut chunk = [0; 3019];
            loop {
                let n = y.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                got.extend_from_slice(&chunk[..n]);
            }
            y.close_write().await.unwrap();
            got
        });
        send.await;
        let got = handle.await.unwrap();
        assert_eq!(data, got);
        clean(&a, &b).await;
    })
}

#[test]
fn detached_slots_wake_pending_readers_and_writers() {
    run(async {
        let (a, b) = pair(config()).await;
        let mut workers = tokio::task::JoinSet::new();
        let mut peers = Vec::new();
        for i in 0..96 {
            let x = a.open().await.unwrap();
            peers.push(b.accept().await.unwrap());
            workers.spawn(async move {
                if i % 2 == 0 {
                    assert!(x.read(&mut [0]).await.is_err());
                } else {
                    assert!(x.write_relay(&vec![1; 400003]).await.is_err());
                }
            });
        }
        until(|| b.status().buffered > 0).await;
        a.shutdown().await.unwrap();
        while let Some(done) = workers.join_next().await {
            done.unwrap();
        }
        assert_eq!(a.status().active, 0);
        assert_eq!(a.status().buffered, 0);
        b.shutdown().await.unwrap();
        drop(peers);
    })
}

#[test]
fn exact_compact_limit_and_large_head_on_wire() {
    // All admits run on one executor without a yield. The writer sees the
    // complete ready queue before its first turn, independent of OS timing.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        timeout(SEC * 5, async {
            let mut cfg = config();
            cfg.policy = Policy::Short;
            let (mut socket, session) = raw(cfg).await;
            let g = Supervisor::new(runtime_config());
            let mut ctx = scope(&g, 12000);
            let mut users = Vec::new();
            let mut buf = [0; 193];
            for i in 1..=35u8 {
                let x = session.open().await.unwrap();
                assert_eq!(x.id(), u32::from(i) * 2);
                let mut syn = Vec::new();
                loop {
                    let part = socket.next(&mut buf, &mut ctx).await.unwrap();
                    assert_eq!(part.kind, Kind::Binary);
                    syn.extend_from_slice(&buf[..part.len]);
                    if part.message_end {
                        break;
                    }
                }
                assert_eq!(syn, [2, 0, 0, 0, i * 2, 0, 0, 0]);
                users.push(x);
            }
            let mut expected = Vec::new();
            for (i, x) in users.iter().enumerate() {
                let n: usize = if i == 33 { 513 } else { 512 };
                let bytes = vec![i as u8; n];
                assert_eq!(x.admit(&bytes).await, Ok(n));
                expected.extend([2, 2, n as u8, 2, (2 * i + 2) as u8, 0, 0, 0]);
                expected.extend(bytes);
            }
            assert_eq!(session.status().ready, 35);
            let mut received = Vec::new();
            for len in [8320, 8320, 520, 521, 520] {
                let start = received.len();
                loop {
                    let part = socket.next(&mut buf, &mut ctx).await.unwrap();
                    assert_eq!(part.kind, Kind::Binary);
                    received.extend_from_slice(&buf[..part.len]);
                    if part.message_end {
                        break;
                    }
                }
                assert_eq!(received.len() - start, len);
            }
            assert_eq!(received, expected);
            for x in &users {
                x.flush().await.unwrap();
            }
            assert_eq!(session.status().payloads, 0);
            session.shutdown().await.unwrap();
        })
        .await
        .unwrap();
    });
}

#[test]
fn lazy_destination_cancel_short_read_and_fin() {
    run(async {
        let (a, b) = pair(config()).await;
        let x = a.open().await.unwrap();
        let y = b.accept().await.unwrap();
        let no_buffer = || -> Vec<u8> { panic!("idle or FIN should not acquire a destination") };
        assert!(
            timeout(Duration::from_millis(10), y.read_when_ready(no_buffer))
                .await
                .is_err()
        );
        let bytes: Vec<u8> = (0..100_001).map(|i| (i % 251) as u8).collect();
        x.write_buffer(bytes.clone()).await.unwrap();
        x.close_write().await.unwrap();
        // An empty destination must fail without consuming the prefix.
        assert_eq!(y.read_when_ready(Vec::<u8>::new).await, Err(Error::Config));
        let mut read = 0;
        while read < bytes.len() {
            let (block, n) = y
                .read_sized(|queued| {
                    assert!(queued > 0 && queued <= bytes.len() - read);
                    vec![0; queued.min(717)]
                })
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0);
            assert_eq!(block[..n], bytes[read..read + n]);
            read += n;
        }
        assert!(y.read_when_ready(no_buffer).await.unwrap().is_none());
        y.close_write().await.unwrap();
        assert_eq!(x.read(&mut [0]).await, Ok(0));
        clean(&a, &b).await
    })
}

#[test]
fn owned_buffer_is_released_before_writer_ack() {
    // On one executor the writer cannot advance before the first yield.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (a, b) = pair(config()).await;
        let x = a.open().await.unwrap();
        let y = b.accept().await.unwrap();
        let payload = Arc::<[u8]>::from([9; 32]);
        let mut write = std::pin::pin!(x.write_buffer(payload.clone()));
        std::future::poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            assert_eq!(Arc::strong_count(&payload), 1);
            std::task::Poll::Ready(())
        })
        .await;
        timeout(SEC, write).await.unwrap().unwrap();
        let mut out = [0; 32];
        assert_eq!(y.read(&mut out).await.unwrap(), 32);
        assert_eq!(&out[..], payload.as_ref());
        x.close_write().await.unwrap();
        y.close_write().await.unwrap();
        clean(&a, &b).await
    })
}

#[test]
fn excess_syn_refuses_only_the_new_stream() {
    run(async {
        for reset in [false, true] {
            let cfg = config();
            let (a, b) = negotiated_links(cfg, reset, reset).await;
            let tx = Arc::new(Session::start(a, Role::Client, cfg).unwrap());
            let rx = Session::start(
                b,
                Role::Server,
                Config {
                    max_streams: 2,
                    ..cfg
                },
            )
            .unwrap();
            let live = tx.open().await.unwrap();
            let peer = rx.accept().await.unwrap();
            let second = tx.open().await.unwrap();
            let second_peer = rx.accept().await.unwrap();
            let refuse = |tx: Arc<Session>| async move {
                let extra = tx.open_for_write().unwrap();
                let _ = extra.write_all(b"discard").await;
                let end = extra.read(&mut [0]).await;
                if reset {
                    assert!(end.is_err());
                } else {
                    assert_eq!(end, Ok(0));
                }
            };
            for _ in 0..4 {
                let first = tokio::spawn(refuse(tx.clone()));
                refuse(tx.clone()).await;
                first.await.unwrap();
                second.write_all(b"b").await.unwrap();
                let mut payload = [0];
                assert_eq!(second_peer.read(&mut payload).await, Ok(1));
                assert_eq!(&payload, b"b");
                live.write_all(b"x").await.unwrap();
                assert_eq!(peer.read(&mut [0]).await, Ok(1));
                assert_eq!(rx.status().active, 2);
                assert_eq!(rx.status().buffered, 0);
            }
            drop((peer, live, second, second_peer));
            until(|| rx.status().active == 0).await;
            let next = tx.open().await.unwrap();
            let accepted = rx.accept().await.unwrap();
            next.write_all(b"y").await.unwrap();
            assert_eq!(accepted.read(&mut [0]).await, Ok(1));
            tx.shutdown().await.unwrap();
            rx.shutdown().await.unwrap();
        }
    })
}
