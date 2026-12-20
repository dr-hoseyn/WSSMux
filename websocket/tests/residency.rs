//! One test process, both ends counted. No production observer.
#[allow(dead_code)]
#[path = "../../fixtures/common.rs"]
mod common;
use common::*;
use wssmux_transport::{tls::*, *};
use wssmux_websocket::{self as ws, Kind, Link, Options};
#[global_allocator]
static COUNT: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
#[test]
fn streamed_thirty_two_mib_after_warmup() {
    let config = RuntimeConfig::new(2, 1).unwrap();
    runtime(config).unwrap().block_on(async {
        for secure in [false, true] {
            let g = Supervisor::new(config);
            let mut s = scope(&g, 35000);
            let mut t = scope(&g, 35000);
            let l = Listener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let a = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
            let b = l.accept(&mut s).await.unwrap();
            let peer = tokio::spawn(async move {
                let link = if secure {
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
                let mut socket = ws::accept(link, "fixture", Options::default(), &mut t)
                    .await
                    .unwrap()
                    .admit(true, &mut t)
                    .await
                    .unwrap()
                    .framed()
                    .unwrap();
                let mut buf = [0; STEP];
                for _ in 0..5 {
                    let mut got = 0;
                    let mut frames = 0;
                    loop {
                        let p = socket.next(&mut buf, &mut t).await.unwrap();
                        assert_eq!(p.kind, Kind::Binary);
                        assert!(buf[..p.len].iter().all(|v| *v == 42));
                        got += p.len;
                        if p.frame_end {
                            frames += 1
                        }
                        if p.message_end {
                            break;
                        }
                    }
                    assert_eq!((got, frames), (8 << 20, 512));
                    socket
                        .writer
                        .send(Kind::Binary, true, b"!", &mut t)
                        .await
                        .unwrap()
                }
                assert_eq!(socket.binary(&mut buf, &mut t).await.unwrap(), 0);
            });
            let link = if secure {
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
            let mut x = ws::connect(
                link,
                "test.local",
                "/tunnel",
                "fixture",
                Options::default(),
                &mut s,
            )
            .await
            .unwrap()
            .framed()
            .unwrap();
            let data = [42; STEP];
            let mut first = None;
            for round in 0..5 {
                for i in 0..512 {
                    x.writer
                        .send(
                            if i == 0 {
                                Kind::Binary
                            } else {
                                Kind::Continuation
                            },
                            i == 511,
                            &data,
                            &mut s,
                        )
                        .await
                        .unwrap();
                }
                let mut ack = [0; 125];
                assert_eq!(x.binary(&mut ack, &mut s).await.unwrap(), 1);
                assert_eq!(ack[0], 33);
                let now = COUNT.stats();
                let delta = now - *first.get_or_insert(now);
                let retained = delta.bytes_allocated as i64 - delta.bytes_deallocated as i64;
                println!(
                    "WS secure={secure} MiB={} alloc={} release={} retained={retained}",
                    round * 8,
                    delta.bytes_allocated,
                    delta.bytes_deallocated
                );
                assert!(retained.abs() <= 256 * 1024, "retained after draining")
            }
            x.shutdown(1000, &mut s).await.unwrap();
            peer.await.unwrap();
        }
    });
}
