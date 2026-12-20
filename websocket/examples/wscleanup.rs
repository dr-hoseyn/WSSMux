//! External observer rendezvous for Windows process-handle accounting.
#[allow(dead_code)]
mod common;
use common::*;
use std::io::{self, Write};
use wssmux_transport::{tls::*, *};
use wssmux_websocket::{self as ws, Kind, Link, Options};
fn sample(i: usize) {
    println!("READY {i}");
    io::stdout().flush().unwrap();
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "go");
}
fn main() {
    let cfg = RuntimeConfig::new(2, 2).unwrap();
    runtime(cfg).unwrap().block_on(async {
        let g = Supervisor::new(cfg);

        let client = profile(ROOT, Versions::V13, false);
        let acceptor = server(CERT, KEY, Versions::V13, false).unwrap();
        for round in 0..5 {
            for tls in [false, true] {
                let l = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                for i in 0..64 {
                    let fail = i % 4 == 0;
                    let mut s = scope(&g, 3000);
                    let mut other = scope(&g, 3000);
                    let socket = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
                    let remote = l.accept(&mut s).await.unwrap();
                    let srv = acceptor.clone();
                    let task = tokio::spawn(async move {
                        let link = if tls {
                            Link::secure(srv.accept(remote, &mut other).await.unwrap(), true)
                                .unwrap()
                        } else {
                            Link::plain(remote)
                        };
                        let res = ws::accept(link, "fixture", Options::default(), &mut other).await;
                        if fail {
                            assert!(matches!(res, Err(ws::Error::Authentication)));
                            return;
                        }
                        let mut x = res
                            .unwrap()
                            .admit(true, &mut other)
                            .await
                            .unwrap()
                            .framed()
                            .unwrap();
                        x.writer
                            .send(Kind::Binary, true, b"!", &mut other)
                            .await
                            .unwrap();
                        assert_eq!(x.binary(&mut [0; 125], &mut other).await.unwrap(), 0);
                    });
                    let link = if tls {
                        Link::secure(
                            client
                                .connect(socket, "test.local".try_into().unwrap(), &mut s)
                                .await
                                .unwrap(),
                            true,
                        )
                        .unwrap()
                    } else {
                        Link::plain(socket)
                    };
                    let result = ws::connect(
                        link,
                        "test.local",
                        "/tunnel",
                        if fail { "wrong" } else { "fixture" },
                        Options::default(),
                        &mut s,
                    )
                    .await;
                    if fail {
                        assert!(result.is_err())
                    } else {
                        let mut x = result.unwrap().framed().unwrap();
                        assert_eq!(x.binary(&mut [0; 125], &mut s).await.unwrap(), 1);
                        x.shutdown(1000, &mut s).await.unwrap();
                    }
                    task.await.unwrap();
                }
            }
            sample(round);
        }
    });
}
