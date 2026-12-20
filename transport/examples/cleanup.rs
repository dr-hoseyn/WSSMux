//! External observer rendezvous for Windows process-handle accounting.
mod common;
use common::*;
use std::io::{self, Write};
use wssmux_engine::buffer::Budget;
use wssmux_transport::{tls::*, *};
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
        let pool = Budget::new(4096).unwrap();
        let client = profile(ROOT, Versions::V13, false);
        let acceptor = server(CERT, KEY, Versions::V13, false).unwrap();
        for round in 0..5 {
            for tls in [false, true] {
                let l = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                for _ in 0..64 {
                    let mut s = scope(&g, 3000);
                    let mut other = scope(&g, 3000);
                    let socket = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
                    let remote = l.accept(&mut s).await.unwrap();
                    let srv = acceptor.clone();
                    let task = tokio::spawn(async move {
                        let (mut r, mut w) = if tls {
                            srv.accept(remote, &mut other).await.unwrap().split()
                        } else {
                            remote.split()
                        };
                        let mut data = [0; 4096];
                        exact(&mut r, &mut data, &mut other).await.unwrap();
                        send(&mut w, &data, &mut other).await.unwrap();
                        w.finish(&mut other).await.unwrap();
                        assert_eq!(r.read(&mut [0], &mut other).await.unwrap(), 0);
                    });
                    let (mut r, mut w) = if tls {
                        client
                            .connect(socket, "test.local".try_into().unwrap(), &mut s)
                            .await
                            .unwrap()
                            .split()
                    } else {
                        socket.split()
                    };
                    let mut buf = pool.try_buffer(4096).unwrap();
                    buf.writable().fill(42);
                    send(&mut w, buf.writable(), &mut s).await.unwrap();
                    w.finish(&mut s).await.unwrap();
                    buf.writable().fill(0);
                    exact(&mut r, buf.writable(), &mut s).await.unwrap();
                    assert!(buf.writable().iter().all(|v| *v == 42));
                    assert_eq!(r.read(&mut [0], &mut s).await.unwrap(), 0);
                    task.await.unwrap();
                }
            }
            assert_eq!(pool.used(), 0);
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            sample(round)
        }
    });
}
