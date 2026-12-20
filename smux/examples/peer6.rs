#[allow(dead_code)]
mod common;
use common::*;
use std::{
    env,
    io::{self, Write},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use wssmux_smux::{Config, Error, Role, Session, Stream, Version};
use wssmux_transport::{tls::Versions, *};
use wssmux_websocket::{self as ws, Link, Options};
async fn exact_stream(s: &Stream, mut out: &mut [u8]) {
    while !out.is_empty() {
        let n = s.read(out).await.unwrap();
        assert!(n > 0);
        out = &mut out[n..]
    }
}
async fn full(st: Stream, j: usize, n: usize) {
    let s = Arc::new(st);
    let writer = s.clone();
    let job = tokio::spawn(async move {
        let data: Vec<_> = (0..n).map(|i| ((i * 17 + j + 3) % 251) as u8).collect();
        writer.write_all(&data).await.unwrap();
        writer.close_write().await.unwrap()
    });
    let mut buf = vec![0; n];
    exact_stream(&s, &mut buf).await;
    for (i, b) in buf.iter().enumerate() {
        assert_eq!(*b, ((i * 13 + j + 2) % 251) as u8)
    }
    assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    job.await.unwrap();
}
async fn get(sess: &Session, open: bool) -> Stream {
    if open {
        sess.open().await
    } else {
        sess.accept().await
    }
    .unwrap()
}
async fn test(sess: &Session, case: &str, open: bool) {
    if case.starts_with("bad") {
        let e = sess.closed().await;
        assert_eq!(
            e,
            if case == "bad_eof" {
                Error::Carrier
            } else {
                Error::Protocol
            }
        );
        return;
    }
    if matches!(case, "disconnect" | "terminate") {
        let st = get(sess, open).await;
        let _ = st.write_all(&[1]).await;
        assert!(st.read(&mut [0]).await.is_err());
        assert!(sess.accept().await.is_err());
        return;
    }
    if case == "keepalive" {
        sleep(Duration::from_millis(700)).await
    }
    match case {
        "window" | "cancel" => {
            let slow = get(sess, open).await;
            let fast = get(sess, open).await;
            slow.write_all(&vec![77; 262144]).await.unwrap();
            assert_eq!(slow.available(), Ok(0));
            assert!(
                timeout(Duration::from_millis(40), slow.admit(&[1]))
                    .await
                    .is_err()
            );
            let e = slow
                .write_until(&[1], Instant::now() + Duration::from_millis(20))
                .await
                .unwrap_err();
            assert_eq!((e.admitted, e.cause), (0, Error::Timeout));
            fast.write_all(&[7]).await.unwrap();
            let mut b = [0];
            exact_stream(&fast, &mut b).await;
            assert_eq!(b, [9]);
            if case == "window" {
                slow.write_all(&vec![77; 3 * 262144]).await.unwrap();
                slow.close_write().await.unwrap();
                assert_eq!(slow.read(&mut b).await.unwrap(), 0)
            } else {
                slow.reset()
            }
            full(fast, 8, 513).await
        }
        "reset" => {
            let st = get(sess, open).await;
            st.reset();
            assert!(st.admit(&[1]).await.is_err());
            full(get(sess, open).await, 7, 512).await
        }
        _ => {
            let (n, size) = match case {
                "high" => (1024, 17),
                "churn" => (384, 17),
                "load" => (32, 262147),
                "duplex" | "plain" | "v1ws" | "v1wss" | "fragment" => (1, (2 << 20) + 17),
                "slow_writer" => (1, 8192),
                _ => (1, 17),
            };
            let mut many = Vec::new();
            let mut jobs = JoinSet::new();
            if case == "high" {
                for _ in 0..n {
                    many.push(get(sess, open).await)
                }
                assert_eq!(sess.status().active, n);
                many.reverse()
            }
            for i in 0..n {
                let st = if let Some(a) = many.pop() {
                    a
                } else {
                    get(sess, open).await
                };
                assert_eq!(
                    st.id(),
                    (if case == "reverse" { 2 } else { 3 }) + 2 * i as u32
                );
                if case == "slow_writer" {
                    let mut b = [0; 8192];
                    exact_stream(&st, &mut b).await;
                    assert!(b.iter().all(|x| *x == 47))
                }
                if matches!(case, "load" | "high") {
                    jobs.spawn(full(st, i, size + i % 19));
                } else {
                    full(st, i, size + i % 19).await
                }
            }
            while let Some(t) = jobs.join_next().await {
                t.unwrap()
            }
        }
    }
    timeout(Duration::from_secs(3), async {
        while sess.status().active != 0 {
            assert!(sess.status().error.is_none());
            sleep(Duration::from_millis(1)).await
        }
    })
    .await
    .unwrap();
    let status = sess.status();
    assert_eq!(
        (
            status.buffered,
            status.ready,
            status.payloads,
            status.pending_accept,
            status.error
        ),
        (0, 0, 0, 0, None)
    );
    println!("DRAINED");
    io::stdout().flush().unwrap();
    sess.closed().await;
}
#[cfg(target_os = "linux")]
fn sockets() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .flatten()
        .filter_map(|f| std::fs::read_link(f.path()).ok())
        .filter(|p| p.to_string_lossy().starts_with("socket:"))
        .count()
}
fn main() {
    let args: Vec<_> = env::args().collect();
    let case = &args[2];
    let listen = args[1] == "server";
    let cfg = RuntimeConfig::new(2, 8).unwrap();
    runtime(cfg).unwrap().block_on(async {
        let l = Listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        #[cfg(target_os = "linux")]
        let initial = sockets();
        let g = Supervisor::new(cfg);
        let mut s = scope(&g, 12000);
        let tcp = if listen {
            println!("READY {}", l.local_addr().unwrap());
            io::stdout().flush().unwrap();
            l.accept(&mut s).await.unwrap()
        } else {
            let addr: SocketAddr = args[3].parse().unwrap();
            assert!(addr.ip().is_loopback());
            Tcp::connect(addr, &mut s).await.unwrap()
        };
        let secure =
            !matches!(case.as_str(), "plain" | "v1ws" | "fragment") && !case.starts_with("bad");
        let version = if case.starts_with("v1") {
            Version::V1
        } else {
            Version::V2
        };
        let link = if secure {
            let tls = if listen {
                server(CERT, KEY, Versions::V13, false)
                    .unwrap()
                    .accept(tcp, &mut s)
                    .await
                    .unwrap()
            } else {
                profile(ROOT, Versions::V13, false)
                    .connect(tcp, "test.local".try_into().unwrap(), &mut s)
                    .await
                    .unwrap()
            };
            Link::secure(tls, true).unwrap()
        } else {
            Link::plain(tcp)
        };
        let opts = Options {
            version: Some(version),
            floor: Some(4),
            idle: secure,
            admission: secure,
            ..Options::default()
        };
        let token = "public-stage6-fixture";
        let up = if listen {
            ws::accept(link, token, opts, &mut s)
                .await
                .unwrap()
                .admit(true, &mut s)
                .await
                .unwrap()
        } else {
            ws::connect(
                link,
                "test.local",
                "/tunnel/0123456789abcdef01234567",
                token,
                opts,
                &mut s,
            )
            .await
            .unwrap()
        };
        let mut settings = Config::new(version, secure);
        if case == "keepalive" {
            settings.keepalive = Some((Duration::from_millis(30), Duration::from_millis(300)))
        }
        let sess = Session::start(
            up,
            if listen { Role::Client } else { Role::Server },
            settings,
        )
        .unwrap();
        timeout(
            Duration::from_secs(32),
            test(&sess, case, listen != (case == "reverse")),
        )
        .await
        .unwrap();
        sess.shutdown().await.unwrap();
        let status = sess.status();
        assert_eq!(
            (
                status.active,
                status.buffered,
                status.ready,
                status.payloads
            ),
            (0, 0, 0, 0)
        );
        #[cfg(target_os = "linux")]
        {
            let end = sockets();
            assert_eq!(initial, end);
            println!("sockets before={initial} after={end}")
        }
        println!("PASS {case} {status:?}");
    });
}
