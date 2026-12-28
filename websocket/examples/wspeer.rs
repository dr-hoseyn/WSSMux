#[allow(dead_code)]
mod common;
use common::*;
use std::{
    env,
    future::{Future, poll_fn},
    io::{self, ErrorKind, Write},
    net::SocketAddr,
    pin::pin,
    task::Poll,
};
use tokio::task::JoinSet;
use wssmux_protocol::Version;
use wssmux_transport::{tls::*, *};
use wssmux_websocket::{self as ws, Carrier, Error, Kind, Link, Options, Route, Socket};
const TOKEN: &str = "public-stage5-fixture";
fn cfg() -> RuntimeConfig {
    RuntimeConfig::new(2, 32).unwrap()
}
async fn interrupt<F: Future>(job: F, g: &Supervisor) -> F::Output {
    let mut job = pin!(job);
    poll_fn(|cx| {
        assert!(job.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    g.request_stop();
    job.await
}
async fn message(x: &mut Socket, k: Kind, expect: &[u8], s: &mut Scope) {
    let mut b = [0; 257];
    let mut off = 0;
    loop {
        let c = x.next(&mut b, s).await.unwrap();
        assert_eq!(c.kind, k);
        assert_eq!(&b[..c.len], &expect[off..off + c.len]);
        off += c.len;
        if c.message_end {
            assert_eq!(off, expect.len());
            break;
        }
    }
}
async fn exchange(mut x: Socket, case: &str, g: &Supervisor) {
    let mut s = scope(g, 12000);
    let mut buf = [0; 16384];
    match case {
        "abrupt" | "cut_tls" => {
            message(&mut x, Kind::Binary, b"cut", &mut s).await;
            let fail = x.next(&mut buf, &mut s).await.unwrap_err();
            match fail {
                Error::Truncated => (),
                Error::Io(e) => assert!(matches!(
                    e.kind(),
                    ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                )),
                _ => panic!("{fail}"),
            }
            return;
        }
        "invalid" | "nonminimal" | "utf8" | "oversize" => {
            let fail = x.next(&mut buf, &mut s).await.unwrap_err();
            let code = match case {
                "utf8" => 1007,
                "oversize" => 1009,
                _ => 1002,
            };
            assert!(matches!(fail,Error::Protocol(k) if k==code), "{fail}");
            assert!(matches!(x.next(&mut buf, &mut s).await, Err(Error::Closed)));
            return;
        }
        "cancel_read" => {
            message(&mut x, Kind::Binary, b"start", &mut s).await;
            let e = interrupt(x.next(&mut buf, &mut s), g).await.unwrap_err();
            assert!(matches!(e,Error::Io(e) if e.kind()==ErrorKind::Interrupted));
            return;
        }
        "slow" | "slow_tls" => {
            let (mut r, mut w) = x.split();
            let task = tokio::spawn(async move {
                let writer = Supervisor::new(cfg());
                let mut t = scope(&writer, 600);
                let block = vec![7; 65536];
                for i in 0..1024 {
                    match w.send(Kind::Binary, true, &block, &mut t).await {
                        Ok(()) => (),
                        Err(Error::Io(e)) if e.kind() == ErrorKind::TimedOut => {
                            assert!(i > 0);
                            println!("bounded stalled after {i} complete frames");
                            assert!(matches!(
                                w.send(Kind::Binary, true, b"unsafe retry", &mut t).await,
                                Err(Error::Closed)
                            ));
                            return;
                        }
                        e => panic!("{e:?}"),
                    }
                }
                panic!("unbounded send")
            });
            let c = r.receive(&mut buf, &mut s).await.unwrap();
            assert_eq!((c.kind, &buf[..c.len]), (Kind::Binary, &b"R"[..]));
            task.await.unwrap();
            return;
        }
        "fragment" => {
            x.writer
                .send(Kind::Text, false, b"a\xf0\x9f", &mut s)
                .await
                .unwrap();
            x.writer
                .send(Kind::Ping, true, b"hello", &mut s)
                .await
                .unwrap();
            x.writer
                .send(Kind::Continuation, true, b"\x98\x80", &mut s)
                .await
                .unwrap();
            message(&mut x, Kind::Pong, b"hello", &mut s).await;
            message(&mut x, Kind::Text, "aًںک€".as_bytes(), &mut s).await;
            message(&mut x, Kind::Ping, b"world", &mut s).await;
            x.writer
                .send(Kind::Binary, false, b"first", &mut s)
                .await
                .unwrap();
            x.writer
                .send(Kind::Continuation, true, b"second", &mut s)
                .await
                .unwrap();
            message(&mut x, Kind::Binary, b"firstsecond", &mut s).await;
        }
        "large" | "concurrent" | "bound" | "plain" => {
            let n = if case == "concurrent" {
                262147
            } else {
                (2 << 20) + 17
            };
            let (mut r, mut w) = x.split();
            let sender = tokio::spawn(async move {
                let g = Supervisor::new(cfg());
                let mut s = scope(&g, 12000);
                let data: Vec<_> = (0..n).map(|i| ((i * 17 + 3) % 251) as u8).collect();
                w.send(Kind::Binary, true, &data, &mut s).await.unwrap();
                w
            });
            let mut seen = 0;
            let mut frames = 0;
            loop {
                let c = r.receive(&mut buf, &mut s).await.unwrap();
                assert_eq!(c.kind, Kind::Binary);
                for v in &buf[..c.len] {
                    assert_eq!(*v, ((seen * 13 + 2) % 251) as u8);
                    seen += 1
                }
                if c.frame_end {
                    frames += 1
                }
                if c.message_end {
                    break;
                }
            }
            assert_eq!(seen, n);
            assert!(frames > 1);
            println!("bytes={seen} frames={frames}");
            x = Socket {
                congestion: None,
                rejoin_offset: None,
                reader: r,
                writer: sender.await.unwrap(),
            };
        }
        "control" | "probe" => {
            message(&mut x, Kind::Binary, &[9], &mut s).await;
            x.writer
                .send(Kind::Binary, true, &[8], &mut s)
                .await
                .unwrap();
        }
        _ => {
            x.writer
                .send(Kind::Binary, true, b"hi", &mut s)
                .await
                .unwrap();
            message(&mut x, Kind::Binary, b"ok", &mut s).await;
        }
    }
    x.shutdown(1000, &mut s).await.unwrap()
}
async fn one(tcp: Tcp, is_server: bool, case: String) {
    let case = case.as_str();
    let g = Supervisor::new(cfg());
    let mut s = scope(&g, 12000);
    let secure = matches!(
        case,
        "bound"
            | "capacity"
            | "control"
            | "probe"
            | "concurrent"
            | "churn_tls"
            | "slow_tls"
            | "cut_tls"
    );
    let link = if secure {
        let tls = if is_server {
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
    let path = match case {
        "probe" => "/probe",
        "control" => "/channel",
        _ => "/tunnel/0123456789abcdef01234567",
    };
    let opts = Options {
        carrier_congestion: Default::default(),
        carrier_lowat: None,
        version: Some(Version::V2),
        floor: Some(4),
        capacity: None,
        idle: secure,
        admission: secure,
        heartbeat_3s: false,
        data_heartbeat_4s: false,
        stream_reset: false,
        stripe: false,
        stripe_upload: false,
        probe_payload: false,
        resume: false,
        control_resume: false,
        control_maps: false,
        rejoin: None,
        rejoin_offset: None,
        allow_raw: case == "raw",
        limits: if case == "oversize" {
            ws::Limits::CONTROL
        } else {
            ws::Limits::DATA
        },
    };
    let job = async {
        if is_server {
            ws::accept(link, TOKEN, opts, &mut s)
                .await?
                .admit(case != "capacity", &mut s)
                .await
        } else {
            ws::connect(link, "test.local", path, TOKEN, opts, &mut s).await
        }
    };
    if case == "cancel_upgrade" {
        let result = interrupt(job, &g).await;
        assert!(matches!(result,Err(Error::Io(e)) if e.kind()==ErrorKind::Interrupted));
        return;
    }
    let result = job.await;
    match case {
        "bad_upgrade" => {
            assert!(matches!(result, Err(Error::Handshake)));
            return;
        }
        "capacity" => {
            assert!(
                matches!(result, Err(Error::Capacity)),
                "capacity classification {:?}",
                result.err()
            );
            return;
        }
        _ => (),
    }
    let done = result.unwrap();
    if case == "raw" {
        let Carrier::Raw(mut r, mut w) = done.carrier else {
            panic!("framed")
        };
        send(&mut w, b"raw", &mut s).await.unwrap();
        let mut b = [0; 3];
        let mut pos = 0;
        while pos < 3 {
            let n = r.read(&mut b[pos..], &mut s).await.unwrap();
            assert!(n > 0);
            pos += n
        }
        assert_eq!(&b, b"ack");
        return;
    }
    if case == "control" || case == "probe" {
        assert_eq!(
            done.info.route,
            if case == "control" {
                Route::Control
            } else {
                Route::Probe
            }
        )
    } else {
        assert_eq!(done.info.version, Version::V2);
        assert_eq!(done.info.floor, Some(4));
        assert_eq!(done.info.idle, secure);
        assert_eq!(done.info.admission, secure)
    }
    exchange(done.framed().unwrap(), case, &g).await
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
    let server = args[1] == "server";
    let case = &args[2];
    runtime(cfg()).unwrap().block_on(async {
        let l = Listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        if server {
            println!("READY {}", l.local_addr().unwrap());
            io::stdout().flush().unwrap()
        }
        let g = Supervisor::new(cfg());
        let mut jobs = JoinSet::new();
        #[cfg(target_os = "linux")]
        let initial = sockets();
        let rounds = match case.as_str() {
            "churn" => 128,
            "churn_tls" | "bad_upgrade" => 32,
            _ => 1,
        };
        for _ in 0..rounds {
            for _ in 0..if case == "concurrent" { 8 } else { 1 } {
                let mut s = scope(&g, 12000);
                let tcp = if server {
                    l.accept(&mut s).await.unwrap()
                } else {
                    let addr: SocketAddr = args[3].parse().unwrap();
                    assert!(addr.ip().is_loopback());
                    Tcp::connect(addr, &mut s).await.unwrap()
                };
                jobs.spawn(one(tcp, server, case.clone()));
            }
            while let Some(j) = jobs.join_next().await {
                j.unwrap()
            }
        }
        assert!(jobs.is_empty());
        #[cfg(target_os = "linux")]
        {
            let end = sockets();
            println!("sockets before={initial} after={end}");
            assert_eq!(initial, end)
        }
        println!("PASS {case} rounds={rounds} jobs={}", jobs.len())
    });
}
