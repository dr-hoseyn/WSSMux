mod common;
use common::*;
use ring::hmac;
use rustls::{ProtocolVersion, pki_types::ServerName};
use std::{
    env,
    future::{Future, poll_fn},
    io::{self, ErrorKind as K, Write},
    net::SocketAddr,
    pin::pin,
    task::Poll,
};
use tokio::task::JoinSet;
use wssmux_transport::{tls::*, *};

fn cfg() -> RuntimeConfig {
    RuntimeConfig::new(2, 32).unwrap()
}
fn proof(k: &[u8; 32], answer: bool) -> Vec<u8> {
    let key = hmac::Key::new(hmac::HMAC_SHA256, b"public-stage4-fixture");
    let mut c = hmac::Context::with_key(&key);
    if answer {
        c.update(b"server")
    }
    c.update(k);
    use std::fmt::Write;
    let mut h = String::with_capacity(64);
    for b in c.sign().as_ref() {
        write!(&mut h, "{b:02x}").unwrap()
    }
    h.into_bytes()
}
async fn binding(io: Tls, is_server: bool, case: &str, s: &mut Scope) -> (Rx, Tx) {
    let state = io.state();
    let v = state.protocol_version().unwrap();
    assert_eq!(
        v,
        if case == "tls12" {
            ProtocolVersion::TLSv1_2
        } else {
            ProtocolVersion::TLSv1_3
        }
    );
    let alpn = if case == "h2_fallback" {
        None
    } else {
        Some(&b"http/1.1"[..])
    };
    assert_eq!(state.alpn_protocol(), alpn);
    if is_server {
        assert_eq!(
            io.received_sni(),
            if case == "ip" {
                None
            } else {
                Some("test.local")
            }
        )
    }
    let key = io.export(None).unwrap();
    assert_eq!(
        key == io.export(Some(b"")).unwrap(),
        v == ProtocolVersion::TLSv1_3
    );
    let suite = state.negotiated_cipher_suite().unwrap().suite();
    println!(
        "TLS {v:?} {suite:?} ALPN={} ip={} nil_empty_equal={}",
        if alpn.is_some() { "http/1.1" } else { "absent" },
        case == "ip",
        v == ProtocolVersion::TLSv1_3
    );
    let (mut r, mut w) = io.split();
    let mut got = [0; 64];
    if !is_server {
        send(&mut w, &proof(&key, false), s).await.unwrap()
    }
    exact(&mut r, &mut got, s).await.unwrap();
    // Only synthetic fixture data. Never print proof bytes, keys or the exporter.
    assert!(got.as_slice() == proof(&key, !is_server));
    if is_server {
        send(&mut w, &proof(&key, true), s).await.unwrap()
    }
    (r, w)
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
async fn transfer(mut r: Rx, mut w: Tx, case: &str, g: &Supervisor) {
    let mut s = scope(g, 12000);
    match case {
        "truncated" | "truncated_tcp" => {
            let mut prefix = [0; 3];
            exact(&mut r, &mut prefix, &mut s).await.unwrap();
            assert_eq!(&prefix, b"cut");
            let e = exact(&mut r, &mut [0; 1], &mut s).await.unwrap_err();
            assert_eq!(e.kind(), K::UnexpectedEof);
            if case == "truncated" {
                assert!(
                    e.get_ref().is_some(),
                    "TLS missing close_notify must be reported by rustls"
                )
            }
            return;
        }
        "read_timeout" | "read_cancel" | "tcp_cancel" => {
            exact(&mut r, &mut [0], &mut s).await.unwrap();
            let mut buf = [0];
            if case == "read_timeout" {
                assert_eq!(
                    r.read(&mut buf, &mut scope(g, 75))
                        .await
                        .unwrap_err()
                        .kind(),
                    K::TimedOut
                )
            } else {
                assert_eq!(
                    interrupt(r.read(&mut buf, &mut s), g)
                        .await
                        .unwrap_err()
                        .kind(),
                    K::Interrupted
                )
            }
            return;
        }
        "write_cancel" | "tcp_write_cancel" => {
            let buf = [0x37; STEP];
            let mut bytes = 0;
            loop {
                let mut op = pin!(w.write(&buf, &mut s));
                if let Poll::Ready(n) = poll_fn(|cx| Poll::Ready(op.as_mut().poll(cx))).await {
                    bytes += n.unwrap();
                    assert!(bytes < 128 << 20);
                } else {
                    assert!(bytes > 0);
                    g.request_stop();
                    assert_eq!(op.await.unwrap_err().kind(), K::Interrupted);
                    println!("cancelled at {bytes}");
                    return;
                }
            }
        }
        _ => (),
    }
    let n = if case == "concurrent" {
        262147
    } else {
        2097169
    };
    let mut ws = scope(g, 12000);
    let write = tokio::spawn(async move {
        let data: Vec<u8> = (0..n).map(|i| ((i * 17 + 3) % 251) as u8).collect();
        let mut pos = 0;
        for len in [1, 2, 7, 31, 255, 4097, 16383, 16384, 16385]
            .into_iter()
            .cycle()
        {
            let end = (pos + len).min(n);
            send(&mut w, &data[pos..end], &mut ws).await.unwrap();
            pos = end;
            if pos == n {
                break;
            }
        }
        w.finish(&mut ws).await.unwrap();
    });
    let mut buf = [0; 8191];
    let mut pos = 0;
    loop {
        let got = r.read(&mut buf, &mut s).await.unwrap();
        if got == 0 {
            break;
        }
        for b in &buf[..got] {
            assert_eq!(*b, ((pos * 19 + 5) % 251) as u8);
            pos += 1;
        }
    }
    assert_eq!(pos, n);
    write.await.unwrap();
}
async fn one(raw: Tcp, is_server: bool, case: String) {
    let g = Supervisor::new(cfg());
    let case = case.as_str();
    let mut s = scope(
        &g,
        if case == "handshake_timeout" {
            150
        } else {
            10000
        },
    );
    if case == "tcp" || case.starts_with("tcp_") || case == "truncated_tcp" {
        let (r, w) = raw.split();
        transfer(r, w, case, &g).await;
        return;
    }
    let v = if case == "tls12" {
        Versions::V12
    } else {
        Versions::V13
    };
    let name = match case {
        "wrongname" => "bad.local",
        "ip" => "127.0.0.1",
        _ => "test.local",
    };
    let connect = async {
        if is_server {
            let (cert, key): (&[u8], &[u8]) = if case == "expired" {
                (
                    include_bytes!("../../fixtures/pki/expired.der"),
                    include_bytes!("../../fixtures/pki/expired-key.der"),
                )
            } else {
                (CERT, KEY)
            };
            server(cert, key, v, false)
                .unwrap()
                .accept(raw, &mut s)
                .await
        } else {
            let root: &[u8] = if case == "wrongca" {
                include_bytes!("../../fixtures/pki/wrong.der")
            } else {
                ROOT
            };
            profile(root, v, false)
                .connect(raw, ServerName::try_from(name).unwrap(), &mut s)
                .await
        }
    };
    let result = if case == "handshake_cancel" {
        interrupt(connect, &g).await
    } else {
        connect.await
    };
    if matches!(case, "handshake_timeout" | "handshake_cancel") {
        assert_eq!(
            result.err().unwrap().kind(),
            if case == "handshake_cancel" {
                K::Interrupted
            } else {
                K::TimedOut
            }
        );
        return;
    }
    if matches!(case, "wrongname" | "wrongca" | "expired" | "alpn") {
        let err = result.err().expect("invalid peer accepted");
        println!("rejected kind={:?} error={err}", err.kind());
        if !is_server && case != "alpn" {
            assert!(matches!(
                err.get_ref()
                    .and_then(|e| e.downcast_ref::<rustls::Error>()),
                Some(rustls::Error::InvalidCertificate(_))
            ));
        }
        return;
    }
    let (r, w) = binding(result.unwrap(), is_server, case, &mut s).await;
    transfer(r, w, case, &g).await;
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
        while let Some(r) = jobs.join_next().await {
            r.unwrap()
        }
        println!("PASS {case}");
    });
}
