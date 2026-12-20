#[allow(dead_code)]
#[path = "mod.rs"]
mod common;
use common::*;
use std::{env, net::SocketAddr, time::Instant};
use wssmux_transport::{tls::*, *};

type Counter = fn() -> (usize, usize);
use wssmux_websocket::{Kind, Link, Options, Socket};
async fn open(addr: SocketAddr, client: Option<&Client>, s: &mut Scope) -> Socket {
    let socket = Tcp::connect(addr, s).await.unwrap();
    let link = match client {
        Some(c) => Link::secure(
            c.connect(socket, "test.local".try_into().unwrap(), s)
                .await
                .unwrap(),
            false,
        )
        .unwrap(),
        None => Link::plain(socket),
    };
    wssmux_websocket::connect(
        link,
        "test.local",
        "/tunnel/perf",
        "public-test",
        Options::default(),
        s,
    )
    .await
    .unwrap()
    .framed()
    .unwrap()
}
pub fn run(sample: Option<Counter>) {
    let cfg = RuntimeConfig::new(2, 1).unwrap();
    let rt = runtime(cfg).unwrap();
    rt.block_on(async {
        let args: Vec<_> = env::args().collect();
        let addrs: Vec<SocketAddr> = args[1].split(',').map(|x| x.parse().unwrap()).collect();
        assert!(addrs.iter().all(|x| x.ip().is_loopback()));
        let tls = (args[2] == "wss").then(|| profile(ROOT, Versions::V13, false));
        let churn = args[3] == "churn";
        let seconds: u64 = args[4].parse().unwrap();
        let g = Supervisor::new(cfg);
        let mut s = scope(&g, 45_000);
        let mut persistent = if churn {
            None
        } else {
            Some(open(addrs[0], tls.as_ref(), &mut s).await)
        };
        let data = vec![
            0x5a;
            match args[3].as_str() {
                "bulk" => 1 << 20,
                "frag" => 16384,
                _ => 64,
            }
        ];
        let mut histogram = vec![0u64; 200_001];
        let mut ack = [0u8; 125];
        let mut n = 0usize;
        let stats = sample.unwrap_or(|| (0, 0));
        let base = stats();
        let t = Instant::now();
        while t.elapsed().as_secs() < seconds {
            let tick = Instant::now();
            if churn {
                persistent = Some(open(addrs[n % addrs.len()], tls.as_ref(), &mut s).await);
            }

            let c = persistent.as_mut().unwrap();
            let ping = args[3] == "ping";
            let block = if args[3] == "frag" { 4096 } else { 65544 };
            for (i, d) in data.chunks(block).enumerate() {
                let k = if ping {
                    Kind::Ping
                } else if i > 0 {
                    Kind::Continuation
                } else {
                    Kind::Binary
                };
                c.writer
                    .send(k, (i + 1) * block >= data.len(), d, &mut s)
                    .await
                    .unwrap();
            }
            if ping {
                let chunk = c.next(&mut ack, &mut s).await.unwrap();
                assert_eq!((chunk.kind, &ack[..chunk.len]), (Kind::Pong, &data[..]));
            }
            let mut used = 0;
            loop {
                let chunk = c.next(&mut ack, &mut s).await.unwrap();
                assert_eq!(chunk.kind, Kind::Binary);
                assert!(ack[..chunk.len].iter().all(|b| *b == 0x5a));
                used += chunk.len;
                if chunk.message_end {
                    break;
                }
            }
            assert_eq!(used, 64);
            if churn {
                c.shutdown(1000, &mut s).await.unwrap();
                persistent = None;
            }
            histogram[tick.elapsed().as_micros().min(200000) as usize] += 1;
            n += 1;
        }
        let elapsed = t.elapsed().as_nanos();
        let end = stats();
        if let Some(mut c) = persistent {
            c.shutdown(1000, &mut s).await.unwrap()
        }
        println!(
            "SUMMARY {n} {elapsed} {} {}",
            end.0 - base.0,
            end.1 - base.1
        );
        for (i, v) in histogram.iter().enumerate() {
            if *v > 0 {
                println!("H {i} {v}")
            }
        }
    });
}
