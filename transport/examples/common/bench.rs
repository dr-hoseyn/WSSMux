#[allow(dead_code)]
#[path = "mod.rs"]
mod common;
use common::*;
use std::{env, net::SocketAddr, time::Instant};
use wssmux_transport::{tls::*, *};

type Counter = fn() -> (usize, usize);
async fn connect(addr: SocketAddr, client: Option<&Client>, s: &mut Scope) -> (Rx, Tx) {
    let socket = Tcp::connect(addr, s).await.unwrap();
    match client {
        Some(c) => c
            .connect(socket, "test.local".try_into().unwrap(), s)
            .await
            .unwrap()
            .split(),
        None => socket.split(),
    }
}
async fn close(r: &mut Rx, w: &mut Tx, s: &mut Scope) {
    w.finish(s).await.unwrap();
    assert_eq!(r.read(&mut [0], s).await.unwrap(), 0);
}
pub fn run(sample: Option<Counter>) {
    let cfg = RuntimeConfig::new(2, 1).unwrap();
    let rt = runtime(cfg).unwrap();
    rt.block_on(async {
        let args: Vec<_> = env::args().collect();
        let addrs: Vec<SocketAddr> = args[1].split(',').map(|x| x.parse().unwrap()).collect();
        assert!(addrs.iter().all(|x| x.ip().is_loopback()));
        let tls = (args[2] == "tls").then(|| profile(ROOT, Versions::V13, false));
        let churn = args[3] == "churn";
        let seconds: u64 = args[4].parse().unwrap();
        let g = Supervisor::new(cfg);
        let mut s = scope(&g, 45_000);
        let mut persistent = if churn {
            None
        } else {
            Some(connect(addrs[0], tls.as_ref(), &mut s).await)
        };
        let data = vec![0x5a; if churn { 64 } else { 1 << 20 }];
        let mut histogram = vec![0u64; 200_001];
        let mut ack = [0u8; 64];
        let mut n = 0usize;
        let stats = sample.unwrap_or(|| (0, 0));
        let base = stats();
        let t = Instant::now();
        while t.elapsed().as_secs() < seconds {
            let tick = Instant::now();
            if churn {
                persistent = Some(connect(addrs[n % addrs.len()], tls.as_ref(), &mut s).await);
            }
            let (r, w) = persistent.as_mut().unwrap();
            send(w, &data, &mut s).await.unwrap();
            exact(r, &mut ack, &mut s).await.unwrap();
            assert_eq!(ack, [0x5a; 64]);
            if churn {
                close(r, w, &mut s).await;
                persistent = None;
            }
            histogram[tick.elapsed().as_micros().min(200000) as usize] += 1;
            n += 1;
        }
        let elapsed = t.elapsed().as_nanos();
        let end = stats();
        if let Some((mut r, mut w)) = persistent {
            close(&mut r, &mut w, &mut s).await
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
