#[allow(dead_code)]
#[path = "mod.rs"]
mod keys;
use keys::*;
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, watch},
    task::JoinSet,
    time::sleep,
};
use wssmux_smux::{Config, Policy, Role, Session, Stream, Version};
use wssmux_transport::{tls::Versions, *};
use wssmux_websocket::{self as ws, Link, Options};

fn runtime_cfg() -> RuntimeConfig {
    RuntimeConfig::new(2, 8).unwrap()
}
pub struct Pair {
    a: Session,
    b: Session,
    gate: Mutex<()>,
    start: Instant,
    stages: [u128; 4],
}
struct Flow {
    a: Stream,
    b: Stream,
}
impl Pair {
    pub async fn new(cfg: Config) -> Self {
        let l = Listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let g = Supervisor::new(runtime_cfg());
        let mut s = scope(&g, 12000);
        let mut t = scope(&g, 12000);
        let start = Instant::now();
        let a = Tcp::connect(l.local_addr().unwrap(), &mut s).await.unwrap();
        let b = l.accept(&mut t).await.unwrap();
        let tcp = start.elapsed().as_nanos();
        let opts = Options {
            version: Some(cfg.version),
            floor: Some(4),
            idle: cfg.secure,
            admission: cfg.secure,
            ..Options::default()
        };
        let token = "public-stage6-fixture";
        let server_job = tokio::spawn(async move {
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
            let tls = start.elapsed().as_nanos();
            let up = ws::accept(link, token, opts, &mut t)
                .await
                .unwrap()
                .admit(true, &mut t)
                .await
                .unwrap();
            let ws = start.elapsed().as_nanos();
            (Session::start(up, Role::Client, cfg).unwrap(), tls, ws)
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
        let up = ws::connect(
            link,
            "test.local",
            "/tunnel/0123456789abcdef01234567",
            token,
            opts,
            &mut s,
        )
        .await
        .unwrap();
        let b = Session::start(up, Role::Server, cfg).unwrap();
        let (a, tls, ws) = server_job.await.unwrap();
        Self {
            a,
            b,
            start,
            stages: [tcp, tls, ws, start.elapsed().as_nanos()],
            gate: Mutex::new(()),
        }
    }
    async fn open(&self) -> Flow {
        let _turn = self.gate.lock().await;
        let a = self.a.open().await.unwrap();
        let b = self.b.accept().await.unwrap();
        assert_eq!(a.id(), b.id());
        Flow { a, b }
    }
    async fn close(&self) {
        self.a.close();
        self.b.close();
        for s in [&self.a, &self.b] {
            s.shutdown().await.unwrap();
            let st = s.status();
            assert_eq!(
                (st.active, st.ready, st.buffered, st.payloads),
                (0, 0, 0, 0)
            )
        }
    }
}
async fn read(s: &Stream, mut data: &mut [u8]) {
    while !data.is_empty() {
        let n = s.read(data).await.unwrap();
        assert!(n > 0);
        data = &mut data[n..]
    }
}
impl Flow {
    async fn exchange(&self, data: &[u8], buf: &mut [u8]) {
        self.a.write_all(data).await.unwrap();
        read(&self.b, buf).await;
        assert_eq!(buf, data);
        self.b.write_all(buf).await.unwrap();
        read(&self.a, buf).await;
        assert_eq!(buf, data)
    }
    async fn close(&self) {
        self.a.close_write().await.unwrap();
        self.b.close_write().await.unwrap();
        for s in [&self.a, &self.b] {
            assert_eq!(s.read(&mut [0]).await.unwrap(), 0)
        }
    }
}

async fn recovery(p: &Pair, n: usize, releases: usize) {
    let fast = p.open().await;
    for epoch in 0..releases {
        let size = (32 << 20) / n;
        let mut flows = Vec::new();
        let mut tasks = JoinSet::new();
        let (gate, _) = watch::channel(false);
        for j in 0..n {
            let f = Arc::new(p.open().await);
            f.a.write_all(&[1]).await.unwrap();
            read(&f.b, &mut [0]).await;
            let data = Arc::new(vec![j as u8 + 17; size]);
            let mut buf = vec![0; size];
            let send = f.clone();
            let msg = data.clone();
            tasks.spawn(async move {
                send.a.write_all(&msg).await.unwrap();
                (Instant::now(), None)
            });
            let recv = f.clone();
            let mut go = gate.subscribe();
            tasks.spawn(async move {
                go.changed().await.unwrap();
                read(&recv.b, &mut buf).await;
                (Instant::now(), Some((data, buf)))
            });
            flows.push(f)
        }
        let until = Instant::now() + Duration::from_secs(4);
        while p.b.status().buffered != n as u32 * 262143 {
            assert!(Instant::now() < until);
            sleep(Duration::from_millis(1)).await
        }
        let probe = [77; 64];
        let mut out = [0; 64];
        fast.exchange(&probe, &mut out).await;
        sleep(Duration::from_millis(250)).await;
        let used = p.b.status().buffered;
        assert_eq!(used, n as u32 * 262143);
        assert!(tasks.try_join_next().is_none());
        let mut samples = Vec::with_capacity(200);
        let release = Instant::now();
        gate.send(true).unwrap();
        for i in 0..200 {
            let target = release + Duration::from_micros(500 * i);
            if target > Instant::now() {
                tokio::time::sleep_until(target.into()).await
            }
            let before = Instant::now();
            fast.exchange(&probe, &mut out).await;
            let at = Instant::now();
            samples.push((
                (before - release).as_nanos(),
                (at - before).as_nanos(),
                (at - target).as_nanos(),
            ))
        }
        let mut end = release;
        while let Some(t) = tasks.join_next().await {
            let (stamp, check) = t.unwrap();
            end = end.max(stamp);
            if let Some((a, b)) = check {
                assert_eq!(a.as_slice(), b)
            }
        }
        for f in flows {
            f.close().await
        }
        println!(
            "R {epoch} {n} {used} {} {}",
            (32 << 20) - used,
            (end - release).as_nanos()
        );
        for (i, (a, b, c)) in samples.into_iter().enumerate() {
            println!("S {epoch} {i} {a} {b} {c}")
        }
    }
    fast.close().await
}

type Count = fn() -> (usize, usize);
async fn score(counter: Option<Count>) {
    let args: Vec<_> = env::args().collect();
    let kind = args[2].as_str();
    let secs = args[3].parse::<usize>().unwrap();
    let policy = args[5].as_str();
    assert_eq!(counter.is_some(), args[4] == "true");
    let mut cfg = Config::new(Version::V2, args[1] == "wss");
    cfg.keepalive = None;
    cfg.policy = match policy {
        "Short" => Policy::Short,
        "Batch" => Policy::Batch,
        _ => Policy::RoundRobin,
    };
    cfg.reuse = policy != "NoReuse";
    if matches!(
        policy,
        "Base" | "Cache" | "Prefix" | "Burst" | "Pair" | "Batch"
    ) {
        cfg.cache_rx = matches!(policy, "Cache" | "Pair");
        cfg.pack_prefix = matches!(policy, "Prefix" | "Pair");
        cfg.group = if policy == "Burst" { 5 } else { 1 };
    }
    if kind == "setup9" {
        setup9(cfg, secs).await;
        return;
    }
    let pair = if kind == "restart" {
        None
    } else {
        Some(Arc::new(Pair::new(cfg).await))
    };
    if kind.starts_with("pure")
        || matches!(
            kind,
            "wide" | "deep" | "slow" | "churn9" | "cold" | "touched"
        )
    {
        let p = pair.unwrap();
        scenario9(p.clone(), kind, secs).await;
        #[cfg(feature = "diagnostics")]
        for s in [&p.a, &p.b] {
            println!("Q {:?}", s.status());
        }
        p.close().await;
        return;
    }
    if let Some(num) = kind.strip_prefix("recover") {
        let p = pair.unwrap();
        recovery(&p, num.parse().unwrap(), secs).await;
        #[cfg(feature = "diagnostics")]
        for s in [&p.a, &p.b] {
            println!("Q {:?}", s.status());
        }
        p.close().await;
        return;
    }
    let (count, workers, dynamic) = match kind {
        "multi" => (4, 4, 0),
        "many256" => (256, 64, 4),
        "many2048" => (2048, 64, 4),
        "many" => (1024, if policy == "Direct" { 1024 } else { 64 }, 4),
        "mix" => (10, 10, 0),
        "churn" => (0, 0, 8),
        "restart" => (0, 0, 1),
        _ => (1, 1, 0),
    };
    let mut flows = Vec::new();
    for _ in 0..count {
        flows.push(pair.as_ref().unwrap().open().await)
    }
    let flows = Arc::new(flows);
    let hist: Arc<Vec<_>> = Arc::new((0..=200000).map(|_| AtomicU64::new(0)).collect());
    let mut jobs = JoinSet::new();
    let (start, _) = watch::channel(None::<Instant>);
    for i in 0..workers + dynamic {
        let heavy = kind == "one" || kind == "multi" || kind == "mix" && i < 2;
        let size = if heavy {
            131072
        } else if i < workers && kind.starts_with("many") {
            [64, 256, 1024, 4096][i % 4]
        } else {
            64
        };
        let mixed = kind == "mix";
        let restart = kind == "restart";
        let fs = flows.clone();
        let p = pair.clone();
        let h = hist.clone();
        let mut ready = start.subscribe();
        jobs.spawn(async move {
            let data = Arc::new(vec![(i % 251 + 1) as u8; size]);
            let mut buf = vec![0; size];
            let peer = if heavy {
                let fs = fs.clone();
                let data = data.clone();
                Some(tokio::spawn(async move {
                    let b = &fs[i].b;
                    let mut dst = vec![0; size];
                    loop {
                        let n = b.read(&mut dst[..size / 2]).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        read(b, &mut dst[n..size / 2]).await;
                        b.write_all(&data).await.unwrap();
                        read(b, &mut dst[size / 2..]).await;
                        assert_eq!(data.as_slice(), dst)
                    }
                    b.close_write().await.unwrap()
                }))
            } else {
                None
            };
            ready.changed().await.unwrap();
            let begin = ready.borrow().unwrap();
            let mut idx = i;
            let mut calls = 0u64;
            while begin.elapsed().as_secs() < secs as u64 {
                let tick = Instant::now();
                if heavy {
                    fs[i].a.write_all(&data).await.unwrap();
                    read(&fs[i].a, &mut buf).await;
                    assert_eq!(buf, data.as_slice())
                } else if i >= workers {
                    let q = if restart {
                        Arc::new(Pair::new(cfg).await)
                    } else {
                        p.as_ref().unwrap().clone()
                    };
                    let f = q.open().await;
                    f.exchange(&data, &mut buf).await;
                    f.close().await;
                    if restart {
                        q.close().await
                    }
                } else {
                    fs[idx].exchange(&data, &mut buf).await;
                    idx = (idx + workers) % count
                }
                if !heavy || !mixed {
                    h[tick.elapsed().as_micros().min(200000) as usize]
                        .fetch_add(1, Ordering::Relaxed);
                }
                calls += 1;
            }
            if let Some(t) = peer {
                fs[i].a.close_write().await.unwrap();
                t.await.unwrap();
                assert_eq!(fs[i].a.read(&mut [0]).await.unwrap(), 0)
            }
            (calls * 2 * size as u64, if heavy { calls } else { 0 })
        });
    }
    let stats = counter.unwrap_or(|| (0, 0));
    let base = stats();
    let begin = Instant::now();
    start.send(Some(begin)).unwrap();
    let tasks = if counter.is_some() {
        sleep(Duration::from_millis(200)).await;
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    } else {
        0
    };
    let (mut volume, mut bulk) = (0, 0);
    while let Some(t) = jobs.join_next().await {
        let (a, b) = t.unwrap();
        volume += a;
        bulk += b
    }
    let elapsed = begin.elapsed().as_nanos();
    let end = stats();
    #[allow(unused_mut)]
    let mut d = [0u64; 5];
    #[cfg(feature = "diagnostics")]
    if let Some(p) = &pair {
        for s in [&p.a, &p.b] {
            let x = s.status().counters;
            if std::env::var_os("S7_DETAIL").is_some() {
                println!(
                    "DIAG {} {} {} {} {} {} {} {} {} {} {} {} {}",
                    x.locks,
                    x.lock_ns,
                    x.queued_ns,
                    x.output_ns,
                    x.busy_ns,
                    x.credit_ns,
                    x.full_ns,
                    x.packets,
                    x.small,
                    x.payload_bytes,
                    x.grows,
                    x.copy_ns,
                    x.build_ns
                )
            }
            d[0] += x.wakes;
            d[1] += x.turns;
            d[2] += x.batches;
            d[3] += x.reused;
            d[4] = d[4].max(x.peak_ready as u64)
        }
    }
    println!(
        "TOTAL {elapsed} {volume} {bulk} {} {} {tasks} {} {} {} {} {}",
        end.0 - base.0,
        end.1 - base.1,
        d[0],
        d[1],
        d[2],
        d[3],
        d[4]
    );
    for (i, v) in hist.iter().enumerate() {
        let n = v.load(Ordering::Relaxed);
        if n != 0 {
            println!("H {i} {n}")
        }
    }
    if let Some(p) = pair {
        p.close().await
    }
}
pub fn run(sample: Option<Count>) {
    runtime(runtime_cfg()).unwrap().block_on(score(sample))
}
// Release all readers together. The clock stops at the last completed
// payload, independently of the probe schedule and any auxiliary churn.
async fn scenario9(p: Arc<Pair>, kind: &str, releases: usize) {
    let pure = kind.starts_with("pure");
    let n = if pure {
        kind[4..].parse().unwrap()
    } else {
        match kind {
            "deep" => 256,
            "wide" => 64,
            _ => 4,
        }
    };
    let size = (32 << 20) / n;
    let slow = kind == "slow";
    let stale = n == 256;
    let queued = if stale { 65535 } else { 262143 };
    let fast = if pure { None } else { Some(p.open().await) };
    for epoch in 0..releases {
        let mut flows = Vec::new();
        let mut tasks = JoinSet::new();
        let (gate, _) = watch::channel(false);
        for j in 0..n {
            let f = Arc::new(p.open().await);
            f.a.write_all(&[1]).await.unwrap();
            read(&f.b, &mut [0]).await;
            let data = Arc::new(vec![(j % 251 + 1) as u8; size]);
            let send = f.clone();
            let payload = data.clone();
            let mut release = gate.subscribe();
            tasks.spawn(async move {
                if stale {
                    send.a.write_all(&payload[..queued]).await.unwrap();
                    release.changed().await.unwrap();
                    send.a.write_all(&payload[queued..]).await.unwrap();
                } else {
                    send.a.write_all(&payload).await.unwrap();
                }
                (Instant::now(), None)
            });
            let recv = f.clone();
            let mut buf = vec![0; size];
            if kind == "touched" {
                for b in buf.iter_mut().step_by(4096) {
                    *b = 255
                }
            }
            let mut go = gate.subscribe();
            tasks.spawn(async move {
                go.changed().await.unwrap();
                if slow && j == 0 {
                    for block in buf.chunks_mut(65536) {
                        sleep(Duration::from_millis(1)).await;
                        read(&recv.b, block).await;
                    }
                } else {
                    read(&recv.b, &mut buf).await;
                }
                (Instant::now(), Some((data, buf)))
            });
            flows.push(f);
        }
        let until = Instant::now() + Duration::from_secs(8);
        while p.b.status().buffered != (n * queued) as u32 {
            assert!(Instant::now() < until);
            sleep(Duration::from_millis(1)).await
        }
        let probe = [77; 64];
        let mut out = [0; 64];
        if let Some(f) = &fast {
            f.exchange(&probe, &mut out).await;
        }
        sleep(Duration::from_millis(250)).await;
        let used = p.b.status().buffered;
        assert_eq!(used, (n * queued) as u32);
        assert!(tasks.try_join_next().is_none());
        let mut samples = Vec::with_capacity(200);
        let churn = if kind == "churn9" {
            let pair = p.clone();
            let mut signal = gate.subscribe();
            Some(tokio::spawn(async move {
                signal.changed().await.unwrap();
                for _ in 0..64 {
                    let tmp = pair.open().await;
                    tmp.exchange(&[31; 64], &mut [0; 64]).await;
                    tmp.close().await;
                }
            }))
        } else {
            None
        };
        let q = p.a.status();
        let faults = || -> u64 {
            if matches!(kind, "cold" | "touched") {
                std::fs::read_to_string("/proc/self/stat")
                    .unwrap()
                    .split_whitespace()
                    .nth(9)
                    .unwrap()
                    .parse()
                    .unwrap()
            } else {
                0
            }
        };
        let base = faults();
        let release = Instant::now();
        gate.send(true).unwrap();
        for i in 0..if pure { 0 } else { 200 } {
            let target = release + Duration::from_micros(500 * i);
            if target > Instant::now() {
                tokio::time::sleep_until(target.into()).await
            }
            let before = Instant::now();
            fast.as_ref().unwrap().exchange(&probe, &mut out).await;
            let at = Instant::now();
            samples.push((
                (before - release).as_nanos(),
                (at - before).as_nanos(),
                (at - target).as_nanos(),
            ))
        }
        let mut sr = release;
        let mut rr = release;
        let mut results = Vec::with_capacity(n);
        while let Some(t) = tasks.join_next().await {
            let (stamp, verify) = t.unwrap();
            if let Some((a, b)) = verify {
                rr = rr.max(stamp);
                results.push((a, b));
            } else {
                sr = sr.max(stamp)
            }
        }
        if let Some(t) = churn {
            t.await.unwrap();
        }
        let count = faults() - base;
        for (a, b) in results {
            assert_eq!(a.as_slice(), b)
        }
        for f in flows {
            f.close().await
        }
        println!(
            "R {epoch} {n} {used} {} {}",
            (32 << 20) - used,
            (rr.max(sr) - release).as_nanos()
        );
        println!(
            "D {epoch} {} {} {} {}",
            (sr - release).as_nanos(),
            (rr - release).as_nanos(),
            q.ready,
            q.payloads
        );
        if matches!(kind, "cold" | "touched") {
            println!("F {epoch} {count}")
        }
        for (i, (a, b, c)) in samples.into_iter().enumerate() {
            println!("S {epoch} {i} {a} {b} {c}")
        }
    }
    if let Some(f) = fast {
        f.close().await
    }
}
async fn setup9(cfg: Config, n: usize) {
    for epoch in 0..=n {
        let mut group = JoinSet::new();
        for id in 0..4 {
            group.spawn(async move {
                let p = Pair::new(cfg).await;
                let flow = p.open().await;
                let opened = p.start.elapsed().as_nanos();
                flow.exchange(&[1; 64], &mut [0; 64]).await;
                let usable = p.start.elapsed().as_nanos();
                flow.close().await;
                p.close().await;
                (id, p.stages, opened, usable)
            });
        }
        while let Some(t) = group.join_next().await {
            let (id, [tcp, tls, ws, mux], open, usable) = t.unwrap();
            println!("A {epoch} {id} {tcp} {tls} {ws} {mux} {open} {usable}");
        }
    }
}
