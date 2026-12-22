#![forbid(unsafe_code)]
mod client;
mod control;
mod descriptors;
mod health;
mod ops;
mod relay;
mod resume;
mod server;
mod settings;
mod stripe;
mod tuning;
use settings::{Config, Security};
use std::{
    error::Error,
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Mutex, Weak},
    task::Poll,
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::{sleep, timeout},
};
use wssmux_smux::{Config as MuxConfig, Role, Session, Stream, Version};
use wssmux_transport::{Deadline, Listener, RuntimeConfig, Scope, Stop, Supervisor, Tcp, runtime};
use wssmux_websocket::{self as ws, Kind, Route};
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
#[cfg(all(target_os = "linux", target_env = "musl"))]
#[global_allocator]
static HEAP: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(all(feature = "profile-alloc", not(target_env = "musl")))]
#[global_allocator]
static COUNTS: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;
enum Side<A, B> {
    First(A),
    Second(B),
}
async fn either<A: Future, B: Future>(a: A, b: B) -> Side<A::Output, B::Output> {
    let mut a = pin!(a);
    let mut b = pin!(b);
    poll_fn(|cx| {
        if let Poll::Ready(x) = a.as_mut().poll(cx) {
            return Poll::Ready(Side::First(x));
        }
        b.as_mut().poll(cx).map(Side::Second)
    })
    .await
}
fn owner() -> Supervisor {
    Supervisor::new(RuntimeConfig::new(1, 1).unwrap())
}
fn scope(stop: Stop, seconds: u64) -> Scope {
    Scope::new(stop, Deadline::after(Duration::from_secs(seconds)).unwrap())
}
async fn finish(tasks: &mut JoinSet<()>) {
    if timeout(Duration::from_secs(5), async {
        while let Some(done) = tasks.join_next().await {
            if let Err(err) = done {
                eprintln!("task error {err}")
            }
        }
    })
    .await
    .is_err()
    {
        eprintln!("shutdown grace elapsed");
        tasks.shutdown().await
    }
}
const SLOT_GRACE: Duration = Duration::from_millis(250);

// A deadline is assigned once, at control loss. Reconnecting cannot
// extend it. Every data owner observes the same cancellation and deadline.
struct Generation {
    end: Supervisor,
    deadline: std::sync::OnceLock<tokio::time::Instant>,
}

impl Generation {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            end: owner(),
            deadline: Default::default(),
        })
    }

    fn retire(&self, limit: Duration) {
        self.deadline
            .get_or_init(|| tokio::time::Instant::now() + limit);
        self.end.request_stop();
    }

    async fn drain(&self, app: &App, session: &Session, idle: impl Future<Output = ()>) {
        if let Some(&due) = self.deadline.get() {
            let drained = async {
                idle.await;
                // A lost peer must not pin an empty generation indefinitely.
                let _ = timeout(Duration::from_secs(2), session.finish_drain()).await;
            };
            // Zero keeps the retirement timestamp for ordering and accounting.
            // Shutdown, carrier eviction and transport failure still cancel the wait.
            let work = either(drained, session.closed());
            if app.cfg.drain.is_zero() {
                let expiry = async {
                    let interval = app.cfg.drain_idle;
                    if interval.is_zero() {
                        return std::future::pending::<()>().await;
                    }
                    let mut progress = session.progress();
                    loop {
                        sleep(interval).await;
                        let next = session.progress();
                        if progress == next && !session.recovering() {
                            return;
                        }
                        progress = next;
                    }
                };
                let _ = app.halt.token().until(either(work, expiry)).await;
            } else {
                let _ = app
                    .halt
                    .token()
                    .until(tokio::time::timeout_at(due, work))
                    .await;
            }
        }
    }
}

struct Tracked {
    route: Option<Arc<std::sync::atomic::AtomicUsize>>,
    session: Weak<Session>,
    generation: Weak<Generation>,
}

#[test]
fn generation_retirement_keeps_first_deadline() {
    let generation = Generation::new();
    let before = tokio::time::Instant::now();
    generation.retire(Duration::from_secs(180));
    let deadline = *generation.deadline.get().unwrap();
    assert!(deadline >= before + Duration::from_secs(180));
    assert!(deadline <= tokio::time::Instant::now() + Duration::from_secs(180));
    generation.retire(Duration::from_secs(900));
    assert_eq!(generation.deadline.get(), Some(&deadline));
}

// Bound overlap across all control generations.
fn carrier_limit(sessions: usize) -> usize {
    sessions + sessions.min(8)
}

struct App {
    registry: resume::Registry,
    resume_retry: Mutex<client::Retry>,
    carriers: Semaphore,
    handshakes: Semaphore,
    fresh_handshakes: Semaphore,
    backend_dials: Semaphore,
    backend_pacer: relay::Pacer,
    pressure: tokio::sync::watch::Sender<bool>,
    cfg: Config,
    metrics: ops::Metrics,
    halt: Supervisor,
    maintenance: std::sync::atomic::AtomicBool,
    users: Arc<Semaphore>,
    budget: descriptors::Budget,
    grants: relay::Grants,
    backends: relay::Backends,
    #[cfg(feature = "diagnostics")]
    trace: bool,
    sessions: Mutex<Vec<Tracked>>,
}
impl App {
    fn in_maintenance(&self) -> bool {
        self.maintenance.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn report_peer(&self, peer: Option<std::net::SocketAddr>) {
        self.metrics.peer(peer, self);
    }

    fn record_slots(&self) {
        let used = carrier_limit(self.cfg.sessions) - self.carriers.available_permits();
        self.metrics
            .carrier_slots_peak
            .fetch_max(used, std::sync::atomic::Ordering::Relaxed);
    }

    // Only sacrifice an active link if every slot belongs to a retiring
    // session. Serialize selection with registration. A closing session or
    // in-flight handshake must release its slot before another eviction.
    fn make_room(&self) {
        let all = self.sessions.lock().unwrap();
        let limit = carrier_limit(self.cfg.sessions);
        if self.carriers.available_permits() != 0 {
            return;
        }
        let mut candidates = Vec::new();
        for entry in all.iter() {
            let Some(session) = entry.session.upgrade() else {
                continue;
            };
            let status = session.status();
            if status.error.is_some() {
                continue;
            }
            let Some(generation) = entry.generation.upgrade() else {
                return;
            };
            let Some(&due) = generation.deadline.get() else {
                return;
            };
            candidates.push((status.active, due, session));
        }
        if candidates.len() == limit
            && let Some((_, _, victim)) = candidates
                .into_iter()
                .min_by_key(|(active, due, _)| (*active, *due))
        {
            victim.evict();
            self.metrics
                .pressure_retirements
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn start(
        self: &Arc<Self>,
        up: ws::Upgraded,
        role: Role,
        generation: &Arc<Generation>,
        route: Option<usize>,
    ) -> Result<Arc<Session>> {
        let mut cfg = MuxConfig::new(up.info.version, true);
        cfg.max_streams = self.cfg.max.max(self.cfg.per);
        if up.info.data_heartbeat_4s {
            cfg.keepalive = Some((Duration::from_secs(4), Duration::from_secs(12)));
        }
        cfg.frame = self.cfg.frame;
        cfg.receive = self.cfg.receive;
        cfg.stream = self.cfg.stream;
        cfg.policy = wssmux_smux::Policy::Short;
        let route = route.map(|i| Arc::new(std::sync::atomic::AtomicUsize::new(i)));
        let track = self.cfg.load_aware || self.cfg.stripe_adaptive || self.cfg.health;
        let s = Arc::new(if up.info.ticket.is_some() {
            resume::start(self.clone(), up, role, cfg, route.clone(), track)?
        } else {
            Session::start_with_load_tracking(up, role, cfg, track)?
        });
        let mut all = self.sessions.lock().unwrap();
        all.retain(|v| v.session.strong_count() > 0);
        all.push(Tracked {
            route,
            session: Arc::downgrade(&s),
            generation: Arc::downgrade(generation),
        });
        Ok(s)
    }
}
async fn run(app: Arc<App>) -> Result<()> {
    if app.cfg.role == "server" {
        server::serve(app).await
    } else {
        client::connect(app).await
    }
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["version"] || args == ["--version"] {
        println!("wssmux {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if args == ["--help"] || args.is_empty() {
        println!(
            "wssmux server|client|check|status|ready|tunnel-ready|probe --config FILE\nwssmux version"
        );
        return Ok(());
    }
    let [cmd, flag, path] = args.as_slice() else {
        return Err("expected COMMAND --config FILE".into());
    };
    if flag != "--config" {
        return Err("expected --config".into());
    }
    let f = settings::read(path)?;
    let mut snapshot = None;
    if matches!(cmd.as_str(), "status" | "ready" | "tunnel-ready") {
        let path = f
            .status_file
            .as_deref()
            .ok_or("no status_file configured")?;
        if !path.ends_with(".json") {
            return Err("invalid status path".into());
        }
        let data = std::fs::read_to_string(path)?;
        let v: serde_json::Value = serde_json::from_str(&data)?;
        if v["wssmux"] != true || v["role"] != f.role {
            return Err("invalid status".into());
        }
        if cmd != "status" {
            ops::ready(&v)?;
        }
        if cmd != "ready" || f.role != "client" {
            println!("{data}");
            return Ok(());
        }
        snapshot = Some((data, v));
    }
    let mut cfg = Config::parse(f.clone())?;
    #[cfg(unix)]
    if cmd == "systemd-reload" {
        return ops::reload_service(&cfg);
    }
    if cmd == "check" {
        println!("valid {}", cfg.role);
        return Ok(());
    }
    if cmd != &cfg.role && !(matches!(cmd.as_str(), "probe" | "ready") && cfg.role == "client") {
        return Err("command and config role mismatch".into());
    }
    let rt = runtime(RuntimeConfig::new(cfg.workers, cfg.max)?)?;
    let budget = descriptors::Budget::detect(&cfg)?;
    if cfg.role == "client" || cfg.negotiate || cfg.opts.stripe {
        cfg.opts.capacity = Some(ws::Capacity {
            sessions: cfg.sessions,
            users: budget.users,
        });
    }
    if budget.users < cfg.max {
        eprintln!(
            "{}",
            serde_json::json!({"event":"fd_limit_clamped","configured":cfg.max,
                "effective":budget.users,"soft":budget.soft})
        );
    }
    let app = Arc::new(App {
        registry: resume::Registry::default(),
        resume_retry: Mutex::default(),
        carriers: Semaphore::new(carrier_limit(cfg.sessions)),
        handshakes: Semaphore::new(8),
        // Keep one of the eight handshake permits available for recovery.
        fresh_handshakes: Semaphore::new(7),
        backend_dials: Semaphore::new(cfg.backend_parallel),
        backend_pacer: relay::Pacer::default(),
        pressure: tokio::sync::watch::Sender::new(false),
        metrics: ops::Metrics::default(),
        grants: relay::Grants::new(),
        backends: relay::Backends::default(),
        #[cfg(feature = "diagnostics")]
        trace: std::env::var("WSSMUX_TRACE").as_deref() == Ok("1"),
        users: Arc::new(Semaphore::new(budget.users)),
        maintenance: Default::default(),
        budget,
        cfg,
        halt: owner(),
        sessions: Mutex::new(Vec::new()),
    });
    rt.block_on(async {
        if let Some((data, v)) = snapshot {
            relay::check_backends(&app).await?;
            ops::ready(&v)?;
            println!("{data}");
            return Ok(());
        }
        if cmd == "probe" {
            let (up, index) = client::dial(&app, "/probe", app.halt.token(), 0).await?;
            if let Some(ms) = health::measure(up, app.halt.token(), app.cfg.dial).await? {
                println!("16384 bytes in {ms:.2} ms");
            }
            println!("verified {}", app.cfg.hubs[index]);
            return Ok(());
        }
        ops::serve(app, path, &f).await
    })
}
