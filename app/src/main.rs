#![forbid(unsafe_code)]
// Service diagnostics must not terminate the task when a log sink fills
// or closes. Keep command output on the normal stdout path.
fn log_line(mut sink: impl std::io::Write, line: std::fmt::Arguments<'_>) {
    let _ = writeln!(sink, "{line}");
}

fn prefixed_hex(prefix: &str, data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(prefix.len() + 2 * data.len());
    out.push_str(prefix);
    for &byte in data {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 15) as usize] as char);
    }
    out
}

macro_rules! log_event {
    ($($arg:tt)*) => {
        crate::log_line(std::io::stderr(), format_args!($($arg)*))
    };
}

#[cfg(feature = "diagnostics")]
macro_rules! trace_line {
    ($($arg:tt)*) => {
        crate::log_line(std::io::stdout(), format_args!($($arg)*))
    };
}

mod client;
mod control;
mod descriptors;
mod elastic;
mod health;
mod ops;
mod relay;
mod resolver;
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
#[cfg(all(
    target_os = "linux",
    any(
        target_env = "musl",
        all(
            target_env = "gnu",
            feature = "compact-heap",
            not(feature = "profile-alloc")
        )
    )
))]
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
// Tokio normally polls work before its timer. Do not start or resume an
// expired operation, or accept a result that crossed the deadline in poll.
async fn within_deadline<F: Future>(
    end: tokio::time::Instant,
    work: F,
) -> std::io::Result<F::Output> {
    let mut timed = pin!(tokio::time::timeout_at(end, work));
    poll_fn(|cx| {
        if tokio::time::Instant::now() >= end {
            return Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()));
        }
        match timed.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(value)) if tokio::time::Instant::now() < end => Poll::Ready(Ok(value)),
            Poll::Ready(_) => Poll::Ready(Err(std::io::ErrorKind::TimedOut.into())),
        }
    })
    .await
}

fn owner() -> Supervisor {
    Supervisor::new(RuntimeConfig::new(1, 1).unwrap())
}
fn scope(stop: Stop, seconds: u64) -> Scope {
    Scope::new(stop, Deadline::after(Duration::from_secs(seconds)).unwrap())
}
// A peer close is final even when a partial write prevents a reply.
async fn acknowledge_close(stop: Stop, writer: &mut ws::Writer, payload: &[u8]) {
    let mut ctx = scope(stop, 1);
    let _ = timeout(
        Duration::from_millis(100),
        writer.respond(Kind::Close, payload, &mut ctx),
    )
    .await;
}

async fn finish(tasks: &mut JoinSet<()>) {
    if timeout(Duration::from_secs(5), async {
        while let Some(done) = tasks.join_next().await {
            if let Err(err) = done {
                log_event!("task error {err}")
            }
        }
    })
    .await
    .is_err()
    {
        log_event!("shutdown grace elapsed");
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

    async fn drain(
        &self,
        app: &App,
        session: &Session,
        path: &TcpPath,
        idle: impl Future<Output = ()>,
    ) {
        if let Some(&due) = self.deadline.get() {
            let drained = async {
                idle.await;
                // Once the final exchange times out the local owner exits.
                // Tell the peer that reconnecting cannot restore this session.
                if timeout(Duration::from_secs(2), session.finish_drain())
                    .await
                    .is_err()
                {
                    session.evict();
                }
            };
            // Zero keeps the retirement timestamp for ordering and accounting.
            // Shutdown, carrier eviction and transport failure still cancel the wait.
            let drained = pin!(drained);
            let work = pin!(either(drained, session.closed()));
            if app.cfg.drain.is_zero() {
                let expiry = async {
                    let interval = app.cfg.drain_idle;
                    if interval.is_zero() {
                        return std::future::pending::<()>().await;
                    }
                    // A disconnect and successful resume may both occur
                    // between ticks, even on identical socket addresses.
                    let sample = || {
                        (!session.recovering())
                            .then(|| (session.drain_progress(), path.socket.lock().unwrap().1))
                    };
                    let mut progress = sample();
                    loop {
                        sleep(interval).await;
                        let next = sample();
                        if next.is_some() && progress == next && !session.recovering() {
                            // Expiry is intentional. Notify the peer so it
                            // does not attempt to replay a retired socket.
                            session.evict();
                            return;
                        }
                        progress = next;
                    }
                };
                let _ = app.halt.token().until(pin!(either(work, expiry))).await;
            } else if let Ok(Err(_)) = app
                .halt
                .token()
                .until(pin!(within_deadline(due, work)))
                .await
            {
                // This generation cannot resume after its deadline. Signal
                // retirement so a peer with a longer drain releases its slot.
                session.evict();
            }
        }
    }
}

type Endpoints = Option<(std::net::SocketAddr, std::net::SocketAddr)>;
struct MigrationRequest {
    prepared: Option<health::RepairPair>,
    target: usize,
    idle: bool,
    repair_epoch: Option<u64>,
    timing: Option<RepairTiming>,
}

#[derive(Clone, Copy)]
struct RepairTiming {
    started: tokio::time::Instant,
    expedited: bool,
}

// One budget per logical carrier. A dial reserves the full cooldown until
// the replacement acknowledges bytes beyond its original replay tail.
#[derive(Default)]
struct RepairBudget {
    next_ms: u64,
    expires_ms: [u64; 3],
}

impl RepairBudget {
    fn available(&self, now: u64) -> bool {
        now >= self.next_ms && now >= self.expires_ms[0]
    }

    fn reserve(&mut self, now: u64) -> bool {
        if !self.available(now) {
            return false;
        }
        self.next_ms = now.saturating_add(10_000);
        self.expires_ms.rotate_left(1);
        self.expires_ms[2] = self.next_ms;
        true
    }

    fn confirmed(&mut self, attached_ms: u64) {
        self.next_ms = self.next_ms.min(attached_ms.saturating_add(1250));
    }
}

#[test]
fn failed_repairs_keep_cooldown_and_successes_have_a_rolling_limit() {
    let mut budget = RepairBudget::default();
    assert!(budget.reserve(0));
    assert!(!budget.reserve(9999));
    assert!(budget.reserve(10_000));
    budget.confirmed(10_050);
    assert!(!budget.reserve(11_299));
    assert!(budget.reserve(11_300));
    budget.confirmed(11_350);
    assert!(budget.reserve(12_600));
    budget.confirmed(12_650);
    assert!(!budget.reserve(13_900));
    assert!(budget.reserve(20_000));
    assert!(!budget.reserve(29_999));
}

#[derive(Default)]
struct TcpPath {
    // Query the local stream count without taking the pool lock. Never
    // keep a retired session alive through its own resume driver.
    session: std::sync::OnceLock<Weak<Session>>,
    silent: std::sync::atomic::AtomicBool,
    silence_epoch: std::sync::atomic::AtomicU64,
    prepared_epoch: std::sync::atomic::AtomicU64,
    // Single-hub verification may overlap the remaining Pong budget.
    repair_after: Mutex<Option<tokio::time::Instant>>,
    fast_repairs: Mutex<RepairBudget>,
    migration: Mutex<Option<MigrationRequest>>,
    avoid_until_ms: std::sync::atomic::AtomicU64,
    migrate: tokio::sync::Notify,
    congestion: Mutex<Option<Box<str>>>,
    socket: Mutex<(Endpoints, u64)>,
    penalty: std::sync::atomic::AtomicUsize,
    tcp_feedback: std::sync::atomic::AtomicBool,
    send_congested: std::sync::atomic::AtomicBool,
    peer_penalty: std::sync::atomic::AtomicU8,
    recent_retrans: std::sync::atomic::AtomicU8,
    slow_reply_ticks: std::sync::atomic::AtomicU8,
    rtt_us: std::sync::atomic::AtomicU32,
    adaptive_delay: std::sync::atomic::AtomicU64,
    pacing_bytes_per_sec: std::sync::atomic::AtomicU64,
    window_hint: std::sync::atomic::AtomicUsize,
    loss_pressure: std::sync::atomic::AtomicU8,
}

impl TcpPath {
    // A health timer can fire again before the first migration completes.
    // Avoid a second speculative TCP link for the same stalled socket.
    fn claim_preflight(&self, epoch: u64) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.prepared_epoch.swap(epoch, Relaxed) != epoch
    }

    fn request_migration(&self, request: MigrationRequest) {
        *self.migration.lock().unwrap() = Some(request);
        // Each path has one migration driver. Keep one wakeup while it
        // is in grace or waiting for a permit, just like the request slot.
        self.migrate.notify_one();
    }

    fn clock_ms() -> u64 {
        static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        START
            .get_or_init(std::time::Instant::now)
            .elapsed()
            .as_millis() as u64
    }

    // Keep an impaired physical socket as a last resort for new streams.
    // Existing streams continue without an extra handshake or replay.
    fn note_stall(&self) {
        self.avoid_until_ms.fetch_max(
            Self::clock_ms() + 3000,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    fn impaired(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let until = self.avoid_until_ms.load(Relaxed);
        self.silent.load(Relaxed) || (until != 0 && Self::clock_ms() < until)
    }

    fn new(pair: Endpoints) -> Arc<Self> {
        Arc::new(Self {
            socket: Mutex::new((pair, 0)),
            ..Self::default()
        })
    }

    fn replace(&self, pair: Endpoints) {
        let mut current = self.socket.lock().unwrap();
        current.0 = pair;
        *self.migration.lock().unwrap() = None;
        self.avoid_until_ms
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.silent
            .store(false, std::sync::atomic::Ordering::Relaxed);
        current.1 = current.1.wrapping_add(1);
        self.recent_retrans
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.slow_reply_ticks
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.rtt_us.store(0, std::sync::atomic::Ordering::Relaxed);
        self.penalty.store(0, std::sync::atomic::Ordering::Relaxed);
        self.adaptive_delay
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.window_hint
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.pacing_bytes_per_sec
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.loss_pressure
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.tcp_feedback
            .store(false, std::sync::atomic::Ordering::Relaxed);
        self.send_congested
            .store(false, std::sync::atomic::Ordering::Relaxed);
        self.peer_penalty
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn migration_requested_between_waits_wakes_the_driver_once() {
    use std::task::{Context, Waker};
    let path = TcpPath::default();
    let request = |target| MigrationRequest {
        target,
        prepared: None,
        idle: false,
        repair_epoch: Some(1),
        timing: None,
    };
    // The sole driver is still waiting for a previous grace period.
    path.request_migration(request(1));
    path.request_migration(request(2));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        std::pin::pin!(path.migrate.notified())
            .poll(&mut cx)
            .is_ready()
    );
    assert_eq!(path.migration.lock().unwrap().take().unwrap().target, 2);
    assert!(
        std::pin::pin!(path.migrate.notified())
            .poll(&mut cx)
            .is_pending()
    );

    // A socket replacement invalidates pending work even if a notification
    // remains. The driver skips an empty slot and waits for a new request.
    path.request_migration(request(3));
    path.replace(None);
    assert!(path.migration.lock().unwrap().is_none());
}

#[test]
fn one_preflight_per_silence_across_health_rounds() {
    let path = TcpPath::default();
    assert!(path.claim_preflight(1));
    assert!(!path.claim_preflight(1));
    assert!(path.claim_preflight(2));
    assert!(!path.claim_preflight(2));
}

#[test]
fn short_stall_penalty_belongs_to_the_physical_socket() {
    let path = TcpPath::default();
    assert!(!path.impaired());
    path.note_stall();
    assert!(path.impaired());
    path.replace(None);
    assert!(!path.impaired());
}

struct Tracked {
    path: Arc<TcpPath>,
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
fn overlap_slots(sessions: usize) -> usize {
    (sessions * 2).min(8)
}

fn carrier_limit(sessions: usize) -> usize {
    sessions + overlap_slots(sessions)
}

struct App {
    pool: elastic::Pool,
    registry: resume::Registry,
    resume_retry: Mutex<client::Retry>,
    standby: Mutex<Option<client::Standby>>,
    carriers: Semaphore,
    migrations: Semaphore,
    idle_migrations: Semaphore,
    probe_now: tokio::sync::Notify,
    handshakes: Semaphore,
    fresh_handshakes: Semaphore,
    backend_dials: relay::BackendDials,
    backend_pacer: relay::Pacer,
    resolver: resolver::Resolver,
    resources: descriptors::Resources,
    pressure: tokio::sync::watch::Sender<bool>,
    cfg: Config,
    carrier_changed: Arc<tokio::sync::Notify>,
    metrics: ops::Metrics,
    halt: Supervisor,
    maintenance: std::sync::atomic::AtomicBool,
    user_ips: server::IpCounts,
    users: Arc<Semaphore>,
    budget: descriptors::Budget,
    grants: relay::Grants,
    backends: relay::Backends,
    #[cfg(feature = "diagnostics")]
    trace: bool,
    sessions: Mutex<Vec<Tracked>>,
}
impl App {
    fn new(cfg: Config, budget: descriptors::Budget) -> Arc<Self> {
        Arc::new(Self {
            pool: elastic::Pool::new(cfg.workers, cfg.max_workers),
            user_ips: Default::default(),
            registry: resume::Registry::default(),
            resume_retry: Mutex::default(),
            standby: Mutex::default(),
            carriers: Semaphore::new(carrier_limit(cfg.sessions)),
            // Reserve two handshake permits for redials and fresh work.
            migrations: Semaphore::new(6),
            idle_migrations: Semaphore::new(2),
            probe_now: Default::default(),
            handshakes: Semaphore::new(8),
            // Keep one of the eight handshake permits available for recovery.
            fresh_handshakes: Semaphore::new(7),
            backend_dials: relay::BackendDials::new(cfg.backend_parallel, cfg.allowed.as_deref()),
            backend_pacer: relay::Pacer::default(),
            resolver: resolver::Resolver::new(cfg.metrics_bind),
            resources: Default::default(),
            pressure: tokio::sync::watch::Sender::new(false),
            carrier_changed: Arc::default(),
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
        })
    }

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

    fn start(
        self: &Arc<Self>,
        mut up: ws::Upgraded,
        role: Role,
        generation: &Arc<Generation>,
        route: Option<usize>,
        path: Arc<TcpPath>,
    ) -> Result<Arc<Session>> {
        if let ws::Carrier::Framed(socket) = &mut up.carrier {
            *path.congestion.lock().unwrap() = socket.congestion.take();
        }
        let mut cfg = MuxConfig::new(up.info.version, true);
        cfg.reset_on_receive_stall = !matches!(self.cfg.credentials().security, Security::WsMux);
        cfg.isolate_backlog = self.cfg.wan_fast && !cfg.reset_on_receive_stall;
        cfg.max_streams = self.cfg.max.max(self.cfg.per);
        if up.info.data_heartbeat_4s {
            cfg.keepalive = Some((Duration::from_secs(4), Duration::from_secs(12)));
        }
        cfg.frame = self.cfg.frame;
        cfg.receive = self.cfg.receive;
        cfg.stream = self.cfg.stream;
        cfg.policy = wssmux_smux::Policy::Short;
        let route = route.map(|i| Arc::new(std::sync::atomic::AtomicUsize::new(i)));
        let track = route.is_none()
            || self.cfg.load_aware
            || self.cfg.stripe_adaptive
            || self.cfg.health
            || self.cfg.adaptive_pacing;
        let s = Arc::new(if up.info.ticket.is_some() {
            resume::start(
                self.clone(),
                up,
                role,
                cfg,
                route.clone(),
                track,
                path.clone(),
            )?
        } else {
            Session::start_with_load_tracking(up, role, cfg, track)?
        });
        if route.is_some() && self.cfg.health && self.cfg.opts.probe_payload {
            let _ = path.session.set(Arc::downgrade(&s));
        }
        let mut all = self.sessions.lock().unwrap();
        all.retain(|v| v.session.strong_count() > 0);
        all.push(Tracked {
            path,
            route,
            session: Arc::downgrade(&s),
            generation: Arc::downgrade(generation),
        });
        Ok(s)
    }
}
async fn run(app: Arc<App>) -> Result<()> {
    if cfg!(target_os = "linux") {
        descriptors::sample(&app).await?;
        match either(descriptors::monitor(&app), pin!(run_role(app.clone()))).await {
            Side::First(result) | Side::Second(result) => result,
        }
    } else {
        run_role(app).await
    }
}

async fn run_role(app: Arc<App>) -> Result<()> {
    if app.cfg.role == "server" {
        server::serve(app).await
    } else {
        #[cfg(target_os = "linux")]
        {
            match either(
                client::connect(app.clone()),
                server::feedback::publish(app.clone()),
            )
            .await
            {
                Side::First(result) => result,
                Side::Second(()) => unreachable!(),
            }
        }
        #[cfg(not(target_os = "linux"))]
        client::connect(app).await
    }
}
fn main() -> Result<()> {
    use std::io::{Write, stdout};

    #[cfg(all(
        target_os = "linux",
        any(
            target_env = "musl",
            all(
                target_env = "gnu",
                feature = "compact-heap",
                not(feature = "profile-alloc")
            )
        )
    ))]
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none()
        && std::env::var_os("MIMALLOC_RESET_DELAY").is_none()
    {
        // Delayed arena purging can leave freed relay pages resident when
        // allocation activity drops after a large wave of disconnects.
        mimalloc::option_set(mimalloc::sys::mi_option_purge_delay, 0);
    }

    #[cfg(all(
        target_os = "linux",
        feature = "compact-heap",
        not(feature = "profile-alloc")
    ))]
    if std::env::var_os("MIMALLOC_ALLOW_THP").is_none() {
        // Avoid retaining a whole huge page for a small per-worker allocation.
        mimalloc::option_set(mimalloc::sys::mi_option_allow_thp, 0);
    }
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args == ["version"] || args == ["--version"] {
        writeln!(stdout().lock(), "wssmux {}", env!("CARGO_PKG_VERSION"))?;
        return Ok(());
    }
    if args == ["--help"] || args.is_empty() {
        writeln!(
            stdout().lock(),
            "wssmux server|client|check|status|ready|tunnel-ready|probe --config FILE\nwssmux version"
        )?;
        return Ok(());
    }
    let [cmd, flag, path] = args.as_slice() else {
        return Err("expected COMMAND --config FILE".into());
    };
    if flag != "--config" {
        return Err("expected --config".into());
    }
    let cmd = cmd.to_str().ok_or("invalid command encoding")?;
    let path = std::path::Path::new(path);
    let f = settings::read(path)?;
    let mut snapshot = None;
    if matches!(cmd, "status" | "ready" | "tunnel-ready") {
        let path = f
            .status_file
            .as_deref()
            .ok_or("no status_file configured")?;
        let data = ops::read_status(path)?;
        let mut v: serde_json::Value = serde_json::from_slice(&data)?;
        if v["wssmux"] != true || v["role"] != f.role {
            return Err("invalid status".into());
        }
        if cmd != "status" {
            ops::ready(&v, path)?;
        }
        if cmd == "ready" {
            ops::admitting(&v, &f)?;
        }
        if cmd != "ready" || f.role != "client" {
            writeln!(stdout().lock(), "{}", std::str::from_utf8(&data)?)?;
            return Ok(());
        }
        snapshot = Some((
            v["pid"].take(),
            v["process_start_ticks"].take(),
            v["status_instance"].take(),
            v["control_maps"].take(),
        ));
    }
    let mut cfg = Config::parse(f.clone())?;
    cfg.credentials().warn_if_short();
    cfg.credentials().warn_if_expiring();
    if matches!(cfg.credentials().security, Security::WsMux) {
        log_event!(
            "WARNING: wsmux is plaintext. Use only on a trusted or separately encrypted path."
        );
    }
    #[cfg(unix)]
    if cmd == "systemd-reload" {
        return ops::reload_service(&cfg);
    }
    if cmd == "check" {
        writeln!(stdout().lock(), "valid {}", cfg.role)?;
        return Ok(());
    }
    if cmd != cfg.role && !(matches!(cmd, "probe" | "ready") && cfg.role == "client") {
        return Err("command and config role mismatch".into());
    }
    // A short-lived health probe has its own bounded pacing. Never inherit
    // a low user-traffic rate that would consume the whole readiness budget.
    let probing = matches!(cmd, "ready" | "probe");
    if probing {
        cfg.backend_rate = 2048;
        cfg.backend_parallel = relay::READINESS_PARALLEL;
        cfg.workers = 1;
    }
    let rt = runtime(RuntimeConfig::new(cfg.workers, cfg.max)?)?;
    // Neither one-shot command runs a carrier pool or admits users.
    let budget = if probing {
        descriptors::Budget {
            soft: descriptors::current_limit(),
            users: 1,
            pending: 0,
        }
    } else {
        descriptors::Budget::detect(&cfg)?
    };
    // Fixed ceilings also need agreement when the peer has a larger floor.
    if !probing {
        cfg.opts.capacity = Some(ws::Capacity {
            sessions: cfg.sessions,
            users: budget.users,
        });
    }
    if !probing && budget.users < cfg.max {
        log_event!(
            "{}",
            serde_json::json!({"event":"fd_limit_clamped","configured":cfg.max,
                "effective":budget.users,"soft":budget.soft})
        );
    }
    let app = App::new(cfg, budget);
    rt.block_on(async {
        if let Some((pid, start_ticks, instance, maps)) = snapshot {
            // Keep the original JSON for the post-probe comparison.
            let selection: Option<control::Maps> = serde::Deserialize::deserialize(&maps)?;
            relay::check_backends(&app, selection.map(|maps| maps.allowed)).await?;
            // Probes may span several dial budgets. The selected indices are
            // meaningful only for the configuration that started this check.
            if settings::read(path)? != f {
                return Err("configuration changed during readiness check".into());
            }
            let path = f.status_file.as_ref().ok_or("no status_file configured")?;
            let data = ops::read_status(path)?;
            let v: serde_json::Value = serde_json::from_slice(&data)?;
            if v["pid"] != pid
                || v["process_start_ticks"] != start_ticks
                || v["status_instance"] != instance
                || v["control_maps"] != maps
                || v["role"] != f.role
                || v["wssmux"] != true
            {
                return Err("service changed during readiness check".into());
            }
            ops::ready(&v, path)?;
            ops::admitting(&v, &f)?;
            writeln!(stdout().lock(), "{}", std::str::from_utf8(&data)?)?;
            return Ok(());
        }
        if cmd == "probe" {
            let end = tokio::time::Instant::now() + Duration::from_secs(app.cfg.dial);
            let (index, sample) = within_deadline(end, async {
                let ((up, _, _), index) =
                    client::dial_with(&app, "/probe", app.halt.token(), 0, app.cfg.opts, end)
                        .await?;
                let sample = health::measure(up, app.halt.token(), app.cfg.dial).await?;
                Result::Ok((index, sample))
            })
            .await
            .map_err(|_| "probe deadline exceeded")??;
            if let Some(ms) = sample {
                writeln!(stdout().lock(), "16384 bytes in {ms:.2} ms")?;
            }
            writeln!(stdout().lock(), "verified {}", app.cfg.hubs[index])?;
            return Ok(());
        }
        app.pool.start(Arc::downgrade(&app));
        ops::serve(app, path, &f).await
    })
}

#[test]
fn hex_ids_preserve_leading_zeros_and_lowercase() {
    assert_eq!(
        prefixed_hex("/tunnel/", &[0; 12]),
        "/tunnel/000000000000000000000000"
    );
    let bytes: Vec<_> = (0..=u8::MAX).collect();
    let original = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    assert_eq!(prefixed_hex("", &bytes), original);
}

#[test]
fn logging_tolerates_failed_writes_and_preserves_line_format() {
    struct Full;
    impl std::io::Write for Full {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::StorageFull.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    log_line(Full, format_args!("event {}", 3));
    let mut output = Vec::new();
    log_line(&mut output, format_args!("event {}", 3));
    assert_eq!(output, b"event 3\n");
}
