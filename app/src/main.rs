#![forbid(unsafe_code)]
mod client;
mod control;
mod descriptors;
mod health;
mod ops;
mod relay;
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
const DRAIN_LIMIT: Duration = Duration::from_secs(60);

// Bound overlap between an old control generation and its replacement.
fn carrier_limit(sessions: usize) -> usize {
    sessions + sessions.min(8)
}

struct App {
    carriers: Semaphore,
    handshakes: Semaphore,
    backend_dials: Semaphore,
    backend_pacer: relay::Pacer,
    pressure: tokio::sync::watch::Sender<bool>,
    cfg: Config,
    metrics: ops::Metrics,
    halt: Supervisor,
    users: Arc<Semaphore>,
    budget: descriptors::Budget,
    grants: relay::Grants,
    backends: relay::Backends,
    #[cfg(feature = "diagnostics")]
    trace: bool,
    sessions: Mutex<Vec<Weak<Session>>>,
}
impl App {
    fn report_peer(&self, peer: Option<std::net::SocketAddr>) {
        self.metrics.peer(peer, self);
    }

    fn start(&self, up: ws::Upgraded, role: Role) -> Result<Arc<Session>> {
        let mut cfg = MuxConfig::new(up.info.version, true);
        cfg.max_streams = self.cfg.max.max(self.cfg.per);
        if up.info.data_heartbeat_4s {
            cfg.keepalive = Some((Duration::from_secs(4), Duration::from_secs(12)));
        }
        cfg.frame = self.cfg.frame;
        cfg.receive = self.cfg.receive;
        cfg.stream = self.cfg.stream;
        cfg.policy = wssmux_smux::Policy::Short;
        let s = Arc::new(Session::start(up, role, cfg)?);
        let mut all = self.sessions.lock().unwrap();
        all.retain(|v| v.strong_count() > 0);
        all.push(Arc::downgrade(&s));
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
        println!("wssmux server|client|check|status|probe --config FILE\nwssmux version");
        return Ok(());
    }
    let [cmd, flag, path] = args.as_slice() else {
        return Err("expected COMMAND --config FILE".into());
    };
    if flag != "--config" {
        return Err("expected --config".into());
    }
    let f = settings::read(path)?;
    if cmd == "status" {
        let path = f.status_file.ok_or("no status_file configured")?;
        if !path.ends_with(".json") {
            return Err("invalid status path".into());
        }
        let data = std::fs::read_to_string(path)?;
        let v: serde_json::Value = serde_json::from_str(&data)?;
        if v["wssmux"] != true {
            return Err("invalid status".into());
        }
        println!("{data}");
        return Ok(());
    }
    let mut cfg = Config::parse(f.clone())?;
    if cmd == "check" {
        println!("valid {}", cfg.role);
        return Ok(());
    }
    if cmd != &cfg.role && !(cmd == "probe" && cfg.role == "client") {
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
        carriers: Semaphore::new(carrier_limit(cfg.sessions)),
        handshakes: Semaphore::new(8),
        backend_dials: Semaphore::new(cfg.backend_parallel),
        backend_pacer: relay::Pacer::default(),
        pressure: tokio::sync::watch::Sender::new(false),
        metrics: ops::Metrics::default(),
        grants: relay::Grants::new(),
        backends: relay::Backends::default(),
        #[cfg(feature = "diagnostics")]
        trace: std::env::var("WSSMUX_TRACE").as_deref() == Ok("1"),
        users: Arc::new(Semaphore::new(budget.users)),
        budget,
        cfg,
        halt: owner(),
        sessions: Mutex::new(Vec::new()),
    });
    rt.block_on(async {
        if cmd == "probe" {
            let (_, index) = client::dial(&app, "/probe", app.halt.token(), 0).await?;
            println!("verified {}", app.cfg.hubs[index]);
            return Ok(());
        }
        ops::serve(app, path, &f).await
    })
}
