use super::*;
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};

#[derive(Default, serde::Serialize)]
pub struct Attempts {
    pub success: u64,
    pub failed: u64,
}
#[derive(Default)]
pub struct Metrics {
    pub routes: Mutex<std::collections::BTreeMap<SocketAddr, Attempts>>,
    pub data_fallbacks: AtomicU64,
    pub sent: AtomicU64,
    pub received: AtomicU64,
    pub preferred: AtomicUsize,
    pub switches: AtomicU64,
    pub health: Mutex<Value>,
    peer: Mutex<Option<SocketAddr>>,
    established: AtomicU64,
}
impl Metrics {
    pub fn peer(&self, peer: Option<SocketAddr>, app: &App) {
        *self.peer.lock().unwrap() = peer;
        if peer.is_some() {
            self.established.fetch_add(1, Relaxed);
        }
        if app.cfg.log {
            eprintln!("{}", json!({"event":"control","peer":peer}));
        }
    }
    fn snapshot(&self, app: &App, state: &str) -> Value {
        let sessions: Vec<_> = app
            .sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        #[cfg(all(feature = "profile-alloc", not(target_env = "musl")))]
        let allocations = Some(COUNTS.stats().allocations);
        #[cfg(not(all(feature = "profile-alloc", not(target_env = "musl"))))]
        let allocations: Option<usize> = None;
        let mut streams = 0;
        let mut carriers = 0;
        for session in sessions {
            let status = session.status();
            if status.error.is_none() {
                carriers += 1;
                streams += status.active;
            }
        }
        let proc = fs::read_to_string("/proc/self/stat").unwrap_or_default();
        let fields: Vec<_> = proc
            .rsplit_once(')')
            .map_or("", |(_, s)| s)
            .split_whitespace()
            .collect();
        let ticks = |i: usize| fields.get(i)?.parse::<u64>().ok();
        let cpu = ticks(11).zip(ticks(12)).map(|(a, b)| a + b);
        let rss = fs::read_to_string("/proc/self/status")
            .unwrap_or_default()
            .lines()
            .find_map(|s| {
                s.strip_prefix("VmRSS:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            });
        json!({"wssmux":true,"state":state,"pid":std::process::id(),"role":app.cfg.role,
          "unix":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs(),
          "peer":*self.peer.lock().unwrap(),"preferred":app.cfg.hubs[self.preferred.load(Relaxed)],
          "policy":*app.cfg.policy.borrow(),"allocations":allocations,"cpu_ticks":cpu,"rss_kib":rss,"carriers":carriers,"streams":streams,
          "connections":app.cfg.max-app.users.available_permits(),"sent":self.sent.load(Relaxed),
          "received":self.received.load(Relaxed),"reconnects":self.established.load(Relaxed).saturating_sub(1),
          "data_fallbacks":self.data_fallbacks.load(Relaxed),"attempts":*self.routes.lock().unwrap(),
          "switches":self.switches.load(Relaxed),"health":*self.health.lock().unwrap()})
    }
}
fn publish(app: &App, state: &str) -> Result<()> {
    use std::io::Write;
    if let Some(path) = &app.cfg.status_file {
        let tmp = format!("{path}.{}.tmp", std::process::id());
        let mut options = fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        let result = writeln!(file, "{}", app.metrics.snapshot(app, state))
            .and_then(|_| fs::rename(&tmp, path));
        if result.is_err() {
            let _ = fs::remove_file(tmp);
        }
        result?;
    }
    Ok(())
}
async fn signal(_app: &App, _path: &str, _file: &settings::File) -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        let mut hup = signal(SignalKind::hangup())?;
        loop {
            match either(term.recv(), either(tokio::signal::ctrl_c(), hup.recv())).await {
                Side::First(_) => break,
                Side::Second(Side::First(r)) => {
                    r?;
                    break;
                }
                Side::Second(Side::Second(None)) => break,
                Side::Second(Side::Second(Some(_))) => {
                    let accepted = match _file.reload(_path) {
                        Ok(policy) => {
                            _app.cfg.policy.send_if_modified(|old| {
                                let changed = *old != policy;
                                *old = policy;
                                changed
                            });
                            true
                        }
                        Err(_) => false,
                    };
                    eprintln!("{}", json!({"event":"reload","accepted":accepted}));
                }
            }
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}
pub async fn serve(app: Arc<App>, path: &str, file: &settings::File) -> Result<()> {
    publish(&app, "starting")?;
    let monitor = async {
        loop {
            if let Err(e) = publish(&app, "running") {
                eprintln!("{}", json!({"event":"status_error","error":e.to_string()}));
            }
            sleep(Duration::from_secs(1)).await;
        }
    };
    let mut service = pin!(run(app.clone()));
    let result = match either(&mut service, either(signal(&app, path, file), monitor)).await {
        Side::First(r) => r,
        Side::Second(event) => {
            app.users.close();
            let drain = async {
                while app.users.available_permits() != app.cfg.max {
                    sleep(Duration::from_millis(25)).await;
                }
            };
            let r = match either(&mut service, timeout(Duration::from_secs(5), drain)).await {
                Side::First(r) => r,
                Side::Second(_) => {
                    app.halt.request_stop();
                    service.await
                }
            };
            if let Side::First(Err(e)) = event {
                return Err(e);
            }
            r
        }
    };
    publish(&app, "stopped")?;
    result
}
