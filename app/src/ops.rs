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
    pub backend_connected: AtomicU64,
    pub backend_failed: AtomicU64,
    pub target_denied: AtomicU64,
    pub user_rejected: AtomicU64,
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
          "backend_connected":self.backend_connected.load(Relaxed),
          "backend_failed":self.backend_failed.load(Relaxed),
          "target_denied":self.target_denied.load(Relaxed),
          "user_rejected":self.user_rejected.load(Relaxed),
          "connections":app.cfg.max-app.users.available_permits(),"sent":self.sent.load(Relaxed),
          "received":self.received.load(Relaxed),"reconnects":self.established.load(Relaxed).saturating_sub(1),
          "data_fallbacks":self.data_fallbacks.load(Relaxed),"attempts":*self.routes.lock().unwrap(),
          "switches":self.switches.load(Relaxed),"health":*self.health.lock().unwrap()})
    }
}
// The lock belongs to a stable sidecar inode. The JSON file itself is
// replaced on every snapshot, so locking that inode would not suffice.
fn open_private(path: &str, exclusive: bool) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options
        .write(true)
        .create(true)
        .create_new(exclusive)
        .truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn snapshot(path: &str, role: &str) -> Result<Option<Value>> {
    if !path.ends_with(".json") || !matches!(role, "client" | "server") {
        return Err("invalid status role or .json path".into());
    }
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
        Ok(meta) if !meta.is_file() => return Err("expected regular status file".into()),
        Ok(_) => {}
    }
    let bytes = settings::read_limited(fs::File::open(path)?, 1024 * 1024)?;
    let v: Value = serde_json::from_slice(&bytes)?;
    if v["wssmux"] != true || v["role"] != role {
        return Err("unrelated status_file or role mismatch".into());
    }
    Ok(Some(v))
}

pub fn check_status_path(path: &str, role: &str) -> Result<()> {
    snapshot(path, role)?;
    guard_path(path, "lock")?;
    guard_path(path, "ready")?;
    Ok(())
}

fn ready(v: &Value, now: u64) -> Result<()> {
    let age = v["unix"].as_u64().and_then(|t| now.checked_sub(t));
    if !matches!(age, Some(0..=5)) {
        return Err("stale or invalid snapshot time".into());
    }
    if v["state"] != "running"
        || v["peer"]
            .as_str()
            .and_then(|p| p.parse::<SocketAddr>().ok())
            .is_none()
        || v["carriers"].as_u64().unwrap_or_default() == 0
    {
        return Err("tunnel is not ready".into());
    }
    Ok(())
}

// Keep startup exclusion separate from readiness. During a restart a
// previous snapshot can be fresh even after a new process claims .lock.
fn check_live(writer: &fs::File) -> Result<()> {
    match writer.try_lock_shared() {
        Err(fs::TryLockError::WouldBlock) => Ok(()),
        Err(fs::TryLockError::Error(e)) => Err(e.into()),
        Ok(()) => Err("status file has no live publisher".into()),
    }
}

pub fn status(path: &str, role: &str, require_ready: bool) -> Result<Value> {
    let read = || snapshot(path, role)?.ok_or_else(|| "missing status snapshot".into());
    if !require_ready {
        return read();
    }
    let writer = fs::File::open(guard_path(path, "ready")?)?;
    check_live(&writer)?;
    let owner = fs::File::open(guard_path(path, "lock")?)?;
    check_live(&owner)?;
    let v = read()?;
    ready(
        &v,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs(),
    )?;
    check_live(&writer)?;
    Ok(v)
}

fn guard_path(path: &str, suffix: &str) -> Result<String> {
    if !path.ends_with(".json") {
        return Err("status_file must end in .json".into());
    }
    let guard = format!("{path}.{suffix}");
    match fs::symlink_metadata(&guard) {
        Ok(meta) if !meta.is_file() => return Err("status guard must be a regular file".into()),
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    Ok(guard)
}

fn live_guard(path: &str) -> Result<fs::File> {
    let writer = open_private(&guard_path(path, "ready")?, false)?;
    writer
        .try_lock()
        .map_err(|e| format!("cannot lock readiness file: {e}"))?;
    Ok(writer)
}

fn claim_status(path: &str, role: &str) -> Result<fs::File> {
    let lock = open_private(&guard_path(path, "lock")?, false)?;
    lock.try_lock()
        .map_err(|e| format!("cannot lock status_file: {e}"))?;
    check_status_path(path, role)?;
    Ok(lock)
}

fn snapshot_file(path: &str) -> std::io::Result<(String, fs::File)> {
    // Do not truncate or remove an old temporary file after PID reuse.
    for index in 0..32 {
        let tmp = format!("{path}.{}.{index}.tmp", std::process::id());
        match open_private(&tmp, true) {
            Ok(file) => return Ok((tmp, file)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::ErrorKind::AlreadyExists.into())
}

fn publish(app: &App, state: &str) -> Result<()> {
    use std::io::Write;
    if let Some(path) = &app.cfg.status_file {
        let (tmp, mut file) = snapshot_file(path)?;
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
    let _status_lock = app
        .cfg
        .status_file
        .as_deref()
        .map(|path| claim_status(path, &app.cfg.role))
        .transpose()?;
    publish(&app, "starting")?;
    // This future owns the readiness lock. Dropping it stops readiness
    // before drain, even when the next JSON write fails.
    let monitor = async {
        let mut live = None;
        loop {
            let result = publish(&app, "running").and_then(|_| {
                if live.is_none()
                    && let Some(path) = &app.cfg.status_file
                {
                    live = Some(live_guard(path)?);
                }
                Ok(())
            });
            if let Err(e) = result {
                live = None;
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
            if let Err(e) = publish(&app, "draining") {
                eprintln!("{}", json!({"event":"status_error","error":e.to_string()}));
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn readiness_requires_fresh_connected_snapshot() {
        let v = json!({"state":"running","unix":100,"peer":"127.0.0.1:443","carriers":1});
        assert!(ready(&v, 105).is_ok());
        assert!(ready(&v, 106).is_err());
        assert!(ready(&v, 99).is_err());
        for (key, value) in [
            ("state", json!("draining")),
            ("state", json!("stopped")),
            ("peer", Value::Null),
            ("carriers", json!(0)),
        ] {
            let mut bad = v.clone();
            bad[key] = value;
            assert!(ready(&bad, 100).is_err());
        }
    }

    #[test]
    fn exclusive_snapshot_and_stale_temporary_file() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "wssmux-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        fs::create_dir(&dir)?;
        let path = dir.join("status.json").to_string_lossy().into_owned();
        let lock = claim_status(&path, "client")?;
        assert!(claim_status(&path, "client").is_err());
        let stale = format!("{path}.{}.0.tmp", std::process::id());
        fs::write(&stale, "prior")?;
        let (tmp, file) = snapshot_file(&path)?;
        drop(file);
        assert_ne!(tmp, stale);
        assert_eq!(fs::read_to_string(&stale)?, "prior");
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        fs::write(&path,json!({"wssmux":true,"role":"client","state":"running","peer":"127.0.0.1:443","carriers":1,"unix":now}).to_string())?;
        assert!(status(&path, "client", true).is_err());
        let live = live_guard(&path)?;
        assert!(status(&path, "client", true).is_ok());
        assert!(status(&path, "server", false).is_err());
        drop(live);
        assert!(status(&path, "client", true).is_err());
        drop(lock);
        assert!(status(&path, "client", true).is_err());
        assert!(status(&path, "client", false).is_ok());
        // The replacement owns the write path, but the only snapshot
        // still belongs to the previous (crashed) service.
        let replacement = claim_status(&path, "client")?;
        assert!(
            status(&path, "client", true).is_err(),
            "reused a previous writer's readiness"
        );
        assert!(status(&path, "client", false).is_ok());
        drop(replacement);
        fs::write(&path, r#"{"wssmux":true,"role":"client"}"#)?;
        assert!(claim_status(&path, "client").is_ok());
        assert!(claim_status(&path, "server").is_err());
        fs::write(&path, "{}")?;
        assert!(claim_status(&path, "client").is_err());
        for name in [
            tmp,
            stale,
            format!("{path}.lock"),
            format!("{path}.ready"),
            path,
        ] {
            fs::remove_file(name)?;
        }
        let guard = dir.join("status.json.ready");
        fs::create_dir(&guard)?;
        let name = dir.join("status.json");
        assert!(check_status_path(name.to_str().unwrap(), "client").is_err());
        fs::remove_dir(guard)?;
        fs::remove_dir(dir)?;
        Ok(())
    }
}
