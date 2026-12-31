use super::*;
mod prometheus;
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    path::Path,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};

// Linux can truncate comm in the middle of a UTF-8 character. Only the
// fields after the final ')' are needed, and comm itself can contain ')'.
fn proc_fields(stat: &[u8]) -> Option<impl Iterator<Item = &str>> {
    let end = stat.iter().rposition(|&b| b == b')')?;
    Some(
        std::str::from_utf8(&stat[end + 1..])
            .ok()?
            .split_ascii_whitespace(),
    )
}

fn parse_rss_kib(status: &[u8]) -> Option<u64> {
    let value = status
        .split(|&b| b == b'\n')
        .find_map(|line| line.strip_prefix(b"VmRSS:"))?;
    std::str::from_utf8(value)
        .ok()?
        .split_ascii_whitespace()
        .next()?
        .parse()
        .ok()
}

pub(super) fn cpu_ticks() -> Option<u64> {
    parse_cpu_ticks(&fs::read("/proc/self/stat").ok()?)
}

fn parse_cpu_ticks(stat: &[u8]) -> Option<u64> {
    let mut fields = proc_fields(stat)?;
    let user = fields.nth(11)?.parse::<u64>().ok()?;
    user.checked_add(fields.next()?.parse().ok()?)
}

#[cfg(any(target_os = "linux", test))]
fn live_start_ticks(stat: &[u8]) -> Option<u64> {
    let mut fields = proc_fields(stat)?;
    if matches!(fields.next()?, "Z" | "X" | "x") {
        return None;
    }
    // Field 22, after consuming the process state (field 3).
    fields.nth(18)?.parse().ok()
}

#[derive(Default)]
struct ProcessSample {
    cpu: Option<u64>,
    rss: Option<u64>,
    fd_limit: Option<usize>,
    fd_open: Option<usize>,
    #[cfg(target_os = "linux")]
    start: Option<u64>,
}

impl ProcessSample {
    fn read() -> Self {
        if cfg!(windows) {
            return Self::default();
        }
        // CPU and process identity come from the same observation. Read
        // other processes separately when validating a published snapshot.
        let stat = fs::read("/proc/self/stat").ok();
        let rss = fs::read("/proc/self/status")
            .ok()
            .as_deref()
            .and_then(parse_rss_kib);
        Self {
            cpu: stat.as_deref().and_then(parse_cpu_ticks),
            rss,
            fd_limit: descriptors::current_limit(),
            fd_open: descriptors::open_count(),
            #[cfg(target_os = "linux")]
            start: stat.as_deref().and_then(live_start_ticks),
        }
    }
}

#[cfg(target_os = "linux")]
fn process_start_ticks(pid: u32) -> Option<u64> {
    live_start_ticks(&fs::read(format!("/proc/{pid}/stat")).ok()?)
}

#[cfg(target_os = "linux")]
fn check_snapshot_process(v: &Value) -> Result<()> {
    let pid = v["pid"]
        .as_u64()
        .and_then(|pid| u32::try_from(pid).ok())
        .ok_or("missing or invalid pid")?;
    let live_start = process_start_ticks(pid).ok_or("tunnel process no longer running")?;
    let recorded = v["process_start_ticks"]
        .as_u64()
        .ok_or("missing or invalid process_start_ticks")?;
    if recorded != live_start {
        return Err("status belongs to a previous process".into());
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(super) enum Failure {
    MissingCertificate,
    PinMismatch,
    TargetNotAllowed,
    Dns,
    Timeout,
    BackendConnectNotStarted,
}

impl Failure {
    fn reason(&self) -> &'static str {
        match self {
            Self::MissingCertificate => "missing_certificate",
            Self::PinMismatch => "pin_mismatch",
            Self::TargetNotAllowed => "target_not_allowed",
            Self::Dns => "dns",
            Self::Timeout | Self::BackendConnectNotStarted => "timeout",
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(self.reason())
    }
}

impl Error for Failure {}

pub(super) fn failure_reason(mut error: &(dyn Error + 'static)) -> &'static str {
    loop {
        if let Some(failure) = error.downcast_ref::<Failure>() {
            return failure.reason();
        }
        if let Some(refusal) = error.downcast_ref::<server::Refusal>() {
            return refusal.reason();
        }
        if let Some(smux) = error.downcast_ref::<wssmux_smux::Error>() {
            use wssmux_smux::Error::*;
            return match smux {
                Closed | Reset => "closed",
                Timeout | Idle => "timeout",
                Capacity | Exhausted => "capacity",
                Protocol | ConsumedAhead => "protocol",
                ReceiveAccounting => "receive_accounting",
                Config | Carrier | Driver => "failed",
            };
        }
        if let Some(ws) = error.downcast_ref::<ws::Error>() {
            match ws {
                ws::Error::Authentication => return "auth_failed",
                ws::Error::Handshake => return "handshake_failed",
                ws::Error::Capacity => return "capacity",
                ws::Error::Unavailable | ws::Error::Admission => return "admission_rejected",
                ws::Error::Closed | ws::Error::Truncated => return "closed",
                ws::Error::Protocol(_) => return "protocol",
                _ => {}
            }
        }
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind;
            match io.kind() {
                ErrorKind::ConnectionRefused => return "refused",
                ErrorKind::TimedOut => return "timeout",
                ErrorKind::Interrupted => return "cancelled",
                ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe => return "closed",
                _ => {}
            }
            if let Some(inner) = io.get_ref() {
                error = inner;
                continue;
            }
            return "io";
        }
        if error.is::<tokio::time::error::Elapsed>() {
            return "timeout";
        }
        if error.is::<rustls::Error>() {
            return "tls_failed";
        }
        let Some(source) = error.source() else {
            return "failed";
        };
        error = source;
    }
}

#[derive(Default, serde::Serialize)]
pub struct Attempts {
    pub success: u64,
    pub failed: u64,
    #[serde(skip)]
    log_counts: std::collections::HashMap<(&'static str, &'static str), u64>,
}

impl Attempts {
    pub(super) fn failure(
        &mut self,
        stage: &'static str,
        reason: &'static str,
        log: bool,
    ) -> Option<(u64, u64)> {
        self.failed += 1;
        if !log {
            return None;
        }
        let n = self.log_counts.entry((stage, reason)).or_default();
        *n += 1;
        n.is_power_of_two().then_some((self.failed, *n))
    }
}
#[derive(Default)]
pub struct Metrics {
    #[cfg(windows)]
    status_instance: std::sync::OnceLock<u64>,
    pub live_lanes: Arc<AtomicUsize>,
    pub saturated: tokio::sync::Notify,
    pub agreed: Mutex<Option<ws::Capacity>>,
    pub(super) control_maps: Mutex<Option<control::Maps>>,
    pub(super) server_readiness: std::sync::OnceLock<server::Readiness>,
    pub routes: Mutex<std::collections::BTreeMap<SocketAddr, Attempts>>,
    pub resumed: AtomicU64,
    pub last_resume_ms: AtomicU64,
    pub max_resume_ms: AtomicU64,
    pub replay_stalls: AtomicU64,
    pub slow_probe_recoveries: AtomicU64,
    pub slow_ack_recoveries: AtomicU64,
    pub slow_first_replies: AtomicU64,
    pub slow_carrier_writes: AtomicU64,
    last_delay: Mutex<Option<(&'static str, u64, u64)>>,
    pub repair_verification_ms: AtomicU64,
    pub repair_grace_ms: AtomicU64,
    pub repair_cancelled: AtomicU64,
    pub migration_queue_ms: AtomicU64,
    pub migration_dial_ms: AtomicU64,
    pub migration_queue_timeouts: AtomicU64,
    pub migration_dial_timeouts: AtomicU64,
    pub resume_attempts: AtomicU64,
    pub upload_limited: AtomicU64,
    pub duplex_limited: AtomicU64,
    pub resume_failed: AtomicU64,
    pub data_fallbacks: AtomicU64,
    pub fd_errors: AtomicU64,
    pub fd_pauses: AtomicU64,
    pub carrier_slots_peak: AtomicUsize,
    pub pressure_retirements: AtomicU64,
    pub backend_failures: AtomicU64,
    pub backend_timeouts: AtomicU64,
    pub backend_queue_timeouts: AtomicU64,
    pub backend_pacing_timeouts: AtomicU64,
    pub backend_connect_timeouts: AtomicU64,
    pub backend_dns_timeouts: AtomicU64,
    pub backend_refused: AtomicU64,
    pub dns_failures: AtomicU64,
    pub connection_errors: AtomicU64,
    connection_log_counts: Mutex<std::collections::HashMap<(&'static str, &'static str), u64>>,
    pub relay_failures: AtomicU64,
    pub half_open: AtomicUsize,
    pub half_expired: AtomicU64,
    buffered_peak: AtomicU64,
    pub queue_abandoned: AtomicU64,
    pub peer_scores: AtomicU64,
    pub tcp_samples: AtomicU64,
    pub pacing_waits: AtomicU64,
    pub loss_record_turns: AtomicU64,
    pub standby_opened: AtomicU64,
    pub standby_taken: AtomicU64,
    pub adaptive_penalized: AtomicU64,
    pub tcp_penalized: AtomicU64,
    pub queue_full: AtomicU64,
    pub control_queue_full: AtomicU64,
    pub data_queue_full: AtomicU64,
    pub assignment_us_max: AtomicU64,
    pub assignment_count: AtomicU64,
    pub backend_us_max: AtomicU64,
    pub backend_count: AtomicU64,

    #[cfg(unix)]
    reload_ack: Mutex<Option<(u64, bool)>>,
    reload_ok: AtomicU64,
    reload_rejected: AtomicU64,
    pub control_timeout: AtomicU64,
    pub data_timeout: AtomicU64,
    pub capacity_rejected: AtomicU64,
    pub map_source_rejected: AtomicU64,
    pub maintenance_rejected: AtomicU64,
    pub striped: AtomicU64,
    pub duplex: AtomicU64,
    pub sent: AtomicU64,
    pub received: AtomicU64,
    pub preferred: AtomicUsize,
    pub(super) rotation: Mutex<health::Rotation>,
    pub switches: AtomicU64,
    pub health: Mutex<Value>,
    peer: Mutex<Option<SocketAddr>>,
    established: AtomicU64,
}
fn count_congestion(counts: &mut std::collections::BTreeMap<Box<str>, usize>, name: Option<&str>) {
    let name = name.unwrap_or("unknown");
    if let Some(count) = counts.get_mut(name) {
        *count += 1;
    } else {
        counts.insert(name.into(), 1);
    }
}

#[cfg(feature = "diagnostics")]
pub(super) fn event_us() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
}

#[test]
fn delay_threshold_records_only_slow_events() {
    let metrics = Metrics::default();
    metrics.note_delay("ack", Duration::from_millis(749));
    assert!(metrics.last_delay.lock().unwrap().is_none());
    metrics.note_delay("write", Duration::from_millis(750));
    assert_eq!(metrics.slow_carrier_writes.load(Relaxed), 1);
    let (kind, ms, _) = metrics.last_delay.lock().unwrap().unwrap();
    assert_eq!((kind, ms), ("write", 750));
}

impl Metrics {
    // Record only slow events. No user address, target, request or payload.
    pub fn note_delay(&self, kind: &'static str, elapsed: Duration) {
        if elapsed < Duration::from_millis(750) {
            return;
        }
        let count = match kind {
            "probe" => &self.slow_probe_recoveries,
            "ack" => &self.slow_ack_recoveries,
            "write" => &self.slow_carrier_writes,
            "reply" => &self.slow_first_replies,
            _ => return,
        };
        count.fetch_add(1, Relaxed);
        let mut last = self.last_delay.lock().unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        *last = Some((kind, elapsed.as_millis() as u64, now.as_millis() as u64));
    }

    pub fn peer(&self, peer: Option<SocketAddr>, app: &App) {
        // A failed handoff can reach teardown after reporting control loss.
        let previous = std::mem::replace(&mut *self.peer.lock().unwrap(), peer);
        if peer.is_none() && previous.is_none() {
            return;
        }
        if peer.is_some() && self.established.fetch_add(1, Relaxed) > 0 && app.cfg.pace_reconnect {
            app.backend_pacer.reconnected();
        }
        if app.cfg.log {
            log_event!("{}", json!({"event":"control","peer":peer}));
        }
    }
    pub fn connection_error(&self, stage: &'static str, error: &(dyn Error + 'static), log: bool) {
        let count = self.connection_errors.fetch_add(1, Relaxed) + 1;
        if !log {
            return;
        }
        let reason = failure_reason(error);
        let reason_count = {
            let mut counts = self.connection_log_counts.lock().unwrap();
            let value = counts.entry((stage, reason)).or_default();
            *value += 1;
            *value
        };
        if reason_count.is_power_of_two() {
            log_event!(
                "{}",
                json!({"event":"connection_error","stage":stage,"reason":reason,"count":count,"reason_count":reason_count})
            );
        }
    }
    fn snapshot(&self, app: &App, state: &str, details: bool) -> Value {
        let sessions: Vec<_> = app
            .sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|v| {
                Some((
                    v.session.upgrade()?,
                    v.generation.upgrade()?,
                    details.then(|| (v.path.clone(), v.route.as_ref().map(|r| r.load(Relaxed)))),
                ))
            })
            .collect();
        #[cfg(all(feature = "profile-alloc", not(target_env = "musl")))]
        let stats = COUNTS.stats();
        #[cfg(all(feature = "profile-alloc", not(target_env = "musl")))]
        let allocations = Some(stats.allocations);
        #[cfg(not(all(feature = "profile-alloc", not(target_env = "musl"))))]
        let allocations: Option<usize> = None;
        let mut buffered = 0u64;
        let mut streams = 0;
        let mut current_streams = 0;
        let mut carriers = 0;
        let mut recovering = 0;
        let mut retiring = 0;
        let mut generations = std::collections::HashSet::new();
        let mut routes = std::collections::BTreeMap::<SocketAddr, (usize, usize)>::new();
        let mut congestion = std::collections::BTreeMap::new();
        for (session, generation, route_info) in sessions {
            let status = session.status();
            if status.error.is_none() {
                // A retained session still owns its streams and memory,
                // but cannot carry traffic until offset exchange completes.
                streams += status.active;
                let retired = generation.deadline.get().is_some();
                if retired {
                    // The generation still owns the session while its physical
                    // carrier is disconnected and waiting for recovery.
                    generations.insert(Arc::as_ptr(&generation));
                } else {
                    current_streams += status.active;
                }
                buffered += u64::from(status.buffered);
                if session.recovering() {
                    recovering += 1;
                    continue;
                }
                carriers += 1;
                if let Some((path, route)) = route_info {
                    count_congestion(&mut congestion, path.congestion.lock().unwrap().as_deref());
                    if let Some(i) = route {
                        let counts = routes.entry(app.cfg.hubs[i]).or_default();
                        counts.0 += 1;
                        counts.1 += status.active;
                    }
                }
                if retired {
                    retiring += 1;
                }
            }
        }
        self.buffered_peak.fetch_max(buffered, Relaxed);
        let process = ProcessSample::read();
        let agreed = *self.agreed.lock().unwrap();
        let maintenance = app.in_maintenance();
        let connections = app.budget.users - app.users.available_permits();
        let capacity_rejected = self.capacity_rejected.load(Relaxed);
        let map_source_rejected = self.map_source_rejected.load(Relaxed);
        let (workers, draining) = app.pool.counts();
        let mut status = json!({"wssmux":true,"state":state,"pid":std::process::id(),"role":app.cfg.role,
          "unix":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs(),
          "peer":*self.peer.lock().unwrap(),"preferred":app.cfg.hubs[self.preferred.load(Relaxed)],
          "policy":*app.cfg.policy.borrow(),"allocations":allocations,"cpu_ticks":process.cpu,"rss_kib":process.rss,"carriers":carriers,"streams":streams,
          "striped":self.striped.load(Relaxed),"duplex":self.duplex.load(Relaxed),
          "fd_soft_limit":app.budget.soft,"fd_current_limit":process.fd_limit,"fd_open":process.fd_open,
          "queue_full":self.queue_full.load(Relaxed),"control_timeout":self.control_timeout.load(Relaxed),
          "data_timeout":self.data_timeout.load(Relaxed),"capacity_rejected":capacity_rejected,
          "growth_target":app.cfg.growth_target,"sessions":app.cfg.sessions,"pool":app.cfg.floor,"per":app.cfg.per,
          "agreed_sessions":agreed.map(|c| c.sessions),"agreed_limit":agreed.map(|c| c.users),
          "workers":workers,"configured_limit":app.cfg.max,"effective_limit":app.budget.users,
          "fd_accept_errors":self.fd_errors.load(Relaxed),"rejected_users":capacity_rejected.saturating_add(map_source_rejected),
          "connections":connections,"sent":self.sent.load(Relaxed),
          "received":self.received.load(Relaxed),"reconnects":self.established.load(Relaxed).saturating_sub(1),
          "data_fallbacks":self.data_fallbacks.load(Relaxed),
          "switches":self.switches.load(Relaxed)});
        // Prometheus uses aggregate counters only. Avoid locking and
        // serializing per-route state when no status file is configured.
        if details {
            status["attempts"] = json!(*self.routes.lock().unwrap());
            status["health"] = self.health.lock().unwrap().clone();
            status["control_maps"] = json!(*self.control_maps.lock().unwrap());
            status["carrier_congestion"] = json!(congestion);
        }
        #[cfg(windows)]
        if let Some(instance) = self.status_instance.get() {
            status["status_instance"] = json!(instance);
        }
        status["clean_record_bytes"] = json!(app.cfg.clean_record_bytes);
        status["map_source_rejected"] = json!(map_source_rejected);
        #[cfg(target_os = "linux")]
        if let Some(ticks) = process.start {
            status["process_start_ticks"] = json!(ticks);
        }
        let credentials = app.cfg.credentials();
        if let Some(left) = credentials.leaf_seconds_left() {
            status["tls_leaf_seconds_remaining"] = json!(left);
            status["tls_leaf_days_remaining"] = json!(left.div_euclid(86400));
        }
        status["protocol"] = json!(if matches!(credentials.security, Security::WsMux) {
            "wsmux"
        } else {
            "wssmux"
        });
        status["control_queue_full"] = json!(self.control_queue_full.load(Relaxed));
        status["data_queue_full"] = json!(self.data_queue_full.load(Relaxed));
        status["assignment_us_max"] = json!(self.assignment_us_max.load(Relaxed));
        status["assignment_count"] = json!(self.assignment_count.load(Relaxed));
        status["backend_us_max"] = json!(self.backend_us_max.load(Relaxed));
        status["backend_count"] = json!(self.backend_count.load(Relaxed));
        status["draining_workers"] = json!(draining);
        status["worker_guard"] = app.pool.guard_status();
        status["base_workers"] = json!(app.cfg.workers);
        status["max_workers"] = json!(app.cfg.max_workers);
        status["standby_opened"] = json!(self.standby_opened.load(Relaxed));
        status["standby_taken"] = json!(self.standby_taken.load(Relaxed));
        if details {
            status["repair_verification_ms"] = self.repair_verification_ms.load(Relaxed).into();
            status["repair_grace_ms"] = self.repair_grace_ms.load(Relaxed).into();
            status["repair_cancelled"] = self.repair_cancelled.load(Relaxed).into();
            status["slow_probe_recoveries"] = self.slow_probe_recoveries.load(Relaxed).into();
            status["slow_ack_recoveries"] = self.slow_ack_recoveries.load(Relaxed).into();
            status["slow_carrier_writes"] = self.slow_carrier_writes.load(Relaxed).into();
            status["slow_first_replies"] = self.slow_first_replies.load(Relaxed).into();
            if let Some((kind, ms, unix_ms)) = *self.last_delay.lock().unwrap() {
                status["last_delay"] = json!({"kind":kind,"ms":ms,"unix_ms":unix_ms});
            }
        }
        let resources = json!({
          "recovering_carriers":recovering,
          "last_resume_ms":self.last_resume_ms.load(Relaxed),"max_resume_ms":self.max_resume_ms.load(Relaxed),
          "replay_stalls":self.replay_stalls.load(Relaxed),
          "migration_queue_ms":self.migration_queue_ms.load(Relaxed),
          "migration_dial_ms":self.migration_dial_ms.load(Relaxed),
          "migration_queue_timeouts":self.migration_queue_timeouts.load(Relaxed),
          "migration_dial_timeouts":self.migration_dial_timeouts.load(Relaxed),
          "resume_attempts":self.resume_attempts.load(Relaxed),
          "upload_limited":self.upload_limited.load(Relaxed),"duplex_limited":self.duplex_limited.load(Relaxed),
          "carrier_resumes":self.resumed.load(Relaxed),"resume_failures":self.resume_failed.load(Relaxed),
          "current_carriers":carriers-retiring,"retiring_carriers":retiring,
          "retiring_generations":generations.len(),"carrier_limit":carrier_limit(app.cfg.sessions),
          "carrier_slots_used":carrier_limit(app.cfg.sessions)-app.carriers.available_permits(),
          "carrier_slots_peak":self.carrier_slots_peak.load(Relaxed),
          "pressure_retirements":self.pressure_retirements.load(Relaxed),
          "runtime_tasks":tokio::runtime::Handle::current().metrics().num_alive_tasks()+app.pool.extra_tasks(),
          "fd_paused":*app.pressure.borrow(),"fd_pauses":self.fd_pauses.load(Relaxed),
          "buffered_bytes":buffered,"sampled_peak_bytes":self.buffered_peak.load(Relaxed),
          "receive_total":app.cfg.receive_total,"receive_total_auto":app.cfg.receive_total_auto,
          "receive_per_carrier":app.cfg.receive,"stream_window":app.cfg.stream,
          "backend_failures":self.backend_failures.load(Relaxed),
          "backend_timeouts":self.backend_timeouts.load(Relaxed),
          "backend_queue_timeouts":self.backend_queue_timeouts.load(Relaxed),
          "backend_pacing_timeouts":self.backend_pacing_timeouts.load(Relaxed),
          "backend_connect_timeouts":self.backend_connect_timeouts.load(Relaxed),
          "backend_dns_timeouts":self.backend_dns_timeouts.load(Relaxed),
          "backend_refused":self.backend_refused.load(Relaxed),
          "dns_failures":self.dns_failures.load(Relaxed),
          "connection_errors":self.connection_errors.load(Relaxed),
          "relay_failures":self.relay_failures.load(Relaxed),
          "half_closed":self.half_open.load(Relaxed),"half_expired":self.half_expired.load(Relaxed)
        });
        if let (Value::Object(snapshot), Value::Object(extra)) = (&mut status, resources) {
            snapshot.extend(extra);
            if let Value::Object(fields) = app.resources.status(app) {
                snapshot.extend(fields);
            }
            snapshot.insert(
                "queue_abandoned".into(),
                self.queue_abandoned.load(Relaxed).into(),
            );
            snapshot.insert(
                "drain_idle_seconds".into(),
                app.cfg.drain_idle.as_secs().into(),
            );
            snapshot.insert("restart_id".into(), credentials.restart_id.clone().into());
            snapshot.insert("current_streams".into(), current_streams.into());
            snapshot.insert("maintenance".into(), maintenance.into());
            snapshot.insert(
                "maintenance_rejected".into(),
                self.maintenance_rejected.load(Relaxed).into(),
            );
            snapshot.insert("drained".into(), (maintenance && connections == 0).into());
            #[cfg(unix)]
            if let Some((id, accepted)) = *self.reload_ack.lock().unwrap() {
                snapshot.insert("reload_ack".into(), json!({"id":id,"accepted":accepted}));
            }
            snapshot.insert("reload_ok".into(), self.reload_ok.load(Relaxed).into());
            snapshot.insert(
                "reload_rejected".into(),
                self.reload_rejected.load(Relaxed).into(),
            );
            snapshot.insert("drain_seconds".into(), app.cfg.drain.as_secs().into());
            if app.cfg.role == "server" {
                if details && let Some(readiness) = self.server_readiness.get() {
                    snapshot.insert("server_admission".into(), json!(readiness.snapshot(app)));
                }
                snapshot.insert(
                    "queue_per_map".into(),
                    app.cfg.queue_per_map.min(app.budget.users).into(),
                );
                snapshot.insert("live_lanes".into(), self.live_lanes.load(Relaxed).into());
                let slots = agreed.map_or(app.cfg.sessions, |a| a.sessions);
                let users = agreed.map_or(app.budget.users, |a| a.users);
                snapshot.insert(
                    "assignment_limit".into(),
                    users.min(slots * app.cfg.per).into(),
                );
                snapshot.insert(
                    "queue_limit".into(),
                    app.cfg.queue_limit.min(app.budget.users).into(),
                );
                snapshot.insert(
                    "route_timeout".into(),
                    app.cfg.route_timeout.as_secs().into(),
                );
            } else if details {
                let load = routes.into_iter().map(|(addr, (carriers, streams))| {
                    json!({"addr": addr, "carriers": carriers, "streams": streams})
                }).collect();
                snapshot.insert("route_load".into(), Value::Array(load));
            }
            snapshot.insert("spread_routes".into(), app.cfg.spread_routes.into());
            snapshot.insert("control_silence".into(), app.cfg.control_silence.into());
            snapshot.insert("peer_scores".into(), self.peer_scores.load(Relaxed).into());
            snapshot.insert("tcp_samples".into(), self.tcp_samples.load(Relaxed).into());
            snapshot.insert(
                "adaptive_penalized".into(),
                self.adaptive_penalized.load(Relaxed).into(),
            );
            snapshot.insert(
                "tcp_penalized".into(),
                self.tcp_penalized.load(Relaxed).into(),
            );
            snapshot.insert("load_aware".into(), app.cfg.load_aware.into());
            snapshot.insert(
                "adaptive_scheduler".into(),
                app.cfg.adaptive_scheduler.into(),
            );
            snapshot.insert("adaptive_pacing".into(), app.cfg.adaptive_pacing.into());
            snapshot.insert(
                "pacing_waits".into(),
                self.pacing_waits.load(Relaxed).into(),
            );
            snapshot.insert(
                "loss_record_turns".into(),
                self.loss_record_turns.load(Relaxed).into(),
            );
            snapshot.insert("stripe_adaptive".into(), app.cfg.stripe_adaptive.into());
            #[cfg(feature = "scheduler-profile")]
            snapshot.insert(
                "scheduler_profile".into(),
                server::scheduler_profile::snapshot(),
            );
            #[cfg(all(feature = "profile-alloc", not(target_env = "musl")))]
            snapshot.insert(
                "live_heap_bytes".into(),
                stats
                    .bytes_allocated
                    .saturating_sub(stats.bytes_deallocated)
                    .into(),
            );
        }
        status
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
        if !exclusive {
            // A FIFO could replace the lock path after configuration validation.
            options.custom_flags(libc::O_NONBLOCK);
        }
    }
    options.open(path)
}

fn status_extension(path: &str) -> Result<()> {
    if !path.ends_with(".json") {
        return Err("status_file must end in .json".into());
    }
    Ok(())
}

pub(super) fn read_status(path: &str) -> Result<Vec<u8>> {
    status_extension(path)?;
    settings::read_input(
        path,
        "status_file must be a regular WSSMux snapshot",
        "status snapshot too large",
    )
}

fn check_lock_type(meta: fs::Metadata) -> Result<()> {
    if !meta.is_file() {
        return Err("status_file lock must be a regular file".into());
    }
    Ok(())
}

pub fn check_status_path(path: &str, role: &str) -> Result<()> {
    status_extension(path)?;
    // Validate without creating or acquiring a lock during a live service check.
    match fs::metadata(format!("{path}.lock")) {
        Ok(meta) => check_lock_type(meta)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
        Ok(meta) => {
            if !meta.is_file() {
                return Err("status_file must be a regular WSSMux snapshot".into());
            }
            let old = serde_json::from_slice::<Value>(&read_status(path)?).ok();
            if !old.is_some_and(|v| v["wssmux"] == true && v["role"] == role) {
                return Err("refusing to overwrite an unrelated status_file".into());
            }
            Ok(())
        }
    }
}

fn claim_status(path: &str, role: &str) -> Result<fs::File> {
    let lock = open_private(&format!("{path}.lock"), false)?;
    check_lock_type(lock.metadata()?)?;
    lock.try_lock()
        .map_err(|e| format!("cannot lock status_file: {e}"))?;
    check_status_path(path, role)?;
    Ok(lock)
}

#[cfg(windows)]
fn mark_status_owner(path: &str, metrics: &Metrics) -> Result<fs::File> {
    use ring::rand::{SecureRandom, SystemRandom};
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_DELETE_ON_CLOSE: u32 = 0x0400_0000;
    let mut bytes = [0; 8];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| "status instance ID unavailable")?;
    let instance = u64::from_le_bytes(bytes);
    let owner = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
        .open(format!("{path}.{}.{instance}.owner", std::process::id()))?;
    owner.try_lock()?;
    metrics
        .status_instance
        .set(instance)
        .map_err(|_| "status instance already set")?;
    Ok(owner)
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

fn write_snapshot(file: impl std::io::Write, snapshot: &Value) -> std::io::Result<()> {
    use std::io::{BufWriter, Write};
    // JSON formatting produces many short writes. Surface any buffered
    // write error before the caller replaces the published snapshot.
    let mut out = BufWriter::with_capacity(8192, file);
    serde_json::to_writer(&mut out, snapshot)?;
    out.write_all(b"\n")?;
    out.flush()
}

// A Windows reader can briefly prevent replacement by opening the old
// snapshot without FILE_SHARE_DELETE. Retry only the atomic rename.
#[cfg(windows)]
fn replace_snapshot(mut rename: impl FnMut() -> std::io::Result<()>) -> std::io::Result<()> {
    let mut result = rename();
    for delay in [2, 4, 8, 16, 32] {
        match &result {
            Err(error) if matches!(error.raw_os_error(), Some(5 | 32 | 33)) => {
                std::thread::sleep(Duration::from_millis(delay));
                result = rename();
            }
            _ => break,
        }
    }
    result
}

fn publish(app: &App, state: &str, metrics: Option<&prometheus::Cache>) -> Result<()> {
    if metrics.is_none() && app.cfg.status_file.is_none() {
        return Ok(());
    }
    // The initial Linux resource sample may still be running. A running
    // server snapshot must include admission data for the bound listeners.
    let state = if state == "running"
        && app.cfg.role == "server"
        && app.metrics.server_readiness.get().is_none()
    {
        "starting"
    } else {
        state
    };
    let snapshot = app
        .metrics
        .snapshot(app, state, app.cfg.status_file.is_some());
    if let Some(cache) = metrics {
        cache.send_replace(prometheus::snapshot_response(&snapshot));
    }
    if let Some(path) = &app.cfg.status_file {
        let (tmp, file) = snapshot_file(path)?;
        let result = write_snapshot(file, &snapshot).and_then(|_| {
            #[cfg(windows)]
            return replace_snapshot(|| fs::rename(&tmp, path));
            #[cfg(not(windows))]
            fs::rename(&tmp, path)
        });
        if result.is_err() {
            let _ = fs::remove_file(tmp);
        }
        result?;
    }
    Ok(())
}
pub fn admitting(v: &Value, file: &settings::File) -> Result<()> {
    if v["restart_id"] != file.restart_id()? || v["policy"] != json!(file.policy()?) {
        return Err("configuration differs from running service".into());
    }
    if let Some(unmatched) = v["control_maps"]["unmatched"].as_array()
        && !unmatched.is_empty()
    {
        if file.role == "server" {
            let listeners: Vec<_> = unmatched
                .iter()
                .filter_map(|i| {
                    let rule = file.map.get(usize::try_from(i.as_u64()?).ok()?)?;
                    let (listener, _) = rule.split_once('=')?;
                    Some(listener)
                })
                .collect();
            return Err(format!(
                "map targets missing from client allow list: {}",
                listeners.join(", ")
            )
            .into());
        }
        return Err(format!(
            "{} server map target(s) missing from client allow list",
            unmatched.len()
        )
        .into());
    }
    let users = v["connections"].as_u64().ok_or("missing user count")?;
    let limit = v["effective_limit"].as_u64().ok_or("missing user limit")?;
    let agreed = v["agreed_limit"].as_u64().unwrap_or(limit);
    let slots = v["assignment_limit"].as_u64().unwrap_or(agreed);
    let streams = v["current_streams"]
        .as_u64()
        .ok_or("missing stream count")?;
    let full_peer = v["agreed_limit"]
        .as_u64()
        .is_some_and(|cap| v["live_lanes"].as_u64().is_some_and(|used| used >= cap));
    let admission = &v["server_admission"];
    if let Some(blocked) = admission["blocked_maps"].as_array()
        && !blocked.is_empty()
    {
        let listeners: Vec<_> = blocked.iter().filter_map(Value::as_str).collect();
        return Err(format!("mapping capacity exhausted: {}", listeners.join(", ")).into());
    }
    if admission["queue_full"] == true {
        return Err("server assignment queue full".into());
    }
    if admission["available_lanes"] == 0 {
        return Err("no available server carrier lanes".into());
    }
    if full_peer || users >= limit.min(agreed) || streams >= slots || v["resource_remaining"] == 0 {
        return Err("admission capacity exhausted".into());
    }
    Ok(())
}

pub(super) fn ready(v: &Value, _path: &str) -> Result<()> {
    check_ready_snapshot(v)?;
    #[cfg(windows)]
    {
        // The stable lock may already belong to a replacement process.
        let pid = v["pid"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or("missing or invalid pid")?;
        let instance = v["status_instance"]
            .as_u64()
            .ok_or("missing status instance")?;
        let owner = match fs::File::open(format!("{_path}.{pid}.{instance}.owner")) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err("tunnel process no longer running".into());
            }
            result => result?,
        };
        match owner.try_lock_shared() {
            Err(fs::TryLockError::WouldBlock) => {}
            Err(fs::TryLockError::Error(e)) => return Err(e.into()),
            Ok(()) => return Err("tunnel process no longer running".into()),
        }
    }
    Ok(())
}

fn check_ready_snapshot(v: &Value) -> Result<()> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let stamp = v["unix"].as_u64().ok_or("missing timestamp")?;
    if v["state"] != "running"
        || v["maintenance"] == true
        || v["fd_paused"] == true
        || stamp > now
        || now - stamp > 5
        || v["peer"].is_null()
        || v["current_carriers"].as_u64().unwrap_or_default() == 0
    {
        return Err("no fresh connected tunnel".into());
    }
    #[cfg(target_os = "linux")]
    check_snapshot_process(v)?;
    Ok(())
}

#[cfg(unix)]
fn signal_reload(kill: &Path, pid: u32) -> std::io::Result<std::process::ExitStatus> {
    use std::process::Command;
    let pid = pid.to_string();
    match Command::new(kill).args(["-HUP", &pid]).status() {
        // Minimal Linux images may only have the shell's built-in kill.
        // Pass the validated PID as data and never retry a delivered signal.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Command::new("/bin/sh")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .args(["-c", r#"kill -HUP "$1""#, "wssmux", &pid])
            .status(),
        result => result,
    }
}

// The command owns a private marker only while awaiting its HUP.
// A previous reload can finish in this interval but cannot echo a new ID.
#[cfg(unix)]
struct ReloadRequest(String);
#[cfg(unix)]
impl Drop for ReloadRequest {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
#[cfg(unix)]
fn request_reload(path: &str) -> Result<(ReloadRequest, u64)> {
    use ring::rand::{SecureRandom, SystemRandom};
    use std::io::Write;
    let mut bytes = [0; 8];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| "reload ID unavailable")?;
    let marker = format!("{path}.reload");
    let mut file = open_private(&marker, true).map_err(|e| {
        format!("cannot create {marker}, check for an active or interrupted reload: {e}")
    })?;
    let guard = ReloadRequest(marker);
    file.write_all(&bytes)?;
    Ok((guard, u64::from_le_bytes(bytes)))
}
#[cfg(unix)]
fn reload_id(path: &str) -> Option<u64> {
    let bytes = settings::read_input(
        format!("{path}.reload"),
        "invalid reload marker",
        "reload marker too large",
    )
    .ok()?;
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}
#[cfg(unix)]
pub fn reload_service(cfg: &Config) -> Result<()> {
    let pid = std::env::var("MAINPID")?.parse::<u32>()?;
    if pid <= 1 || pid > i32::MAX as u32 {
        return Err("invalid service pid".into());
    }
    let read = |path: &str| -> Result<Value> {
        let v: Value = serde_json::from_slice(&read_status(path)?)?;
        if v["wssmux"] != true
            || v["pid"] != pid
            || v["role"] != cfg.role
            || v["state"] != "running"
        {
            return Err("wrong service snapshot".into());
        }
        #[cfg(target_os = "linux")]
        check_snapshot_process(&v)?;
        Ok(v)
    };
    let path = cfg
        .status_file
        .as_deref()
        .ok_or("verified reload requires status_file")?;
    let before = read(path)?;
    if !before["reload_ok"].is_u64() || !before["reload_rejected"].is_u64() {
        return Err("service cannot confirm reload".into());
    }
    let (_request, id) = request_reload(path)?;
    if !signal_reload(Path::new("/bin/kill"), pid)?.success() {
        return Err("cannot signal service".into());
    }
    let expected = json!(*cfg.policy.borrow());
    let until = std::time::Instant::now() + Duration::from_secs(6);
    while std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(100));
        let v = read(path)?;
        if v["process_start_ticks"] != before["process_start_ticks"] {
            return Err("service changed during reload".into());
        }
        if v["reload_ack"]["id"] != id {
            continue;
        }
        if v["reload_ack"]["accepted"] != true {
            return Err("live reload rejected, check for changes requiring restart".into());
        }
        if v["reload_ok"] != before["reload_ok"]
            && v["policy"] == expected
            && v["restart_id"] == cfg.credentials().restart_id
        {
            return Ok(());
        }
    }
    Err("reload acknowledgment timed out".into())
}

#[cfg(any(unix, test))]
async fn reload_certificate(app: &App, file: &settings::File) -> Result<bool> {
    let file = file.clone();
    let next = tokio::task::spawn_blocking(move || file.reload_certificate()).await?;
    let (accepted, reason) = match next {
        Ok((security, expires)) => {
            let mut active = app.cfg.credentials.write().unwrap();
            let next = Arc::new(settings::Credentials {
                leaf_expires_at: Some(expires),
                restart_id: active.restart_id.clone(),
                pin: active.pin,
                token: active.token.clone(),
                security,
                authorization: active.authorization.clone(),
            });
            *active = next.clone();
            drop(active);
            next.warn_if_expiring();
            (true, "applied")
        }
        Err(error) => (false, error.reason()),
    };
    log_certificate_reload(accepted, reason);
    Ok(accepted)
}

#[cfg(any(unix, test))]
fn log_certificate_reload(accepted: bool, reason: &str) {
    log_event!(
        "{}",
        json!({"event":"certificate_reload","accepted":accepted,"reason":reason})
    );
}

#[cfg(unix)]
async fn reload_credentials(app: &App, path: &Path, file: &settings::File) -> Result<bool> {
    let file = file.clone();
    let path = path.to_owned();
    let status = app.cfg.status_file.clone();
    let (id, next) = tokio::task::spawn_blocking(move || {
        let id = status.as_deref().and_then(reload_id);
        (id, file.reload(&path))
    })
    .await?;
    let (accepted, reason) = match next {
        Ok((policy, mut credentials)) => {
            credentials.warn_if_expiring();
            let mut active = app.cfg.credentials.write().unwrap();
            let next = Arc::get_mut(&mut credentials).expect("new credentials");
            next.warn_if_short();
            if app.cfg.role == "server"
                && app.cfg.revoke_on_token_reload
                && next.token != active.token
            {
                active.authorization.request_stop();
            } else {
                next.authorization.clone_from(&active.authorization);
            }
            *active = credentials;
            drop(active);
            app.cfg.policy.send_if_modified(|old| {
                let changed = *old != policy;
                *old = policy;
                changed
            });
            (true, "applied")
        }
        Err(error) => (false, error.reason()),
    };
    let counter = if accepted {
        &app.metrics.reload_ok
    } else {
        &app.metrics.reload_rejected
    };
    counter.fetch_add(1, Relaxed);
    if let Some(id) = id {
        *app.metrics.reload_ack.lock().unwrap() = Some((id, accepted));
    }
    log_event!(
        "{}",
        json!({"event":"reload","accepted":accepted,"reason":reason})
    );
    Ok(accepted)
}

async fn signal(_app: &App, _path: &Path, _file: &settings::File) -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        let mut hup = signal(SignalKind::hangup())?;
        let mut pause = signal(SignalKind::user_defined1())?;
        let mut resume = signal(SignalKind::user_defined2())?;
        let mut stamp = _app.cfg.certificate_stamp;
        let period = Duration::from_secs(30);
        let mut check = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let control = either(term.recv(), either(tokio::signal::ctrl_c(), hup.recv()));
            let events = either(control, either(pause.recv(), resume.recv()));
            let event = match either(events, check.tick()).await {
                Side::First(event) => event,
                Side::Second(_) => {
                    let file = _file.clone();
                    let observed =
                        tokio::task::spawn_blocking(move || file.certificate_stamp()).await?;
                    match observed {
                        Some(Err(error)) => log_certificate_reload(false, error.reason()),
                        Some(Ok(current))
                            if stamp != Some(current)
                                && reload_certificate(_app, _file).await? =>
                        {
                            stamp = Some(current);
                        }
                        _ => {}
                    }
                    continue;
                }
            };
            let event = match event {
                Side::First(event) => event,
                Side::Second(Side::First(None) | Side::Second(None)) => break,
                Side::Second(change) => {
                    let enabled = matches!(change, Side::First(_));
                    _app.maintenance
                        .store(enabled, std::sync::atomic::Ordering::SeqCst);
                    log_event!("{}", json!({"event":"maintenance","enabled":enabled}));
                    continue;
                }
            };
            match event {
                Side::First(_) => break,
                Side::Second(Side::First(r)) => {
                    r?;
                    break;
                }
                Side::Second(Side::Second(None)) => break,
                Side::Second(Side::Second(Some(_))) => {
                    let file = _file.clone();
                    let observed =
                        tokio::task::spawn_blocking(move || file.certificate_stamp()).await?;
                    if reload_credentials(_app, _path, _file).await? {
                        stamp = observed.and_then(std::result::Result::ok);
                    }
                }
            }
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}
pub async fn serve(app: Arc<App>, path: &Path, file: &settings::File) -> Result<()> {
    let _status_lock = app
        .cfg
        .status_file
        .as_deref()
        .map(|path| claim_status(path, &app.cfg.role))
        .transpose()?;
    let listener = match app.cfg.metrics_bind {
        Some(addr) => Some(tokio::net::TcpListener::bind(addr).await?),
        None => None,
    };
    let cache = listener
        .as_ref()
        .map(|_| tokio::sync::watch::Sender::new(Arc::new(String::new())));
    #[cfg(windows)]
    let _owner = app
        .cfg
        .status_file
        .as_deref()
        .map(|path| mark_status_owner(path, &app.metrics))
        .transpose()?;
    publish(&app, "starting", cache.as_ref())?;
    let mut pending = None;
    let monitor = async {
        if app.cfg.status_file.is_none() && cache.is_none() {
            return std::future::pending::<()>().await;
        }
        loop {
            let owner = app.clone();
            let metrics = cache.clone();
            let job = pending.insert(tokio::task::spawn_blocking(move || {
                publish(&owner, "running", metrics.as_ref())
            }));
            let result = job.await;
            pending.take();
            if let Err(e) = result.unwrap_or_else(|e| Err(e.into())) {
                log_event!("{}", json!({"event":"status_error","error":e.to_string()}));
            }
            // Coalesce bursts at the admission boundary. Do not write a
            // status file for every short-lived connection at capacity.
            sleep(Duration::from_millis(100)).await;
            let _ = timeout(Duration::from_millis(900), app.metrics.saturated.notified()).await;
        }
    };
    let endpoint = async {
        match (listener, &cache) {
            (Some(listener), Some(cache)) => prometheus::serve(listener, cache).await,
            _ => std::future::pending().await,
        }
    };
    let mut service = pin!(run(app.clone()));
    let result = match either(
        &mut service,
        either(either(signal(&app, path, file), endpoint), monitor),
    )
    .await
    {
        Side::First(r) => r,
        Side::Second(event) => {
            app.users.close();
            let prior = pending.take();
            let stopping = app.clone();
            let metrics = cache.clone();
            pending = Some(tokio::spawn(async move {
                if let Some(job) = prior {
                    let _ = job.await;
                }
                tokio::task::spawn_blocking(move || {
                    publish(&stopping, "stopping", metrics.as_ref())
                })
                .await?
            }));
            let drain = async {
                while app.users.available_permits() != app.budget.users {
                    sleep(Duration::from_millis(25)).await;
                }
            };
            let grace = if matches!(&event, Side::First(Side::First(Ok(())))) {
                app.cfg.shutdown_drain
            } else {
                Duration::from_secs(5)
            };
            let r = match either(&mut service, timeout(grace, drain)).await {
                Side::First(r) => r,
                Side::Second(_) => {
                    app.halt.request_stop();
                    service.await
                }
            };
            if let Side::First(Side::First(Err(e)) | Side::Second(Err(e))) = event {
                Err(e)
            } else {
                r
            }
        }
    };
    // A cancelled monitor may still own a blocking write. Preserve snapshot order.
    if let Some(job) = pending {
        let _ = job.await;
    }
    publish(&app, "stopped", cache.as_ref())?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_only_snapshot_preserves_prometheus_output() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, _up, _peer) = resume::tests::wsmux_pair("metrics-only").await;
                let metrics = &app.metrics;
                *metrics.health.lock().unwrap() = json!([{"addr": "127.0.0.1:8000"}]);
                metrics.routes.lock().unwrap().insert(
                    "127.0.0.1:8000".parse().unwrap(),
                    Attempts {
                        success: 12,
                        failed: 2,
                        ..Attempts::default()
                    },
                );
                metrics.repair_cancelled.store(2, Relaxed);
                metrics.repair_verification_ms.store(280, Relaxed);
                metrics.repair_grace_ms.store(17, Relaxed);
                let full = metrics.snapshot(&app, "running", true);
                assert_eq!(full["repair_cancelled"], 2);
                assert_eq!(full["repair_verification_ms"], 280);
                assert_eq!(full["repair_grace_ms"], 17);
                let mut compact = metrics.snapshot(&app, "running", false);
                assert_eq!(full["attempts"]["127.0.0.1:8000"]["success"], 12);
                assert_eq!(full["health"][0]["addr"], "127.0.0.1:8000");
                for key in ["attempts", "health", "control_maps", "carrier_congestion"] {
                    assert!(full.get(key).is_some());
                    assert!(compact.get(key).is_none());
                }
                // These live readings can change between the two snapshots.
                for key in ["unix", "rss_kib", "fd_open"] {
                    compact[key] = full[key].clone();
                }
                assert_eq!(prometheus::render(&full), prometheus::render(&compact));
            });
    }

    #[test]
    fn congestion_counts_group_repeated_and_missing_names() {
        let mut counts = std::collections::BTreeMap::new();
        for name in [
            None,
            Some("cubic"),
            Some("bbr"),
            Some("cubic"),
            None,
            Some("unknown"),
        ] {
            count_congestion(&mut counts, name);
        }
        assert_eq!(json!(counts), json!({"unknown": 3, "cubic": 2, "bbr": 1}));
    }

    #[test]
    fn automatic_certificate_rotation_uses_only_the_active_tls_settings() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "wssmux-renewal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        fs::create_dir(&dir)?;
        let cert = dir.join("cert.der");
        let key = dir.join("key.der");
        let token = dir.join("token");
        let config = dir.join("server.toml");
        let save = |path: &std::path::Path, contents: &[u8]| -> Result<()> {
            use std::io::Write;
            let mut options = fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            options.open(path)?.write_all(contents)?;
            Ok(())
        };
        let result = (|| {
            save(&cert, include_bytes!("../../fixtures/pki/valid.der"))?;
            save(&key, include_bytes!("../../fixtures/pki/valid-key.der"))?;
            save(&token, b"test-token-rotation")?;
            let original = format!(
                "role='server'\nhub='127.0.0.1:8443'\nmap=['127.0.0.1:8080=9000']\ntls='12'\ncert={}\nkey={}\ntoken_file={}\n",
                json!(cert),
                json!(key),
                json!(token)
            );
            save(&config, original.as_bytes())?;
            let file = settings::read(&config)?;
            let app = App::new(
                Config::parse(file.clone())?,
                descriptors::Budget {
                    soft: None,
                    users: 8,
                    pending: 1,
                },
            );
            let before = app.cfg.credentials();
            let policy = *app.cfg.policy.borrow();
            save(&config, b"staged configuration is unfinished")?;
            fs::remove_file(&token)?;
            save(&cert, include_bytes!("../../fixtures/pki/renewed.der"))?;
            save(&key, include_bytes!("../../fixtures/pki/renewed-key.der"))?;
            runtime(RuntimeConfig::new(1, 8).unwrap())?.block_on(async {
                let accepted = reload_certificate(&app, &file).await?;
                assert!(
                    accepted,
                    "staged configuration prevented certificate renewal"
                );
                let updated = app.cfg.credentials();
                assert!(!Arc::ptr_eq(&before, &updated));
                assert_eq!(before.token, updated.token);
                assert!(Arc::ptr_eq(&before.authorization, &updated.authorization));
                assert_eq!(before.restart_id, updated.restart_id);
                assert!(*app.cfg.policy.borrow() == policy);
                assert_eq!(app.metrics.reload_ok.load(Relaxed), 0);

                let Security::Listen(server) = &updated.security else {
                    panic!("expected TLS server credentials");
                };
                let listener = Listener::bind("127.0.0.1:0".parse()?).await?;
                let addr = listener.local_addr()?;
                let mut roots = rustls::RootCertStore::empty();
                roots.add(rustls::pki_types::CertificateDer::from(
                    include_bytes!("../../fixtures/pki/root.der").as_slice(),
                ))?;
                use wssmux_transport::tls::{Client, Versions};
                let client = Client::new(roots, Versions::V12, false)?;
                let server = server.clone();
                let mut ctx = scope(app.halt.token(), 3);
                let accept = tokio::spawn(async move {
                    let socket = listener.accept(&mut ctx).await?;
                    server.accept(socket, &mut ctx).await
                });
                let mut ctx = scope(app.halt.token(), 3);
                let socket = Tcp::connect(addr, &mut ctx).await?;
                let tls = client
                    .connect(socket, "test.local".try_into()?, &mut ctx)
                    .await?;
                let _server_socket = accept.await??;
                assert_eq!(
                    tls.state().peer_certificates().unwrap()[0].as_ref(),
                    include_bytes!("../../fixtures/pki/renewed.der")
                );

                save(&key, include_bytes!("../../fixtures/pki/valid-key.der"))?;
                assert!(!reload_certificate(&app, &file).await?);
                assert!(Arc::ptr_eq(&updated, &app.cfg.credentials()));
                Result::Ok(())
            })
        })();
        fs::remove_dir_all(dir)?;
        result
    }

    #[test]
    fn smux_connection_errors_keep_their_operational_reason() {
        use wssmux_smux::Error::*;
        for (error, reason) in [
            (Closed, "closed"),
            (Reset, "closed"),
            (Timeout, "timeout"),
            (Idle, "timeout"),
            (Capacity, "capacity"),
            (Exhausted, "capacity"),
            (Protocol, "protocol"),
            (ConsumedAhead, "protocol"),
            (ReceiveAccounting, "receive_accounting"),
            (Driver, "failed"),
        ] {
            assert_eq!(failure_reason(&error), reason, "{error:?}");
        }
        assert_eq!(failure_reason(&std::io::Error::other(Reset)), "closed");
    }

    #[test]
    fn route_log_sampling_keeps_attempt_totals_and_separates_stages() {
        let mut counts = Attempts::default();
        assert_eq!(counts.failure("tcp", "timeout", false), None);
        assert!(counts.log_counts.is_empty());
        assert_eq!(counts.failure("tcp", "timeout", true), Some((2, 1)));
        assert_eq!(counts.failure("tcp", "timeout", true), Some((3, 2)));
        assert_eq!(counts.failure("tcp", "timeout", true), None);
        assert_eq!(counts.failure("tls", "timeout", true), Some((5, 1)));
        assert_eq!(counts.failure("tls", "tls_failed", true), Some((6, 1)));
        assert_eq!(counts.failure("tcp", "timeout", true), Some((7, 4)));
        assert_eq!(json!(counts), json!({"success": 0, "failed": 7}));
    }

    #[test]
    fn route_refusals_keep_separate_log_counts() {
        use server::Refusal;
        let metrics = Metrics::default();
        for refusal in [
            Refusal::Capacity,
            Refusal::Queue("data_queue_full"),
            Refusal::Queue("control_queue_full"),
            Refusal::Queue("mapping_queue_full"),
            Refusal::Queue("mapping_queue_full"),
        ] {
            metrics.connection_error("forward", &refusal, true);
        }
        let counts = metrics.connection_log_counts.lock().unwrap();
        assert_eq!(counts[&("forward", "capacity")], 1);
        assert_eq!(counts[&("forward", "data_queue_full")], 1);
        assert_eq!(counts[&("forward", "control_queue_full")], 1);
        assert_eq!(counts[&("forward", "mapping_queue_full")], 2);
        assert_eq!(metrics.connection_errors.load(Relaxed), 5);
    }

    #[test]
    fn failure_reason_uses_types_and_never_error_text() {
        let auth = ws::Error::Authentication;
        let refused = ws::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionRefused));
        let unrelated = std::io::Error::other("auth_failed: secret.example");
        assert_eq!(failure_reason(&auth), "auth_failed");
        assert_eq!(failure_reason(&refused), "refused");
        assert_eq!(failure_reason(&Failure::Dns), "dns");
        assert_eq!(failure_reason(&Failure::PinMismatch), "pin_mismatch");
        assert_eq!(
            failure_reason(&Failure::MissingCertificate),
            "missing_certificate"
        );
        assert_eq!(
            failure_reason(&wssmux_smux::Error::ReceiveAccounting),
            "receive_accounting"
        );
        assert_eq!(
            failure_reason(&Failure::TargetNotAllowed),
            "target_not_allowed"
        );
        assert_eq!(failure_reason(&unrelated), "failed");
    }
    #[cfg(unix)]
    #[test]
    fn reload_signals_a_child_when_the_external_kill_is_missing() -> Result<()> {
        use std::os::unix::process::ExitStatusExt;
        let mut child = std::process::Command::new("sleep").arg("3").spawn()?;
        let result = signal_reload(Path::new("/bin/wssmux-missing-kill"), child.id());
        let status = child.wait()?;
        assert!(result?.success());
        assert_eq!(status.signal(), Some(libc::SIGHUP));
        Ok(())
    }

    #[test]
    fn paused_admission_is_not_ready() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut v = json!({"pid":std::process::id(), "state":"running", "unix":now,
                           "peer":"localhost", "current_carriers":1, "fd_paused":false});
        #[cfg(target_os = "linux")]
        {
            assert!(check_ready_snapshot(&v).is_err());
            for bad in [Value::Null, json!("0"), json!(u64::MAX)] {
                v["process_start_ticks"] = bad;
                assert!(check_ready_snapshot(&v).is_err());
            }
            v["process_start_ticks"] = json!(process_start_ticks(std::process::id()).unwrap());
        }
        assert!(check_ready_snapshot(&v).is_ok());
        v["fd_paused"] = true.into();
        assert!(check_ready_snapshot(&v).is_err());
    }

    #[test]
    fn procfs_preserves_counters_when_name_ends_mid_character() {
        let stat = b"42 (worker ) \xc3) S 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 222 23";
        assert_eq!(parse_cpu_ticks(stat), Some(29));
        assert_eq!(live_start_ticks(stat), Some(222));
        assert_eq!(
            parse_rss_kib(b"Name:\tworker \xc3\nVmRSS:\t123 kB\n"),
            Some(123)
        );
        assert_eq!(parse_rss_kib(b"Name:\tVmRSS: 123 kB\n"), None);
        assert_eq!(parse_rss_kib(b"VmRSS:\t\xff kB\n"), None);
        assert_eq!(live_start_ticks(b"42 (missing delimiter"), None);
    }

    #[test]
    fn process_stat_fields_are_independent_and_ignore_parentheses_in_names() {
        let stat = "42 (worker ) 1) S 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 222 23";
        assert_eq!(parse_cpu_ticks(stat.as_bytes()), Some(29));
        assert_eq!(live_start_ticks(stat.as_bytes()), Some(222));
        let overflow = stat.replace(" 14 ", " 18446744073709551615 ");
        assert_eq!(parse_cpu_ticks(overflow.as_bytes()), None);
        assert_eq!(live_start_ticks(overflow.as_bytes()), Some(222));
        let truncated = stat.split_once(" 222").unwrap().0;
        assert_eq!(parse_cpu_ticks(truncated.as_bytes()), Some(29));
        assert_eq!(live_start_ticks(truncated.as_bytes()), None);
        for state in ["Z", "X", "x"] {
            assert_eq!(
                live_start_ticks(stat.replace(" S ", &format!(" {state} ")).as_bytes()),
                None
            );
        }
    }

    #[test]
    #[cfg(windows)]
    fn windows_snapshot_has_no_procfs_counters() {
        let sample = ProcessSample::read();
        assert_eq!(
            (sample.cpu, sample.rss, sample.fd_limit, sample.fd_open),
            (None, None, None, None)
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn zombie_process_stat_has_no_live_identity() -> Result<()> {
        let stat = fs::read("/proc/self/stat")?;
        assert!(live_start_ticks(&stat).is_some());
        let mut zombie = stat;
        let end = zombie.iter().rposition(|&b| b == b')').unwrap();
        zombie[end + 2] = b'Z';
        assert_eq!(live_start_ticks(&zombie), None);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn snapshot_replacement_survives_a_brief_windows_reader() -> Result<()> {
        use std::os::windows::fs::OpenOptionsExt;
        let path = std::env::temp_dir()
            .join(format!(
                "wssmux-reader-{}-{}.json",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_nanos()
            ))
            .to_string_lossy()
            .into_owned();
        let (tmp, file) = snapshot_file(&path)?;
        drop(file);
        fs::write(&tmp, "new")?;
        std::io::Write::write_all(&mut open_private(&path, true)?, b"old")?;
        let reader = fs::OpenOptions::new()
            .read(true)
            .share_mode(1)
            .open(&path)?;
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(12));
            drop(reader);
        });
        let result = replace_snapshot(|| fs::rename(&tmp, &path));
        release.join().unwrap();
        let contents = fs::read_to_string(&path)?;
        let held = fs::OpenOptions::new()
            .read(true)
            .share_mode(1)
            .open(&path)?;
        let (blocked, file) = snapshot_file(&path)?;
        drop(file);
        assert!(replace_snapshot(|| fs::rename(&blocked, &path)).is_err());
        drop(held);
        assert_eq!(fs::read_to_string(&path)?, contents);
        fs::remove_file(blocked)?;
        fs::remove_file(&path)?;
        if result.is_err() {
            fs::remove_file(tmp)?;
        }
        result?;
        assert_eq!(contents, "new");
        Ok(())
    }

    #[test]
    fn buffered_status_preserves_bytes_and_reports_flush_errors() {
        use std::io::{self, Write};
        #[derive(Default)]
        struct Sink {
            bytes: Vec<u8>,
            writes: usize,
            fail_write: bool,
            fail_flush: bool,
        }
        impl Write for Sink {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                if self.fail_write {
                    return Err(io::ErrorKind::StorageFull.into());
                }
                self.writes += 1;
                self.bytes.extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                if self.fail_flush {
                    Err(io::ErrorKind::StorageFull.into())
                } else {
                    Ok(())
                }
            }
        }
        for n in [64, 4096] {
            let snapshot = json!({"state": "running", "items": vec![123; n], "escaped": "a\\b\nc",
                "sample": [null, true, 0.125, "ط·آ¸أ¢â‚¬آ¦ط·آ¸أ¢â‚¬ع‘ط·آ·ط¢آµط·آ·ط¢آ¯", u64::MAX]});
            let mut plain = Sink::default();
            writeln!(plain, "{snapshot}").unwrap();
            let mut buffered = Sink::default();
            write_snapshot(&mut buffered, &snapshot).unwrap();
            assert_eq!(buffered.bytes, plain.bytes);
            assert!(buffered.writes < plain.writes);
            if n == 64 {
                assert_eq!(buffered.writes, 1);
            }
        }
        // Force a write while serialization is still in progress.
        let failed = Sink {
            fail_write: true,
            ..Default::default()
        };
        assert_eq!(
            write_snapshot(failed, &json!({"items": vec![123; 4096]}))
                .unwrap_err()
                .kind(),
            io::ErrorKind::StorageFull
        );
        let full = Sink {
            fail_flush: true,
            ..Default::default()
        };
        assert_eq!(
            write_snapshot(full, &json!({})).unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
    }

    #[test]
    #[cfg(windows)]
    fn snapshot_retries_only_temporary_windows_access_conflicts() {
        use std::io::Error;
        let mut errors = [5, 32].into_iter();
        replace_snapshot(|| {
            errors
                .next()
                .map_or(Ok(()), |code| Err(Error::from_raw_os_error(code)))
        })
        .unwrap();
        assert!(errors.next().is_none());
        for (code, expected) in [(2, 1), (5, 6), (32, 6), (33, 6)] {
            let mut attempts = 0;
            let error = replace_snapshot(|| {
                attempts += 1;
                Err(Error::from_raw_os_error(code))
            })
            .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(code));
            assert_eq!(attempts, expected);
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
        drop(lock);
        fs::write(&path, r#"{"wssmux":true,"role":"client"}"#)?;
        assert!(claim_status(&path, "client").is_ok());
        assert!(claim_status(&path, "server").is_err());
        fs::write(&path, "{}")?;
        assert!(claim_status(&path, "client").is_err());
        for name in [tmp, stale, format!("{path}.lock"), path] {
            fs::remove_file(name)?;
        }
        fs::remove_dir(dir)?;
        Ok(())
    }
}
