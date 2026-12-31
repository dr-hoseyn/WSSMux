use super::*;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

pub struct Budget {
    pub soft: Option<usize>,
    pub users: usize,
    pub pending: usize,
}

fn soft_limit(limits: &str) -> Option<usize> {
    limits.lines().find_map(|line| {
        line.strip_prefix("Max open files")?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

pub fn current_limit() -> Option<usize> {
    fs::read_to_string("/proc/self/limits")
        .ok()
        .and_then(|s| soft_limit(&s))
}

// Newer Linux kernels expose the count without a walk of every open FD.
// Fallback enumeration is confined to startup and pressure checks.
pub fn open_count() -> Option<usize> {
    let count = fs::metadata("/proc/self/fd").ok()?.len() as usize;
    (count != 0).then_some(count)
}

// Low bit records the binding resource. Only the monitor replenishes credits.
// A closed user returns its semaphore permit immediately, but socket memory
// may still be charged until the next kernel sample.
#[derive(Default)]
pub struct Resources {
    credits: AtomicU64,
    depleted: tokio::sync::Notify,
    memory_limit: AtomicU64,
    available: AtomicU64,
    rejected_fd: AtomicU64,
    rejected_memory: AtomicU64,
}

fn recovery_bytes(sessions: usize) -> u64 {
    // One control connection plus concurrent replacement carriers. Retained
    // streams and their live queues are already in memory.current.
    (1 + overlap_slots(sessions) as u64) * tuning::STREAM_BYTES
}

impl Resources {
    // A scaling decision must never spend a user's admission credits.
    pub fn has_capacity(&self) -> bool {
        !cfg!(target_os = "linux") || self.credits.load(Relaxed) >= 2
    }

    pub fn admit(&self) -> bool {
        !cfg!(target_os = "linux") || self.take()
    }

    fn take(&self) -> bool {
        match self
            .credits
            .try_update(Relaxed, Relaxed, |v| v.checked_sub(2))
        {
            Ok(before) => {
                // Signal only the transition to empty, not each subsequent rejection.
                if before < 4 {
                    self.depleted.notify_one();
                }
                true
            }
            Err(reason) => {
                let counter = if reason == 1 {
                    &self.rejected_memory
                } else {
                    &self.rejected_fd
                };
                counter.fetch_add(1, Relaxed);
                false
            }
        }
    }

    fn replenish(&self, before: u64, fd: u64, memory: tuning::Memory, reserve: u64) {
        let available = memory.available.map_or(u64::MAX, |n| {
            n.saturating_sub(reserve) / tuning::STREAM_BYTES
        });
        self.memory_limit.store(memory.limit.unwrap_or(0), Relaxed);
        self.available
            .store(memory.available.map_or(0, |n| n.saturating_add(1)), Relaxed);
        let reason = u64::from(available < fd);
        let slots = fd.min(available).min(u64::MAX / 2);
        // Debit accepts concurrent with procfs reads, including CAS retries.
        self.credits
            .try_update(Relaxed, Relaxed, |now| {
                let spent = (before - now) / 2;
                Some(2 * slots.saturating_sub(spent) + reason)
            })
            .unwrap();
    }

    pub fn status(&self, app: &App) -> serde_json::Value {
        let credits = self.credits.load(Relaxed);
        let permits = app.users.available_permits() as u64;
        let linux = cfg!(target_os = "linux");
        let limit = self.memory_limit.load(Relaxed);
        let available = self.available.load(Relaxed).checked_sub(1);
        let reserve = recovery_bytes(app.cfg.sessions);
        serde_json::json!({
            "memory_limit_bytes": (limit != 0).then_some(limit),
            "memory_available_bytes": available,
            "memory_recovery_bytes": linux.then_some(reserve),
            "memory_pressure": linux && (credits == 1 || available.is_some_and(|n| n < reserve + tuning::STREAM_BYTES)),
            "resource_remaining": if app.in_maintenance() || *app.pressure.borrow() {0}
                else if linux {permits.min(credits / 2)} else {permits},
            "fd_rejected": self.rejected_fd.load(Relaxed),
            "memory_rejected": self.rejected_memory.load(Relaxed),
        })
    }
}

fn refresh(app: &App) {
    let before = app.resources.credits.load(Relaxed);
    let paused = *app.pressure.borrow();
    let limits = fs::read_to_string("/proc/self/limits");

    let sample = pressure_sample(
        limits.as_deref(),
        paused,
        app.budget.soft,
        open_count,
        || {
            fs::read_dir("/proc/self/fd")
                .ok()?
                .try_fold(0usize, |n, entry| entry.map(|_| n + 1))
                .ok()
        },
        overlap_slots(app.cfg.sessions),
    );
    let next = sample.map(|(paused, _)| paused);
    if next == Some(true) && !paused {
        set_pressure(app, true);
    }
    let fd = if next.unwrap_or(paused) {
        0
    } else {
        sample.map_or(u64::MAX, |(_, n)| {
            n as u64 / if app.cfg.role == "client" { 2 } else { 1 }
        })
    };
    app.resources.replenish(
        before,
        fd,
        tuning::memory(),
        recovery_bytes(app.cfg.sessions),
    );
    // A queued accept can run immediately on another worker. Publish the
    // recovered budget before waking mapped listeners.
    if paused && next == Some(false) {
        set_pressure(app, false);
    }
}

fn pressure_sample(
    limits: std::result::Result<&str, &std::io::Error>,
    paused: bool,
    startup: Option<usize>,
    count: impl FnOnce() -> Option<usize>,
    enumerate: impl FnOnce() -> Option<usize>,
    overlap: usize,
) -> Option<(bool, usize)> {
    let limits = match limits {
        Ok(text) => text,
        Err(e) if matches!(e.raw_os_error(), Some(23 | 24)) => return Some((true, 0)),
        Err(_) => return None,
    };
    let limit = soft_limit(limits).or_else(|| {
        limits
            .lines()
            .any(|line| {
                line.strip_prefix("Max open files")
                    .and_then(|s| s.split_whitespace().next())
                    == Some("unlimited")
            })
            .then_some(usize::MAX)
    })?;
    let open = count().or_else(|| (paused || Some(limit) != startup).then(enumerate).flatten())?;
    let room = limit.saturating_sub(open);
    let reserve = 8 + overlap;
    Some((
        room < reserve + if paused { 4 } else { 1 },
        room.saturating_sub(reserve),
    ))
}

pub fn set_pressure(app: &App, next: bool) {
    if app.pressure.send_if_modified(|paused| {
        let changed = *paused != next;
        *paused = next;
        changed
    }) && next
    {
        app.metrics
            .fd_pauses
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

pub async fn sample(app: &Arc<App>) -> Result<()> {
    let owner = app.clone();
    tokio::task::spawn_blocking(move || refresh(&owner)).await?;
    Ok(())
}

pub async fn monitor(app: &Arc<App>) -> Result<()> {
    loop {
        // Serialize samples and coalesce bursts. Keep a minimum gap even
        // when each sample is consumed as soon as it is published.
        let start = tokio::time::Instant::now();
        if timeout(
            Duration::from_millis(250),
            app.resources.depleted.notified(),
        )
        .await
        .is_ok()
        {
            tokio::time::sleep_until(start + Duration::from_millis(50)).await;
        }
        sample(app).await?;
    }
}

#[test]
fn depleted_budget_refreshes_before_the_regular_tick() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (app, _first, _second) = resume::tests::wsmux_pair("resource-monitor").await;
            tokio::time::pause();
            app.resources.credits.store(2, Relaxed);
            assert!(app.resources.take());
            let mut monitor = pin!(monitor(&app));
            assert!(
                timeout(Duration::from_millis(45), &mut monitor)
                    .await
                    .is_err()
            );
            assert_eq!(app.resources.credits.load(Relaxed), 0);
            assert!(
                timeout(Duration::from_millis(150), &mut monitor)
                    .await
                    .is_err()
            );
            assert!(app.resources.credits.load(Relaxed) > 0);
        });
}

#[test]
fn depletion_signals_once_per_refill() {
    let r = Resources::default();
    r.credits.store(5, Relaxed);
    assert!(r.take());
    assert!(r.take());
    assert!(!r.take());
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            timeout(Duration::from_secs(1), r.depleted.notified())
                .await
                .unwrap();
            assert!(
                timeout(Duration::ZERO, r.depleted.notified())
                    .await
                    .is_err()
            );
        });
}

impl Budget {
    pub fn detect(cfg: &Config) -> Result<Self> {
        let soft = current_limit();
        let Some(limit) = soft else {
            if cfg!(target_os = "linux") {
                log_event!("cannot read numeric NOFILE limit, using configured admission limit");
            }
            return Ok(Self {
                soft,
                users: cfg.max,
                pending: cfg.sessions + 64,
            });
        };
        let open = match open_count() {
            Some(n) => n,
            None => fs::read_dir("/proc/self/fd")?.count(),
        };
        let listeners = if cfg.role == "server" {
            cfg.maps.len() + 1
        } else {
            0
        };
        Self::plan(
            limit,
            open,
            listeners,
            cfg.sessions,
            cfg.hubs.len(),
            cfg.max,
        )
    }

    fn plan(
        limit: usize,
        open: usize,
        listeners: usize,
        sessions: usize,
        routes: usize,
        max: usize,
    ) -> Result<Self> {
        // Leave room for status, signals, DNS and transient I/O.
        let free = limit.saturating_sub(open + 16 + sessions);
        let (users, pending) = if listeners != 0 {
            // Reserve a listener and a socket awaiting admission per bind.
            // Pending includes established carriers, control and handshakes.
            let spare = free.saturating_sub(2 * listeners);
            let extra = (spare / 4).clamp(4, 64).max(overlap_slots(sessions) + 3);
            (spare.saturating_sub(extra), sessions + extra)
        } else {
            // One control connection, concurrent probes and two backend
            // sockets per user during IPv4/IPv6 racing.
            (
                free.saturating_sub(1 + routes + overlap_slots(sessions)) / 2,
                0,
            )
        };
        if users == 0 {
            return Err(format!("NOFILE {limit} too low for tunnel and listener reserves").into());
        }
        Ok(Self {
            soft: Some(limit),
            users: users.min(max),
            pending,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_headroom_cannot_signal_recovery() {
        let limits = "Max open files 64 64 files";
        for (used, expected) in [
            (None, None),
            (Some(53), Some(true)),
            (Some(52), Some(false)),
        ] {
            assert_eq!(
                pressure_sample(Ok(limits), true, Some(64), || None, || used, 0).map(|s| s.0),
                expected
            );
        }
        let error = std::io::Error::from_raw_os_error(24);
        assert_eq!(
            pressure_sample(Err(&error), false, None, || None, || None, 0).map(|s| s.0),
            Some(true)
        );
    }

    #[test]
    fn use_soft_limit_and_protect_control_capacity() {
        let limits = "Max open files            65536                262144               files";
        assert_eq!(soft_limit(limits), Some(65536));
        let server = Budget::plan(65536, 12, 4, 82, 1, 65536).unwrap();
        assert_eq!(server.pending, 146);
        assert_eq!(server.users + server.pending + 12 + 8 + 16, 65536);
        let client = Budget::plan(65536, 12, 0, 82, 32, 65536).unwrap();
        assert!(client.users * 2 + 12 + 16 + 82 + 33 <= 65536);
        for binds in [0, 257] {
            let b = Budget::plan(262144, 16, binds, 1024, 32, 65536).unwrap();
            assert_eq!(b.users, 65536);
            assert!(Budget::plan(64, 12, binds, 64, 1, 1).is_err());
        }
    }
}

#[cfg(test)]
mod resource_tests {
    use super::*;

    #[test]
    fn burst_preserves_recovery_and_reopens() {
        let gate = Resources::default();
        let reserve = recovery_bytes(16);
        let sample = |slots| tuning::Memory {
            limit: None,
            available: Some(reserve + slots * tuning::STREAM_BYTES),
        };
        gate.replenish(0, 30000, sample(10000u64), reserve);
        let successes = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..25 {
                scope.spawn(|| {
                    for _ in 0..1000 {
                        if gate.take() {
                            successes.fetch_add(1, Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(successes.load(Relaxed), 10000);
        assert_eq!(gate.rejected_memory.load(Relaxed), 15000);
        gate.replenish(1, 20, sample(0), reserve);
        assert!(!gate.take());
        gate.replenish(1, 2, sample(100), reserve);
        let before = gate.credits.load(Relaxed);
        assert!(gate.take());
        gate.replenish(before, 2, sample(100), reserve);
        assert!(gate.take());
        assert!(!gate.take());
        assert_eq!(gate.rejected_fd.load(Relaxed), 1);
    }

    #[test]
    fn lowered_limit_reserves_carrier_overlap() {
        let sample = |open, paused| {
            pressure_sample(
                Ok("Max open files 100 200 files"),
                paused,
                Some(200),
                || None,
                || Some(open),
                overlap_slots(16),
            )
        };
        assert_eq!(sample(85, false), Some((true, 0)));
        assert_eq!(sample(81, true), Some((true, 3)));
        assert_eq!(sample(80, true), Some((false, 4)));
    }
}
