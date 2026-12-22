use super::*;
use std::fs;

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

// Re-read the live soft limit outside the accept path. Never allow a
// failed status-file write to prevent admission from resuming.
fn refresh(app: &App) {
    let paused = *app.pressure.borrow();
    let limits = fs::read_to_string("/proc/self/limits");
    if let Some(next) = pressure_sample(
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
    ) && next != paused
    {
        set_pressure(app, next);
    }
}

fn pressure_sample(
    limits: std::result::Result<&str, &std::io::Error>,
    paused: bool,
    startup: Option<usize>,
    count: impl FnOnce() -> Option<usize>,
    enumerate: impl FnOnce() -> Option<usize>,
) -> Option<bool> {
    let limits = match limits {
        Ok(text) => text,
        Err(e) if matches!(e.raw_os_error(), Some(23 | 24)) => return Some(true),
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
    Some(limit.saturating_sub(open) < if paused { 12 } else { 8 })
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

pub async fn monitor(app: &App) {
    loop {
        refresh(app);
        sleep(Duration::from_millis(250)).await;
    }
}

impl Budget {
    pub fn detect(cfg: &Config) -> Result<Self> {
        let soft = current_limit();
        let Some(limit) = soft else {
            if cfg!(target_os = "linux") {
                eprintln!("cannot read numeric NOFILE limit, using configured admission limit");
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
            let extra = (spare / 4).clamp(4, 64).max(overlap_slots(sessions) + 2);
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
                pressure_sample(Ok(limits), true, Some(64), || None, || used),
                expected
            );
        }
        let error = std::io::Error::from_raw_os_error(24);
        assert_eq!(
            pressure_sample(Err(&error), false, None, || None, || None),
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
