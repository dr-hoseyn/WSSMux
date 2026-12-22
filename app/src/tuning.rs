use super::*;
use std::fs;

#[derive(Clone, Copy, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum Setting {
    #[serde(rename = "auto")]
    Auto,
    #[serde(untagged)]
    Fixed(usize),
}

impl Setting {
    fn workers(self, cpus: usize) -> Result<usize> {
        match self {
            Self::Auto if cpus >= 8 => Ok(8),
            Self::Auto => Ok(cpus.clamp(1, 4)),
            Self::Fixed(n @ 1..=128) => Ok(n),
            Self::Fixed(_) => Err("workers must be between 1 and 128".into()),
        }
    }
}

#[derive(Default)]
pub struct Settings {
    pub workers: Option<Setting>,
    pub sessions: Option<usize>,
    pub pool: Option<usize>,
    pub per: Option<usize>,
    pub limit: Option<usize>,
}

pub struct Plan {
    pub workers: usize,
    pub sessions: usize,
    pub floor: usize,
    pub per: usize,
    pub max: usize,
    pub negotiate: bool,
    pub growth_target: Option<usize>,
}

// Existing auto-tuning allowance. Charge only new streams between samples.
// One bulk relay slab, one stream buffer and one socket allowance.
pub const STREAM_BYTES: u64 = 3 * 128 * 1024;

#[derive(Default)]
pub struct Memory {
    pub limit: Option<u64>,
    pub available: Option<u64>,
}

fn constrain(bound: &mut Option<u64>, value: u64) {
    *bound = Some(bound.map_or(value, |old| old.min(value)));
}

impl Memory {
    fn group(&mut self, limit: u64, current: Option<u64>) {
        constrain(&mut self.limit, limit);
        if let Some(used) = current {
            constrain(&mut self.available, limit.saturating_sub(used));
        }
    }
}

pub fn memory() -> Memory {
    let mut sample = Memory::default();
    if let Ok(info) = fs::read_to_string("/proc/meminfo") {
        for line in info.lines() {
            let mut fields = line.split_whitespace();
            let dest = match fields.next() {
                Some("MemTotal:") => &mut sample.limit,
                Some("MemAvailable:") => &mut sample.available,
                _ => continue,
            };
            *dest = fields
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .and_then(|kb| kb.checked_mul(1024));
        }
    }
    // Consider the service and its ancestors, including a namespaced cgroup root.
    if let Ok(groups) = fs::read_to_string("/proc/self/cgroup") {
        for line in groups.lines() {
            let Some(path) = line.strip_prefix("0::/") else {
                continue;
            };
            let mut dir = std::path::PathBuf::from("/sys/fs/cgroup");
            let mut visit = |p: &std::path::Path| {
                if let Some(n) = fs::read_to_string(p.join("memory.max"))
                    .ok()
                    .and_then(|s| s.trim().parse::<u64>().ok())
                {
                    let current = fs::read_to_string(p.join("memory.current"))
                        .ok()
                        .and_then(|s| s.trim().parse().ok());
                    sample.group(n, current);
                }
            };
            visit(&dir);
            for part in std::path::Path::new(path).components() {
                if let std::path::Component::Normal(name) = part {
                    dir.push(name);
                    visit(&dir);
                }
            }
        }
    }
    sample
}

impl Settings {
    pub fn detect(&self) -> Result<Plan> {
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        let memory = if self.limit.is_none() {
            memory().limit
        } else {
            None
        };
        self.plan(cpus, memory)
    }

    fn plan(&self, cpus: usize, memory: Option<u64>) -> Result<Plan> {
        let workers = self.workers.unwrap_or(Setting::Auto).workers(cpus)?;
        let Self {
            limit,
            sessions,
            per,
            pool: floor,
            ..
        } = *self;
        if sessions.is_some_and(|n| !(1..=1024).contains(&n))
            || floor.is_some_and(|n| !(1..=1024).contains(&n))
            || limit.is_some_and(|n| !(1..=65536).contains(&n))
            || per.is_some_and(|n| !(1..=65536).contains(&n))
        {
            return Err("invalid sessions, pool, limit or per".into());
        }

        // Planning allowance, not a reservation. Budget::detect applies the final FD cap.
        let memory_users = memory.map_or(4096, |n| (n / STREAM_BYTES).clamp(1, 32768) as usize);
        let target = limit.unwrap_or(memory_users.min(workers.min(4) * 8192));
        // Spread sustained transfers across independent TLS connections. Keep
        // the user budget and idle pool bounded independently of this target.
        let high_throughput = cpus >= 8 && workers >= 6;
        let density = if high_throughput { 512 } else { 1024 };
        let needed = target.div_ceil(per.unwrap_or(density));
        let sessions_auto = sessions.is_none();
        let sessions = sessions.unwrap_or(needed.clamp(1, 1024).max(floor.unwrap_or(1)));
        let floor = floor.unwrap_or((2 * workers).min(8).min(sessions));
        if floor > sessions {
            return Err("pool exceeds sessions".into());
        }
        // A four-worker peer may negotiate half as many sessions. Keep
        // enough room on each to admit the negotiated user budget.
        let per = per.unwrap_or_else(|| {
            let slots = if high_throughput && sessions_auto {
                sessions.min(target.div_ceil(1024))
            } else {
                sessions
            };
            target.div_ceil(slots)
        });
        let capacity = sessions * per;
        let max = limit.unwrap_or(target.min(capacity));
        if sessions_auto && max > capacity {
            return Err("limit requires more than 1024 sessions at this per value".into());
        }
        // Spread the first wave before long-lived streams concentrate on the
        // initial pool. Extra CPU headroom helps absorb the TLS handshakes.
        let spread = if cpus >= 8 && workers >= 4 { 32 } else { 128 };
        let growth_target = sessions_auto.then_some((per / 2).clamp(1, spread));
        Ok(Plan {
            workers,
            sessions,
            floor,
            per,
            max,
            negotiate: sessions_auto || limit.is_none() || self.per.is_none(),
            growth_target,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_hosts_and_missing_telemetry() {
        let defaults = Settings::default();
        for (cpu, expected) in [(1, 1), (2, 2), (3, 3), (4, 4), (7, 4)] {
            let plan = defaults.plan(cpu, Some(16 << 30)).unwrap();
            assert_eq!(plan.workers, expected);
            assert_eq!(plan.max, expected * 8192);
            assert_eq!(plan.sessions, expected * 8);
            assert_eq!(plan.per, 1024);
            assert_eq!(plan.floor, expected * 2);
        }
        assert_eq!(defaults.plan(8, None).unwrap().max, 4096);
        let tiny = defaults.plan(8, Some(256 << 20)).unwrap();
        assert_eq!((tiny.max, tiny.sessions, tiny.floor), (682, 2, 2));
    }

    #[test]
    fn throughput_profile_preserves_limits_and_manual_density() {
        let mut settings = Settings::default();
        for cpu in [8, 16, 256] {
            let p = settings.plan(cpu, Some(16 << 30)).unwrap();
            assert_eq!((p.workers, p.floor, p.sessions, p.per), (8, 8, 64, 1024));
            assert_eq!((p.max, p.growth_target), (32768, Some(32)));
        }
        settings.per = Some(1024);
        assert_eq!(settings.plan(8, Some(16 << 30)).unwrap().sessions, 32);
        settings.per = None;
        settings.workers = Some(Setting::Fixed(4));
        let p = settings.plan(8, Some(16 << 30)).unwrap();
        assert_eq!((p.workers, p.sessions, p.growth_target), (4, 32, Some(32)));
    }

    #[test]
    fn early_growth_requires_cpu_headroom_and_respects_limits() {
        let mut settings = Settings::default();
        for (cpus, target) in [(4, 128), (7, 128)] {
            let plan = settings.plan(cpus, Some(16 << 30)).unwrap();
            assert_eq!(plan.growth_target, Some(target));
            assert_eq!((plan.floor, plan.sessions, plan.workers), (8, 32, 4));
        }
        settings.workers = Some(Setting::Fixed(2));
        assert_eq!(settings.plan(8, None).unwrap().growth_target, Some(128));
        settings.per = Some(16);
        assert_eq!(settings.plan(8, None).unwrap().growth_target, Some(8));
        settings.sessions = Some(4);
        assert_eq!(settings.plan(8, None).unwrap().growth_target, None);
    }

    #[test]
    fn explicit_values_and_partial_overrides() {
        let mut s = Settings {
            pool: Some(16),
            workers: Some(Setting::Fixed(4)),
            limit: Some(4096),
            ..Default::default()
        };
        let plan = s.plan(8, None).unwrap();
        assert_eq!((plan.sessions, plan.floor, plan.per), (16, 16, 256));
        s.sessions = Some(4);
        assert!(s.plan(8, None).is_err());
        s.pool = Some(1);
        s.per = Some(128);
        let p = s.plan(8, None).unwrap();
        assert_eq!((p.max, p.per, p.sessions, p.floor), (4096, 128, 4, 1));
        s.limit = None;
        assert_eq!(s.plan(8, None).unwrap().max, 512);
        s.per = Some(0);
        assert!(s.plan(8, None).is_err());
    }
}

#[test]
fn tightest_headroom_can_belong_to_parent() {
    let mut m = Memory::default();
    m.group(1000, Some(980));
    m.group(500, Some(100));
    assert_eq!((m.limit, m.available), (Some(500), Some(20)));
    m.group(300, Some(310));
    assert_eq!(m.available, Some(0));
}
