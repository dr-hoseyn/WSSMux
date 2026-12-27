use super::*;
use std::fs;

#[derive(Clone, Copy, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum Setting {
    #[serde(rename = "auto")]
    Auto,
    #[serde(untagged)]
    Fixed(usize),
}

// A sizing heuristic for small hosts, not a reservation per thread.
// Use the stable memory limit, never transient free memory at startup.
fn worker_range(settings: &Settings, cpus: usize, memory: Option<u64>) -> Result<(usize, usize)> {
    let (base, ceiling) = match settings.workers.unwrap_or(Setting::Auto) {
        Setting::Fixed(n @ 1..=128) => (n, n),
        Setting::Fixed(_) => return Err("workers must be between 1 and 128".into()),
        Setting::Auto => {
            let role_max = if settings.server { 6 } else { 8 };
            let memory_max =
                memory.map_or(role_max, |bytes| (bytes / (512 << 20)).clamp(1, 8) as usize);
            let ceiling = cpus.clamp(1, role_max).min(memory_max);
            // Keep the conservative start on memory-constrained hosts.
            let base = if ceiling == 2 && memory.is_none_or(|n| n < 2 << 30) {
                1
            } else {
                (ceiling * 2).div_ceil(3)
            };
            (base.min(settings.max_workers.unwrap_or(ceiling)), ceiling)
        }
    };
    let max = settings.max_workers.unwrap_or(ceiling);
    if max == 0 || max > 128 || max < base {
        return Err("max_workers must be between workers and 128".into());
    }
    Ok((base, max))
}

#[derive(Default)]
pub struct Settings {
    pub server: bool,
    pub max_workers: Option<usize>,
    pub workers: Option<Setting>,
    pub sessions: Option<usize>,
    pub pool: Option<usize>,
    pub per: Option<usize>,
    pub limit: Option<usize>,
}

pub struct Plan {
    pub default_receive_total: u64,
    pub max_workers: usize,
    pub workers: usize,
    pub sessions: usize,
    pub floor: usize,
    pub per: usize,
    pub max: usize,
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

#[cfg(any(target_os = "linux", test))]
fn constrain(bound: &mut Option<u64>, value: u64) {
    *bound = Some(bound.map_or(value, |old| old.min(value)));
}

#[cfg(any(target_os = "linux", test))]
impl Memory {
    fn group(&mut self, limit: u64, current: Option<u64>) {
        constrain(&mut self.limit, limit);
        if let Some(used) = current {
            constrain(&mut self.available, limit.saturating_sub(used));
        }
    }
}

#[cfg(any(target_os = "linux", test))]
fn cgroup_working_set(current: u64, stat: &str) -> u64 {
    let (mut inactive, mut dirty, mut writeback) = (None::<u64>, None, None);
    for line in stat.lines() {
        let mut fields = line.split_whitespace();
        let dest = match fields.next() {
            Some("inactive_file") => &mut inactive,
            Some("file_dirty") => &mut dirty,
            Some("file_writeback") => &mut writeback,
            _ => continue,
        };
        *dest = fields.next().and_then(|value| value.parse().ok());
    }
    let (Some(inactive), Some(dirty), Some(writeback)) = (inactive, dirty, writeback) else {
        return current;
    };
    if inactive > current {
        return current;
    }
    // Discount only the part of inactive file cache that can plausibly
    // be reclaimed without waiting for writeback.
    let clean = inactive.saturating_sub(dirty).saturating_sub(writeback);
    current - clean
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
    #[cfg(target_os = "linux")]
    cgroup::sample(&mut sample);
    sample
}

#[cfg(target_os = "linux")]
mod cgroup {
    use super::*;
    use std::{
        ffi::{OsStr, OsString},
        os::unix::ffi::{OsStrExt, OsStringExt},
        path::{Component, Path, PathBuf},
        sync::OnceLock,
    };

    struct Mount {
        root: PathBuf,
        point: PathBuf,
    }

    fn mount_path(mut encoded: &[u8]) -> Option<PathBuf> {
        let mut bytes = Vec::with_capacity(encoded.len());
        while let Some((&byte, rest)) = encoded.split_first() {
            encoded = rest;
            if byte != b'\\' {
                bytes.push(byte);
                continue;
            }
            let (escape, rest) = encoded.split_at_checked(3)?;
            bytes.push(match escape {
                b"040" => b' ',
                b"011" => b'\t',
                b"012" => b'\n',
                b"134" => b'\\',
                _ => return None,
            });
            encoded = rest;
        }
        Some(PathBuf::from(OsString::from_vec(bytes)))
    }

    // The kernel reports both paths relative to the cgroup namespace root.
    // Only the leading components can refer to ancestors of that root.
    fn namespace_path(path: &Path) -> Option<(usize, &Path)> {
        let mut parts = path.components();
        if parts.next()? != Component::RootDir {
            return None;
        }
        let mut depth = 0;
        while parts.clone().next() == Some(Component::ParentDir) {
            parts.next();
            depth += 1;
        }
        let tail = parts.as_path();
        parts
            .all(|part| matches!(part, Component::Normal(_)))
            .then_some((depth, tail))
    }

    fn mounts(info: &[u8]) -> impl Iterator<Item = Mount> + '_ {
        info.split(|&b| b == b'\n').filter_map(|line| {
            let mut fields = line.split(|&b| b == b' ');
            let root = fields.nth(3)?;
            let point = fields.next()?;
            fields.find(|f| *f == b"-")?;
            if fields.next()? != b"cgroup2" {
                return None;
            }
            let point = mount_path(point)?;
            let (0, _) = namespace_path(&point)? else {
                return None;
            };
            Some(Mount {
                root: mount_path(root)?,
                point,
            })
        })
    }

    fn visit(groups: &[u8], mounts: &[Mount], mut inspect: impl FnMut(&Path)) {
        let Some(group) = groups
            .split(|&b| b == b'\n')
            .find_map(|line| line.strip_prefix(b"0::"))
        else {
            return;
        };
        let Some((group_depth, group)) = namespace_path(Path::new(OsStr::from_bytes(group))) else {
            return;
        };
        for mount in mounts {
            let Some((root_depth, root)) = namespace_path(&mount.root) else {
                continue;
            };
            if root_depth == group_depth {
                let Ok(relative) = group.strip_prefix(root) else {
                    continue;
                };
                let path = mount.point.join(relative);
                for dir in path
                    .ancestors()
                    .take_while(|dir| dir.starts_with(&mount.point))
                {
                    inspect(dir);
                }
            } else if root_depth > group_depth && root.as_os_str().is_empty() {
                // This inherited mount is a known ancestor. The namespace
                // hides the intervening names, so only its root is known here.
                inspect(&mount.point);
            }
        }
    }

    pub(super) fn sample(sample: &mut Memory) {
        // Mounts are fixed for the service lifetime. Membership can change live.
        static MOUNTS: OnceLock<Vec<Mount>> = OnceLock::new();
        let Ok(groups) = fs::read("/proc/self/cgroup") else {
            return;
        };
        let mounts = MOUNTS.get_or_init(|| match fs::read("/proc/self/mountinfo") {
            Ok(info) => mounts(&info).collect(),
            Err(_) => vec![Mount {
                root: PathBuf::from("/"),
                point: PathBuf::from("/sys/fs/cgroup"),
            }],
        });
        visit(&groups, mounts, |p| {
            if let Some(n) = fs::read_to_string(p.join("memory.max"))
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
            {
                let current = fs::read_to_string(p.join("memory.current"))
                    .ok()
                    .and_then(|s| s.trim().parse().ok())
                    .map(|used| {
                        // Reclaimable cache can only increase headroom.
                        // Skip memory.stat if this group cannot be tighter.
                        if sample
                            .available
                            .is_some_and(|available| available <= n.saturating_sub(used))
                        {
                            return used;
                        }
                        fs::read_to_string(p.join("memory.stat"))
                            .map_or(used, |stat| cgroup_working_set(used, &stat))
                    });
                sample.group(n, current);
            }
        });
    }

    #[test]
    fn finds_visible_ancestors_under_custom_cgroup_mounts() {
        let table = b"31 30 0:27 /tenant /run/tenant\\040cgroup rw - cgroup2 cgroup rw\n\
                      32 30 0:27 /other /run/unrelated rw - cgroup2 cgroup rw\n\
                      33 30 0:28 / /sys/fs/cgroup rw - tmpfs tmpfs rw\n\
                      34 30 0:27 / /custom rw shared:3 - cgroup2 cgroup rw\n";
        let mounts: Vec<_> = mounts(table).collect();
        let mut seen = Vec::new();
        visit(b"0::/tenant/worker\n", &mounts, |p| seen.push(p.to_owned()));
        assert_eq!(
            seen,
            [
                "/run/tenant cgroup/worker",
                "/run/tenant cgroup",
                "/custom/tenant/worker",
                "/custom/tenant",
                "/custom"
            ]
            .map(PathBuf::from)
        );
        seen.clear();
        visit(b"0::/../tenant\n", &mounts, |p| seen.push(p.to_owned()));
        assert!(seen.is_empty());
    }

    #[test]
    fn checks_inherited_mounts_across_cgroup_namespace_boundaries() {
        let table = b"31 30 0:27 /.. /inherited rw - cgroup2 cgroup rw\n\
                      32 30 0:27 /../sibling /sibling rw - cgroup2 cgroup rw\n\
                      33 30 0:27 / /current rw - cgroup2 cgroup rw\n\
                      34 30 0:27 / /invalid/../mount rw - cgroup2 cgroup rw\n";
        let mounts: Vec<_> = mounts(table).collect();
        let paths = |group: &[u8]| {
            let mut seen = Vec::new();
            visit(group, &mounts, |path| seen.push(path.to_owned()));
            seen
        };
        assert_eq!(
            paths(b"0::/worker\n"),
            ["/inherited", "/current/worker", "/current"].map(PathBuf::from)
        );
        assert_eq!(
            paths(b"0::/../sibling/worker\n"),
            [
                "/inherited/sibling/worker",
                "/inherited/sibling",
                "/inherited",
                "/sibling/worker",
                "/sibling",
            ]
            .map(PathBuf::from)
        );
        assert!(paths(b"0::/../sibling/../worker\n").is_empty());
    }
}

impl Settings {
    pub fn detect(&self) -> Result<Plan> {
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        // Large pools need the memory bound even with fixed workers and limit.
        self.plan(cpus, memory().limit)
    }

    fn plan(&self, cpus: usize, memory: Option<u64>) -> Result<Plan> {
        let (workers, max_workers) = worker_range(self, cpus, memory)?;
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
        // An explicit session count is a ceiling, not a reason to pack
        // every stream onto the initial warm pool.
        let growth_target = if sessions_auto {
            Some((per / 2).clamp(1, spread))
        } else if sessions > floor && per > 1 {
            Some((per / 2).min(64))
        } else {
            None
        };
        // Size credit from the configured ceiling, never the number of live
        // sessions. Retiring carriers still share this total at admission.
        const BASE: u64 = 512 << 20;
        let target_credit = sessions as u64 * (4 << 20);
        let memory_cap = memory.unwrap_or_default() / 3;
        let default_receive_total = target_credit.min(memory_cap).clamp(BASE, 2 << 30);
        Ok(Plan {
            default_receive_total,
            max_workers,
            workers,
            sessions,
            floor,
            per,
            max,
            growth_target,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_pool_credit_tracks_sessions_and_memory_even_with_fixed_workers() {
        for server in [false, true] {
            let mut cfg = Settings {
                server,
                workers: Some(Setting::Fixed(4)),
                limit: Some(65536),
                per: Some(512),
                ..Default::default()
            };
            for (sessions, mib) in [
                (64, 512),
                (128, 512),
                (256, 1024),
                (512, 2048),
                (1024, 2048),
            ] {
                cfg.sessions = Some(sessions);
                let p = cfg.plan(8, Some(8 << 30)).unwrap();
                assert_eq!(p.default_receive_total, mib << 20);
                assert_eq!(p.max, 65536);
                if sessions == 512 {
                    assert_eq!(
                        p.default_receive_total / carrier_limit(sessions) as u64,
                        4_129_776
                    );
                }
            }
            cfg.sessions = Some(512);
            for (memory, mib) in [
                (None, 512),
                (Some(1 << 30), 512),
                (Some(3 << 30), 1024),
                (Some(6 << 30), 2048),
            ] {
                let p = cfg.plan(8, memory).unwrap();
                assert_eq!(p.default_receive_total, mib << 20);
            }
        }
    }

    #[test]
    fn role_defaults_obey_cpu_and_memory_caps() {
        for server in [true, false] {
            let settings = Settings {
                server,
                ..Default::default()
            };
            for (cpu, expected) in [
                (1, (1, 1)),
                (2, (2, 2)),
                (3, (2, 3)),
                (4, (3, 4)),
                (6, (4, 6)),
                (8, if server { (4, 6) } else { (6, 8) }),
            ] {
                let plan = settings.plan(cpu, Some(8 << 30)).unwrap();
                assert_eq!((plan.workers, plan.max_workers), expected);
            }
            assert_eq!(worker_range(&settings, 16, Some(1 << 30)).unwrap(), (1, 2));
            assert_eq!(
                worker_range(&settings, 16, Some(256 << 20)).unwrap(),
                (1, 1)
            );
            assert_eq!(worker_range(&settings, 0, None).unwrap(), (1, 1));
        }
    }

    #[test]
    fn manual_bounds_take_precedence() {
        let mut settings = Settings {
            workers: Some(Setting::Fixed(4)),
            ..Default::default()
        };
        assert_eq!(worker_range(&settings, 1, None).unwrap(), (4, 4));
        settings.max_workers = Some(6);
        assert_eq!(worker_range(&settings, 1, None).unwrap(), (4, 6));
        settings.max_workers = Some(3);
        assert!(worker_range(&settings, 1, None).is_err());
        settings.workers = Some(Setting::Auto);
        assert_eq!(worker_range(&settings, 8, None).unwrap(), (3, 3));
        for n in [0, 129] {
            settings.max_workers = Some(n);
            assert!(worker_range(&settings, 8, None).is_err());
        }
    }

    #[test]
    fn small_hosts_and_missing_telemetry() {
        let defaults = Settings {
            server: true,
            ..Default::default()
        };
        for (cpu, expected) in [(1, 1), (2, 2), (3, 2), (4, 3), (7, 4)] {
            let plan = defaults.plan(cpu, Some(16 << 30)).unwrap();
            assert_eq!(plan.workers, expected);
            assert_eq!(plan.max, expected * 8192);
            assert_eq!(plan.sessions, expected * 8);
            assert_eq!(plan.per, 1024);
            assert_eq!(plan.floor, expected * 2);
        }
        assert_eq!(defaults.plan(8, None).unwrap().max, 4096);
        let tiny = defaults.plan(8, Some(256 << 20)).unwrap();
        assert_eq!((tiny.max, tiny.sessions, tiny.floor), (682, 1, 1));
    }

    #[test]
    fn throughput_profile_preserves_limits_and_manual_density() {
        let mut settings = Settings::default();
        for cpu in [8, 16, 256] {
            let p = settings.plan(cpu, Some(16 << 30)).unwrap();
            assert_eq!((p.workers, p.floor, p.sessions, p.per), (6, 8, 64, 1024));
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
        for (cpus, target) in [(5, 128), (6, 128)] {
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
        settings.sessions = Some(512);
        settings.per = Some(512);
        for floor in [128, 256] {
            settings.pool = Some(floor);
            assert_eq!(settings.plan(6, None).unwrap().growth_target, Some(64));
        }
        settings.per = Some(1);
        assert_eq!(settings.plan(6, None).unwrap().growth_target, None);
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

#[test]
fn cgroup_cache_credit_requires_clean_file_pages_and_consistent_counters() {
    let stat = "anon 400\nfile_dirty 25\nfile_writeback 5\ninactive_file 200\n";
    assert_eq!(cgroup_working_set(980, stat), 810);
    assert_eq!(cgroup_working_set(100, stat), 100);
    assert_eq!(cgroup_working_set(980, "inactive_file 200\n"), 980);
    assert_eq!(
        cgroup_working_set(980, "inactive_file 10\nfile_dirty 25\nfile_writeback 5\n"),
        980
    );
    let mut m = Memory {
        available: Some(150),
        ..Memory::default()
    };
    m.group(1000, Some(cgroup_working_set(980, stat)));
    assert_eq!(m.available, Some(150));
    m.group(900, Some(cgroup_working_set(980, stat)));
    assert_eq!(m.available, Some(90));
}
