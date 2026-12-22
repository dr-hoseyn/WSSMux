//! One sample every five seconds, off the relay hot path.
use super::*;
use std::time::Instant;

#[derive(Clone, Copy)]
struct Host([u64; 8]);

impl Host {
    fn parse(line: &str) -> Option<Self> {
        let mut words = line.split_whitespace();
        if words.next()? != "cpu" {
            return None;
        }
        // guest and guest_nice already contribute to user and nice.
        let mut counters = [0; 8];
        for value in &mut counters {
            *value = words.next()?.parse().ok()?;
        }
        Some(Self(counters))
    }

    fn usage(self, old: Self) -> Option<(f64, f64)> {
        let mut delta = [0; 8];
        for (i, d) in delta.iter_mut().enumerate() {
            *d = self.0[i].checked_sub(old.0[i])?;
        }
        let total = delta.iter().try_fold(0u64, |sum, &v| sum.checked_add(v))?;
        if total == 0 {
            return None;
        }
        let busy = total - delta[3] - delta[4] - delta[7];
        Some((busy as f64 / total as f64, delta[7] as f64 / total as f64))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Snapshot {
    at: Instant,
    host: Option<Host>,
    ticks: Option<u64>,
    bytes: u64,
}

impl Snapshot {
    pub async fn read(metrics: &ops::Metrics) -> Self {
        let (host, ticks) = if cfg!(target_os = "linux") {
            tokio::task::spawn_blocking(|| {
                use std::io::{BufRead, BufReader};
                let host = std::fs::File::open("/proc/stat")
                    .ok()
                    .and_then(|f| BufReader::new(f).lines().next()?.ok())
                    .and_then(|line| Host::parse(&line));
                (host, ops::cpu_ticks())
            })
            .await
            .unwrap_or_default()
        } else {
            (None, None)
        };
        Self {
            at: Instant::now(),
            host,
            ticks,
            bytes: metrics
                .sent
                .load(Relaxed)
                .saturating_add(metrics.received.load(Relaxed)),
        }
    }

    pub fn usage(self, old: Self) -> Option<(f64, f64)> {
        self.host?.usage(old.host?)
    }

    fn cost(self, old: Self) -> Option<Cost> {
        let seconds = self.at.checked_duration_since(old.at)?.as_secs_f64();
        let ticks = self.ticks?.checked_sub(old.ticks?)?;
        let bytes = self.bytes.checked_sub(old.bytes)?;
        if seconds <= 0.0 || ticks < 10 || bytes < 1 << 20 {
            return None;
        }
        Some(Cost {
            rate: bytes as f64 / seconds,
            ticks_per_mib: ticks as f64 * 1048576.0 / bytes as f64,
        })
    }
}

#[derive(Clone, Copy)]
struct Cost {
    rate: f64,
    ticks_per_mib: f64,
}

struct Trial {
    baseline: Cost,
    start: Snapshot,
    samples: u8,
    first_bad: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Action {
    Grow,
    Retire,
    Rollback,
}

#[derive(Default)]
pub(super) struct Guard {
    policy: Policy,
    start: Option<Snapshot>,
    trial: Option<Trial>,
    cooldown: u8,
    comparison: Option<f64>,
}

// Permit a trial closer to saturation only when relay workers are
// consistently busy. Steal reduces available headroom even below its veto.
fn host_limit(load: f64, steal: f64) -> f64 {
    let demand = ((load - 0.85) / 0.15).clamp(0.0, 1.0);
    (0.80 + 0.14 * demand).min(0.94) - 2.0 * steal
}

fn allowed(usage: Option<(f64, f64)>, load: f64) -> bool {
    match usage {
        Some((busy, steal)) => steal < 0.05 && busy < host_limit(load, steal),
        None => !cfg!(target_os = "linux"),
    }
}

impl Guard {
    pub fn step(
        &mut self,
        old: Snapshot,
        now: Snapshot,
        load: f64,
        can_grow: bool,
    ) -> Option<Action> {
        self.cooldown = self.cooldown.saturating_sub(1);
        if let Some(t) = &mut self.trial {
            t.samples += 1;
            // Skip the first interval, then evaluate two independent 15s windows.
            if t.samples == 1 {
                t.start = now;
            }
            if matches!(t.samples, 4 | 7) {
                self.comparison = now
                    .cost(t.start)
                    .filter(|cost| (0.8..=1.2).contains(&(cost.rate / t.baseline.rate)))
                    .map(|cost| cost.ticks_per_mib / t.baseline.ticks_per_mib);
                let bad = self.comparison.is_some_and(|ratio| ratio > 1.15);
                if t.samples == 7 {
                    let rollback = bad && t.first_bad;
                    self.trial = None;
                    if rollback {
                        return Some(Action::Rollback);
                    }
                } else {
                    t.first_bad = bad;
                    t.start = now;
                }
            }
        }
        if self.policy.hot == 0 {
            self.start = Some(old);
        }
        let grow = can_grow && self.cooldown == 0 && allowed(now.usage(old), load);
        match self.policy.step(load, grow) {
            1 => Some(Action::Grow),
            -1 => Some(Action::Retire),
            _ => None,
        }
    }

    pub fn changed(&mut self, action: Action, now: Snapshot) {
        self.cooldown = if action == Action::Rollback { 36 } else { 12 };
        self.policy = Policy::default();
        self.trial = None;
        if action == Action::Grow {
            self.comparison = None;
            if let Some(baseline) = self.start.and_then(|start| now.cost(start)) {
                self.trial = Some(Trial {
                    baseline,
                    start: now,
                    samples: 0,
                    first_bad: false,
                });
            }
        }
    }

    pub fn report(&self, load: f64, usage: Option<(f64, f64)>) -> serde_json::Value {
        serde_json::json!({
            "host_busy_percent":usage.map(|u|u.0*100.0),
            "steal_percent":usage.map(|u|u.1*100.0),
            "host_allows_growth":allowed(usage,load),
            "host_limit_percent":usage.map(|u|host_limit(load,u.1)*100.0),
            "relay_busy_percent":100.0*load.clamp(0.0,1.0),
            "cooldown_samples":self.cooldown,
            "evaluating_growth":self.trial.is_some(),
            "last_cost_ratio":self.comparison,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_cpu_deltas_exclude_guest_and_separate_steal() {
        let start = Host::parse("cpu 10 0 0 0 0 0 0 0").unwrap();
        let end = Host::parse("cpu 70 0 5 20 5 3 2 5 22 3").unwrap();
        assert_eq!(end.usage(start), Some((0.70, 0.05)));
        assert!(!allowed(end.usage(start), 1.0));
        assert!(!allowed(Some((0.80, 0.0)), 0.85));
        assert!(allowed(Some((0.799, 0.049)), 1.0));
        assert!(start.usage(end).is_none());
        assert!(end.usage(end).is_none());
        assert!(Host::parse("cpu0 1 2 3").is_none());
        assert_eq!(allowed(None, 1.0), !cfg!(target_os = "linux"));
    }

    #[test]
    fn headroom_tracks_demand_with_a_hard_ceiling() {
        assert!(!allowed(Some((0.88, 0.0)), 0.90));
        assert!(allowed(Some((0.88, 0.0)), 0.97));
        assert!(!allowed(Some((0.88, 0.04)), 0.97));
        assert!(!allowed(Some((0.941, 0.0)), 1.5));
        assert!(allowed(Some((0.939, 0.0)), 1.0));
        assert!(!allowed(Some((0.75, 0.05)), 1.0));
    }

    fn sample(at: Instant, i: u64, ticks: u64, mib: u64) -> Snapshot {
        Snapshot {
            at: at + Duration::from_secs(i * 5),
            host: Some(Host([i * 50, 0, 0, i * 50, 0, 0, 0, 0])),
            ticks: Some(ticks),
            bytes: mib << 20,
        }
    }

    #[test]
    fn sustained_regression_rolls_back_once_and_blocks_retry() {
        let at = Instant::now();
        let mut g = Guard::default();
        let mut old = sample(at, 0, 0, 0);
        for i in 1u64..=53 {
            let now = sample(at, i, i * 100 + i.saturating_sub(6) * 20, i * 10);
            let decision = g.step(old, now, 0.95, true);
            let expected = match i {
                6 => Some(Action::Grow),
                13 => Some(Action::Rollback),
                _ => None,
            };
            assert_eq!(decision, expected, "sample {i}");
            if let Some(action) = decision {
                g.changed(action, now);
            }
            old = now;
        }
        assert_eq!(
            g.step(old, sample(at, 54, 6360, 540), 0.95, true),
            Some(Action::Grow)
        );
    }

    #[test]
    fn ignore_spikes_missing_counters_and_dissimilar_rates() {
        let at = Instant::now();
        for (ticks, mib) in [(100, 10), (120, 5), (120, 20), (120, 0), (115, 10)] {
            let mut g = Guard::default();
            let mut old = sample(at, 0, 0, 0);
            for i in 1u64..=13 {
                let j = i.min(10);
                let now = sample(
                    at,
                    i,
                    j * 100 + j.saturating_sub(6) * 30 + (i - j) * ticks,
                    j * 10 + (i - j) * mib,
                );
                let action = g.step(old, now, 0.95, true);
                if i == 6 {
                    assert_eq!(action, Some(Action::Grow));
                    g.changed(Action::Grow, now);
                } else {
                    assert_eq!(action, None);
                }
                old = now;
            }
        }
        let mut invalid = sample(at, 1, 50, 5);
        invalid.ticks = None;
        assert!(invalid.cost(sample(at, 0, 0, 0)).is_none());
    }
}
