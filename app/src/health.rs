use super::*;
use serde_json::json;
use std::collections::VecDeque;
use std::sync::atomic::Ordering::Relaxed;

#[derive(Default)]
struct History(VecDeque<Option<f64>>);

#[derive(Clone, Copy, serde::Serialize)]
struct Sample {
    reachable: bool,
    rtt_ms: f64,
    jitter_ms: f64,
    loss_pct: f64,
    success_pct: f64,
    score: f64,
}

impl History {
    fn record(&mut self, ms: Option<f64>) -> Sample {
        if self.0.len() == 5 {
            self.0.pop_front();
        }
        self.0.push_back(ms);
        let count = self.0.iter().flatten().count();
        let n = count.max(1) as f64;
        let rtt_ms = self.0.iter().flatten().sum::<f64>() / n;
        let jitter_ms = (self
            .0
            .iter()
            .flatten()
            .map(|x| (x - rtt_ms).powi(2))
            .sum::<f64>()
            / n)
            .sqrt();
        let success_pct = 100. * count as f64 / self.0.len() as f64;
        let loss_pct = 100. - success_pct;
        Sample {
            reachable: ms.is_some(),
            rtt_ms,
            jitter_ms,
            loss_pct,
            success_pct,
            score: rtt_ms + 2. * jitter_ms + 20. * loss_pct,
        }
    }
}
#[derive(Default)]
struct Choice {
    next: Option<usize>,
    wins: usize,
}
impl Choice {
    fn choose(&mut self, s: &[Sample], cur: usize, percent: u32, streak: usize) -> usize {
        let best = s
            .iter()
            .enumerate()
            .filter(|(_, r)| r.reachable)
            .min_by(|a, b| a.1.score.total_cmp(&b.1.score))
            .map(|(i, _)| i)
            .unwrap_or(cur);
        if best == cur
            || (s[cur].reachable
                && (s[best].score >= s[cur].score
                    || s[best].score > s[cur].score * (100 - percent) as f64 / 100.))
        {
            *self = Self::default();
            return cur;
        }
        if self.next != Some(best) {
            self.wins = 0;
            self.next = Some(best)
        }
        self.wins += 1;
        if !s[cur].reachable || self.wins >= streak {
            *self = Self::default();
            return best;
        }
        cur
    }
}
pub fn prefer(app: &App, index: usize, reason: &str) {
    let old = app.metrics.preferred.swap(index, Relaxed);
    if old != index {
        app.metrics.switches.fetch_add(1, Relaxed);
        if app.cfg.log {
            eprintln!(
                "{}",
                json!({"event":"preference","reason":reason,
            "from":app.cfg.hubs[old],"to":app.cfg.hubs[index]})
            );
        }
    }
}
pub async fn monitor(app: &Arc<App>, stop: Stop) {
    let cfg = &app.cfg;
    if !cfg.health {
        return std::future::pending().await;
    }
    let mut history: Vec<_> = cfg.hubs.iter().map(|_| History::default()).collect();
    let mut choice = Choice::default();
    let mut updates = cfg.policy.subscribe();
    loop {
        let policy = *updates.borrow_and_update();
        let mut probes = JoinSet::new();
        for (i, &addr) in cfg.hubs.iter().enumerate() {
            let (app, stop) = (app.clone(), stop.clone());
            probes.spawn(async move {
                let start = tokio::time::Instant::now();
                let result = timeout(
                    Duration::from_secs(policy.probe_timeout),
                    client::dial_peer(&app, "/probe", stop, addr),
                )
                .await;
                (
                    i,
                    matches!(result, Ok(Ok(_))).then(|| start.elapsed().as_secs_f64() * 1000.),
                )
            });
        }
        let mut times = vec![None; cfg.hubs.len()];
        let gather = async {
            while let Some(done) = probes.join_next().await {
                if let Ok((i, ms)) = done {
                    times[i] = ms;
                }
            }
        };
        // A live edit invalidates this entire round, including any
        // unfinished dials. Dropping JoinSet cancels them.
        if matches!(either(updates.changed(), gather).await, Side::First(_)) {
            choice = Choice::default();
            continue;
        }
        let scores: Vec<_> = history
            .iter_mut()
            .zip(times)
            .map(|(h, t)| h.record(t))
            .collect();
        let current = app.metrics.preferred.load(Relaxed);
        let next = choice.choose(&scores, current, policy.improvement, policy.streak);
        prefer(app, next, "health");
        *app.metrics.health.lock().unwrap() = json!(
            cfg.hubs
                .iter()
                .zip(scores)
                .map(|(ip, s)| json!({"addr":ip,"sample":s}))
                .collect::<Vec<_>>()
        );
        if matches!(
            either(
                updates.changed(),
                sleep(Duration::from_secs(policy.interval))
            )
            .await,
            Side::First(_)
        ) {
            choice = Choice::default();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample(t: f64) -> Sample {
        History::default().record(Some(t))
    }
    #[test]
    fn history_loss_jitter_and_recovery() {
        let mut h = History::default();
        h.record(Some(10.));
        h.record(Some(30.));
        let s = h.record(None);
        assert_eq!(s.jitter_ms, 10.);
        assert!((s.score - (40. + 2000. / 3.)).abs() < 0.001);
        for _ in 0..5 {
            h.record(Some(10.));
        }
        assert_eq!(h.record(Some(10.)).score, 10.);
    }
    #[test]
    fn intermittent_challengers_cannot_flap() {
        let mut c = Choice::default();
        for ms in [85., 86., 85., 85., 100., 85., 85.] {
            assert_eq!(c.choose(&[sample(100.), sample(ms)], 0, 15, 3), 0);
        }
        assert_eq!(c.choose(&[sample(100.), sample(85.)], 0, 15, 3), 1);
        let down = History::default().record(None);
        assert_eq!(c.choose(&[down, down, sample(300.)], 1, 15, 3), 2);
        assert_eq!(c.choose(&[down, down, down], 2, 15, 3), 2);
    }
}
