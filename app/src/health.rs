use super::*;
use serde_json::json;
use std::collections::VecDeque;
use std::sync::atomic::Ordering::Relaxed;

#[derive(Default)]
struct History {
    rtts: VecDeque<Option<f64>>,
    transfer: Transfer,
}

#[derive(Clone, Copy, Default)]
enum Transfer {
    #[default]
    Unmeasured,
    Measured(f64),
    Pushed(f64),
    TimedOut,
}

// Before the first probe, spread warm-up dials across configured routes.
// Afterwards only start on reachable routes. Normal dial fallback is unchanged.
#[derive(Default)]
pub(super) struct Rotation {
    next: Option<usize>,
    weights: Vec<f64>,
    rejoin_scores: Vec<f64>,
    credit: Vec<f64>,
}
impl Rotation {
    // Keep the current control route first among equally healthy paths.
    // Failed routes remain fallbacks because a probe can be stale.
    pub(super) fn rejoin_order(&self, active: usize, count: usize) -> Vec<usize> {
        let mut order: Vec<_> = (0..count).map(|i| (active + i) % count).collect();
        if self.rejoin_scores.len() == count {
            order.sort_by(|&a, &b| self.rejoin_scores[a].total_cmp(&self.rejoin_scores[b]));
        }
        order
    }

    // A redial deliberately starts on the alternate after an I/O failure.
    // Preserve that choice until probes actually disqualify it.
    pub(super) fn avoid_failed(&self, first: usize, count: usize) -> Option<Vec<usize>> {
        (self.rejoin_scores.len() == count
            && !self.rejoin_scores[first].is_finite()
            && self.rejoin_scores.iter().any(|score| score.is_finite()))
        .then(|| self.rejoin_order(first, count))
    }

    fn update(&mut self, samples: &[Sample]) {
        let healthy = samples.iter().any(Sample::usable);
        let eligible = |s: &Sample| s.reachable && (!healthy || s.usable());
        self.credit.resize(samples.len(), 0.);
        // The 1 ms floor and 8:1 weight cap apply only to data placement.
        self.rejoin_scores.clear();
        self.rejoin_scores.extend(
            samples
                .iter()
                .map(|s| if eligible(s) { s.score } else { f64::INFINITY }),
        );
        let best = samples
            .iter()
            .filter(|s| eligible(s))
            .map(|s| s.score.max(1.))
            .fold(f64::INFINITY, f64::min);
        self.weights.resize(samples.len(), 0.);
        for ((weight, credit), sample) in self.weights.iter_mut().zip(&mut self.credit).zip(samples)
        {
            *weight = if eligible(sample) {
                (best / sample.score.max(1.)).max(0.125)
            } else {
                *credit = 0.;
                0.
            };
        }
    }

    pub(super) fn pick(&mut self, preferred: usize, count: usize) -> usize {
        let start = self.next.unwrap_or(preferred);
        // Smooth weighted round robin. Retain residual credit across probes.
        if self.weights.len() == count {
            let mut winner = None;
            let mut highest = f64::NEG_INFINITY;
            let mut total = 0.;
            for offset in 0..count {
                let i = (start + offset) % count;
                let weight = self.weights[i];
                if weight > 0. {
                    total += weight;
                    self.credit[i] += weight;
                    if self.credit[i] > highest {
                        highest = self.credit[i];
                        winner = Some(i);
                    }
                }
            }
            if let Some(i) = winner {
                self.credit[i] -= total;
                self.next = Some((i + 1) % count);
                return i;
            }
            return preferred;
        }
        self.next = Some((start + 1) % count);
        start
    }
}

const PAYLOAD_ROUNDS: u32 = 12;

#[derive(Clone, Copy, serde::Serialize)]
struct Sample {
    reachable: bool,
    tx_bytes_per_sec: u64,
    rx_bytes_per_sec: u64,
    queue_ms: u64,
    probe_transfer_ms: Option<f64>,
    probe_transfer_fresh: bool,
    probe_transfer_timed_out: bool,
    rtt_ms: f64,
    jitter_ms: f64,
    loss_pct: f64,
    success_pct: f64,
    score: f64,
}

impl Sample {
    fn usable(&self) -> bool {
        self.reachable && !self.probe_transfer_timed_out
    }
    fn add_rates(&mut self, tx: u32, rx: u32) {
        self.tx_bytes_per_sec += u64::from(tx);
        self.rx_bytes_per_sec += u64::from(rx);
    }
}

impl History {
    fn needs_payload(&self, round: u32, enabled: bool) -> bool {
        enabled
            && (round == 0
                || self.rtts.back() == Some(&None)
                || matches!(self.transfer, Transfer::TimedOut))
    }

    fn probe(&mut self, result: Option<(f64, Transfer)>, payload: bool) -> Sample {
        // Keep scores comparable between payload rounds. Never reuse a
        // measurement across a failure or a change in peer capabilities.
        if payload || result.is_none() {
            self.transfer = result.map_or(Transfer::Unmeasured, |(_, transfer)| transfer);
        }
        let mut sample = self.record(result.map(|(ms, _)| ms));
        sample.probe_transfer_fresh = payload && sample.probe_transfer_ms.is_some();
        sample
    }

    // One slow handshake remains in the rolling window for five rounds.
    // Once a newer healthy sample exists, exclude an isolated extreme from
    // route timing. Keep loss, payload, and the original history intact so
    // a second spike immediately restores the full penalty.
    fn settled_timing(&self, mut sample: Sample) -> Sample {
        let Some(Some(latest)) = self.rtts.back() else {
            return sample;
        };
        let times = self.rtts.iter().flatten().copied();
        let Some(peak) = times.reduce(f64::max) else {
            return sample;
        };
        if *latest >= peak || peak < 200. {
            return sample;
        }
        let rest = self.rtts.iter().flatten().copied().filter(|v| *v != peak);
        let count = rest.clone().count();
        if count == 0
            || count + 1 != self.rtts.iter().flatten().count()
            || peak < 3. * rest.clone().fold(0., f64::max)
        {
            return sample;
        }
        let mean = rest.clone().sum::<f64>() / count as f64;
        let jitter = (rest.map(|x| (x - mean).powi(2)).sum::<f64>() / count as f64).sqrt();
        sample.rtt_ms = mean;
        sample.jitter_ms = jitter;
        sample.score = mean + 2. * jitter + 20. * sample.loss_pct;
        sample
    }

    fn record(&mut self, ms: Option<f64>) -> Sample {
        if self.rtts.len() == 5 {
            self.rtts.pop_front();
        }
        self.rtts.push_back(ms);
        let count = self.rtts.iter().flatten().count();
        let n = count.max(1) as f64;
        let rtt_ms = self.rtts.iter().flatten().sum::<f64>() / n;
        let jitter_ms = (self
            .rtts
            .iter()
            .flatten()
            .map(|x| (x - rtt_ms).powi(2))
            .sum::<f64>()
            / n)
            .sqrt();
        let success_pct = 100. * count as f64 / self.rtts.len() as f64;
        let loss_pct = 100. - success_pct;
        Sample {
            reachable: ms.is_some(),
            tx_bytes_per_sec: 0,
            rx_bytes_per_sec: 0,
            queue_ms: 0,
            probe_transfer_ms: match self.transfer {
                Transfer::Measured(ms) | Transfer::Pushed(ms) => Some(ms),
                _ => None,
            },
            probe_transfer_fresh: false,
            probe_transfer_timed_out: matches!(self.transfer, Transfer::TimedOut),
            rtt_ms,
            jitter_ms,
            loss_pct,
            success_pct,
            score: rtt_ms + 2. * jitter_ms + 20. * loss_pct,
        }
    }
}
// Only compare rates where multiple paths have substantive traffic in the
// same direction. Demand limits these observations, so cap the adjustment.
fn adjust(scores: &mut [Sample]) {
    for tx in [true, false] {
        let rate = |s: &Sample| {
            if tx {
                s.tx_bytes_per_sec
            } else {
                s.rx_bytes_per_sec
            }
        };
        let best = scores
            .iter()
            .filter(|s| s.reachable)
            .map(rate)
            .max()
            .unwrap_or(0);
        for s in scores.iter_mut() {
            let r = rate(s);
            if s.reachable && r >= 65536 && best > r {
                s.score += (65536000.0 / r as f64 - 65536000.0 / best as f64).min(100.);
            }
        }
    }
    // A legacy peer must not win merely by omitting the negotiated transfer.
    let comparable = scores
        .iter()
        .filter(|s| s.reachable)
        .all(|s| s.probe_transfer_ms.is_some() || s.probe_transfer_timed_out);
    for s in scores {
        if comparable && s.reachable {
            s.score += s.probe_transfer_ms.unwrap_or(250.).min(250.);
        }
        s.score += s.queue_ms.min(250) as f64;
    }
}

fn observe(app: &App, scores: &mut [Sample]) {
    let sessions = app.sessions.lock().unwrap();
    for entry in sessions.iter() {
        let (Some(i), Some(session), Some(generation)) = (
            entry.route.as_ref().map(|i| i.load(Relaxed)),
            entry.session.upgrade(),
            entry.generation.upgrade(),
        ) else {
            continue;
        };
        // A replacement may already have a route but cannot carry traffic
        // until its offset exchange finishes. Its backlog belongs to recovery.
        if generation.deadline.get().is_some() || session.recovering() {
            continue;
        }
        let status = session.status();
        if status.error.is_some() || status.active == 0 {
            continue;
        }
        let sample = &mut scores[i];
        sample.add_rates(session.recent_send_rate(), session.recent_receive_rate());
        sample.queue_ms = sample
            .queue_ms
            .max(session.queue_delay_band().saturating_mul(32));
    }
    drop(sessions);
    adjust(scores);
}

#[derive(Default)]
struct Choice {
    next: Option<usize>,
    wins: usize,
}
impl Choice {
    // Emergency checks can arrive in a burst as individual sockets wake.
    // They establish reachability, not consecutive performance wins.
    fn after_probe(
        &mut self,
        scores: &[Sample],
        current: usize,
        policy: settings::Policy,
        urgent: bool,
    ) -> usize {
        if urgent && scores[current].usable() {
            *self = Self::default();
            return current;
        }
        self.choose(scores, current, policy.improvement, policy.streak)
    }

    fn choose(&mut self, s: &[Sample], cur: usize, percent: u32, streak: usize) -> usize {
        let healthy = s.iter().any(Sample::usable);
        let best = s
            .iter()
            .enumerate()
            .filter(|(_, r)| r.reachable && (!healthy || r.usable()))
            .min_by(|a, b| a.1.score.total_cmp(&b.1.score))
            .map(|(i, _)| i)
            .unwrap_or(cur);
        if best == cur
            || (s[cur].reachable
                && (!healthy || s[cur].usable())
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
            log_event!(
                "{}",
                json!({"event":"preference","reason":reason,
            "from":app.cfg.hubs[old],"to":app.cfg.hubs[index]})
            );
        }
    }
}
const PROBE_DATA: &[u8; 16384] = &[0x5a; 16384];
pub async fn send_sample(up: ws::Upgraded, ctx: &mut Scope) -> Result<()> {
    let push = up.probe_push();
    let (mut read, mut writer) = up.framed()?.split();
    if !push {
        let mut request = [0; 125];
        let part = read.receive(&mut request, ctx).await?;
        if part.kind != Kind::Binary || !part.message_end || part.len != 1 || request[0] != 1 {
            return Err("invalid sample request".into());
        }
    }
    writer.send(Kind::Binary, true, PROBE_DATA, ctx).await?;
    Ok(())
}

pub async fn measure(up: ws::Upgraded, stop: Stop, seconds: u64) -> Result<Option<f64>> {
    measure_from(up, stop, seconds, None).await
}

async fn measure_from(
    up: ws::Upgraded,
    stop: Stop,
    seconds: u64,
    sent: Option<tokio::time::Instant>,
) -> Result<Option<f64>> {
    if !up.info.probe_payload {
        return Ok(None);
    }
    let mut ctx = scope(stop, seconds);
    let push = up.probe_push();
    let (mut read, mut writer) = up.framed()?.split();
    let mut buf = [0; 2048];
    let start = sent.unwrap_or_else(tokio::time::Instant::now);
    if !push {
        writer.send(Kind::Binary, true, &[1], &mut ctx).await?;
    }
    let mut n = 0;
    while n < PROBE_DATA.len() {
        let part = read.receive(&mut buf, &mut ctx).await?;
        n += part.len;
        if part.kind != Kind::Binary
            || part.len == 0
            || n > PROBE_DATA.len()
            || buf[..part.len] != PROBE_DATA[..part.len]
            || part.message_end != (n == PROBE_DATA.len())
        {
            return Err("invalid sample boundary".into());
        }
    }
    Ok(Some(start.elapsed().as_secs_f64() * 1000.))
}

// A slow payload uses the remaining budget without turning a successful
// authenticated upgrade into a failed dial.
async fn background_transfer(
    deadline: tokio::time::Instant,
    measurement: impl Future<Output = Result<Option<f64>>>,
) -> Option<Transfer> {
    match within_deadline(deadline, measurement).await {
        Ok(Ok(Some(ms))) => Some(Transfer::Measured(ms)),
        Ok(Ok(None)) => Some(Transfer::Unmeasured),
        // The socket's own deadline may fire in the same poll as timeout_at.
        Ok(Err(error))
            if matches!(error.downcast_ref::<ws::Error>(),
                Some(ws::Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut
            ) =>
        {
            Some(Transfer::TimedOut)
        }
        Ok(Err(_)) => None,
        Err(_) => Some(Transfer::TimedOut),
    }
}

pub(super) fn reset(app: &App, active: usize) {
    *app.metrics.rotation.lock().unwrap() = Rotation::default();
    *app.metrics.health.lock().unwrap() = serde_json::Value::Null;
    prefer(app, active, "control");
}

pub async fn monitor(app: &Arc<App>, stop: Stop, restart: &tokio::sync::Notify) {
    if !app.cfg.health {
        return std::future::pending().await;
    }
    // Cancel in-flight probes before they can publish results from the old control.
    while let Side::First(()) = either(restart.notified(), rounds(app, stop.clone())).await {}
}

fn health_snapshot(hubs: &[std::net::SocketAddr], scores: &[Sample]) -> serde_json::Value {
    serde_json::Value::Array(
        hubs.iter()
            .zip(scores)
            .map(|(ip, s)| json!({"addr": ip, "sample": s}))
            .collect(),
    )
}

// A preference change alone can reflect a tiny score difference or
// traffic on one busy stream. Require persistent path-level impairment.
fn slow_payload(current: &Sample, target: &Sample) -> bool {
    matches!(
        (current.probe_transfer_ms, target.probe_transfer_ms),
        (Some(a), Some(b)) if a >= 350. && a >= b * 2. && a - b >= 200.
    )
}

#[test]
fn payload_gap_must_be_material_and_comparable() {
    let make = |t| History::default().probe(Some((100., Transfer::Measured(t))), true);
    assert!(slow_payload(&make(650.), &make(140.)));
    assert!(!slow_payload(&make(380.), &make(240.)));
    assert!(!slow_payload(
        &make(650.),
        &History::default().record(Some(30.))
    ));
}

fn degraded(current: &Sample, target: &Sample) -> bool {
    target.reachable
        && !target.probe_transfer_timed_out
        && (!current.reachable
            || current.probe_transfer_timed_out
            || slow_payload(current, target)
            || (current.queue_ms >= 128
                && current.queue_ms >= target.queue_ms.saturating_add(96)
                && current.score > target.score * 1.5)
            || (current.loss_pct >= target.loss_pct + 40. && current.loss_pct >= 40.)
            || (current.rtt_ms >= target.rtt_ms + 40. && current.rtt_ms >= target.rtt_ms * 1.25))
}

// A failed migration can miss a notification while exchanging offsets.
// Give occupied WSMux carriers one early retry after a hard route change.
// A persistent outage must not increase the steady-state probe frequency.
fn next_probe_delay(interval: u64, switched_on_failure: bool) -> Duration {
    if switched_on_failure {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(interval)
    }
}

// When the only hub fails verification a whole pool can wake the
// monitor at once. Coalesce those signals for one backoff interval.
// A regular scheduled probe or a policy change can still run earlier.
fn wake_backoff(single: bool, verified: bool) -> Duration {
    if single && !verified {
        Duration::from_millis(1250)
    } else {
        Duration::from_millis(500)
    }
}

#[test]
fn only_a_failed_single_hub_extends_the_burst_backoff() {
    assert_eq!(wake_backoff(true, false), Duration::from_millis(1250));
    assert_eq!(wake_backoff(true, true), Duration::from_millis(500));
    assert_eq!(wake_backoff(false, false), Duration::from_millis(500));
}

#[test]
fn retry_early_only_for_a_new_failure_switch() {
    assert_eq!(next_probe_delay(5, true), Duration::from_millis(500));
    assert_eq!(next_probe_delay(5, false), Duration::from_secs(5));
}

// A retired generation can still own live streams. Its admission and
// drain timers stay with the original owner across a path replacement.
fn migration_due(streak: u8, usable: bool, active: bool, retired: bool, silent: bool) -> bool {
    (!retired || active) && (streak >= 2 || (streak == 1 && !usable && (active || silent)))
}

#[test]
fn draining_carriers_follow_failover_only_with_live_streams() {
    assert!(migration_due(1, false, true, true, false));
    assert!(migration_due(1, false, false, false, true));
    assert!(!migration_due(1, false, false, true, true));
    assert!(!migration_due(1, false, false, false, false));
    assert!(!migration_due(1, true, true, true, false));
    assert!(migration_due(2, true, true, true, false));
    assert!(!migration_due(2, false, false, true, false));
    assert!(!migration_due(0, false, true, true, false));
    assert!(migration_due(2, false, false, false, false));
}

fn migrate(app: &App, scores: &[Sample], target: usize, streaks: &mut [u8]) {
    if scores.len() < 2 || !matches!(app.cfg.credentials().security, Security::WsMux) {
        return;
    }
    // Count evidence during the configured preference streak too.
    let best = scores
        .iter()
        .enumerate()
        .filter(|(_, s)| s.reachable && !s.probe_transfer_timed_out)
        .min_by(|a, b| a.1.score.total_cmp(&b.1.score))
        .map_or(target, |(i, _)| i);
    for (i, n) in streaks.iter_mut().enumerate() {
        *n = if i != best && degraded(&scores[i], &scores[best]) {
            n.saturating_add(1)
        } else {
            0
        };
    }
    if best != target || !streaks.iter().any(|n| *n > 0) {
        return;
    }
    for entry in app.sessions.lock().unwrap().iter() {
        let Some(route) = &entry.route else { continue };
        let i = route.load(Relaxed);
        if streaks[i] == 0 {
            continue;
        }
        let Some(session) = entry.session.upgrade() else {
            continue;
        };
        // A silent idle lane also needs to move before a new user lands on it.
        let active = session.status().active > 0;
        let Some(generation) = entry.generation.upgrade() else {
            continue;
        };
        if !session.recovering()
            && migration_due(
                streaks[i],
                scores[i].usable(),
                active,
                generation.deadline.get().is_some(),
                entry.path.silent.load(Relaxed),
            )
        {
            // No stored permit. A session already recovering must not migrate
            // again on a stale signal after its offset exchange.
            entry.path.request_migration(MigrationRequest {
                target,
                idle: !active,
                prepared: None,
                repair_epoch: None,
                timing: None,
            });
        }
    }
}

// Only shorten a probe when a carrier on this route also missed a pong.
// Include recent handshake variation and payload transfer time in the budget.
fn confirmation_budget(h: &History, limit: Duration) -> Duration {
    let mut samples = h.rtts.iter().flatten().copied();
    let Some(first) = samples.next() else {
        return limit;
    };
    let (low, high) = samples.fold((first, first), |(lo, hi), x| (lo.min(x), hi.max(x)));
    let transfer = match h.transfer {
        Transfer::Measured(ms) | Transfer::Pushed(ms) => ms,
        _ => 0.,
    };
    let ms = (3. * high + 2. * (high - low) + 2. * transfer).ceil() as u64;
    Duration::from_millis(ms.max(500)).min(limit)
}

#[test]
fn confirmation_respects_history_jitter_and_user_ceiling() {
    let mut h = History::default();
    let cap = Duration::from_secs(3);
    assert_eq!(confirmation_budget(&h, cap), cap);
    h.record(Some(10.));
    assert_eq!(confirmation_budget(&h, cap), Duration::from_millis(500));
    h.record(Some(200.));
    assert_eq!(confirmation_budget(&h, cap), Duration::from_millis(980));
    h.probe(Some((500., Transfer::Measured(1000.))), true);
    assert_eq!(confirmation_budget(&h, cap), cap);
}

// A live hub can have stale TCP mappings. Use only a newly verified
// payload on that exact hub. A successful handshake alone is insufficient.
fn repair_silent(
    app: &App,
    target: usize,
    sample: &Sample,
    witness: Option<&(Arc<TcpPath>, u64)>,
    mut prepared: Option<RepairPair>,
    started: tokio::time::Instant,
) {
    if !sample.usable() || !sample.probe_transfer_fresh {
        return;
    }
    for entry in app.sessions.lock().unwrap().iter() {
        let Some(session) = entry.session.upgrade() else {
            continue;
        };
        let Some(generation) = entry.generation.upgrade() else {
            continue;
        };
        if !entry.path.silent.load(Relaxed) || session.recovering() {
            continue;
        }
        let idle = session.status().active == 0;
        if idle && generation.deadline.get().is_some() {
            continue;
        }
        if entry
            .route
            .as_ref()
            .is_some_and(|route| route.load(Relaxed) == target)
        {
            let epoch = entry.path.silence_epoch.load(Relaxed);
            let observed = witness.filter(|(path, _)| Arc::ptr_eq(path, &entry.path));
            if observed.is_some_and(|(_, seen)| *seen != epoch) {
                continue;
            }
            let timed = observed.is_some() && !idle && !entry.path.send_congested.load(Relaxed);
            entry.path.request_migration(MigrationRequest {
                target,
                idle,
                repair_epoch: Some(epoch),
                prepared: if timed { prepared.take() } else { None },
                timing: timed.then_some(RepairTiming {
                    started,
                    expedited: false,
                }),
            });
        }
    }
}

// Do not wait for unrelated backup probes when the preferred hub has
// already returned a full fresh payload. Never accelerate a route outage.
fn fast_sample(
    result: Option<(f64, Transfer)>,
    single: bool,
    elapsed: Duration,
    tcp_us: u32,
    spare_dial: Option<Duration>,
) -> bool {
    let Some((dial, sample)) = result else {
        return false;
    };
    let (Transfer::Measured(body) | Transfer::Pushed(body)) = sample else {
        return false;
    };
    if dial + body <= 210. {
        return elapsed <= Duration::from_millis(230);
    }
    // With a pushed sample the upgrade is part of the transfer. A
    // local TCP endpoint can make OPTIONS the only RTT in the dial.
    if matches!(sample, Transfer::Pushed(_)) {
        if !single || dial > 3. * body || body > 200. {
            return false;
        }
        if dial < 0.8 * body {
            // A local proxy may finish the first OPTIONS slightly early.
            // Within the original short round, require the independent
            // spare challenge to corroborate the complete pushed payload.
            return tcp_us == 0
                && elapsed <= Duration::from_millis(230)
                && dial + body <= 230.
                && dial >= 0.7 * body
                && spare_dial.is_some_and(|spare| {
                    (0.9 * body..=1.1 * body).contains(&(spare.as_secs_f64() * 1000.))
                });
        }
        if dial + body <= 420. {
            return elapsed <= Duration::from_millis(440);
        }
        // Only credit extra TCP + OPTIONS time when a second fresh
        // handshake agrees. Never credit a stalled verification payload.
        let Some(spare) = spare_dial else {
            return false;
        };
        let rtt = f64::from(tcp_us) / 1000.;
        return (80.0..=125.0).contains(&rtt)
            && (1.7 * rtt..=3.3 * rtt).contains(&dial)
            && (0.8 * rtt..=1.5 * rtt).contains(&body)
            && (0.8 * dial..=1.2 * dial).contains(&(spare.as_secs_f64() * 1000.))
            && dial + body <= 500.
            && elapsed <= Duration::from_millis(520);
    }
    // A single hub has no outstanding alternative to compare. OPTIONS and
    // Upgrade each need a round trip, followed by one payload round trip.
    // Avoid accelerating an isolated slow handshake or payload stall.
    if !single || dial < body * 1.5 || dial > body * 4. {
        return false;
    }
    if elapsed <= Duration::from_millis(440) && dial + body <= 420. {
        return true;
    }
    // A real TCP connect costs one more RTT than a loopback proxy.
    // Credit that RTT only when both phases agree with the live TCP sample.
    let rtt = f64::from(tcp_us) / 1000.;
    (80.0..=125.0).contains(&rtt)
        && (2.7 * rtt..=3.5 * rtt).contains(&dial)
        && (0.85 * rtt..=1.3 * rtt).contains(&body)
        && dial + body <= 500.
        && elapsed <= Duration::from_millis(520)
}

#[test]
fn extended_push_requires_two_consistent_dials_and_live_tcp() {
    let ms = Duration::from_millis;
    let check = |dial, body, elapsed, tcp, spare| {
        fast_sample(
            Some((dial, Transfer::Pushed(body))),
            true,
            ms(elapsed),
            tcp,
            spare,
        )
    };
    assert!(check(330., 132., 470, 104143, Some(ms(302))));
    assert!(check(308., 141., 457, 107608, Some(ms(323))));
    assert!(!check(330., 132., 470, 104143, None));
    assert!(!check(330., 132., 470, 0, Some(ms(302))));
    assert!(!check(330., 132., 470, 104143, Some(ms(200))));
    assert!(!check(330., 132., 470, 104143, Some(ms(400))));
    assert!(!check(330., 132., 521, 104143, Some(ms(302))));
    assert!(!check(250., 180., 440, 104143, Some(ms(250))));
    assert!(!check(340., 162., 510, 115000, Some(ms(340))));
    assert!(!check(232., 203., 446, 104115, Some(ms(215))));
    assert!(!fast_sample(
        Some((330., Transfer::Pushed(132.))),
        false,
        ms(470),
        104143,
        Some(ms(302))
    ));
    assert!(!fast_sample(
        Some((330., Transfer::TimedOut)),
        true,
        ms(470),
        104143,
        Some(ms(302))
    ));
}

#[test]
fn quick_push_with_short_first_dial_needs_an_independent_timing_witness() {
    let ms = Duration::from_millis;
    let check = |dial, sample, elapsed, tcp_us, spare| {
        fast_sample(Some((dial, sample)), true, ms(elapsed), tcp_us, spare)
    };
    let body = Transfer::Pushed(126.68);
    let spare = Some(ms(133));
    assert!(check(91.93, body, 219, 0, spare));
    assert!(!check(91.93, body, 219, 0, None));
    assert!(!check(91.93, body, 219, 0, Some(ms(99))));
    assert!(!check(91.93, body, 219, 0, Some(ms(150))));
    assert!(!check(91.93, body, 231, 0, spare));
    assert!(!check(91.93, body, 219, 80_000, spare));
    assert!(!check(91.93, Transfer::Measured(126.68), 219, 0, spare));
    assert!(!check(91.93, Transfer::TimedOut, 219, 0, spare));
    assert!(!check(85., Transfer::Pushed(140.), 225, 0, Some(ms(140))));
    assert!(!fast_sample(Some((91.93, body)), false, ms(219), 0, spare));
}

#[test]
fn immediate_sample_accounts_for_the_upgrade_in_the_transfer() {
    let qualifies = |dial, body, single| {
        fast_sample(
            Some((dial, Transfer::Pushed(body))),
            single,
            Duration::from_millis(390),
            0,
            None,
        )
    };
    assert!(qualifies(165., 170., true));
    assert!(qualifies(225., 110., true));
    assert!(!qualifies(165., 170., false));
    assert!(!qualifies(120., 190., true));
    assert!(!qualifies(210., 201., true));
    assert!(!qualifies(320., 100., true));
    assert!(!qualifies(300., 125., true));
}

#[test]
fn fast_repair_requires_a_quick_verified_payload() {
    let fast = |sample| fast_sample(sample, false, Duration::from_millis(210), 0, None);
    assert!(fast(Some((170., Transfer::Measured(40.)))));
    assert!(!fast(Some((171., Transfer::Measured(40.)))));
    assert!(!fast(Some((1., Transfer::TimedOut))));
    assert!(!fast(Some((1., Transfer::Unmeasured))));
    assert!(!fast(None));
    let single = |dial, body, ms| {
        fast_sample(
            Some((dial, Transfer::Measured(body))),
            true,
            Duration::from_millis(ms),
            0,
            None,
        )
    };
    let tcp = |single, us, dial, body, ms| {
        fast_sample(
            Some((dial, Transfer::Measured(body))),
            single,
            Duration::from_millis(ms),
            us,
            None,
        )
    };
    assert!(tcp(true, 100000, 320., 111., 435));
    assert!(!tcp(false, 100000, 320., 111., 435));
    assert!(!tcp(true, 0, 320., 111., 435));
    assert!(!tcp(true, 100000, 320., 140., 465));
    assert!(!tcp(true, 100000, 370., 111., 485));
    assert!(!tcp(true, 100000, 320., 111., 521));
    assert!(single(250., 125., 380));
    assert!(!single(250., 125., 441));
    assert!(!single(300., 150., 450));
    assert!(!single(300., 20., 325));
    assert!(!single(60., 250., 315));
    assert!(!fast(Some((250., Transfer::Measured(125.)))));
}

fn fast_repair(
    app: &App,
    target: usize,
    path: &Arc<TcpPath>,
    epoch: u64,
    started: tokio::time::Instant,
    prepared: &mut Option<RepairPair>,
) -> bool {
    if target != app.metrics.preferred.load(Relaxed)
        || !path
            .fast_repairs
            .lock()
            .unwrap()
            .available(TcpPath::clock_ms())
        || path.rtt_us.load(Relaxed)
            > if app.cfg.hubs.len() == 1 {
                140_000
            } else {
                60_000
            }
        || path.send_congested.load(Relaxed)
    {
        return false;
    }
    if !isolated_active(app, target, path, epoch) {
        return false;
    }
    path.request_migration(MigrationRequest {
        prepared: prepared.take(),
        target,
        idle: false,
        repair_epoch: Some(epoch),
        timing: Some(RepairTiming {
            started,
            expedited: true,
        }),
    });
    true
}

fn isolated_active(app: &App, target: usize, path: &Arc<TcpPath>, epoch: u64) -> bool {
    let entries = app.sessions.lock().unwrap();
    let mut stalled = entries.iter().filter(|e| {
        e.route.as_ref().is_some_and(|r| r.load(Relaxed) == target)
            && e.path.silent.load(std::sync::atomic::Ordering::Acquire)
            && e.session.strong_count() > 0
    });
    let Some(entry) = stalled.next() else {
        return false;
    };
    stalled.next().is_none()
        && Arc::ptr_eq(&entry.path, path)
        && path.silence_epoch.load(Relaxed) == epoch
        && entry.generation.strong_count() > 0
        && entry
            .session
            .upgrade()
            .is_some_and(|s| !s.recovering() && s.status().active > 0)
}

// The first complete challenge verifies the hub. The other can finish
// during the existing grace. Dropping the set aborts unfinished dials.
#[derive(Default)]
pub(super) struct RepairPair {
    dials: JoinSet<Option<(Box<client::Standby>, Duration)>>,
    ready: Option<Box<client::Standby>>,
}

impl RepairPair {
    async fn first(&mut self) -> Option<Box<client::Standby>> {
        while let Some(done) = self.dials.join_next().await {
            if let Ok(Some((link, _))) = done {
                return Some(link);
            }
        }
        None
    }

    fn collect(&mut self, app: &App) -> Option<Duration> {
        let (link, elapsed) = self.dials.try_join_next()?.ok()??;
        self.ready = Some(link);
        app.metrics.standby_opened.fetch_add(1, Relaxed);
        Some(elapsed)
    }

    pub(super) fn take_ready(mut self, app: &App) -> Option<Box<client::Standby>> {
        self.collect(app);
        self.ready
    }
}

async fn rounds(app: &Arc<App>, stop: Stop) {
    let cfg = &app.cfg;
    let mut history: Vec<_> = cfg.hubs.iter().map(|_| History::default()).collect();
    let mut times = vec![(false, None); cfg.hubs.len()];
    let mut scores = Vec::with_capacity(cfg.hubs.len());
    let mut choice = Choice::default();
    let mut streaks = vec![0u8; cfg.hubs.len()];
    let plain = matches!(cfg.credentials().security, Security::WsMux);
    let multi_plain = cfg.hubs.len() > 1 && plain;
    let can_repair = cfg.wan_fast && plain && cfg.opts.probe_payload;
    let mut silent = vec![None; cfg.hubs.len()];
    let mut preempted = false;
    let check_data = multi_plain && cfg.opts.probe_payload;
    let mut round = 0u32;
    let mut updates = cfg.policy.subscribe();
    loop {
        let policy = *updates.borrow_and_update();
        let mut probes = JoinSet::new();
        silent.fill(None);
        if multi_plain || can_repair {
            for entry in app.sessions.lock().unwrap().iter() {
                if let Some(route) = &entry.route
                    && entry.path.silent.load(std::sync::atomic::Ordering::Acquire)
                    && entry.session.strong_count() > 0
                {
                    silent[route.load(Relaxed)] = Some(entry.path.clone());
                }
            }
        }
        let current_target = app.metrics.preferred.load(Relaxed);
        let candidate = silent[current_target]
            .as_ref()
            .filter(|_| can_repair)
            .map(|path| (path.clone(), path.silence_epoch.load(Relaxed)));
        let preflight = candidate.as_ref().and_then(|(path, epoch)| {
            (cfg.hubs.len() == 1
                && cfg.opts.resume
                && !path.send_congested.load(Relaxed)
                && isolated_active(app, current_target, path, *epoch)
                && path.claim_preflight(*epoch))
            .then_some(*epoch)
        });
        let mut prepared = None;
        let mut expedited = false;
        let started = tokio::time::Instant::now();
        // Confirm a challenger with fresh payloads, not multiple votes
        // from the same cached transfer.
        let refresh =
            check_data && (round.is_multiple_of(3) || streaks.contains(&1) || choice.wins > 0);
        for (i, &addr) in cfg.hubs.iter().enumerate() {
            // Refresh both directions of the comparison together. Do not
            // migrate on two copies of a single cached slow measurement.
            let payload = history[i].needs_payload(round, cfg.opts.probe_payload)
                || refresh
                || (can_repair && silent[i].is_some());
            let (app, stop) = (app.clone(), stop.clone());
            let cap = Duration::from_secs(policy.probe_timeout);
            let witness = silent[i].clone();
            let budget = if multi_plain && witness.is_some() {
                confirmation_budget(&history[i], cap)
            } else {
                cap
            };
            let confirm = multi_plain
                && (witness.is_some()
                    || history[i].rtts.is_empty()
                    || history[i].rtts.back().is_some_and(Option::is_some));
            probes.spawn(async move {
                let mut pair = None;
                let mut stagger = None;
                if let (Some(epoch), Some(path)) = (preflight, witness.as_ref()) {
                    let mut links = RepairPair::default();
                    let primary = app.clone();
                    links.dials.spawn(async move {
                        client::prepare_repair(&primary, false, policy.probe_timeout).await
                    });
                    let second = app.clone();
                    let path = path.clone();
                    let delay = Duration::from_micros(u64::from(path.rtt_us.load(Relaxed)) / 2)
                        .clamp(Duration::from_millis(15), Duration::from_millis(70));
                    let due = tokio::time::Instant::now() + delay;
                    stagger = Some(due);
                    links.dials.spawn(async move {
                        tokio::time::sleep_until(due).await;
                        if path.send_congested.load(Relaxed)
                            || !isolated_active(&second, i, &path, epoch)
                        {
                            return None;
                        }
                        client::prepare_repair(&second, true, policy.probe_timeout).await
                    });
                    pair = Some(links);
                }
                let attempt = async |budget, pair: Option<&mut RepairPair>| {
                    let start = tokio::time::Instant::now();
                    let deadline = start + budget;
                    let challenge = if let Some(links) = pair {
                        Some(within_deadline(deadline, links.first()).await.ok()??)
                    } else {
                        None
                    };
                    let mut stage = "tcp";
                    let gate = client::UpgradeGate::for_probe(challenge);
                    let dial = client::dial_peer(
                        &app,
                        "/probe",
                        scope(stop.clone(), policy.probe_timeout),
                        addr,
                        ws::Options {
                            probe_payload: payload,
                            ..app.cfg.opts
                        },
                        &gate,
                        &mut stage,
                    );
                    let Ok(Ok((up, _, _))) = within_deadline(deadline, Box::pin(dial)).await else {
                        return None;
                    };
                    // With push, the GET is the sample request. Include its RTT
                    // in the transfer even if the entire frame arrived with the 101.
                    let sent = gate.probe_sent().filter(|_| up.probe_push());
                    let ms = (sent.unwrap_or_else(tokio::time::Instant::now) - start).as_secs_f64()
                        * 1000.;
                    let measurement = measure_from(up, stop.clone(), policy.probe_timeout, sent);
                    background_transfer(deadline, measurement).await.map(|t| {
                        (
                            ms,
                            match t {
                                Transfer::Measured(duration) if sent.is_some() => {
                                    Transfer::Pushed(duration)
                                }
                                other => other,
                            },
                        )
                    })
                };
                let mut result = attempt(budget, pair.as_mut()).await;
                // A local sample can finish before the second dial is due.
                // Don't start a new connection just to fill a grace period.
                if stagger.is_some_and(|due| tokio::time::Instant::now() < due)
                    || !matches!(
                        result,
                        Some((_, Transfer::Pushed(_) | Transfer::Measured(_)))
                    )
                {
                    pair = None;
                }
                let spare_dial = pair.as_mut().and_then(|links| links.collect(&app));
                // Never publish the first failed sample before confirmation.
                // A failed probe cannot by itself displace a healthy carrier.
                if confirm && matches!(result, None | Some((_, Transfer::TimedOut))) {
                    sleep(Duration::from_millis(75)).await;
                    // A brief latency spike can delay both the Pong and a
                    // fresh handshake. If the original carrier came back,
                    // give the confirmation its full remaining time.
                    let retry = pin!(attempt(cap, None));
                    if let Some(path) = witness {
                        let fast = budget.max(Duration::from_millis(1500)).min(cap);
                        let mut retry = retry;
                        result = match timeout(fast, &mut retry).await {
                            Ok(answer) => answer,
                            Err(_) if !path.silent.load(Relaxed) => retry.await,
                            Err(_) => None,
                        };
                    } else {
                        result = retry.await;
                    }
                }
                (i, payload, result, pair, spare_dial)
            });
        }
        // A cancelled round or failed task must not leave a stale sample.
        times.fill((false, None));
        let gather = async {
            while let Some(done) = probes.join_next().await {
                if let Ok((i, payload, ms, pair, spare_dial)) = done {
                    prepared = pair;
                    times[i] = (payload, ms);
                    if i == current_target
                        && payload
                        && let Some((path, epoch)) = &candidate
                        && fast_sample(
                            ms,
                            cfg.hubs.len() == 1,
                            started.elapsed(),
                            path.rtt_us.load(Relaxed),
                            spare_dial,
                        )
                    {
                        expedited = fast_repair(app, i, path, *epoch, started, &mut prepared);
                    }
                }
            }
        };
        // A live edit invalidates this entire round, including any
        // unfinished dials. Dropping JoinSet cancels them.
        // A black hole can start during a normal round. Interrupt that
        // longer wait once so the corroborating probe uses the short budget.
        // Never let repeated signals starve publication.
        let urgent = async {
            if (multi_plain || can_repair)
                && cfg.wan_fast
                && !preempted
                && silent.iter().all(Option::is_none)
            {
                app.probe_now.notified().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        match either(updates.changed(), either(gather, urgent)).await {
            Side::First(_) => {
                streaks.fill(0);
                choice = Choice::default();
                preempted = false;
                continue;
            }
            Side::Second(Side::Second(())) => {
                preempted = true;
                continue;
            }
            Side::Second(Side::First(())) => preempted = false,
        }
        round = (round + 1) % PAYLOAD_ROUNDS;
        scores.clear();
        scores.extend(history.iter_mut().zip(&times).map(|(h, &(payload, t))| {
            let sample = h.probe(t, payload);
            if multi_plain {
                h.settled_timing(sample)
            } else {
                sample
            }
        }));
        observe(app, &mut scores);
        if check_data {
            // A cold handshake may be fast while the data path is impaired.
            // Compare only negotiated, reachable payloads.
            if let Some(best) = scores
                .iter()
                .filter(|s| s.usable() && s.probe_transfer_ms.is_some())
                .min_by(|a, b| {
                    a.probe_transfer_ms
                        .unwrap_or_default()
                        .total_cmp(&b.probe_transfer_ms.unwrap_or_default())
                })
                .copied()
            {
                for sample in &mut scores {
                    if sample.usable() && slow_payload(sample, &best) {
                        sample.score += 350.;
                    }
                }
            }
        }
        app.metrics.rotation.lock().unwrap().update(&scores);
        let current = app.metrics.preferred.load(Relaxed);
        let next = choice.after_probe(
            &scores,
            current,
            policy,
            multi_plain && silent[current].is_some(),
        );
        let retry = current != next
            && !scores[current].usable()
            && scores[next].usable()
            && matches!(cfg.credentials().security, Security::WsMux);
        prefer(app, next, "health");
        migrate(app, &scores, next, &mut streaks);
        if can_repair && silent[next].is_some() && !(expedited && next == current_target) {
            let witness = candidate.as_ref().filter(|_| next == current_target);
            repair_silent(app, next, &scores[next], witness, prepared.take(), started);
        }
        drop(prepared);
        // Rotation and route selection consume scores directly. Only the
        // status file needs a JSON copy of every probe result.
        if cfg.status_file.is_some() {
            let snapshot = health_snapshot(&cfg.hubs, &scores);
            let previous = std::mem::replace(&mut *app.metrics.health.lock().unwrap(), snapshot);
            drop(previous);
        }
        if matches!(
            either(updates.changed(), async {
                let delay = next_probe_delay(policy.interval, retry);
                if (multi_plain || can_repair) && cfg.wan_fast {
                    // Coalesce a pool-wide silence burst. A second signal
                    // cannot force another round within 500 ms.
                    let early = async {
                        if silent.iter().any(Option::is_some) {
                            sleep(wake_backoff(cfg.hubs.len() == 1, scores[current].usable()))
                                .await;
                        }
                        app.probe_now.notified().await;
                    };
                    let _ = either(sleep(delay), early).await;
                } else {
                    sleep(delay).await;
                }
            })
            .await,
            Side::First(_)
        ) {
            streaks.fill(0);
            choice = Choice::default();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn immediate_probe_checks_every_byte_and_includes_upgrade_time() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::test_pair("push-sample", true).await;
                assert!(client.probe_push());
                let sent = tokio::time::Instant::now() - Duration::from_millis(40);
                let mut ctx = scope(app.halt.token(), 2);
                // No client frame is sent before the entire server sample.
                send_sample(server, &mut ctx).await.unwrap();
                assert!(
                    measure_from(client, app.halt.token(), 2, Some(sent))
                        .await
                        .unwrap()
                        .unwrap()
                        >= 40.
                );
                let (app, server, client) = resume::tests::test_pair("push-invalid", true).await;
                let mut data = *PROBE_DATA;
                data[16383] ^= 1;
                let mut ctx = scope(app.halt.token(), 2);
                server
                    .framed()
                    .unwrap()
                    .writer
                    .send(Kind::Binary, true, &data, &mut ctx)
                    .await
                    .unwrap();
                assert!(
                    measure_from(client, app.halt.token(), 2, Some(sent))
                        .await
                        .is_err()
                );
            });
    }

    #[test]
    fn background_probe_keeps_a_silent_websocket_reachable() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, _silent_peer, mut socket) =
                    resume::tests::wsmux_pair("silent-probe").await;
                socket.info.probe_payload = true;
                // Give the transport deadline time to fire before the outer timer.
                let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                let transfer =
                    background_transfer(deadline, measure(socket, app.halt.token(), 1)).await;
                assert!(matches!(transfer, Some(Transfer::TimedOut)));
            });
    }

    #[test]
    fn late_payload_is_a_timeout_even_when_the_reply_is_ready() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let end = tokio::time::Instant::now() + Duration::from_secs(1);
                let (tx, rx) = tokio::sync::oneshot::channel();
                let mut sample = pin!(background_transfer(end, async { Ok(Some(rx.await?)) }));
                assert!(timeout(Duration::ZERO, &mut sample).await.is_err());
                tokio::time::advance(Duration::from_secs(2)).await;
                tx.send(2000.).unwrap();
                assert!(matches!(sample.await, Some(Transfer::TimedOut)));
            });
    }

    #[test]
    fn background_probe_distinguishes_io_timeout_from_invalid_payload() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                use std::io::ErrorKind;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
                for error in [
                    ws::Error::Truncated,
                    ws::Error::Io(ErrorKind::Interrupted.into()),
                    ws::Error::Protocol(1002),
                ] {
                    let failed = background_transfer(deadline, async { Err(error.into()) }).await;
                    assert!(failed.is_none());
                }
                let timed_out = background_transfer(deadline, std::future::pending()).await;
                assert!(matches!(timed_out, Some(Transfer::TimedOut)));
                let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
                let transport = async { Err(ws::Error::Io(ErrorKind::TimedOut.into()).into()) };
                let result = background_transfer(deadline, transport).await;
                let sample = History::default().probe(result.map(|t| (10., t)), true);
                assert!(sample.reachable && sample.probe_transfer_timed_out);
                assert_eq!(sample.loss_pct, 0.);
            });
    }

    #[test]
    fn route_health_rejoin_uses_scores_before_weight_clamping() {
        let mut routes = Rotation::default();
        let down = History::default().record(None);
        routes.update(&[sample(900.), sample(100.), sample(10.), down]);
        assert_eq!(routes.rejoin_order(0, 4), [2, 1, 0, 3]);
        routes.update(&[sample(0.9), sample(0.1), down, sample(0.1)]);
        assert_eq!(routes.rejoin_order(3, 4), [3, 1, 0, 2]);
    }

    #[test]
    fn route_health_excludes_recovering_backlog_until_sync() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, _server, _client) = resume::tests::wsmux_pair("route-backlog").await;
                let generation = Generation::new();
                let mut recovering = None;
                let session = Arc::new(
                    Session::start_managed(
                        Role::Client,
                        MuxConfig::new(Version::V2, false),
                        true,
                        true,
                        |mut port| {
                            recovering = Some(port.recovering.clone());
                            async move { port.stop.cancelled().await }
                        },
                    )
                    .unwrap(),
                );
                app.sessions.lock().unwrap().push(Tracked {
                    path: TcpPath::new(None),
                    route: Some(Arc::new(std::sync::atomic::AtomicUsize::new(0))),
                    session: Arc::downgrade(&session),
                    generation: Arc::downgrade(&generation),
                });
                let stream = session.open_for_write().unwrap();
                stream.admit(&vec![0; 65536]).await.unwrap();
                assert!(session.queue_delay_band() > 0);
                let mut scores = [sample(10.)];
                observe(&app, &mut scores);
                assert_eq!(scores[0].score, 10.);
                recovering.unwrap().store(false, Relaxed);
                observe(&app, &mut scores);
                assert!(scores[0].score > 10.);
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn published_health_preserves_address_order_and_sample_fields() {
        let hubs = [
            "127.0.0.1:8000".parse().unwrap(),
            "[::1]:8001".parse().unwrap(),
        ];
        let scores = [sample(5.), History::default().record(None)];
        assert_eq!(
            health_snapshot(&hubs, &scores),
            json!([
                {"addr": "127.0.0.1:8000", "sample": scores[0]},
                {"addr": "[::1]:8001", "sample": scores[1]}
            ])
        );
        assert_eq!(health_snapshot(&[], &[]), json!([]));
    }

    #[test]
    fn control_rejoin_prioritizes_healthy_routes_without_consuming_rotation_credit() {
        let mut routes = Rotation::default();
        assert_eq!(routes.rejoin_order(2, 4), [2, 3, 0, 1]);
        let down = History::default().record(None);
        routes.update(&[sample(10.), down, sample(40.), sample(10.)]);
        assert_eq!(routes.rejoin_order(2, 4), [3, 0, 2, 1]);
        assert_eq!(routes.pick(2, 4), 3);
        routes.update(&[down; 4]);
        assert_eq!(routes.rejoin_order(2, 4), [2, 3, 0, 1]);
    }

    #[test]
    fn only_a_failed_route_refreshes_its_payload_before_the_next_full_round() {
        let mut routes = [History::default(), History::default()];
        for route in &mut routes {
            route.probe(Some((10., Transfer::Measured(20.))), true);
        }
        routes[0].probe(None, false);
        assert!(!routes[0].needs_payload(2, false));
        assert!(routes[0].needs_payload(2, true));
        assert!(!routes[1].needs_payload(2, true));
        let mut scores = [
            routes[0].probe(Some((10., Transfer::Measured(30.))), true),
            routes[1].probe(Some((10., Transfer::Unmeasured)), false),
        ];
        assert!(scores[0].probe_transfer_fresh);
        assert!(!scores[1].probe_transfer_fresh);
        adjust(&mut scores);
        assert_eq!(scores[1].score, 30.);
        assert!(!routes[0].needs_payload(3, true));
        assert!(routes[1].needs_payload(0, true));
    }

    #[test]
    fn rotation_skips_failed_routes_and_recovers() {
        let mut routes = Rotation::default();
        assert_eq!(routes.pick(2, 3), 2);
        assert_eq!(routes.pick(2, 3), 0);
        let down = History::default().record(None);
        routes.update(&[sample(10.), down, sample(10.)]);
        assert_eq!(routes.pick(0, 3), 2);
        routes.update(&[down; 3]);
        assert_eq!(routes.pick(1, 3), 1);
        routes.update(&[down, sample(10.), down]);
        assert_eq!(routes.pick(0, 3), 1);
        assert_eq!(routes.pick(0, 3), 1);
    }

    #[test]
    fn weighted_routes_preserve_credit_between_probes() {
        let mut r = Rotation::default();
        let down = History::default().record(None);
        let mut counts = [0; 3];
        for _ in 0..50 {
            r.update(&[sample(10.), sample(40.), down]);
            counts[r.pick(0, 3)] += 1;
        }
        assert_eq!(counts, [40, 10, 0]);
        let storage = r.weights.as_ptr();
        r.update(&[down, down, down]);
        assert_eq!(r.weights.as_ptr(), storage);
        assert_eq!(r.credit, [0.; 3]);
        assert_eq!(r.pick(2, 3), 2);
    }

    fn sample(t: f64) -> Sample {
        History::default().record(Some(t))
    }
    #[test]
    fn migration_requires_a_material_gap_and_a_usable_destination() {
        assert!(!degraded(&sample(120.), &sample(100.)));
        assert!(!degraded(&sample(250.), &sample(210.)));
        assert!(degraded(&sample(185.), &sample(100.)));
        let down = History::default().record(None);
        assert!(degraded(&down, &sample(100.)));
        assert!(!degraded(&sample(180.), &down));
        let mut stalled = sample(10.);
        stalled.probe_transfer_timed_out = true;
        assert!(!degraded(&sample(180.), &stalled));
    }

    #[test]
    fn aggregate_rates_do_not_clip_at_one_carrier() {
        let mut s = sample(10.);
        s.add_rates(u32::MAX, 10);
        s.add_rates(1, 25);
        assert_eq!((s.tx_bytes_per_sec, s.rx_bytes_per_sec), (1u64 << 32, 35));
    }
    #[test]
    fn transfer_survives_light_probes_but_clears_on_failure_or_legacy_peer() {
        let mut h = History::default();
        let full = Some((10., Transfer::Measured(20.)));
        let light = Some((10., Transfer::Unmeasured));
        assert!(h.probe(full, true).probe_transfer_fresh);
        let cached = h.probe(light, false);
        assert_eq!(cached.probe_transfer_ms, Some(20.));
        assert!(!cached.probe_transfer_fresh);
        assert_eq!(h.probe(None, false).probe_transfer_ms, None);
        assert_eq!(h.probe(light, false).probe_transfer_ms, None);
        h.probe(full, true);
        assert_eq!(h.probe(light, true).probe_transfer_ms, None);
    }
    #[test]
    fn payload_timeout_keeps_upgrade_reachability_and_bounds_penalty() {
        let mut h = History::default();
        let light = Some((50., Transfer::Unmeasured));
        for _ in 0..4 {
            h.probe(light, false);
        }
        let slow = h.probe(Some((50., Transfer::TimedOut)), true);
        assert!(slow.reachable && slow.probe_transfer_timed_out);
        assert_eq!(slow.loss_pct, 0.);
        assert_eq!(slow.probe_transfer_ms, None);
        let fast = History::default().probe(Some((220., Transfer::Measured(10.))), true);
        let mut scores = [slow, fast];
        adjust(&mut scores);
        assert_eq!(scores[0].score, 300.);
        assert_eq!(scores[1].score, 230.);
        assert!(h.probe(light, false).probe_transfer_timed_out);
        assert!(!h.probe(light, true).probe_transfer_timed_out);
    }

    #[test]
    fn transfer_timeout_removes_weight_and_retries_before_next_cycle() {
        let mut h = History::default();
        let bad = h.probe(Some((1., Transfer::TimedOut)), true);
        let good = sample(400.);
        let mut r = Rotation::default();
        r.update(&[bad, good]);
        assert!(h.needs_payload(1, true));
        assert_eq!(r.rejoin_order(0, 2), [1, 0]);
        assert_eq!(r.avoid_failed(0, 2), Some(vec![1, 0]));
        assert_eq!(r.avoid_failed(1, 2), None);
        for _ in 0..16 {
            assert_eq!(r.pick(0, 2), 1);
        }
        assert_eq!(Choice::default().choose(&[bad, good], 0, 10, 1), 1);
        r.update(&[bad, bad]);
        assert_eq!(r.avoid_failed(0, 2), None);
        assert_ne!(r.pick(0, 2), r.pick(0, 2));
        let recovered = h.probe(Some((10., Transfer::Measured(5.))), true);
        r.update(&[recovered, good]);
        assert!((0..4).any(|_| r.pick(1, 2) == 0));
        assert!(!h.needs_payload(2, true));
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
    fn probe_adjustment_requires_comparable_routes() {
        let mut samples = [sample(10.), sample(20.)];
        samples[0].probe_transfer_ms = Some(500.);
        adjust(&mut samples);
        assert_eq!(samples[0].score, 10.);
        samples[1].probe_transfer_ms = Some(10.);
        adjust(&mut samples);
        assert_eq!(samples[0].score, 260.);
        assert_eq!(samples[1].score, 30.);
    }
    #[test]
    fn rate_comparison_is_directional_and_bounded() {
        let mut samples = [sample(50.), sample(80.), sample(90.)];
        samples[0].tx_bytes_per_sec = 1 << 18;
        samples[1].tx_bytes_per_sec = 1 << 23;
        samples[2].rx_bytes_per_sec = 1 << 17;
        adjust(&mut samples);
        assert_eq!(samples[0].score, 150.);
        assert_eq!(samples[1].score, 80.);
        assert_eq!(samples[2].score, 90.);
    }
    #[test]
    fn emergency_successes_cannot_manufacture_a_switch() {
        let policy = settings::Policy {
            interval: 5,
            probe_timeout: 3,
            improvement: 15,
            streak: 3,
        };
        let mut c = Choice::default();
        for urgent in [false, true, true, true, false, false] {
            assert_eq!(
                c.after_probe(&[sample(200.), sample(20.)], 0, policy, urgent),
                0
            );
        }
        assert_eq!(
            c.after_probe(
                &[History::default().record(None), sample(20.)],
                0,
                policy,
                true
            ),
            1
        );
    }

    #[test]
    fn one_delayed_handshake_does_not_count_as_three_wins() {
        let mut h = History::default();
        let mut c = Choice::default();
        for ms in [50., 50., 1300., 50., 50., 50., 50.] {
            let raw = h.record(Some(ms));
            let current = h.settled_timing(raw);
            let other = sample(70.);
            if ms == 50. {
                assert!(!degraded(&current, &other));
            }
            assert_eq!(c.choose(&[current, other], 0, 15, 3), 0);
        }
    }

    #[test]
    fn repeated_latency_and_loss_remain_visible_after_recovery() {
        let mut h = History::default();
        for ms in [None, Some(50.), Some(900.), Some(900.)] {
            h.record(ms);
        }
        let recovered = h.record(Some(50.));
        assert_eq!(h.settled_timing(recovered).score, recovered.score);
        assert_eq!(recovered.loss_pct, 20.);
        let mut c = Choice::default();
        let mut h = History::default();
        for expected in [0, 0, 1] {
            let raw = h.record(Some(500.));
            assert_eq!(
                c.choose(&[h.settled_timing(raw), sample(70.)], 0, 15, 3),
                expected
            );
        }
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
