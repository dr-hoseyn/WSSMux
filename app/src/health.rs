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
                Transfer::Measured(ms) => Some(ms),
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
    let (mut read, mut writer) = up.framed()?.split();
    let mut request = [0; 125];
    let part = read.receive(&mut request, ctx).await?;
    if part.kind != Kind::Binary || !part.message_end || part.len != 1 || request[0] != 1 {
        return Err("invalid sample request".into());
    }
    writer.send(Kind::Binary, true, PROBE_DATA, ctx).await?;
    Ok(())
}

pub async fn measure(up: ws::Upgraded, stop: Stop, seconds: u64) -> Result<Option<f64>> {
    if !up.info.probe_payload {
        return Ok(None);
    }
    let mut ctx = scope(stop, seconds);
    let (mut read, mut writer) = up.framed()?.split();
    let mut buf = [0; 2048];
    let start = tokio::time::Instant::now();
    writer.send(Kind::Binary, true, &[1], &mut ctx).await?;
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

#[test]
fn retry_early_only_for_a_new_failure_switch() {
    assert_eq!(next_probe_delay(5, true), Duration::from_millis(500));
    assert_eq!(next_probe_delay(5, false), Duration::from_secs(5));
}

// A retired generation can still own live streams. Its admission and
// drain timers stay with the original owner across a path replacement.
fn migration_due(streak: u8, usable: bool, active: bool, retired: bool) -> bool {
    (!retired || active) && (streak >= 2 || (streak == 1 && !usable && active))
}

#[test]
fn draining_carriers_follow_failover_only_with_live_streams() {
    assert!(migration_due(1, false, true, true));
    assert!(!migration_due(1, true, true, true));
    assert!(migration_due(2, true, true, true));
    assert!(!migration_due(2, false, false, true));
    assert!(!migration_due(0, false, true, true));
    assert!(migration_due(2, false, false, false));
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
        // Give occupied carriers an early make-before-break attempt on
        // hard failure. Idle lanes and mere slowdowns still need two rounds.
        let Some(generation) = entry.generation.upgrade() else {
            continue;
        };
        if !session.recovering()
            && migration_due(
                streaks[i],
                scores[i].usable(),
                session.status().active > 0,
                generation.deadline.get().is_some(),
            )
        {
            // No stored permit. A session already recovering must not migrate
            // again on a stale signal after its offset exchange.
            entry.path.migrate.notify_waiters();
        }
    }
}

async fn rounds(app: &Arc<App>, stop: Stop) {
    let cfg = &app.cfg;
    let mut history: Vec<_> = cfg.hubs.iter().map(|_| History::default()).collect();
    let mut times = vec![(false, None); cfg.hubs.len()];
    let mut scores = Vec::with_capacity(cfg.hubs.len());
    let mut choice = Choice::default();
    let mut streaks = vec![0u8; cfg.hubs.len()];
    let check_data = cfg.hubs.len() > 1
        && cfg.opts.probe_payload
        && matches!(cfg.credentials().security, Security::WsMux);
    let mut round = 0u32;
    let mut updates = cfg.policy.subscribe();
    loop {
        let policy = *updates.borrow_and_update();
        let mut probes = JoinSet::new();
        let refresh = check_data && (round.is_multiple_of(3) || streaks.contains(&1));
        for (i, &addr) in cfg.hubs.iter().enumerate() {
            // Refresh both directions of the comparison together. Do not
            // migrate on two copies of a single cached slow measurement.
            let payload = history[i].needs_payload(round, cfg.opts.probe_payload) || refresh;
            let (app, stop) = (app.clone(), stop.clone());
            probes.spawn(async move {
                let start = tokio::time::Instant::now();
                let deadline = start + Duration::from_secs(policy.probe_timeout);
                let mut stage = "tcp";
                let gate = client::UpgradeGate::default();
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
                    return (i, payload, None);
                };
                let ms = start.elapsed().as_secs_f64() * 1000.;
                let measurement = measure(up, stop, policy.probe_timeout);
                let transfer = background_transfer(deadline, measurement).await;
                (i, payload, transfer.map(|t| (ms, t)))
            });
        }
        // A cancelled round or failed task must not leave a stale sample.
        times.fill((false, None));
        let gather = async {
            while let Some(done) = probes.join_next().await {
                if let Ok((i, payload, ms)) = done {
                    times[i] = (payload, ms);
                }
            }
        };
        // A live edit invalidates this entire round, including any
        // unfinished dials. Dropping JoinSet cancels them.
        if matches!(either(updates.changed(), gather).await, Side::First(_)) {
            streaks.fill(0);
            choice = Choice::default();
            continue;
        }
        round = (round + 1) % PAYLOAD_ROUNDS;
        scores.clear();
        scores.extend(
            history
                .iter_mut()
                .zip(&times)
                .map(|(h, &(payload, t))| h.probe(t, payload)),
        );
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
        let next = choice.choose(&scores, current, policy.improvement, policy.streak);
        let retry = current != next
            && !scores[current].usable()
            && scores[next].usable()
            && matches!(cfg.credentials().security, Security::WsMux);
        prefer(app, next, "health");
        migrate(app, &scores, next, &mut streaks);
        // Rotation and route selection consume scores directly. Only the
        // status file needs a JSON copy of every probe result.
        if cfg.status_file.is_some() {
            let snapshot = health_snapshot(&cfg.hubs, &scores);
            let previous = std::mem::replace(&mut *app.metrics.health.lock().unwrap(), snapshot);
            drop(previous);
        }
        if matches!(
            either(
                updates.changed(),
                sleep(next_probe_delay(policy.interval, retry))
            )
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
