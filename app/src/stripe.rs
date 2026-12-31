//! Optional two-carrier relay. Target metadata always stays on lane zero.
use super::*;
use std::collections::HashMap;
use std::sync::atomic::Ordering::Relaxed;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::time::{Instant, timeout_at};

// A bounded per-listener cache. Evicted histories remain valid for in-flight relays.
#[derive(Default)]
pub(super) struct Histories(std::collections::VecDeque<(std::net::IpAddr, Arc<History>)>);
impl Histories {
    #[cfg(test)]
    fn get(&mut self, ip: std::net::IpAddr) -> Arc<History> {
        self.for_route(ip, 0, Instant::now())
    }

    pub fn for_route(
        &mut self,
        ip: std::net::IpAddr,
        generation: u64,
        now: Instant,
    ) -> Arc<History> {
        // Rotate the whole record, so an old relay can only update its old Arc.
        let fresh = |h: &History| {
            h.route.is_some_and(|(epoch, created)| {
                epoch == generation
                    && now.saturating_duration_since(created) < Duration::from_secs(300)
            })
        };
        let new_history = || {
            Arc::new(History {
                route: Some((generation, now)),
                ..History::default()
            })
        };

        // The last source is already in its final LRU position.
        if let Some((key, history)) = self.0.back()
            && *key == ip
            && fresh(history)
        {
            return history.clone();
        }
        let history = if let Some(index) = self.0.iter().rposition(|(key, _)| *key == ip) {
            let old = self.0.remove(index).unwrap().1;
            if fresh(&old) { old } else { new_history() }
        } else {
            if self.0.len() >= 256 {
                self.0.pop_front();
            }
            new_history()
        };
        self.0.push_back((ip, history.clone()));
        history
    }
}

#[derive(Default)]
pub(super) struct History {
    route: Option<(u64, Instant)>,
    sizes: std::sync::atomic::AtomicU8,
    probing_solo: std::sync::atomic::AtomicBool,
    short_streak: std::sync::atomic::AtomicU8,
    recent: std::sync::atomic::AtomicU8,
    recent_wan: std::sync::atomic::AtomicU8,
    first_trial: std::sync::atomic::AtomicU8,
    trials: std::sync::atomic::AtomicU8,
    slow_trial: std::sync::atomic::AtomicBool,
    single_rate: std::sync::atomic::AtomicU32,
    paired_rate: std::sync::atomic::AtomicU32,
    sustained_pairs: std::sync::atomic::AtomicI8,
    comparisons: std::sync::atomic::AtomicU8,
    last_bytes: std::sync::atomic::AtomicU64,
    lead: Mutex<Option<Lead>>,
}

struct Lead {
    path: Weak<TcpPath>,
    balanced: u64,
    observed: Instant,
}

impl Lead {
    fn stale(&self) -> bool {
        self.observed.elapsed() >= Duration::from_secs(30)
            || self
                .path
                .upgrade()
                .is_none_or(|path| path.balanced_pairs.load(Relaxed) != self.balanced)
    }
}

pub(super) struct SoloTrial(Arc<History>);

impl Drop for SoloTrial {
    fn drop(&mut self) {
        self.0.probing_solo.store(false, Relaxed);
    }
}

pub(super) enum FastWan {
    Pair,
    Solo,
    Probe(SoloTrial),
}

#[derive(Default)]
pub(super) struct DownloadTiming {
    pub read_wait: Duration,
    pub write_wait: Duration,
    pub carrier_congested: bool,
    pub skew: QueueSkew,
    pub primary: Option<Weak<TcpPath>>,
    pub companion: Option<Weak<TcpPath>>,
}

#[derive(Default)]
pub(super) struct QueueSkew(i64);

impl QueueSkew {
    // Accelerate a solo trial only when one lane
    // ran ahead at most boundaries, even after subtracting the other lane.
    fn persistent_lead(&self, bytes: u64) -> bool {
        let cycles = bytes.div_ceil(2 * Cursor::RUN as u64);
        // Exclude the startup cycle, which sample_queue skips.
        bytes >= 2 << 20 && self.0.abs() >= ((cycles - 1) * 3).div_ceil(4) as i64
    }

    pub fn sample_queue(&mut self, offset: u64, available: usize) {
        // Skip startup on both lanes. Count a deep queue only once per run.
        // Equal backlogs cancel, even if both lanes are consistently full.
        let run = Cursor::RUN as u64;
        if offset >= 2 * run && offset.is_multiple_of(run) && available >= 2 * Cursor::RUN {
            self.0 += if offset.is_multiple_of(2 * run) {
                1
            } else {
                -1
            };
        }
    }
}

const NANOS_PER_SECOND: u128 = Duration::from_secs(1).as_nanos();

fn below_trial_rate(bytes: u64, elapsed: Duration) -> bool {
    u128::from(bytes) * NANOS_PER_SECOND < (1 << 20) * elapsed.as_nanos()
}

impl History {
    const FIRST_AVAILABLE: u8 = 0;
    const FIRST_OPENING: u8 = 1;
    const FIRST_USED: u8 = 2;

    pub fn first_trial_pending(&self) -> bool {
        self.first_trial.load(std::sync::atomic::Ordering::Relaxed) == Self::FIRST_AVAILABLE
    }

    pub fn open_first_trial<T>(&self, open: impl FnOnce() -> Option<T>) -> Option<T> {
        use std::sync::atomic::Ordering::Relaxed;
        // Reserve the trial during the synchronous open, then commit it
        // only if the companion stream was opened.
        self.first_trial
            .compare_exchange(Self::FIRST_AVAILABLE, Self::FIRST_OPENING, Relaxed, Relaxed)
            .ok()?;
        let opened = open();
        let state = if opened.is_some() {
            Self::FIRST_USED
        } else {
            Self::FIRST_AVAILABLE
        };
        self.first_trial.store(state, Relaxed);
        opened
    }
    // A transfer can end with a reset rather than a clean half-close.
    // Invalidate only the small-flow prediction on real payload progress.
    // Rate samples and trial eligibility still require completion.
    pub fn note_progress(&self, before: u64, after: u64) {
        if before <= 32 * 1024 && after > 32 * 1024 {
            self.short_streak.store(0, Relaxed);
        }
    }

    // Alternating small requests and downloads still benefit from a pair.
    // Suppress an extra lane early only after two large transfers followed
    // by two consecutive short ones, unless new bulk progress broke the streak.
    pub fn avoid_speculative_pair(&self) -> bool {
        let streak = self.short_streak.load(Relaxed);
        streak >= 3 || (streak == 2 && self.sizes.load(Relaxed) == 0b10_10_01_01)
    }

    pub fn allow_idle_pair(&self) -> bool {
        self.sustained_pairs.load(Relaxed).abs() < 3
            || self.paired_rate.load(Relaxed) >= self.single_rate.load(Relaxed)
    }

    pub fn repeated_short(&self) -> bool {
        self.short_streak.load(Relaxed) >= 3
    }

    // A different source may already have shown that this carrier can
    // sustain a balanced pair again. Share no per-user rates or identity.
    pub fn solo_path(&self, upload: Option<&Self>) -> Option<Arc<TcpPath>> {
        if self.prefer_pair() != Some(false) || upload.is_some_and(|up| self.upload_needs_pair(up))
        {
            return None;
        }
        self.lead.lock().unwrap().as_ref()?.path.upgrade()
    }

    fn upload_needs_pair(&self, up: &Self) -> bool {
        let download = self.last_bytes.load(Relaxed);
        let upload = up.last_bytes.load(Relaxed);
        if upload < 512 * 1024 || download < 512 * 1024 {
            return false;
        }
        // Both directions share a lane decision. Estimate completion
        // time for a request followed by its response, using integer ns.
        let cost = |d: u32, u: u32| {
            u128::from(download) * NANOS_PER_SECOND / u128::from(d)
                + u128::from(upload) * NANOS_PER_SECOND / u128::from(u)
        };
        let (ds, us) = (self.single_rate.load(Relaxed), up.single_rate.load(Relaxed));
        let (dp, up_rate) = (self.paired_rate.load(Relaxed), up.paired_rate.load(Relaxed));
        if dp == 0 || up_rate == 0 {
            return false;
        }
        if ds == 0 || us == 0 {
            // Defer early probing to the ordinary upload trial for large requests.
            return upload >= download.saturating_mul(2) && up.prefer_pair().is_none();
        }
        cost(dp, up_rate) < cost(ds, us)
    }

    pub fn fast_wan(self: &Arc<Self>, upload: Option<&Self>, selected: &Arc<TcpPath>) -> FastWan {
        if upload.is_some_and(|up| self.upload_needs_pair(up)) {
            return FastWan::Pair;
        }
        let choice = self
            .prefer_pair()
            .map(|pair| (self.as_ref(), pair))
            .or_else(|| upload.and_then(|h| h.prefer_pair().map(|pair| (h, pair))));
        let Some((source, false)) = choice else {
            return FastWan::Pair;
        };
        if source.single_rate.load(Relaxed) != 0 {
            return FastWan::Solo;
        }
        // An idle reassignment can fail. Don't measure the fallback carrier
        // as the first solo reference for a different leading path.
        if source
            .lead
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|lead| !lead.path.ptr_eq(&Arc::downgrade(selected)) || selected.impaired())
        {
            return FastWan::Pair;
        }
        // One missing reference must not turn a whole burst into solo trials.
        // Share the reservation across directions and release it on cancellation.
        if self.probing_solo.swap(true, Relaxed) {
            FastWan::Pair
        } else {
            FastWan::Probe(SoloTrial(self.clone()))
        }
    }

    // The low-occupancy WAN shortcut otherwise pairs every large transfer
    // and never obtains a single-lane reference. Count completed transfers,
    // not requests, so small exchanges cannot consume the comparison slot.
    pub fn prefer_pair(&self) -> Option<bool> {
        if self.sustained_pairs.load(Relaxed).abs() < 3 || self.repeated_short() {
            return None;
        }
        let paired = u64::from(self.paired_rate.load(Relaxed));
        let single = u64::from(self.single_rate.load(Relaxed));
        if self.lead.lock().unwrap().as_ref().is_some_and(Lead::stale) {
            return Some(true);
        }
        if single == 0 {
            return Some(false);
        }
        let turn = self.comparisons.load(Relaxed);
        // A solo comparison is already paid for. Do not keep the slower
        // lane alone just because the measured pair gain is below 25%.
        if paired >= single {
            Some(true)
        } else {
            // Give a newly observed, persistent skew one early recheck.
            // Preserve the normal cadence for upload and weaker signals.
            Some(turn % 8 == 7 || (turn == 2 && self.lead.lock().unwrap().is_some()))
        }
    }

    pub fn expects_bulk(&self, lossy_wan: bool) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let recent = if lossy_wan {
            self.recent_wan.load(Relaxed)
        } else {
            self.recent.load(Relaxed)
        };
        if recent != 7 {
            return false;
        }
        let ticket = self.trials.fetch_add(1, Relaxed) % 8;
        let single = u64::from(self.single_rate.load(Relaxed));
        let paired = u64::from(self.paired_rate.load(Relaxed));
        // Keep a single-lane control sample, and occasionally retry a pair
        // after an unfavorable comparison to follow changing routes. The
        // explicit WAN profile exploits a measured gain more often.
        let paired_share = if lossy_wan { 7 } else { 4 };
        ticket == 0 || (ticket < paired_share && single > 0 && paired * 4 >= single * 5)
    }

    pub fn slow_trial_pending(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.slow_trial.load(Relaxed) && self.paired_rate.load(Relaxed) == 0
    }

    pub fn open_slow_trial<T>(&self, open: impl FnOnce() -> Option<T>) -> Option<T> {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.slow_trial.swap(false, Relaxed) || self.paired_rate.load(Relaxed) != 0 {
            return None;
        }
        let opened = open();
        if opened.is_none() {
            self.slow_trial.store(true, Relaxed);
        }
        opened
    }

    pub fn record_upload(
        &self,
        bytes: u64,
        elapsed: Duration,
        paired: bool,
        carrier_write_wait: Duration,
        send_congested: bool,
    ) {
        let carrier_limited = send_congested && carrier_write_wait >= elapsed / 2;
        // A slow source should neither schedule an early trial nor build a
        // streak that pairs later uploads through the ordinary bulk rule.
        let application_limited = !carrier_limited && below_trial_rate(bytes, elapsed);
        self.record_sample(bytes, elapsed, paired, carrier_limited, application_limited);
        // Uploads have no receiving queue here. Keep their sustained-transfer
        // comparison independent of the download skew detector.
        if paired
            && !application_limited
            && bytes >= 512 * 1024
            && elapsed >= Duration::from_millis(300)
        {
            let _ = self
                .sustained_pairs
                .try_update(Relaxed, Relaxed, |n| (n < 3).then_some(n.saturating_add(1)));
        }
    }

    pub fn record_download(
        &self,
        bytes: u64,
        elapsed: Duration,
        paired: bool,
        timing: DownloadTiming,
    ) {
        let sink_limited = timing.write_wait > elapsed / 4;
        let carrier_limited = timing.carrier_congested && timing.read_wait >= elapsed / 2;
        self.record_sample(bytes, elapsed, paired, carrier_limited, sink_limited);
        if paired && !sink_limited && bytes >= 512 * 1024 && !elapsed.is_zero() {
            let skewed = elapsed >= Duration::from_millis(300) && timing.skew.0.abs() >= 2;
            // A long wait plus a sustained lead can justify the first solo
            // measurement. Keep the three-transfer filter for weaker signals.
            let persistent =
                skewed && timing.read_wait >= elapsed / 2 && timing.skew.persistent_lead(bytes);
            let ahead = if timing.skew.0 > 0 {
                timing.primary.as_ref()
            } else {
                timing.companion.as_ref()
            };
            let early_probe = persistent
                && (timing.skew.0 > 0 || ahead.is_some())
                && self.single_rate.load(Relaxed) == 0;
            if persistent {
                if let Some(path) = ahead.and_then(Weak::upgrade) {
                    *self.lead.lock().unwrap() = Some(Lead {
                        balanced: path.balanced_pairs.load(Relaxed),
                        path: Arc::downgrade(&path),
                        observed: Instant::now(),
                    });
                }
            } else if skewed {
                // A weaker refresh still completes the stale hint's recheck.
                // Keep any fresh observation from another concurrent transfer.
                self.lead.lock().unwrap().take_if(|lead| lead.stale());
            } else {
                *self.lead.lock().unwrap() = None;
                if bytes >= 2 << 20 && timing.skew.0.abs() < 2 {
                    for path in [timing.primary, timing.companion].into_iter().flatten() {
                        if let Some(path) = path.upgrade() {
                            path.balanced_pairs.fetch_add(1, Relaxed);
                        }
                    }
                }
            }
            let _ = self.sustained_pairs.try_update(Relaxed, Relaxed, |n| {
                Some(if !skewed {
                    0
                } else if early_probe && n >= 0 && timing.skew.0 > 0 {
                    3
                } else if early_probe && n <= 0 && timing.skew.0 < 0 {
                    -3
                } else if timing.skew.0 > 0 {
                    (n.max(0) + 1).min(3)
                } else {
                    (n.min(0) - 1).max(-3)
                })
            });
        }
    }

    fn record_sample(
        &self,
        bytes: u64,
        elapsed: Duration,
        paired: bool,
        carrier_limited: bool,
        application_limited: bool,
    ) {
        use std::sync::atomic::Ordering::Relaxed;
        // Only suppress speculative pairing. An actual bulk transfer
        // immediately reopens the next trial for this direction.
        let _ = self.short_streak.try_update(Relaxed, Relaxed, |v| {
            Some(if bytes <= 32 * 1024 {
                v.saturating_add(1)
            } else {
                0
            })
        });
        // A small sample clears the previous bulk weight for this direction.
        self.last_bytes
            .store(if application_limited { 0 } else { bytes }, Relaxed);
        let measurable = bytes >= 512 * 1024;
        let class = if measurable {
            2
        } else {
            u8::from(bytes <= 32 * 1024)
        };
        let _ = self
            .sizes
            .try_update(Relaxed, Relaxed, |v| Some((v << 2) | class));
        let slow = carrier_limited
            && !application_limited
            && measurable
            && elapsed >= Duration::from_secs(8)
            && below_trial_rate(bytes, elapsed);
        let bulk = !application_limited
            && (slow || (bytes >= 2 * 1024 * 1024 && elapsed >= Duration::from_millis(300)));
        // Smaller responses can still occupy a lossy carrier for seconds.
        if slow && !paired && self.paired_rate.load(Relaxed) == 0 {
            self.slow_trial.store(true, Relaxed);
        }
        let _ = self
            .recent
            .try_update(Relaxed, Relaxed, |v| Some((v << 1 | u8::from(bulk)) & 7));
        // On high-loss paths even 512 KiB can keep a carrier busy for
        // seconds. Short or application-limited transfers still break the
        // streak, and higher pairing frequency requires measured gain.
        let wan_bulk = measurable && !application_limited && elapsed >= Duration::from_millis(300);
        let _ = self.recent_wan.try_update(Relaxed, Relaxed, |v| {
            Some((v << 1 | u8::from(wan_bulk)) & 7)
        });
        if measurable && !elapsed.is_zero() && !application_limited {
            let rate = (u128::from(bytes) * NANOS_PER_SECOND / elapsed.as_nanos())
                .min(u128::from(u32::MAX)) as u32;
            let sample = if paired {
                &self.paired_rate
            } else {
                &self.single_rate
            };
            // A previously fast primary may slow down while we are using
            // it alone. Do not spend up to seven more transfers waiting
            // for the periodic pair trial when both comparisons agree.
            let paired_rate = self.paired_rate.load(Relaxed);
            let reset_solo = |old: u32| {
                !paired && rate <= old / 2 && u64::from(rate) * 5 <= u64::from(paired_rate) * 4
            };
            let _ = sample.try_update(Relaxed, Relaxed, |v| {
                Some(if v == 0 || reset_solo(v) {
                    rate
                } else {
                    v.midpoint(rate)
                })
            });
            if self.single_rate.load(Relaxed) != 0 {
                self.comparisons.fetch_add(1, Relaxed);
            }
        }
    }
}

type Key = [u8; 16];
pub(super) struct Incoming {
    pub stream: Stream,
    pub _permit: OwnedSemaphorePermit,
    pub limit: Instant,
}

type Lane = (Incoming, u8, Stop);
type Waiters = HashMap<Key, Option<oneshot::Sender<Lane>>>;

// Shared only by authenticated carriers of one control generation.
#[derive(Default)]
pub(super) struct Pairs(Mutex<Waiters>);

struct Pending<'a> {
    pairs: &'a Pairs,
    key: Key,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.pairs.0.lock().unwrap().remove(&self.key);
    }
}

pub(super) async fn send_prelude(
    app: &App,
    first: &Stream,
    second: &Stream,
    duplex: bool,
    tcp: &mut Tcp,
    target: &relay::TargetPrelude,
    compact: bool,
) -> Result<(usize, usize)> {
    let write = pin!(async {
        prefix(first, second, duplex).await?;
        if duplex {
            app.metrics.duplex.fetch_add(1, Relaxed);
        }
        app.metrics.striped.fetch_add(1, Relaxed);
        relay::prelude(first, tcp, target, app.cfg.proxy, compact).await
    });
    match either(relay::aborted(first, Some(second)), write).await {
        Side::First(error) => Err(error.into()),
        Side::Second(result) => result,
    }
}

async fn prefix(first: &Stream, second: &Stream, duplex: bool) -> Result<()> {
    use ring::rand::{SecureRandom, SystemRandom};
    // A zero-length target is invalid in the legacy protocol.
    let mut header = [0; 19];
    SystemRandom::new()
        .fill(&mut header[3..])
        .map_err(|_| "stripe ID unavailable")?;
    header[2] = if duplex { 2 } else { 0 };
    let mut companion = header;
    companion[2] |= 1;
    let mut primary_write = std::pin::pin!(first.write_relay(&header));
    let mut companion_write = std::pin::pin!(second.write_relay(&companion));
    match either(&mut primary_write, &mut companion_write).await {
        Side::First(result) => {
            result?;
            companion_write.await?;
        }
        Side::Second(result) => {
            result?;
            primary_write.await?;
        }
    }
    if !duplex {
        second.close_write().await?;
    }
    Ok(())
}

pub(super) async fn serve(
    app: &App,
    incoming: Incoming,
    stop: Stop,
    pairs: &Pairs,
    enabled: bool,
    allow_upload: bool,
) -> Result<()> {
    let limit = incoming.limit;
    let stream = &incoming.stream;
    if Instant::now() >= limit {
        return Err(ops::Failure::Timeout.into());
    }
    let mut len = [0; 2];
    timeout_at(limit, relay::exact(stream, &mut len)).await??;
    if len != [0; 2] {
        return relay::backend(app, stream, stop, len, None, false, limit).await;
    }
    if !enabled {
        return Err("unnegotiated stripe".into());
    }
    let mut header = [0; 17];
    timeout_at(limit, relay::exact(stream, &mut header)).await??;
    let role = header[0];
    let duplex = role & 2 != 0;
    if role > 3 || (duplex && !allow_upload) {
        return Err("unknown stripe lane".into());
    }
    let key: Key = header[1..].try_into()?;
    let rx = {
        let mut map = pairs.0.lock().unwrap();
        if let Some(slot) = map.get_mut(&key) {
            let tx = slot.take().ok_or("stripe already joined")?;
            return tx
                .send((incoming, role, stop))
                .map_err(|_| "stripe expired".into());
        }
        let (tx, rx) = oneshot::channel();
        map.insert(key, Some(tx));
        rx
    };
    let _pending = Pending { pairs, key };
    let (other, other_role, mut partner) =
        match either(stream.aborted(), timeout_at(limit, rx)).await {
            Side::First(error) => return Err(error.into()),
            Side::Second(joined) => joined??,
        };
    if role ^ other_role != 1 {
        return Err("duplicate stripe lane".into());
    }
    // Header arrival order can differ from stream admission order.
    let limit = limit.min(other.limit);
    if Instant::now() >= limit {
        return Err(ops::Failure::Timeout.into());
    }
    let (first, second) = if role & 1 == 0 {
        (incoming.stream, other.stream)
    } else {
        (other.stream, incoming.stream)
    };
    partner
        .until(pin!(async {
            let prelude = pin!(async {
                if !duplex && timeout_at(limit, second.read(&mut [0])).await?? != 0 {
                    return Err("unexpected secondary upload".into());
                }
                let mut target_len = [0; 2];
                timeout_at(limit, relay::exact(&first, &mut target_len)).await??;
                Result::Ok(target_len)
            });
            let target_len = match either(relay::aborted(&first, Some(&second)), prelude).await {
                Side::First(error) => return Err(error.into()),
                Side::Second(result) => result?,
            };
            relay::backend(app, &first, stop, target_len, Some(&second), duplex, limit).await
        }))
        .await?
}

// Alternate fixed-size runs, independent of application read boundaries.
// Neither side waits for a full run before forwarding a short response.
pub(super) struct Cursor<'a> {
    lanes: [&'a Stream; 2],
    left: usize,
}

impl<'a> Cursor<'a> {
    pub(super) const RUN: usize = 64 * 1024;

    pub fn new(first: &'a Stream, second: Option<&'a Stream>) -> Self {
        Self {
            lanes: [first, second.unwrap_or(first)],
            left: if second.is_some() {
                Self::RUN
            } else {
                usize::MAX
            },
        }
    }

    pub fn current(&self) -> &'a Stream {
        self.lanes[0]
    }

    pub fn cap(&self, n: usize) -> usize {
        self.left.min(n)
    }

    pub fn advance(&mut self, n: usize) {
        if self.left != usize::MAX {
            self.left -= n;
            if self.left == 0 {
                self.lanes.swap(0, 1);
                self.left = Self::RUN;
            }
        }
    }

    pub async fn finish(&self) -> Result<()> {
        if self.left != usize::MAX && self.lanes[1].read(&mut [0]).await? != 0 {
            return Err("unexpected stripe tail".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn companion_reset_cancels_outbound_target_write() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) =
                    resume::tests::wsmux_pair("stripe-outbound-reset").await;
                let generation = Generation::new();
                let sender = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let receiver = app
                    .start(
                        client,
                        Role::Server,
                        &generation,
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (_, side_server, side_client) =
                    resume::tests::wsmux_pair("stripe-outbound-companion").await;
                let side_sender = app
                    .start(
                        side_server,
                        Role::Client,
                        &generation,
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let side_receiver = app
                    .start(
                        side_client,
                        Role::Server,
                        &generation,
                        Some(1),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                let mut ctx = scope(app.halt.token(), 5);
                let mut tcp = Tcp::connect(listener.local_addr().unwrap(), &mut ctx)
                    .await
                    .unwrap();
                let _peer = listener.accept(&mut ctx).await.unwrap();
                let primary = sender.open().await.unwrap();
                let companion = side_sender.open().await.unwrap();
                let (remote_primary, remote_companion) = timeout(Duration::from_secs(3), async {
                    (
                        receiver.accept().await.unwrap(),
                        side_receiver.accept().await.unwrap(),
                    )
                })
                .await
                .unwrap();
                timeout(Duration::from_secs(3), async {
                    // Let the sender receive the fixture window before writing the header.
                    primary.write_relay(&[0; 8]).await.unwrap();
                    relay::exact(&remote_primary, &mut [0; 8]).await.unwrap();
                    while primary.available().unwrap() != 8 {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("primary never received the smaller window");

                // Stop reading before the primary's small receive window can
                // admit the whole target, while the companion stays writable.
                let target = relay::TargetPrelude::new(&"a".repeat(128)).unwrap();
                let mut prelude = pin!(send_prelude(
                    &app, &primary, &companion, false, &mut tcp, &target, false,
                ));
                let reset = async {
                    let mut primary_header = [0; 19];
                    let mut companion_header = [0; 19];
                    relay::exact(&remote_primary, &mut primary_header)
                        .await
                        .unwrap();
                    relay::exact(&remote_companion, &mut companion_header)
                        .await
                        .unwrap();
                    assert_eq!(primary_header[2], 0);
                    assert_eq!(companion_header[2], 1);
                    assert_eq!(remote_companion.read(&mut [0]).await.unwrap(), 0);
                    let mut len = [0; 2];
                    relay::exact(&remote_primary, &mut len).await.unwrap();
                    assert_eq!(u16::from_be_bytes(len), 128);
                    remote_companion.reset();
                };
                let reset = pin!(reset);
                match timeout(Duration::from_secs(3), either(&mut prelude, reset))
                    .await
                    .expect("sender never began writing the target")
                {
                    Side::First(result) => panic!("prelude completed before reset: {result:?}"),
                    Side::Second(()) => {}
                }
                let error = timeout(Duration::from_secs(1), prelude)
                    .await
                    .expect("companion reset left the outbound prelude pending")
                    .unwrap_err();
                assert_eq!(error.downcast_ref(), Some(&wssmux_smux::Error::Reset));
            });
    }

    #[test]
    fn reset_releases_an_unpaired_lane_after_clean_fin() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair("stripe-pair-reset").await;
                let generation = Generation::new();
                let sender = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let receiver = app
                    .start(
                        client,
                        Role::Server,
                        &generation,
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let out = sender.open().await.unwrap();
                let input = timeout(Duration::from_secs(3), receiver.accept())
                    .await
                    .unwrap()
                    .unwrap();
                let pairs = Arc::new(Pairs::default());
                let permit = app.users.clone().try_acquire_owned().unwrap();
                let mut waiting = tokio::spawn({
                    let app = app.clone();
                    let pairs = pairs.clone();
                    let stop = generation.end.token();
                    let incoming = Incoming {
                        stream: input,
                        _permit: permit,
                        limit: Instant::now() + app.cfg.prelude_timeout,
                    };
                    async move { serve(&app, incoming, stop, &pairs, true, false).await }
                });
                let mut header = [0; 19];
                header[2] = 1; // Download companion; its upload closes before pairing.
                timeout(Duration::from_secs(3), async {
                    out.write_relay(&header).await.unwrap();
                    out.close_write().await.unwrap();
                    while pairs.0.lock().unwrap().is_empty() {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("lane never entered pairing");
                assert!(
                    timeout(Duration::from_millis(30), &mut waiting)
                        .await
                        .is_err()
                );
                assert_eq!(app.users.available_permits() + 1, app.budget.users);

                out.reset();
                let error = timeout(Duration::from_secs(1), waiting)
                    .await
                    .expect("reset left the lane waiting for its companion")
                    .unwrap()
                    .unwrap_err();
                assert_eq!(error.downcast_ref(), Some(&wssmux_smux::Error::Reset));
                assert_eq!(app.users.available_permits(), app.budget.users);
                assert!(pairs.0.lock().unwrap().is_empty());
            });
    }

    #[test]
    fn primary_reset_cancels_wait_for_companion_fin() {
        check_paired_prelude("stripe-wait-fin", false, false);
    }

    #[test]
    fn companion_reset_cancels_wait_for_target_body() {
        check_paired_prelude("stripe-wait-target", true, false);
    }

    #[test]
    fn pairing_preserves_the_earlier_companion_deadline() {
        check_paired_prelude("stripe-earlier-limit", false, true);
    }

    fn check_paired_prelude(label: &str, send_length: bool, early_companion: bool) {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair(label).await;
                let generation = Generation::new();
                let sender = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let receiver = app
                    .start(
                        client,
                        Role::Server,
                        &generation,
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let pairs = Arc::new(Pairs::default());
                let start = |role: u8| {
                    let app = app.clone();
                    let pairs = pairs.clone();
                    let stop = generation.end.token();
                    let sender = &sender;
                    let receiver = &receiver;
                    async move {
                        let out = sender.open().await.unwrap();
                        let input = receiver.accept().await.unwrap();
                        let permit = app.users.clone().try_acquire_owned().unwrap();
                        let limit = Instant::now()
                            + if early_companion && role == 1 {
                                Duration::from_secs(1)
                            } else {
                                app.cfg.prelude_timeout
                            };
                        let incoming = Incoming {
                            stream: input,
                            _permit: permit,
                            limit,
                        };
                        let task = tokio::spawn(async move {
                            serve(&app, incoming, stop, &pairs, true, false).await
                        });
                        let mut header = [0; 19];
                        header[2] = role;
                        out.write_relay(&header).await.unwrap();
                        (out, task)
                    }
                };
                let (primary, waiting) = timeout(Duration::from_secs(3), start(0)).await.unwrap();
                timeout(Duration::from_secs(3), async {
                    while pairs.0.lock().unwrap().is_empty() {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("primary never entered pairing");
                let (companion, joined) = timeout(Duration::from_secs(3), start(1)).await.unwrap();
                timeout(Duration::from_secs(3), joined)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_eq!(app.users.available_permits() + 2, app.budget.users);
                if early_companion {
                    let error = timeout(Duration::from_secs(3), waiting)
                        .await
                        .expect("joining discarded the companion deadline")
                        .unwrap()
                        .unwrap_err();
                    assert_eq!(ops::failure_reason(error.as_ref()), "timeout");
                    assert_eq!(app.users.available_permits(), app.budget.users);
                    assert!(pairs.0.lock().unwrap().is_empty());
                    return;
                }
                if send_length {
                    timeout(Duration::from_secs(3), async {
                        companion.close_write().await.unwrap();
                        primary.write_relay(&[0, 64]).await.unwrap();
                        // Cross the small fixture receive window without completing the target.
                        primary.write_relay(&[0; 16]).await.unwrap();
                    })
                    .await
                    .expect("paired lane never consumed target data");
                    companion.reset();
                } else {
                    primary.reset();
                }
                let error = timeout(Duration::from_secs(1), waiting)
                    .await
                    .expect("reset left paired lane setup pending")
                    .unwrap()
                    .unwrap_err();
                assert_eq!(error.downcast_ref(), Some(&wssmux_smux::Error::Reset));
                assert_eq!(app.users.available_permits(), app.budget.users);
                assert!(pairs.0.lock().unwrap().is_empty());
            });
    }

    fn record(history: &History, bytes: u64, elapsed: Duration, paired: bool) {
        history.record_download(bytes, elapsed, paired, DownloadTiming::default());
    }

    #[test]
    fn upload_comparison_does_not_require_download_queue_samples() {
        let history = History::default();
        for _ in 0..3 {
            assert_eq!(history.prefer_pair(), None);
            history.record_upload(
                1 << 20,
                Duration::from_millis(500),
                true,
                Duration::ZERO,
                false,
            );
        }
        assert_eq!(history.prefer_pair(), Some(false));
        assert!(matches!(
            Arc::new(History::default()).fast_wan(Some(&history), &TcpPath::new(None)),
            FastWan::Probe(_)
        ));
        history.record_upload(
            1 << 20,
            Duration::from_millis(900),
            false,
            Duration::ZERO,
            false,
        );
        assert_eq!(history.prefer_pair(), Some(true));
    }

    #[test]
    fn balanced_downloads_do_not_force_periodic_solo_transfers() {
        let history = History::default();
        for _ in 0..96 {
            record(&history, 1 << 20, Duration::from_millis(500), true);
            assert_eq!(history.prefer_pair(), None);
        }
    }

    #[test]
    fn fast_wan_samples_both_lanes_and_ignores_shared_backlog() {
        let run = Cursor::RUN;
        for depths in [[2, 1], [1, 2], [2, 2], [1, 1]] {
            let h = Arc::new(History::default());
            for _ in 0..3 {
                assert!(matches!(
                    h.fast_wan(None, &TcpPath::new(None)),
                    FastWan::Pair
                ));
                let mut timing = DownloadTiming::default();
                for i in 0..8 {
                    let offset = (i * run) as u64;
                    timing.skew.sample_queue(offset, depths[i % 2] * run);
                    timing.skew.sample_queue(offset + 1, 2 * run);
                }
                h.record_download(512 * 1024, Duration::from_millis(500), true, timing);
            }
            let pair = matches!(h.fast_wan(None, &TcpPath::new(None)), FastWan::Pair);
            assert_eq!(pair, depths[0] == depths[1]);
        }
    }

    fn strong_pair(h: &History, path: &Arc<TcpPath>, companion: bool) {
        h.record_download(
            8 << 20,
            Duration::from_secs(2),
            true,
            DownloadTiming {
                read_wait: Duration::from_millis(1800),
                skew: QueueSkew(if companion { -60 } else { 60 }),
                primary: (!companion).then(|| Arc::downgrade(path)),
                companion: companion.then(|| Arc::downgrade(path)),
                ..Default::default()
            },
        );
    }

    #[test]
    fn upload_probe_ignores_an_unrelated_download_leader() {
        let download = Arc::new(History::default());
        let upload = History::default();
        let leader = TcpPath::new(None);
        strong_pair(&download, &leader, true);
        for _ in 0..3 {
            record(&download, 1, Duration::from_millis(1), true);
            upload.record_upload(
                1 << 20,
                Duration::from_millis(500),
                true,
                Duration::ZERO,
                false,
            );
        }
        assert_eq!(download.prefer_pair(), None);
        assert_eq!(upload.prefer_pair(), Some(false));
        assert!(download.lead.lock().unwrap().is_some());
        assert!(matches!(
            download.fast_wan(Some(&upload), &TcpPath::new(None)),
            FastWan::Probe(_)
        ));
    }

    #[test]
    fn upload_heavy_exchange_compares_both_directions() {
        let h = Arc::new(History::default());
        let up = History::default();
        let path = TcpPath::new(None);
        for _ in 0..3 {
            strong_pair(&h, &path, false);
            up.record_upload(
                32 << 20,
                Duration::from_secs(2),
                true,
                Duration::ZERO,
                false,
            );
        }
        assert!(matches!(h.fast_wan(Some(&up), &path), FastWan::Probe(_)));
        record(&h, 8 << 20, Duration::from_secs(1), false);
        up.record_upload(
            32 << 20,
            Duration::from_secs(4),
            false,
            Duration::ZERO,
            false,
        );
        assert!(matches!(h.fast_wan(Some(&up), &path), FastWan::Pair));
        assert!(h.solo_path(Some(&up)).is_none());
        up.record_upload(1, Duration::from_millis(1), false, Duration::ZERO, false);
        assert!(matches!(h.fast_wan(Some(&up), &path), FastWan::Solo));
    }

    #[test]
    fn unavailable_leader_defers_probe_without_consuming_it() {
        let h = Arc::new(History::default());
        let path = TcpPath::new(None);
        strong_pair(&h, &path, true);
        assert!(matches!(
            h.fast_wan(None, &TcpPath::new(None)),
            FastWan::Pair
        ));
        assert!(matches!(h.fast_wan(None, &path), FastWan::Probe(_)));
    }

    #[test]
    fn weak_refresh_releases_expired_lead() {
        let h = History::default();
        let path = TcpPath::new(None);
        strong_pair(&h, &path, false);
        record(&h, 8 << 20, Duration::from_secs(1), false);
        h.lead.lock().unwrap().as_mut().unwrap().observed -= Duration::from_secs(31);
        assert_eq!(h.prefer_pair(), Some(true));
        h.record_download(
            1 << 20,
            Duration::from_millis(500),
            true,
            DownloadTiming {
                skew: QueueSkew(3),
                ..Default::default()
            },
        );
        assert_eq!(h.prefer_pair(), Some(false));
    }

    #[test]
    fn companion_lead_selects_fast_path_and_rechecks_once_after_two_solos() {
        let h = History::default();
        let path = TcpPath::new(None);
        strong_pair(&h, &path, true);
        for _ in 0..2 {
            assert!(Arc::ptr_eq(&h.solo_path(None).unwrap(), &path));
            record(&h, 8 << 20, Duration::from_secs(1), false);
        }
        assert_eq!(h.prefer_pair(), Some(true));
        strong_pair(&h, &path, true);
        assert_eq!(h.prefer_pair(), Some(false));
        drop(path);
        assert_eq!(h.prefer_pair(), Some(true));
    }

    #[test]
    fn balanced_pair_only_reopens_histories_on_the_same_carrier() {
        let a = History::default();
        let b = History::default();
        let other = History::default();
        let path = TcpPath::new(None);
        let separate = TcpPath::new(None);
        strong_pair(&a, &path, false);
        strong_pair(&other, &separate, false);
        b.record_download(
            8 << 20,
            Duration::from_millis(500),
            true,
            DownloadTiming {
                primary: Some(Arc::downgrade(&path)),
                ..Default::default()
            },
        );
        assert_eq!(a.prefer_pair(), Some(true));
        assert_eq!(other.prefer_pair(), Some(false));
        other.lead.lock().unwrap().as_mut().unwrap().observed -= Duration::from_secs(31);
        assert_eq!(other.prefer_pair(), Some(true));
    }

    #[test]
    fn early_solo_requires_a_persistent_primary_lead_and_carrier_wait() {
        let elapsed = Duration::from_secs(1);
        for (runs, lead, read_ms, write_ms, early) in [
            (32, 12, 500, 250, true),
            (32, 11, 500, 250, false),
            (32, -15, 900, 0, false),
            (32, 15, 499, 0, false),
            (32, 15, 500, 251, false),
            (30, 14, 900, 0, false),
            (128, 12, 900, 0, false),
        ] {
            let h = Arc::new(History::default());
            let mut timing = DownloadTiming {
                read_wait: Duration::from_millis(read_ms),
                write_wait: Duration::from_millis(write_ms),
                ..Default::default()
            };
            for i in 0..runs {
                let deep = (i % 2 == 0) == (lead > 0) && i / 2 <= i32::abs(lead) as usize;
                timing.skew.sample_queue(
                    (i * Cursor::RUN) as u64,
                    if deep { 2 * Cursor::RUN } else { 0 },
                );
            }
            h.record_download((runs * Cursor::RUN) as u64, elapsed, true, timing);
            let trial = h.fast_wan(None, &TcpPath::new(None));
            assert_eq!(matches!(trial, FastWan::Probe(_)), early, "lead={lead}");
            assert!(matches!(
                h.fast_wan(None, &TcpPath::new(None)),
                FastWan::Pair
            ));
            if early {
                h.record_download(2 << 20, elapsed / 2, false, DownloadTiming::default());
                assert!(matches!(
                    h.fast_wan(None, &TcpPath::new(None)),
                    FastWan::Solo
                ));
                h.record_download(2 << 20, elapsed, true, DownloadTiming::default());
                assert!(matches!(
                    h.fast_wan(None, &TcpPath::new(None)),
                    FastWan::Pair
                ));
            }
        }
    }

    #[test]
    fn changing_lead_restarts_the_download_streak() {
        let h = History::default();
        for skew in [3, 3, -2, 3, -3, -3, -3] {
            assert_eq!(h.prefer_pair(), None);
            h.record_download(
                1 << 20,
                Duration::from_millis(500),
                true,
                DownloadTiming {
                    skew: QueueSkew(skew),
                    ..Default::default()
                },
            );
        }
        assert_eq!(h.prefer_pair(), Some(false));
        skewed_pair(&h);
        assert_eq!(h.prefer_pair(), None);
    }

    #[test]
    fn fast_wan_ignores_startup_and_partial_reads() {
        let mut timing = DownloadTiming::default();
        let run = Cursor::RUN;
        for offset in [0, run, 2 * run + 1, 2 * run + 2] {
            timing.skew.sample_queue(offset as u64, 2 * run);
            assert_eq!(timing.skew.0, 0);
        }
    }

    fn skewed_pair(h: &History) {
        h.record_download(
            1 << 20,
            Duration::from_millis(500),
            true,
            DownloadTiming {
                skew: QueueSkew(3),
                ..Default::default()
            },
        );
    }

    #[test]
    fn one_solo_probe_per_burst_and_retry_after_cancellation() {
        let h = Arc::new(History::default());
        for _ in 0..3 {
            skewed_pair(&h);
        }
        let FastWan::Probe(first) = h.fast_wan(None, &TcpPath::new(None)) else {
            panic!("expected a solo probe");
        };
        for _ in 0..3 {
            assert!(matches!(
                h.fast_wan(None, &TcpPath::new(None)),
                FastWan::Pair
            ));
        }
        drop(first);
        let retry = h.fast_wan(None, &TcpPath::new(None));
        assert!(matches!(retry, FastWan::Probe(_)));
        record(&h, 1 << 20, Duration::from_millis(100), false);
        drop(retry);
        for _ in 0..4 {
            assert!(matches!(
                h.fast_wan(None, &TcpPath::new(None)),
                FastWan::Solo
            ));
        }
    }

    #[test]
    fn collapsed_primary_rate_reopens_pair_on_next_request() {
        let history = History::default();
        for _ in 0..3 {
            skewed_pair(&history);
        }
        record(&history, 1 << 20, Duration::from_millis(30), false);
        assert_eq!(history.prefer_pair(), Some(false));
        record(&history, 1 << 20, Duration::from_millis(1100), false);
        assert_eq!(history.prefer_pair(), Some(true));
    }

    #[test]
    fn idle_pair_after_small_calls_respects_measured_solo_advantage() {
        let h = History::default();
        for _ in 0..3 {
            record(&h, 1, Duration::from_millis(1), true);
        }
        assert!(h.avoid_speculative_pair());
        assert!(h.allow_idle_pair());
        for _ in 0..3 {
            skewed_pair(&h);
        }
        record(&h, 1 << 20, Duration::from_millis(100), false);
        for _ in 0..3 {
            record(&h, 1, Duration::from_millis(1), false);
        }
        assert!(h.avoid_speculative_pair());
        assert!(!h.allow_idle_pair());
    }

    #[test]
    fn faster_pair_survives_a_marginal_solo_comparison() {
        let h = Arc::new(History::default());
        for _ in 0..3 {
            skewed_pair(&h);
        }
        record(&h, 1 << 20, Duration::from_millis(550), false);
        assert!(matches!(
            h.fast_wan(None, &TcpPath::new(None)),
            FastWan::Pair
        ));
    }

    #[test]
    fn fast_wan_compares_skewed_pairs_and_rechecks_after_recovery() {
        for (solo_ms, wanted) in [(100, 4), (1000, 32)] {
            let history = History::default();
            for _ in 0..3 {
                assert_eq!(history.prefer_pair(), None);
                skewed_pair(&history);
            }
            assert_eq!(history.prefer_pair(), Some(false));
            record(&history, 1 << 20, Duration::from_millis(solo_ms), false);
            let mut pairs = 0;
            for _ in 0..32 {
                let paired = history.prefer_pair().unwrap();
                pairs += usize::from(paired);
                record(&history, 2048, Duration::from_millis(1), false);
                assert_eq!(history.prefer_pair(), Some(paired));
                if paired {
                    skewed_pair(&history);
                } else {
                    record(&history, 1 << 20, Duration::from_millis(solo_ms), false);
                }
            }
            assert_eq!(pairs, wanted);
            record(&history, 1 << 20, Duration::from_millis(500), true);
            assert_eq!(history.prefer_pair(), None);
        }
    }

    #[test]
    fn first_trial_is_retried_only_after_a_failed_open() {
        let h = History::default();
        assert!(h.first_trial_pending());
        assert_eq!(
            h.open_first_trial(|| {
                assert!(!h.first_trial_pending());
                assert_eq!(
                    h.open_first_trial::<()>(|| panic!("another open owns the trial")),
                    None
                );
                None::<u8>
            }),
            None
        );
        assert!(h.first_trial_pending());
        assert_eq!(h.open_first_trial(|| Some(7)), Some(7));
        assert!(!h.first_trial_pending());
        assert_eq!(h.open_first_trial(|| Some(8)), None);
    }
    #[test]
    fn slow_signal_survives_other_completions_and_failed_opens() {
        let history = History::default();
        let record_slow = || {
            history.record_download(
                1 << 20,
                Duration::from_secs(9),
                false,
                DownloadTiming {
                    read_wait: Duration::from_secs(8),
                    carrier_congested: true,
                    ..DownloadTiming::default()
                },
            );
        };
        record_slow();
        record(&history, 1024, Duration::from_millis(5), false);
        assert!(history.slow_trial_pending());
        assert_eq!(history.open_slow_trial(|| None::<()>), None);
        assert!(history.slow_trial_pending());
        assert_eq!(history.open_slow_trial(|| Some(7)), Some(7));
        assert!(!history.slow_trial_pending());
        record_slow();
        record(&history, 1 << 20, Duration::from_secs(2), true);
        assert!(!history.slow_trial_pending());
        assert_eq!(history.open_slow_trial(|| Some(8)), None);
    }

    #[test]
    fn slow_download_needs_carrier_evidence_and_a_responsive_sink() {
        let history = History::default();
        for timing in [
            DownloadTiming {
                read_wait: Duration::from_secs(9),
                ..DownloadTiming::default()
            },
            DownloadTiming {
                read_wait: Duration::from_secs(6),
                write_wait: Duration::from_secs(3),
                carrier_congested: true,
                ..Default::default()
            },
        ] {
            history.record_download(1 << 20, Duration::from_secs(10), false, timing);
            assert!(!history.slow_trial_pending());
        }
    }

    #[test]
    fn slow_upload_needs_blocked_carrier_writes_and_send_congestion() {
        for (write_wait, congested) in [
            (Duration::ZERO, false),
            (Duration::from_secs(1), true),
            (Duration::from_secs(8), false),
        ] {
            let history = History::default();
            for _ in 0..3 {
                history.record_upload(
                    2 << 20,
                    Duration::from_secs(10),
                    false,
                    write_wait,
                    congested,
                );
                assert!(!history.slow_trial_pending());
            }
            assert!(!history.expects_bulk(false));
        }

        let history = History::default();
        history.record_upload(
            1 << 20,
            Duration::from_secs(10),
            false,
            Duration::from_secs(8),
            true,
        );
        assert!(history.slow_trial_pending());
        assert_eq!(history.open_slow_trial(|| Some(())), Some(()));
        assert!(!history.slow_trial_pending());
    }

    #[test]
    fn fast_bulk_uploads_still_qualify_for_the_regular_trial() {
        let history = History::default();
        for _ in 0..3 {
            assert!(!history.expects_bulk(false));
            history.record_upload(
                2 << 20,
                Duration::from_secs(1),
                false,
                Duration::ZERO,
                false,
            );
        }
        assert!(history.expects_bulk(false));
    }
    #[test]
    fn mixed_source_and_stale_route_hints_are_isolated() {
        let mut cache = Histories::default();
        let now = Instant::now();
        let ip = [10, 0, 0, 1].into();
        let first = cache.for_route(ip, 1, now);
        for n in [128, 1 << 20, 64, 1 << 20] {
            record(&first, n, Duration::from_secs(1), false);
        }
        assert!(!first.avoid_speculative_pair());
        record(&first, 1 << 20, Duration::from_secs(1), false);
        record(&first, 128, Duration::from_secs(1), false);
        assert!(!first.avoid_speculative_pair());
        record(&first, 64, Duration::from_secs(1), false);
        assert!(first.avoid_speculative_pair());
        let second = cache.for_route(ip, 2, now);
        assert!(!second.avoid_speculative_pair());
        first.note_progress(0, 32769);
        assert!(!first.avoid_speculative_pair());
        assert!(!Arc::ptr_eq(&first, &second));
        let third = cache.for_route(ip, 2, now + Duration::from_secs(300));
        assert!(!Arc::ptr_eq(&second, &third));
        for _ in 0..3 {
            record(&first, 1 << 20, Duration::from_secs(1), false);
        }
        assert!(!first.avoid_speculative_pair());
    }

    #[test]
    fn isolate_sources_and_bound_history() {
        let mut cache = Histories::default();
        let first = cache.get([10, 0, 0, 1].into());
        for _ in 0..3 {
            record(&first, 2 << 20, Duration::from_secs(1), false);
        }
        assert!(!cache.get([10, 0, 0, 2].into()).expects_bulk(false));
        assert!(cache.get([10, 0, 0, 1].into()).expects_bulk(false));
        for i in 0..=255 {
            cache.get([10, 0, 1, i].into());
        }
        assert_eq!(cache.0.len(), 256);
        assert!(!Arc::ptr_eq(&first, &cache.get([10, 0, 0, 1].into())));
    }
    #[test]
    fn recent_source_hits_preserve_recency_and_eviction_order() {
        let mut cache = Histories::default();
        let oldest = cache.get([10, 0, 0, 0].into());
        let next = cache.get([10, 0, 0, 1].into());
        for i in 2..=255 {
            cache.get([10, 0, 0, i].into());
        }
        let recent = cache.get([10, 0, 0, 0].into());
        assert!(Arc::ptr_eq(&oldest, &recent));
        for _ in 0..8 {
            assert!(Arc::ptr_eq(&recent, &cache.get([10, 0, 0, 0].into())));
        }
        cache.get([10, 0, 1, 0].into());
        assert_eq!(cache.0.len(), 256);
        assert!(Arc::ptr_eq(&oldest, &cache.get([10, 0, 0, 0].into())));
        assert!(!Arc::ptr_eq(&next, &cache.get([10, 0, 0, 1].into())));
    }

    #[test]
    fn submillisecond_remainder_matters_at_upload_threshold() {
        assert!(!below_trial_rate(2 << 20, Duration::from_secs(2)));
        assert!(below_trial_rate(2 << 20, Duration::from_micros(2_000_500)));
    }

    #[test]
    fn measured_gain_below_one_quarter_keeps_sparse_trials() {
        let history = History::default();
        for _ in 0..3 {
            record(&history, 2 << 20, Duration::from_secs(1), false);
        }
        record(&history, 2 << 20, Duration::from_micros(800_500), true);
        assert_eq!((0..8).filter(|_| history.expects_bulk(false)).count(), 1);
    }

    #[test]
    fn require_streak_and_rate_gain_before_frequent_pairing() {
        let history = History::default();
        for _ in 0..3 {
            assert!(!history.expects_bulk(false));
            record(&history, 2 << 20, Duration::from_secs(1), false);
        }
        assert_eq!((0..8).filter(|_| history.expects_bulk(false)).count(), 1);
        record(&history, 2 << 20, Duration::from_millis(500), true);
        assert_eq!((0..8).filter(|_| history.expects_bulk(false)).count(), 4);
        record(&history, 1 << 20, Duration::from_secs(2), false);
        assert!(!history.expects_bulk(false));
    }

    #[test]
    fn wan_pairs_measurable_shorter_downloads_after_a_gain() {
        let history = History::default();
        for _ in 0..3 {
            record(&history, 512 << 10, Duration::from_secs(2), false);
        }
        assert!(!history.expects_bulk(false));
        assert_eq!((0..8).filter(|_| history.expects_bulk(true)).count(), 1);
        record(&history, 512 << 10, Duration::from_secs(1), true);
        assert_eq!((0..8).filter(|_| history.expects_bulk(true)).count(), 7);
        // A short transfer breaks the WAN streak as well.
        record(&history, 1024, Duration::from_millis(500), false);
        assert!(!history.expects_bulk(true));
        for _ in 0..3 {
            record(&history, 512 << 10, Duration::from_secs(4), true);
        }
        assert_eq!((0..8).filter(|_| history.expects_bulk(true)).count(), 1);
    }

    #[test]
    fn slow_pairs_get_only_probe_traffic() {
        let history = History::default();
        for _ in 0..2 {
            record(&history, 2 << 20, Duration::from_secs(1), false);
        }
        record(&history, 2 << 20, Duration::from_secs(2), true);
        assert_eq!((0..16).filter(|_| history.expects_bulk(false)).count(), 2);
        record(&history, 200, Duration::from_secs(1), false);
        assert!(!history.expects_bulk(false));
    }
}

#[test]
fn small_calls_suppress_only_speculative_trials() {
    let h = History::default();
    for _ in 0..3 {
        h.record_download(
            128,
            Duration::from_millis(95),
            false,
            DownloadTiming::default(),
        );
    }
    assert!(h.repeated_short());
    h.note_progress(0, 32768);
    assert!(h.repeated_short());
    h.note_progress(32768, 32769);
    assert!(!h.repeated_short());
    assert!(!h.expects_bulk(true));
    for _ in 0..3 {
        h.record_download(
            128,
            Duration::from_millis(95),
            false,
            DownloadTiming::default(),
        );
    }
    h.note_progress(65536, 131072);
    assert!(h.repeated_short());
    h.record_download(
        512 << 10,
        Duration::from_secs(1),
        false,
        DownloadTiming::default(),
    );
    assert!(!h.repeated_short());
}
