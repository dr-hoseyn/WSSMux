#[cfg(any(target_os = "linux", test))]
pub(crate) mod feedback;
use super::*;
use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use tokio::{sync::Notify, time::Instant};

struct Epoch {
    agreed: Option<ws::Capacity>,
    assigned: AtomicUsize,
    growth_target: Option<usize>,
    generation: Arc<Generation>,
    ask: mpsc::Sender<Arc<CarrierRequest>>,
    capacity: Arc<Semaphore>,
}
struct Carrier {
    path: Arc<TcpPath>,
    downloads: AtomicUsize,
    paired_lanes: AtomicUsize,
    stripe: bool,
    stripe_upload: bool,
    session: Arc<Session>,
    epoch: Arc<Epoch>,
    assigned: AtomicUsize,
    idle: Notify,
    exhausted: Notify,
}
impl Carrier {
    fn ready_for(&self, epoch: &Arc<Epoch>) -> bool {
        Arc::ptr_eq(&self.epoch, epoch) && !self.session.recovering() && !self.session.is_closed()
    }

    fn ready_to_stripe(&self) -> bool {
        self.stripe
            && !self.session.deprioritized()
            && self.session.queue_delay_band() == 0
            && self.path.penalty.load(Relaxed) == 0
    }

    fn compatible_stripe_partner(&self, other: &Self) -> bool {
        compatible_rates(
            self.session.recent_receive_rate(),
            other.session.recent_receive_rate(),
        ) && (!(self.stripe_upload && other.stripe_upload)
            || compatible_rates(
                self.session.recent_send_rate(),
                other.session.recent_send_rate(),
            ))
    }

    async fn wait_idle(&self) {
        loop {
            let changed = self.idle.notified();
            if self.assigned.load(Relaxed) == 0 {
                break;
            }
            changed.await;
        }
    }

    async fn retire_after_exhaustion(&self) {
        self.exhausted.notified().await;
        self.wait_idle().await;
        self.session.evict();
    }
}

// Only idle-capable peers advertise a floor. A live assignment includes
// opening, half-closed and completely silent users.
struct Entry {
    link: Arc<Carrier>,
    floor: Option<usize>,
    can_expand: bool,
    slow_setup: bool,
    slow_samples: u8,
    idle_since: Option<Instant>,
}

pub(super) struct CarrierRequest {
    due: Instant,
    queued: bool,
    // Only one of dispatch, admission or queue withdrawal can claim a request.
    pending: AtomicBool,
}

impl CarrierRequest {
    pub(super) fn new(due: Instant, queued: bool) -> Arc<Self> {
        Arc::new(Self {
            due,
            queued,
            pending: AtomicBool::new(true),
        })
    }

    fn claim(&self) -> bool {
        self.pending.swap(false, Relaxed)
    }

    pub(super) fn dispatch(&self, now: Instant) -> bool {
        now < self.due && self.claim()
    }
}

// Requests are per control generation. One new carrier can serve many
// waiters. Expire unanswered requests before the route deadline.
#[derive(Default)]
struct Demand {
    outstanding: VecDeque<Arc<CarrierRequest>>,
    syncing: Vec<(Instant, Weak<Session>)>,
}

impl Demand {
    fn arrived(&mut self, session: &Arc<Session>) {
        // Admission holds a capacity permit, but the new socket cannot
        // serve waiters until the first offset exchange completes.
        if let Some(request) = self.outstanding.pop_front() {
            // A new link can arrive independently while control is reconnecting.
            request.claim();
            if session.recovering() {
                self.syncing.push((request.due, Arc::downgrade(session)));
            }
        }
    }

    // Measure the shared wait from the original one-second request lease.
    fn wait_until(&self, now: Instant, route: Instant) -> Option<Instant> {
        let until = self.outstanding.front()?.due - Duration::from_millis(750);
        Some(until.min(now + route.saturating_duration_since(now) / 2))
    }
    fn request(&mut self, now: Instant, waiting: usize, per: usize, epoch: &Epoch) {
        self.enqueue(now, waiting, per, epoch, false);
    }

    // Queue growth and shrinkage must use the same live leases.
    fn remaining_need(&mut self, now: Instant, waiting: usize, per: usize) -> usize {
        while self.outstanding.front().is_some_and(|r| r.due <= now) {
            self.outstanding.pop_front();
        }
        self.syncing.retain(|(due, session)| {
            *due > now
                && session
                    .upgrade()
                    .is_some_and(|s| s.recovering() && !s.is_closed())
        });
        waiting.div_ceil(per).saturating_sub(self.syncing.len())
    }

    fn trim_waiters(&mut self, now: Instant, waiting: usize, per: usize) {
        if self.outstanding.is_empty() {
            return;
        }
        let needed = self.remaining_need(now, waiting, per);
        if self.outstanding.len() <= needed {
            return;
        }
        let mut kept = 0;
        self.outstanding.retain(|request| {
            if kept >= needed && request.queued && request.claim() {
                return false;
            }
            kept += 1;
            true
        });
    }

    fn enqueue(&mut self, now: Instant, waiting: usize, per: usize, epoch: &Epoch, queued: bool) {
        let needed = self
            .remaining_need(now, waiting, per)
            .min(epoch.capacity.available_permits());
        let due = now + Duration::from_secs(1);
        if self.outstanding.len() < needed {
            let request = CarrierRequest::new(due, queued);
            if epoch.ask.try_send(request.clone()).is_ok() {
                self.outstanding.push_back(request);
            }
        }
    }
}

struct Waiting<'a> {
    pool: &'a Pool,
    local: &'a AtomicUsize,
    ticket: u64,
    per: usize,
    turn: Arc<Notify>,
    cold: Option<Instant>,
    queued: bool,
}

impl Waiting<'_> {
    fn leave(&mut self, mut state: std::sync::MutexGuard<'_, State>) {
        self.queued = false;
        let next = if let Some(head) = state.waiters.first_entry()
            && *head.key() == self.ticket
        {
            head.remove();
            state
                .waiters
                .first_key_value()
                .map(|(_, turn)| turn.notify.clone())
        } else {
            state.waiters.remove(&self.ticket);
            None
        };
        let remaining = state.waiters.len();
        state
            .demand
            .trim_waiters(Instant::now(), remaining, self.per);
        self.pool.waiting.fetch_sub(1, Relaxed);
        self.local.fetch_sub(1, Relaxed);
        let burst = state
            .cold
            .as_mut()
            .filter(|burst| Some(burst.started) == self.cold);
        let wake_head = burst.is_some();
        if let Some(burst) = burst {
            burst.remaining += 1;
        }
        drop(state);
        if wake_head {
            // A cancelled follower can make the head eligible for the original carrier.
            self.pool.changed.notify_waiters();
        }
        if let Some(next) = next {
            next.notify_one();
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.queued {
            self.leave(self.pool.state.lock().unwrap());
        }
    }
}

type ControlReplacement = (ws::Socket, Option<std::net::SocketAddr>);

async fn wait_for_control(
    replacements: &mut mpsc::Receiver<ControlReplacement>,
    disconnected: Instant,
) -> std::io::Result<Option<ControlReplacement>> {
    within_deadline(disconnected + Duration::from_secs(4), replacements.recv()).await
}

const COLD_BURST_WIDTH: usize = 4;
const COLD_BURST_JOIN: Duration = Duration::from_millis(20);
const COLD_BURST_WAIT: Duration = Duration::from_secs(4);

struct ColdBurst {
    started: Instant,
    remaining: usize,
    original: Weak<Carrier>,
}

impl ColdBurst {
    fn can_join(&self, arrived: Instant) -> bool {
        self.remaining > 0 && arrived < self.started + COLD_BURST_JOIN
    }
}

struct WaitTurn {
    notify: Arc<Notify>,
    cold: Option<Instant>,
}

#[derive(Clone, Copy)]
enum Placement {
    Interactive,
    Ordinary,
    ColdBurst { deadline: Instant, joining: bool },
    BypassBurst,
}

#[derive(Clone, Copy)]
enum LaneChoice<'a> {
    Interactive { plain_wan: bool },
    Any,
    Spread(usize),
    Original(&'a Carrier),
    Spare { original: &'a Carrier, idle: bool },
}

impl LaneChoice<'_> {
    fn allows(self, link: &Carrier, assigned: usize) -> bool {
        match self {
            Self::Any | Self::Spread(_) | Self::Interactive { .. } => true,
            Self::Original(original) => std::ptr::eq(original, link),
            Self::Spare { original, idle } => {
                !std::ptr::eq(original, link) && (!idle || assigned == 0)
            }
        }
    }
}

#[derive(Default)]
struct State {
    current: Option<Arc<Epoch>>,
    entries: Vec<Entry>,
    demand: Demand,
    warm_retry: Option<Instant>,
    turn: usize,
    serial_turn: usize,
    recovery: Option<(ws::Ticket, mpsc::Sender<ControlReplacement>)>,
    waiters: BTreeMap<u64, WaitTurn>,
    cold: Option<ColdBurst>,
}
// Keep the incumbent until the new upgrade succeeds. A cancelled upgrade
// only releases the pending reservation, even if the old peer wakes up.
#[derive(Default)]
struct Control {
    owner: Mutex<Option<Owner>>,
    pending: tokio::sync::Mutex<()>,
}
struct Owner {
    id: Arc<()>,
    heard: Instant,
    quiet: Duration,
}
struct ControlLease<'a>(&'a Control, Arc<()>);
impl Control {
    fn reserve(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        let guard = self.pending.try_lock().ok()?;
        if self
            .owner
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(Owner::active)
        {
            return None;
        }
        Some(guard)
    }
    fn activate<'a>(
        &'a self,
        _guard: tokio::sync::MutexGuard<'a, ()>,
        fast: bool,
    ) -> Option<ControlLease<'a>> {
        // Recheck after the asynchronous upgrade before replacing a live peer.
        let mut current = self.owner.lock().unwrap();
        if current.as_ref().is_some_and(Owner::active) {
            return None;
        }
        let id = Arc::new(());
        *current = Some(Owner {
            id: id.clone(),
            heard: Instant::now(),
            quiet: Duration::from_millis(if fast { 4500 } else { 15000 }),
        });
        Some(ControlLease(self, id))
    }
}
impl Owner {
    fn active(&self) -> bool {
        self.heard.elapsed() < self.quiet
    }
}
impl ControlLease<'_> {
    fn heard(&self) {
        if let Some(owner) = self.0.owner.lock().unwrap().as_mut()
            && Arc::ptr_eq(&owner.id, &self.1)
        {
            owner.heard = Instant::now();
        }
    }
}
impl Drop for ControlLease<'_> {
    fn drop(&mut self) {
        let mut current = self.0.owner.lock().unwrap();
        if current
            .as_ref()
            .is_some_and(|o| Arc::ptr_eq(&o.id, &self.1))
        {
            *current = None;
        }
    }
}

// Sources that proved the token recently. A crowd of unverified dialers must
// not lock them out of the handshake slots.
#[derive(Default)]
struct Verified(Mutex<VecDeque<Ip>>);
impl Verified {
    fn contains(&self, ip: Ip) -> bool {
        self.0.lock().unwrap().contains(&ip.to_canonical())
    }
    fn remember(&self, ip: Ip) {
        let ip = ip.to_canonical();
        let mut list = self.0.lock().unwrap();
        if list.back() == Some(&ip) {
            return;
        }
        list.retain(|known| *known != ip);
        if list.len() == 64 {
            list.pop_front();
        }
        list.push_back(ip);
    }
}
// One IPv6 host usually controls a whole /64.
fn source(ip: Ip) -> Ip {
    match ip.to_canonical() {
        Ip::V6(v6) => std::net::Ipv6Addr::from(u128::from(v6) >> 64 << 64).into(),
        v4 => v4,
    }
}

#[derive(Default)]
struct Pool {
    route_epoch: std::sync::atomic::AtomicU64,
    plain_wan: bool,
    control: Control,
    verified: Verified,
    load_aware: bool,
    adaptive_scheduler: bool,
    lossy_wan: bool,
    wan_cold_burst: bool,
    state: Mutex<State>,
    changed: Arc<Notify>,
    waiting: AtomicUsize,
    paired: AtomicUsize,
    // Client permits remain occupied while older control generations drain.
    live_lanes: Arc<AtomicUsize>,
}
struct Assignment<'a> {
    pool: &'a Pool,
    paired_primary: Option<Arc<Carrier>>,
    link: Arc<Carrier>,
}
impl Assignment<'_> {
    fn check_open(&self, result: &wssmux_smux::Result<Stream>) {
        if matches!(result, Err(wssmux_smux::Error::Exhausted)) {
            // IDs cannot be reused. Withdraw before the caller retries, but
            // keep the carrier alive for every already assigned relay.
            self.pool
                .state
                .lock()
                .unwrap()
                .entries
                .retain(|entry| !Arc::ptr_eq(&entry.link, &self.link));
            self.link.exhausted.notify_one();
            self.pool.changed.notify_waiters();
        }
    }
}

impl Drop for Assignment<'_> {
    fn drop(&mut self) {
        if let Some(primary) = &self.paired_primary {
            primary.paired_lanes.fetch_sub(1, Relaxed);
            self.link.paired_lanes.fetch_sub(1, Relaxed);
            self.pool.paired.fetch_sub(1, Relaxed);
        }
        self.pool.live_lanes.fetch_sub(1, Relaxed);
        self.link.epoch.assigned.fetch_sub(1, Relaxed);
        if self.link.assigned.fetch_sub(1, Relaxed) == 1 {
            self.link.idle.notify_one();
        }
        // Only the FIFO head waits on changes to carrier capacity.
        self.pool.changed.notify_waiters();
    }
}
#[derive(Debug)]
pub(super) enum Refusal {
    Capacity,
    Expired,
    Queue(&'static str),
}

impl Refusal {
    pub(super) fn reason(&self) -> &'static str {
        match self {
            Self::Capacity => "capacity",
            Self::Expired => "timeout",
            Self::Queue(reason) => reason,
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(self.reason())
    }
}

impl std::error::Error for Refusal {}

// Start another carrier ahead of hard saturation. Bound speculative demand
// even when handshakes are slow or the peer has a lower ceiling.
fn spare_count(users: usize, carriers: usize, target: usize) -> usize {
    users.div_ceil(target).saturating_sub(carriers).min(4)
}

fn growth_request(users: usize, target: usize, recovering: impl Iterator<Item = bool>) -> usize {
    let needed = users.div_ceil(target);
    let mut ready = 0usize;
    let mut healthy = 0usize;
    for stalled in recovering {
        ready += 1;
        healthy += usize::from(!stalled);
        // Even if all remaining links are recovering, the effective
        // count cannot fall below either of these lower bounds.
        if healthy >= needed || ready.div_ceil(2) >= needed {
            return 0;
        }
    }
    if ready == 0 {
        return 0;
    }
    spare_count(users, healthy.max(ready.div_ceil(2)), target)
}

#[cfg(feature = "scheduler-profile")]
pub(super) mod scheduler_profile {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    pub enum Path {
        Exact,
        Probe,
        Fallback,
    }
    static SAMPLES: [(AtomicU64, AtomicU64); 3] =
        [const { (AtomicU64::new(0), AtomicU64::new(0)) }; 3];

    pub fn record(path: Path, start: Instant) {
        let nanos = start.elapsed().as_nanos() as u64;
        let (calls, elapsed) = &SAMPLES[path as usize];
        elapsed.fetch_add(nanos, Relaxed);
        calls.fetch_add(1, Relaxed);
    }

    pub fn snapshot() -> serde_json::Value {
        let read = |path: Path| {
            let (calls, elapsed) = &SAMPLES[path as usize];
            [calls.load(Relaxed), elapsed.load(Relaxed)]
        };
        serde_json::json!({
            "exact": read(Path::Exact), "probe": read(Path::Probe), "fallback": read(Path::Fallback)
        })
    }
}

const SLOW_IDLE_RETRY: Duration = Duration::from_secs(15);

// Keep the cost bounded even if every carrier has long-lived downloads.
fn slow_samples(previous: u8, busy: bool, rate: u32, best: u32) -> u8 {
    if busy && best >= 65536 && rate < best / 4 {
        (previous + 1).min(3)
    } else {
        0
    }
}

#[test]
fn slow_requires_sustained_demand_and_a_faster_peer() {
    let mut samples = 0;
    for n in 1..=3 {
        samples = slow_samples(samples, true, 10000, 100000);
        assert_eq!(samples, n);
    }
    assert_eq!(slow_samples(samples, false, 0, 100000), 0);
    assert_eq!(slow_samples(samples, true, 10000, 20000), 0);
    assert_eq!(slow_samples(samples, true, 30000, 100000), 0);
}

fn bulk_cost(count: usize) -> usize {
    4 * count.min(3)
}

#[test]
fn active_downloads_add_bounded_pressure() {
    assert_eq!(bulk_cost(0), 0);
    assert_eq!(bulk_cost(1), 4);
    assert!(bulk_cost(2) > bulk_cost(1));
    assert_eq!(bulk_cost(usize::MAX), 12);
}

// Equal-sized runs cannot outrun the faster lane alone at a 2:1
// imbalance. Treat idle and sub-sample rates as unknown.
fn compatible_rates(a: u32, b: u32) -> bool {
    a.min(b) < 65536 || u64::from(a.max(b)) < 2 * u64::from(a.min(b))
}

#[test]
fn stripe_rejects_lopsided_samples_in_either_order() {
    assert!(compatible_rates(0, 900000));
    assert!(compatible_rates(70000, 139999));
    assert!(!compatible_rates(70000, 140000));
    assert!(!compatible_rates(300000, 70000));
    assert!(compatible_rates(u32::MAX, u32::MAX));
}

// Only adaptive pools with concurrent work may warm beyond eight.
// A burst of paired transfers can consume two spares in one admission.
fn adaptive_spares(active: usize) -> usize {
    if active >= 16 { 4 } else { 2 }
}

fn spread_limit(adaptive: bool, active: usize) -> usize {
    if adaptive {
        active.saturating_add(adaptive_spares(active)).clamp(8, 32)
    } else {
        8
    }
}

// Only a live queue is evidence that a short request will wait behind bulk.
fn interactive_pressure(plain: bool, assigned: usize, bulk: usize, queue: u64) -> u64 {
    if !plain || assigned == 0 {
        return 0;
    }
    // A second bulk stream costs more than an extra idle-lane RTT band.
    // A live download with queued data can block a short request for
    // multiple records. Keep clean, occupied lanes available as fallbacks.
    let queued_bulk = bulk != 0 && queue != 0;
    48 * bulk.min(2) as u64 + 6 * queue.min(8) + 32 * u64::from(queued_bulk)
}

// Count a path as impaired only with recent transport feedback. Never grow
// just because an idle pool has a stale RTT sample.
fn extra_spares(active: usize, impaired: usize) -> usize {
    if active < 4 { 0 } else { impaired.min(2) }
}

// Only add a speculative second lane while the transfer is alone,
// or competing with one light request. Never revoke an existing pair.
fn allow_extra_lane(occupied: usize, paired: usize, pressure: bool) -> bool {
    // A companion consumes a permit but is not a second user. Two
    // simultaneous opens can both look like bulk before the prelude.
    // Larger TLS pools check headroom separately for a third pair.
    match (occupied, paired) {
        (1, 0) => true,
        (2, 0) | (3, 1) => !pressure,
        _ => false,
    }
}

#[test]
fn lone_transfer_keeps_its_pair_but_a_burst_stops_growing() {
    assert!(allow_extra_lane(1, 0, true));
    assert!(allow_extra_lane(2, 0, false));
    assert!(!allow_extra_lane(2, 0, true));
    assert!(!allow_extra_lane(2, 1, false));
    assert!(!allow_extra_lane(3, 0, false));
    assert!(allow_extra_lane(3, 1, false));
    assert!(!allow_extra_lane(3, 1, true));
    assert!(!allow_extra_lane(4, 1, false));
    assert!(!allow_extra_lane(5, 2, false));
    assert!(!allow_extra_lane(32, 3, false));
}

// A striped receiver expects alternating 64 KiB runs. Prefer another
// compatible partner when one lane would regularly wait for its peer.
// Idle or very small samples cannot establish a capacity mismatch.
fn partner_delay(primary: u32, other: u32) -> u64 {
    if other < 65536 || primary <= other {
        return 0;
    }
    (u64::from(primary - other) * 4 / u64::from(other)).min(3)
}

#[test]
fn partner_delay_ignores_unknown_and_faster_lanes() {
    assert_eq!(partner_delay(0, 0), 0);
    assert_eq!(partner_delay(500000, 60000), 0);
    assert_eq!(partner_delay(100000, 120000), 0);
    assert_eq!(partner_delay(150000, 100000), 2);
    assert_eq!(partner_delay(u32::MAX, 65536), 3);
}

fn weak_pair(risk: u64, peer: u8, slow: u8) -> bool {
    risk >= 12 || (risk >= 4 && (peer >= 4 || slow > 0))
}

#[test]
fn avoid_pairing_on_combined_pressure_only() {
    assert!(!weak_pair(0, 16, 8));
    assert!(!weak_pair(8, 0, 0));
    assert!(weak_pair(8, 4, 0));
    assert!(weak_pair(4, 0, 4));
    assert!(weak_pair(12, 0, 0));
}

fn stripe_risk(rtt: u32, other: u32, retrans: u8, loss: u8) -> u64 {
    let skew = if rtt == 0 || other == 0 {
        0
    } else {
        rtt.abs_diff(other).saturating_sub(20000)
    };
    u64::from((skew / 10000).min(12)) + 8 * u64::from(retrans != 0) + 4 * u64::from(loss >= 2)
}

#[test]
fn plain_wan_pressure_and_pairing_are_bounded() {
    assert_eq!(interactive_pressure(false, 1, 1, 4), 0);
    assert_eq!(interactive_pressure(true, 0, 1, 4), 0);
    assert_eq!(interactive_pressure(true, 1, 1, 0), 48);
    assert_eq!(interactive_pressure(true, 1, 0, 1), 6);
    assert_eq!(interactive_pressure(true, 1, 1, 1), 86);
    assert!(interactive_pressure(true, 1, 1, 4) > interactive_pressure(true, 1, 0, 0));
    assert_eq!(extra_spares(1, 10), 0);
    assert_eq!(extra_spares(8, 0), 0);
    assert_eq!(extra_spares(8, 9), 2);
    assert_eq!(stripe_risk(0, 200000, 0, 0), 0);
    assert_eq!(stripe_risk(90000, 100000, 0, 0), 0);
    assert!(stripe_risk(90000, 200000, 0, 0) > 0);
    assert!(stripe_risk(90000, 100000, 1, 2) > 0);
}

type PlacementRank = (bool, u64, usize, usize);

fn best_exact(ranks: impl Iterator<Item = (PlacementRank, usize)>) -> Option<usize> {
    let mut best = None;
    for (key, index) in ranks {
        // The first perfect candidate wins, including in rotated scan order.
        if key == (false, 0, 0, 0) {
            return Some(index);
        }
        if best.is_none_or(|old| (key, index) < old) {
            best = Some((key, index));
        }
    }
    best.map(|(_, index)| index)
}

// Shift one slot per sequential user so equal healthy pairs share a
// warm lane. Leave the last two slots for interactive traffic on ties.
fn stripe_start(entries: &[Entry], turn: usize) -> usize {
    if entries.len() < 12 || !entries[0].link.stripe {
        return 0;
    }
    let first = &entries[0];
    let rtt = first.link.path.rtt_us.load(Relaxed);
    if (rtt == 0 && !first.slow_setup) || (rtt != 0 && rtt < 80_000) {
        return 0;
    }
    turn.saturating_sub(1) % (entries.len() - 2)
}

// Small pools benefit from an exact choice. In larger pools rotate four
// probes so every entry gets sampled. Fall back before waiting or growing.
fn candidate(
    entries: &[Entry],
    epoch: &Arc<Epoch>,
    per: usize,
    turn: usize,
    lanes: LaneChoice<'_>,
    adaptive: bool,
) -> Option<usize> {
    #[cfg(feature = "scheduler-profile")]
    let started = std::time::Instant::now();
    let interactive = matches!(lanes, LaneChoice::Interactive { .. });
    let quick = matches!(lanes, LaneChoice::Interactive { plain_wan: true });
    let rank = |i: usize| {
        let link = &entries[i].link;
        let assigned = link.assigned.load(Relaxed);
        (link.ready_for(epoch) && assigned < per && lanes.allows(link, assigned)).then(|| {
            let bulk = link.downloads.load(Relaxed);
            let queue = link.session.queue_delay_band();
            // A healthy idle carrier has no bulk queue, even when its last
            // sender report still reflects a previous transfer.
            let delay = if !adaptive {
                queue
            } else if assigned == 0 {
                // No stream is waiting behind a stale queue sample. Keep the
                // health check and use recent pressure only to break idle ties.
                0
            } else {
                queue.saturating_add(link.path.adaptive_delay.load(Relaxed))
            };
            let isolation = if adaptive {
                (bulk.min(2) as u64) * 6 + u64::from(assigned != 0)
            } else {
                0
            };
            // On equally healthy busy paths, sharing half a striped transfer
            // costs less than queuing behind a full single-path download.
            let half_load = adaptive
                && !interactive
                && assigned == 1
                && entries.len() >= 12
                && link.paired_lanes.load(Relaxed) != 0;
            (
                entries[i].slow_samples >= 3
                    || link.session.deprioritized()
                    || link.path.impaired(),
                delay
                    .saturating_add(isolation)
                    .saturating_add(if interactive {
                        let rtt = link.path.rtt_us.load(Relaxed);
                        u64::from(if rtt == 0 { 32 } else { (rtt / 4000).min(60) })
                            + 32 * u64::from(link.path.recent_retrans.load(Relaxed) > 0)
                            + 16 * u64::from(link.path.loss_pressure.load(Relaxed))
                            + 32 * u64::from(assigned != 0)
                            + interactive_pressure(quick, assigned, bulk, queue)
                            + if quick {
                                6 * u64::from(link.path.slow_reply_ticks.load(Relaxed))
                                    + 2 * u64::from(link.path.peer_penalty.load(Relaxed).min(8))
                            } else {
                                0
                            }
                            + link.path.adaptive_delay.load(Relaxed).min(8) * 2
                    } else {
                        0
                    }),
                // Prefer a quiet connection even when its assignment count
                // is slightly higher. Cap the penalty for long-lived streams.
                // Use half units so an idle path still beats a shared one.
                (assigned
                    + bulk_cost(bulk)
                    + if adaptive && assigned == 0 {
                        usize::from(
                            link.path.adaptive_delay.load(Relaxed) != 0
                                || link.path.loss_pressure.load(Relaxed) >= 2
                                || (link.stripe && link.path.penalty.load(Relaxed) != 0),
                        )
                    } else {
                        link.path.penalty.load(Relaxed)
                    })
                .saturating_mul(2)
                    - usize::from(half_load),
                link.session.backlog_band(),
            )
        })
    };
    // At low occupancy an exact tie-break reuses a compact working set.
    // Rotating idle winners warms buffers on otherwise unused sessions.
    // Only striped pools can spend the last spare on speculative lanes.
    let reserve_last = adaptive
        && !interactive
        && entries.len() >= 12
        && entries.last().is_some_and(|e| e.link.stripe);
    let probe = entries.len() >= 32 && epoch.assigned.load(Relaxed) >= entries.len();
    if probe {
        // The bounded scan must respect the same interactive reserve as
        // the exact scan. Fall through if no healthy bulk lane is eligible.
        let n = entries.len() - usize::from(reserve_last);
        let a = turn % n;
        let b = (a + 1 + (n / 2 + turn / n) % (n - 1)) % n;
        let offset = n / 4;
        let probes = [a, b, (a + offset) % n, (b + offset) % n];
        if let Some(((false, 0, _, 0), i)) = probes
            .into_iter()
            .filter_map(|i| rank(i).map(|key| (key, i)))
            .min()
        {
            #[cfg(feature = "scheduler-profile")]
            scheduler_profile::record(scheduler_profile::Path::Probe, started);
            return Some(i);
        }
    }
    // Give repeated short calls first choice of the last two warm slots.
    // Bulk traffic may still use them when no other healthy idle path exists.
    let split = if adaptive && entries.len() >= 12 {
        entries.len() - 2
    } else {
        entries.len()
    };
    let start = if let LaneChoice::Spread(serial) = lanes {
        stripe_start(entries, serial)
    } else {
        0
    };
    let order = (start..entries.len()).chain(0..start);
    let selected = best_exact(order.filter_map(|i| {
        rank(i).map(|mut key| {
            if i >= split && !interactive {
                // Keep one lane available even when a wave outlives the
                // idle pool. Real pressure and capacity still win.
                let reserve = if reserve_last && i + 1 == entries.len() {
                    16
                } else {
                    1
                };
                key.1 = key.1.saturating_add(reserve);
            } else if interactive && i < split {
                // Prefer a warm short-request lane over a bulk lane with a
                // marginally better RTT. Real loss and queue costs still win.
                key.1 = key.1.saturating_add(if quick { 8 } else { 5 });
            } else if interactive && i >= split && i % 2 != turn % 2 {
                // Rotate comparable idle paths without overriding a loss penalty.
                key.1 = key.1.saturating_add(2);
            }
            (key, i)
        })
    }));
    #[cfg(feature = "scheduler-profile")]
    scheduler_profile::record(
        if probe {
            scheduler_profile::Path::Fallback
        } else {
            scheduler_profile::Path::Exact
        },
        started,
    );
    selected
}

impl Pool {
    fn owns(&self, epoch: &Arc<Epoch>) -> bool {
        self.state
            .lock()
            .unwrap()
            .current
            .as_ref()
            .is_some_and(|v| Arc::ptr_eq(v, epoch))
    }
    // Move an existing reservation before opening a stream. Never reserve
    // an extra slot, cross generations, or displace another user.
    fn prefer_idle(&self, assignment: &mut Assignment<'_>, path: &Arc<TcpPath>) {
        if Arc::ptr_eq(&assignment.link.path, path) || path.impaired() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        let Some(entry) = state.entries.iter_mut().find(|entry| {
            Arc::ptr_eq(&entry.link.path, path)
                && entry.link.ready_for(&assignment.link.epoch)
                && entry.link.ready_to_stripe()
                && entry.slow_samples < 3
                && entry.link.assigned.load(Relaxed) == 0
        }) else {
            return;
        };
        entry.idle_since = None;
        entry.link.assigned.fetch_add(1, Relaxed);
        let previous = std::mem::replace(&mut assignment.link, entry.link.clone());
        if previous.assigned.fetch_sub(1, Relaxed) == 1 {
            previous.idle.notify_one();
        }
        self.changed.notify_waiters();
    }

    fn companion(&self, first: &Arc<Carrier>, adaptive: bool) -> Option<Assignment<'_>> {
        if !first.ready_to_stripe() {
            return None;
        }
        let mut state = self.state.lock().unwrap();
        // Each lane consumes a client permit. Serialize this check with acquire
        // and fall back to one lane when only the primary fits.
        let epoch = state.current.as_ref()?;
        let occupied = self.live_lanes.load(Relaxed);
        if !first.ready_for(epoch)
            || first.assigned.load(Relaxed) != 1
            || epoch.agreed.is_some_and(|c| occupied >= c.users)
        {
            return None;
        }
        if !adaptive {
            let other = state.entries.iter_mut().find(|e| {
                e.link.ready_for(&first.epoch)
                    && e.link.ready_to_stripe()
                    && e.link.assigned.load(Relaxed) == 0
                    && e.slow_samples < 3
                    && first.compatible_stripe_partner(&e.link)
            })?;
            return Some(self.assign(other));
        }
        if self.waiting.load(Relaxed) != 0
            || epoch
                .agreed
                .is_some_and(|c| c.users.saturating_sub(occupied) < 2)
        {
            return None;
        }
        let mut third_pair = false;
        if (self.plain_wan || self.lossy_wan) && self.adaptive_scheduler {
            if first.path.impaired() {
                return None;
            }
            let pressure = first.path.loss_pressure.load(Relaxed) >= 2
                || first.path.peer_penalty.load(Relaxed) > 0
                || first.session.queue_delay_band() > 0;
            let paired = self.paired.load(Relaxed);
            third_pair = !self.plain_wan && !pressure && occupied == 5 && paired == 2;
            if !third_pair && !allow_extra_lane(occupied, paired, pressure) {
                return None;
            }
        }
        let start = if occupied == 1 && state.serial_turn > 1 {
            stripe_start(&state.entries, state.serial_turn)
        } else {
            0
        };
        let mut idle = 0;
        let mut live = 0usize;
        let mut best = None;
        for (i, entry) in state.entries.iter().enumerate() {
            let link = &entry.link;
            if !link.ready_for(&first.epoch) {
                continue;
            }
            live += 1;
            if entry.slow_samples >= 3
                || link.assigned.load(Relaxed) != 0
                || link.session.deprioritized()
                || link.path.penalty.load(Relaxed) != 0
            {
                continue;
            }
            let delay = link.session.queue_delay_band();
            if delay != 0 || (self.adaptive_scheduler && link.path.impaired()) {
                continue;
            }
            idle += 1;
            if !link.stripe {
                continue;
            }
            let rate = link.session.recent_receive_rate();
            // Idle throughput is unknown. Only compare two substantive samples.
            if !first.compatible_stripe_partner(link) {
                continue;
            }
            let upload = if first.stripe_upload && link.stripe_upload {
                link.session.recent_send_rate()
            } else {
                0
            };
            let risk = if self.plain_wan {
                stripe_risk(
                    first.path.rtt_us.load(Relaxed),
                    link.path.rtt_us.load(Relaxed),
                    link.path.recent_retrans.load(Relaxed),
                    link.path.loss_pressure.load(Relaxed),
                )
            } else {
                0
            };
            if self.plain_wan && self.adaptive_scheduler && risk >= 12 {
                continue;
            }
            // Avoid committing a large transfer to a compromised second
            // lane. A busy pool gets a single lane if no healthy pair fits.
            if self.plain_wan
                && occupied > 1
                && weak_pair(
                    risk,
                    link.path.peer_penalty.load(Relaxed),
                    link.path.slow_reply_ticks.load(Relaxed),
                )
            {
                continue;
            }
            let lag = if self.plain_wan && self.adaptive_scheduler {
                partner_delay(first.session.recent_receive_rate(), rate)
                    .max(partner_delay(first.session.recent_send_rate(), upload))
            } else {
                0
            };
            // A lone transfer still gets a partner. Rank impaired peers
            // after clean ones even if the primary is currently idle.
            let health = if self.plain_wan {
                u64::from(link.path.peer_penalty.load(Relaxed).min(8))
                    + 2 * u64::from(link.path.slow_reply_ticks.load(Relaxed).min(4))
            } else {
                0
            };
            let quality = risk
                + health
                + lag
                + link.path.adaptive_delay.load(Relaxed)
                + u64::from(link.path.loss_pressure.load(Relaxed)) * 2;
            let reserved = usize::from(state.entries.len() >= 12 && i >= state.entries.len() - 2);
            // Keep the interactive reserve on ties, but do not force
            // striping over a lossy lane when a clean spare is available.
            let priority = if self.plain_wan && self.adaptive_scheduler {
                (0, quality.saturating_add(2 * reserved as u64))
            } else {
                (reserved, quality)
            };
            let distance = if start == 0 {
                0
            } else {
                (i + state.entries.len() - start) % state.entries.len()
            };
            let key = (
                priority,
                distance,
                std::cmp::Reverse(u64::from(rate) + u64::from(upload)),
                i,
            );
            if best.is_none_or(|old| key < old) {
                best = Some(key);
            }
        }
        let (idle_required, pair_limit) = if self.lossy_wan {
            // The WAN preset provisions independent warm queues. Allow
            // more useful pairs while keeping a healthy idle carrier for
            // an arriving ordinary user.
            // Leave two lanes for short requests on larger pools.
            let reserve = if self.adaptive_scheduler && live >= 12 {
                2
            } else {
                1
            };
            (reserve + 1, live.saturating_sub(reserve) / 2)
        } else {
            (live.div_ceil(2).max(2), (live / 4).max(1))
        };
        // With six lanes in three pairs, keep at least 17 healthy idle
        // lanes after opening the companion, including the short-call reserve.
        if third_pair && idle < 18 {
            return None;
        }
        if idle < idle_required || self.paired.load(Relaxed) >= pair_limit {
            return None;
        }
        let mut assignment = self.assign(&mut state.entries[best?.3]);
        self.paired.fetch_add(1, Relaxed);
        first.paired_lanes.fetch_add(1, Relaxed);
        assignment.link.paired_lanes.fetch_add(1, Relaxed);
        assignment.paired_primary = Some(first.clone());
        Some(assignment)
    }

    // Compare busy downloads only. Idle sockets and short requests have
    // demand-limited rates. Never move a live stream across TCP sessions.
    fn check_rates(&self) {
        let mut state = self.state.lock().unwrap();
        let State {
            current,
            entries,
            demand,
            ..
        } = &mut *state;
        let Some(epoch) = current else { return };
        let busy = |e: &Entry| {
            e.can_expand && e.link.downloads.load(Relaxed) > 0 && e.link.ready_for(epoch)
        };
        let best = entries
            .iter()
            .filter(|e| busy(e))
            .map(|e| e.link.session.recent_receive_rate())
            .max()
            .unwrap_or(0);
        let mut replace = false;
        for e in entries
            .iter_mut()
            .filter(|e| Arc::ptr_eq(&e.link.epoch, epoch))
        {
            if e.slow_samples >= 3 && e.link.assigned.load(Relaxed) == 0 {
                continue;
            }
            let previous = e.slow_samples;
            e.slow_samples = slow_samples(
                e.slow_samples,
                busy(e),
                e.link.session.recent_receive_rate(),
                best,
            );
            replace |= previous < 3 && e.slow_samples == 3;
        }
        if replace {
            demand.request(Instant::now(), 1, 1, epoch);
        }
    }

    fn retire_idle(&self, now: Instant) {
        let mut retired = Vec::new();
        {
            // Reserve and remove under the same lock used by acquire. A
            // replaced control connection must never count towards the floor.
            let mut state = self.state.lock().unwrap();
            let State {
                current, entries, ..
            } = &mut *state;
            let Some(epoch) = current else { return };
            let mut count = 0;
            let mut floor = 0;
            for entry in entries.iter().filter(|e| Arc::ptr_eq(&e.link.epoch, epoch)) {
                if let Some(minimum) = entry.floor {
                    // A recovering or closed carrier cannot replace a warm one.
                    count += usize::from(entry.link.ready_for(epoch));
                    floor = floor.max(minimum);
                }
            }
            entries.retain_mut(|entry| {
                if entry.floor.is_none()
                    || !entry.link.ready_for(epoch)
                    || entry.link.assigned.load(Relaxed) != 0
                {
                    return true;
                }
                if count <= floor && entry.slow_samples < 3 {
                    return true;
                }
                let since = *entry.idle_since.get_or_insert(now);
                let idle = now.duration_since(since);
                if count <= floor {
                    // This carrier must stay warm. Let new demand measure
                    // it again once the old sample has been idle long enough.
                    if idle >= SLOW_IDLE_RETRY {
                        entry.slow_samples = 0;
                    }
                    return true;
                }
                if entry.slow_samples < 3 && idle < Duration::from_secs(60) {
                    return true;
                }
                count -= 1;
                retired.push(entry.link.clone());
                false
            });
        }
        // Wake accept() and let the existing owner join its I/O drivers.
        for link in retired {
            link.session.evict();
        }
    }

    fn assign(&self, entry: &mut Entry) -> Assignment<'_> {
        entry.idle_since = None;
        self.live_lanes.fetch_add(1, Relaxed);
        entry.link.epoch.assigned.fetch_add(1, Relaxed);
        entry.link.assigned.fetch_add(1, Relaxed);
        Assignment {
            pool: self,
            paired_primary: None,
            link: entry.link.clone(),
        }
    }

    #[cfg(test)]
    async fn acquire(
        &self,
        per: usize,
        queue_limit: usize,
    ) -> std::result::Result<Assignment<'_>, Refusal> {
        self.acquire_for(
            per,
            queue_limit,
            &AtomicUsize::new(0),
            queue_limit,
            Instant::now() + Duration::from_secs(12),
        )
        .await
    }

    #[cfg(test)]
    async fn acquire_for(
        &self,
        per: usize,
        queue_limit: usize,
        local: &AtomicUsize,
        local_limit: usize,
        route_deadline: Instant,
    ) -> std::result::Result<Assignment<'_>, Refusal> {
        self.acquire_class(per, queue_limit, local, local_limit, route_deadline, None)
            .await
    }

    async fn acquire_class(
        &self,
        per: usize,
        queue_limit: usize,
        local: &AtomicUsize,
        local_limit: usize,
        route_deadline: Instant,
        interactive: Option<u64>,
    ) -> std::result::Result<Assignment<'_>, Refusal> {
        let arrived = Instant::now();
        let mut waiting: Option<Waiting<'_>> = None;
        let mut spare_deadline = None;
        loop {
            // Construct before checking capacity so a release racing the check
            // stays visible to the head even before it starts waiting.
            let changed = self.changed.notified();
            let mut retry = Duration::from_millis(250);
            let (head, wake_burst) = {
                let mut state = self.state.lock().unwrap();
                // A capacity notification can win the poll against an expired
                // timer. Leave the lane for the next waiter in that case.
                if Instant::now() >= route_deadline {
                    return Err(Refusal::Expired);
                }
                let (head, head_cold) = match state.waiters.first_key_value() {
                    None => (true, None),
                    Some((&ticket, turn)) => (
                        waiting.as_ref().is_some_and(|w| w.ticket == ticket),
                        turn.cold,
                    ),
                };
                let joined = waiting.is_none();
                let joining = state
                    .cold
                    .as_ref()
                    .filter(|burst| joined && burst.can_join(arrived))
                    .map(|burst| burst.started);
                let cold = waiting.as_ref().map_or(joining, |waiter| waiter.cold);
                let current_burst = state.cold.as_ref().map(|burst| burst.started);
                let cold_deadline = |started: Instant| started + COLD_BURST_WAIT;
                let bypass = !head
                    && joined
                    && cold.is_none()
                    && head_cold.is_some_and(|started| {
                        Some(started) == current_burst && Instant::now() < cold_deadline(started)
                    });
                let placement = if bypass {
                    Placement::BypassBurst
                } else if let Some(started) = cold.filter(|started| Some(*started) == current_burst)
                {
                    let route_budget = route_deadline.saturating_duration_since(arrived);
                    Placement::ColdBurst {
                        deadline: cold_deadline(started).min(arrived + route_budget / 2),
                        joining: joining.is_some(),
                    }
                } else if interactive == Some(self.route_epoch.load(Relaxed)) {
                    Placement::Interactive
                } else {
                    Placement::Ordinary
                };
                let assignment = if head || bypass {
                    self.try_assign(
                        &mut state,
                        per,
                        route_deadline,
                        &mut spare_deadline,
                        &mut retry,
                        placement,
                    )?
                } else {
                    None
                };

                let mut wake_burst = false;
                if joined && assignment.is_none() {
                    let cold = cold.or_else(|| {
                        state
                            .cold
                            .as_ref()
                            .map(|burst| burst.started)
                            .filter(|started| Some(*started) != current_burst)
                    });
                    if self.waiting.load(Relaxed) >= queue_limit {
                        let reason = if state.current.is_some() {
                            "data_queue_full"
                        } else {
                            "control_queue_full"
                        };
                        return Err(Refusal::Queue(reason));
                    }
                    if local.load(Relaxed) >= local_limit {
                        return Err(Refusal::Queue("mapping_queue_full"));
                    }
                    let ticket = match state.waiters.last_key_value() {
                        Some((&last, _)) => {
                            last.checked_add(1).ok_or(Refusal::Queue("queue_full"))?
                        }
                        None => 0,
                    };
                    let turn = Arc::new(Notify::new());
                    state.waiters.insert(
                        ticket,
                        WaitTurn {
                            notify: turn.clone(),
                            cold,
                        },
                    );
                    self.waiting.fetch_add(1, Relaxed);
                    local.fetch_add(1, Relaxed);
                    waiting = Some(Waiting {
                        pool: self,
                        per,
                        local,
                        ticket,
                        turn,
                        cold,
                        queued: true,
                    });
                    wake_burst = cold.is_some() && !head;
                }
                // Only an assignment or a reserved queue slot joins the burst.
                if let Some(burst) = state
                    .cold
                    .as_mut()
                    .filter(|burst| Some(burst.started) == joining)
                {
                    burst.remaining -= 1;
                }
                if let Some(assignment) = assignment {
                    if let Some(waiter) = &mut waiting {
                        // The assigned connection still counts toward this burst.
                        waiter.cold = None;
                        waiter.leave(state);
                    }
                    return Ok(assignment);
                }
                let waiting_for_burst = waiting
                    .as_ref()
                    .and_then(|waiter| waiter.cold)
                    .is_some_and(|started| {
                        state.cold.as_ref().map(|burst| burst.started) == Some(started)
                            && Instant::now() < cold_deadline(started)
                    });
                let State {
                    current, demand, ..
                } = &mut *state;
                if (head || joined)
                    && !waiting_for_burst
                    && let Some(epoch) = current
                {
                    demand.enqueue(Instant::now(), self.waiting.load(Relaxed), per, epoch, true);
                }
                (head, wake_burst)
            };
            if wake_burst {
                self.changed.notify_waiters();
            }
            if head {
                let _ = timeout(retry, changed).await;
            } else {
                waiting.as_ref().unwrap().turn.notified().await;
            }
        }
    }

    fn try_assign(
        &self,
        state: &mut State,
        per: usize,
        route_deadline: Instant,
        spare_deadline: &mut Option<(Weak<Epoch>, Instant)>,
        retry: &mut Duration,
        placement: Placement,
    ) -> std::result::Result<Option<Assignment<'_>>, Refusal> {
        let State {
            current,
            entries,
            demand,
            warm_retry,
            turn,
            serial_turn,
            cold,
            waiters,
            ..
        } = state;
        if let Some(epoch) = current {
            if spare_deadline
                .as_ref()
                .is_some_and(|(owner, _)| owner.as_ptr() != Arc::as_ptr(epoch))
            {
                *spare_deadline = None;
            }
            let active = epoch.assigned.load(Relaxed);
            // Retired lanes still hold client permits. Growth and placement
            // below continue to use only this generation's load.
            if epoch
                .agreed
                .is_some_and(|c| self.live_lanes.load(Relaxed) >= c.users)
            {
                return Err(Refusal::Capacity);
            }
            // Count up to the speculative limit. Epoch permits and the peer's
            // session cap still gate each actual expansion.
            let extra = if self.plain_wan && self.adaptive_scheduler && active >= 4 {
                let impaired = entries
                    .iter()
                    .filter(|e| {
                        e.link.ready_for(epoch)
                            && e.link.assigned.load(Relaxed) > 0
                            && (e.link.path.loss_pressure.load(Relaxed) >= 2
                                || e.link.session.deprioritized())
                    })
                    .take(2)
                    .count();
                extra_spares(active, impaired)
            } else {
                0
            };
            let spread = (spread_limit(self.adaptive_scheduler, active) + extra).min(32);
            let eligible = entries
                .iter()
                .filter(|entry| entry.link.ready_for(epoch))
                .take(spread);
            let (ready, healthy_idle) = if self.lossy_wan || self.adaptive_scheduler {
                eligible.fold((0, 0), |(ready, idle), entry| {
                    let available = entry.link.assigned.load(Relaxed) == 0
                        && entry.slow_samples < 3
                        && !entry.link.session.deprioritized();
                    (ready + 1, idle + usize::from(available))
                })
            } else {
                (eligible.count(), 0)
            };
            let can_spread = ready < spread;
            if let Some(target) = epoch.growth_target
                && active >= target
                && epoch.capacity.available_permits() > 0
            {
                // Discount recovering queues, but never let transient
                // pressure alone more than double the density target.
                let recovering = entries
                    .iter()
                    .filter(|e| {
                        e.can_expand
                            && Arc::ptr_eq(&e.link.epoch, epoch)
                            && !e.link.session.is_closed()
                    })
                    .map(|e| e.link.session.recovering());
                let extra = growth_request(active + 1, target, recovering);
                if extra > 0 {
                    demand.request(Instant::now(), extra, 1, epoch);
                }
            }
            // Match a burst to at most four independent TCP queues.
            // Only scan small pools and never count an older epoch.
            let slow = |e: &Entry| e.slow_setup && e.link.ready_for(epoch);
            let burst = if (2..8).contains(&ready) && active >= 2 * ready {
                // A sustained wave can outgrow sequential setup even
                // on low-RTT hosts. Bound speculative growth to eight.
                (8 - ready).min(4)
            } else if ready < 4 && entries.iter().any(slow) {
                let users: usize = entries
                    .iter()
                    .filter(|e| Arc::ptr_eq(&e.link.epoch, epoch))
                    .map(|e| e.link.assigned.load(Relaxed))
                    .sum();
                let queued = if self.lossy_wan {
                    self.waiting.load(Relaxed).max(1)
                } else {
                    1
                };
                users.saturating_add(queued).min(4).saturating_sub(ready)
            } else {
                0
            };
            let now = Instant::now();
            let original = cold.as_ref().and_then(|burst| burst.original.upgrade());
            let mut spread_until = None;
            let lanes = match (placement, cold.as_ref(), original.as_deref()) {
                (Placement::BypassBurst, _, Some(original)) => LaneChoice::Original(original),
                (Placement::ColdBurst { deadline, joining }, Some(burst), Some(original))
                    if now < deadline =>
                {
                    let size = COLD_BURST_WIDTH - burst.remaining + usize::from(joining);
                    if size == 1 && now < burst.started + COLD_BURST_JOIN {
                        *retry = (*retry).min(burst.started + COLD_BURST_JOIN - now);
                        return Ok(None);
                    }
                    let target = epoch
                        .agreed
                        .map_or(size + 1, |c| (size + 1).min(c.sessions));
                    if size > 1 && target > 1 && !epoch.ask.is_closed() {
                        if ready < target {
                            // Renew expiring demand while the burst waits. A lost
                            // or failed first wave of dials should not strand it.
                            demand.request(now, target - ready, 1, epoch);
                        }
                        spread_until = Some(deadline);
                        LaneChoice::Spare {
                            original,
                            idle: ready < target,
                        }
                    } else {
                        LaneChoice::Any
                    }
                }
                (Placement::Interactive, _, _) => LaneChoice::Interactive {
                    plain_wan: self.plain_wan,
                },
                (Placement::Ordinary, _, _)
                    if self.lossy_wan
                        && self.adaptive_scheduler
                        && !self.plain_wan
                        && active == 0
                        && waiters.is_empty() =>
                {
                    LaneChoice::Spread(serial_turn.saturating_add(1))
                }
                _ => LaneChoice::Any,
            };
            let choice = if self.load_aware {
                *turn = turn.wrapping_add(1);
                candidate(entries, epoch, per, *turn, lanes, self.adaptive_scheduler).map(|i| {
                    let entry = &mut entries[i];
                    (entry.link.assigned.load(Relaxed), entry)
                })
            } else {
                // No later entry can beat a healthy, idle carrier.
                // Use bulk counts only to break ties on occupied carriers.
                let mut best = None;
                let mut rank = (true, usize::MAX, usize::MAX);
                for e in entries.iter_mut() {
                    if !e.link.ready_for(epoch) {
                        continue;
                    }
                    let load = e.link.assigned.load(Relaxed);
                    if load >= per || !lanes.allows(&e.link, load) {
                        continue;
                    }
                    let key = (
                        e.slow_samples >= 3 || e.link.session.deprioritized(),
                        load,
                        e.link.downloads.load(Relaxed),
                    );
                    if key < rank {
                        rank = key;
                        best = Some((load, e));
                        if key == (false, 0, 0) {
                            break;
                        }
                    }
                }
                best
            };
            if let Some((load, entry)) = choice {
                // Do not rotate a whole burst onto cold queues. One overlap
                // restores ordinary ranking until sequential traffic resumes.
                *serial_turn = match lanes {
                    LaneChoice::Spread(serial) => serial,
                    _ => 0,
                };
                if matches!(lanes, LaneChoice::Original(_)) {
                    return Ok(Some(self.assign(entry)));
                }
                if matches!(placement, Placement::Ordinary)
                    && self.wan_cold_burst
                    && waiters.is_empty()
                    && ready == 1
                    && active == 0
                    && entry.can_expand
                    && entry.slow_setup
                    && epoch.capacity.available_permits() > 0
                    && cold
                        .as_ref()
                        .is_none_or(|burst| now >= burst.started + COLD_BURST_WAIT)
                {
                    *cold = Some(ColdBurst {
                        started: now,
                        remaining: COLD_BURST_WIDTH - 1,
                        original: Arc::downgrade(&entry.link),
                    });
                    *retry = (*retry).min(COLD_BURST_JOIN);
                    return Ok(None);
                }
                let stalled = entry.can_expand
                    && (entry.slow_samples >= 3 || entry.link.session.deprioritized());
                let shared = entry.can_expand && can_spread && load != 0;
                // Ask before the next request has to share a TCP queue.
                // Skip speculative growth for a lone flow on a one-carrier pool.
                let last_idle = (self.lossy_wan || self.adaptive_scheduler)
                    && entry.can_expand
                    && can_spread
                    && ready > 1
                    && load == 0
                    && (healthy_idle == 1
                        || (self.adaptive_scheduler
                            && active >= 2
                            && healthy_idle <= adaptive_spares(active) + extra));
                if !stalled && !shared && !last_idle {
                    return Ok(Some(self.assign(entry)));
                }
                if stalled {
                    if spare_deadline.is_none() && epoch.capacity.available_permits() > 0 {
                        demand.request(now, 1, per, epoch);
                    }
                } else {
                    if warm_retry.is_none_or(|due| now >= due)
                        && epoch.capacity.available_permits() != 0
                    {
                        let spare = if self.adaptive_scheduler {
                            adaptive_spares(active) + extra
                        } else {
                            1
                        };
                        let needed = burst.max(spare).min(spread - ready);
                        // Each request sends at most one control message. Reserve
                        // the remaining adaptive spares before the next admission.
                        for _ in 0..spare {
                            demand.request(now, needed, 1, epoch);
                        }
                        // The client may have a lower session cap.
                        *warm_retry = Some(now + Duration::from_secs(2));
                    } else if burst > 1 && demand.outstanding.front().is_some_and(|r| now < r.due) {
                        demand.request(now, burst, 1, epoch);
                    }
                }
                // On lossy WANs, warm spares in the background. The FIFO head
                // can use an eligible carrier immediately and unblock followers.
                let wait = stalled && !self.lossy_wan && !self.adaptive_scheduler;
                if wait && spare_deadline.is_none() {
                    *spare_deadline = demand
                        .wait_until(now, route_deadline)
                        .map(|deadline| (Arc::downgrade(epoch), deadline));
                }
                if let Some((_, deadline)) = spare_deadline
                    .as_ref()
                    .filter(|(_, deadline)| wait && *deadline > now)
                {
                    *retry = (*retry).min(*deadline - now);
                } else {
                    return Ok(Some(self.assign(entry)));
                }
            } else if let Some(deadline) = spread_until {
                *retry = (*retry).min(deadline - now);
            }
        }
        Ok(None)
    }
}
async fn incoming(app: &Arc<App>, pool: &Pool, tcp: Tcp, handshake: Admission) -> Result<()> {
    let mut ctx = scope(app.halt.token(), 5);
    let peer = tcp.peer_addr().ok();
    let endpoints = tcp.local_addr().ok().zip(peer);
    let started = Instant::now();
    let credentials = app.cfg.credentials();
    let mut authorization = credentials.authorization.token();
    let link = match &credentials.security {
        Security::WsMux => ws::Link::wsmux(tcp).with_probe_push(),
        Security::Listen(tls) => {
            let tls = authorization
                .until(pin!(tls.accept(tcp, &mut ctx)))
                .await??;
            ws::Link::secure(tls, true)?
        }
        _ => unreachable!(),
    };
    let mut candidate = None;
    let mut control = None;
    let mut replacement = None;
    let upgrade = ws::accept_if(link, &credentials.token, app.cfg.opts, &mut ctx, |info| {
        // The callback runs after authentication and before the upgrade reply.
        if info.route == Route::Control && info.rejoining {
            let state = pool.state.lock().unwrap();
            let Some((id, tx)) = &state.recovery else {
                return false;
            };
            if Some(*id) != info.ticket
                || state
                    .current
                    .as_ref()
                    .is_none_or(|e| e.agreed != info.capacity)
            {
                return false;
            }
            replacement = tx.clone().try_reserve_owned().ok();
            return replacement.is_some();
        }
        if info.route == Route::Control {
            control = pool.control.reserve();
            if control.is_none() {
                if app.cfg.log {
                    log_event!(
                        "{}",
                        serde_json::json!({"event":"control_rejected","reason":"control_already_active","peer":peer})
                    );
                }
                return false;
            }
        }
        if info.route != Route::Data || info.rejoining {
            return true;
        }
        candidate = pool.state.lock().unwrap().current.clone();
        candidate.is_some()
    });
    let pending = authorization.until(pin!(upgrade)).await??;
    if let Some(peer) = peer {
        pool.verified.remember(peer.ip());
    }
    drop(handshake);
    drop(credentials);
    let mut ctx = scope(app.halt.token(), 15);
    match pending.info().route {
        Route::Probe if pending.info().probe_payload => {
            authorization
                .until(async {
                    let up = pending.admit(true, &mut ctx).await?;
                    health::send_sample(up, &mut ctx).await
                })
                .await?
        }
        Route::Probe => Ok(()),
        Route::Control if pending.info().rejoining => {
            let socket = authorization
                .until(pending.admit(true, &mut ctx))
                .await??
                .framed()?;
            replacement.ok_or("expired control")?.send((socket, peer));
            Ok(())
        }
        Route::Control => {
            let ticket = pending.info().ticket;
            let (handoff, mut replacements) = mpsc::channel(1);
            let reservation = control.ok_or("missing control reservation")?;
            let heartbeat_3s = pending.info().heartbeat_3s;
            let agreed = pending.info().capacity;
            let sessions = agreed.map_or(app.cfg.sessions, |c| c.sessions);
            let check_maps = pending.info().control_maps;
            let mut socket = authorization
                .until(pending.admit(true, &mut ctx))
                .await??
                .framed()?;
            let maps = if check_maps {
                let maps = authorization
                    .until(control::offer_maps(&mut socket, &app.cfg.maps, &mut ctx))
                    .await??;
                if app.cfg.log && !maps.unmatched.is_empty() {
                    let listeners: Vec<_> =
                        maps.unmatched.iter().map(|&i| app.cfg.maps[i].0).collect();
                    log_event!(
                        "{}",
                        serde_json::json!({"event":"map_allow_mismatch","listeners":listeners})
                    );
                }
                Some(maps)
            } else {
                None
            };
            let (ask, mut rx) = mpsc::channel(sessions.min(32));
            let epoch = Arc::new(Epoch {
                generation: Generation::new(),
                ask,
                capacity: Arc::new(Semaphore::new(sessions)),
                agreed,
                growth_target: app.cfg.growth_target,
                assigned: AtomicUsize::new(0),
            });
            let control;
            let previous = {
                let mut state = pool.state.lock().unwrap();
                control = pool
                    .control
                    .activate(reservation, heartbeat_3s)
                    .ok_or("control owner recovered")?;
                state.recovery = ticket.map(|id| (id, handoff));
                state.demand = Demand::default();
                state.serial_turn = 0;
                state.warm_retry = None;
                state.cold = None;
                // Serialize reports with replacement so a retiring control
                // cannot clear its successor's live peer.
                let old = state.current.replace(epoch.clone());
                pool.route_epoch.fetch_add(1, Relaxed);
                *app.metrics.agreed.lock().unwrap() = agreed;
                *app.metrics.control_maps.lock().unwrap() = maps;
                app.report_peer(peer);
                old
            };
            if let Some(old) = previous {
                old.generation.retire(app.cfg.drain)
            }
            pool.changed.notify_waiters();
            let mut socket = socket;
            // Only the control connection needs space for the channel loop.
            let result = authorization
                .until(Box::pin(async {
                    loop {
                        let work = control::channel(
                            app,
                            socket,
                            &epoch.generation.end,
                            control::Peer::Client { heartbeat_3s },
                            &mut rx,
                            mpsc::channel(1).0,
                            || control.heard(),
                        );
                        if ticket.is_none() {
                            break work.await;
                        }
                        let outcome = either(pin!(work), replacements.recv()).await;
                        let next = match outcome {
                            Side::Second(next) => next,
                            Side::First(done) => {
                                let disconnected = Instant::now();
                                if done.is_ok() || app.halt.token().requested() {
                                    break done;
                                }
                                // Keep this generation usable while the authenticated
                                // owner reconnects. A newer control can still retire it.
                                {
                                    let state = pool.state.lock().unwrap();
                                    if !state
                                        .current
                                        .as_ref()
                                        .is_some_and(|e| Arc::ptr_eq(e, &epoch))
                                    {
                                        break done;
                                    }
                                    app.report_peer(None);
                                }
                                match wait_for_control(&mut replacements, disconnected).await {
                                    Ok(next) => next,
                                    Err(_) => break done,
                                }
                            }
                        };
                        let Some((next, peer)) = next else {
                            break Ok(());
                        };
                        // A newer generation can take ownership while a replacement
                        // is in flight. Only the current owner may publish its peer.
                        let state = pool.state.lock().unwrap();
                        if !state
                            .current
                            .as_ref()
                            .is_some_and(|e| Arc::ptr_eq(e, &epoch))
                        {
                            break Ok(());
                        }
                        control.heard();
                        app.report_peer(peer);
                        socket = next;
                    }
                }))
                .await
                .unwrap_or(Ok(()));
            let mut state = pool.state.lock().unwrap();
            epoch.generation.retire(app.cfg.drain);
            if state
                .current
                .as_ref()
                .is_some_and(|v| Arc::ptr_eq(v, &epoch))
            {
                state.recovery = None;
                state.current = None;
                *app.metrics.agreed.lock().unwrap() = None;
                app.report_peer(None);
                *app.metrics.control_maps.lock().unwrap() = None;
            }
            pool.changed.notify_waiters();
            result
        }
        Route::Data if pending.info().rejoining => {
            authorization
                .until(resume::replace(app, pending, endpoints, &mut ctx))
                .await?
        }
        Route::Data => {
            let epoch = candidate.ok_or("no control")?;
            if !pool.owns(&epoch) {
                return Err("stale admission".into());
            }
            let Ok(_permit) = epoch.capacity.clone().try_acquire_owned() else {
                let _ = pending.admit(false, &mut ctx).await;
                return Err("capacity".into());
            };
            // Allow a closing carrier to return its slot. Never evict a live
            // carrier to refill the new generation.
            let slot = timeout(SLOT_GRACE, app.carriers.acquire());
            let Ok(acquired) = authorization
                .until(epoch.generation.end.token().until(slot))
                .await??
            else {
                let _ = pending.admit(false, &mut ctx).await;
                return Err("carrier overlap limit".into());
            };
            let _carrier = acquired?;
            app.record_slots();
            if !pool.owns(&epoch) {
                return Err("stale admission".into());
            }
            let ready = authorization.until(pending.admit(true, &mut ctx)).await??;
            let floor = ready
                .info
                .floor
                .filter(|_| ready.info.idle)
                .map(|n| n as usize);
            let can_expand = ready.info.data_heartbeat_4s && floor.is_some();
            let path = TcpPath::new(endpoints);
            let carrier = Arc::new(Carrier {
                path: path.clone(),
                downloads: AtomicUsize::new(0),
                paired_lanes: AtomicUsize::new(0),
                stripe: ready.info.stripe,
                stripe_upload: ready.info.stripe_upload,
                session: app.start(ready, Role::Client, &epoch.generation, None, path)?,
                epoch: epoch.clone(),
                assigned: AtomicUsize::new(0),
                idle: Notify::new(),
                exhausted: Notify::new(),
            });
            {
                #[cfg(target_os = "linux")]
                if pool.load_aware || app.cfg.stripe_adaptive {
                    carrier.session.request_tcp_score();
                }
                let mut s = pool.state.lock().unwrap();
                if !s.current.as_ref().is_some_and(|v| Arc::ptr_eq(v, &epoch)) {
                    return Err("stale epoch".into());
                }
                s.demand.arrived(&carrier.session);
                s.warm_retry = None;
                s.entries.push(Entry {
                    link: carrier.clone(),
                    floor,
                    can_expand,
                    // Use setup time as a hint only. Fast handshakes can
                    // grow sequentially without several cold TCP queues.
                    slow_samples: 0,
                    slow_setup: started.elapsed() >= Duration::from_millis(80),
                    idle_since: Some(Instant::now()),
                })
            }
            pool.changed.notify_waiters();
            // The physical server opens every stream. A reverse SYN retires this carrier.
            let ended = {
                let mut halt = app.halt.token();
                let mut generation = epoch.generation.end.token();
                let active = pin!(either(
                    carrier.session.accept(),
                    carrier.retire_after_exhaustion(),
                ));
                let current = pin!(generation.until(active));
                authorization.until(pin!(halt.until(current))).await
            };
            pool.state
                .lock()
                .unwrap()
                .entries
                .retain(|e| !Arc::ptr_eq(&e.link, &carrier));
            pool.changed.notify_waiters();
            if matches!(ended, Ok(Ok(Err(_)))) {
                // Control loss removes admission immediately. Let assigned
                // relays finish while the data socket is still healthy.
                let _ = authorization
                    .until(epoch.generation.drain(
                        app,
                        &carrier.session,
                        &carrier.path,
                        carrier.wait_idle(),
                    ))
                    .await;
            }
            if authorization.requested() {
                carrier.session.evict();
            }
            if let Some(error @ wssmux_smux::Error::ReceiveAccounting) =
                carrier.session.status().error
            {
                app.metrics.connection_error("carrier", &error, app.cfg.log);
            }
            carrier.session.shutdown().await?;
            Ok(())
        }
    }
}
#[test]
fn expired_prelude_does_not_poll_ready_write() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let end = Instant::now() + Duration::from_secs(1);
            let work = within_deadline(end, async { panic!("expired write was polled") });
            tokio::time::advance(Duration::from_secs(2)).await;
            assert!(work.await.is_err());
        });
}

async fn forward(
    app: &App,
    pool: &Pool,
    mut endpoint: relay::Endpoint,
    map: &Mapping,
    source: Ip,
    accepted: Instant,
) -> Result<()> {
    // Time spent waiting for dispatch counts against the same user budget.
    let deadline = accepted + app.cfg.route_timeout;
    let target = &map.target;
    let local = &map.waiting;
    let refresh = |endpoint: &mut relay::Endpoint| {
        if !app.cfg.stripe_adaptive {
            return None;
        }
        let mut cache = map.histories.lock().unwrap();
        let epoch = pool.route_epoch.load(Relaxed);
        let now = Instant::now();
        endpoint.history = Some(cache.0.for_route(source, epoch, now));
        if app.cfg.opts.stripe_upload {
            endpoint.upload_history = Some(cache.1.for_route(source, epoch, now));
        }
        Some(epoch)
    };
    let mut history_epoch = refresh(&mut endpoint);
    let (assignment, stream, side, duplex, _solo_trial) = loop {
        // A short history is a hint, never a separate admission queue.
        let interactive = app.cfg.wan_fast
            && endpoint
                .history
                .as_ref()
                .is_some_and(|h| h.repeated_short())
            && endpoint
                .upload_history
                .as_ref()
                .is_none_or(|h| h.repeated_short());
        let acquire = pool.acquire_class(
            app.cfg.per,
            app.budget.users.min(app.cfg.queue_limit),
            local,
            app.cfg.queue_per_map,
            deadline,
            history_epoch.filter(|_| interactive),
        );
        // Keep the original waiter and its queue position. SO_ERROR detects
        // a reset without consuming early data or mistaking a FIN for cancellation.
        let abandoned = async {
            loop {
                sleep(Duration::from_millis(200)).await;
                let (reader, _) = endpoint.tcp.relay_halves();
                let socket = reader.as_ref();
                // Winsock may surface a reset only on a receive operation.
                #[cfg(windows)]
                if let Ok(Err(e)) = timeout(Duration::from_millis(5), socket.peek(&mut [0])).await {
                    return e;
                }
                match socket.take_error() {
                    Ok(None) => continue,
                    Ok(Some(e)) | Err(e) => return e,
                }
            }
        };
        let result = match either(within_deadline(deadline, acquire), abandoned).await {
            Side::First(r) => r,
            Side::Second(_) => {
                app.metrics.queue_abandoned.fetch_add(1, Relaxed);
                return Ok(());
            }
        };
        let assignment = match result {
            Ok(Ok(a)) => a,
            Ok(Err(refusal @ Refusal::Capacity)) => {
                app.metrics.capacity_rejected.fetch_add(1, Relaxed);
                return Err(refusal.into());
            }
            Ok(Err(refusal @ Refusal::Queue(reason))) => {
                app.metrics.queue_full.fetch_add(1, Relaxed);
                match reason {
                    "control_queue_full" => {
                        app.metrics.control_queue_full.fetch_add(1, Relaxed);
                    }
                    "data_queue_full" => {
                        app.metrics.data_queue_full.fetch_add(1, Relaxed);
                    }
                    _ => {}
                }
                if app.cfg.log {
                    log_event!(
                        "{}",
                        serde_json::json!({"event":"user_rejected","reason":reason})
                    );
                }
                return Err(refusal.into());
            }
            Err(_) | Ok(Err(Refusal::Expired)) => {
                if pool.state.lock().unwrap().current.is_some() {
                    app.metrics.data_timeout.fetch_add(1, Relaxed);
                } else {
                    app.metrics.control_timeout.fetch_add(1, Relaxed);
                }
                return Err(ops::Failure::Timeout.into());
            }
        };
        // A queued request can cross a control generation before assignment.
        if history_epoch.is_some_and(|old| old != pool.route_epoch.load(Relaxed)) {
            history_epoch = refresh(&mut endpoint);
        }
        let mut assignment = assignment;
        if app.cfg.wan_fast
            && !interactive
            && pool.live_lanes.load(Relaxed) <= (app.cfg.sessions / 3).clamp(8, 12)
            && let Some(path) = endpoint
                .history
                .as_ref()
                .and_then(|h| h.solo_path(endpoint.upload_history.as_deref()))
        {
            pool.prefer_idle(&mut assignment, &path);
        }
        let compact = assignment.link.session.supports_hints();
        let opened = if compact {
            assignment.link.session.open_for_write()
        } else {
            match within_deadline(deadline, assignment.link.session.open()).await {
                Ok(result) => result,
                Err(elapsed) => {
                    app.metrics.data_timeout.fetch_add(1, Relaxed);
                    return Err(elapsed.into());
                }
            }
        };
        assignment.check_open(&opened);
        // Opening a stream can complete on the same poll as the timeout.
        // Dropping it here resets it before the target or any user bytes go out.
        if Instant::now() >= deadline {
            app.metrics.data_timeout.fetch_add(1, Relaxed);
            return Err(ops::Failure::Timeout.into());
        }
        if let Ok(st) = opened
            && pool.owns(&assignment.link.epoch)
        {
            let elapsed = accepted.elapsed().as_micros() as u64;
            app.metrics.assignment_us_max.fetch_max(elapsed, Relaxed);
            #[cfg(feature = "diagnostics")]
            if app.trace
                && let Ok(addr) = endpoint.tcp.peer_addr()
            {
                trace_line!(
                    "INGRESS_US {} {} {elapsed}",
                    addr.port(),
                    crate::ops::event_us()
                );
            }
            app.metrics.assignment_count.fetch_add(1, Relaxed);
            // Once the prelude starts, never replay a target or user bytes.
            let mut solo_trial = None;
            let adaptive = endpoint.history.is_some();
            let first_trial = endpoint
                .history
                .as_ref()
                .filter(|h| app.cfg.stripe_first && h.first_trial_pending());
            let upload_history = endpoint
                .upload_history
                .as_ref()
                .filter(|_| assignment.link.stripe_upload);
            let slow_trial = endpoint
                .history
                .as_ref()
                .filter(|h| h.slow_trial_pending())
                .or_else(|| upload_history.filter(|h| h.slow_trial_pending()));
            let side = endpoint
                .history
                .as_ref()
                .is_none_or(|h| {
                    if app.cfg.wan_fast
                        && pool.live_lanes.load(Relaxed) <= (app.cfg.sessions / 3).clamp(8, 12)
                        && (!h.avoid_speculative_pair()
                            || upload_history.is_some_and(|u| !u.avoid_speculative_pair())
                            // An isolated request can use an idle companion
                            // even after a streak of small responses.
                            || (app.cfg.sessions >= 12 && pool.live_lanes.load(Relaxed) == 1
                                && h.allow_idle_pair()))
                    {
                        return match h
                            .fast_wan(upload_history.map(Arc::as_ref), &assignment.link.path)
                        {
                            stripe::FastWan::Pair => true,
                            stripe::FastWan::Solo => false,
                            stripe::FastWan::Probe(guard) => {
                                solo_trial = Some(guard);
                                false
                            }
                        };
                    }
                    first_trial.is_some()
                        || slow_trial.is_some()
                        || h.expects_bulk(app.cfg.lossy_wan)
                        || upload_history.is_some_and(|up| up.expects_bulk(app.cfg.lossy_wan))
                })
                .then(|| pool.companion(&assignment.link, adaptive))
                .flatten()
                .and_then(|other| {
                    let open = || {
                        let opened = other.link.session.open_for_write();
                        other.check_open(&opened);
                        opened.ok()
                    };
                    let lane = match (first_trial, slow_trial) {
                        (Some(history), _) => history.open_first_trial(open),
                        (None, Some(history)) => history.open_slow_trial(open),
                        (None, None) => open(),
                    }?;
                    Some((other, lane))
                });
            let duplex = assignment.link.stripe_upload
                && side
                    .as_ref()
                    .is_some_and(|(other, _)| other.link.stripe_upload);
            let (early, body) = within_deadline(Instant::now() + app.cfg.prelude_timeout, async {
                if let Some((_, lane)) = &side {
                    return stripe::send_prelude(
                        app,
                        &st,
                        lane,
                        duplex,
                        &mut endpoint.tcp,
                        target,
                        compact,
                    )
                    .await;
                }
                relay::prelude(&st, &mut endpoint.tcp, target, app.cfg.proxy, compact).await
            })
            .await??;
            app.metrics.sent.fetch_add(early as u64, Relaxed);
            endpoint.early_bytes = early;
            if adaptive {
                endpoint.carrier_path = Some(assignment.link.path.clone());
                endpoint.companion_path = side
                    .as_ref()
                    .map(|(other, _)| Arc::downgrade(&other.link.path));
            }
            if duplex {
                endpoint.upload_prefix = body;
            }
            break (assignment, st, side, duplex, solo_trial);
        }
        drop(assignment);
        if Instant::now() >= deadline {
            app.metrics.data_timeout.fetch_add(1, Relaxed);
            return Err(ops::Failure::Timeout.into());
        }
        sleep(Duration::from_millis(5)).await;
    };
    #[cfg(feature = "diagnostics")]
    if app.trace {
        let id = app
            .sessions
            .lock()
            .unwrap()
            .iter()
            .position(|v| v.session.as_ptr() == Arc::as_ptr(&assignment.link.session));
        if let (Ok(addr), Some(id)) = (endpoint.tcp.peer_addr(), id) {
            trace_line!("ASSIGN {} {id}", addr.port());
        }
    }
    let mut stop = app.halt.token();
    let extra = side.as_ref().map(|(_, lane)| lane);
    let lanes = [
        Some(&assignment.link.downloads),
        side.as_ref().map(|(other, _)| &other.link.downloads),
    ];
    // Keep one bridge in the forwarding task, including while racing
    // cancellation and the loss of either striped carrier.
    let work = pin!(relay::bridge(
        endpoint,
        &stream,
        stop.clone(),
        app,
        extra.filter(|_| duplex),
        extra,
        lanes,
    ));
    if let Some((other, _)) = &side {
        // A read on one carrier cannot detect loss of the idle partner.
        let lost = either(
            assignment.link.session.closed(),
            other.link.session.closed(),
        );
        match stop.until(either(work, lost)).await? {
            Side::First(result) => result?,
            Side::Second(_) => return Err("stripe carrier lost".into()),
        }
    } else {
        stop.until(work).await??;
    }
    Ok(())
}
type Ip = std::net::IpAddr;
pub(super) type IpCounts = Arc<Mutex<std::collections::HashMap<Ip, usize>>>;

struct IpLease(IpCounts, Ip);
impl Drop for IpLease {
    fn drop(&mut self) {
        let mut counts = self.0.lock().unwrap();
        let std::collections::hash_map::Entry::Occupied(mut entry) = counts.entry(self.1) else {
            unreachable!("active IP lease has no counter");
        };
        if *entry.get() == 1 {
            entry.remove();
        } else {
            *entry.get_mut() -= 1;
        }
    }
}

struct Admission {
    _slot: tokio::sync::OwnedSemaphorePermit,
    _ip: Option<IpLease>,
}
fn admit(
    slots: &Arc<Semaphore>,
    counts: &IpCounts,
    peer: Ip,
    limit: Option<usize>,
) -> Option<Admission> {
    let slot = slots.clone().try_acquire_owned().ok()?;
    let lease = if let Some(max) = limit {
        let ip = source(peer);
        let mut table = counts.lock().unwrap();
        let count = table.entry(ip).or_default();
        if *count >= max {
            return None;
        }
        *count += 1;
        Some(IpLease(counts.clone(), ip))
    } else {
        None
    };
    Some(Admission {
        _slot: slot,
        _ip: lease,
    })
}

#[test]
fn control_replacement_must_arrive_within_the_handoff_window() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (_app, first, late) = resume::tests::wsmux_pair("control-cutoff").await;
            let (tx, mut rx) = mpsc::channel(1);
            tokio::time::pause();
            for (seconds, up) in [(3, first), (5, late)] {
                let mut waiting = pin!(wait_for_control(&mut rx, Instant::now()));
                assert!(timeout(Duration::ZERO, &mut waiting).await.is_err());
                tokio::time::advance(Duration::from_secs(seconds)).await;
                tx.try_send((up.framed().unwrap(), None)).unwrap();
                if seconds == 3 {
                    assert!(waiting.await.unwrap().is_some());
                } else {
                    assert!(
                        waiting.await.is_err(),
                        "accepted an expired control replacement"
                    );
                }
            }
        });
}

#[test]
fn only_a_quiet_control_owner_can_be_replaced() {
    let slot = Control::default();
    let first = slot.activate(slot.reserve().unwrap(), true).unwrap();
    assert!(slot.reserve().is_none());
    let ago = Instant::now().checked_sub(Duration::from_secs(5)).unwrap();
    slot.owner.lock().unwrap().as_mut().unwrap().heard = ago;
    let pending = slot.reserve().unwrap();
    assert!(slot.reserve().is_none());
    drop(pending);
    let pending = slot.reserve().unwrap();
    first.heard();
    assert!(slot.activate(pending, true).is_none());
    assert!(slot.reserve().is_none());
    slot.owner.lock().unwrap().as_mut().unwrap().heard = ago;
    let second = slot.activate(slot.reserve().unwrap(), true).unwrap();
    drop(first);
    assert!(slot.reserve().is_none());
    drop(second);
    assert!(slot.reserve().is_some());
}

#[test]
fn verified_sources_are_grouped_and_bounded() {
    let list = Verified::default();
    list.remember("2001:db8::1".parse().unwrap());
    assert_eq!(
        source("2001:db8::1".parse().unwrap()),
        source("2001:db8::2".parse().unwrap())
    );
    assert!(!list.contains("2001:db8::2".parse().unwrap()));
    assert!(!list.contains("2001:db8:0:1::1".parse().unwrap()));
    for n in 0..64u8 {
        list.remember(Ip::from([192, 0, 2, n]));
    }
    assert!(!list.contains("2001:db8::1".parse().unwrap()));
    assert!(list.contains("::ffff:192.0.2.9".parse().unwrap()));
}

#[test]
fn admission_releases_rejected_and_completed_slots() {
    let slots = Arc::new(Semaphore::new(2));
    let counts = IpCounts::default();
    let ip = "127.0.0.1".parse().unwrap();
    let first = admit(&slots, &counts, ip, Some(1)).unwrap();
    assert!(
        admit(
            &slots,
            &counts,
            "::ffff:127.0.0.1".parse().unwrap(),
            Some(1)
        )
        .is_none()
    );
    let second = admit(&slots, &counts, "127.0.0.2".parse().unwrap(), Some(1)).unwrap();
    assert!(admit(&slots, &counts, ip, None).is_none());
    drop((first, second));
    assert!(counts.lock().unwrap().is_empty());
    assert_eq!(slots.available_permits(), 2);
}

#[test]
fn shared_ip_counter_survives_until_the_last_lease() {
    let slots = Arc::new(Semaphore::new(4));
    let counts = IpCounts::default();
    let ip = Ip::from([192, 0, 2, 1]);
    let mapped = "::ffff:192.0.2.1".parse().unwrap();
    let first = admit(&slots, &counts, ip, Some(2)).unwrap();
    let second = admit(&slots, &counts, mapped, Some(2)).unwrap();
    assert!(admit(&slots, &counts, ip, Some(2)).is_none());
    let exempt = admit(&slots, &counts, ip, None).unwrap();
    assert_eq!(counts.lock().unwrap()[&ip], 2);
    drop(second);
    assert_eq!(counts.lock().unwrap()[&ip], 1);
    let replacement = admit(&slots, &counts, mapped, Some(2)).unwrap();
    drop((first, replacement));
    assert!(counts.lock().unwrap().is_empty());
    drop(exempt);
    assert_eq!(slots.available_permits(), 4);
}

#[test]
fn user_admission_shares_ipv6_prefixes_and_mapped_ipv4_addresses() {
    let counts = IpCounts::default();
    let first_map = Arc::new(Semaphore::new(4));
    let other_map = Arc::new(Semaphore::new(4));
    let admit_to = |slots, ip: &str| admit(slots, &counts, ip.parse().unwrap(), Some(1));

    let first = admit_to(&first_map, "2001:db8:1::1").unwrap();
    assert!(admit_to(&other_map, "2001:db8:1::2").is_none());
    assert_eq!(other_map.available_permits(), 4);
    let _separate_prefix = admit_to(&other_map, "2001:db8:1:1::2").unwrap();
    drop(first);
    let _next = admit_to(&other_map, "2001:db8:1::2").unwrap();

    let _ipv4 = admit_to(&first_map, "192.0.2.1").unwrap();
    assert!(admit_to(&other_map, "::ffff:192.0.2.1").is_none());
    assert!(admit_to(&other_map, "192.0.2.2").is_some());
}

struct Mapping {
    histories: Mutex<(stripe::Histories, stripe::Histories)>,
    target: relay::TargetPrelude,
    waiting: AtomicUsize,
    users: Arc<Semaphore>,
    users_per_ip: Option<usize>,
    dual_stack: bool,
}

struct SourceLoad {
    v4: Option<usize>,
    v6: Option<usize>,
}

impl SourceLoad {
    // Sample the shared counters once, independently of the number of mappings.
    fn snapshot(allowed: &[Ip], counts: &IpCounts) -> Option<Self> {
        if allowed.is_empty() {
            return None;
        }
        let mut load = Self { v4: None, v6: None };
        let counts = counts.lock().unwrap();
        for &ip in allowed {
            let key = source(ip);
            let used = counts.get(&key).copied().unwrap_or(0);
            let least = if key.is_ipv4() {
                &mut load.v4
            } else {
                &mut load.v6
            };
            *least = Some(used.min(least.unwrap_or(used)));
        }
        Some(load)
    }

    fn blocked(&self, listener: Ip, dual_stack: bool, cap: Option<usize>) -> bool {
        let available = |load: Option<usize>| load.is_some_and(|used| cap.is_none_or(|n| used < n));
        if listener.to_canonical().is_ipv4() {
            !available(self.v4)
        } else {
            !(available(self.v6) || (dual_stack && available(self.v4)))
        }
    }
}

pub(super) struct Readiness {
    pool: Arc<Pool>,
    maps: Vec<(SocketAddr, Arc<Mapping>)>,
}

#[derive(serde::Serialize)]
pub(super) struct AdmissionSnapshot {
    available_lanes: usize,
    queued: usize,
    queue_full: bool,
    blocked_maps: Vec<SocketAddr>,
}

impl Readiness {
    pub(super) fn snapshot(&self, app: &App) -> AdmissionSnapshot {
        let state = self.pool.state.lock().unwrap();
        let available_lanes = state.current.as_ref().map_or(0, |epoch| {
            let lanes: usize = state
                .entries
                .iter()
                .filter(|entry| entry.link.ready_for(epoch))
                .map(|entry| {
                    app.cfg
                        .per
                        .saturating_sub(entry.link.assigned.load(Relaxed))
                })
                .sum();
            epoch.agreed.map_or(lanes, |capacity| {
                lanes.min(
                    capacity
                        .users
                        .saturating_sub(self.pool.live_lanes.load(Relaxed)),
                )
            })
        });
        let queued = state.waiters.len();
        drop(state);
        let queue_full = queued >= app.cfg.queue_limit.min(app.budget.users);
        let sources = SourceLoad::snapshot(&app.cfg.map_sources, &app.user_ips);
        let blocked_maps = self
            .maps
            .iter()
            .filter_map(|(addr, map)| {
                (map.users.available_permits() == 0
                    || sources.as_ref().is_some_and(|load| {
                        load.blocked(addr.ip(), map.dual_stack, map.users_per_ip)
                    })
                    || map.waiting.load(Relaxed) >= app.cfg.queue_per_map)
                    .then_some(*addr)
            })
            .collect();

        AdmissionSnapshot {
            available_lanes,
            queued,
            queue_full,
            blocked_maps,
        }
    }
}

enum Connection {
    User(relay::Endpoint, Arc<Mapping>),
    Carrier(Tcp, Admission),
}

async fn listen(app: Arc<App>, pool: Arc<Pool>, listener: Listener, target: Option<Arc<Mapping>>) {
    let mut tasks = JoinSet::new();
    // Keep the aggregate FD guard, reserving room for carriers and control.
    let pending = Arc::new(Semaphore::new(app.budget.pending));
    let size = app
        .budget
        .pending
        .saturating_sub(carrier_limit(app.cfg.sessions) + 1)
        .max(1);
    // Carve out the reserve within the FD budget even at full carrier load.
    let reserve = (size / 2).min(8);
    let public = size - reserve;
    let handshakes = Arc::new(Semaphore::new(public));
    let returning = Arc::new(Semaphore::new(reserve));
    let peers = IpCounts::default();
    let halt = app.halt.token();
    let mut pressure = app.pressure.subscribe();
    loop {
        let mut ctx = scope(app.halt.token(), 31536000);
        let accept = async {
            if target.is_none() {
                return listener.accept(&mut ctx).await;
            }
            loop {
                // Invalidate a pending accept when headroom disappears.
                if *pressure.borrow_and_update() {
                    if app.halt.token().until(pressure.changed()).await.is_err() {
                        return Err(std::io::ErrorKind::Interrupted.into());
                    }
                } else if let Side::Second(socket) =
                    either(pressure.changed(), listener.accept(&mut ctx)).await
                {
                    return socket;
                }
            }
        };
        let socket = if tasks.is_empty() {
            accept.await
        } else {
            match either(tasks.join_next(), accept).await {
                Side::First(done) => {
                    if let Some(Err(e)) = done {
                        log_event!("task error {e}")
                    };
                    continue;
                }
                Side::Second(v) => v,
            }
        };
        let tcp = match socket {
            Ok(tcp) => tcp,
            Err(_) if halt.requested() => break,
            Err(e) => {
                if cfg!(target_os = "linux") && matches!(e.raw_os_error(), Some(23 | 24)) {
                    descriptors::set_pressure(&app, true);
                    let errors = app.metrics.fd_errors.fetch_add(1, Relaxed) + 1;
                    if errors.is_power_of_two() {
                        log_event!(
                            "{}",
                            serde_json::json!({"event":"fd_accept_error","count":errors,
                                "errno":e.raw_os_error(),"hub":target.is_none()})
                        );
                    }
                }
                sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let accepted = Instant::now();
        let Ok(peer) = tcp.peer_addr() else { continue };
        let (resource, connection, user) = match &target {
            Some(addr) => {
                if !app.cfg.map_sources.is_empty()
                    && !app.cfg.map_sources.contains(&peer.ip().to_canonical())
                {
                    app.metrics.map_source_rejected.fetch_add(1, Relaxed);
                    continue;
                }
                let endpoint = relay::Endpoint::new(tcp, true);
                let Some(user) = admit(&addr.users, &app.user_ips, peer.ip(), addr.users_per_ip)
                else {
                    app.metrics.capacity_rejected.fetch_add(1, Relaxed);
                    continue;
                };
                (
                    app.users.clone(),
                    Connection::User(endpoint, addr.clone()),
                    Some(user),
                )
            }
            None => {
                let lease = admit(
                    &handshakes,
                    &peers,
                    peer.ip(),
                    Some((public / 2).clamp(1, 16)),
                )
                .or_else(|| {
                    pool.verified
                        .contains(peer.ip())
                        .then(|| admit(&returning, &peers, peer.ip(), None))
                        .flatten()
                });
                let Some(lease) = lease else {
                    continue;
                };
                (pending.clone(), Connection::Carrier(tcp, lease), None)
            }
        };
        let Ok(permit) = resource.try_acquire_owned() else {
            if target.is_some() {
                app.metrics.capacity_rejected.fetch_add(1, Relaxed);
            }
            continue;
        };
        if target.is_some() && app.users.available_permits() == 0 {
            app.metrics.saturated.notify_one();
        }
        // Check after reserving so a drain cannot miss an accepted user.
        if target.is_some() && app.in_maintenance() {
            app.metrics.maintenance_rejected.fetch_add(1, Relaxed);
            continue;
        }
        if target.is_some() && !app.resources.admit() {
            app.metrics.capacity_rejected.fetch_add(1, Relaxed);
            continue;
        }
        let (cfg, pool) = (app.clone(), pool.clone());
        app.pool.spawn(&mut tasks, target.is_some(), async move {
            let _lease = (permit, user);
            let stage = match &connection {
                Connection::User(..) => "forward",
                Connection::Carrier(..) => "handshake",
            };
            let response = match connection {
                Connection::User(endpoint, addr) => cfg
                    .halt
                    .token()
                    .until(pin!(forward(
                        &cfg,
                        &pool,
                        endpoint,
                        &addr,
                        peer.ip(),
                        accepted
                    )))
                    .await
                    .unwrap_or(Ok(())),
                Connection::Carrier(tcp, lease) => {
                    // Keep the handshake state out of forwarding tasks.
                    Box::pin(incoming(&cfg, &pool, tcp, lease)).await
                }
            };
            if let Err(error) = response {
                cfg.metrics
                    .connection_error(stage, error.as_ref(), cfg.cfg.log);
            }
        });
        if halt.requested() {
            break;
        }
    }
    finish(&mut tasks).await
}
async fn supervise_listeners(tasks: &mut JoinSet<()>, mut halt: Stop, pool: &Pool) -> Result<()> {
    loop {
        match either(
            halt.cancelled(),
            timeout(Duration::from_secs(5), tasks.join_next()),
        )
        .await
        {
            Side::First(()) => return Ok(()),
            Side::Second(Ok(done)) => {
                // A listener can observe shutdown before this task is polled.
                if halt.requested() {
                    return Ok(());
                }
                if let Some(Err(error)) = done {
                    return Err(error.into());
                }
                return Err("server listener or feedback task exited unexpectedly".into());
            }
            Side::Second(Err(_)) => {
                pool.check_rates();
                pool.retire_idle(Instant::now());
            }
        }
    }
}

pub async fn serve(app: Arc<App>) -> Result<()> {
    let mut sockets = vec![(Listener::bind(app.cfg.hub).await?, None)];
    let default_map_limit = if app.cfg.maps.len() > 1 {
        app.budget.users.div_ceil(2)
    } else {
        app.budget.users
    };
    let map_limit = app
        .cfg
        .users_per_map
        .unwrap_or(default_map_limit)
        .min(app.budget.users);
    let mut maps = Vec::with_capacity(app.cfg.maps.len());
    for (addr, target) in &app.cfg.maps {
        let listener = Listener::bind(*addr).await?;
        let mapping = Arc::new(Mapping {
            histories: Default::default(),
            target: relay::TargetPrelude::new(target)?,
            // If the OS cannot report IPV6_V6ONLY, avoid declaring an
            // otherwise usable wildcard listener blocked on that basis.
            dual_stack: !app.cfg.map_sources.is_empty()
                && addr.is_ipv6()
                && addr.ip().is_unspecified()
                && !listener.only_v6().unwrap_or(false),
            users_per_ip: app.cfg.users_per_ip.or_else(|| {
                (!addr.ip().to_canonical().is_loopback()).then_some(app.budget.users.div_ceil(2))
            }),
            waiting: AtomicUsize::new(0),
            users: Arc::new(Semaphore::new(map_limit)),
        });
        sockets.push((listener, Some(mapping.clone())));
        maps.push((*addr, mapping));
    }
    let pool = Arc::new(Pool {
        plain_wan: app.cfg.wan_fast && matches!(app.cfg.credentials().security, Security::WsMux),
        live_lanes: app.metrics.live_lanes.clone(),
        load_aware: app.cfg.load_aware,
        adaptive_scheduler: app.cfg.adaptive_scheduler,
        lossy_wan: app.cfg.lossy_wan,
        wan_cold_burst: app.cfg.wan_cold_burst,
        changed: app.carrier_changed.clone(),
        ..Pool::default()
    });
    let _ = app.metrics.server_readiness.set(Readiness {
        pool: pool.clone(),
        maps,
    });
    let mut tasks = JoinSet::new();
    #[cfg(target_os = "linux")]
    if pool.load_aware || app.cfg.stripe_adaptive || app.cfg.adaptive_pacing {
        tasks.spawn(feedback::run(app.clone(), pool.clone()));
    }
    for (socket, target) in sockets {
        tasks.spawn(listen(app.clone(), pool.clone(), socket, target));
    }
    if app.cfg.log {
        log_event!(r#"{{"event":"listening"}}"#);
    }
    supervise_listeners(&mut tasks, app.halt.token(), &pool).await?;
    finish(&mut tasks).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_capacity_uses_shared_admission_buckets() {
        let counts = IpCounts::default();
        let slots = Arc::new(Semaphore::new(4));
        let v4 = "127.0.0.1".parse().unwrap();
        let v6 = "2001:db8::1".parse().unwrap();
        let aliases = [
            "::ffff:127.0.0.1".parse().unwrap(),
            "2001:db8::2".parse().unwrap(),
        ];
        let first = admit(&slots, &counts, v4, Some(1)).unwrap();
        assert!(SourceLoad::snapshot(&[], &counts).is_none());
        let load = SourceLoad::snapshot(&aliases, &counts).unwrap();
        assert!(load.blocked(v4, false, Some(1)));
        assert!(!load.blocked(v6, false, Some(1)));
        let _second = admit(&slots, &counts, v6, Some(1)).unwrap();
        let load = SourceLoad::snapshot(&aliases, &counts).unwrap();
        assert!(load.blocked(v6, false, Some(1)));
        drop(first);
        let load = SourceLoad::snapshot(&aliases, &counts).unwrap();
        assert!(!load.blocked(v4, false, Some(1)));
        let any6 = "::".parse().unwrap();
        assert!(load.blocked(any6, false, Some(1)));
        assert!(!load.blocked(any6, true, Some(1)));
        let only_v4 = SourceLoad::snapshot(&[v4], &counts).unwrap();
        assert!(only_v4.blocked(v6, false, None));
        assert!(!only_v4.blocked(any6, true, None));
    }

    #[test]
    fn listener_failure_ends_service_but_requested_stop_is_clean() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Pool::default();
                let halt = owner();
                let mut tasks = JoinSet::new();
                tasks.spawn(std::future::pending::<()>());
                tasks.spawn(async {});
                assert!(
                    supervise_listeners(&mut tasks, halt.token(), &pool)
                        .await
                        .is_err()
                );
                tasks.spawn(async { panic!("listener failed") });
                let err = supervise_listeners(&mut tasks, halt.token(), &pool)
                    .await
                    .unwrap_err();
                assert!(
                    err.downcast_ref::<tokio::task::JoinError>()
                        .unwrap()
                        .is_panic()
                );
                halt.request_stop();
                supervise_listeners(&mut tasks, halt.token(), &pool)
                    .await
                    .unwrap();
                tasks.shutdown().await;
            });
    }

    #[test]
    fn separate_mapping_queues_release_cancelled_waiters() {
        runtime(RuntimeConfig::new(1, 4).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Pool::default();
                let deadline = Instant::now() + Duration::from_secs(1);
                let a = AtomicUsize::new(0);
                let b = AtomicUsize::new(0);
                {
                    let mut first = pin!(pool.acquire_for(1, 2, &a, 1, deadline));
                    assert!(
                        timeout(Duration::from_millis(10), &mut first)
                            .await
                            .is_err()
                    );
                    assert!(matches!(
                        pool.acquire_for(1, 2, &a, 1, deadline).await,
                        Err(Refusal::Queue("mapping_queue_full"))
                    ));
                    let mut other = pin!(pool.acquire_for(1, 2, &b, 1, deadline));
                    assert!(
                        timeout(Duration::from_millis(10), &mut other)
                            .await
                            .is_err()
                    );
                    assert_eq!(pool.waiting.load(Relaxed), 2);
                }
                assert_eq!(
                    pool.waiting.load(Relaxed) + a.load(Relaxed) + b.load(Relaxed),
                    0
                );
            });
    }

    #[test]
    fn adaptive_spread_is_bounded_and_preserves_legacy_limits() {
        assert_eq!(spread_limit(false, usize::MAX), 8);
        assert_eq!(spread_limit(true, 0), 8);
        assert_eq!(spread_limit(true, 8), 10);
        assert_eq!(spread_limit(true, 15), 17);
        assert_eq!(spread_limit(true, 16), 20);
        assert_eq!(spread_limit(true, usize::MAX), 32);
    }

    #[test]
    fn exact_ranking_stops_at_the_first_perfect_candidate() {
        let ranks = [
            (true, 0, 0, 0),
            (false, 0, 0, 1),
            (false, 0, 0, 0),
            (false, 0, 0, 0),
        ];
        let mut choices = ranks.into_iter().enumerate().map(|(i, key)| (key, i));
        assert_eq!(best_exact(&mut choices), Some(2));
        assert_eq!(choices.next().unwrap().1, 3);
        assert_eq!(
            best_exact([(ranks[1], 4), (ranks[1], 5)].into_iter()),
            Some(4)
        );
        assert_eq!(best_exact(std::iter::empty()), None);
    }

    #[test]
    fn growth_is_bounded_and_precedes_saturation() {
        for target in [32, 128] {
            assert_eq!(spare_count(8 * target, 8, target), 0);
            assert_eq!(spare_count(8 * target + 1, 8, target), 1);
            assert_eq!(spare_count(32 * target, 8, target), 4);
            assert_eq!(spare_count(32 * target, 32, target), 0);
        }
    }

    // Leave the remote socket open without starting its smux driver.
    async fn quiet_link(epoch: &Arc<Epoch>, timed: bool) -> (Entry, ws::Upgraded) {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mut ctx = scope(epoch.generation.end.token(), 5);
        let mut peer_ctx = scope(epoch.generation.end.token(), 5);
        let a = Tcp::connect(listener.local_addr().unwrap(), &mut ctx)
            .await
            .unwrap();
        let b = listener.accept(&mut peer_ctx).await.unwrap();
        let opts = ws::Options {
            version: Some(Version::V2),
            ..Default::default()
        };
        let peer = tokio::spawn(async move {
            ws::accept(ws::Link::plain(b), "fixture", opts, &mut peer_ctx)
                .await
                .unwrap()
                .admit(true, &mut peer_ctx)
                .await
                .unwrap()
        });
        let up = ws::connect(
            ws::Link::plain(a),
            "test.local",
            "/tunnel/x",
            "fixture",
            opts,
            &mut ctx,
        )
        .await
        .unwrap();
        let mut cfg = MuxConfig::new(Version::V2, false);
        cfg.keepalive = timed.then_some((Duration::from_millis(40), Duration::from_secs(10)));
        let session = Session::start_with_load_tracking(up, Role::Client, cfg, true).unwrap();
        (test_entry(epoch, session), peer.await.unwrap())
    }

    fn test_entry(epoch: &Arc<Epoch>, session: Session) -> Entry {
        Entry {
            link: Arc::new(Carrier {
                path: TcpPath::new(None),
                downloads: AtomicUsize::new(0),
                paired_lanes: AtomicUsize::new(0),
                stripe: false,
                stripe_upload: false,
                session: Arc::new(session),
                epoch: epoch.clone(),
                assigned: AtomicUsize::new(0),
                idle: Notify::new(),
                exhausted: Notify::new(),
            }),
            floor: None,
            can_expand: false,
            slow_setup: false,
            slow_samples: 0,
            idle_since: None,
        }
    }

    #[test]
    fn silent_interactive_lane_is_last_choice_until_confirmed() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (first, _a) = quiet_link(&epoch, false).await;
                let (second, _b) = quiet_link(&epoch, false).await;
                let entries = [first, second];
                let select = || {
                    candidate(
                        &entries,
                        &epoch,
                        1,
                        0,
                        LaneChoice::Interactive { plain_wan: true },
                        true,
                    )
                };
                entries[0].link.path.rtt_us.store(4000, Relaxed);
                assert_eq!(select(), Some(0));
                entries[0].link.path.silent.store(true, Relaxed);
                assert_eq!(select(), Some(1));
                entries[1].link.assigned.store(1, Relaxed);
                assert_eq!(select(), Some(0));
                entries[1].link.assigned.store(0, Relaxed);
                entries[0].link.path.silent.store(false, Relaxed);
                assert_eq!(select(), Some(0));
                for e in entries {
                    e.link.session.shutdown().await.unwrap();
                }
            });
    }

    #[test]
    fn adaptive_idle_tie_prefers_a_stripe_ready_primary() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (mut first, _peer_a) = quiet_link(&epoch, false).await;
                let (mut second, _peer_b) = quiet_link(&epoch, false).await;
                Arc::get_mut(&mut first.link).unwrap().stripe = true;
                Arc::get_mut(&mut second.link).unwrap().stripe = true;
                let entries = [first, second];
                for (penalty, expected) in [(0, 0), (1, 1), (0, 0)] {
                    entries[0].link.path.penalty.store(penalty, Relaxed);
                    let index = candidate(&entries, &epoch, 4, 0, LaneChoice::Any, true).unwrap();
                    assert_eq!(index, expected);
                    assert!(entries[index].link.ready_to_stripe());
                }
            });
    }

    #[test]
    fn long_setup_spreads_healthy_pairs_and_keeps_interactive_slots() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let pool = Pool {
                    load_aware: true,
                    adaptive_scheduler: true,
                    lossy_wan: true,
                    ..Pool::default()
                };
                let mut entries = Vec::new();
                let mut peers = Vec::new();
                for _ in 0..12 {
                    let (mut entry, peer) = quiet_link(&epoch, false).await;
                    Arc::get_mut(&mut entry.link).unwrap().stripe = true;
                    entries.push(entry);
                    peers.push(peer);
                }
                assert_eq!(stripe_start(&entries, 2), 0);
                for e in &mut entries {
                    e.slow_setup = true;
                }
                entries[0].link.path.rtt_us.store(20_000, Relaxed);
                assert_eq!(stripe_start(&entries, 2), 0);
                entries[0].link.path.rtt_us.store(160_000, Relaxed);
                let links: Vec<_> = entries.iter().map(|e| e.link.clone()).collect();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries = entries;
                }
                for expected in (0..10).chain([0]) {
                    let primary = pool.acquire(4, 8).await.unwrap();
                    assert!(Arc::ptr_eq(&primary.link, &links[expected]));
                    let pair = pool.companion(&primary.link, true).unwrap();
                    assert!(Arc::ptr_eq(&pair.link, &links[(expected + 1) % 10]));
                }
                let first = pool.acquire(4, 8).await.unwrap();
                let concurrent = pool.acquire(4, 8).await.unwrap();
                assert!(Arc::ptr_eq(&concurrent.link, &links[0]));
                assert_eq!(pool.state.lock().unwrap().serial_turn, 0);
                drop((first, concurrent));
                let next = pool.acquire(4, 8).await.unwrap();
                assert!(Arc::ptr_eq(&next.link, &links[0]));
            });
    }

    #[test]
    fn plain_wan_prefers_a_clean_spare_over_retransmitting_partners() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let pool = Pool {
                    plain_wan: true,
                    adaptive_scheduler: true,
                    lossy_wan: true,
                    ..Pool::default()
                };
                let mut entries = Vec::new();
                let mut peers = Vec::new();
                for _ in 0..12 {
                    let (mut entry, peer) = quiet_link(&epoch, false).await;
                    Arc::get_mut(&mut entry.link).unwrap().stripe = true;
                    entries.push(entry);
                    peers.push(peer);
                }
                let primary = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries = entries;
                    pool.assign(&mut state.entries[0])
                };
                for (retrans, expected) in [(0, 1), (1, 10), (0, 1)] {
                    let target = {
                        let state = pool.state.lock().unwrap();
                        for entry in &state.entries[1..10] {
                            entry.link.path.recent_retrans.store(retrans, Relaxed);
                        }
                        state.entries[expected].link.clone()
                    };
                    let pair = pool.companion(&primary.link, true).unwrap();
                    assert!(Arc::ptr_eq(&target, &pair.link));
                }
            });
    }

    #[test]
    fn wan_adaptive_striping_uses_idle_carriers_but_preserves_one_spare() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                for (lossy_wan, expected) in [(false, 1), (true, 3)] {
                    let (epoch, _requests) = wan_epoch();
                    let pool = Pool {
                        lossy_wan,
                        ..Pool::default()
                    };
                    let mut entries = Vec::new();
                    let mut peers = Vec::new();
                    for _ in 0..8 {
                        let (mut entry, peer) = quiet_link(&epoch, false).await;
                        Arc::get_mut(&mut entry.link).unwrap().stripe = true;
                        entries.push(entry);
                        peers.push(peer);
                    }
                    let primaries: Vec<_> = {
                        let mut state = pool.state.lock().unwrap();
                        state.current = Some(epoch);
                        state.entries = entries;
                        state.entries[..4]
                            .iter_mut()
                            .map(|entry| pool.assign(entry))
                            .collect()
                    };
                    let pairs: Vec<_> = primaries
                        .iter()
                        .filter_map(|primary| pool.companion(&primary.link, true))
                        .collect();
                    assert_eq!(pairs.len(), expected);
                    assert_eq!(pool.paired.load(Relaxed), expected);
                    assert_eq!(
                        pool.state
                            .lock()
                            .unwrap()
                            .entries
                            .iter()
                            .filter(|entry| entry.link.assigned.load(Relaxed) == 0)
                            .count(),
                        4 - expected
                    );
                    drop(pairs);
                    assert_eq!(pool.paired.load(Relaxed), 0);
                    drop((primaries, peers));
                }
            });
    }

    #[test]
    fn moving_solo_reservation_requires_a_healthy_idle_lane_and_preserves_counts() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (first, _a) = quiet_link(&epoch, false).await;
                let (mut fast, _b) = quiet_link(&epoch, false).await;
                Arc::get_mut(&mut fast.link).unwrap().stripe = true;
                let path = fast.link.path.clone();
                let original = first.link.clone();
                let pool = Pool::default();
                let (mut primary, busy) = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.extend([first, fast]);
                    (
                        pool.assign(&mut state.entries[0]),
                        pool.assign(&mut state.entries[1]),
                    )
                };
                pool.prefer_idle(&mut primary, &path);
                assert!(Arc::ptr_eq(&primary.link, &original));
                drop(busy);
                path.silent.store(true, Relaxed);
                pool.prefer_idle(&mut primary, &path);
                assert!(Arc::ptr_eq(&primary.link, &original));
                path.silent.store(false, Relaxed);
                pool.prefer_idle(&mut primary, &path);
                assert!(Arc::ptr_eq(&primary.link.path, &path));
                assert_eq!(original.assigned.load(Relaxed), 0);
                assert_eq!(primary.link.assigned.load(Relaxed), 1);
                assert_eq!(pool.live_lanes.load(Relaxed), 1);
                drop(primary);
                assert_eq!(epoch.assigned.load(Relaxed), 0);
                assert_eq!(pool.live_lanes.load(Relaxed), 0);
            });
    }

    #[test]
    fn large_tls_pool_allows_a_third_pair_only_with_idle_headroom() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let pool = Pool {
                    adaptive_scheduler: true,
                    lossy_wan: true,
                    ..Pool::default()
                };
                let mut peers = Vec::new();
                for _ in 0..23 {
                    let (mut e, peer) = quiet_link(&epoch, false).await;
                    Arc::get_mut(&mut e.link).unwrap().stripe = true;
                    pool.state.lock().unwrap().entries.push(e);
                    peers.push(peer);
                }
                pool.state.lock().unwrap().current = Some(epoch);
                let assign = |i: usize| pool.assign(&mut pool.state.lock().unwrap().entries[i]);
                let a = assign(5);
                let x = pool.companion(&a.link, true).unwrap();
                let b = assign(6);
                let y = pool.companion(&b.link, true).unwrap();
                let c = assign(7);
                let spare = pool.state.lock().unwrap().entries[18].link.clone();
                spare.path.penalty.store(1, Relaxed);
                assert!(pool.companion(&c.link, true).is_none());
                spare.path.penalty.store(0, Relaxed);
                c.link.path.peer_penalty.store(1, Relaxed);
                assert!(pool.companion(&c.link, true).is_none());
                c.link.path.peer_penalty.store(0, Relaxed);
                let z = pool.companion(&c.link, true).unwrap();
                let d = assign(8);
                assert!(pool.companion(&d.link, true).is_none());
                assert_eq!(pool.paired.load(Relaxed), 3);
                drop((x, y, z));
                assert_eq!(pool.paired.load(Relaxed), 0);
                assert!(
                    pool.state.lock().unwrap().entries.iter().all(|e| e
                        .link
                        .paired_lanes
                        .load(Relaxed)
                        == 0)
                );
            });
    }

    #[test]
    fn tls_wan_does_not_spend_the_interactive_reserve_on_a_bulk_wave() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let pool = Pool {
                    adaptive_scheduler: true,
                    lossy_wan: true,
                    ..Pool::default()
                };
                let mut entries = Vec::new();
                let mut peers = Vec::new();
                for _ in 0..12 {
                    let (mut e, peer) = quiet_link(&epoch, false).await;
                    Arc::get_mut(&mut e.link).unwrap().stripe = true;
                    entries.push(e);
                    peers.push(peer);
                }
                let active = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries = entries;
                    state.entries[..3]
                        .iter_mut()
                        .map(|e| pool.assign(e))
                        .collect::<Vec<_>>()
                };
                assert!(pool.companion(&active[0].link, true).is_none());
                let mut state = pool.state.lock().unwrap();
                let _others = state.entries[3..11]
                    .iter_mut()
                    .map(|e| pool.assign(e))
                    .collect::<Vec<_>>();
                let pick = |per, lanes| candidate(&state.entries, &epoch, per, 1, lanes, true);
                assert_ne!(pick(2, LaneChoice::Any), Some(11));
                let shared = &state.entries[4].link;
                shared.paired_lanes.store(1, Relaxed);
                assert_eq!(pick(2, LaneChoice::Any), Some(4));
                state.entries[10].link.assigned.store(0, Relaxed);
                assert_eq!(pick(2, LaneChoice::Any), Some(10));
                state.entries[10].link.assigned.store(1, Relaxed);
                shared.assigned.store(2, Relaxed);
                assert_ne!(pick(3, LaneChoice::Any), Some(4));
                shared.assigned.store(1, Relaxed);
                shared.paired_lanes.store(0, Relaxed);
                assert_eq!(pick(1, LaneChoice::Any), Some(11));
                assert_eq!(
                    pick(2, LaneChoice::Interactive { plain_wan: false }),
                    Some(11)
                );
            });
    }

    #[test]
    fn adaptive_stripe_keeps_the_last_healthy_idle_carrier() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (mut first, _first_peer) = quiet_link(&epoch, false).await;
                let (mut spare, _spare_peer) = quiet_link(&epoch, false).await;
                let (mut partner, _partner_peer) = quiet_link(&epoch, false).await;
                for entry in [&mut first, &mut spare, &mut partner] {
                    Arc::get_mut(&mut entry.link).unwrap().stripe = true;
                }
                let pool = Pool {
                    adaptive_scheduler: true,
                    plain_wan: true,
                    lossy_wan: true,
                    ..Pool::default()
                };
                let spare_link = spare.link.clone();
                let primary = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.extend([first, spare, partner]);
                    pool.assign(&mut state.entries[0])
                };
                spare_link.path.silent.store(true, Relaxed);
                assert!(pool.companion(&primary.link, true).is_none());
                spare_link.path.silent.store(false, Relaxed);
                assert!(pool.companion(&primary.link, true).is_some());
            });
    }

    #[test]
    fn stripe_skips_carriers_with_tcp_queue_pressure() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (mut first, _first_peer) = quiet_link(&epoch, false).await;
                let (mut second, _second_peer) = quiet_link(&epoch, false).await;
                let (spare, _spare_peer) = quiet_link(&epoch, false).await;
                Arc::get_mut(&mut first.link).unwrap().stripe = true;
                Arc::get_mut(&mut second.link).unwrap().stripe = true;
                let pool = Pool::default();
                let (primary, partner) = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.extend([first, second, spare]);
                    (
                        pool.assign(&mut state.entries[0]),
                        state.entries[1].link.clone(),
                    )
                };
                for adaptive in [false, true] {
                    assert!(pool.companion(&primary.link, adaptive).is_some());
                    partner.path.penalty.store(1, Relaxed);
                    assert!(pool.companion(&primary.link, adaptive).is_none());
                    partner.path.penalty.store(0, Relaxed);
                    primary.link.path.penalty.store(1, Relaxed);
                    assert!(pool.companion(&primary.link, adaptive).is_none());
                    primary.link.path.penalty.store(0, Relaxed);
                }
            });
    }

    #[test]
    fn closed_carrier_is_ineligible_before_pool_cleanup() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                for load_aware in [false, true] {
                    let (epoch, _requests) = wan_epoch();
                    let (entry, _peer) = quiet_link(&epoch, false).await;
                    let pool = Pool {
                        load_aware,
                        ..Pool::default()
                    };
                    assert!(entry.link.ready_for(&epoch));
                    entry.link.session.close();
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(entry);
                    let result = pool.try_assign(
                        &mut state,
                        1,
                        Instant::now() + Duration::from_secs(1),
                        &mut None,
                        &mut Duration::from_secs(1),
                        Placement::Ordinary,
                    );
                    assert!(matches!(result, Ok(None)), "load_aware={load_aware}");
                    assert!(!state.entries[0].link.ready_for(&epoch));
                    assert_eq!(pool.live_lanes.load(Relaxed), 0);
                }
            });
    }

    #[test]
    fn stripe_skips_recovering_carriers_in_both_scheduling_modes() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                for lossy_wan in [false, true] {
                    let (epoch, _requests) = wan_epoch();
                    let (mut first, _first_peer) = quiet_link(&epoch, false).await;
                    let (mut partner, _partner_peer) = quiet_link(&epoch, false).await;
                    let (spare, _spare_peer) = quiet_link(&epoch, false).await;
                    Arc::get_mut(&mut first.link).unwrap().stripe = true;
                    Arc::get_mut(&mut partner.link).unwrap().stripe = true;
                    let partner_link = partner.link.clone();
                    let pool = Pool {
                        lossy_wan,
                        ..Pool::default()
                    };
                    let (primary, recovering) = {
                        let mut state = pool.state.lock().unwrap();
                        state.current = Some(epoch.clone());
                        state.entries.push(first);
                        for _ in 0..2 {
                            let session = Session::start_managed(
                                Role::Client,
                                MuxConfig::new(Version::V2, false),
                                true,
                                true,
                                |_port| std::future::pending(),
                            )
                            .unwrap();
                            assert!(session.recovering());
                            let mut entry = test_entry(&epoch, session);
                            Arc::get_mut(&mut entry.link).unwrap().stripe = true;
                            state.entries.push(entry);
                        }
                        state.entries.extend([partner, spare]);
                        (
                            pool.assign(&mut state.entries[0]),
                            state.entries[1].link.clone(),
                        )
                    };
                    for adaptive in [false, true] {
                        let companion = pool.companion(&primary.link, adaptive).unwrap();
                        assert!(Arc::ptr_eq(&companion.link, &partner_link));
                        assert_eq!(recovering.assigned.load(Relaxed), 0);
                    }
                    let recovering_primary = {
                        let mut state = pool.state.lock().unwrap();
                        pool.assign(&mut state.entries[1])
                    };
                    for adaptive in [false, true] {
                        assert!(pool.companion(&recovering_primary.link, adaptive).is_none());
                    }
                    drop((primary, recovering_primary));
                    let entries = std::mem::take(&mut pool.state.lock().unwrap().entries);
                    for entry in entries {
                        entry.link.session.shutdown().await.unwrap();
                    }
                }
            });
    }

    #[test]
    fn unavailable_carrier_cannot_replace_the_last_warm_link() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                for recovering in [true, false] {
                    let (epoch, _requests) = wan_epoch();
                    let pool = Pool::default();
                    let (mut warm, _peer) = quiet_link(&epoch, false).await;
                    warm.floor = Some(1);
                    let link = warm.link.clone();
                    let mut other = if recovering {
                        let session = Session::start_managed(
                            Role::Client,
                            MuxConfig::new(Version::V2, false),
                            true,
                            true,
                            |_port| std::future::pending(),
                        )
                        .unwrap();
                        test_entry(&epoch, session)
                    } else {
                        let (other, _peer) = quiet_link(&epoch, false).await;
                        other.link.session.close();
                        other
                    };
                    other.floor = Some(1);
                    {
                        let mut state = pool.state.lock().unwrap();
                        state.current = Some(epoch);
                        state.entries.extend([warm, other]);
                    }
                    let now = Instant::now();
                    pool.retire_idle(now);
                    pool.retire_idle(now + Duration::from_secs(61));
                    assert!(!link.session.is_closed(), "recovering={recovering}");
                    let entries = std::mem::take(&mut pool.state.lock().unwrap().entries);
                    for entry in entries {
                        entry.link.session.shutdown().await.unwrap();
                    }
                }
            });
    }

    #[test]
    fn slow_idle_carriers_retry_at_the_floor_and_retire_above_it() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    assigned: AtomicUsize::new(0),
                    growth_target: None,
                    generation: Generation::new(),
                    ask: mpsc::channel(1).0,
                    capacity: Arc::new(Semaphore::new(0)),
                });
                let pool = Pool::default();
                let now = Instant::now();
                let (mut original, _peer) = quiet_link(&epoch, false).await;
                original.floor = Some(1);
                original.slow_samples = 3;
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(original);
                }
                pool.retire_idle(now);
                pool.retire_idle(now + SLOW_IDLE_RETRY - Duration::from_millis(1));
                assert_eq!(pool.state.lock().unwrap().entries[0].slow_samples, 3);
                pool.retire_idle(now + SLOW_IDLE_RETRY);
                assert_eq!(pool.state.lock().unwrap().entries[0].slow_samples, 0);

                let (mut extra, _extra_peer) = quiet_link(&epoch, false).await;
                extra.floor = Some(1);
                extra.slow_samples = 3;
                pool.state.lock().unwrap().entries.push(extra);
                pool.retire_idle(now + SLOW_IDLE_RETRY);
                assert_eq!(pool.state.lock().unwrap().entries.len(), 1);
            });
    }

    #[test]
    fn exhausted_carrier_leaves_placement_before_its_last_relay_finishes() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask: mpsc::channel(1).0,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(2)),
                });
                let (old, _peer_a) = quiet_link(&epoch, false).await;
                let (fresh, _peer_b) = quiet_link(&epoch, false).await;
                let link = old.link.clone();
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.push(old);
                }
                let active = pool.acquire(8, 8).await.unwrap();
                let failed = pool.acquire(8, 8).await.unwrap();
                failed.check_open(&Err(wssmux_smux::Error::Capacity));
                assert_eq!(pool.state.lock().unwrap().entries.len(), 1);
                failed.check_open(&Err(wssmux_smux::Error::Exhausted));
                drop(failed);
                assert!(pool.state.lock().unwrap().entries.is_empty());
                pool.state.lock().unwrap().entries.push(fresh);
                let next = pool.acquire(8, 8).await.unwrap();
                assert!(!Arc::ptr_eq(&next.link, &link));
                let mut retire = std::pin::pin!(link.retire_after_exhaustion());
                assert!(
                    timeout(Duration::from_millis(10), &mut retire)
                        .await
                        .is_err()
                );
                assert!(link.session.status().error.is_none());
                drop(active);
                timeout(Duration::from_secs(1), &mut retire).await.unwrap();
                assert!(link.session.status().error.is_some());
                next.link.session.shutdown().await.unwrap();
                link.session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn default_placement_breaks_assignment_ties_by_bulk_downloads() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask: mpsc::channel(1).0,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(2)),
                });
                let (busy, _peer_a) = quiet_link(&epoch, false).await;
                let (quiet, _peer_b) = quiet_link(&epoch, false).await;
                let busy_link = busy.link.clone();
                let quiet_link = quiet.link.clone();
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.extend([busy, quiet]);
                    busy_link.path.penalty.store(3, Relaxed);
                    assert_eq!(
                        candidate(
                            &state.entries,
                            state.current.as_ref().unwrap(),
                            4,
                            0,
                            LaneChoice::Any,
                            false,
                        ),
                        Some(1)
                    );
                    busy_link.path.adaptive_delay.store(8, Relaxed);
                    assert_eq!(
                        candidate(
                            &state.entries,
                            state.current.as_ref().unwrap(),
                            4,
                            0,
                            LaneChoice::Any,
                            true
                        ),
                        Some(1),
                    );
                    busy_link.path.adaptive_delay.store(0, Relaxed);
                    busy_link.path.penalty.store(0, Relaxed);
                }
                let mut users = Vec::new();
                for _ in 0..800 {
                    users.push(pool.acquire(512, 8).await.unwrap());
                }
                assert_eq!(busy_link.assigned.load(Relaxed), 400);
                assert_eq!(quiet_link.assigned.load(Relaxed), 400);
                let first = relay::BulkDownload::mark([Some(&busy_link.downloads), None]);
                let second = relay::BulkDownload::mark([Some(&busy_link.downloads), None]);
                let third = relay::BulkDownload::mark([Some(&quiet_link.downloads), None]);
                let next = pool.acquire(512, 8).await.unwrap();
                assert!(Arc::ptr_eq(&next.link, &quiet_link));
                // Assignment count still takes priority over bulk activity.
                let balanced = pool.acquire(512, 8).await.unwrap();
                assert!(Arc::ptr_eq(&balanced.link, &busy_link));
                drop(second);
                // Equal bulk counts preserve stable ordering.
                assert!(Arc::ptr_eq(
                    &pool.acquire(512, 8).await.unwrap().link,
                    &busy_link
                ));
                drop((first, third, next, balanced, users));
                busy_link.session.shutdown().await.unwrap();
                quiet_link.session.shutdown().await.unwrap();
            })
    }

    #[test]
    fn buffered_carrier_yields_new_users_until_its_writer_drains() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask: mpsc::channel(1).0,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(2)),
                });
                let (busy, _peer_a) = quiet_link(&epoch, false).await;
                let (quiet, _peer_b) = quiet_link(&epoch, false).await;
                let busy_link = busy.link.clone();
                let quiet_link = quiet.link.clone();
                let pool = Pool {
                    load_aware: true,
                    ..Pool::default()
                };
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.extend([busy, quiet]);
                }
                let first = pool.acquire(4, 8).await.unwrap();
                let second = pool.acquire(4, 8).await.unwrap();
                let third = pool.acquire(4, 8).await.unwrap();
                drop(first);
                // One assignment on each. Give the quiet carrier one more
                // while the first has a real write awaiting its driver.
                let stream = busy_link.session.open_for_write().unwrap();
                assert_eq!(stream.admit(&vec![0; 65536]).await.unwrap(), 65536);
                assert!(busy_link.session.backlog_band() > 0);
                let fourth = pool.acquire(4, 8).await.unwrap();
                let fifth = pool.acquire(4, 8).await.unwrap();
                assert!(Arc::ptr_eq(&fourth.link, &quiet_link));
                assert!(Arc::ptr_eq(&fifth.link, &quiet_link));
                timeout(Duration::from_secs(3), stream.flush())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(busy_link.session.backlog_band(), 0);
                let mark = relay::BulkDownload::mark([Some(&busy_link.downloads), None]);
                let sixth = pool.acquire(4, 8).await.unwrap();
                assert!(Arc::ptr_eq(&sixth.link, &quiet_link));
                // The ordinary cap still wins over the bulk penalty.
                assert!(Arc::ptr_eq(
                    &pool.acquire(4, 8).await.unwrap().link,
                    &busy_link
                ));
                drop((sixth, mark));
                assert_eq!(busy_link.downloads.load(Relaxed), 0);
                assert!(Arc::ptr_eq(
                    &pool.acquire(4, 8).await.unwrap().link,
                    &busy_link
                ));
                drop((second, third, fourth, fifth));
                busy_link.session.shutdown().await.unwrap();
                quiet_link.session.shutdown().await.unwrap();
            })
    }

    #[test]
    fn prefer_responsive_link_until_full_then_fall_back() {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask: mpsc::channel(1).0,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(2)),
                });
                let (slow, _a) = quiet_link(&epoch, true).await;
                let (other, _b) = quiet_link(&epoch, false).await;
                let slow_link = slow.link.clone();
                let other_link = other.link.clone();
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.extend([slow, other]);
                }
                timeout(Duration::from_secs(3), async {
                    while !slow_link.session.deprioritized() {
                        sleep(Duration::from_millis(5)).await;
                    }
                    let a = pool.acquire(2, 128).await.unwrap();
                    let b = pool.acquire(2, 128).await.unwrap();
                    assert!(Arc::ptr_eq(&a.link, &other_link));
                    assert!(Arc::ptr_eq(&b.link, &other_link));
                    let c = pool.acquire(2, 128).await.unwrap();
                    assert!(Arc::ptr_eq(&c.link, &slow_link));
                    drop(a);
                    assert!(Arc::ptr_eq(
                        &pool.acquire(2, 128).await.unwrap().link,
                        &other_link
                    ));
                })
                .await
                .unwrap();
                slow_link.session.shutdown().await.unwrap();
                other_link.session.shutdown().await.unwrap();
            })
    }

    #[test]
    fn admission_withdraws_only_the_request_it_fulfilled_before_dispatch() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, mut requests) = wan_epoch();
                epoch.capacity.add_permits(1);
                let (entry, _peer) = quiet_link(&epoch, false).await;
                let now = Instant::now();
                for queued in [true, false] {
                    let mut demand = Demand::default();
                    demand.enqueue(now, 1, 1, &epoch, queued);
                    demand.enqueue(now, 2, 1, &epoch, queued);
                    demand.arrived(&entry.link.session);
                    assert!(
                        !requests.try_recv().unwrap().dispatch(now),
                        "fulfilled request sent"
                    );
                    assert!(requests.try_recv().unwrap().dispatch(now));
                }
                entry.link.session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn initial_sync_does_not_duplicate_a_live_carrier_request() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, mut requests) = wan_epoch();
                epoch.capacity.add_permits(2);
                let mut demand = Demand::default();
                let now = Instant::now();
                demand.request(now, 1, 1, &epoch);
                let due = requests.try_recv().unwrap().due;
                let _slot = epoch.capacity.try_acquire().unwrap();
                let session = Arc::new(
                    Session::start_managed(
                        Role::Client,
                        MuxConfig::new(Version::V2, false),
                        true,
                        true,
                        |mut port| async move { port.stop.cancelled().await },
                    )
                    .unwrap(),
                );
                assert!(session.recovering());
                demand.arrived(&session);
                demand.request(now, 1, 1, &epoch);
                assert!(
                    requests.try_recv().is_err(),
                    "duplicate during initial sync"
                );
                demand.request(now, 2, 1, &epoch);
                assert!(
                    requests.try_recv().is_ok(),
                    "additional demand was suppressed"
                );
                demand.request(due, 1, 1, &epoch);
                assert!(requests.try_recv().is_ok(), "stalled sync blocked renewal");
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn recovering_carriers_do_not_hide_demand_for_a_spare() {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (ask, mut requests) = mpsc::channel(4);
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(9)),
                });
                let (mut healthy, _peer) = quiet_link(&epoch, false).await;
                healthy.can_expand = true;
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(healthy);
                    for _ in 0..7 {
                        // A managed driver starts in recovery until it completes sync.
                        let session = Session::start_managed(
                            Role::Client,
                            MuxConfig::new(Version::V2, false),
                            true,
                            true,
                            |_port| std::future::pending(),
                        )
                        .unwrap();
                        state.entries.push(test_entry(&epoch, session));
                    }
                }
                let first = pool.acquire(8, 128).await.unwrap();
                assert!(requests.try_recv().is_err());
                let second = pool.acquire(8, 128).await.unwrap();
                assert!(Arc::ptr_eq(&first.link, &second.link));
                assert!(requests.try_recv().is_ok());
                assert!(requests.try_recv().is_err());
                drop((first, second));
                let entries = std::mem::take(&mut pool.state.lock().unwrap().entries);
                for entry in entries {
                    entry.link.session.shutdown().await.unwrap();
                }
            });
    }

    fn check_spare_request(ready: usize) {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                for adaptive in [false, true] {
                    let (ask, mut requests) = mpsc::channel(4);
                    let epoch = Arc::new(Epoch {
                        agreed: None,
                        growth_target: None,
                        assigned: AtomicUsize::new(0),
                        ask,
                        generation: Generation::new(),
                        capacity: Arc::new(Semaphore::new(2)),
                    });
                    let pool = Pool {
                        adaptive_scheduler: adaptive,
                        load_aware: true,
                        ..Pool::default()
                    };
                    let mut peers = Vec::new();
                    for _ in 0..ready {
                        let (mut link, peer) = quiet_link(&epoch, false).await;
                        link.can_expand = true;
                        peers.push(peer);
                        pool.state.lock().unwrap().entries.push(link);
                    }
                    pool.state.lock().unwrap().current = Some(epoch);
                    let mut users = Vec::new();
                    for _ in 0..=ready {
                        users.push(pool.acquire(8, 128).await.unwrap());
                    }
                    assert_eq!(requests.try_recv().is_ok(), adaptive);
                    drop(users);
                    let entries = std::mem::take(&mut pool.state.lock().unwrap().entries);
                    for entry in entries {
                        entry.link.session.shutdown().await.unwrap();
                    }
                }
            });
    }

    #[test]
    fn adaptive_pool_can_request_a_ninth_carrier() {
        check_spare_request(8);
    }

    #[test]
    fn adaptive_pool_can_request_a_spare_after_sixteen() {
        check_spare_request(16);
    }

    fn check_burst(slow_setup: bool) {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (ask, mut requests) = mpsc::channel(4);
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(3)),
                });
                let (mut link, _peer) = quiet_link(&epoch, false).await;
                link.can_expand = true;
                link.slow_setup = slow_setup;
                let session = link.link.session.clone();
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(link);
                }
                timeout(Duration::from_secs(1), async {
                    let _a = pool.acquire(8, 128).await.unwrap();
                    assert!(requests.try_recv().is_err());
                    let full = epoch.capacity.acquire_many(3).await.unwrap();
                    let _b = pool.acquire(8, 128).await.unwrap();
                    assert!(requests.try_recv().is_err());
                    drop(full);
                    let _c = pool.acquire(8, 128).await.unwrap();
                    assert!(requests.try_recv().is_ok());
                    let _fourth = pool.acquire(8, 128).await.unwrap();
                    let _fifth = pool.acquire(8, 128).await.unwrap();
                    assert_eq!(requests.try_recv().is_ok(), slow_setup);
                    assert_eq!(requests.try_recv().is_ok(), slow_setup);
                    let _sixth = pool.acquire(8, 128).await.unwrap();
                    assert!(requests.try_recv().is_err());
                    // Even when the demand queue expires, don't keep
                    // asking a client already at its own session cap.
                    pool.state.lock().unwrap().demand = Demand::default();
                    let _d = pool.acquire(8, 128).await.unwrap();
                    assert!(requests.try_recv().is_err());
                    assert_eq!(pool.waiting.load(Relaxed), 0);
                })
                .await
                .unwrap();
                session.shutdown().await.unwrap();
            })
    }

    #[test]
    fn fast_setup_requests_only_one_spare_during_a_burst() {
        check_burst(false);
    }

    #[test]
    fn slow_setup_bounds_parallel_warmup_and_respects_cooldown() {
        check_burst(true);
    }

    #[test]
    fn stalled_rust_carrier_requests_one_spare_before_assigning() {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (ask, mut requests) = mpsc::channel(4);
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(1)),
                });
                let (mut slow, _a) = quiet_link(&epoch, true).await;
                slow.can_expand = true;
                let (fresh, _b) = quiet_link(&epoch, false).await;
                let slow_link = slow.link.clone();
                let fresh_link = fresh.link.clone();
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(slow);
                }
                timeout(Duration::from_secs(3), async {
                    while !slow_link.session.deprioritized() {
                        sleep(Duration::from_millis(5)).await;
                    }
                    // No capacity: use the fallback without asking.
                    let permit = epoch.capacity.acquire().await.unwrap();
                    assert!(Arc::ptr_eq(
                        &pool.acquire(2, 128).await.unwrap().link,
                        &slow_link
                    ));
                    assert!(requests.try_recv().is_err());
                    drop(permit);

                    let mut first = std::pin::pin!(pool.acquire(2, 128));
                    let mut second = std::pin::pin!(pool.acquire(2, 128));
                    assert!(
                        timeout(Duration::from_millis(10), &mut first)
                            .await
                            .is_err()
                    );
                    assert!(
                        timeout(Duration::from_millis(10), &mut second)
                            .await
                            .is_err()
                    );
                    assert!(requests.try_recv().is_ok());
                    assert!(requests.try_recv().is_err());
                    assert_eq!(slow_link.assigned.load(Relaxed), 0);
                    pool.state.lock().unwrap().entries.push(fresh);
                    pool.changed.notify_waiters();
                    let a = first.await.unwrap();
                    let b = second.await.unwrap();
                    assert!(Arc::ptr_eq(&a.link, &fresh_link));
                    assert!(Arc::ptr_eq(&b.link, &fresh_link));

                    // Both slots are taken and the next spare never arrives.
                    pool.state.lock().unwrap().demand = Demand::default();
                    let deadline = Instant::now() + Duration::from_secs(1);
                    let c = tokio::time::timeout_at(
                        deadline,
                        pool.acquire_for(2, 128, &AtomicUsize::new(0), 128, deadline),
                    )
                    .await
                    .expect("fallback must fit the remaining route budget")
                    .unwrap();
                    assert!(requests.try_recv().is_ok());
                    assert!(Arc::ptr_eq(&c.link, &slow_link));
                })
                .await
                .unwrap();
                slow_link.session.shutdown().await.unwrap();
                fresh_link.session.shutdown().await.unwrap();
            })
    }

    #[test]
    fn wan_admission_warms_a_spare_without_delaying_a_burst() {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (ask, mut requests) = mpsc::channel(4);
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    assigned: AtomicUsize::new(0),
                    growth_target: None,
                    ask,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(1)),
                });
                let (mut busy, _busy_peer) = quiet_link(&epoch, false).await;
                busy.can_expand = true;
                let (mut second, _second_peer) = quiet_link(&epoch, false).await;
                second.can_expand = true;
                let (fresh, _fresh_peer) = quiet_link(&epoch, false).await;
                let busy_link = busy.link.clone();
                let second_link = second.link.clone();
                let fresh_link = fresh.link.clone();
                let pool = Pool {
                    lossy_wan: true,
                    ..Pool::default()
                };
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(busy);
                    state.entries.push(second);
                    let _first = pool.assign(&mut state.entries[0]);
                    let now = Instant::now();
                    let mut wait_until = None;
                    let mut retry = Duration::from_secs(1);
                    let deadline = now + Duration::from_secs(5);
                    let last_idle = pool
                        .try_assign(
                            &mut state,
                            8,
                            deadline,
                            &mut wait_until,
                            &mut retry,
                            Placement::Ordinary,
                        )
                        .unwrap()
                        .unwrap();
                    assert!(Arc::ptr_eq(&last_idle.link, &second_link));
                    assert!(requests.try_recv().is_ok());

                    // The warm request is outstanding, but both busy links have room.
                    let fallback = pool
                        .try_assign(
                            &mut state,
                            8,
                            deadline,
                            &mut wait_until,
                            &mut retry,
                            Placement::Ordinary,
                        )
                        .unwrap()
                        .unwrap();
                    assert!(Arc::ptr_eq(&fallback.link, &busy_link));
                    assert!(wait_until.is_none());
                    assert!(requests.try_recv().is_err());
                    state.entries.push(fresh);
                    let next = pool
                        .try_assign(
                            &mut state,
                            8,
                            deadline,
                            &mut wait_until,
                            &mut retry,
                            Placement::Ordinary,
                        )
                        .unwrap()
                        .unwrap();
                    assert!(Arc::ptr_eq(&next.link, &fresh_link));
                }
                busy_link.session.shutdown().await.unwrap();
                second_link.session.shutdown().await.unwrap();
                fresh_link.session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn wan_admits_immediately_when_cold_burst_wait_is_disabled() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (mut original, _peer) = quiet_link(&epoch, false).await;
                original.can_expand = true;
                original.slow_setup = true;
                let link = original.link.clone();
                let pool = Pool {
                    lossy_wan: true,
                    load_aware: true,
                    ..Pool::default()
                };
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.push(original);
                }
                tokio::time::pause();
                let first = timeout(Duration::ZERO, pool.acquire(8, 8))
                    .await
                    .expect("an eligible first carrier must be used immediately")
                    .unwrap();
                let next = timeout(Duration::ZERO, pool.acquire(8, 8))
                    .await
                    .expect("an available slot must not wait for a spare")
                    .unwrap();
                assert!(Arc::ptr_eq(&first.link, &link));
                assert!(Arc::ptr_eq(&next.link, &link));
                assert_eq!(pool.waiting.load(Relaxed), 0);
            });
    }

    #[test]
    fn refused_waiter_does_not_make_a_lone_wan_connection_wait_for_a_spare() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for (global_limit, map_limit, reason) in
                    [(1, 8, "data_queue_full"), (8, 1, "mapping_queue_full")]
                {
                    let (epoch, _requests) = wan_epoch();
                    let (mut original, _peer) = quiet_link(&epoch, false).await;
                    original.can_expand = true;
                    original.slow_setup = true;
                    let link = original.link.clone();
                    let pool = Pool {
                        lossy_wan: true,
                        wan_cold_burst: true,
                        load_aware: true,
                        ..Pool::default()
                    };
                    {
                        let mut state = pool.state.lock().unwrap();
                        state.current = Some(epoch);
                        state.entries.push(original);
                    }
                    tokio::time::pause();
                    let local = AtomicUsize::new(0);
                    let due = Instant::now() + Duration::from_secs(12);
                    let acquire = || pool.acquire_for(8, global_limit, &local, map_limit, due);
                    let mut first = pin!(acquire());
                    assert!(timeout(Duration::ZERO, &mut first).await.is_err());
                    assert_eq!(local.load(Relaxed), 1);
                    assert!(matches!(
                        timeout(Duration::ZERO, acquire()).await,
                        Ok(Err(Refusal::Queue(rejected))) if rejected == reason
                    ));
                    tokio::time::advance(COLD_BURST_JOIN).await;
                    let assigned = timeout(Duration::from_millis(5), &mut first)
                        .await
                        .expect("an accepted connection waited for a spare after a queue refusal")
                        .unwrap();
                    assert!(Arc::ptr_eq(&assigned.link, &link));
                    assert_eq!(local.load(Relaxed), 0);
                    tokio::time::resume();
                }
            });
    }

    #[test]
    fn cancelled_wan_burst_waiter_releases_the_original_carrier_for_the_head() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (epoch, mut requests) = wan_epoch();
                let (mut original, _peer) = quiet_link(&epoch, false).await;
                original.can_expand = true;
                original.slow_setup = true;
                let link = original.link.clone();
                let pool = Pool {
                    lossy_wan: true,
                    wan_cold_burst: true,
                    load_aware: true,
                    ..Pool::default()
                };
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.push(original);
                }
                tokio::time::pause();
                let mut first = pin!(pool.acquire(8, 8));
                assert!(timeout(Duration::ZERO, &mut first).await.is_err());
                {
                    let mut cancelled = pin!(pool.acquire(8, 8));
                    assert!(timeout(Duration::ZERO, &mut cancelled).await.is_err());
                    tokio::time::advance(COLD_BURST_JOIN).await;
                    assert!(timeout(Duration::ZERO, &mut first).await.is_err());
                    assert!(requests.try_recv().is_ok());
                    assert_eq!(pool.waiting.load(Relaxed), 2);
                }
                let assigned = timeout(Duration::from_millis(5), &mut first)
                    .await
                    .expect("the cancelled waiter kept the head waiting for a spare")
                    .unwrap();
                assert!(Arc::ptr_eq(&assigned.link, &link));
                assert_eq!(pool.waiting.load(Relaxed), 0);
            });
    }

    #[test]
    fn wan_cold_burst_reserves_the_original_carrier_for_later_arrivals() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (epoch, mut requests) = wan_epoch();
                let (mut original, _original_peer) = quiet_link(&epoch, false).await;
                let (spare, _spare_peer) = quiet_link(&epoch, false).await;
                original.can_expand = true;
                original.slow_setup = true;
                let original_link = original.link.clone();
                let spare_link = spare.link.clone();
                let pool = Pool {
                    lossy_wan: true,
                    wan_cold_burst: true,
                    load_aware: true,
                    ..Pool::default()
                };
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.push(original);
                }
                tokio::time::pause();
                let mut first = pin!(pool.acquire(8, 8));
                assert!(timeout(Duration::ZERO, &mut first).await.is_err());
                assert!(requests.try_recv().is_err());
                let mut next = pin!(pool.acquire(8, 8));
                assert!(timeout(Duration::ZERO, &mut next).await.is_err());
                assert!(timeout(Duration::ZERO, &mut first).await.is_err());
                assert!(requests.try_recv().is_ok());
                assert_eq!(pool.waiting.load(Relaxed), 2);
                tokio::time::advance(COLD_BURST_JOIN).await;
                let later = timeout(Duration::ZERO, pool.acquire(8, 8))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(Arc::ptr_eq(&later.link, &original_link));
                tokio::time::advance(Duration::from_secs(1)).await;
                assert!(timeout(Duration::ZERO, &mut first).await.is_err());
                assert!(requests.try_recv().is_ok());
                {
                    let mut state = pool.state.lock().unwrap();
                    state.demand.outstanding.pop_front();
                    state.entries.push(spare);
                }
                pool.changed.notify_waiters();
                let earlier = timeout(Duration::ZERO, &mut first).await.unwrap().unwrap();
                assert!(Arc::ptr_eq(&earlier.link, &spare_link));
                assert!(timeout(Duration::ZERO, &mut next).await.is_err());
                tokio::time::advance(COLD_BURST_WAIT).await;
                let fallback = timeout(Duration::ZERO, &mut next).await.unwrap().unwrap();
                assert!(Arc::ptr_eq(&fallback.link, &original_link));
                assert_eq!(pool.waiting.load(Relaxed), 0);
            });
    }

    #[test]
    fn saturated_wan_burst_shares_one_request_and_uses_a_spare() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (epoch, mut requests) = wan_epoch();
                let (mut busy, _busy_peer) = quiet_link(&epoch, false).await;
                let (fresh, _fresh_peer) = quiet_link(&epoch, false).await;
                busy.can_expand = true;
                let fresh_link = fresh.link.clone();
                let pool = Arc::new(Pool {
                    lossy_wan: true,
                    ..Pool::default()
                });
                let _active = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch.clone());
                    state.entries.push(busy);
                    pool.assign(&mut state.entries[0])
                };
                tokio::time::pause();
                let mut waiters = JoinSet::new();
                for _ in 0..100 {
                    let pool = pool.clone();
                    waiters.spawn(async move { pool.acquire(1, 128).await.unwrap().link.clone() });
                }
                wait_for_queued(&pool, 100).await;
                assert!(requests.try_recv().is_ok());
                assert!(requests.try_recv().is_err());
                // In-flight admission holds the last permit for the spare.
                let _in_flight = epoch.capacity.try_acquire().unwrap();
                tokio::time::advance(Duration::from_millis(749)).await;
                assert!(waiters.try_join_next().is_none());
                assert!(requests.try_recv().is_err());
                {
                    let mut state = pool.state.lock().unwrap();
                    state.demand.outstanding.pop_front();
                    state.entries.push(fresh);
                }
                pool.changed.notify_waiters();
                for _ in 0..100 {
                    let assigned = waiters.join_next().await.unwrap().unwrap();
                    assert!(Arc::ptr_eq(&assigned, &fresh_link));
                }
                assert!(requests.try_recv().is_err());
                assert_eq!(pool.waiting.load(Relaxed), 0);
                assert!(pool.state.lock().unwrap().waiters.is_empty());
                assert_eq!(pool.live_lanes.load(Relaxed), 1);
            });
    }

    #[test]
    fn saturated_wan_wait_survives_epoch_replacement_and_head_cancellation() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (old, mut old_requests) = wan_epoch();
                let (new, mut new_requests) = wan_epoch();
                let (mut old_entry, _old_peer) = quiet_link(&old, false).await;
                let (mut new_entry, _new_peer) = quiet_link(&new, false).await;
                old_entry.can_expand = true;
                new_entry.can_expand = true;
                let new_link = new_entry.link.clone();
                let pool = Arc::new(Pool {
                    lossy_wan: true,
                    ..Pool::default()
                });
                let local = Arc::new(AtomicUsize::new(0));
                let _old_active = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(old);
                    state.entries.push(old_entry);
                    pool.assign(&mut state.entries[0])
                };
                tokio::time::pause();
                let start = || {
                    let pool = pool.clone();
                    let local = local.clone();
                    tokio::spawn(async move {
                        pool.acquire_for(
                            1,
                            128,
                            &local,
                            128,
                            Instant::now() + Duration::from_secs(5),
                        )
                        .await
                        .unwrap()
                        .link
                        .clone()
                    })
                };
                let head = start();
                wait_for_queued(&pool, 1).await;
                assert!(old_requests.try_recv().is_ok());
                let follower = start();
                wait_for_queued(&pool, 2).await;
                assert!(old_requests.try_recv().is_err());

                tokio::time::advance(Duration::from_millis(500)).await;
                let new_active = {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(new.clone());
                    state.demand = Demand::default();
                    state.warm_retry = None;
                    state.entries.push(new_entry);
                    pool.assign(&mut state.entries[1])
                };
                pool.changed.notify_waiters();
                assert!(
                    timeout(Duration::from_millis(1), new_requests.recv())
                        .await
                        .unwrap()
                        .is_some()
                );
                let _in_flight = new.capacity.try_acquire().unwrap();
                tokio::time::advance(Duration::from_millis(251)).await;
                assert!(
                    !head.is_finished(),
                    "the new epoch still has no eligible slot"
                );
                assert!(!follower.is_finished());
                head.abort();
                assert!(matches!(head.await, Err(error) if error.is_cancelled()));
                assert_eq!(local.load(Relaxed), 1);
                assert!(new_requests.try_recv().is_err());
                assert_eq!(pool.live_lanes.load(Relaxed), 2);

                drop(new_active);
                let assigned = timeout(Duration::from_millis(1), follower)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(Arc::ptr_eq(&assigned, &new_link));
                assert!(old_requests.try_recv().is_err());
                assert!(new_requests.try_recv().is_err());
                assert_eq!(local.load(Relaxed), 0);
                assert_eq!(pool.waiting.load(Relaxed), 0);
                assert!(pool.state.lock().unwrap().waiters.is_empty());
            });
    }

    fn wan_epoch() -> (Arc<Epoch>, mpsc::Receiver<Arc<CarrierRequest>>) {
        let (ask, requests) = mpsc::channel(4);
        let epoch = Arc::new(Epoch {
            agreed: None,
            assigned: AtomicUsize::new(0),
            growth_target: None,
            ask,
            generation: Generation::new(),
            capacity: Arc::new(Semaphore::new(1)),
        });
        (epoch, requests)
    }

    async fn wait_for_queued(pool: &Pool, expected: usize) {
        for _ in 0..1000 {
            if pool.waiting.load(Relaxed) == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(pool.waiting.load(Relaxed), expected);
    }

    #[test]
    fn trimming_demand_keeps_fresh_request_after_older_lease_expires() {
        let (epoch, mut requests) = wan_epoch();
        epoch.capacity.add_permits(1);
        let mut demand = Demand::default();
        let now = Instant::now() + Duration::from_secs(1);
        demand.enqueue(now - Duration::from_secs(1), 1, 1, &epoch, true);
        demand.enqueue(now - Duration::from_millis(500), 2, 1, &epoch, true);
        demand.trim_waiters(now, 1, 1);
        assert!(!requests.try_recv().unwrap().dispatch(now));
        assert!(
            requests.try_recv().unwrap().dispatch(now),
            "fresh request cancelled"
        );
    }

    #[test]
    fn trimming_demand_counts_a_link_still_in_initial_sync() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (epoch, mut requests) = wan_epoch();
                epoch.capacity.add_permits(1);
                let session = Arc::new(
                    Session::start_managed(
                        Role::Client,
                        MuxConfig::new(Version::V2, false),
                        true,
                        true,
                        |mut port| async move { port.stop.cancelled().await },
                    )
                    .unwrap(),
                );
                let mut demand = Demand::default();
                let now = Instant::now();
                demand.enqueue(now, 1, 1, &epoch, true);
                assert!(requests.try_recv().unwrap().dispatch(now));
                let _slot = epoch.capacity.try_acquire().unwrap();
                demand.arrived(&session);
                demand.enqueue(now, 2, 1, &epoch, true);
                demand.trim_waiters(now, 1, 1);
                assert!(
                    !requests.try_recv().unwrap().dispatch(now),
                    "duplicate during sync"
                );
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn shrinking_queue_withdraws_only_unsent_excess_requests() {
        let (epoch, mut requests) = wan_epoch();
        epoch.capacity.add_permits(1);
        let now = Instant::now();
        let mut demand = Demand::default();
        demand.enqueue(now, 1, 2, &epoch, true);
        demand.enqueue(now, 3, 2, &epoch, true);
        demand.trim_waiters(now, 2, 2);
        assert!(requests.try_recv().unwrap().dispatch(now));
        assert!(!requests.try_recv().unwrap().dispatch(now));
        demand.trim_waiters(now, 0, 2);
        demand.enqueue(now, 1, 2, &epoch, true);
        assert!(requests.try_recv().is_err(), "already sent");
    }

    #[test]
    fn drained_queue_allows_fresh_demand_and_preserves_spares() {
        let (epoch, mut requests) = wan_epoch();
        let now = Instant::now();
        let mut demand = Demand::default();
        demand.enqueue(now, 1, 1, &epoch, true);
        demand.trim_waiters(now, 0, 1);
        demand.request(now, 1, 1, &epoch);
        demand.trim_waiters(now, 0, 1);
        assert!(!requests.try_recv().unwrap().dispatch(now));
        assert!(requests.try_recv().unwrap().dispatch(now));
        assert_eq!(demand.outstanding.len(), 1);
    }

    #[test]
    fn spare_wait_is_shared_by_late_arrivals() {
        let start = Instant::now();
        let route = start + Duration::from_secs(12);
        let d = Demand {
            outstanding: VecDeque::from([CarrierRequest::new(
                start + Duration::from_secs(1),
                false,
            )]),
            ..Default::default()
        };
        let end = start + Duration::from_millis(250);
        assert_eq!(d.wait_until(start, route), Some(end));
        assert_eq!(
            d.wait_until(start + Duration::from_millis(240), route),
            Some(end)
        );
        assert!(
            d.wait_until(start + Duration::from_millis(300), route)
                .unwrap()
                <= end
        );
        assert_eq!(
            d.wait_until(start, start + Duration::from_millis(100)),
            Some(start + Duration::from_millis(50))
        );
    }
    #[test]
    fn growth_stops_when_existing_capacity_covers_demand() {
        let mut healthy = [false; 32].into_iter();
        assert_eq!(growth_request(33, 32, &mut healthy), 0);
        assert_eq!(healthy.len(), 30);
        let mut stalled = [true; 32].into_iter();
        assert_eq!(growth_request(33, 32, &mut stalled), 0);
        assert_eq!(stalled.len(), 29);
        assert_eq!(growth_request(33, 32, std::iter::empty()), 0);
        for total in 1usize..=16 {
            for recovering in 0..=total {
                let links = (0..total).map(|i| i < recovering);
                let effective = total - recovering.min(total / 2);
                for users in [33, 64, 65, 128, 513] {
                    assert_eq!(
                        growth_request(users, 32, links.clone()),
                        spare_count(users, effective, 32)
                    );
                }
            }
        }
    }

    #[test]
    fn demand_accounts_for_multiple_users_and_retries_dropped_requests() {
        let (ask, mut rx) = mpsc::channel(2);
        let epoch = Epoch {
            agreed: None,
            growth_target: None,
            assigned: AtomicUsize::new(0),
            ask,
            generation: Generation::new(),
            capacity: Arc::new(Semaphore::new(4)),
        };
        let mut demand = Demand::default();
        let now = Instant::now();
        for n in 1..=512 {
            demand.request(now, n, 128, &epoch);
        }
        // A full control queue must not count unsent requests.
        assert_eq!(demand.outstanding.len(), 2);
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_ok());
        for _ in 0..128 {
            demand.request(now, 257, 128, &epoch);
        }
        assert_eq!(demand.outstanding.len(), 3);
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());
        demand.request(now + Duration::from_secs(1), 1, 128, &epoch);
        assert_eq!(demand.outstanding.len(), 1);
        assert!(rx.try_recv().is_ok());
    }

    #[test]
    fn fast_pair_requests_one_spare_on_third_user() {
        runtime(RuntimeConfig::new(2, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (ask, mut requests) = mpsc::channel(4);
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    growth_target: None,
                    assigned: AtomicUsize::new(0),
                    ask,
                    generation: Generation::new(),
                    capacity: Arc::new(Semaphore::new(2)),
                });
                let (mut a, _first) = quiet_link(&epoch, false).await;
                let (mut b, _second) = quiet_link(&epoch, false).await;
                a.can_expand = true;
                b.can_expand = true;
                let links = [a.link.clone(), b.link.clone()];
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.extend([a, b]);
                }
                let mut held = Vec::new();
                for _ in 0..2 {
                    held.push(pool.acquire(8, 128).await.unwrap());
                }
                assert!(requests.try_recv().is_err());
                held.push(pool.acquire(8, 128).await.unwrap());
                assert!(requests.try_recv().is_ok());
                assert!(requests.try_recv().is_err());
                held.push(pool.acquire(8, 128).await.unwrap());
                assert!(links.iter().all(|l| l.assigned.load(Relaxed) == 2));
                assert!(requests.try_recv().is_err());
                held.push(pool.acquire(8, 128).await.unwrap());
                assert!(requests.try_recv().is_ok());
                assert!(requests.try_recv().is_err());
                drop(held);
                for link in links {
                    link.session.shutdown().await.unwrap();
                }
            });
    }

    #[test]
    fn expired_route_does_not_take_a_released_lane_from_the_next_waiter() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (epoch, _requests) = wan_epoch();
                let (entry, _peer) = quiet_link(&epoch, false).await;
                let pool = Pool::default();
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.push(entry);
                }
                let held = pool.acquire(1, 4).await.unwrap();
                tokio::time::pause();
                let local = AtomicUsize::new(0);
                let deadline = Instant::now() + Duration::from_secs(1);
                let mut head = pin!(tokio::time::timeout_at(
                    deadline,
                    pool.acquire_for(1, 4, &local, 4, deadline)
                ));
                let mut next = pin!(pool.acquire(1, 4));
                assert!(timeout(Duration::ZERO, &mut head).await.is_err());
                assert!(timeout(Duration::ZERO, &mut next).await.is_err());
                assert_eq!(pool.waiting.load(Relaxed), 2);
                tokio::time::advance(Duration::from_secs(2)).await;
                drop(held);
                assert!(matches!(head.await, Ok(Err(Refusal::Expired))));
                assert_eq!(local.load(Relaxed), 0);
                assert_eq!(pool.live_lanes.load(Relaxed), 0);
                let lane = timeout(Duration::from_millis(10), next)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(pool.waiting.load(Relaxed), 0);
                assert_eq!(pool.live_lanes.load(Relaxed), 1);
                drop(lane);
            });
    }

    #[test]
    fn ingress_releases_wake_only_the_head_and_cancellation_hands_off() {
        use std::task::{Context, Wake, Waker};

        struct WakeCount(AtomicUsize, Weak<Pool>);
        impl Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                // This test polls the entire queue on one thread. A wake can
                // immediately re-enter the pool, including on cancellation.
                let pool = self.1.upgrade().unwrap();
                let state = pool.state.try_lock().expect("wake while holding pool lock");
                assert_eq!(state.waiters.len(), pool.waiting.load(Relaxed));
                self.0.fetch_add(1, Relaxed);
            }
        }

        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let epoch = Arc::new(Epoch {
                    agreed: None,
                    assigned: AtomicUsize::new(0),
                    growth_target: None,
                    generation: Generation::new(),
                    ask: mpsc::channel(1).0,
                    capacity: Arc::new(Semaphore::new(0)),
                });
                let pool = Arc::new(Pool::default());
                let (link, _peer) = quiet_link(&epoch, false).await;
                {
                    let mut state = pool.state.lock().unwrap();
                    state.current = Some(epoch);
                    state.entries.push(link);
                }
                let used = pool.acquire(1, 4).await.unwrap();
                let head_wakes = Arc::new(WakeCount(AtomicUsize::new(0), Arc::downgrade(&pool)));
                let follower_wakes =
                    Arc::new(WakeCount(AtomicUsize::new(0), Arc::downgrade(&pool)));
                let head_waker = Waker::from(head_wakes.clone());
                let follower_waker = Waker::from(follower_wakes.clone());
                let mut head_cx = Context::from_waker(&head_waker);
                let mut follower_cx = Context::from_waker(&follower_waker);
                let mut head = Box::pin(pool.acquire(1, 4));
                let mut follower = Box::pin(pool.acquire(1, 4));
                assert!(head.as_mut().poll(&mut head_cx).is_pending());
                assert!(follower.as_mut().poll(&mut follower_cx).is_pending());

                drop(used);
                assert_eq!(head_wakes.0.load(Relaxed), 1);
                assert_eq!(follower_wakes.0.load(Relaxed), 0);
                let mut newcomer = Box::pin(pool.acquire(1, 4));
                assert!(newcomer.as_mut().poll(&mut follower_cx).is_pending());
                let Poll::Ready(Ok(first)) = head.as_mut().poll(&mut head_cx) else {
                    panic!("the head must receive the released slot");
                };
                assert_eq!(follower_wakes.0.load(Relaxed), 1);
                drop(first);
                drop(follower);
                assert_eq!(follower_wakes.0.load(Relaxed), 2);
                let Poll::Ready(Ok(_next)) = newcomer.as_mut().poll(&mut follower_cx) else {
                    panic!("cancelling the head must hand off the free slot");
                };
                assert_eq!(pool.waiting.load(Relaxed), 0);
            });
    }
}
