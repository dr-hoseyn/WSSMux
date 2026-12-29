#![forbid(unsafe_code)]
//! Native BackPack smux sessions over a binary WebSocket carrier.
mod wire;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use wssmux_protocol::{Bucket, Command, Header, ReceiveWindow, SendWindow, Update};
pub use wssmux_protocol::{StreamId, Version};
use wssmux_transport::{Deadline, RuntimeConfig, Scope, Supervisor};
use wssmux_websocket::{Carrier, Kind, Route, Upgraded};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    RoundRobin,
    Short,
    Batch,
}
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub version: Version,
    pub secure: bool,
    /// Allow a stalled receive bucket to reset a stream on a TLS carrier.
    pub reset_on_receive_stall: bool,
    /// Steer new streams away before the shared receive bucket fills.
    pub isolate_backlog: bool,
    pub frame: u16,
    pub receive: u32,
    pub stream: u32,
    pub max_streams: usize,
    pub output_slots: usize,
    pub policy: Policy,
    pub reuse: bool,
    pub cache_rx: bool,
    pub pack_prefix: bool,
    pub group: u8,
    pub keepalive: Option<(Duration, Duration)>,
    pub write_timeout: Duration,
}
impl Config {
    pub fn new(version: Version, secure: bool) -> Self {
        Self {
            version,
            secure,
            reset_on_receive_stall: false,
            isolate_backlog: false,
            frame: if secure { 32752 } else { 32768 },
            receive: 32 << 20,
            stream: 16 << 20,
            max_streams: 4096,
            output_slots: 1024,
            policy: Policy::RoundRobin,
            reuse: true,
            cache_rx: true,
            pack_prefix: true,
            group: 5,
            keepalive: Some((Duration::from_secs(20), Duration::from_secs(40))),
            write_timeout: Duration::from_secs(40),
        }
    }
    pub fn frame_size(configured: u32, secure: bool) -> Result<u16> {
        let mut n = configured;
        if secure && (16384..=65536).contains(&n) {
            let aligned = ((n + 16) / 16384) * 16384 - 16;
            if n - aligned <= 16 {
                n = aligned
            }
        }
        if n == 0 {
            return Err(Error::Config);
        }
        u16::try_from(n).map_err(|_| Error::Config)
    }
    fn validate(self) -> Result<()> {
        if !(1..=5).contains(&self.group)
            || self.frame == 0
            || self.stream == 0
            || self.stream > self.receive
            || self.receive > i32::MAX as u32
            || !(1..=65536).contains(&self.max_streams)
            || !(1..=1024).contains(&self.output_slots)
            || self.write_timeout.is_zero()
            || self.write_timeout > Duration::from_secs(86400)
            || self
                .keepalive
                .is_some_and(|(p, t)| p.is_zero() || t < p || t > Duration::from_secs(86400))
        {
            Err(Error::Config)
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Config,
    Closed,
    Reset,
    Carrier,
    Protocol,
    ReceiveAccounting,
    Exhausted,
    Capacity,
    Timeout,
    ConsumedAhead,
    Idle,
    Driver,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "smux {self:?}")
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug)]
pub struct WriteError {
    pub admitted: usize,
    pub cause: Error,
}
#[derive(Default, Debug, Clone, Copy)]
#[cfg(feature = "diagnostics")]
pub struct Counters {
    pub opened: u64,
    pub released: u64,
    pub resets: u64,
    pub updates_in: u64,
    pub updates_out: u64,
    pub turns: u64,
    pub wakes: u64,
    pub batches: u64,
    pub reused: u64,
    pub peak_ready: usize,
    pub peak_buffer: u32,
    pub waits: u64,
    pub failures: u64,
    pub locks: u64,
    pub lock_ns: u64,
    pub queued_ns: u64,
    pub output_ns: u64,
    pub busy_ns: u64,
    pub credit_ns: u64,
    pub full_ns: u64,
    pub packets: u64,
    pub small: u64,
    pub payload_bytes: u64,
    pub grows: u64,
    pub copy_ns: u64,
    pub build_ns: u64,
    pub max_queue_ns: u64,
}
#[derive(Debug, Clone, Copy)]
pub struct Status {
    pub active: usize,
    pub pending_accept: usize,
    pub ready: usize,
    pub payloads: usize,
    pub buffered: u32,
    pub blocked: bool,
    pub error: Option<Error>,
    #[cfg(feature = "diagnostics")]
    pub counters: Counters,
}

#[derive(Default)]
struct Signal {
    read: Notify,
    write: Notify,
    opened: AtomicBool,
    fin: AtomicBool,
    eof: AtomicBool,
    reset: AtomicBool,
    ack: AtomicU64,
}
impl Signal {
    fn wake(&self) {
        self.read.notify_waiters();
        self.write.notify_waiters()
    }
}
// Medium reads are common on long-lived connections. Once drained, keep
// their storage in the bounded session pool instead of on each idle stream.
const MIN_POOLED_RX: usize = 4096;
const SHORT_MAX: usize = 1032;
const MEDIUM_MAX: usize = 16384;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadyLane {
    Priority,
    Bulk,
}

// Keep links in the existing slots so promotion and cancellation can unlink
// a turn without walking the queue or allocating another node.
struct ReadyLinks {
    lane: ReadyLane,
    prev: Option<u32>,
    next: Option<u32>,
}

#[derive(Default)]
struct ReadyQueue {
    head: Option<u32>,
    tail: Option<u32>,
    len: usize,
}

struct Slot {
    sig: Arc<Signal>,
    accept_links: Option<AcceptLinks>,
    rx: VecDeque<u8>,
    send: SendWindow,
    grant: ReceiveWindow,
    plain_consumed: u32,
    plain_since: u32,
    update: Option<Update>,
    credit_last: bool,
    syn: bool,
    remote: bool,
    sealed: bool,
    fin_pending: bool,
    reset_pending: bool,
    ready_links: Option<ReadyLinks>,
    packet: Option<Vec<u8>>,
    busy: bool,
    serial: u64,
    #[cfg(feature = "diagnostics")]
    queued_at: Option<std::time::Instant>,
}
impl Slot {
    fn new(cfg: Config, local: bool) -> Self {
        Self {
            sig: Arc::default(),
            accept_links: None,
            rx: VecDeque::new(),
            send: SendWindow::new(cfg.version),
            grant: ReceiveWindow::ordinary(cfg.version, cfg.stream, cfg.receive)
                .expect("validated limits"),
            plain_consumed: 0,
            plain_since: 0,
            update: None,
            credit_last: false,
            syn: local,
            remote: false,
            sealed: false,
            fin_pending: false,
            reset_pending: false,
            ready_links: None,
            packet: None,
            busy: false,
            serial: 0,
            #[cfg(feature = "diagnostics")]
            queued_at: None,
        }
    }
    fn credit(&mut self, cfg: Config, streams: usize, n: u32, free: i64) -> Option<Update> {
        if self.remote || cfg.version == Version::V1 {
            return None;
        }
        if cfg.secure {
            return self
                .grant
                .consume_shared(n, free, streams)
                .expect("bounded charge");
        }
        let first = self.plain_consumed == 0;
        self.plain_consumed = self.plain_consumed.wrapping_add(n);
        self.plain_since += n;
        if first || self.plain_since >= cfg.stream / 2 {
            self.plain_since = 0;
            Some(Update {
                consumed: self.plain_consumed,
                window: cfg.stream,
            })
        } else {
            None
        }
    }
    fn has_turn(&self) -> bool {
        self.syn || self.update.is_some() || self.packet.is_some() || self.fin_pending
    }
    fn next_lane(&self, policy: Policy) -> Option<ReadyLane> {
        if !self.has_turn() {
            return None;
        }
        let bulk = policy == Policy::Short
            && !self.syn
            && self.update.is_none()
            && self.packet.as_ref().is_some_and(|p| p.len() > MEDIUM_MAX);
        Some(if bulk {
            ReadyLane::Bulk
        } else {
            ReadyLane::Priority
        })
    }
}
// Pending accepts are linked through their registered slots. A peer reset
// can unlink its own entry without walking or allocating a separate queue node.
struct AcceptLinks {
    prev: Option<u32>,
    next: Option<u32>,
}

#[derive(Default)]
struct PendingAccepts {
    head: Option<u32>,
    tail: Option<u32>,
    len: usize,
}

struct Hub {
    slots: HashMap<u32, Slot>,
    next: u32,
    ready: ReadyQueue,
    bulk_ready: ReadyQueue,
    refusal: Option<u32>,
    budget: Bucket,
    accept: PendingAccepts,
    payloads: usize,
    progress: u64,
    output_bytes: usize,
    tx_completed: u64,
    rx_delivered: u64,
    pool: Vec<Vec<u8>>,
    rx_pool: Vec<VecDeque<u8>>,
    empty_since_ping: bool,
    failure: Option<Error>,
    pressured: bool,
    pressure_epoch: u64,
    active: bool,
    last_nop: Option<Instant>,
    promoted: bool,
    pong: Option<Vec<u8>>,
    nop: bool,
    peer_close: Option<Vec<u8>>,
    #[cfg(feature = "diagnostics")]
    stats: Counters,
}
impl Hub {
    // Detach both caches under the lock and free their allocations outside it.
    fn take_spare_buffers(&mut self) -> (Vec<Vec<u8>>, Vec<VecDeque<u8>>) {
        (
            std::mem::take(&mut self.pool),
            std::mem::take(&mut self.rx_pool),
        )
    }

    fn take_packet_buffer(&mut self, needed: usize) -> Option<Vec<u8>> {
        // Keep the common LIFO path constant time. Only search the bounded
        // pool on a miss, before growing a buffer under the session lock.
        if self.pool.last()?.capacity() < needed
            && let Some(index) = self.pool.iter().rposition(|buf| buf.capacity() >= needed)
        {
            return Some(self.pool.swap_remove(index));
        }
        self.pool.pop()
    }

    fn check(&self) -> Result<()> {
        self.failure.map_or(Ok(()), Err)
    }
    fn alloc(&mut self) -> Result<u32> {
        loop {
            self.next = self.next.checked_add(2).ok_or(Error::Exhausted)?;
            if !self.slots.contains_key(&self.next) {
                return Ok(self.next);
            }
        }
    }
    fn register(&mut self, id: u32, cfg: Config, local: bool) -> Result<Arc<Signal>> {
        self.check()?;
        if self.slots.len() >= cfg.max_streams {
            return Err(Error::Capacity);
        }
        let slot = Slot::new(cfg, local);
        let sig = slot.sig.clone();
        self.slots.insert(id, slot);
        self.empty_since_ping = false;
        #[cfg(feature = "diagnostics")]
        {
            self.stats.opened += 1;
        }
        Ok(sig)
    }
    fn queue_accept(&mut self, id: u32, cfg: Config) -> Result<()> {
        self.register(id, cfg, false)?;
        let prev = self.accept.tail;
        if let Some(prev) = prev {
            self.slots
                .get_mut(&prev)
                .unwrap()
                .accept_links
                .as_mut()
                .unwrap()
                .next = Some(id);
        } else {
            self.accept.head = Some(id);
        }
        self.slots.get_mut(&id).unwrap().accept_links = Some(AcceptLinks { prev, next: None });
        self.accept.tail = Some(id);
        self.accept.len += 1;
        Ok(())
    }
    fn unlink_accept(&mut self, links: AcceptLinks) {
        if let Some(prev) = links.prev {
            self.slots
                .get_mut(&prev)
                .unwrap()
                .accept_links
                .as_mut()
                .unwrap()
                .next = links.next;
        } else {
            self.accept.head = links.next;
        }
        if let Some(next) = links.next {
            self.slots
                .get_mut(&next)
                .unwrap()
                .accept_links
                .as_mut()
                .unwrap()
                .prev = links.prev;
        } else {
            self.accept.tail = links.prev;
        }
        self.accept.len -= 1;
    }
    fn pop_accept(&mut self) -> Option<(u32, Arc<Signal>)> {
        let id = self.accept.head?;
        let slot = self.slots.get_mut(&id).unwrap();
        let sig = slot.sig.clone();
        let links = slot.accept_links.take().unwrap();
        self.unlink_accept(links);
        Some((id, sig))
    }
    fn ready_count(&self) -> usize {
        self.ready.len + self.bulk_ready.len
    }
    fn schedule(&mut self, id: u32, lane: ReadyLane) {
        let queue = match lane {
            ReadyLane::Priority => &mut self.ready,
            ReadyLane::Bulk => &mut self.bulk_ready,
        };
        let prev = queue.tail;
        if let Some(prev) = prev {
            self.slots
                .get_mut(&prev)
                .unwrap()
                .ready_links
                .as_mut()
                .unwrap()
                .next = Some(id);
        } else {
            queue.head = Some(id);
        }
        queue.tail = Some(id);
        queue.len += 1;
        let slot = self.slots.get_mut(&id).unwrap();
        debug_assert!(slot.ready_links.is_none());
        slot.ready_links = Some(ReadyLinks {
            lane,
            prev,
            next: None,
        });
        #[cfg(feature = "diagnostics")]
        {
            self.stats.peak_ready = self.stats.peak_ready.max(self.ready_count());
        }
    }
    fn unschedule(&mut self, id: u32) {
        let links = self.slots.get_mut(&id).unwrap().ready_links.take().unwrap();
        let queue = match links.lane {
            ReadyLane::Priority => &mut self.ready,
            ReadyLane::Bulk => &mut self.bulk_ready,
        };
        if let Some(prev) = links.prev {
            self.slots
                .get_mut(&prev)
                .unwrap()
                .ready_links
                .as_mut()
                .unwrap()
                .next = links.next;
        } else {
            queue.head = links.next;
        }
        if let Some(next) = links.next {
            self.slots
                .get_mut(&next)
                .unwrap()
                .ready_links
                .as_mut()
                .unwrap()
                .prev = links.prev;
        } else {
            queue.tail = links.prev;
        }
        queue.len -= 1;
    }
    fn enqueue(&mut self, id: u32, core: &Core) {
        let st = &self.slots[&id];
        // An UPDATE can arrive while a bulk payload is already queued.
        // Promote the existing turn only once and preserve per-stream order.
        if let Some(links) = &st.ready_links {
            if links.lane == ReadyLane::Bulk && st.update.is_some() && !st.credit_last {
                self.unschedule(id);
                self.schedule(id, ReadyLane::Priority);
            }
            return;
        }
        if let Some(lane) = st.next_lane(core.cfg.policy) {
            self.schedule(id, lane);
            if self.ready_count() == 1 {
                core.writer.notify_one();
            }
        }
    }
    fn reap(&mut self, id: u32) {
        let Some(mut st) = self.slots.get(&id) else {
            return;
        };
        if st.ready_links.is_some() && !st.has_turn() {
            self.unschedule(id);
            st = &self.slots[&id];
        }

        if st.sig.fin.load(Ordering::Acquire)
            // A previous FIN may have completed before the reset write.
            && !st.reset_pending
            && (st.remote || st.sig.reset.load(Ordering::Acquire))
            && st.rx.is_empty()
            && st.ready_links.is_none()
        {
            let s = self.slots.remove(&id).unwrap();
            s.sig.eof.store(true, Ordering::Release);
            s.sig.wake();
            #[cfg(feature = "diagnostics")]
            {
                self.stats.released += 1;
            }
        }
    }
    fn reset(&mut self, id: u32, core: &Core, from_peer: bool) {
        let Some(s) = self.slots.get_mut(&id) else {
            return;
        };
        if s.sig.reset.swap(true, Ordering::AcqRel) {
            return;
        }
        let n = s.rx.len();
        s.rx = VecDeque::new();
        s.update = None;
        // FIN seals only our writes. A later local abort must still stop
        // the peer's response. Upgrade a queued FIN or follow a sent one.
        // Never reflect a reset or send a second FIN to a legacy peer.
        let send_reset = core.stream_reset && !from_peer;
        if !s.sealed || (send_reset && !s.remote) {
            s.sealed = true;
            s.fin_pending = true;
            s.reset_pending = send_reset;
        }
        s.sig.wake();
        if from_peer && let Some(links) = s.accept_links.take() {
            self.unlink_accept(links);
        }
        self.release(n, core);
        self.enqueue(id, core);
        self.reap(id);
        #[cfg(feature = "diagnostics")]
        {
            self.stats.resets += 1;
        }
        core.space.notify_waiters();
        core.capacity.notify_one();
    }
    fn publish_backlog(&self, core: &Core) {
        let tx = self.output_bytes as u32;
        core.backlog.store(
            (u64::from(tx) << 32) | u64::from(self.budget.used()),
            Ordering::Relaxed,
        );
    }

    fn release(&mut self, n: usize, core: &Core) {
        if self.budget.release(n as u32).expect("charged payload") {
            core.capacity.notify_one()
        }
        if core.track_load {
            self.publish_backlog(core);
        }
    }
}
#[derive(Default)]
struct Drain {
    closes_first: bool,
    requested: AtomicBool,
    sent: Notify,
    received: Notify,
}

struct Core {
    paired_activity: AtomicU64,
    drain: Option<Drain>,
    track_load: bool,
    backlog: AtomicU64,
    rates: AtomicU64,
    write_stall_ms: AtomicU32,
    closed: AtomicBool,
    deprioritized: AtomicBool,
    peer_stalled: AtomicBool,
    tcp_out: AtomicU32,
    tcp_in: AtomicU32,
    tcp_busy: AtomicBool,
    tcp_requested: AtomicBool,
    recovering: Arc<AtomicBool>,
    terminal_close: Arc<AtomicBool>,
    hints: bool,
    stream_reset: bool,
    cfg: Config,
    hub: Mutex<Hub>,
    writer: Notify,
    capacity: Notify,
    incoming: Notify,
    space: Notify,
    stop: Supervisor,
}
impl Core {
    fn lock(&self) -> MutexGuard<'_, Hub> {
        #[cfg(feature = "diagnostics")]
        let start = std::time::Instant::now();
        let guard = self.hub.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(feature = "diagnostics")]
        let guard = {
            let mut h = guard;
            h.stats.locks += 1;
            h.stats.lock_ns += start.elapsed().as_nanos() as u64;
            h
        };
        guard
    }
    fn fail(&self, cause: Error) {
        let mut h = self.lock();
        if h.failure.is_some() {
            return;
        }
        h.failure = Some(cause);
        self.closed.store(true, Ordering::Relaxed);
        self.deprioritized.store(true, Ordering::Relaxed);
        #[cfg(feature = "diagnostics")]
        {
            h.stats.released += h.slots.len() as u64;
            if cause != Error::Closed {
                h.stats.failures += 1
            }
        }
        // Publish terminal state and detach all slots atomically. Woken
        // readers can observe failure without queuing behind the whole map.
        let retired = std::mem::take(&mut h.slots);
        h.ready = ReadyQueue::default();
        h.bulk_ready = ReadyQueue::default();
        h.refusal = None;
        let spares = h.take_spare_buffers();
        h.accept = PendingAccepts::default();
        h.payloads = 0;
        h.output_bytes = 0;
        self.backlog.store(0, Ordering::Relaxed);
        h.pressured = false;
        h.pong = None;
        h.peer_close = None;
        h.budget = Bucket::new(self.cfg.receive).unwrap();
        drop(h);
        drop(spares);
        for slot in retired.into_values() {
            slot.sig.wake()
        }
        self.stop.request_stop();
        self.incoming.notify_waiters();
        self.space.notify_waiters();
        self.writer.notify_one();
        self.capacity.notify_one()
    }
    fn scope(&self, d: Duration) -> Scope {
        Scope::new(self.stop.token(), Deadline::after(d).unwrap())
    }
}
pub use wire::{Inbound, Outbound};
pub struct Port {
    pub stop: wssmux_transport::Stop,
    pub recovering: Arc<AtomicBool>,
    pub terminal_close: Arc<AtomicBool>,
    pub inbound: Inbound,
    pub outbound: Outbound,
}

/// Keep the session alive while using its streams. Drop is a forced cancellation.
pub struct Session {
    core: Arc<Core>,
    tasks: tokio::sync::Mutex<JoinSet<()>>,
}
impl Session {
    pub fn start(up: Upgraded, role: Role, cfg: Config) -> Result<Self> {
        Self::start_with_load_tracking(up, role, cfg, false)
    }

    /// Enable directional load snapshots only for consumers that use them.
    pub fn start_with_load_tracking(
        up: Upgraded,
        role: Role,
        cfg: Config,
        track_load: bool,
    ) -> Result<Self> {
        if up.info.route != Route::Data
            || up.info.version != cfg.version
            || up.info.ticket.is_some()
        {
            return Err(Error::Config);
        }
        Self::attach(
            |c| wire::spawn(c, up.carrier),
            false,
            role,
            cfg,
            up.info.data_heartbeat_4s,
            up.info.stream_reset,
            track_load,
        )
    }
    /// The session owns the driver task and cancels it on shutdown.
    /// The driver clears Port::recovering after initial synchronization.
    pub fn start_managed<F: std::future::Future<Output = ()> + Send + 'static>(
        role: Role,
        cfg: Config,
        stream_reset: bool,
        track_load: bool,
        driver: impl FnOnce(Port) -> F,
    ) -> Result<Self> {
        Self::attach(
            |c| wire::managed(c, driver),
            true,
            role,
            cfg,
            true,
            stream_reset,
            track_load,
        )
    }
    fn attach(
        spawn: impl FnOnce(&Arc<Core>) -> JoinSet<()>,
        managed: bool,
        role: Role,
        cfg: Config,
        hints: bool,
        stream_reset: bool,
        track_load: bool,
    ) -> Result<Self> {
        cfg.validate()?;
        tokio::runtime::Handle::try_current().map_err(|_| Error::Driver)?;
        let h = Hub {
            slots: HashMap::new(),
            next: u32::from(role == Role::Client),
            ready: ReadyQueue::default(),
            bulk_ready: ReadyQueue::default(),
            refusal: None,
            budget: Bucket::new(cfg.receive).unwrap(),
            accept: PendingAccepts::default(),
            payloads: 0,
            progress: 0,
            output_bytes: 0,
            tx_completed: 0,
            rx_delivered: 0,
            pool: Vec::new(),
            rx_pool: Vec::new(),
            empty_since_ping: false,
            failure: None,
            pressured: false,
            pressure_epoch: 0,
            active: false,
            last_nop: None,
            promoted: false,
            pong: None,
            nop: false,
            peer_close: None,
            #[cfg(feature = "diagnostics")]
            stats: Counters::default(),
        };
        let core = Arc::new(Core {
            paired_activity: AtomicU64::new(0),
            drain: managed.then(|| Drain {
                closes_first: role == Role::Server,
                ..Default::default()
            }),
            track_load: track_load || cfg.isolate_backlog,
            backlog: AtomicU64::new(0),
            rates: AtomicU64::new(0),
            write_stall_ms: AtomicU32::new(0),
            closed: AtomicBool::new(false),
            deprioritized: AtomicBool::new(false),
            peer_stalled: AtomicBool::new(false),
            tcp_out: AtomicU32::new(0),
            tcp_in: AtomicU32::new(0),
            tcp_busy: AtomicBool::new(false),
            tcp_requested: AtomicBool::new(false),
            recovering: Arc::new(AtomicBool::new(managed)),
            terminal_close: Arc::default(),
            hints,
            stream_reset,
            cfg,
            hub: Mutex::new(h),
            writer: Notify::new(),
            capacity: Notify::new(),
            incoming: Notify::new(),
            space: Notify::new(),
            stop: Supervisor::new(RuntimeConfig::new(1, 3).unwrap()),
        });
        let jobs = spawn(&core);
        Ok(Self {
            core,
            tasks: tokio::sync::Mutex::new(jobs),
        })
    }
    /// Both peers negotiated the four-second data heartbeat.
    pub fn supports_hints(&self) -> bool {
        self.core.hints
    }
    /// Send only on sessions with negotiated heartbeat hints.
    fn tcp_hint(&self, id: u32) {
        if self.supports_hints() {
            self.core.tcp_out.store(id, Ordering::Relaxed);
            self.core.lock().nop = true;
            self.core.writer.notify_one();
        }
    }
    pub fn request_tcp_score(&self) {
        self.tcp_hint(wire::TCP_REQUEST)
    }
    pub fn tcp_score_requested(&self) -> bool {
        self.core.tcp_requested.load(Ordering::Relaxed)
    }
    pub fn report_tcp_score(&self, penalty: u8) {
        if self.tcp_score_requested() {
            self.tcp_hint(wire::TCP_SCORE + u32::from(penalty.min(16)))
        }
    }
    pub fn take_tcp_activity(&self) -> bool {
        self.core.tcp_busy.swap(false, Ordering::Relaxed)
    }
    pub fn take_tcp_score(&self) -> Option<u8> {
        self.core
            .tcp_in
            .swap(0, Ordering::Relaxed)
            .checked_sub(1)
            .map(|p| p as u8)
    }
    /// Terminal state for lock-free pool scans. A concurrent close can still
    /// race an open, which checks the failure under the hub lock.
    pub fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::Relaxed)
    }
    pub fn recovering(&self) -> bool {
        self.core.recovering.load(Ordering::Relaxed)
    }
    /// Advisory only. Prefer another carrier for new streams when possible.
    /// No hub lock is needed while scanning the pool.
    pub fn deprioritized(&self) -> bool {
        self.recovering()
            || self.core.deprioritized.load(Ordering::Relaxed)
            || self.core.peer_stalled.load(Ordering::Relaxed)
            || (self.core.cfg.isolate_backlog
                && self.core.backlog.load(Ordering::Relaxed) as u32
                    >= self.core.cfg.receive.div_ceil(2))
    }
    /// Approximate queued data in 64 KiB bands, for ranking eligible sessions.
    pub fn backlog_band(&self) -> usize {
        let q = self.core.backlog.load(Ordering::Relaxed);
        (((q >> 32) + u64::from(q as u32)) >> 16) as usize
    }
    /// Queue drain time in coarse 32 ms bands. Low rates use a conservative
    /// prior because observed application throughput is demand-limited.
    pub fn queue_delay_band(&self) -> u64 {
        let q = self.core.backlog.load(Ordering::Relaxed);
        if q == 0 {
            return 0;
        }
        let rates = self.core.rates.load(Ordering::Relaxed);
        let delay = |bytes: u32, rate: u32| {
            (u64::from(bytes) / 65536 * 65536 * 32) / u64::from(rate.max(1 << 20))
        };
        let tx = (q >> 32) as u32;
        let stall = if tx == 0 {
            0
        } else {
            self.core.write_stall_ms.load(Ordering::Relaxed) / 32
        };
        (delay(tx, (rates >> 32) as u32) + u64::from(stall)).max(delay(q as u32, rates as u32))
    }

    /// Recent completed transmit bytes per second. Zero includes unknown/idle.
    pub fn recent_send_rate(&self) -> u32 {
        (self.core.rates.load(Ordering::Relaxed) >> 32) as u32
    }
    /// Recent delivered receive bytes per second. Zero includes unknown/idle.
    pub fn recent_receive_rate(&self) -> u32 {
        self.core.rates.load(Ordering::Relaxed) as u32
    }
    /// Payload consumed or submitted, excluding control frames.
    pub fn progress(&self) -> u64 {
        self.core.lock().progress
    }
    /// Idle retirement also considers relay activity on a paired lane.
    /// Keep these events separate from the carrier's payload byte count.
    pub fn drain_progress(&self) -> (u64, u64) {
        (
            self.progress(),
            self.core.paired_activity.load(Ordering::Relaxed),
        )
    }

    pub fn status(&self) -> Status {
        let h = self.core.lock();
        Status {
            active: h.slots.len(),
            ready: h.ready_count(),
            payloads: h.payloads,
            pending_accept: h.accept.len,
            buffered: h.budget.used(),
            blocked: h.pressured,
            error: h.failure,
            #[cfg(feature = "diagnostics")]
            counters: h.stats,
        }
    }
    fn begin_open(&self, enqueue: bool) -> Result<Stream> {
        let mut h = self.core.lock();
        h.check()?;
        let id = h.alloc()?;
        let sig = h.register(id, self.core.cfg, true)?;
        if enqueue {
            h.enqueue(id, &self.core);
        }
        Ok(Stream {
            id,
            sig,
            core: self.core.clone(),
        })
    }

    /// Reserve a stream for an immediate nonempty write. The first write
    /// queues SYN and payload together. Do not wait for a read first.
    /// Dropping the reservation follows the normal stream reset path.
    pub fn open_for_write(&self) -> Result<Stream> {
        self.begin_open(false)
    }

    pub async fn open(&self) -> Result<Stream> {
        let stream = self.begin_open(true)?;
        timeout(
            Duration::from_secs(30),
            stream.wait_for(|s| s.opened.load(Ordering::Acquire)),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        Ok(stream)
    }
    pub async fn accept(&self) -> Result<Stream> {
        loop {
            let wait = self.core.incoming.notified();
            {
                let mut h = self.core.lock();
                h.check()?;
                if let Some((id, sig)) = h.pop_accept() {
                    self.core.capacity.notify_one();
                    return Ok(Stream {
                        id,
                        sig,
                        core: self.core.clone(),
                    });
                }
            }
            wait.await
        }
    }
    /// Called once after local relay tasks have finished. A completed
    /// socket write alone cannot prove the final FIN reached the peer.
    pub async fn finish_drain(&self) {
        if let Some(drain) = &self.core.drain {
            drain.requested.store(true, Ordering::Release);
            self.core.lock().nop = true;
            self.core.writer.notify_one();
            drain.sent.notified().await;
            drain.received.notified().await;
            // The physical dialer closes first. If the listener closed
            // immediately after sending DONE the dialer could mistake
            // that EOF for path loss and open a redundant connection.
            if drain.closes_first {
                self.core.terminal_close.store(true, Ordering::Release);
            } else {
                self.closed().await;
            }
        }
    }
    /// Administrative eviction is terminal even if the other side has
    /// not yet consumed queued bytes. Normal drains wait for both DONE markers.
    pub fn evict(&self) {
        self.core.terminal_close.store(true, Ordering::Release);
        self.close();
    }
    pub fn close(&self) {
        self.core.fail(Error::Closed)
    }
    pub async fn closed(&self) -> Error {
        self.core.stop.token().cancelled().await;
        self.status().error.unwrap_or(Error::Driver)
    }
    /// Interrupt carrier I/O and join every driver, even after remote failure.
    pub async fn shutdown(&self) -> Result<()> {
        self.close();
        let mut tasks = self.tasks.lock().await;
        let mut failed = false;
        while let Some(t) = tasks.join_next().await {
            failed |= t.is_err()
        }
        if failed { Err(Error::Driver) } else { Ok(()) }
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        self.close()
    }
}

/// Share with Arc to read and write simultaneously. Last drop abandons this stream only.
pub struct Stream {
    id: u32,
    sig: Arc<Signal>,
    core: Arc<Core>,
}
impl Stream {
    /// The shared receive budget is blocking the carrier reader.
    pub fn receive_blocked(&self) -> bool {
        self.receive_pressure_epoch().is_some()
    }

    /// Identify the current period of receive backpressure while this stream has queued data.
    pub fn receive_pressure_epoch(&self) -> Option<u64> {
        let hub = self.core.lock();
        (hub.pressured && hub.slots.get(&self.id).is_some_and(|s| !s.rx.is_empty()))
            .then_some(hub.pressure_epoch)
    }

    /// A paired relay made progress on one of its two streams.
    pub fn note_pair_activity(&self) {
        self.core.paired_activity.fetch_add(1, Ordering::Relaxed);
    }

    /// Effective sender frame length after transport alignment.
    pub fn frame_size(&self) -> u16 {
        self.core.cfg.frame
    }
    pub fn id(&self) -> u32 {
        self.id
    }
    fn slot<'a>(&self, h: &'a mut Hub) -> Result<&'a mut Slot> {
        h.check()?;
        if self.sig.reset.load(Ordering::Acquire) {
            return Err(Error::Reset);
        }
        h.slots
            .get_mut(&self.id)
            .filter(|s| Arc::ptr_eq(&s.sig, &self.sig))
            .ok_or(Error::Closed)
    }
    async fn wait_for(&self, ready: impl Fn(&Signal) -> bool) -> Result<()> {
        loop {
            let wake = self.sig.write.notified();
            if ready(&self.sig) {
                return Ok(());
            }
            if self.sig.reset.load(Ordering::Acquire) {
                return Err(Error::Reset);
            }
            self.core.lock().check()?;
            wake.await
        }
    }
    pub fn available(&self) -> Result<u32> {
        self.slot(&mut self.core.lock())?
            .send
            .available()
            .map_err(|_| Error::ConsumedAhead)
    }
    pub async fn read(&self, out: &mut [u8]) -> Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        Ok(self.read_when_ready(|| out).await?.map_or(0, |(_, n)| n))
    }

    /// Acquire a destination only when bytes are present. The supplier
    /// runs under the session lock and must not block or re-enter smux.
    pub async fn read_when_ready<B: AsMut<[u8]>>(
        &self,
        buffer: impl FnOnce() -> B,
    ) -> Result<Option<(B, usize)>> {
        self.read_sized(|_| buffer()).await
    }

    /// Like read_when_ready, with the queued byte count at the point of
    /// consumption. The callback runs under the same lock as the copy.
    pub async fn read_sized<B: AsMut<[u8]>>(
        &self,
        buffer: impl FnOnce(usize) -> B,
    ) -> Result<Option<(B, usize)>> {
        loop {
            let wake = self.sig.read.notified();
            {
                let mut h = self.core.lock();
                if self.sig.reset.load(Ordering::Acquire) {
                    return Err(Error::Reset);
                }
                if self.sig.eof.load(Ordering::Acquire) {
                    return Ok(None);
                }
                let free = h.budget.remaining();
                let streams = h.slots.len();
                let st = self.slot(&mut h)?;
                if !st.rx.is_empty() {
                    let mut buf = buffer(st.rx.len());
                    let out = buf.as_mut();
                    let n = out.len().min(st.rx.len());
                    if n == 0 {
                        return Err(Error::Config);
                    }
                    let (a, b) = st.rx.as_slices();
                    let k = n.min(a.len());
                    out[..k].copy_from_slice(&a[..k]);
                    out[k..n].copy_from_slice(&b[..n - k]);
                    if n == st.rx.len() {
                        st.rx.clear();
                    } else {
                        st.rx.drain(..n);
                    }
                    let cache = if self.core.cfg.cache_rx
                        && st.rx.is_empty()
                        && (MIN_POOLED_RX..=262144).contains(&st.rx.capacity())
                    {
                        Some(std::mem::take(&mut st.rx))
                    } else {
                        None
                    };
                    if st.rx.capacity() > 4 * st.rx.len() + 16384 {
                        let remaining = st.rx.len();
                        // Reclaim the high-water allocation, but leave room
                        // for the next arrival while this stream has data.
                        let target = if remaining == 0 {
                            0
                        } else {
                            2 * remaining + 8192
                        };
                        st.rx.shrink_to(target);
                    }
                    // Reading can only create a new writer turn via credit.
                    // Only the last read after remote FIN can finish a live slot.
                    let drained = st.remote && st.rx.is_empty();
                    let update = st.credit(self.core.cfg, streams, n as u32, free);
                    if let Some(u) = update {
                        st.update = Some(u)
                    }
                    h.progress = h.progress.wrapping_add(n as u64);
                    if let Some(buf) = cache
                        && h.rx_pool.len() < 16
                    {
                        h.rx_pool.push(buf)
                    }
                    if self.core.track_load {
                        h.rx_delivered = h.rx_delivered.saturating_add(n as u64);
                    }
                    h.release(n, &self.core);
                    if update.is_some() {
                        h.enqueue(self.id, &self.core);
                    }
                    if drained {
                        h.reap(self.id);
                    }
                    return Ok(Some((buf, n)));
                }
                if st.remote {
                    return Ok(None);
                }
            }
            wake.await
        }
    }
    /// One cancel-safe admission. Once accepted the bytes belong to the carrier.
    pub async fn admit(&self, src: &[u8]) -> Result<usize> {
        self.admit_tagged(src).await.map(|(n, _)| n)
    }
    async fn admit_tagged(&self, src: &[u8]) -> Result<(usize, u64)> {
        if src.is_empty() {
            return Ok((0, 0));
        }
        let cfg = self.core.cfg;
        loop {
            let wake = self.sig.write.notified();
            let space = self.core.space.notified();
            let full;
            #[cfg(feature = "diagnostics")]
            let no_credit;
            {
                let mut h = self.core.lock();
                let turn = if cfg.policy == Policy::Short && h.ready_count() != 0 {
                    32768
                } else {
                    131072
                };
                let st = self.slot(&mut h)?;
                if st.sealed {
                    return Err(Error::Closed);
                }
                let n = src
                    .len()
                    .min(
                        (usize::from(cfg.frame)
                            * usize::from(if cfg.policy != Policy::Batch {
                                cfg.group
                            } else {
                                1
                            }))
                        .min(turn),
                    )
                    .min(st.send.available().map_err(|_| Error::ConsumedAhead)? as usize);
                let eligible = n > 0 && !st.busy;
                full = eligible && h.payloads == cfg.output_slots;
                if eligible && !full {
                    let frame = usize::from(cfg.frame);
                    let needed = n + 8 * n.div_ceil(frame);
                    let existing = h.take_packet_buffer(needed);
                    #[cfg(feature = "diagnostics")]
                    {
                        if existing.is_some() {
                            h.stats.reused += 1
                        }
                    }
                    #[cfg(feature = "diagnostics")]
                    let build = std::time::Instant::now();
                    let mut buf = existing.unwrap_or_default();
                    buf.clear();
                    buf.reserve(needed);
                    let st = self.slot(&mut h)?;
                    // Each piece is still a real Go-compatible PSH with its
                    // own length. Credit is reserved once under the hub lock.
                    for part in src[..n].chunks(frame) {
                        let header =
                            Header::new(cfg.version, Command::Push, StreamId(self.id), part.len())
                                .unwrap();
                        buf.extend_from_slice(&header.encode());
                        buf.extend_from_slice(part);
                    }
                    st.send.commit_group(n as u32).expect("reserved window");
                    st.busy = true;
                    st.serial += 1;
                    let serial = st.serial;
                    let encoded = buf.len();
                    st.packet = Some(buf);
                    #[cfg(feature = "diagnostics")]
                    {
                        st.queued_at = Some(std::time::Instant::now());
                        h.stats.build_ns += build.elapsed().as_nanos() as u64;
                        h.stats.small += u64::from(n <= 256);
                        h.stats.packets += 1;
                        h.stats.payload_bytes += n as u64;
                    }
                    h.payloads += 1;
                    if n >= 4096 && !self.core.tcp_busy.load(Ordering::Relaxed) {
                        self.core.tcp_busy.store(true, Ordering::Relaxed);
                    }
                    // Drain expiry needs payload progress even without load sampling.
                    h.progress = h.progress.wrapping_add(n as u64);
                    if self.core.track_load {
                        h.output_bytes += encoded;
                        h.publish_backlog(&self.core);
                    }
                    h.enqueue(self.id, &self.core);
                    return Ok((n, serial));
                }
                #[cfg(feature = "diagnostics")]
                {
                    no_credit = n == 0;
                    h.stats.waits += 1;
                }
            }
            #[cfg(feature = "diagnostics")]
            let tick = std::time::Instant::now();
            if full {
                space.await
            } else {
                wake.await
            }
            #[cfg(feature = "diagnostics")]
            {
                let elapsed = tick.elapsed().as_nanos() as u64;
                let mut h = self.core.lock();
                if full {
                    h.stats.full_ns += elapsed
                } else if no_credit {
                    h.stats.credit_ns += elapsed
                } else {
                    h.stats.busy_ns += elapsed
                }
            }
        }
    }
    pub async fn flush(&self) -> Result<()> {
        let target = {
            let mut h = self.core.lock();
            if self.sig.eof.load(Ordering::Acquire) && !self.sig.reset.load(Ordering::Acquire) {
                return Ok(());
            }
            self.slot(&mut h)?.serial
        };
        self.wait_for(|s| s.ack.load(Ordering::Acquire) >= target)
            .await
    }
    /// Includes admitted (possibly still in-flight) bytes on timeout. Never replay that prefix.
    pub async fn write_until(
        &self,
        src: &[u8],
        until: Instant,
    ) -> std::result::Result<(), WriteError> {
        let mut admitted = 0;
        let work = async {
            while admitted < src.len() {
                if Instant::now() >= until {
                    return Err(Error::Timeout);
                }
                admitted += self.admit(&src[admitted..]).await?;
            }
            if admitted != 0 {
                self.flush().await?
            }
            Ok(())
        };
        timeout_at(until, work)
            .await
            .unwrap_or(Err(Error::Timeout))
            .map_err(|cause| WriteError { admitted, cause })
    }
    /// The bridge has exactly one producer per stream. Wait for the
    /// serial reserved by its last admission, without a second hub lookup.
    /// General writers retain write_all's shared flush semantics.
    pub async fn write_relay(&self, src: &[u8]) -> Result<()> {
        self.write_buffer(src).await
    }

    /// Release the caller's scratch space immediately after copying the
    /// last byte. The original ACK remains the completion boundary.
    pub async fn write_buffer(&self, buffer: impl AsRef<[u8]>) -> Result<()> {
        self.write_buffer_with_progress(buffer, || {}).await
    }

    /// Report each successful admission, including partial writes under flow
    /// control. Admission is local progress, not confirmation of delivery.
    pub async fn write_buffer_with_progress(
        &self,
        buffer: impl AsRef<[u8]>,
        mut progress: impl FnMut(),
    ) -> Result<()> {
        let mut src = buffer.as_ref();
        while !src.is_empty() {
            let (n, serial) = self.admit_tagged(src).await?;
            progress();
            src = &src[n..];
            if src.is_empty() {
                drop(buffer);
                return self
                    .wait_for(|s| s.ack.load(Ordering::Acquire) >= serial)
                    .await;
            }
        }
        Ok(())
    }
    pub async fn write_all(&self, mut src: &[u8]) -> Result<()> {
        if src.is_empty() {
            return Ok(());
        }
        while !src.is_empty() {
            let n = self.admit(src).await?;
            src = &src[n..]
        }
        self.flush().await
    }
    pub async fn close_write(&self) -> Result<()> {
        {
            let mut h = self.core.lock();
            let s = self.slot(&mut h)?;
            if s.sealed {
                return Err(Error::Closed);
            }
            s.sealed = true;
            s.fin_pending = true;
            h.enqueue(self.id, &self.core);
            self.core.space.notify_waiters();
            self.sig.write.notify_waiters()
        }
        let limit = Duration::from_secs(30);
        let deadline = Instant::now() + limit;
        let mut fin = std::pin::pin!(self.wait_for(|s| s.fin.load(Ordering::Acquire)));
        match timeout_at(deadline, &mut fin).await {
            Ok(result) => result,
            // Recovery starts after failure detection. Give a pending FIN one
            // bounded extension while the driver reconnects and replays its batch.
            Err(_) if self.core.recovering.load(Ordering::Acquire) => {
                timeout_at(deadline + limit, fin)
                    .await
                    .map_err(|_| Error::Timeout)?
            }
            Err(_) => Err(Error::Timeout),
        }
    }
    /// Wait for a reset or carrier failure even after read EOF. Clean FINs
    /// do not resolve this future. Race it against the remaining send work.
    pub async fn aborted(&self) -> Error {
        // Session failure only wakes stream signals still registered in the hub.
        let _ = self
            .core
            .stop
            .token()
            .until(async {
                loop {
                    let wake = self.sig.read.notified();
                    if self.sig.reset.load(Ordering::Acquire) {
                        break;
                    }
                    wake.await;
                }
            })
            .await;
        if self.sig.reset.load(Ordering::Acquire) {
            Error::Reset
        } else {
            self.core.lock().failure.unwrap_or(Error::Driver)
        }
    }

    /// Full close. Negotiated peers distinguish an abort from a clean FIN.
    pub fn reset(&self) {
        let mut h = self.core.lock();
        if self.slot(&mut h).is_ok() {
            h.reset(self.id, &self.core, false);
        }
    }
}
impl Drop for Stream {
    fn drop(&mut self) {
        // Reaping sets EOF only after removing this slot from the hub.
        if !self.sig.eof.load(Ordering::Acquire) {
            self.reset()
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mixed_packet_sizes_reuse_a_fitting_send_buffer() {
        let mut h = hub(1);
        assert!(h.take_packet_buffer(1).is_none());
        h.pool.push(Vec::with_capacity(32784));
        h.pool.push(Vec::with_capacity(520));
        assert_eq!(h.take_packet_buffer(32784).unwrap().capacity(), 32784);
        assert_eq!(h.take_packet_buffer(128).unwrap().capacity(), 520);
        assert!(h.pool.is_empty());
    }

    pub(super) fn hub(next: u32) -> Hub {
        Hub {
            slots: HashMap::new(),
            next,
            ready: ReadyQueue::default(),
            bulk_ready: ReadyQueue::default(),
            refusal: None,
            budget: Bucket::new(1 << 20).unwrap(),
            accept: PendingAccepts::default(),
            payloads: 0,
            progress: 0,
            output_bytes: 0,
            tx_completed: 0,
            rx_delivered: 0,
            pool: Vec::new(),
            rx_pool: Vec::new(),
            empty_since_ping: false,
            failure: None,
            pressured: false,
            pressure_epoch: 0,
            active: false,
            last_nop: None,
            promoted: false,
            pong: None,
            nop: false,
            peer_close: None,
            #[cfg(feature = "diagnostics")]
            stats: Counters::default(),
        }
    }
    #[test]
    fn allocation_exhaustion_and_no_reuse() {
        for first in [0u32, 1] {
            let mut h = hub(first);
            assert_eq!(h.alloc(), Ok(first + 2));
            h.next = u32::MAX - 3 + first;
            assert_eq!(h.alloc(), Ok(u32::MAX - 1 + first));
            for _ in 0..3 {
                assert_eq!(h.alloc(), Err(Error::Exhausted))
            }
        }
    }
    #[test]
    fn exact_growth_and_plain_first_byte() {
        let mut cfg = Config::new(Version::V2, true);
        cfg.receive = 1 << 20;
        cfg.stream = cfg.receive;
        let mut s = Slot::new(cfg, false);
        assert_eq!(s.credit(cfg, 1, 256, 1 << 19), None);
        assert_eq!(
            s.credit(cfg, 1, 1, (1 << 19) - 1),
            Some(Update {
                consumed: 257,
                window: 262144
            })
        );
        assert_eq!(s.credit(cfg, 1, 131071, 1 << 19), None);
        assert_eq!(
            s.credit(cfg, 1, 1, 1 << 19),
            Some(Update {
                consumed: 131329,
                window: 524288
            })
        );
        assert_eq!(s.credit(cfg, 1, 262144, 0).unwrap().window, 524288);
        cfg.secure = false;
        let mut s = Slot::new(cfg, false);
        assert_eq!(
            s.credit(cfg, 1, 1, 0),
            Some(Update {
                consumed: 1,
                window: 1 << 20
            })
        );
    }
    #[test]
    fn config_rejects_bad_limits() {
        let c = Config::new(Version::V2, true);
        for bad in [
            Config { frame: 0, ..c },
            Config { stream: 0, ..c },
            Config {
                output_slots: 0,
                ..c
            },
            Config { receive: 1, ..c },
            Config {
                max_streams: 65537,
                ..c
            },
            Config {
                keepalive: Some((Duration::ZERO, Duration::ZERO)),
                ..c
            },
        ] {
            assert_eq!(bad.validate(), Err(Error::Config))
        }
    }
}
