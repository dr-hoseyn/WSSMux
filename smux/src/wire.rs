use super::*;
use std::future::Future;
use wssmux_websocket as ws;

use tokio::sync::mpsc;

struct Record {
    bytes: Box<[u8]>,
    range: std::ops::Range<usize>,
}

/// Hand completed records directly to the persistent parser. Reserve the
/// single queue slot before swapping buffers so cancellation commits nothing.
pub struct Inbound {
    queue: mpsc::Sender<Record>,
    spare: mpsc::Receiver<Box<[u8]>>,
}
impl Inbound {
    fn channel() -> (Self, Reader) {
        let (queue, reader) = mpsc::channel(1);
        // A burst can need a third record buffer while the parser still
        // owns one. Keep only one spare once the queue drains.
        let (recycle, spare) = mpsc::channel(1);
        (Self { queue, spare }, Reader::Managed(reader, recycle))
    }

    pub async fn commit(
        &mut self,
        buf: &mut Box<[u8]>,
        range: std::ops::Range<usize>,
    ) -> Result<()> {
        if range.is_empty() || range.end > buf.len() {
            return Err(Error::Protocol);
        }
        let slot = self.queue.reserve().await.map_err(|_| Error::Closed)?;
        let next = self
            .spare
            .try_recv()
            .ok()
            .filter(|b| b.len() == buf.len())
            .unwrap_or_else(|| vec![0; buf.len()].into_boxed_slice());
        slot.send(Record {
            bytes: std::mem::replace(buf, next),
            range,
        });
        Ok(())
    }
}
enum Reader {
    Managed(mpsc::Receiver<Record>, mpsc::Sender<Box<[u8]>>),
    #[cfg(test)]
    Pipe(tokio::io::DuplexStream),
    Framed(ws::Reader),
    Raw(ws::Input),
}
enum Writer {
    #[cfg(test)]
    Test(tokio::io::DuplexStream),
    Framed(ws::Writer),
    Raw(wssmux_transport::Tx),
}
impl Reader {
    async fn receive(&mut self, buf: &mut [u8], s: &mut Scope) -> ws::Result<ws::Chunk> {
        match self {
            Self::Managed(..) => unreachable!("managed records are swapped into Input"),
            #[cfg(test)]
            Self::Pipe(input) => {
                use tokio::io::AsyncReadExt;
                let len = input.read(buf).await.map_err(|_| ws::Error::Closed)?;
                if len == 0 {
                    return Err(ws::Error::Closed);
                }
                Ok(ws::Chunk {
                    kind: Kind::Binary,
                    len,
                    frame_end: true,
                    message_end: true,
                })
            }
            Self::Framed(r) => r.receive(buf, s).await,
            Self::Raw(r) => {
                let len = r.read(buf, s).await?;
                if len == 0 {
                    return Err(ws::Error::Closed);
                }
                Ok(ws::Chunk {
                    kind: Kind::Binary,
                    len,
                    frame_end: true,
                    message_end: true,
                })
            }
        }
    }
}
impl Writer {
    async fn respond(&mut self, k: Kind, b: &[u8], s: &mut Scope) -> ws::Result<()> {
        match self {
            #[cfg(test)]
            Self::Test(_) => unreachable!(),
            Self::Framed(w) => w.respond(k, b, s).await,
            Self::Raw(_) => Err(ws::Error::Closed),
        }
    }
    async fn payload(&mut self, mut b: &[u8], s: &mut Scope) -> ws::Result<()> {
        match self {
            #[cfg(test)]
            Self::Test(output) => {
                use tokio::io::AsyncWriteExt;
                output.write_all(b).await.map_err(|_| ws::Error::Closed)
            }
            Self::Framed(w) => w.send(Kind::Binary, true, b, s).await,
            Self::Raw(w) => {
                while !b.is_empty() {
                    let n = w.write(b, s).await?;
                    b = &b[n..];
                }
                Ok(w.flush(s).await?)
            }
        }
    }
}

struct Guard(Arc<Core>);
impl Drop for Guard {
    fn drop(&mut self) {
        self.0.fail(Error::Driver)
    }
}
async fn drive(c: Arc<Core>, job: impl Future<Output = Result<()>>) {
    let guard = Guard(c);
    let result = job.await;
    guard.0.fail(result.err().unwrap_or(Error::Closed))
}
pub(super) fn spawn(c: &Arc<Core>, socket: Carrier) -> JoinSet<()> {
    let (r, w) = match socket {
        Carrier::Framed(s) => {
            let (r, mut w) = s.split();
            if c.cfg.pack_prefix {
                w.pack_prefix()
            }
            (Reader::Framed(r), Writer::Framed(w))
        }
        Carrier::Raw(r, w) => (Reader::Raw(r), Writer::Raw(w)),
    };
    drivers(c, r, Some(w))
}

pub(super) fn managed<F: Future<Output = ()> + Send + 'static>(
    c: &Arc<Core>,
    driver: impl FnOnce(Port) -> F,
) -> JoinSet<()> {
    let (inbound, reader) = Inbound::channel();
    let mut jobs = drivers(c, reader, None);
    let outbound = Outbound {
        core: c.clone(),
        batch: Vec::with_capacity(16),
        give_data: false,
    };
    let mut stop = c.stop.token();
    let job = driver(Port {
        stop: stop.clone(),
        inbound,
        outbound,
        recovering: c.recovering.clone(),
        terminal_close: c.terminal_close.clone(),
    });
    jobs.spawn(drive(c.clone(), async move {
        let mut job = std::pin::pin!(job);
        if stop.until(&mut job).await.is_err() {
            // Allow the owner to distinguish intentional retirement from
            // transport loss, without blocking shutdown on a dead socket.
            let _ = timeout(Duration::from_millis(150), job).await;
        }
        Err(Error::Carrier)
    }));
    jobs
}
fn drivers(c: &Arc<Core>, r: Reader, w: Option<Writer>) -> JoinSet<()> {
    let mut jobs = JoinSet::new();
    jobs.spawn(drive(c.clone(), receive(c.clone(), r)));
    if let Some(w) = w {
        jobs.spawn(drive(c.clone(), send(c.clone(), w)));
    }
    if let Some((ping, check)) = c.cfg.keepalive {
        jobs.spawn(drive(c.clone(), heartbeat(c.clone(), ping, check)));
    }
    jobs
}
impl Hub {
    // Only trim after an entire sampling interval without a stream. Registering
    // even a short-lived stream resets the sample. Keep the carrier alive.
    fn trim_due(&mut self) -> bool {
        let empty = self.slots.is_empty();
        std::mem::replace(&mut self.empty_since_ping, empty) && empty
    }
}

// NOP has no stream semantics. Older peers ignore its ID. Never reflect
// peer_stalled: only a local observation may set this advisory marker.
pub(super) const TCP_REQUEST: u32 = u32::from_le_bytes(*b"TCP?");
pub(super) const TCP_SCORE: u32 = u32::from_le_bytes(*b"TCP@");
const DRAINED: u32 = u32::from_le_bytes(*b"DONE");
const STALLED: u32 = u32::from_le_bytes(*b"SLOW");

async fn heartbeat(c: Arc<Core>, ping: Duration, check: Duration) -> Result<()> {
    let now = Instant::now();
    let trim_interval = Duration::from_secs(20);
    let mut sampled = now;
    let mut pending = false;
    let mut trim_at = now + trim_interval;
    let mut recheck = None;
    let (mut p, mut t) = (now + ping, now + check);
    loop {
        c.stop
            .token()
            .until(tokio::time::sleep_until(recheck.unwrap_or(p).min(t)))
            .await
            .map_err(|_| Error::Closed)?;
        let now = Instant::now();
        let mut h = c.lock();
        h.check()?;
        let mut retired = None;
        // A peer ping can arrive just after our own tick. On the first
        // quiet interval, allow a quarter interval for jitter. Observe
        // activity without consuming it or shifting the expiry deadline.
        if recheck.take().is_some() && now < p && now < t {
            let stalled = h.pressured || !h.active;
            c.deprioritized.store(stalled, Ordering::Relaxed);
            if stalled && c.hints {
                h.nop = true;
                c.writer.notify_one();
            }
            continue;
        }
        let ping_due = now >= p;
        if ping_due && c.track_load {
            let ms = (now - sampled).as_millis().max(1);
            let previous = c.rates.load(Ordering::Relaxed);
            let smooth = |bytes: u64, old: u32| {
                let rate = (u128::from(bytes) * 1000 / ms).min(u128::from(u32::MAX)) as u64;
                if old == 0 {
                    rate
                } else {
                    (rate + u64::from(old)) / 2
                }
            };
            let tx = smooth(h.tx_completed, (previous >> 32) as u32);
            let rx = smooth(h.rx_delivered, previous as u32);
            c.rates.store((tx << 32) | rx, Ordering::Relaxed);
            let stalled = if pending && h.output_bytes > 0 && h.tx_completed == 0 {
                c.write_stall_ms
                    .load(Ordering::Relaxed)
                    .saturating_add(ms.min(u128::from(u32::MAX)) as u32)
            } else {
                0
            };
            c.write_stall_ms.store(stalled, Ordering::Relaxed);
            pending = h.output_bytes > 0;
            h.tx_completed = 0;
            h.rx_delivered = 0;
            sampled = now;
        }
        if ping_due {
            p = now + ping;
            h.nop = true;
            c.writer.notify_one();
            if now >= trim_at {
                trim_at = now + trim_interval;
                if h.trim_due() {
                    retired = Some(h.take_spare_buffers());
                }
            }
        }
        // Sample activity on existing ping wakes. Nothing on the hot
        // path needs to read a clock or reset a timer. Local receive
        // backpressure is not evidence that the remote carrier failed.
        let active = std::mem::take(&mut h.active);
        if h.pressured || active {
            t = now + check;
            c.deprioritized.store(h.pressured, Ordering::Relaxed);
            // Data early in this interval can mask a subsequent outage.
            // Negotiated peers send periodic NOPs even on a busy carrier.
            // Recheck after the expected NOP plus jitter, without extending
            // the idle deadline or timing individual payload frames.
            if c.hints && ping_due && !h.pressured {
                let expected = h.last_nop.map_or(now, |last| (last + ping).max(now));
                let due = expected + ping / 4;
                if due < p {
                    recheck = Some(due);
                }
            }
        } else if now >= t {
            return Err(Error::Idle);
        } else if ping_due && !c.deprioritized.load(Ordering::Relaxed) {
            recheck = Some(now + ping / 4);
        }
        drop(h);
        drop(retired);
    }
}
struct Input {
    reader: Reader,
    buf: Box<[u8]>,
    lo: usize,
    hi: usize,
}
impl Input {
    /// Consume an unwanted payload without assembling a contiguous body.
    async fn discard(&mut self, c: &Core, mut count: usize, s: &mut Scope) -> Result<()> {
        while count != 0 {
            let buffered = count.min(self.hi - self.lo);
            self.lo += buffered;
            count -= buffered;
            if count != 0 {
                // A one-byte read refills the existing record storage and
                // handles interleaved controls through the normal parser.
                self.exact(c, &mut [0], s).await?;
                count -= 1;
            }
        }
        Ok(())
    }

    async fn exact(&mut self, c: &Core, out: &mut [u8], s: &mut Scope) -> Result<()> {
        let mut next = 0;
        while next < out.len() {
            if self.lo == self.hi {
                if let Reader::Managed(queue, recycle) = &mut self.reader {
                    // Return consumed storage before waiting for another
                    // record, so the producer can reuse it for that record.
                    let old = std::mem::take(&mut self.buf);
                    if !old.is_empty() {
                        // A full spare slot drops the surplus allocation.
                        let _ = recycle.try_send(old);
                    }
                    self.lo = 0;
                    self.hi = 0;
                    let record = queue.recv().await.ok_or(Error::Carrier)?;
                    self.buf = record.bytes;
                    self.lo = record.range.start;
                    self.hi = record.range.end;
                    continue;
                }
                // Read full chunks straight into a fragmented PSH body.
                // Keep small tails buffered so the next header can ride along.
                let direct = out.len() - next >= self.buf.len();
                let dst = if direct {
                    &mut out[next..]
                } else {
                    &mut self.buf[..]
                };
                let part = self
                    .reader
                    .receive(dst, s)
                    .await
                    .map_err(|_| Error::Carrier)?;
                self.lo = 0;
                self.hi = 0;
                match part.kind {
                    Kind::Binary if direct => {
                        next += part.len;
                        continue;
                    }
                    Kind::Binary => self.hi = part.len,
                    Kind::Pong => continue,
                    Kind::Ping => {
                        loop {
                            let wake = c.capacity.notified();
                            {
                                let mut h = c.lock();
                                h.check()?;
                                if h.pong.is_none() {
                                    h.pong = Some(dst[..part.len].to_vec());
                                    c.writer.notify_one();
                                    break;
                                }
                            }
                            wake.await
                        }
                        continue;
                    }
                    Kind::Close => {
                        {
                            let mut h = c.lock();
                            h.check()?;
                            h.peer_close = Some(dst[..part.len].to_vec());
                            c.writer.notify_one();
                        }
                        c.stop.token().cancelled().await;
                        return Err(Error::Closed);
                    }
                    _ => return Err(Error::Protocol),
                }
            }
            let n = (self.hi - self.lo).min(out.len() - next);
            out[next..next + n].copy_from_slice(&self.buf[self.lo..self.lo + n]);
            self.lo += n;
            next += n
        }
        Ok(())
    }
}
async fn capacity(c: &Core, target: Option<u32>) -> Result<bool> {
    // For a nonempty secure push, mark activity on the first budget
    // check. A wakeup on the same blocked frame is not new activity.
    let mut arrived = target.is_some();
    let mut deadline = None;
    loop {
        let wake = c.capacity.notified();
        {
            let mut h = c.lock();
            h.check()?;
            if std::mem::take(&mut arrived) {
                h.active = true;
            }
            let discard = target.is_some_and(|id| {
                h.slots
                    .get(&id)
                    .is_none_or(|s| s.remote || s.sig.reset.load(Ordering::Acquire))
            });
            let available = h.budget.remaining() > 0;
            if discard || available {
                if h.pressured {
                    h.active = true;
                    // Discarding a reset stream's frame frees no receive credit.
                    h.pressured = !available;
                }
                return Ok(!discard);
            }
            if !h.pressured {
                h.pressure_epoch = h.pressure_epoch.wrapping_add(1);
                h.pressured = true;
            }
            if target.is_some() && c.stream_reset && c.cfg.reset_on_receive_stall {
                let now = Instant::now();
                let expires = *deadline.get_or_insert_with(|| now + Duration::from_secs(15));
                if now >= expires {
                    // The ordered reader cannot reach other streams until
                    // space is freed. Give the sink time to make room, then
                    // release the biggest unread queue through a stream reset.
                    let queued = h.slots.values().map(|s| s.rx.len() as u64).sum::<u64>();
                    if queued != u64::from(h.budget.used()) {
                        return Err(Error::ReceiveAccounting);
                    }
                    let largest = h
                        .slots
                        .iter()
                        .filter(|(_, s)| !s.rx.is_empty())
                        .max_by_key(|&(id, s)| (s.rx.len(), std::cmp::Reverse(*id)))
                        .map(|(&id, _)| id)
                        .ok_or(Error::ReceiveAccounting)?;
                    h.reset(largest, c, false);
                    continue;
                }
            }
        }
        if let Some(expires) = deadline {
            let _ = timeout_at(expires, wake).await;
        } else {
            wake.await;
        }
    }
}
async fn incoming(c: &Core, id: u32) -> Result<()> {
    loop {
        let wake = c.capacity.notified();
        {
            let mut h = c.lock();
            h.check()?;
            if h.slots.contains_key(&id) {
                return Ok(());
            }
            // Refuse only the excess stream. A single pending response bounds
            // memory and backpressures the reader if the writer is blocked.
            if h.slots.len() >= c.cfg.max_streams {
                if h.refusal.is_none() {
                    h.refusal = Some(id);
                    c.writer.notify_one();
                    return Ok(());
                }
            } else if h.accept.len < 1024 {
                h.queue_accept(id, c.cfg)?;
                // Acceptors only park on an empty queue under this lock.
                // The first queued stream wakes every pending acceptor.
                if h.accept.len == 1 {
                    c.incoming.notify_waiters();
                }
                return Ok(());
            }
        }
        wake.await
    }
}
// Search newest first so repeated frame sizes can hit the last returned
// allocation in one comparison while the session lock is held.
fn receive_buffer_index(pool: &[VecDeque<u8>], current: usize, needed: usize) -> Option<usize> {
    let mut best = None;
    let mut capacity = current;
    for (index, buf) in pool.iter().enumerate().rev() {
        let candidate = buf.capacity();
        if candidate <= current {
            continue;
        }
        if candidate == needed {
            return Some(index);
        }
        let better = if capacity < needed {
            candidate > capacity
        } else {
            candidate >= needed && candidate < capacity
        };
        if better {
            best = Some(index);
            capacity = candidate;
        }
    }
    best
}

fn deliver(c: &Core, h: &mut Hub, id: u32, payload: &[u8]) -> Result<()> {
    let n = payload.len();
    let Hub { slots, rx_pool, .. } = h;
    if let Some(st) = slots.get_mut(&id)
        && !st.remote
        && !st.sig.reset.load(Ordering::Acquire)
    {
        #[cfg(feature = "diagnostics")]
        let copy = std::time::Instant::now();
        // A short prelude may have left a tiny allocation in this slot.
        let cacheable = c.cfg.cache_rx && st.rx.is_empty() && n >= MIN_POOLED_RX;
        if cacheable && st.rx.capacity() < n {
            // The pool is bounded to 16 entries. Prefer the smallest
            // sufficient allocation, or the largest undersized one that
            // improves on the stream's current buffer.
            let best = receive_buffer_index(rx_pool, st.rx.capacity(), n);
            if let Some(index) = best {
                st.rx = rx_pool.swap_remove(index);
            }
        }
        #[cfg(feature = "diagnostics")]
        let grow = st.rx.capacity() - st.rx.len() < n;
        if cacheable && st.rx.capacity() < n {
            // Leave room for the grouped tail of a TLS-aligned frame.
            st.rx.reserve_exact(n.next_power_of_two());
        }
        let was_empty = st.rx.is_empty();
        st.rx.extend(payload);
        // A reader only parks when its queue is empty. The first push
        // wakes all pending readers; further pushes need no notification.
        if was_empty && n != 0 {
            st.sig.read.notify_waiters();
        }
        h.budget.admit(n as u16).map_err(|_| Error::Protocol)?;
        if c.track_load {
            h.publish_backlog(c);
        }
        #[cfg(feature = "diagnostics")]
        {
            h.stats.grows += u64::from(grow);
            h.stats.copy_ns += copy.elapsed().as_nanos() as u64;
            h.stats.peak_buffer = h.stats.peak_buffer.max(h.budget.used());
        }
    }
    Ok(())
}

fn update_send_credit(st: &mut Slot, update: Update) -> Result<()> {
    // Writers only park for credit when the available window is empty.
    // Busy packets, output slots and FIN have their own wakeups.
    let blocked = st.send.available() == Ok(0);
    if st.send.update(update).map_err(|_| Error::Protocol)?
        && blocked
        && st.send.available() != Ok(0)
    {
        st.sig.write.notify_waiters();
    }
    Ok(())
}

async fn receive(c: Arc<Core>, reader: Reader) -> Result<()> {
    let mut raw = Input {
        buf: if matches!(reader, Reader::Managed(..)) {
            Box::default()
        } else {
            vec![0; 16384].into_boxed_slice()
        },
        reader,
        lo: 0,
        hi: 0,
    };
    let mut scope = c.scope(Duration::from_secs(86400 * 365));
    let mut body = Vec::new();
    let mut bytes = [0; 8];
    loop {
        if !c.cfg.secure {
            capacity(&c, None).await?;
        }
        raw.exact(&c, &mut bytes, &mut scope).await?;
        let hdr = Header::parse(c.cfg.version, &bytes).map_err(|_| Error::Protocol)?;
        let id = hdr.id().0;
        if !c.cfg.secure || hdr.command() != Command::Push || hdr.body_len() == 0 {
            let mut h = c.lock();
            h.check()?;
            h.active = true;
            if c.hints && hdr.command() == Command::Nop {
                h.last_nop = Some(Instant::now());
            }
        }
        match hdr.command() {
            Command::Nop => {
                if id == DRAINED
                    && let Some(drain) = &c.drain
                {
                    drain.received.notify_one();
                }
                if c.hints {
                    c.peer_stalled.store(id == STALLED, Ordering::Relaxed);
                    if id == TCP_REQUEST {
                        c.tcp_requested.store(true, Ordering::Relaxed);
                    }
                    if (TCP_SCORE..=TCP_SCORE + 16).contains(&id) {
                        c.tcp_in.store(id - TCP_SCORE + 1, Ordering::Relaxed);
                    }
                }
            }
            Command::Syn => incoming(&c, id).await?,
            Command::Fin => {
                let mut h = c.lock();
                if let Some(st) = h.slots.get_mut(&id) {
                    st.remote = true;
                    st.update = None;
                    st.sig.read.notify_waiters();
                    h.reap(id)
                }
            }
            Command::Update => {
                raw.exact(&c, &mut bytes, &mut scope).await?;
                let u = Update {
                    consumed: u32::from_le_bytes(bytes[..4].try_into().unwrap()),
                    window: u32::from_le_bytes(bytes[4..].try_into().unwrap()),
                };
                let mut h = c.lock();
                #[cfg(feature = "diagnostics")]
                {
                    h.stats.updates_in += 1;
                }
                if let Some(st) = h.slots.get_mut(&id) {
                    update_send_credit(st, u)?;
                }
            }
            Command::Push => {
                let n = hdr.body_len();
                if n == 0 {
                    if c.stream_reset {
                        c.lock().reset(id, &c, true);
                    }
                    continue;
                }
                // Most secure pushes are already complete in the current record.
                // Admit and deliver them under one lock without registering a
                // capacity waiter. Fragmented or pressured reads retain the
                // normal cancellation, discard and wakeup path below.
                if c.cfg.secure && n <= raw.hi - raw.lo {
                    let mut h = c.lock();
                    h.check()?;
                    if h.budget.remaining() > 0 {
                        h.active = true;
                        h.pressured = false;
                        let start = raw.lo;
                        raw.lo += n;
                        deliver(&c, &mut h, id, &raw.buf[start..raw.lo])?;
                        continue;
                    }
                }
                if c.cfg.secure && !capacity(&c, Some(id)).await? {
                    raw.discard(&c, n, &mut scope).await?;
                    continue;
                }
                // Keep the staging buffer for fragmented live payloads only.
                let payload = if n <= raw.hi - raw.lo {
                    let start = raw.lo;
                    raw.lo += n;
                    &raw.buf[start..raw.lo]
                } else {
                    // Allocate only for fragmented frames. Payload length
                    // is a u16, so the largest reusable buffer is 64 KiB.
                    if body.len() < n {
                        body.resize(n.next_power_of_two().max(2048), 0);
                    }
                    raw.exact(&c, &mut body[..n], &mut scope).await?;
                    &body[..n]
                };
                let mut h = c.lock();
                h.check()?;
                deliver(&c, &mut h, id, payload)?;
            }
        }
    }
}

enum Item {
    Data(u32, Vec<u8>),
    Control(u32, Command, [u8; 16]),
    Refusal([u8; 8]),
    Pong(Vec<u8>),
    Close(Vec<u8>),
}
impl Item {
    fn data(&self) -> &[u8] {
        match self {
            Self::Data(_, b) | Self::Pong(b) | Self::Close(b) => b,
            Self::Control(_, Command::Update, b) => b,
            Self::Control(_, _, b) => &b[..8],
            Self::Refusal(b) => b,
        }
    }
    fn control(cfg: Config, id: u32, op: Command, u: Option<Update>) -> Self {
        let mut b = [0; 16];
        if let Some(u) = u {
            b[8..12].copy_from_slice(&u.consumed.to_le_bytes());
            b[12..].copy_from_slice(&u.window.to_le_bytes())
        }
        b[..8].copy_from_slice(
            &Header::new(
                cfg.version,
                op,
                StreamId(id),
                if u.is_some() { 8 } else { 0 },
            )
            .unwrap()
            .encode(),
        );
        Self::Control(id, op, b)
    }
}
// Between the short-packet promotion threshold and the large-head bypass.
// Leave space for the resume and WebSocket headers in two TLS records.
const MEDIUM_PACKET: std::ops::RangeInclusive<usize> = SHORT_MAX + 1..=MEDIUM_MAX;
const MEDIUM_BATCH: usize = 32768 - 32;

impl Hub {
    // Only the ready head may join. If it has pending data, bound that
    // packet too, even if an update would normally be sent first. A small
    // head never triggers choose's large-head bypass.
    fn compact_head(&self) -> bool {
        (!self.promoted || self.bulk_ready.head.is_none())
            && self.ready.head.is_some_and(|id| {
                let slot = &self.slots[&id];
                slot.has_turn() && slot.packet.as_ref().is_none_or(|p| p.len() <= 520)
            })
    }
    fn medium_head(&self, room: usize) -> bool {
        (!self.promoted || self.bulk_ready.head.is_none())
            && self.ready.head.is_some_and(|id| {
                let st = &self.slots[&id];
                !st.syn
                    && st.update.is_none()
                    && st
                        .packet
                        .as_ref()
                        .is_some_and(|p| p.len() <= room && MEDIUM_PACKET.contains(&p.len()))
            })
    }
    // Two FIFO queues, with at most one priority turn ahead of a
    // pending bulk turn. Never search a prefix of a congested queue.
    fn choose(&mut self, cfg: Config) -> Option<u32> {
        let bulk_pending = cfg.policy == Policy::Short && self.bulk_ready.head.is_some();
        let choose_bulk = bulk_pending && (self.promoted || self.ready.head.is_none());
        self.promoted = bulk_pending && !choose_bulk;
        let id = if choose_bulk {
            self.bulk_ready.head
        } else {
            self.ready.head
        }?;
        self.unschedule(id);
        Some(id)
    }
    fn take(&mut self, c: &Core, controls: bool) -> Option<Item> {
        if controls {
            if let Some(b) = self.peer_close.take() {
                return Some(Item::Close(b));
            }
            if let Some(b) = self.pong.take() {
                c.capacity.notify_one();
                return Some(Item::Pong(b));
            }
            if let Some(id) = self.refusal.take() {
                c.capacity.notify_one();
                let op = if c.stream_reset {
                    Command::Push
                } else {
                    Command::Fin
                };
                let header = Header::new(c.cfg.version, op, StreamId(id), 0).unwrap();
                return Some(Item::Refusal(header.encode()));
            }
            if std::mem::take(&mut self.nop) {
                let id = if c
                    .drain
                    .as_ref()
                    .is_some_and(|d| d.requested.load(Ordering::Acquire))
                {
                    DRAINED
                } else if c.hints && c.deprioritized.load(Ordering::Relaxed) {
                    STALLED
                } else {
                    c.tcp_out.swap(0, Ordering::Relaxed)
                };
                return Some(Item::control(c.cfg, id, Command::Nop, None));
            }
        }
        let id = self.choose(c.cfg)?;
        let solo = self.slots.len() == 1;
        let st = self.slots.get_mut(&id).unwrap();
        let item = if std::mem::take(&mut st.syn) {
            // Decide at dispatch, after competing opens have had a chance to
            // register. Never give several new responses a head start on the
            // same TCP queue, or grant credit for a cancelled reservation.
            if solo && c.hints && c.cfg.secure && st.packet.is_some() && !st.sealed && !st.remote {
                st.update = st.grant.early_credit(self.budget.remaining());
            }
            Item::control(c.cfg, id, Command::Syn, None)
        } else if st.update.is_some()
            && (!st.credit_last || (st.packet.is_none() && !st.fin_pending))
        {
            st.credit_last = true;
            Item::control(c.cfg, id, Command::Update, st.update.take())
        } else if let Some(buf) = st.packet.take() {
            st.credit_last = false;
            #[cfg(feature = "diagnostics")]
            if let Some(t) = st.queued_at.take() {
                let elapsed = t.elapsed().as_nanos() as u64;
                self.stats.queued_ns += elapsed;
                self.stats.max_queue_ns = self.stats.max_queue_ns.max(elapsed);
            }
            Item::Data(id, buf)
        } else {
            st.fin_pending = false;
            st.credit_last = false;
            let op = if st.reset_pending {
                Command::Push
            } else {
                Command::Fin
            };
            Item::control(c.cfg, id, op, None)
        };
        #[cfg(feature = "diagnostics")]
        {
            self.stats.turns += 1;
            if matches!(item, Item::Control(_, Command::Update, _)) {
                self.stats.updates_out += 1
            }
        }
        // choose() unlinked this slot. Decide its next turn while we
        // still have it, without a second lookup or waking the writer.
        debug_assert!(st.ready_links.is_none());
        if let Some(lane) = st.next_lane(c.cfg.policy) {
            self.schedule(id, lane);
        }
        Some(item)
    }
    fn complete(&mut self, item: Item, c: &Core) {
        let id = match item {
            Item::Data(id, buf) => {
                if c.track_load {
                    self.tx_completed = self.tx_completed.saturating_add(buf.len() as u64);
                    self.output_bytes -= buf.len();
                    self.publish_backlog(c);
                }
                if c.cfg.reuse && self.pool.len() < 32 {
                    self.pool.push(buf)
                }
                if self.payloads == c.cfg.output_slots {
                    c.space.notify_waiters()
                }
                self.payloads -= 1;
                let st = self.slots.get_mut(&id).unwrap();
                st.busy = false;
                st.sig.ack.store(st.serial, Ordering::Release);
                st.sig.write.notify_waiters();
                id
            }
            Item::Control(DRAINED, Command::Nop, _) => {
                if let Some(drain) = &c.drain {
                    drain.sent.notify_one();
                }
                return;
            }
            Item::Control(id, Command::Syn, _) => {
                let sig = &self.slots[&id].sig;
                sig.opened.store(true, Ordering::Release);
                sig.write.notify_waiters();
                id
            }
            Item::Control(id, op @ (Command::Fin | Command::Push), _) => {
                let st = self.slots.get_mut(&id).unwrap();
                if op == Command::Push {
                    st.reset_pending = false;
                }
                let sig = &st.sig;
                sig.fin.store(true, Ordering::Release);
                sig.write.notify_waiters();
                id
            }
            _ => return,
        };
        self.reap(id)
    }
}
fn select_batch(c: &Core, batch: &mut Vec<Item>, give_data: &mut bool) -> Result<usize> {
    debug_assert!(batch.is_empty());
    let mut size = 0;
    {
        let mut h = c.lock();
        h.check()?;
        let allow = !*give_data || h.ready_count() == 0 || h.peer_close.is_some();
        if let Some(first) = h.take(c, allow) {
            *give_data = matches!(
                first,
                Item::Refusal(_) | Item::Pong(_) | Item::Control(_, Command::Nop, _)
            );
            size = first.data().len();
            batch.push(first);
            if c.cfg.policy == Policy::Short
                && !*give_data
                && !matches!(batch[0], Item::Close(_))
                && size <= 520
            {
                // Drain ready setup, credit, FIN and small data turns
                // without a timer. 16 * 520 fits in one TLS record.
                while batch.len() < 16 && h.compact_head() {
                    let Some(x) = h.take(c, false) else { break };
                    size += x.data().len();
                    batch.push(x);
                }
                debug_assert!(size <= 8320);
            } else if c.cfg.policy == Policy::Short
                && matches!(batch[0], Item::Data(..))
                && MEDIUM_PACKET.contains(&size)
            {
                // Combine only adjacent, already queued data. Never wait for
                // more work or jump past a control or a latency-sensitive turn.
                while batch.len() < 4 && h.medium_head(MEDIUM_BATCH - size) {
                    let Some(x) = h.take(c, false) else { break };
                    size += x.data().len();
                    batch.push(x);
                }
            } else if c.cfg.policy == Policy::Batch
                && !*give_data
                && !matches!(batch[0], Item::Close(_))
            {
                while batch.len() < 8 && size <= 65536 - (c.cfg.frame as usize + 8).clamp(16, 65536)
                {
                    let Some(x) = h.take(c, false) else { break };
                    size += x.data().len();
                    batch.push(x)
                }
            }
        }
    }

    Ok(size)
}

/// The transport owner pulls directly from the mux queue. A selected batch
/// stays here across socket replacement until all its bytes are sent.
pub struct Outbound {
    core: Arc<Core>,
    batch: Vec<Item>,
    give_data: bool,
}
impl Outbound {
    pub fn reset_tcp_hints(&self) {
        self.core.tcp_in.store(0, Ordering::Relaxed);
        self.core.tcp_out.store(0, Ordering::Relaxed);
        self.core.tcp_busy.store(true, Ordering::Relaxed);
        self.core.peer_stalled.store(false, Ordering::Relaxed);
    }

    /// Release only spare buffers. No in-flight batch or live slot is touched.
    pub fn trim_idle_buffers(&self) {
        let retired = self.core.lock().take_spare_buffers();
        drop(retired);
    }

    pub fn try_batch(&mut self) -> Result<bool> {
        if self.batch.is_empty() {
            select_batch(&self.core, &mut self.batch, &mut self.give_data)?;
        }
        Ok(!self.batch.is_empty())
    }
    /// Call after try_batch returns false. Producers use notify_one,
    /// so a wake between checking the queue and waiting is retained.
    pub async fn notified(&self) {
        self.core.writer.notified().await;
    }
    pub fn payloads(&self) -> impl Iterator<Item = &[u8]> + Clone {
        self.batch.iter().map(Item::data)
    }
    pub fn complete(&mut self) -> Result<()> {
        if !self.batch.is_empty() {
            let mut h = self.core.lock();
            h.check()?;
            for item in self.batch.drain(..) {
                h.complete(item, &self.core);
            }
        }
        Ok(())
    }
}
fn pack_batch<'a>(batch: &[Item], size: usize, scratch: &'a mut Vec<u8>) -> &'a [u8] {
    scratch.clear();
    // The full batch is ready. Avoid growing and copying partial prefixes
    // when the first item is much smaller than the rest.
    scratch.reserve(size);
    for item in batch {
        scratch.extend_from_slice(item.data());
    }
    scratch
}

async fn send(c: Arc<Core>, mut writer: Writer) -> Result<()> {
    let mut batch = Vec::with_capacity(16);
    let mut scratch = Vec::new();
    let mut give_data = false;
    loop {
        let wait = c.writer.notified();
        let size = select_batch(&c, &mut batch, &mut give_data)?;
        if batch.is_empty() {
            wait.await;
            #[cfg(feature = "diagnostics")]
            {
                c.lock().stats.wakes += 1;
            }
            continue;
        }
        #[cfg(feature = "diagnostics")]
        let send_at = std::time::Instant::now();
        let mut scope = c.scope(c.cfg.write_timeout);
        let result = match (&batch[0], &mut writer) {
            (Item::Pong(b), writer) => writer.respond(Kind::Ping, b, &mut scope).await,
            (Item::Close(b), writer) => {
                let _ = writer.respond(Kind::Close, b, &mut scope).await;
                return Ok(());
            }
            // For short batches, masking one contiguous slice can be cheaper
            // than restarting the mask loop for every small payload.
            (_, Writer::Framed(w))
                if batch.len() > 1 && c.cfg.pack_prefix && (4096..=65536).contains(&size) =>
            {
                w.send_binary_parts(size, batch.iter().map(Item::data), &mut scope)
                    .await
            }
            (_, writer) => {
                let data = if batch.len() == 1 {
                    batch[0].data()
                } else {
                    pack_batch(&batch, size, &mut scratch)
                };
                writer.payload(data, &mut scope).await
            }
        };
        result.map_err(|_| Error::Carrier)?;
        let mut h = c.lock();
        h.check()?;
        #[cfg(feature = "diagnostics")]
        {
            h.stats.output_ns += send_at.elapsed().as_nanos() as u64;
            h.stats.batches += 1;
        }
        for item in batch.drain(..) {
            h.complete(item, &c)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_input_retains_only_one_spare_after_a_burst() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let (mut inbound, reader) = Inbound::channel();
                let core = test_core(Config::new(Version::V2, true), false);
                let mut raw = Input {
                    reader,
                    buf: Box::default(),
                    lo: 0,
                    hi: 0,
                };
                let mut record = vec![0; 65536].into_boxed_slice();
                let first = record.as_ptr();
                let mut scope = core.scope(Duration::from_secs(5));
                let mut out = [0];
                for byte in [1, 2] {
                    // The second commit can run before the parser returns the
                    // first buffer, just as it can on a multi-worker runtime.
                    record[0] = byte;
                    inbound.commit(&mut record, 0..1).await.unwrap();
                    raw.exact(&core, &mut out, &mut scope).await.unwrap();
                    assert_eq!(out, [byte]);
                }
                {
                    let mut read = std::pin::pin!(raw.exact(&core, &mut out, &mut scope));
                    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                    assert!(read.as_mut().poll(&mut cx).is_pending());
                }
                assert_eq!(inbound.spare.len(), 1);
                record[0] = 3;
                inbound.commit(&mut record, 0..1).await.unwrap();
                assert_eq!(record.as_ptr(), first);
                raw.exact(&core, &mut out, &mut scope).await.unwrap();
                assert_eq!(out, [3]);
            });
    }

    #[test]
    fn managed_input_recycles_before_waiting_for_the_next_record() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let (queue, reader) = mpsc::channel(1);
                let (recycle, mut spare) = mpsc::channel(2);
                let core = test_core(Config::new(Version::V2, true), false);
                let mut raw = Input {
                    reader: Reader::Managed(reader, recycle),
                    buf: vec![1, 2, 3].into_boxed_slice(),
                    lo: 0,
                    hi: 3,
                };
                let original = raw.buf.as_ptr();
                let mut out = [0; 3];
                let mut scope = core.scope(Duration::from_secs(5));
                raw.exact(&core, &mut out, &mut scope).await.unwrap();
                assert_eq!(out, [1, 2, 3]);
                let mut next = [0; 1];
                {
                    let mut read = std::pin::pin!(raw.exact(&core, &mut next, &mut scope));
                    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                    assert!(read.as_mut().poll(&mut cx).is_pending());
                    let mut reused = spare.try_recv().unwrap();
                    assert_eq!(reused.as_ptr(), original);
                    reused[1] = 9;
                    assert!(
                        queue
                            .try_send(Record {
                                bytes: reused,
                                range: 1..2
                            })
                            .is_ok()
                    );
                    read.await.unwrap();
                }
                assert_eq!(next, [9]);
            });
    }

    #[test]
    fn blocked_record_can_be_cancelled_and_retried_without_losing_bytes() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let (queue, mut reader) = mpsc::channel(1);
                let (recycle, spare) = mpsc::channel(2);
                let mut inbound = Inbound { queue, spare };
                let mut buf = vec![0, 1, 2, 3].into_boxed_slice();
                inbound.commit(&mut buf, 1..4).await.unwrap();
                buf.copy_from_slice(&[4, 5, 6, 7]);
                assert!(
                    timeout(Duration::from_millis(1), inbound.commit(&mut buf, 1..3))
                        .await
                        .is_err()
                );
                assert_eq!(&*buf, &[4, 5, 6, 7]);
                let first = reader.recv().await.unwrap();
                assert_eq!(&first.bytes[first.range], &[1, 2, 3]);
                recycle.try_send(first.bytes).unwrap();
                inbound.commit(&mut buf, 1..3).await.unwrap();
                let second = reader.recv().await.unwrap();
                assert_eq!(&second.bytes[second.range], &[5, 6]);
                assert_eq!(&*buf, &[0, 1, 2, 3]);
                assert!(reader.try_recv().is_err());
            });
    }

    #[test]
    fn discard_skips_fragmented_records_and_keeps_following_bytes() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let (queue, reader) = mpsc::channel(3);
                let (recycle, _spare) = mpsc::channel(2);
                let core = test_core(Config::new(Version::V2, true), false);
                let mut raw = Input {
                    reader: Reader::Managed(reader, recycle),
                    buf: vec![0, 1, 2].into_boxed_slice(),
                    lo: 1,
                    hi: 3,
                };
                for (bytes, range) in [(vec![3, 4, 5], 0..3), (vec![6, 7, 8, 9], 1..4)] {
                    assert!(
                        queue
                            .try_send(Record {
                                bytes: bytes.into_boxed_slice(),
                                range
                            })
                            .is_ok()
                    );
                }
                let mut scope = core.scope(Duration::from_secs(5));
                raw.discard(&core, 6, &mut scope).await.unwrap();
                let mut next = [0; 2];
                raw.exact(&core, &mut next, &mut scope).await.unwrap();
                assert_eq!(next, [8, 9]);
            });
    }

    #[test]
    fn stalled_writer_answers_every_excess_syn_in_order() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                for version in [Version::V1, Version::V2] {
                    for reset in [false, true] {
                        timeout(Duration::from_secs(5), stalled_writer(version, reset))
                            .await
                            .unwrap();
                    }
                }
            });
    }

    fn test_core(cfg: Config, reset: bool) -> Arc<Core> {
        Arc::new(Core {
            paired_activity: AtomicU64::new(0),
            drain: None,
            track_load: false,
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
            recovering: Arc::default(),
            terminal_close: Arc::default(),
            hints: false,
            stream_reset: reset,
            cfg,
            hub: Mutex::new(super::super::tests::hub(0)),
            writer: Notify::new(),
            capacity: Notify::new(),
            incoming: Notify::new(),
            space: Notify::new(),
            stop: Supervisor::new(RuntimeConfig::new(1, 3).unwrap()),
        })
    }

    async fn stalled_writer(version: Version, reset: bool) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
        let mut cfg = Config::new(version, true);
        cfg.max_streams = 1;
        cfg.keepalive = None;
        let core = test_core(cfg, reset);
        core.lock().register(3, cfg, false).unwrap();
        let (mut input, reader) = duplex(32768);
        // Exactly one response fits. A second write cannot complete before a read.
        let (writer, mut output) = duplex(8);
        let mut drivers = JoinSet::new();
        drivers.spawn(drive(
            core.clone(),
            receive(core.clone(), Reader::Pipe(reader)),
        ));
        drivers.spawn(drive(
            core.clone(),
            send(core.clone(), Writer::Test(writer)),
        ));
        let header = |id, op, len| {
            Header::new(version, op, StreamId(id), len)
                .unwrap()
                .encode()
        };
        let ids = (5..2053).step_by(2);
        let mut burst = Vec::new();
        for id in ids.clone() {
            burst.extend(header(id, Command::Syn, 0));
            burst.extend(header(id, Command::Push, 1));
            burst.push(42);
        }
        // The last byte proves the reader consumed all discarded bodies.
        burst.extend(header(3, Command::Push, 1));
        burst.push(73);
        input.write_all(&burst).await.unwrap();
        while core.lock().refusal != Some(9) {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        {
            let h = core.lock();
            assert_eq!(h.refusal, Some(9));
            assert_eq!(h.slots.len(), 1);
            assert!(h.slots[&3].rx.is_empty());
        }
        let expected = if reset { Command::Push } else { Command::Fin };
        let mut response = [0; 8];
        for id in ids {
            output.read_exact(&mut response).await.unwrap();
            assert_eq!(response, header(id, expected, 0));
        }
        while core.lock().slots[&3].rx.is_empty() {
            tokio::task::yield_now().await;
        }
        {
            let h = core.lock();
            assert_eq!(h.slots[&3].rx.front(), Some(&73));
            assert_eq!(h.budget.used(), 1);
            assert!(h.refusal.is_none() && h.accept.head.is_none());
        }
        assert!(
            timeout(Duration::from_millis(10), output.read(&mut response))
                .await
                .is_err()
        );
        drivers.shutdown().await;
    }

    #[test]
    fn discarded_frame_preserves_pressure_until_credit_returns() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let core = test_core(Config::new(Version::V2, true), true);
                {
                    let mut h = core.lock();
                    h.budget = Bucket::new(1).unwrap();
                    h.budget.admit(1).unwrap();
                    h.pressured = true;
                    h.pressure_epoch = 1;
                }
                assert!(!capacity(&core, Some(3)).await.unwrap());
                {
                    let mut h = core.lock();
                    assert!(h.pressured && h.active);
                    assert_eq!(h.pressure_epoch, 1);
                    h.budget.release(1).unwrap();
                }
                assert!(capacity(&core, None).await.unwrap());
                assert!(!core.lock().pressured);
            });
    }

    #[test]
    fn persistent_receive_pressure_resets_only_the_largest_queue() {
        use tokio::io::{AsyncWriteExt, duplex};
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let version = Version::V2;
                let mut cfg = Config::new(version, true);
                cfg.reset_on_receive_stall = true;
                let core = test_core(cfg, true);
                let (slow, healthy) = {
                    let mut h = core.lock();
                    h.budget = Bucket::new(8).unwrap();
                    let slow = h.register(3, cfg, false).unwrap();
                    let healthy = h.register(5, cfg, false).unwrap();
                    h.register(7, cfg, false).unwrap();
                    h.register(11, cfg, false).unwrap();
                    deliver(&core, &mut h, 3, &[0; 6]).unwrap();
                    deliver(&core, &mut h, 5, &[1]).unwrap();
                    deliver(&core, &mut h, 11, &[9]).unwrap();
                    (slow, healthy)
                };
                let (mut input, reader) = duplex(64);
                let header = |id, op, len| {
                    Header::new(version, op, StreamId(id), len)
                        .unwrap()
                        .encode()
                };
                input.write_all(&header(5, Command::Push, 1)).await.unwrap();
                input.write_all(&[2]).await.unwrap();
                input.write_all(&header(7, Command::Push, 5)).await.unwrap();
                input.write_all(&[0; 5]).await.unwrap();
                input.write_all(&header(5, Command::Push, 1)).await.unwrap();
                input.write_all(&[3]).await.unwrap();
                input.write_all(&header(5, Command::Fin, 0)).await.unwrap();
                let mut parser = std::pin::pin!(receive(core.clone(), Reader::Pipe(reader)));
                assert!(timeout(Duration::from_secs(14), &mut parser).await.is_err());
                assert!(!slow.reset.load(Ordering::Acquire));
                assert!(timeout(Duration::from_secs(2), &mut parser).await.is_err());
                {
                    let h = core.lock();
                    assert!(slow.reset.load(Ordering::Acquire));
                    assert!(h.slots[&3].reset_pending);
                    assert!(!h.slots[&7].reset_pending);
                    assert_eq!(h.slots[&5].rx, [1, 2]);
                }
                assert!(timeout(Duration::from_secs(15), &mut parser).await.is_err());
                let h = core.lock();
                assert!(h.slots[&7].reset_pending);
                assert!(!healthy.reset.load(Ordering::Acquire));
                assert!(h.slots[&5].remote);
                assert_eq!(h.slots[&5].rx, [1, 2, 3]);
                assert_eq!(h.slots[&11].rx, [9]);
                assert_eq!(h.budget.used(), 4);
            });
    }

    #[test]
    fn reads_and_peer_resets_relieve_pressure_before_recovery() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let mut cfg = Config::new(Version::V2, true);
                cfg.reset_on_receive_stall = true;
                let core = test_core(cfg, true);
                let (small, medium) = {
                    let mut h = core.lock();
                    h.budget = Bucket::new(8).unwrap();
                    h.register(3, cfg, false).unwrap();
                    h.register(9, cfg, false).unwrap();
                    let mut stream = |id, bytes: &[u8]| {
                        let sig = h.register(id, cfg, false).unwrap();
                        deliver(&core, &mut h, id, bytes).unwrap();
                        Stream {
                            id,
                            sig,
                            core: core.clone(),
                        }
                    };
                    let readers = (stream(5, &[5]), stream(7, &[7; 2]));
                    deliver(&core, &mut h, 3, &[3; 5]).unwrap();
                    readers
                };
                let mut waiting = std::pin::pin!(capacity(&core, Some(9)));
                assert!(
                    timeout(Duration::from_secs(14), &mut waiting)
                        .await
                        .is_err()
                );
                let output = tokio::spawn(async move {
                    let mut out = [0; 1];
                    assert_eq!(small.read(&mut out).await.unwrap(), 1);
                    assert_eq!(out, [5]);
                    small
                });
                let mut out = [0; 2];
                assert_eq!(medium.read(&mut out).await.unwrap(), 2);
                assert_eq!(out, [7; 2]);
                let _small = output.await.unwrap();
                assert!(waiting.await.unwrap());
                {
                    let mut h = core.lock();
                    assert!(!h.slots[&3].reset_pending);
                    deliver(&core, &mut h, 9, &[9; 3]).unwrap();
                }
                let mut waiting = std::pin::pin!(capacity(&core, Some(9)));
                assert!(
                    timeout(Duration::from_secs(14), &mut waiting)
                        .await
                        .is_err()
                );
                core.lock().reset(3, &core, true);
                assert!(waiting.await.unwrap());
                let h = core.lock();
                assert!(h.slots[&3].sig.reset.load(Ordering::Acquire));
                assert!(!h.slots[&9].reset_pending);
                assert_eq!(h.budget.used(), 3);
            });
    }

    #[test]
    fn inconsistent_receive_accounting_fails_only_the_carrier() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let mut cfg = Config::new(Version::V2, true);
                cfg.reset_on_receive_stall = true;
                let core = test_core(cfg, true);
                {
                    let mut h = core.lock();
                    h.register(3, cfg, false).unwrap();
                    h.budget = Bucket::new(1).unwrap();
                    h.budget.admit(1).unwrap();
                }
                timeout(
                    Duration::from_secs(16),
                    drive(core.clone(), async {
                        capacity(&core, Some(3)).await.map(|_| ())
                    }),
                )
                .await
                .unwrap();
                let h = core.lock();
                assert_eq!(h.failure, Some(Error::ReceiveAccounting));
                assert!(h.slots.is_empty());
                assert_eq!(h.budget.used(), 0);
            });
    }

    #[test]
    fn credit_updates_wake_only_when_a_blocked_writer_can_retry() {
        let cfg = Config::new(Version::V2, true);
        let mut st = Slot::new(cfg, false);
        let sig = st.sig.clone();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut wake = std::pin::pin!(sig.write.notified());
        update_send_credit(
            &mut st,
            Update {
                consumed: 0,
                window: 4,
            },
        )
        .unwrap();
        assert!(wake.as_mut().poll(&mut cx).is_pending());
        st.send.commit(4).unwrap();
        update_send_credit(
            &mut st,
            Update {
                consumed: 0,
                window: 4,
            },
        )
        .unwrap();
        assert!(wake.as_mut().poll(&mut cx).is_pending());
        update_send_credit(
            &mut st,
            Update {
                consumed: 1,
                window: 4,
            },
        )
        .unwrap();
        assert!(wake.as_mut().poll(&mut cx).is_ready());
        st.send.commit(1).unwrap();
        let mut wake = std::pin::pin!(sig.write.notified());
        update_send_credit(
            &mut st,
            Update {
                consumed: 6,
                window: 4,
            },
        )
        .unwrap();
        assert!(wake.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn receive_wakes_only_when_the_queue_becomes_readable() {
        let cfg = Config::new(Version::V2, true);
        let core = test_core(cfg, false);
        let signal = core.lock().register(3, cfg, false).unwrap();
        let first = signal.read.notified();
        deliver(&core, &mut core.lock(), 3, &[1]).unwrap();
        let mut first = std::pin::pin!(first);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_ready());
        let second = signal.read.notified();
        deliver(&core, &mut core.lock(), 3, &[2]).unwrap();
        let mut second = std::pin::pin!(second);
        assert!(second.as_mut().poll(&mut cx).is_pending());
        core.lock().reset(3, &core, true);
        assert!(second.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn medium_rx_recycles_only_after_the_last_byte() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                for cache_rx in [false, true] {
                    let mut cfg = Config::new(Version::V2, true);
                    cfg.cache_rx = cache_rx;
                    let core = test_core(cfg, false);
                    let sig = core.lock().register(3, cfg, false).unwrap();
                    let stream = Stream {
                        id: 3,
                        sig,
                        core: core.clone(),
                    };
                    let data = vec![42; 8192];
                    deliver(&core, &mut core.lock(), 3, &data).unwrap();
                    let mut out = vec![0; data.len()];
                    assert_eq!(stream.read(&mut out[..1]).await.unwrap(), 1);
                    assert!(core.lock().rx_pool.is_empty());
                    assert_eq!(stream.read(&mut out[1..]).await.unwrap(), 8191);
                    assert_eq!(out, data);
                    let mut h = core.lock();
                    assert_eq!(h.budget.used(), 0);
                    assert_eq!(h.rx_pool.len(), usize::from(cache_rx));
                    assert_eq!(h.slots[&3].rx.capacity() == 0, cache_rx);
                    h.register(5, cfg, false).unwrap();
                    deliver(&core, &mut h, 5, &vec![7; 8192]).unwrap();
                    assert!(h.rx_pool.is_empty());
                    assert_eq!(h.slots[&5].rx.len(), 8192);
                    assert!(h.slots[&5].rx.iter().all(|&v| v == 7));
                }
            });
    }

    #[test]
    fn stale_stream_cannot_admit_into_a_reused_id() {
        let cfg = Config::new(Version::V2, true);
        let core = test_core(cfg, false);
        let sig = core.lock().register(3, cfg, false).unwrap();
        let stale = Stream {
            id: 3,
            sig,
            core: core.clone(),
        };
        {
            let mut h = core.lock();
            h.slots.remove(&3);
            h.register(3, cfg, false).unwrap();
            h.pool.push(Vec::with_capacity(4096));
        }
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            std::pin::pin!(stale.admit(b"stale")).as_mut().poll(&mut cx),
            std::task::Poll::Ready(Err(Error::Closed))
        ));
        let h = core.lock();
        assert_eq!(h.pool.len(), 1);
        assert!(h.slots[&3].packet.is_none());
        assert_eq!((h.ready_count(), h.payloads), (0, 0));
    }

    #[test]
    fn terminal_failure_releases_spare_storage_and_keeps_first_error() {
        let cfg = Config::new(Version::V2, true);
        let core = test_core(cfg, false);
        {
            let mut h = core.lock();
            h.pool.push(Vec::with_capacity(32768));
            h.rx_pool.push(VecDeque::with_capacity(65536));
        }
        core.fail(Error::Carrier);
        core.fail(Error::Driver);
        let h = core.lock();
        assert_eq!(h.failure, Some(Error::Carrier));
        assert_eq!((h.pool.capacity(), h.rx_pool.capacity()), (0, 0));
    }

    #[test]
    fn receive_pool_prefers_recent_exact_fit_and_preserves_fallbacks() {
        let pool = [4096, 32768, 8192, 32768].map(VecDeque::with_capacity);
        assert_eq!(receive_buffer_index(&pool, 0, 32768), Some(3));
        assert_eq!(receive_buffer_index(&pool, 0, 6000), Some(2));
        assert_eq!(receive_buffer_index(&pool, 8192, 65535), Some(3));
        assert_eq!(receive_buffer_index(&pool, 32768, 65535), None);
        assert_eq!(receive_buffer_index(&[], 0, 4096), None);
    }

    #[test]
    fn receive_cache_selects_fitting_storage_and_keeps_larger_local_buffer() {
        let cfg = Config::new(Version::V2, true);
        let core = test_core(cfg, false);
        let mut h = core.lock();
        h.register(3, cfg, false).unwrap();
        let large = VecDeque::with_capacity(65536);
        let small = VecDeque::with_capacity(4096);
        h.rx_pool.push(large);
        h.rx_pool.push(small);
        deliver(&core, &mut h, 3, &vec![7; 32768]).unwrap();
        assert_eq!(h.slots[&3].rx.capacity(), 65536);
        assert_eq!(h.rx_pool.len(), 1);
        assert_eq!(h.rx_pool[0].capacity(), 4096);
        h.register(5, cfg, false).unwrap();
        h.slots.get_mut(&5).unwrap().rx = VecDeque::with_capacity(8192);
        deliver(&core, &mut h, 5, &vec![8; 16384]).unwrap();
        assert_eq!(h.rx_pool.len(), 1);
        assert!(h.slots[&5].rx.capacity() >= 16384);
        assert!(h.slots[&5].rx.iter().all(|&b| b == 8));
    }

    #[test]
    fn abort_upgrades_a_queued_fin_or_follows_an_in_flight_fin() {
        let cfg = Config::new(Version::V2, true);
        for negotiated in [false, true] {
            for in_flight in [false, true] {
                let core = test_core(cfg, negotiated);
                let mut h = core.lock();
                h.register(3, cfg, false).unwrap();
                let st = h.slots.get_mut(&3).unwrap();
                st.sealed = true;
                st.fin_pending = true;
                h.enqueue(3, &core);
                let fin = in_flight.then(|| h.take(&core, false).unwrap());
                h.reset(3, &core, false);
                if let Some(fin) = fin {
                    assert!(matches!(fin, Item::Control(3, Command::Fin, _)));
                    h.complete(fin, &core);
                }
                if negotiated || !in_flight {
                    let last = h.take(&core, false).unwrap();
                    let expected = if negotiated {
                        Command::Push
                    } else {
                        Command::Fin
                    };
                    assert!(matches!(last, Item::Control(3, op, _) if op == expected));
                    // A crossing peer FIN must not retire an in-flight reset.
                    h.slots.get_mut(&3).unwrap().remote = true;
                    h.reap(3);
                    assert!(h.slots.contains_key(&3));
                    h.complete(last, &core);
                }
                assert!(h.slots.is_empty());
                assert_eq!(h.ready_count(), 0);
            }
        }
    }

    #[test]
    fn short_open_can_pass_bulk_only_once() {
        let mut h = super::super::tests::hub(3);
        let mut cfg = Config::new(Version::V2, true);
        cfg.policy = Policy::Short;
        let core = test_core(cfg, false);
        for id in [3, 5, 7] {
            h.register(id, cfg, id != 3).unwrap();
            let size = if id == 3 { 32768 } else { 128 };
            h.slots.get_mut(&id).unwrap().packet = Some(vec![0; size]);
            h.enqueue(id, &core);
        }
        assert_eq!(h.choose(cfg), Some(5));
        assert_eq!(h.choose(cfg), Some(3));
        assert_eq!(h.choose(cfg), Some(7));
    }

    #[test]
    fn credit_and_interactive_turns_pass_a_deep_bulk_queue() {
        let mut cfg = Config::new(Version::V2, true);
        cfg.policy = Policy::Short;
        let core = test_core(cfg, false);
        let mut h = super::super::tests::hub(1);
        for id in 0..34 {
            h.register(id, cfg, false).unwrap();
            let slot = h.slots.get_mut(&id).unwrap();
            if id == 33 {
                slot.update = Some(Update {
                    consumed: 1,
                    window: 4096,
                });
            } else {
                slot.packet = Some(vec![0; if id == 32 { 1033 } else { 32768 }]);
            }
            h.enqueue(id, &core);
        }
        for id in [32, 0, 33, 1] {
            assert_eq!(h.choose(cfg), Some(id));
        }
    }

    #[test]
    fn receive_shrink_keeps_headroom_for_the_next_frame() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let mut cfg = Config::new(Version::V2, true);
                cfg.cache_rx = false;
                let core = test_core(cfg, false);
                let sig = core.lock().register(3, cfg, false).unwrap();
                let stream = Stream {
                    id: 3,
                    sig,
                    core: core.clone(),
                };
                for _ in 0..4 {
                    deliver(&core, &mut core.lock(), 3, &vec![1; 16384]).unwrap();
                }
                let mut out = vec![0; 61440];
                assert_eq!(stream.read(&mut out).await.unwrap(), out.len());
                assert!(out.iter().all(|&b| b == 1));
                let capacity = core.lock().slots[&3].rx.capacity();
                assert!((12288..65536).contains(&capacity));
                deliver(&core, &mut core.lock(), 3, &vec![2; 8192]).unwrap();
                assert_eq!(core.lock().slots[&3].rx.capacity(), capacity);
                let mut tail = vec![0; 12288];
                assert_eq!(stream.read(&mut tail).await.unwrap(), tail.len());
                assert!(tail[..4096].iter().all(|&b| b == 1));
                assert!(tail[4096..].iter().all(|&b| b == 2));
                assert_eq!(core.lock().budget.used(), 0);
            });
    }

    #[test]
    fn promoting_queued_credit_preserves_fifo_and_cancels_empty_turns() {
        let mut cfg = Config::new(Version::V2, true);
        cfg.policy = Policy::Short;
        let core = test_core(cfg, false);
        let mut h = core.lock();
        for id in 1..=6 {
            h.register(id, cfg, false).unwrap();
            let slot = h.slots.get_mut(&id).unwrap();
            if id == 6 {
                slot.update = Some(Update {
                    consumed: 1,
                    window: 4096,
                });
            } else {
                slot.packet = Some(vec![0; MEDIUM_MAX + 1]);
            }
            h.enqueue(id, &core);
        }
        for id in [3, 5, 1, 3] {
            h.slots.get_mut(&id).unwrap().update = Some(Update {
                consumed: 2,
                window: 4096,
            });
            h.enqueue(id, &core);
        }
        assert_eq!(h.ready_count(), 6);

        h.slots.get_mut(&6).unwrap().update = None;
        h.reap(6);
        assert_eq!(h.ready_count(), 5);
        for id in [3, 2, 5, 4, 1] {
            assert_eq!(h.choose(cfg), Some(id));
        }
        assert_eq!(h.choose(cfg), None);
        assert_eq!(h.ready_count(), 0);

        h.enqueue(2, &core);
        assert_eq!(h.choose(cfg), Some(2));
        assert_eq!(h.choose(cfg), None);
    }
    #[test]
    fn ready_medium_batches_preserve_turns_and_retry_boundaries() {
        let mut cfg = Config::new(Version::V2, true);
        cfg.policy = Policy::Short;
        let core = test_core(cfg, false);
        let mut out = Outbound {
            core: core.clone(),
            batch: Vec::new(),
            give_data: false,
        };
        {
            let mut h = core.lock();
            for (i, size) in [8200, 8200, 8200, 8200, 128, 2048, 2048, 2048, 2048, 2048]
                .into_iter()
                .enumerate()
            {
                let id = 3 + 2 * i as u32;
                h.register(id, cfg, false).unwrap();
                let st = h.slots.get_mut(&id).unwrap();
                st.packet = Some(vec![id as u8; size]);
                st.busy = true;
                h.payloads += 1;
                h.enqueue(id, &core);
            }
        }
        for ids in [&[3, 5, 7][..], &[9], &[11], &[13, 15, 17, 19], &[21]] {
            for _ in 0..2 {
                assert!(out.try_batch().unwrap());
                assert_eq!(out.payloads().map(|p| p[0]).collect::<Vec<_>>(), ids);
            }
            out.complete().unwrap();
        }
        assert!(!out.try_batch().unwrap());
        assert_eq!(core.lock().payloads, 0);
    }

    #[test]
    fn uneven_batch_reserves_the_combined_size_and_reuses_it() {
        let mut scratch = Vec::new();
        let batch = [
            Item::Refusal([1; 8]),
            Item::Data(3, vec![2; 32768]),
            Item::Data(5, vec![3; 512]),
        ];
        let packed = pack_batch(&batch, 33288, &mut scratch);
        assert_eq!(&packed[..8], &[1; 8]);
        assert!(packed[8..32776].iter().all(|&b| b == 2));
        assert_eq!(&packed[32776..], &[3; 512]);
        assert_eq!(scratch.capacity(), 33288);
        let ptr = scratch.as_ptr();
        assert_eq!(pack_batch(&batch[..2], 32776, &mut scratch).len(), 32776);
        assert_eq!(scratch.as_ptr(), ptr);
    }

    #[test]
    fn follow_up_turns_move_between_lanes_without_duplicates() {
        let mut cfg = Config::new(Version::V2, true);
        cfg.policy = Policy::Short;
        let core = test_core(cfg, false);
        let mut h = core.lock();
        h.register(3, cfg, true).unwrap();
        let st = h.slots.get_mut(&3).unwrap();
        st.packet = Some(vec![1; MEDIUM_MAX + 1]);
        st.fin_pending = true;
        h.enqueue(3, &core);
        assert!(matches!(
            h.take(&core, false),
            Some(Item::Control(3, Command::Syn, _))
        ));
        assert_eq!((h.ready.len, h.bulk_ready.len), (0, 1));
        h.slots.get_mut(&3).unwrap().update = Some(Update {
            consumed: 1,
            window: 4096,
        });
        h.enqueue(3, &core);
        h.enqueue(3, &core);
        assert_eq!((h.ready.len, h.bulk_ready.len), (1, 0));
        assert!(matches!(
            h.take(&core, false),
            Some(Item::Control(3, Command::Update, _))
        ));
        assert_eq!((h.ready.len, h.bulk_ready.len), (0, 1));
        assert!(matches!(h.take(&core, false), Some(Item::Data(3, _))));
        assert_eq!((h.ready.len, h.bulk_ready.len), (1, 0));
        assert!(matches!(
            h.take(&core, false),
            Some(Item::Control(3, Command::Fin, _))
        ));
        assert_eq!(h.ready_count(), 0);
        #[cfg(feature = "diagnostics")]
        assert_eq!(h.stats.peak_ready, 1);
    }

    #[test]
    fn writer_requeues_follow_up_turn_without_waking_itself() {
        let cfg = Config::new(Version::V2, true);
        let core = test_core(cfg, false);
        let mut h = core.lock();
        h.register(3, cfg, true).unwrap();
        h.slots.get_mut(&3).unwrap().fin_pending = true;
        h.enqueue(3, &core);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(
            std::pin::pin!(core.writer.notified())
                .as_mut()
                .poll(&mut cx)
                .is_ready()
        );
        assert!(matches!(
            h.take(&core, false),
            Some(Item::Control(3, Command::Syn, _))
        ));
        assert_eq!(h.ready_count(), 1);
        assert!(
            std::pin::pin!(core.writer.notified())
                .as_mut()
                .poll(&mut cx)
                .is_pending()
        );
        assert!(matches!(
            h.take(&core, false),
            Some(Item::Control(3, Command::Fin, _))
        ));
        assert_eq!(h.ready_count(), 0);
    }

    #[test]
    fn medium_turn_stops_at_control_and_size_boundaries() {
        let mut h = super::super::tests::hub(1);
        h.register(2, Config::new(Version::V2, true), true).unwrap();
        h.schedule(2, ReadyLane::Priority);
        h.slots.get_mut(&2).unwrap().packet = Some(vec![0; 8192]);
        assert!(!h.medium_head(8192)); // SYN before data
        h.slots.get_mut(&2).unwrap().syn = false;
        assert!(h.medium_head(8192));
        assert!(!h.medium_head(8191));
        h.slots.get_mut(&2).unwrap().update = Some(Update {
            consumed: 1,
            window: 4096,
        });
        assert!(!h.medium_head(8192));
        h.slots.get_mut(&2).unwrap().update = None;
        for n in [SHORT_MAX, MEDIUM_MAX + 1] {
            h.slots.get_mut(&2).unwrap().packet = Some(vec![0; n]);
            assert!(!h.medium_head(MEDIUM_BATCH));
        }
    }

    #[test]
    fn compact_turn_is_bounded_even_with_pending_control() {
        let mut h = super::super::tests::hub(1);
        assert!(!h.compact_head());
        h.register(2, Config::new(Version::V2, true), true).unwrap();
        h.schedule(2, ReadyLane::Priority);
        assert!(h.compact_head());
        h.slots.get_mut(&2).unwrap().packet = Some(vec![0; 521]);
        assert!(!h.compact_head());
        let slot = h.slots.get_mut(&2).unwrap();
        slot.syn = false;
        slot.packet = Some(vec![0; 520]);
        assert!(h.compact_head());
        h.slots.get_mut(&2).unwrap().packet = None;
        assert!(!h.compact_head());
        h.slots.get_mut(&2).unwrap().fin_pending = true;
        assert!(h.compact_head());
    }
    #[test]
    fn continual_arrivals_cannot_overtake_a_displaced_bulk_head() {
        let mut cfg = Config::new(Version::V2, true);
        for policy in [Policy::Short, Policy::RoundRobin, Policy::Batch] {
            cfg.policy = policy;
            let core = test_core(cfg, false);
            let mut h = super::super::tests::hub(1);
            for id in 0..64 {
                h.register(id, cfg, false).unwrap();
                let s = h.slots.get_mut(&id).unwrap();
                s.packet = Some(vec![0; if id % 2 == 0 { 20000 } else { 16 }]);
                h.enqueue(id, &core)
            }
            let mut last = [0usize; 64];
            for turn in 1..8193 {
                let id = h.choose(cfg).unwrap();
                assert!(turn - last[id as usize] <= 128);
                last[id as usize] = turn;
                h.enqueue(id, &core)
            }
            assert!(last.iter().all(|v| *v >= 8192 - 128))
        }
    }
    #[test]
    fn cache_trimming_requires_an_uninterrupted_idle_interval() {
        let mut h = super::super::tests::hub(1);
        assert!(!h.trim_due());
        h.register(2, Config::new(Version::V2, true), true).unwrap();
        h.slots.clear();
        assert!(!h.trim_due());
        assert!(h.trim_due());
        h.register(4, Config::new(Version::V2, true), true).unwrap();
        assert!(!h.trim_due());
        assert!(!h.trim_due());
        h.slots.clear();
        assert!(!h.trim_due());
        assert!(h.trim_due());
    }

    #[test]
    fn accept_bursts_notify_again_only_after_the_queue_drains() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let core = test_core(Config::new(Version::V2, true), false);
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                let mut first = std::pin::pin!(core.incoming.notified());
                let mut other = std::pin::pin!(core.incoming.notified());
                incoming(&core, 3).await.unwrap();
                assert!(first.as_mut().poll(&mut cx).is_ready());
                assert!(other.as_mut().poll(&mut cx).is_ready());
                let mut next = std::pin::pin!(core.incoming.notified());
                incoming(&core, 5).await.unwrap();
                assert!(next.as_mut().poll(&mut cx).is_pending());
                assert_eq!(core.lock().pop_accept().unwrap().0, 3);
                assert_eq!(core.lock().pop_accept().unwrap().0, 5);
                incoming(&core, 7).await.unwrap();
                assert!(next.as_mut().poll(&mut cx).is_ready());
                assert_eq!(core.lock().pop_accept().unwrap().0, 7);
            });
    }

    #[test]
    fn reset_releases_pending_accept_without_reordering_the_queue() {
        let cfg = Config::new(Version::V2, true);
        let core = test_core(cfg, true);
        let mut h = core.lock();
        for id in (1..=1024).rev() {
            h.queue_accept(id, cfg).unwrap();
        }
        assert_eq!(h.pop_accept().unwrap().0, 1024);
        h.reset(1024, &core, true);
        assert_eq!(h.accept.len, 1023);

        h.reset(512, &core, true);
        h.reset(1, &core, true);
        assert_eq!(h.accept.len, 1021);
        h.queue_accept(2000, cfg).unwrap();

        for id in (2..1024).rev().filter(|&id| id != 512).chain([2000]) {
            assert_eq!(h.pop_accept().unwrap().0, id);
        }
        assert!(h.pop_accept().is_none());
    }
}
