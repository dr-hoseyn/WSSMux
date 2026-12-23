//! Keep the exact same smux parser, stream table and endpoints across a
//! physical disconnect. Each direction has its own cumulative byte offsets.
use super::*;
use std::{
    collections::{HashMap, VecDeque},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};
use wssmux_smux::{Inbound, Outbound, Port};

pub(super) static SAMPLE: [AtomicUsize; 9] = [const { AtomicUsize::new(0) }; 9];

const GRACE: Duration = Duration::from_secs(30);
const CHUNK: usize = 65536;
// Every peer has at least one CHUNK of replay credit. Piggyback
// smaller advances on reverse traffic, including the periodic mux NOP.
const CREDIT_STEP: u64 = CHUNK as u64;
const PROBE_AFTER: Duration = Duration::from_secs(2);
// Fit two smux pushes, both offset fields and a masked WebSocket
// header in four 16 KiB TLS records. Still accept full-size peer records.
const SEND_CHUNK: usize = CHUNK - 32;
const HEADER: usize = 16;
const RETIRED: u16 = 4430;

mod quality;

type Replacement = (ws::Socket, Endpoints);

#[derive(Default)]
pub(super) struct Registry(Mutex<HashMap<ws::Ticket, Entry>>);
type Entry = (mpsc::Sender<Replacement>, Arc<TcpPath>);
struct Registration(Arc<App>, ws::Ticket);
impl Drop for Registration {
    fn drop(&mut self) {
        self.0.registry.0.lock().unwrap().remove(&self.1);
    }
}

pub(super) async fn replace(
    app: &App,
    pending: ws::Pending,
    endpoints: Endpoints,
    ctx: &mut Scope,
) -> Result<()> {
    let id = pending.info().ticket.ok_or("missing resume ticket")?;
    let slot = app.registry.0.lock().unwrap().get(&id).cloned();
    let Some((slot, path)) = slot else {
        let _ = pending.admit(false, ctx).await;
        return Err("expired carrier".into());
    };
    if pending.info().preflight {
        // Do not reserve the emergency replacement slot during the probe.
        let mut socket = pending.admit(true, ctx).await?.framed()?;
        let current = *path.socket.lock().unwrap();
        quality::offer(app, current.0, endpoints, &mut socket).await?;
        if *path.socket.lock().unwrap() != current {
            return Err("stale candidate".into());
        }
        slot.try_send((socket, endpoints))
            .map_err(|_| "replacement busy")?;
        return Ok(());
    }
    let permit = slot.try_reserve().map_err(|_| "replacement busy")?;
    let socket = pending.admit(true, ctx).await?.framed()?;
    permit.send((socket, endpoints));
    Ok(())
}

pub(super) fn start(
    app: Arc<App>,
    up: ws::Upgraded,
    role: Role,
    mut cfg: MuxConfig,
    route: Option<Arc<AtomicUsize>>,
    track: bool,
    path: Arc<TcpPath>,
) -> Result<Session> {
    if cfg.frame == 32752 {
        cfg.frame = (SEND_CHUNK / 2 - 8) as u16;
    }
    let info = up.info;
    let id = info.ticket.ok_or("missing ticket")?;
    let socket = up.framed()?;
    let (sender, mut replacements) = mpsc::channel(1);
    let registration = if route.is_none() {
        let mut registry = app.registry.0.lock().unwrap();
        if registry.contains_key(&id) {
            return Err("duplicate ticket".into());
        }
        registry.insert(id, (sender, path.clone()));
        Some(Registration(app.clone(), id))
    } else {
        None
    };
    // The record reader detects a silent socket separately. Allow time
    // for a replacement before the logical smux heartbeat expires.
    cfg.keepalive = Some((Duration::from_secs(4), Duration::from_secs(60)));
    Ok(Session::start_managed(
        role,
        cfg,
        info.stream_reset,
        track,
        move |port| async move {
            let _registration = registration;
            let mut state = State {
                port,
                rx: 0,
                tx: Replay::default(),
                path,
                limit: if route.is_none() {
                    upload_limit(cfg.receive)
                } else {
                    replay_limit(cfg.receive)
                },
            };
            let result = app
                .halt
                .token()
                .until(Box::pin(state.run(
                    &app,
                    info,
                    socket,
                    route,
                    &mut replacements,
                )))
                .await;
            if matches!(result, Ok(Err(_))) {
                app.metrics.resume_failed.fetch_add(1, Relaxed);
            }
        },
    )?)
}

// Keep more than one MiB in flight on busy WAN carriers. Limit the
// boost to leave room for a final batch below the 2 MiB allocation
// boundary. Preserve larger existing windows and the small-peer floor.
fn replay_limit(receive: u32) -> usize {
    let bytes = receive as usize;
    let base = (bytes / 4).clamp(CHUNK, 4 << 20);
    base.max((bytes / 2).min(1792 << 10))
}

#[derive(Default)]
struct Replay {
    base: u64,
    bytes: VecDeque<u8>,
}
impl Replay {
    fn end(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.end()
            .checked_add(data.len() as u64)
            .ok_or("offset exhausted")?;
        self.bytes.extend(data);
        Ok(())
    }
    fn accept(&mut self, ack: u64) -> Result<()> {
        if !(self.base..=self.end()).contains(&ack) {
            return Err("invalid cumulative offset".into());
        }
        self.bytes.drain(..(ack - self.base) as usize);
        self.base = ack;
        Ok(())
    }
    fn trim_cold(&mut self) {
        if self.bytes.len() <= 4096 && self.bytes.capacity() > 16384 {
            self.bytes.shrink_to(4096);
        }
    }

    fn packet(&self, buf: &mut Vec<u8>, cursor: u64, ack: u64) {
        buf.clear();
        buf.extend_from_slice(&cursor.to_be_bytes());
        buf.extend_from_slice(&ack.to_be_bytes());
        let pos = (cursor - self.base) as usize;
        let end = (pos + SEND_CHUNK).min(self.bytes.len());
        let (a, b) = self.bytes.as_slices();
        if pos < a.len() {
            buf.extend_from_slice(&a[pos..end.min(a.len())]);
        }
        if end > a.len() {
            buf.extend_from_slice(&b[pos.saturating_sub(a.len())..end - a.len()]);
        }
    }
}

// Upload senders can fill the old 1.75 MiB replay allowance in under
// one WAN RTT. Grow on demand only and keep at least 1 MiB of headroom
// for credit updates on large receive budgets.
fn upload_limit(receive: u32) -> usize {
    let extra = (receive as usize).saturating_sub(1 << 20).min(3 << 20);
    replay_limit(receive).max(extra)
}

struct State {
    path: Arc<TcpPath>,
    port: Port,
    rx: u64,
    tx: Replay,
    limit: usize,
}

async fn redial(app: &App, info: ws::Negotiated, route: &AtomicUsize) -> Result<Replacement> {
    let mut first = (route.load(Relaxed) + 1) % app.cfg.hubs.len();
    let mut opts = app.cfg.opts;
    opts.rejoin = info.ticket;
    opts.version = Some(info.version);
    loop {
        // All lost carriers share one backoff after an outage. Do not
        // occupy handshake permits while waiting for the retry window.
        let wait = app.resume_retry.lock().unwrap().reserve(Instant::now());
        if let Some(until) = wait {
            tokio::time::sleep_until(until).await;
            continue;
        }
        let result = {
            let _permit = app.handshakes.acquire().await?;
            client::dial_with(app, "/tunnel/resume", app.halt.token(), first, opts).await
        };
        match result {
            Ok(((up, endpoints), index)) => {
                if !up.info.rejoining || up.info.ticket != info.ticket {
                    return Err("lost resume negotiation".into());
                }
                *app.resume_retry.lock().unwrap() = client::Retry::default();
                route.store(index, Relaxed);
                return Ok((up.framed()?, endpoints));
            }
            Err(e) if matches!(e.downcast_ref::<ws::Error>(), Some(ws::Error::Capacity)) => {
                return Err(e);
            }
            Err(_) => {}
        }
        app.resume_retry.lock().unwrap().failed(Instant::now());
        first = (first + 1) % app.cfg.hubs.len();
    }
}

// A Ping is advisory: older peers just echo it. Only the dialing peer
// can replace a physical connection, never the logical mux or its offsets.
const MOVE: &[u8] = b"wssmux/replay/slow";
const RETRY: Duration = Duration::from_secs(5);
const COOL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Pressure {
    start: Option<(Instant, u64)>,
    last: Option<Instant>,
    cool: Option<Instant>,
}

impl Pressure {
    fn slow(&mut self, now: Instant, ack: u64, pending: u64) -> bool {
        if pending < 192 * 1024 || self.cool.is_some_and(|t| now < t) {
            self.start = None;
            return false;
        }
        if self.last.replace(now).is_none_or(|t| now - t > PROBE_AFTER) {
            self.start = None;
        }
        let (at, base) = *self.start.get_or_insert((now, ack));
        if now - at < PROBE_AFTER {
            return false;
        }
        self.start = Some((now, ack));
        let advanced = ack.saturating_sub(base);
        if !(CHUNK as u64..4 << 20).contains(&advanced) {
            return false;
        }
        self.cool = Some(now + RETRY);
        true
    }
}

// Allow one early re-evaluation after a deliberate switch only. Pressure
// notifications are generated by sustained slow Replay ACK progress in
// either direction. A second switch within COOL cannot renew this exception.
#[derive(Default)]
struct Validation {
    blocked: Option<Instant>,
    check: Option<Instant>,
}

impl Validation {
    fn resumed(&mut self, now: Instant, deliberate: bool) {
        let eligible = self.blocked.is_none_or(|t| now >= t);
        self.check = (deliberate && eligible).then_some(now);
        self.blocked = Some(now + COOL);
    }

    fn allowed(&self, now: Instant) -> bool {
        self.blocked.is_none_or(|t| now >= t)
            || self.check.is_some_and(|t| {
                (RETRY..Duration::from_secs(20)).contains(&now.saturating_duration_since(t))
            })
    }
}

#[test]
fn validate_once_and_never_relax_outage_recovery() {
    let t = Instant::now();
    let mut v = Validation::default();
    v.resumed(t, true);
    assert!(!v.allowed(t + PROBE_AFTER));
    assert!(v.allowed(t + RETRY));
    assert!(!v.allowed(t + Duration::from_secs(21)));
    v.resumed(t + RETRY, true);
    assert!(!v.allowed(t + RETRY + RETRY));
    assert!(v.allowed(t + RETRY + COOL));
    v.resumed(t + RETRY + COOL, false);
    assert!(!v.allowed(t + RETRY + COOL + RETRY));
}

// Continue driving the old socket while negotiating. A failed speculative
// dial must not use the outage backoff or tear down a working connection.
async fn handoff(
    app: &App,
    info: ws::Negotiated,
    route: &AtomicUsize,
    signal: &tokio::sync::Notify,
    validation: &Validation,
    current: Endpoints,
) -> Replacement {
    let mut cool = None;
    let mut validated = false;
    loop {
        signal.notified().await;
        let now = Instant::now();
        if cool.is_some_and(|until| now < until) {
            continue;
        }
        let early = validation.blocked.is_some_and(|t| now < t);
        if !validation.allowed(now) || (early && validated) {
            continue;
        }
        let Ok(_permit) = app.handshakes.try_acquire() else {
            continue;
        };
        {
            let mut last = app.last_handoff.lock().unwrap();
            if last.is_some_and(|t| now - t < PROBE_AFTER) {
                continue;
            }
            *last = Some(now);
        }
        eprintln!("MODE validation {early}");
        validated |= early;
        cool = Some(now + RETRY);
        let mut opts = app.cfg.opts;
        opts.rejoin = info.ticket;
        opts.version = Some(info.version);
        let first = (route.load(Relaxed) + 1) % app.cfg.hubs.len();
        eprintln!("MODE attempt {:?}", std::time::SystemTime::now());
        let race = quality::choose(app, opts, first, current);
        if let Ok((replacement, index)) = Box::pin(race).await {
            route.store(index, Relaxed);
            return replacement;
        }
    }
}

impl State {
    async fn run(
        &mut self,
        app: &App,
        info: ws::Negotiated,
        mut socket: ws::Socket,
        route: Option<Arc<AtomicUsize>>,
        replacements: &mut mpsc::Receiver<Replacement>,
    ) -> Result<()> {
        let mut validation = Validation::default();
        let mut deliberate = false;
        let mut replacement = None;
        let mut deadline = None;
        loop {
            let (mut reader, mut writer) = socket.split();
            writer.pack_prefix();
            let due = deadline.unwrap_or_else(|| Instant::now() + GRACE);
            let exchange = timeout_at(due, sync(app, &mut reader, &mut writer, self.rx)).await?;
            let mut incoming = None;
            if let Ok(ack) = exchange {
                self.tx.accept(ack)?;
                if self.tx.bytes.is_empty() {
                    self.port.outbound.complete()?;
                }
                if let Some(pair) = replacement.take() {
                    self.path.replace(pair);
                }
                self.port.recovering.store(false, Relaxed);
                if deadline.take().is_some() {
                    eprintln!("MODE resumed {:?}", std::time::SystemTime::now());
                    validation.resumed(Instant::now(), deliberate);
                    app.metrics.resumed.fetch_add(1, Relaxed);
                }
                let mut stop = self.port.stop.clone();
                let drive = async {
                    let signal = tokio::sync::Notify::new();
                    let current = self.path.socket.lock().unwrap().0;
                    let active = self.active(app, reader, &mut writer, &signal);
                    if let Some(ref route) = route {
                        let next = async {
                            let job = handoff(app, info, route, &signal, &validation, current);
                            Some(job.await)
                        };
                        either(next, active).await
                    } else {
                        either(replacements.recv(), active).await
                    }
                };
                match stop.until(drive).await {
                    Err(_) => {
                        // Normal drain can finish before the peer consumes the
                        // final FIN from its mux pipe. Only close explicitly after
                        // mutual drain confirmation or administrative eviction.
                        if !self
                            .port
                            .terminal_close
                            .load(std::sync::atomic::Ordering::Acquire)
                        {
                            return Ok(());
                        }
                        // A busy writer refuses a second frame after a partial write.
                        let _ = writer
                            .close(RETIRED, "retired", &mut scope(app.halt.token(), 1))
                            .await;
                        return Ok(());
                    }
                    Ok(Side::First(new)) => incoming = new,
                    Ok(Side::Second(Ok(()))) => return Ok(()),
                    Ok(Side::Second(Err(_))) => {}
                }
            }
            // The mux reader/writer may have dropped its pipe while
            // active() was being polled. Never redial a stopped owner.
            if self.port.stop.requested() {
                return Ok(());
            }
            self.port.recovering.store(true, Relaxed);
            let due = *deadline.get_or_insert_with(|| Instant::now() + GRACE);
            self.path.replace(None);
            self.port.outbound.reset_tcp_hints();
            deliberate = route.is_some() && incoming.is_some();
            let (next, endpoints) = if let Some(new) = incoming {
                new
            } else if let Some(ref route) = route {
                self.port
                    .stop
                    .until(timeout_at(due, Box::pin(redial(app, info, route))))
                    .await???
            } else {
                timeout_at(due, replacements.recv())
                    .await?
                    .ok_or("registry closed")?
            };
            socket = next;
            replacement = Some(endpoints);
        }
    }
    async fn active(
        &mut self,
        app: &App,
        reader: ws::Reader,
        writer: &mut ws::Writer,
        signal: &tokio::sync::Notify,
    ) -> Result<()> {
        let (progress, changed) = watch::channel((self.tx.base, self.rx));
        let (ping, pong) = mpsc::channel(4);
        let read = receive(
            app,
            reader,
            &mut self.port.inbound,
            &mut self.rx,
            progress,
            ping,
            signal,
        );
        let write = send(
            app,
            writer,
            &mut self.port.outbound,
            &mut self.tx,
            self.limit,
            changed,
            (pong, signal),
        );
        match either(read, write).await {
            Side::First(r) | Side::Second(r) => r,
        }
    }
}

// Offset exchange precedes every attachment. A peer cannot request bytes
// that were already discarded, nor acknowledge beyond the buffered tail.
async fn sync(app: &App, r: &mut ws::Reader, w: &mut ws::Writer, rx: u64) -> Result<u64> {
    let mut ctx = scope(app.halt.token(), 5);
    w.send(Kind::Binary, true, &rx.to_be_bytes(), &mut ctx)
        .await?;
    let mut buf = [0; 8];
    let mut n = 0;
    loop {
        let mut part = [0; 125];
        let chunk = r.receive(&mut part, &mut ctx).await?;
        match chunk.kind {
            Kind::Ping | Kind::Pong => {
                w.respond(chunk.kind, &part[..chunk.len], &mut ctx).await?;
                continue;
            }
            Kind::Binary if n + chunk.len <= 8 => {}
            _ => return Err("bad resume header".into()),
        }
        buf[n..n + chunk.len].copy_from_slice(&part[..chunk.len]);
        n += chunk.len;
        if chunk.message_end {
            return Ok(u64::from_be_bytes(buf[..n].try_into()?));
        }
    }
}

async fn receive(
    app: &App,
    mut reader: ws::Reader,
    output: &mut Inbound,
    rx: &mut u64,
    progress: watch::Sender<(u64, u64)>,
    ping: mpsc::Sender<(Kind, Vec<u8>)>,
    signal: &tokio::sync::Notify,
) -> Result<()> {
    let mut buf = vec![0; CHUNK + HEADER + 125].into_boxed_slice();
    loop {
        let mut n = 0;
        let mut ctx = scope(app.halt.token(), 5);
        loop {
            let part = if n == 0 {
                // Keep polling the same read after probing. Dropping a partial
                // WebSocket header here would desynchronize the stream.
                let mut read = pin!(reader.receive(&mut buf, &mut ctx));
                match tokio::time::timeout(PROBE_AFTER, &mut read).await {
                    Ok(result) => result?,
                    Err(_) => {
                        ping.try_send((Kind::Ping, Vec::new()))?;
                        read.await?
                    }
                }
            } else {
                reader.receive(&mut buf[n..], &mut ctx).await?
            };
            match part.kind {
                Kind::Ping => {
                    if &buf[n..n + part.len] == MOVE {
                        signal.notify_one();
                    }
                    ping.try_send((Kind::Pong, buf[n..n + part.len].to_vec()))?;
                    continue;
                }
                Kind::Pong => {
                    if n == 0 {
                        ctx = scope(app.halt.token(), 5);
                    }
                    continue;
                }
                Kind::Close if ws::close_code(&buf[n..n + part.len])? == Some(RETIRED) => {
                    return Ok(());
                }
                Kind::Binary => {}
                _ => return Err("carrier closed".into()),
            }
            n += part.len;
            if n > CHUNK + HEADER {
                return Err("oversize record".into());
            }
            if part.message_end {
                break;
            }
        }
        if n < HEADER {
            return Err("short record".into());
        }
        let offset = u64::from_be_bytes(buf[..8].try_into()?);
        let ack = u64::from_be_bytes(buf[8..16].try_into()?);
        if offset != *rx || ack < progress.borrow().0 {
            return Err("invalid record offset".into());
        }
        // No cancellation point between queue insertion and offset commit.
        if n > HEADER {
            let next = rx
                .checked_add((n - HEADER) as u64)
                .ok_or("receive overflow")?;
            output.commit(&mut buf, HEADER..n).await?;
            *rx = next;
        }
        progress.send_if_modified(|old| {
            let next = (ack, *rx);
            if *old == next {
                return false;
            }
            *old = next;
            true
        });
    }
}

// Each carrier bounds continuous work independently. This is a soft turn
// budget: never split a record, sleep, or reduce the replay window.
#[derive(Default)]
struct WriteBudget {
    bytes: usize,
    records: usize,
    pressure: u8,
}

impl WriteBudget {
    fn charge(&mut self, size: usize, outstanding: u64, limit: usize, elapsed: Duration) -> bool {
        if elapsed >= Duration::from_millis(1) || outstanding >= (limit / 2) as u64 {
            self.pressure = 8;
        } else if outstanding >= (limit / 4) as u64 || elapsed >= Duration::from_micros(250) {
            self.pressure = self.pressure.max(4);
        } else {
            self.pressure = self.pressure.saturating_sub(1);
        }
        let shift = match self.pressure {
            0 => 0,
            1..=4 => 1,
            _ => 2,
        };
        self.bytes += size;
        self.records += 1;
        if self.bytes >= ((2 * SEND_CHUNK) >> shift) || self.records >= (16 >> shift) {
            self.reset_turn();
            return true;
        }
        false
    }

    fn reset_turn(&mut self) {
        self.bytes = 0;
        self.records = 0;
    }
}

type Controls<'a> = (mpsc::Receiver<(Kind, Vec<u8>)>, &'a tokio::sync::Notify);

async fn send(
    app: &App,
    writer: &mut ws::Writer,
    input: &mut Outbound,
    tx: &mut Replay,
    limit: usize,
    mut changed: watch::Receiver<(u64, u64)>,
    (mut pong, signal): Controls<'_>,
) -> Result<()> {
    let mut pressure = Pressure::default();
    let mut cursor = tx.base;
    let mut budget = WriteBudget::default();
    let mut reported = changed.borrow().1;
    let mut observed = reported;
    let mut last_bulk = Some(Instant::now());
    let mut buf = Vec::new();
    loop {
        let (ack, received) = *changed.borrow_and_update();
        if ack > cursor {
            return Err("ack beyond write".into());
        }
        tx.accept(ack)?;
        // Observe traffic in both directions. Use existing wakes, including
        // heartbeats, so idle carriers need no extra timer or background task.
        if received.saturating_sub(observed) >= 16384 {
            last_bulk = Some(Instant::now());
        }
        observed = received;
        // Piggyback credits on ready data, even when inbound traffic is continuous.
        if cursor == tx.end() && tx.bytes.len() < limit && input.try_batch()? {
            for data in input.payloads() {
                let cap = tx.bytes.capacity();
                tx.append(data)?;
                if tx.bytes.capacity() > cap {
                    SAMPLE[0].fetch_add(1, Relaxed);
                }
            }
        }
        if cursor < tx.end() || received - reported >= CREDIT_STEP {
            if tx.end() - cursor >= 16384 {
                last_bulk = Some(Instant::now());
            }
            let cap = buf.capacity();
            tx.packet(&mut buf, cursor, received);
            if buf.capacity() > cap {
                SAMPLE[1].fetch_add(1, Relaxed);
            }
            let start = std::time::Instant::now();
            writer
                .send(Kind::Binary, true, &buf, &mut scope(app.halt.token(), 13))
                .await?;
            let ns = start.elapsed().as_nanos() as usize;
            SAMPLE[2].fetch_add(1, Relaxed);
            SAMPLE[3].fetch_add(ns, Relaxed);
            if ns >= 1_000_000 {
                if ns >= 10_000_000 {
                    let end = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_micros();
                    let port = writer.lab_port();
                    let size = buf.len();
                    let pending = cursor - tx.base;
                    eprintln!("STALL {end} {port} {ns} {size} {pending}");
                }
                SAMPLE[4].fetch_add(1, Relaxed);
                SAMPLE[6].fetch_add(usize::from(ns >= 10_000_000), Relaxed);
                SAMPLE[7].fetch_add(usize::from(ns >= 50_000_000), Relaxed);
                SAMPLE[8].fetch_max(ns, Relaxed);
            }
            let elapsed = Duration::from_nanos(ns as u64);
            cursor += (buf.len() - HEADER) as u64;
            let forced = cursor >> 20 != (cursor - (buf.len() - HEADER) as u64) >> 20
                && app.cfg.role == "server"
                && std::fs::remove_file("force_probe").is_ok();
            if forced {
                eprintln!("MODE forced {:?}", std::time::SystemTime::now());
            }
            if forced || pressure.slow(Instant::now(), tx.base, cursor - tx.base) {
                if app.cfg.role == "client" {
                    signal.notify_one();
                } else {
                    writer
                        .send(Kind::Ping, true, MOVE, &mut scope(app.halt.token(), 5))
                        .await?;
                }
            }
            reported = received;
            if cursor == tx.end() {
                input.complete()?;
            }
            if budget.charge(buf.len(), cursor - tx.base, limit, elapsed) {
                tokio::task::yield_now().await;
            }
            continue;
        }
        if last_bulk.is_some_and(|t| t.elapsed() >= Duration::from_secs(1))
            && tx.bytes.len() <= 4096
        {
            SAMPLE[5].fetch_add(1, Relaxed);
            tx.trim_cold();
            if buf.capacity() > 16384 {
                buf = Vec::new();
            }
            input.trim_idle_buffers();
            last_bulk = None;
        }
        budget.reset_turn();
        let next = async {
            if tx.bytes.len() >= limit {
                std::future::pending::<()>().await;
            }
            input.notified().await
        };
        match either(either(pong.recv(), next), changed.changed()).await {
            Side::First(Side::First(p)) => {
                let (kind, data) = p.ok_or("reader ended")?;
                writer
                    .send(kind, true, &data, &mut scope(app.halt.token(), 5))
                    .await?;
            }
            Side::First(Side::Second(())) => {}
            Side::Second(r) => r?,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sustained_pressure_requires_progress_and_respects_cooldown() {
        let t = Instant::now();
        let mut p = Pressure::default();
        for i in 0..10 {
            let now = t + Duration::from_secs(i);
            assert_eq!(p.slow(now, i << 20, 512 << 10), matches!(i, 2 | 9));
        }
        for rate in [0, 3 << 20] {
            let mut p = Pressure::default();
            for i in 0..10 {
                assert!(!p.slow(t + Duration::from_secs(i), i * rate, 512 << 10));
            }
        }
    }

    #[test]
    fn reconnect_invalidates_old_scores_even_on_identical_addresses() {
        let addr = "127.0.0.1:8000".parse().unwrap();
        let pair = Some((addr, addr));
        let path = TcpPath::new(pair);
        path.penalty.store(4, Relaxed);
        path.replace(None);
        assert_eq!(path.penalty.load(Relaxed), 0);
        assert_eq!(path.socket.lock().unwrap().0, None);
        path.replace(pair);
        assert_eq!(*path.socket.lock().unwrap(), (pair, 2));
        assert_eq!(upload_limit(65536), CHUNK);
        assert_eq!(upload_limit(4 << 20), 3 << 20);
        assert_eq!(upload_limit(32 << 20), 4 << 20);
    }

    #[test]
    fn adapt_turns_to_stalls_and_replay_pressure() {
        let mut b = WriteBudget::default();
        let limit = CHUNK * 8;
        let fast = Duration::ZERO;
        assert!(!b.charge(CHUNK, 0, limit, fast));
        assert!(b.charge(CHUNK, 0, limit, fast));
        assert!(b.charge(CHUNK / 2, 0, limit, Duration::from_millis(1)));
        for _ in 0..8 {
            b.charge(HEADER, 0, limit, fast);
        }
        b.reset_turn();
        assert!(!b.charge(CHUNK, 0, limit, fast));
        b.reset_turn();
        assert!(b.charge(CHUNK / 2, (limit / 2) as u64, limit, fast));
        for _ in 0..3 {
            assert!(!b.charge(HEADER, (limit / 2) as u64, limit, fast));
        }
        assert!(b.charge(HEADER, (limit / 2) as u64, limit, fast));
    }

    #[test]
    fn cold_replay_preserves_the_unacknowledged_tail() {
        let mut tx = Replay::default();
        tx.append(&vec![7; CHUNK]).unwrap();
        tx.trim_cold();
        assert_eq!(tx.bytes.len(), CHUNK);
        tx.accept((CHUNK - 17) as u64).unwrap();
        tx.trim_cold();
        assert!(tx.bytes.capacity() <= 4096);
        let mut frame = Vec::new();
        tx.packet(&mut frame, tx.base, 0);
        assert_eq!(&frame[HEADER..], &[7; 17]);
        assert_eq!(tx.end(), CHUNK as u64);
    }

    #[test]
    fn replay_window_grows_with_budget_and_preserves_large_windows() {
        assert_eq!(replay_limit(65536), CHUNK);
        assert_eq!(replay_limit(1 << 20), 512 << 10);
        assert_eq!(replay_limit(4_129_776), 1792 << 10);
        assert_eq!(replay_limit(8 << 20), 2 << 20);
        assert_eq!(replay_limit(32 << 20), 4 << 20);
    }

    #[test]
    fn replay_matches_every_committed_prefix_and_rejects_invalid_offsets() {
        let payload: Vec<_> = (0..CHUNK * 2 + 31).map(|i| i as u8).collect();
        let mut tx = Replay::default();
        tx.append(&payload).unwrap();
        let mut frame = Vec::new();
        for pos in [0, 1, CHUNK - 1, CHUNK, CHUNK + 11, payload.len() - 1] {
            tx.accept(pos as u64).unwrap();
            tx.packet(&mut frame, pos as u64, 42);
            assert_eq!(&frame[..8], &(pos as u64).to_be_bytes());
            assert_eq!(&frame[8..HEADER], &42u64.to_be_bytes());
            assert_eq!(
                &frame[HEADER..],
                &payload[pos..(pos + SEND_CHUNK).min(payload.len())]
            );
        }
        assert!(tx.accept(0).is_err());
        assert!(tx.accept(tx.end() + 1).is_err());
        tx.accept(tx.end()).unwrap();
        assert!(tx.bytes.is_empty());
    }
    #[test]
    fn wrapped_replay_keeps_order_and_cumulative_offsets() {
        let mut tx = Replay::default();
        tx.append(&[5; 64]).unwrap();
        tx.accept(61).unwrap();
        tx.append(&[7; 48]).unwrap();
        let mut frame = Vec::new();
        tx.packet(&mut frame, 62, 0);
        assert_eq!(&frame[HEADER..HEADER + 2], &[5, 5]);
        assert_eq!(&frame[HEADER + 2..], &[7; 48]);
        tx.accept(112).unwrap();
        tx.packet(&mut frame, 112, 7);
        assert_eq!(frame.len(), HEADER);
    }
}
