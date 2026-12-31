//! Keep the exact same smux parser, stream table and endpoints across a
//! physical disconnect. Each direction has its own cumulative byte offsets.
use super::*;
use std::{
    collections::{HashMap, VecDeque},
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
};
use tokio::{sync::Notify, time::Instant};
use wssmux_smux::{Inbound, Outbound, Port};

const GRACE: Duration = Duration::from_secs(30);
const WAN_GRACE: Duration = Duration::from_secs(90);

fn recovery_budget(app: &App) -> Duration {
    if app.cfg.wan_fast && matches!(app.cfg.credentials().security, Security::WsMux) {
        WAN_GRACE
    } else {
        GRACE
    }
}

const CHUNK: usize = 65536;
// Every peer has at least one CHUNK of replay credit. Piggyback
// smaller advances on reverse traffic, including the periodic mux NOP.
// A complete send is slightly smaller than CHUNK. Return its credit
// without waiting for a second record on a one-chunk window.
const CREDIT_STEP: u64 = SEND_CHUNK as u64;
const PROBE_AFTER: Duration = Duration::from_secs(2);
const DATA_WRITE_TIMEOUT: u64 = 13;
const STALL_AFTER: Duration = Duration::from_secs(4);
// A probe queued behind a data frame needs time to go out after that write.
pub(super) const WAN_READ_TIMEOUT: u64 = DATA_WRITE_TIMEOUT + PROBE_AFTER.as_secs();
// Fit two smux pushes, both offset fields and a masked WebSocket
// header in four 16 KiB TLS records. Still accept full-size peer records.
pub(super) const SEND_CHUNK: usize = CHUNK - 32;
const HEADER: usize = 16;
const INITIAL_RECORD: usize = 2048;
const CONTROL_ROOM: usize = 125;
const RETIRED: u16 = 4430;

type Replacement = (ws::Socket, Endpoints);

// A close already sent on the old socket can still be waiting for
// the I/O driver when the registry wakes us. Keep the replacement
// even if the old socket finishes with an ordinary transport error.
async fn until_replaced<T>(
    work: impl Future<Output = T>,
    replacements: &mut mpsc::Receiver<Replacement>,
    listener: bool,
    incoming: &mut Option<Replacement>,
    recovering: &AtomicBool,
    deadline: &mut Option<Instant>,
    grace: Duration,
) -> Option<T> {
    if !listener {
        return Some(work.await);
    }
    let mut work = pin!(work);
    match either(&mut work, replacements.recv()).await {
        Side::First(result) => Some(result),
        Side::Second(new) => {
            *incoming = new;
            // Closing the previous socket spends recovery time, even
            // when the task is not polled again until after the grace.
            deadline.get_or_insert_with(|| Instant::now() + grace);
            // The old socket can still deliver a close, but it must no
            // longer accept new assignments during this interval.
            recovering.store(true, Relaxed);
            timeout(Duration::from_millis(10), work).await.ok()
        }
    }
}

#[derive(Default)]
pub(super) struct Registry(Mutex<HashMap<ws::Ticket, mpsc::Sender<Replacement>>>);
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
    let Some(slot) = slot else {
        let _ = pending.admit(false, ctx).await;
        return Err("expired carrier".into());
    };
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
        registry.insert(id, sender);
        Some(Registration(app.clone(), id))
    } else {
        None
    };
    // The record reader detects a silent socket separately. Allow time
    // for a replacement before the logical smux heartbeat expires.
    cfg.keepalive = Some((
        Duration::from_secs(4),
        recovery_budget(&app) + Duration::from_secs(30),
    ));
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
                limit: if app.cfg.lossy_wan
                    && app.cfg.adaptive_scheduler
                    && app.cfg.adaptive_pacing
                    && app.cfg.opts.carrier_congestion == wssmux_transport::CarrierCongestion::Bbr
                {
                    // Grow on demand up to the normal replay budget for high-BDP paths.
                    bbr_window(cfg.receive)
                } else {
                    sender_window(cfg.receive, app.cfg.lossy_wan && app.cfg.adaptive_scheduler)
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

// Scale with effective per-carrier receive credit. Keep room for one
// final grouped batch without crossing the 8 MiB allocation boundary.
fn replay_limit(receive: u32) -> usize {
    let bytes = receive as usize;
    let base = (bytes / 4).clamp(CHUNK, (8 << 20) - (132 << 10));
    let extra = bytes.saturating_sub(1 << 20).min(3 << 20);
    base.max((bytes / 2).min(1792 << 10)).max(extra)
}

// Keep the final grouped batch inside four MiB on
// adaptive WAN links. Leave smaller budgets and non-adaptive links alone.
fn sender_window(receive: u32, adaptive_wan: bool) -> usize {
    let base = replay_limit(receive);
    if adaptive_wan {
        base.max(receive as usize / 2).min((4 << 20) - (132 << 10))
    } else {
        base
    }
}

fn bbr_window(receive: u32) -> usize {
    let headroom = 132 << 10;
    sender_window(receive, true).max((receive as usize / 2).min((8 << 20) - headroom))
}

#[test]
fn bbr_window_respects_small_budgets_and_batch_headroom() {
    for size in [65536, 1 << 20, 4 << 20] {
        assert_eq!(bbr_window(size), sender_window(size, true));
    }
    assert_eq!(bbr_window(12 << 20), 6 << 20);
    assert_eq!(bbr_window(32 << 20) + (132 << 10), 8 << 20);
}

#[derive(Default)]
struct Replay {
    last_stall: Option<u64>,
    base: u64,
    bytes: VecDeque<u8>,
}
impl Replay {
    // At most one early rejoin per stuck offset, even across physical sockets.
    fn mark_stall(&mut self, ack: u64) -> bool {
        if ack != self.base || self.last_stall == Some(ack) {
            return false;
        }
        self.last_stall = Some(ack);
        true
    }
    fn end(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }
    #[cfg(test)]
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.append_batch(std::iter::once(data))
    }

    fn append_batch<'a>(&mut self, parts: impl Iterator<Item = &'a [u8]> + Clone) -> Result<()> {
        let size = parts
            .clone()
            .try_fold(0usize, |total, part| total.checked_add(part.len()))
            .ok_or("offset exhausted")?;
        self.end()
            .checked_add(size as u64)
            .ok_or("offset exhausted")?;
        // Reserve once before copying any part of the selected smux batch.
        let used = self.bytes.len();
        let needed = used.checked_add(size).ok_or("replay size exhausted")?;
        if needed > self.bytes.capacity() {
            // Avoid doubling multi-MiB queues for a single additional batch.
            // Keep normal geometric growth on the small-message path.
            if needed > 512 << 10 {
                let target = needed
                    .checked_next_multiple_of(512 << 10)
                    .ok_or("replay size exhausted")?;
                self.bytes.reserve_exact(target - used);
            } else {
                self.bytes.reserve(size);
            }
        }
        for part in parts {
            self.bytes.extend(part);
        }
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
    // Small records can fill a large replay window before credits arrive.
    // Re-arm trimming once per burst, even if no record reaches 16 KiB.
    fn observe_backlog(&self, last_bulk: &mut Option<Instant>) {
        if last_bulk.is_none() && self.bytes.capacity() > 16384 {
            *last_bulk = Some(Instant::now());
        }
    }

    fn trim_cold(&mut self) {
        if self.bytes.len() <= 4096 && self.bytes.capacity() > 16384 {
            self.bytes.shrink_to(4096);
        }
    }

    fn parts<'a>(
        &'a self,
        cursor: u64,
        ack: u64,
        chunk: usize,
        header: &'a mut [u8; HEADER],
    ) -> [&'a [u8]; 3] {
        header[..8].copy_from_slice(&cursor.to_be_bytes());
        header[8..].copy_from_slice(&ack.to_be_bytes());
        let pos = (cursor - self.base) as usize;
        // Split the last two records evenly when a smux header would
        // otherwise force a tiny trailing WebSocket write.
        let left = self.bytes.len() - pos;
        let size = if left > chunk && left - chunk < 1024 {
            left.div_ceil(2)
        } else {
            chunk.min(left)
        };
        let end = pos + size;
        let (a, b) = self.bytes.as_slices();
        let first = &a[pos.min(a.len())..end.min(a.len())];
        let second = &b[pos.saturating_sub(a.len())..end.saturating_sub(a.len())];
        [header, first, second]
    }

    #[cfg(test)]
    fn packet(&self, buf: &mut Vec<u8>, cursor: u64, ack: u64) {
        *buf = self
            .parts(cursor, ack, SEND_CHUNK, &mut [0; HEADER])
            .concat();
    }
}

struct State {
    path: Arc<TcpPath>,
    port: Port,
    rx: u64,
    tx: Replay,
    limit: usize,
}

async fn redial(
    app: &App,
    info: ws::Negotiated,
    route: &AtomicUsize,
    recovery_deadline: Instant,
    rx: u64,
) -> Result<Replacement> {
    let mut first = (route.load(Relaxed) + 1) % app.cfg.hubs.len();
    let mut opts = app.cfg.opts;
    opts.rejoin = info.ticket;
    opts.rejoin_offset = Some(rx);
    opts.version = Some(info.version);
    loop {
        // Publish the outcome before waking another queued handshake.
        let _permit = client::retry_permit(&app.resume_retry, || async {
            Ok(app.handshakes.acquire().await?)
        })
        .await?;
        // Share only the time still available after queueing and backoff.
        // Short rounds on a single plain WAN route let a recovered path
        // escape TCP SYN backoff. Preserve the full multi-route deadline.
        let dial = if app.cfg.hubs.len() == 1 && recovery_budget(app) == WAN_GRACE {
            app.cfg.dial.min(3)
        } else {
            app.cfg.dial
        };
        let deadline = recovery_deadline.min(Instant::now() + Duration::from_secs(dial));
        app.metrics.resume_attempts.fetch_add(1, Relaxed);
        let result = client::dial_with(
            app,
            "/tunnel/resume",
            app.halt.token(),
            first,
            opts,
            deadline,
        )
        .await;
        match result {
            Ok(((up, endpoints, _), index)) => {
                if !up.info.rejoining || up.info.ticket != info.ticket {
                    return Err("lost resume negotiation".into());
                }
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

// Keep driving the old socket while the candidate proves it can resume
// this exact ticket. Offsets must be exchanged *after* the old I/O stops.
struct MigrationSlots<'a> {
    expedited: bool,
    _all: tokio::sync::SemaphorePermit<'a>,
    _idle: Option<tokio::sync::SemaphorePermit<'a>>,
}

// State::run polls active() before migrate() on the same task. Every
// Pong/ACK that clears silence therefore also polls this guard. No extra
// timer or stored wakeup is needed. Only cancel waits before the upgrade.
async fn while_current<F: Future>(
    path: &TcpPath,
    repair_epoch: Option<u64>,
    wait: F,
) -> Option<F::Output> {
    let mut wait = pin!(wait);
    poll_fn(|cx| {
        if repair_epoch.is_some_and(|epoch| {
            !path.silent.load(std::sync::atomic::Ordering::Acquire)
                || path.silence_epoch.load(Relaxed) != epoch
        }) {
            return Poll::Ready(None);
        }
        wait.as_mut().poll(cx).map(Some)
    })
    .await
}

async fn migrate<'a>(
    app: &'a App,
    info: ws::Negotiated,
    route: Option<&AtomicUsize>,
    path: &TcpPath,
) -> (Replacement, MigrationSlots<'a>) {
    let Some(route) = route.filter(|_| {
        app.cfg.health
            && (app.cfg.hubs.len() > 1 || (app.cfg.wan_fast && app.cfg.opts.probe_payload))
            && matches!(app.cfg.credentials().security, Security::WsMux)
    }) else {
        return std::future::pending().await;
    };
    loop {
        path.migrate.notified().await;
        // Keep the intended destination with the signal. A preference
        // change cannot turn an ordinary migration into an unverified repair.
        let Some(MigrationRequest {
            prepared,
            target,
            idle,
            repair_epoch,
            timing,
        }) = path.migration.lock().unwrap().take()
        else {
            continue;
        };
        if (target == route.load(Relaxed)) != repair_epoch.is_some()
            || app.metrics.preferred.load(Relaxed) != target
        {
            continue;
        }
        if repair_epoch.is_some() {
            // Keep reading the original socket through the grace and queue.
            // The verification round already lets the original socket
            // recover. Do not add a second full wait after the handshake.
            let after = *path.repair_after.lock().unwrap();
            let started = Instant::now();
            let grace = guarded_grace(timing, after, started);
            if let Some(t) = timing {
                app.metrics.repair_verification_ms.fetch_add(
                    started.saturating_duration_since(t.started).as_millis() as u64,
                    Relaxed,
                );
            }
            if !grace.is_zero() {
                let current = while_current(path, repair_epoch, sleep(grace)).await;
                app.metrics
                    .repair_grace_ms
                    .fetch_add(started.elapsed().as_millis() as u64, Relaxed);
                if current.is_none() {
                    app.metrics.repair_cancelled.fetch_add(1, Relaxed);
                    continue;
                }
            }
        }
        // Never wait for the second challenge or hold its handshake
        // permit while queuing for the actual migration.
        let prepared = prepared.and_then(|pair| pair.take_ready(app));
        let seconds = app.cfg.dial.min(3);
        // A queued warm lane must not sit ahead of all occupied lanes.
        let acquire = async {
            let warm = if idle {
                Some(app.idle_migrations.acquire().await.ok()?)
            } else {
                None
            };
            let slots = MigrationSlots {
                expedited: timing.is_some_and(|t| t.expedited),
                _all: app.migrations.acquire().await.ok()?,
                _idle: warm,
            };
            Some((slots, app.handshakes.acquire().await.ok()?))
        };
        let budget = Duration::from_secs(seconds);
        let started = Instant::now();
        let permits = while_current(
            path,
            repair_epoch,
            within_deadline(started + budget, acquire),
        )
        .await;
        app.metrics
            .migration_queue_ms
            .fetch_add(started.elapsed().as_millis() as u64, Relaxed);
        let Some(permits) = permits else {
            app.metrics.repair_cancelled.fetch_add(1, Relaxed);
            continue;
        };
        let Ok(Some((slots, _permit))) = permits else {
            app.metrics.migration_queue_timeouts.fetch_add(1, Relaxed);
            continue;
        };
        if app.metrics.preferred.load(Relaxed) != target || app.in_maintenance() {
            continue;
        }
        if slots.expedited
            && !path
                .fast_repairs
                .lock()
                .unwrap()
                .reserve(TcpPath::clock_ms())
        {
            continue;
        }
        let mut opts = app.cfg.opts;
        opts.rejoin = info.ticket;
        opts.rejoin_offset = None;
        opts.version = Some(info.version);
        let mut stage = "tcp";
        let gate = client::UpgradeGate::for_repair(prepared);
        let started = Instant::now();
        let dial = client::dial_peer(
            app,
            "/tunnel/resume",
            scope(app.halt.token(), seconds),
            app.cfg.hubs[target],
            opts,
            &gate,
            &mut stage,
        );
        let result = within_deadline(started + budget, Box::pin(dial)).await;
        app.metrics
            .migration_dial_ms
            .fetch_add(started.elapsed().as_millis() as u64, Relaxed);
        let Ok(Ok((up, endpoints, _))) = result else {
            if started.elapsed() >= budget {
                app.metrics.migration_dial_timeouts.fetch_add(1, Relaxed);
            }
            continue;
        };
        if !up.info.rejoining || up.info.ticket != info.ticket {
            continue;
        }
        if let Ok(socket) = up.framed() {
            route.store(target, Relaxed);
            return ((socket, endpoints), slots);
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
        // Hold the migration slot until the replacement exchanges offsets.
        // A standby stalling after upgrade cannot take the whole pool at once.
        let mut migration: Option<MigrationSlots<'_>> = None;
        let grace = recovery_budget(app);
        let mut replacement = None;
        let mut deadline = None;
        loop {
            let early = socket.rejoin_offset;
            let (mut reader, mut writer) = socket.split();
            writer.pack_prefix();
            let due = deadline.unwrap_or_else(|| Instant::now() + grace);
            let mut incoming = None;
            let exchange = within_deadline(
                due,
                until_replaced(
                    sync_attachment(
                        self.port.stop.clone(),
                        &mut reader,
                        &mut writer,
                        self.rx,
                        early,
                        route.is_none(),
                    ),
                    replacements,
                    route.is_none(),
                    &mut incoming,
                    &self.port.recovering,
                    &mut deadline,
                    grace,
                ),
            )
            .await?;
            let expedited = migration.take().is_some_and(|slot| slot.expedited);
            if matches!(exchange, Some(Ok(None))) {
                // Explicit retirement applies to the whole logical session.
                return Ok(());
            }
            // A buffered offset can finish on the very first poll, before
            // until_replaced polls the registry channel.
            if route.is_none() && incoming.is_none() {
                incoming = replacements.try_recv().ok();
            }
            // A late offset from a superseded socket must not publish
            // readiness or reset the original recovery deadline.
            if let Some(Ok(Some(ack))) = exchange
                && incoming.is_none()
            {
                self.tx.accept(ack)?;
                if self.tx.bytes.is_empty() {
                    self.port.outbound.complete()?;
                }
                if let Some(pair) = replacement.take() {
                    self.path.replace(pair);
                    // An upgrade alone does not confirm the peer can resume.
                    if route.is_some() {
                        app.resume_retry.lock().unwrap().reset();
                    }
                }
                self.port.recovering.store(false, Relaxed);
                if route.is_none() {
                    app.carrier_changed.notify_waiters();
                }
                if let Some(end) = deadline.take() {
                    let elapsed =
                        grace.saturating_sub(end.saturating_duration_since(Instant::now()));
                    let ms = elapsed.as_millis() as u64;
                    app.metrics.last_resume_ms.store(ms, Relaxed);
                    app.metrics.max_resume_ms.fetch_max(ms, Relaxed);
                    app.metrics.resumed.fetch_add(1, Relaxed);
                }
                let mut stop = self.port.stop.clone();
                let recovering = self.port.recovering.clone();
                let path = self.path.clone();
                let drive = until_replaced(
                    self.active(app, &mut reader, &mut writer, expedited),
                    replacements,
                    route.is_none(),
                    &mut incoming,
                    &recovering,
                    &mut deadline,
                    grace,
                );
                let outcome = stop
                    .until(either(drive, migrate(app, info, route.as_deref(), &path)))
                    .await;
                if let Ok(Side::Second((next, slot))) = outcome {
                    migration = Some(slot);
                    incoming = Some(next);
                } else if let Ok(Side::First(Some(Ok(payload)))) = outcome {
                    deadline.get_or_insert_with(|| Instant::now() + grace);
                    self.port.recovering.store(true, Relaxed);
                    acknowledge_close(app.halt.token(), &mut writer, &payload).await;
                    if ws::close_code(&payload)? == Some(RETIRED) {
                        return Ok(());
                    }
                }
            }
            // The mux reader/writer may have dropped its pipe while
            // active() was being polled. Never redial a stopped owner.
            if self.port.stop.requested() {
                // Eviction can interrupt either the offset exchange or active
                // traffic. Ordinary shutdown may still have a FIN in flight.
                if self
                    .port
                    .terminal_close
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    // A busy writer refuses a second frame after a partial write.
                    let mut ctx = scope(app.halt.token(), 1);
                    if writer.close(RETIRED, "retired", &mut ctx).await.is_ok() {
                        // Dropping a socket with an unread probe may reset TCP
                        // before the peer reads RETIRED. Allow a close reply or
                        // EOF within the managed driver's 150 ms shutdown grace.
                        let _ = timeout(Duration::from_millis(100), async {
                            let mut buf = [0; 1024];
                            while let Ok(part) = reader.receive(&mut buf, &mut ctx).await {
                                if part.kind == Kind::Close {
                                    break;
                                }
                            }
                        })
                        .await;
                    }
                }
                return Ok(());
            }
            self.port.recovering.store(true, Relaxed);
            // An unconsumed replacement failed its offset exchange. Keep
            // these attempts on the same cooldown as failed dial rounds.
            if route.is_some() && replacement.is_some() {
                app.resume_retry.lock().unwrap().failed(Instant::now());
            }
            let due = *deadline.get_or_insert_with(|| Instant::now() + grace);
            self.path.replace(None);
            self.port.outbound.reset_tcp_hints();
            // Release the physical connection before waiting for a replacement.
            drop(reader);
            drop(writer);
            let wait = async {
                if let Some(new) = incoming {
                    Ok(new)
                } else if let Some(ref route) = route {
                    Box::pin(redial(app, info, route, due, self.rx)).await
                } else {
                    replacements
                        .recv()
                        .await
                        .ok_or_else(|| "registry closed".into())
                }
            };
            let Ok(result) = self.port.stop.until(within_deadline(due, wait)).await else {
                return Ok(());
            };
            let (mut next, endpoints) = result??;
            *self.path.congestion.lock().unwrap() = next.congestion.take();
            socket = next;
            replacement = Some(endpoints);
        }
    }
    async fn active(
        &mut self,
        app: &App,
        reader: &mut ws::Reader,
        writer: &mut ws::Writer,
        expedited: bool,
    ) -> Result<Vec<u8>> {
        let progress = Progress::new(self.tx.base, self.rx);
        let heartbeats = Heartbeats::default();
        let read = receive(
            app,
            reader,
            &mut self.port.inbound,
            &mut self.rx,
            &progress,
            &heartbeats,
            &self.path,
        );
        let confirmation = expedited.then(|| (self.tx.end(), TcpPath::clock_ms()));
        let write = send(
            app,
            writer,
            &mut self.port.outbound,
            &mut self.tx,
            self.limit,
            &progress,
            &heartbeats,
            &self.path,
            confirmation,
        );
        match either(pin!(read), pin!(write)).await {
            Side::First(r) => r,
            Side::Second(r) => match r? {},
        }
    }
}

// Offset exchange precedes every attachment. A peer cannot request bytes
// that were already discarded, nor acknowledge beyond the buffered tail.
#[cfg(test)]
async fn sync(stop: Stop, r: &mut ws::Reader, w: &mut ws::Writer, rx: u64) -> Result<Option<u64>> {
    sync_attachment(stop, r, w, rx, None, false).await
}

// Only the TLS client can supply its position in the upgrade. The server
// still sends its position after admission. Legacy peers exchange both frames.
async fn sync_attachment(
    stop: Stop,
    r: &mut ws::Reader,
    w: &mut ws::Writer,
    rx: u64,
    early: Option<u64>,
    server: bool,
) -> Result<Option<u64>> {
    let mut ctx = scope(stop.clone(), 5);
    if server || early.is_none() {
        w.send(Kind::Binary, true, &rx.to_be_bytes(), &mut ctx)
            .await?;
    }
    if server {
        if let Some(ack) = early {
            return Ok(Some(ack));
        }
    } else if early.is_some_and(|sent| sent != rx) {
        return Err("stale rejoin position".into());
    }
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
            Kind::Close => {
                let payload = &part[..chunk.len];
                let retired = ws::close_code(payload)? == Some(RETIRED);
                acknowledge_close(stop, w, payload).await;
                // Only explicit retirement ends the logical session.
                if retired {
                    return Ok(None);
                }
                return Err("carrier closed during sync".into());
            }
            Kind::Binary if n + chunk.len <= 8 => {}
            _ => return Err("bad resume header".into()),
        }
        buf[n..n + chunk.len].copy_from_slice(&part[..chunk.len]);
        n += chunk.len;
        if chunk.message_end {
            if n != buf.len() {
                return Err("short resume header".into());
            }
            return Ok(Some(u64::from_be_bytes(buf[..n].try_into()?)));
        }
    }
}

// Both halves are polled by one task, reader first (State::active).
// The reader is the only publisher. Atomics allow the enclosing task to
// move between workers, without taking a watch lock on every record.
struct Progress {
    ack: AtomicU64,
    received: AtomicU64,
    // Only the position sent during attachment is known to the peer
    // before the writer runs. The reader can already have committed data.
    initial_rx: u64,
}

impl Progress {
    fn new(ack: u64, rx: u64) -> Self {
        Self {
            ack: AtomicU64::new(ack),
            received: AtomicU64::new(rx),
            initial_rx: rx,
        }
    }

    // Credit for the reverse direction is independent of local delivery.
    fn publish_ack(&self, ack: u64) -> Result<bool> {
        let previous = self.ack.load(Relaxed);
        if ack < previous {
            return Err("invalid record offset".into());
        }
        if ack != previous {
            self.ack.store(ack, Relaxed);
        }
        Ok(ack != previous)
    }

    fn needs_write(&self, ack: u64, reported: u64) -> bool {
        self.ack.load(Relaxed) != ack || self.received.load(Relaxed) - reported >= CREDIT_STEP
    }
}

#[derive(Default)]
struct PendingHeartbeats {
    ping: Option<u32>,
    pong: Option<Vec<u8>>,
    pulse: bool,
}

#[derive(Default)]
struct Heartbeats {
    // Published by this socket's writer. A Ping queued behind bulk data
    // on a slow link cannot use the short between-request deadline.
    sent: std::sync::atomic::AtomicU64,
    pending: Mutex<PendingHeartbeats>,
    // Let the data writer skip the lock when no control frames are pending.
    ready: AtomicBool,
    wake: Notify,
}

impl Heartbeats {
    fn request(&self, update: impl FnOnce(&mut PendingHeartbeats)) {
        let mut pending = self.pending.lock().unwrap();
        update(&mut pending);
        self.ready.store(true, Relaxed);
        drop(pending);
        self.wake.notify_one();
    }

    fn reply_to(&self, data: &[u8]) {
        // RFC 6455 permits replying to the latest pending Ping.
        self.request(|pending| {
            let pong = pending.pong.get_or_insert_with(Vec::new);
            pong.clear();
            pong.extend_from_slice(data);
        });
    }

    fn take(&self) -> PendingHeartbeats {
        if !self.ready.load(Relaxed) {
            return PendingHeartbeats::default();
        }
        let mut pending = self.pending.lock().unwrap();
        self.ready.store(false, Relaxed);
        std::mem::take(&mut *pending)
    }
}

// Keep room for an interleaved control frame, even after a maximum-size
// fragment. Grow once per burst, then recycle full buffers via Inbound.
fn reserve_fragment(buf: &mut Box<[u8]>, used: usize) {
    if buf.len() - used < CONTROL_ROOM {
        let mut full = vec![0; CHUNK + HEADER + CONTROL_ROOM].into_boxed_slice();
        full[..used].copy_from_slice(&buf[..used]);
        *buf = full;
    }
}

// Two probe intervals with only small records indicate an idle carrier.
// A probe can arrive in the middle of a frame, so wait until the entire
// record has been committed before releasing its replacement buffer.
#[derive(Default)]
struct RecordIdle {
    probes: u8,
}

impl RecordIdle {
    fn probe(&mut self) {
        self.probes = self.probes.saturating_add(1);
    }

    fn completed(&mut self, buf: &mut Box<[u8]>, len: usize) {
        if len > INITIAL_RECORD {
            self.probes = 0;
        } else if self.probes >= 2 && buf.len() > INITIAL_RECORD + CONTROL_ROOM {
            *buf = vec![0; INITIAL_RECORD + CONTROL_ROOM].into_boxed_slice();
            self.probes = 0;
        }
    }
}

// Incoming bytes alone cannot prove that the peer receives our replies.
// Keep one deadline across records. Only a Pong or new cumulative credit
// can postpone it. Idle carriers retain the normal one-second interval.
const ACTIVE_PROBE: Duration = Duration::from_millis(90);
// A scroll or range request can arrive just after the previous payload
// was acknowledged. A failed downlink hides that next request entirely.
const BURST_GAP: Duration = Duration::from_millis(160);
// Do not jump straight from a burst to a full second of silence.
const SETTLE_GAP: Duration = Duration::from_millis(350);
const SETTLE_WINDOW: Duration = Duration::from_secs(2);
const OPEN_GRACE: Duration = Duration::from_secs(6);
const BURST_WINDOW: Duration = Duration::from_secs(2);
const ACTIVE_WAIT: Duration = Duration::from_millis(140);
const PONG_WAIT: Duration = Duration::from_millis(500);

// Include time queued behind application data, which also delays the
// next Pong. Preserve the observed budget across ACKs, but never across
// physical sockets. Decay spikes as quicker Pongs arrive.
#[derive(Default)]
struct PongBudget(Duration);

fn repair_grace(timing: Option<RepairTiming>) -> Duration {
    let Some(t) = timing else {
        return Duration::from_millis(750);
    };
    remaining_grace(t.expedited, t.started.elapsed())
}

// An early probe must not shorten the original Pong window or count
// the overlap as post-timeout grace. Even a much faster replacement
// route must give the existing carrier time to deliver a late Pong.
fn guarded_grace(timing: Option<RepairTiming>, after: Option<Instant>, now: Instant) -> Duration {
    let Some(after) = after else {
        return repair_grace(timing);
    };
    let start = timing.map_or(now, |t| t.started).max(after);
    start.saturating_duration_since(now)
        + remaining_grace(
            timing.is_some_and(|t| t.expedited),
            now.saturating_duration_since(start),
        )
}

#[test]
fn speculative_probe_keeps_the_original_repair_floor() {
    let ms = Duration::from_millis;
    let started = Instant::now();
    let after = Some(started + ms(200));
    let timing = Some(RepairTiming {
        started,
        expedited: true,
    });
    assert_eq!(guarded_grace(timing, after, started + ms(50)), ms(245));
    assert_eq!(guarded_grace(timing, after, started + ms(240)), ms(55));
    assert_eq!(
        guarded_grace(timing, after, started + ms(310)),
        Duration::ZERO
    );
    assert_eq!(guarded_grace(None, after, started + ms(50)), ms(900));
}

fn remaining_grace(expedited: bool, verified_for: Duration) -> Duration {
    if expedited {
        return Duration::from_millis(95).saturating_sub(verified_for);
    }
    // Count at most 500 ms of verified silence toward the normal grace.
    // Always give a slow but healthy path time after the probe completes.
    Duration::from_millis(750)
        .saturating_sub(verified_for)
        .max(Duration::from_millis(250))
}

#[test]
fn normal_repair_credits_only_bounded_verified_silence() {
    let ms = Duration::from_millis;
    assert_eq!(repair_grace(None), ms(750));
    assert_eq!(remaining_grace(false, ms(180)), ms(570));
    assert_eq!(remaining_grace(false, ms(800)), ms(250));
    assert_eq!(remaining_grace(true, ms(15)), ms(80));
    assert_eq!(remaining_grace(true, ms(105)), Duration::ZERO);
}

impl PongBudget {
    fn observe(&mut self, elapsed: Duration) {
        self.0 = elapsed.saturating_mul(2).min(PONG_WAIT).max(self.0 * 3 / 4);
    }

    // The user starts the next gap after receiving the reply. Our
    // clock starts earlier, on receipt of the request. Allow up to two
    // round trips for the reply and in-flight frames at the boundary.
    fn burst_window(&self, tcp_us: u32) -> Duration {
        let allowance = Duration::from_micros(2 * u64::from(tcp_us)).max(self.0);
        BURST_WINDOW + allowance.min(2 * BURST_GAP)
    }

    // Two RTTs are enough to start *verification* on a stable WAN
    // socket. Queued Pongs and the local scheduling floor still win.
    fn verify_in(&self, tcp_us: u32) -> Duration {
        Duration::from_micros(2 * u64::from(tcp_us))
            .max(self.0)
            .clamp(ACTIVE_WAIT, PONG_WAIT)
    }

    fn verification_overlap(&self, wait: Duration, tcp_us: u32, settling: bool) -> Duration {
        let overlap = wait.saturating_sub(self.verify_in(tcp_us));
        if settling {
            // The spare expires after 1 s. Leave the normal 750 ms grace
            // plus 50 ms for scheduling when a fast probe does not qualify.
            overlap.min(Duration::from_millis(200))
        } else {
            overlap
        }
    }

    // A new socket can lack both a kernel sample and any completed Pong.
    // Give inter-request checks and a replacement carrying replay data
    // extra time until the first RTT on this socket is known.
    fn initial_wait(&self, tcp_us: u32) -> Duration {
        if tcp_us == 0 && self.0.is_zero() {
            Duration::from_millis(220)
        } else {
            self.wait(tcp_us)
        }
    }

    fn wait(&self, tcp_us: u32) -> Duration {
        Duration::from_micros(4 * u64::from(tcp_us))
            .max(self.0)
            .clamp(ACTIVE_WAIT, PONG_WAIT)
    }
}

#[test]
fn settling_overlap_leaves_time_for_normal_grace_before_spare_expiry() {
    let ms = Duration::from_millis;
    let mut budget = PongBudget::default();
    budget.observe(ms(100));
    let overlap = budget.verification_overlap(PONG_WAIT, 0, true);
    assert_eq!(overlap, ms(200));
    assert_eq!(overlap + remaining_grace(false, Duration::ZERO), ms(950));
    assert_eq!(
        budget.verification_overlap(PONG_WAIT, 125_000, false),
        ms(250)
    );
    budget.observe(ms(210));
    assert_eq!(budget.verification_overlap(PONG_WAIT, 0, true), ms(80));
    budget.observe(ms(300));
    assert_eq!(
        budget.verification_overlap(PONG_WAIT, 0, true),
        Duration::ZERO
    );
}

#[test]
fn active_ping_budget_tracks_slow_pongs_without_permanent_penalty() {
    let mut budget = PongBudget::default();
    assert_eq!(budget.wait(0), ACTIVE_WAIT);
    assert_eq!(budget.initial_wait(0), Duration::from_millis(220));
    assert_eq!(budget.initial_wait(10000), ACTIVE_WAIT);
    assert_eq!(budget.verify_in(0), ACTIVE_WAIT);
    assert_eq!(budget.verify_in(100000), Duration::from_millis(200));
    budget.observe(Duration::from_millis(175));
    assert_eq!(budget.wait(0), Duration::from_millis(350));
    assert_eq!(budget.wait(100000), Duration::from_millis(400));
    assert_eq!(budget.verify_in(100000), Duration::from_millis(350));
    budget.observe(Duration::from_secs(8));
    assert_eq!(budget.wait(0), PONG_WAIT);
    for _ in 0..5 {
        budget.observe(Duration::from_millis(10));
    }
    assert_eq!(budget.wait(0), ACTIVE_WAIT);
    assert_eq!(budget.initial_wait(0), ACTIVE_WAIT);
}

struct UplinkProbe {
    due: Instant,
    idle_due: Instant,
    active: bool,
    burst_due: bool,
    settling: bool,
    settle_until: Instant,
    single: bool,
    recent_until: Instant,
}

impl UplinkProbe {
    fn new(now: Instant, single: bool) -> Self {
        Self {
            due: now + Duration::from_secs(1),
            idle_due: now + Duration::from_secs(1),
            active: false,
            burst_due: false,
            settling: false,
            settle_until: now,
            single,
            recent_until: now,
        }
    }

    fn monitoring(&self) -> bool {
        // A check scheduled inside the window may fire just after it.
        // Keep its active wait, but never renew the window on a Pong.
        self.active || self.burst_due || self.settling
    }

    // The short timer covers gaps between requests. A bulk response
    // awaiting credit is still in flight. Restore the ordinary deadline
    // relative to the last progress, once, without postponing active checks.
    fn defer_bulk(&mut self, now: Instant, sent: u64, ack: u64) -> bool {
        if self.active || !self.monitoring() || sent.saturating_sub(ack) < CREDIT_STEP / 2 {
            return false;
        }
        self.recent_until = now;
        self.settle_until = now;
        self.due = self.idle_due;
        self.burst_due = false;
        self.settling = false;
        true
    }

    // A user can still be reading the previous response when the
    // two-second transition ends. Only extend an existing transition,
    // one second at a time. Keep the cutoff anchored to real payload.
    fn extend_for_stream(&mut self, now: Instant, open: impl FnOnce() -> bool) {
        if !self.settling || self.active || self.settle_until > now + SETTLE_GAP * 2 {
            return;
        }
        let cap = self.recent_until + SETTLE_WINDOW + OPEN_GRACE;
        let next = (now + Duration::from_secs(1)).min(cap);
        if self.settle_until < next && open() {
            self.settle_until = next;
        }
    }

    fn reset_deadline(&mut self, now: Instant) {
        self.active = false;
        self.idle_due = now + Duration::from_secs(1);
        self.burst_due = now < self.recent_until;
        self.settling = !self.burst_due && now < self.settle_until;
        self.due = now
            + if self.burst_due {
                BURST_GAP
            } else if self.settling {
                SETTLE_GAP
            } else {
                Duration::from_secs(1)
            };
    }

    // A Pong only proves delivery up to the Ping. Keep the next check
    // scheduled for traffic received while that Ping was in flight.
    fn replied(&mut self, now: Instant) {
        if !self.active {
            // reset_deadline at Ping issuance already scheduled the next
            // check. Count the RTT once and never send catch-up Pings.
            let scheduled = self.settling.then_some(self.due);
            self.reset_deadline(now);
            if self.settling
                && let Some(next) = scheduled
            {
                self.due = next.max(now + BURST_GAP);
            }
        }
    }

    fn record(&mut self, now: Instant, advanced: bool, payload: usize, burst: Option<Duration>) {
        if advanced {
            self.reset_deadline(now);
        }
        // Exclude small mux controls such as keepalive NOPs.
        if payload >= 128 {
            if let Some(window) = burst {
                self.recent_until = now + window;
                if self.single {
                    self.settle_until = self.recent_until + SETTLE_WINDOW;
                }
            }
            self.active = true;
            self.due = self.due.min(now + ACTIVE_PROBE);
        }
    }
}

#[derive(Default)]
struct PingId(u32);

impl PingId {
    fn issue(&mut self, numbered: bool) -> u32 {
        if !numbered {
            return 0;
        }
        self.0 = self.0.wrapping_add(1).max(1);
        self.0
    }

    fn matches(&self, data: &[u8]) -> bool {
        self.0 != 0 && data == self.0.to_be_bytes()
    }
}

#[test]
fn old_pong_does_not_confirm_another_ping_or_postpone_new_payload() {
    let now = Instant::now();
    let mut ids = PingId::default();
    let first = ids.issue(true).to_be_bytes();
    let second = ids.issue(true).to_be_bytes();
    assert!(!ids.matches(&first));
    assert!(!ids.matches(&[]));
    assert!(ids.matches(&second));
    assert_eq!(PingId(u32::MAX).issue(true), 1);
    let mut probe = UplinkProbe::new(now, false);
    probe.record(
        now + Duration::from_millis(10),
        false,
        2048,
        Some(BURST_WINDOW),
    );
    probe.replied(now + Duration::from_millis(180));
    assert!(probe.active);
    assert_eq!(probe.due, now + Duration::from_millis(10) + ACTIVE_PROBE);
    let mut idle = UplinkProbe::new(now, false);
    idle.replied(now + Duration::from_millis(350));
    assert_eq!(idle.due, now + Duration::from_millis(1350));
}

#[test]
fn reverse_traffic_cannot_starve_uplink_checks() {
    let now = Instant::now();
    let mut probe = UplinkProbe::new(now, false);
    probe.record(now, false, 8, Some(BURST_WINDOW));
    assert_eq!(probe.due, now + Duration::from_secs(1));
    for n in 0..10 {
        probe.record(
            now + Duration::from_millis(n * 80),
            false,
            2048,
            Some(BURST_WINDOW),
        );
        assert_eq!(probe.due, now + ACTIVE_PROBE);
    }
    probe.record(
        now + Duration::from_millis(800),
        true,
        0,
        Some(BURST_WINDOW),
    );
    assert_eq!(probe.due, now + Duration::from_millis(800) + BURST_GAP);
}

#[test]
fn pending_bulk_restores_only_the_original_idle_deadline() {
    let now = Instant::now();
    let mut p = UplinkProbe::new(now, false);
    p.record(now, false, 2048, Some(BURST_WINDOW));
    assert!(!p.defer_bulk(p.due, CREDIT_STEP, 0));
    let ack = now + Duration::from_millis(100);
    p.record(ack, true, 0, Some(BURST_WINDOW));
    assert!(p.defer_bulk(p.due, CREDIT_STEP, 0));
    assert_eq!(p.due, ack + Duration::from_secs(1));
    assert!(!p.defer_bulk(p.due, CREDIT_STEP, 0));
    p.record(ack + BURST_GAP, false, 2048, Some(BURST_WINDOW));
    assert_eq!(p.due, ack + BURST_GAP + ACTIVE_PROBE);
}

#[test]
fn reply_allowance_is_bounded_and_only_payload_can_renew_it() {
    let ms = Duration::from_millis;
    let mut budget = PongBudget::default();
    assert_eq!(budget.burst_window(0), BURST_WINDOW);
    assert_eq!(budget.burst_window(100_000), BURST_WINDOW + ms(200));
    budget.observe(ms(110));
    assert_eq!(budget.burst_window(0), BURST_WINDOW + ms(220));
    assert_eq!(budget.burst_window(u32::MAX), BURST_WINDOW + ms(320));
    let start = Instant::now();
    let mut p = UplinkProbe::new(start, false);
    p.record(start, false, 2048, Some(budget.burst_window(0)));
    let late = start + BURST_WINDOW + ms(100);
    p.record(late, true, 12, Some(budget.burst_window(u32::MAX)));
    assert_eq!(p.due, late + BURST_GAP);
    assert!(p.monitoring());
    let replied = p.due + ms(100);
    p.replied(replied);
    assert!(!p.monitoring());
    assert_eq!(p.due, replied + Duration::from_secs(1));
}

#[test]
fn single_hub_steps_back_to_idle_without_renewing_on_controls() {
    let start = Instant::now();
    let mut p = UplinkProbe::new(start, true);
    let end = start + BURST_WINDOW;
    p.record(start, false, 2048, Some(BURST_WINDOW));
    p.record(end, true, 0, Some(BURST_WINDOW));
    assert!(p.monitoring() && p.settling);
    assert_eq!(p.due, end + SETTLE_GAP);
    let issued = p.due;
    p.reset_deadline(issued);
    p.replied(issued);
    assert_eq!(p.due, end + 2 * SETTLE_GAP);
    let idle = end + SETTLE_WINDOW;
    p.record(idle, true, 8, Some(BURST_WINDOW));
    assert!(!p.monitoring());
    assert_eq!(p.due, idle + Duration::from_secs(1));
    p.record(idle, false, 2048, Some(BURST_WINDOW));
    assert_eq!(p.due, idle + ACTIVE_PROBE);
}

#[test]
fn settling_cadence_counts_pong_time_without_catch_up_or_shortening_bulk_idle() {
    let ms = Duration::from_millis;
    let start = Instant::now();
    let issued = start + BURST_WINDOW;
    for (latency, interval) in [(100, 350), (190, 350), (320, 480)] {
        let mut p = UplinkProbe::new(start, true);
        p.record(start, false, 2048, Some(BURST_WINDOW));
        p.reset_deadline(issued);
        let reply = issued + ms(latency);
        p.replied(reply);
        assert_eq!(p.due, issued + ms(interval));
        assert!(p.defer_bulk(p.due, CREDIT_STEP, 0));
        assert_eq!(p.due, reply + Duration::from_secs(1));
    }
}

#[test]
fn open_stream_checks_have_a_hard_payload_cutoff_and_stop_on_close() {
    let start = Instant::now();
    let end = start + BURST_WINDOW + SETTLE_WINDOW;
    for close in [end, end + Duration::from_secs(2), end + OPEN_GRACE] {
        let mut p = UplinkProbe::new(start, true);
        p.record(start, false, 2048, Some(BURST_WINDOW));
        p.reset_deadline(start + BURST_WINDOW);
        while p.settling {
            let issued = p.due;
            p.extend_for_stream(issued, || issued < close && close != end);
            p.reset_deadline(issued);
            p.replied(issued + Duration::from_millis(100));
            assert!(p.settle_until <= end + OPEN_GRACE);
        }
        assert!(p.settle_until >= close);
        assert!(p.settle_until <= close + Duration::from_secs(1));
        if close == end {
            assert_eq!(p.settle_until, end);
        }
        p.extend_for_stream(p.due, || panic!("idle path checked for streams"));
        assert!(!p.monitoring());
    }
}

#[test]
fn settling_still_defers_queued_bulk_and_ignores_unmonitored_controls() {
    let start = Instant::now();
    let mut p = UplinkProbe::new(start, true);
    p.record(start, false, 2048, None);
    p.reset_deadline(start);
    assert!(!p.monitoring());
    p.record(start, false, 2048, Some(BURST_WINDOW));
    let ack = start + BURST_WINDOW;
    p.record(ack, true, 0, Some(BURST_WINDOW));
    assert!(p.defer_bulk(p.due, CREDIT_STEP, 0));
    assert_eq!(p.due, ack + Duration::from_secs(1));
    assert!(!p.monitoring());
    p.replied(p.due);
    assert!(!p.monitoring());
}

#[test]
fn last_burst_check_covers_a_failure_just_before_expiry() {
    let start = Instant::now();
    let end = start + BURST_WINDOW;
    for remaining in [1, 50, 159, 160] {
        let mut p = UplinkProbe::new(start, false);
        p.record(start, false, 2048, Some(BURST_WINDOW));
        let last = end - Duration::from_millis(remaining);
        p.reset_deadline(last);
        assert_eq!(p.due, last + BURST_GAP);
        assert!(p.monitoring());
        let issued = p.due;
        p.reset_deadline(issued);
        let reply = issued + Duration::from_millis(20);
        p.replied(reply);
        assert!(!p.monitoring());
        assert_eq!(p.due, reply + Duration::from_secs(1));
    }
}

#[test]
fn last_burst_check_still_defers_queued_bulk() {
    let start = Instant::now();
    let mut p = UplinkProbe::new(start, false);
    p.record(start, false, 2048, Some(BURST_WINDOW));
    let ack = start + BURST_WINDOW - Duration::from_millis(50);
    p.record(ack, true, 0, Some(BURST_WINDOW));
    assert!(p.defer_bulk(p.due, CREDIT_STEP, 0));
    assert_eq!(p.due, ack + Duration::from_secs(1));
    assert!(!p.defer_bulk(p.due, CREDIT_STEP, 0));
    assert!(!p.monitoring());
}

#[test]
fn burst_checks_end_without_fresh_payload() {
    let now = Instant::now();
    let mut p = UplinkProbe::new(now, false);
    p.record(now, false, 2048, None);
    p.reset_deadline(now);
    assert_eq!(p.due, now + Duration::from_secs(1));
    p.record(now, false, 127, Some(BURST_WINDOW));
    assert!(!p.monitoring());
    p.record(now, false, 2048, Some(BURST_WINDOW));
    let issued = p.due;
    p.reset_deadline(issued);
    let reply = issued + Duration::from_millis(20);
    p.replied(reply);
    assert_eq!(p.due, reply + BURST_GAP);
    assert!(p.monitoring());
    assert!(!p.defer_bulk(p.due, 2048, 0));
    assert!(!p.defer_bulk(p.due, CREDIT_STEP, CREDIT_STEP));
    p.record(reply, true, 12, Some(BURST_WINDOW));
    assert_eq!(p.due, reply + BURST_GAP);
    let end = now + BURST_WINDOW;
    p.replied(end);
    assert!(!p.monitoring());
    assert_eq!(p.due, end + Duration::from_secs(1));
    p.record(end, true, 128, Some(BURST_WINDOW));
    assert_eq!(p.due, end + ACTIVE_PROBE);
    assert!(p.monitoring());
}

// Include the time spent waiting for the carrier writer to flush the Ping.
// This is a local round-trip observation, not a TCP RTT estimate.
fn confirm_probe(
    deadline: &mut Option<Instant>,
    path: &TcpPath,
    app: &App,
    monitored: bool,
    wait: Duration,
) {
    if let Some(end) = deadline.take() {
        path.silent.store(false, Relaxed);
        if monitored {
            app.metrics.note_delay("probe", (end - wait).elapsed());
        }
    }
}

fn bulk_read_watch(enabled: bool, received: u64, record_bytes: usize) -> bool {
    enabled && received >= 512 << 10 && record_bytes >= 8192
}

#[test]
fn tls_bulk_read_watch_needs_fresh_data_on_each_attachment() {
    assert!(bulk_read_watch(true, 512 << 10, 8192));
    assert!(!bulk_read_watch(false, 512 << 10, 8192));
    assert!(!bulk_read_watch(true, 8192, 8192));
    assert!(!bulk_read_watch(true, 512 << 10, 0));
}

async fn receive(
    app: &App,
    reader: &mut ws::Reader,
    output: &mut Inbound,
    rx: &mut u64,
    progress: &Progress,
    heartbeats: &Heartbeats,
    path: &TcpPath,
) -> Result<Vec<u8>> {
    let plain_wan = app.cfg.wan_fast && matches!(app.cfg.credentials().security, Security::WsMux);
    let tls_watch = app.cfg.wan_fast && app.cfg.adaptive_pacing && !plain_wan;
    let mut bulk_record = false;
    let check_path =
        plain_wan && app.cfg.health && (app.cfg.hubs.len() > 1 || app.cfg.opts.probe_payload);
    // With health off, the server still ranks carriers for new streams.
    // A client Ping proves only the client-to-server direction.
    let server_check =
        plain_wan && app.cfg.role == "server" && !check_path && app.cfg.adaptive_scheduler;
    let numbered = server_check || check_path;
    let mut server_due = server_check.then(|| Instant::now() + PROBE_AFTER);
    let burst = app.cfg.opts.probe_payload;
    let single_burst = burst && app.cfg.hubs.len() == 1;
    let mut uplink = check_path.then(|| UplinkProbe::new(Instant::now(), single_burst));
    let mut buf = vec![0; INITIAL_RECORD + CONTROL_ROOM].into_boxed_slice();
    let mut idle = RecordIdle::default();
    let mut pong_due = None;
    let mut pong_wait = PONG_WAIT;
    let mut verify_early = Duration::ZERO;
    let replacement = check_path && app.cfg.hubs.len() == 1 && path.socket.lock().unwrap().1 != 0;
    let mut pong_budget = PongBudget::default();
    let mut ping_id = PingId::default();
    loop {
        let mut n = 0;
        let mut ctx = scope(app.halt.token(), app.cfg.resume_read_timeout);
        loop {
            let part = if n == 0 || check_path || bulk_record {
                // Keep polling the same read after probing. Dropping a partial
                // WebSocket header here would desynchronize the stream.
                let mut read = pin!(reader.receive(&mut buf[n..], &mut ctx));
                // A Ping from the peer proves only the downlink. Keep the
                // original Pong deadline across unrelated inbound frames.
                loop {
                    if !server_check && path.silent.load(Relaxed) {
                        break read.await?;
                    }
                    let due = if n > 0 {
                        // A Pong cannot interrupt a WebSocket frame. Allow
                        // progress on a slow frame, but probe if it freezes.
                        let gap =
                            Instant::now() + if tls_watch { PROBE_AFTER } else { ACTIVE_PROBE };
                        pong_due.map_or(gap, |end: Instant| end.max(gap))
                    } else if let Some(next) = server_due {
                        pong_due.unwrap_or(next)
                    } else {
                        pong_due.map(|end| end - verify_early).unwrap_or_else(|| {
                            uplink
                                .as_ref()
                                .map_or_else(|| Instant::now() + PROBE_AFTER, |p| p.due)
                        })
                    };
                    // A ready read wins Tokio's timeout even after expiry.
                    // Enforce the deadline on a continuously readable socket.
                    if (!numbered || Instant::now() < due)
                        && let Ok(result) = tokio::time::timeout_at(due, &mut read).await
                    {
                        break result?;
                    }
                    if server_check && pong_due.is_some() {
                        // Scheduling hint only. Keep existing streams alive
                        // and retry on the ordinary idle interval. A late
                        // matching Pong still clears the hint before retry.
                        path.silent.store(true, Relaxed);
                        pong_due = None;
                        continue;
                    }
                    if let Some(end) = pong_due {
                        *path.repair_after.lock().unwrap() =
                            (!verify_early.is_zero()).then_some(end);
                        path.silence_epoch.fetch_add(1, Relaxed);
                        path.silent
                            .store(true, std::sync::atomic::Ordering::Release);
                        if check_path {
                            app.probe_now.notify_one();
                        }
                        break read.await?;
                    }
                    let now = Instant::now();
                    if n == 0
                        && uplink.as_mut().is_some_and(|p| {
                            p.defer_bulk(
                                now,
                                heartbeats.sent.load(Relaxed),
                                progress.ack.load(Relaxed),
                            )
                        })
                    {
                        continue;
                    }
                    let recent = uplink.as_ref().is_some_and(UplinkProbe::monitoring);
                    // Extra burst checks do not count as one-second idle ticks.
                    if !recent {
                        idle.probe();
                    }
                    let id = ping_id.issue(numbered);
                    heartbeats.request(|pending| pending.ping = Some(id));
                    if !plain_wan {
                        // A one-way outage can strand a partial TLS record
                        // before enough unacknowledged data reaches the sender
                        // watchdog. Keep polling the same read after the Ping.
                        if bulk_record
                            && path
                                .session
                                .get()
                                .and_then(Weak::upgrade)
                                .is_some_and(|s| s.status().active > 0)
                        {
                            break timeout(PROBE_AFTER, &mut read)
                                .await
                                .map_err(|_| "active TLS carrier stopped receiving")??;
                        }
                        break read.await?;
                    }
                    verify_early = Duration::ZERO;
                    pong_wait = if check_path && app.cfg.opts.probe_payload && (n > 0 || recent) {
                        let tcp_us = path.rtt_us.load(Relaxed);
                        // After a burst, overlap verification only. Preserve the
                        // idle Pong deadline and the full migration grace.
                        let settling = uplink.as_ref().is_some_and(|p| p.settling && !p.active);
                        let wait = if settling {
                            PONG_WAIT
                        } else if replacement
                            || (n == 0
                                && app.cfg.hubs.len() == 1
                                && uplink.as_ref().is_some_and(|p| !p.active))
                        {
                            pong_budget.initial_wait(tcp_us)
                        } else {
                            pong_budget.wait(tcp_us)
                        };
                        if n == 0
                            && app.cfg.hubs.len() == 1
                            && ((40_000..=140_000).contains(&tcp_us)
                                || (settling && tcp_us == 0 && !pong_budget.0.is_zero()))
                            && !path.send_congested.load(Relaxed)
                            && heartbeats
                                .sent
                                .load(Relaxed)
                                .saturating_sub(progress.ack.load(Relaxed))
                                < CREDIT_STEP / 2
                        {
                            verify_early = pong_budget.verification_overlap(wait, tcp_us, settling);
                        }
                        wait
                    } else {
                        PONG_WAIT
                    };
                    let issued = Instant::now();
                    if server_check {
                        server_due = Some(issued + PROBE_AFTER);
                    }
                    if let Some(probe) = &mut uplink {
                        probe.extend_for_stream(issued, || {
                            path.session
                                .get()
                                .and_then(Weak::upgrade)
                                .is_some_and(|s| s.status().active > 0)
                        });
                        probe.reset_deadline(issued);
                    }
                    pong_due = Some(issued + pong_wait);
                }
            } else {
                reader.receive(&mut buf[n..], &mut ctx).await?
            };
            let matched = part.kind == Kind::Pong && ping_id.matches(&buf[n..n + part.len]);
            if server_check && matched && (pong_due.is_some() || path.silent.load(Relaxed)) {
                path.silent.store(false, Relaxed);
                server_due = Some(Instant::now() + PROBE_AFTER);
            }
            if let Some(end) = pong_due
                && (!numbered || matched)
            {
                if check_path {
                    pong_budget.observe((end - pong_wait).elapsed());
                    if let Some(probe) = &mut uplink {
                        probe.replied(Instant::now());
                    }
                }
                confirm_probe(&mut pong_due, path, app, check_path, pong_wait);
            }
            if matches!(part.kind, Kind::Ping | Kind::Pong) {
                bulk_record = false;
            }
            match part.kind {
                Kind::Ping => {
                    heartbeats.reply_to(&buf[n..n + part.len]);
                    continue;
                }
                Kind::Pong => {
                    if n == 0 {
                        ctx = scope(app.halt.token(), app.cfg.resume_read_timeout);
                    }
                    continue;
                }
                Kind::Close => return Ok(buf[n..n + part.len].to_vec()),
                Kind::Binary => {}
                _ => return Err("carrier closed".into()),
            }
            // A record can span many TLS reads on a low-bandwidth link.
            // Empty fragments and interleaved controls are not data progress.
            if part.len != 0 && !part.message_end {
                ctx = scope(app.halt.token(), app.cfg.resume_read_timeout);
            }
            n += part.len;
            if n > CHUNK + HEADER {
                return Err("oversize record".into());
            }
            if part.message_end {
                break;
            }
            reserve_fragment(&mut buf, n);
        }
        if n < HEADER {
            return Err("short record".into());
        }
        let offset = u64::from_be_bytes(buf[..8].try_into()?);
        let ack = u64::from_be_bytes(buf[8..16].try_into()?);
        if offset != *rx {
            return Err("invalid record offset".into());
        }
        // A cumulative ACK advance also demonstrates a working uplink.
        let advanced = progress.publish_ack(ack)?;
        if numbered || pong_due.is_some() {
            if server_check && advanced {
                path.silent.store(false, Relaxed);
                server_due = Some(Instant::now() + PROBE_AFTER);
            }
            if let Some(probe) = &mut uplink {
                probe.record(
                    Instant::now(),
                    advanced,
                    n - HEADER,
                    burst.then(|| {
                        if single_burst && n - HEADER >= 128 {
                            pong_budget.burst_window(path.rtt_us.load(Relaxed))
                        } else {
                            BURST_WINDOW
                        }
                    }),
                );
            }
            if pong_due.is_some() && advanced {
                confirm_probe(&mut pong_due, path, app, check_path, pong_wait);
            }
        }
        // No cancellation point between queue insertion and offset commit.
        if n > HEADER {
            let next = rx
                .checked_add((n - HEADER) as u64)
                .ok_or("receive overflow")?;
            let mut commit = pin!(output.commit(&mut buf, HEADER..n));
            loop {
                if let Ok(result) = timeout(PROBE_AFTER, &mut commit).await {
                    result?;
                    break;
                }
                // A header-only record is legal on old peers too. Coalesce
                // heartbeats if the socket writer is itself blocked.
                heartbeats.request(|pending| pending.pulse = true);
            }
            *rx = next;
            bulk_record = bulk_read_watch(tls_watch, next - progress.initial_rx, n - HEADER);
            progress.received.store(next, Relaxed);
        }
        idle.completed(&mut buf, n);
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

fn watch_delivery(outstanding: u64, limit: usize) -> bool {
    outstanding >= limit.min(512 << 10) as u64
}

// Keep polling the same frame across ACK advances. The writer's own
// deadline still bounds the total time if progress continues.
async fn watch_write<T>(
    write: impl std::future::Future<Output = T>,
    progress: &Progress,
    mut offset: u64,
    mut since: Instant,
    cursor: u64,
) -> std::result::Result<T, u64> {
    let mut write = pin!(write);
    loop {
        if let Ok(result) = tokio::time::timeout_at(since + STALL_AFTER, &mut write).await {
            return Ok(result);
        }
        let latest = progress.ack.load(Relaxed);
        if latest == offset {
            return Err(offset);
        }
        // The byte threshold gates entry only. A partial ACK can leave
        // less than 512 KiB outstanding while this frame remains blocked.
        // Never retire bytes beyond the last fully written frame.
        if latest < offset || latest > cursor {
            return Ok(write.await);
        }
        offset = latest;
        since = Instant::now();
    }
}

#[test]
fn blocked_write_rearms_after_partial_credit() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::pause();
            let progress = Progress::new(0, 0);
            let start = Instant::now();
            let write = async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                progress.publish_ack(1024).unwrap();
                tokio::time::sleep(Duration::from_secs(11)).await;
            };
            // The ACK leaves less than the initial watch threshold.
            let result = watch_write(write, &progress, 0, start, 512 << 10).await;
            assert_eq!(result, Err(1024));
            assert!(start.elapsed() >= STALL_AFTER * 2);
            assert!(start.elapsed() < Duration::from_secs(13));
        });
}

#[test]
fn progress_below_threshold_keeps_the_same_write_alive() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::pause();
            let progress = Progress::new(0, 0);
            let write = async {
                progress.publish_ack(100 << 10).unwrap();
                tokio::time::sleep(Duration::from_secs(5)).await;
                42
            };
            assert_eq!(
                watch_write(write, &progress, 0, Instant::now(), 600 << 10).await,
                Ok(42)
            );
        });
}

#[test]
fn partial_window_watch_ignores_small_credits() {
    assert!(!watch_delivery(65536, 8 << 20));
    assert!(watch_delivery(512 << 10, 8 << 20));
    assert!(watch_delivery(65536, 65536));
}

// A delayed poll alone is a poor signal of socket pressure. Back off
// after two slow writes or one sustained stall. Only fast bulk writes
// restore confidence, even if small control frames keep making progress.
#[derive(Default)]
struct WritePressure(u8);
impl WritePressure {
    fn busy(&self) -> bool {
        self.0 >= 2
    }
    fn observe(&mut self, elapsed: Duration) {
        self.0 = if elapsed >= Duration::from_millis(20) {
            4
        } else if elapsed >= Duration::from_millis(2) {
            (self.0 + 1).min(4)
        } else {
            self.0.saturating_sub(1)
        };
    }
}
#[test]
fn local_pressure_filters_isolated_delays_and_recovers() {
    let mut pressure = WritePressure::default();
    pressure.observe(Duration::from_millis(3));
    assert!(!pressure.busy());
    pressure.observe(Duration::from_millis(4));
    assert!(pressure.busy());
    pressure.observe(Duration::from_millis(25));
    for _ in 0..3 {
        pressure.observe(Duration::ZERO);
    }
    assert!(!pressure.busy());
}

// Keep the configured ceiling on a clean path.
fn plain_record(limit: usize, clean_limit: usize, pressure: u8, queued: bool) -> usize {
    if queued && pressure >= 2 {
        limit.min(16384)
    } else if queued || pressure >= 2 {
        limit.min(32768)
    } else if pressure == 0 {
        clean_limit
    } else {
        limit
    }
}

#[test]
fn plain_pressure_keeps_clean_bulk_and_respects_smaller_limits() {
    assert_eq!(plain_record(16400, SEND_CHUNK, 0, false), SEND_CHUNK);
    assert_eq!(plain_record(16400, SEND_CHUNK, 1, false), 16400);
    assert_eq!(plain_record(16400, SEND_CHUNK, 0, true), 16400);
    assert_eq!(plain_record(16400, SEND_CHUNK, 2, true), 16384);
    assert_eq!(plain_record(65504, 65504, 0, false), 65504);
    assert_eq!(plain_record(65504, 65504, 0, true), 32768);
    assert_eq!(plain_record(65504, 65504, 2, true), 16384);
    assert_eq!(plain_record(8192, 8192, 2, true), 8192);
}

#[allow(clippy::too_many_arguments)]
async fn send(
    app: &App,
    writer: &mut ws::Writer,
    input: &mut Outbound,
    tx: &mut Replay,
    limit: usize,
    progress: &Progress,
    heartbeats: &Heartbeats,
    path: &TcpPath,
    mut confirmation: Option<(u64, u64)>,
) -> Result<std::convert::Infallible> {
    let plain_wan = app.cfg.wan_fast
        && app.cfg.adaptive_pacing
        && matches!(app.cfg.credentials().security, Security::WsMux);
    let mut blocked: Option<(u64, Instant)> = None;
    let mut cursor = tx.base;
    let mut budget = WriteBudget::default();
    let mut local_pressure = WritePressure::default();
    let mut paced_bytes = 0usize;
    let mut pace_start = None;
    let mut reported = progress.initial_rx;
    let mut pulse = false;
    let mut last_bulk = Some(Instant::now());
    let mut header = [0; HEADER];
    loop {
        let ack = progress.ack.load(Relaxed);
        let received = progress.received.load(Relaxed);
        // Limit new reads only. A reduced hint must never truncate the
        // replay queue or block transmission of a pending replay.
        let limit = match path.window_hint.load(Relaxed) {
            0 => limit,
            n => n.min(limit),
        };
        if ack > cursor {
            return Err("ack beyond write".into());
        }
        if ack != tx.base {
            tx.accept(ack)?;
        }
        // Do this only once, after validation. Replayed data, Pongs and
        // offset negotiation alone cannot shorten a failed dial's cooldown.
        if let Some((tail, attached_ms)) = confirmation
            && ack > tail
        {
            path.fast_repairs.lock().unwrap().confirmed(attached_ms);
            confirmation = None;
        }
        if let Some((offset, since)) = blocked
            && ack > offset
        {
            let elapsed = since.elapsed();
            if elapsed >= Duration::from_millis(750) {
                path.note_stall();
                app.metrics.note_delay("ack", elapsed);
            }
        }
        // Even a partially filled replay window can stop progressing while
        // control frames still arrive. Ignore small delayed credits.
        // The cumulative replay ACK is transport independent. Keep the
        // plaintext-only batching policy separate from loss detection.
        if app.cfg.wan_fast
            && app.cfg.adaptive_pacing
            && watch_delivery(cursor - ack, limit)
            && tx.last_stall != Some(ack)
        {
            let (offset, since) = *blocked.get_or_insert_with(|| (ack, Instant::now()));
            if offset != ack {
                blocked = Some((ack, Instant::now()));
            } else if since.elapsed() >= STALL_AFTER && tx.mark_stall(progress.ack.load(Relaxed)) {
                app.metrics.replay_stalls.fetch_add(1, Relaxed);
                return Err("replay window stopped advancing".into());
            }
        } else {
            blocked = None;
        }
        let pending = heartbeats.take();
        if let Some(data) = pending.pong {
            writer
                .send(Kind::Pong, true, &data, &mut scope(app.halt.token(), 5))
                .await?;
        }
        if let Some(id) = pending.ping {
            // Unmonitored sockets keep their original empty Ping.
            let bytes = id.to_be_bytes();
            let payload = if id == 0 { &[][..] } else { &bytes[..] };
            writer
                .send(Kind::Ping, true, payload, &mut scope(app.halt.token(), 5))
                .await?;
        }
        pulse |= pending.pulse;
        // Inbound bulk does not need outbound replay space. Only outgoing
        // payloads re-arm the idle trim, using existing wakeups.
        // Piggyback credits on ready data, even when inbound traffic is continuous.
        if cursor == tx.end() && tx.bytes.len() < limit && input.try_batch()? {
            tx.append_batch(input.payloads())?;
            tx.observe_backlog(&mut last_bulk);
        }
        if pulse || cursor < tx.end() || received - reported >= CREDIT_STEP {
            pulse = false;
            let bulk = tx.end() - cursor >= 16384;
            // Short records under sustained loss reduce write monopolization
            // and let ACK/control records run between bulk records.
            let pressure = path.loss_pressure.load(Relaxed);
            let record_bytes = if app.cfg.adaptive_pacing
                && app.cfg.resume_record_bytes > 32784
                && tx.end() - cursor > 32784
                && pressure >= 2
            {
                app.metrics.loss_record_turns.fetch_add(1, Relaxed);
                32784
            } else {
                app.cfg.resume_record_bytes
            };
            let record_bytes = if plain_wan {
                plain_record(
                    record_bytes,
                    if !local_pressure.busy() {
                        app.cfg.clean_record_bytes
                    } else {
                        record_bytes
                    },
                    pressure,
                    path.send_congested.load(Relaxed),
                )
            } else {
                record_bytes
            };
            let parts = tx.parts(cursor, received, record_bytes, &mut header);
            let size = HEADER + parts[1].len() + parts[2].len();
            // The framing header can push an otherwise small record over STEP.
            let started = Instant::now();
            if bulk || size + 14 > 16384 {
                last_bulk = Some(started);
            }
            let mut context = scope(app.halt.token(), DATA_WRITE_TIMEOUT);
            let stalled = {
                let write = writer.send_parts(parts, &mut context);
                if let Some((offset, since)) = blocked {
                    match watch_write(write, progress, offset, since, cursor).await {
                        Ok(result) => {
                            result?;
                            None
                        }
                        Err(offset) => Some(offset),
                    }
                } else {
                    write.await?;
                    None
                }
            };
            if let Some(offset) = stalled {
                // A partially written frame makes this physical socket unusable.
                // Only discard the prefix confirmed before this frame.
                tx.accept(offset)?;
                if tx.mark_stall(offset) {
                    app.metrics.replay_stalls.fetch_add(1, Relaxed);
                }
                return Err("replay window stopped during write".into());
            }
            let elapsed = started.elapsed();
            if plain_wan && (size >= 16384 || elapsed >= Duration::from_millis(2)) {
                local_pressure.observe(elapsed);
            }
            if plain_wan && size > HEADER && elapsed >= Duration::from_millis(750) {
                path.note_stall();
                app.metrics.note_delay("write", elapsed);
            }
            cursor += (size - HEADER) as u64;
            if app.cfg.health && app.cfg.opts.probe_payload && size > HEADER {
                heartbeats.sent.store(cursor, Relaxed);
            }
            reported = received;
            if cursor == tx.end() {
                input.complete()?;
            }
            if app.cfg.adaptive_pacing {
                let rate = path.pacing_bytes_per_sec.load(Relaxed);
                if rate == 0 || !bulk {
                    paced_bytes = 0;
                    pace_start = None;
                } else {
                    let start = *pace_start.get_or_insert_with(Instant::now);
                    paced_bytes += size;
                    if paced_bytes >= 32768 {
                        let target = Duration::from_micros(
                            (paced_bytes as u64 * 1_000_000 / rate).min(2000),
                        );
                        let delay = target.saturating_sub(start.elapsed());
                        if delay >= Duration::from_millis(1) {
                            app.metrics.pacing_waits.fetch_add(1, Relaxed);
                            sleep(delay).await;
                        }
                        paced_bytes = 0;
                        pace_start = Some(Instant::now());
                    }
                }
            }
            if budget.charge(size, cursor - tx.base, limit, elapsed) {
                tokio::task::yield_now().await;
            }
            continue;
        }
        if last_bulk.is_some_and(|t| t.elapsed() >= Duration::from_secs(1))
            && tx.bytes.len() <= 4096
        {
            tx.trim_cold();
            writer.trim_idle_scratch();
            input.trim_idle_buffers();
            last_bulk = None;
        }
        budget.reset_turn();
        paced_bytes = 0;
        pace_start = None;
        let next = async {
            if tx.bytes.len() >= limit {
                sleep(PROBE_AFTER).await;
                return true;
            }
            if blocked.is_some() {
                // Preserve the writer wakeup while waiting for cumulative credit.
                return timeout(PROBE_AFTER, input.notified()).await.is_err();
            }
            input.notified().await;
            false
        };
        // A read that publishes progress is followed by a poll of this
        // writer in the same task. No separate wakeup is needed. Small
        // credits can ride the next payload, heartbeat or full step.
        let credit = poll_fn(|_| {
            if progress.needs_write(ack, reported) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        match either(either(heartbeats.wake.notified(), next), credit).await {
            Side::First(Side::First(())) => {}
            Side::First(Side::Second(due)) => pulse = due,
            Side::Second(()) => {}
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    #[test]
    fn full_window_without_progress_rejoins_even_when_control_is_live() {
        stationary_credit(4096, 4096, "stalled-replay-window");
    }
    #[test]
    fn partially_filled_window_rejoins_without_new_application_writes() {
        stationary_credit(512 << 10, 4 << 20, "stalled-partial-window");
    }
    #[test]
    fn queued_first_record_returns_credit_before_more_input() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("initial-credit").await;
                let cfg = wssmux_smux::Config::new(up.info.version, false);
                let (_reader, mut writer) = up.framed().unwrap().split();
                let (mut reader, _writer) = peer.framed().unwrap().split();
                let mut attached = None;
                let _session = Session::start_managed(Role::Client, cfg, true, false, |port| {
                    attached = Some(port);
                    std::future::pending()
                })
                .unwrap();
                let mut port = attached.unwrap();
                let mut tx = Replay::default();
                // active() polls the reader first. A full credit step can
                // already be committed when the writer first runs.
                let initial = 123_u64;
                let progress = Progress::new(0, initial);
                progress.received.store(initial + CREDIT_STEP, Relaxed);
                let heartbeats = Heartbeats::default();
                let path = TcpPath::default();
                let write = send(
                    &app,
                    &mut writer,
                    &mut port.outbound,
                    &mut tx,
                    CHUNK,
                    &progress,
                    &heartbeats,
                    &path,
                    None,
                );
                let read = async {
                    let mut ctx = scope(app.halt.token(), 3);
                    let mut buf = [0; HEADER + CONTROL_ROOM];
                    let mut n = 0;
                    loop {
                        let part = reader.receive(&mut buf[n..], &mut ctx).await.unwrap();
                        assert_eq!(part.kind, Kind::Binary);
                        n += part.len;
                        if part.message_end {
                            break;
                        }
                    }
                    assert_eq!(n, HEADER);
                    assert_eq!(&buf[8..HEADER], &(initial + CREDIT_STEP).to_be_bytes());
                };
                let result = timeout(Duration::from_secs(1), either(pin!(read), pin!(write)))
                    .await
                    .expect("first credit was never sent");
                assert!(matches!(result, Side::First(())));
            });
    }

    fn stationary_credit(size: usize, limit: usize, name: &str) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair(name).await;
                let (mut reader, _peer_writer) = peer.framed().unwrap().split();
                let mut rx = 0usize;
                let mut ctx = scope(app.halt.token(), 15);
                let mut buf = vec![0; CHUNK + HEADER];
                let drain = async {
                    loop {
                        let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                        rx += part.len;
                    }
                };
                let cfg = wssmux_smux::Config::new(up.info.version, false);
                let (_reader, mut writer) = up.framed().unwrap().split();
                let mut attached = None;
                let _session = Session::start_managed(Role::Client, cfg, true, false, |port| {
                    attached = Some(port);
                    std::future::pending()
                })
                .unwrap();
                let mut port = attached.unwrap();
                let mut tx = Replay::default();
                tx.append(&vec![7; size]).unwrap();
                let progress = Progress::new(0, 0);
                let heartbeats = Heartbeats::default();
                let path = TcpPath::default();
                // The socket uses real OS readiness. A paused Tokio clock can
                // jump past the watchdog before the peer drains its buffer.
                let start = Instant::now();
                let err = timeout(Duration::from_secs(8), async {
                    let write = send(
                        &app,
                        &mut writer,
                        &mut port.outbound,
                        &mut tx,
                        limit,
                        &progress,
                        &heartbeats,
                        &path,
                        None,
                    );
                    match either(pin!(write), pin!(drain)).await {
                        Side::First(r) => r,
                        Side::Second(()) => unreachable!(),
                    }
                })
                .await
                .unwrap()
                .unwrap_err();
                assert!(err.to_string().contains("replay window stopped"));
                assert!(start.elapsed() >= Duration::from_secs(4));
                assert_eq!(app.metrics.replay_stalls.load(Relaxed), 1);
                assert_eq!(tx.bytes.len(), size);
                assert!(rx >= size);
                assert!(!tx.mark_stall(0));
            });
    }

    #[test]
    fn stalled_offset_can_only_rejoin_once_until_a_real_ack() {
        let mut tx = Replay::default();
        tx.append(&[5; 128]).unwrap();
        assert!(!tx.mark_stall(1));
        assert!(tx.mark_stall(0));
        assert!(!tx.mark_stall(0));
        tx.accept(1).unwrap();
        assert!(tx.mark_stall(1));
        assert_eq!(tx.bytes.len(), 127);
    }

    #[test]
    fn blocked_writer_coalesces_pulses_and_keeps_latest_pong_payload() {
        let heartbeats = Heartbeats::default();
        for i in 0..32 {
            heartbeats.request(|pending| pending.ping = Some(u32::from(i)));
            heartbeats.request(|pending| pending.pulse = true);
            heartbeats.reply_to(&[i]);
        }
        let pending = heartbeats.take();
        assert_eq!(pending.ping, Some(31));
        assert!(pending.pulse);
        assert_eq!(pending.pong.as_deref(), Some([31].as_slice()));
        let empty = heartbeats.take();
        assert!(empty.ping.is_none() && !empty.pulse && empty.pong.is_none());
    }
    pub(crate) async fn wsmux_pair(label: &str) -> (Arc<App>, ws::Upgraded, ws::Upgraded) {
        test_pair(label, false).await
    }

    pub(crate) async fn test_pair(
        label: &str,
        push: bool,
    ) -> (Arc<App>, ws::Upgraded, ws::Upgraded) {
        let token = std::env::temp_dir().join(format!("wssmux-{label}-{}", std::process::id()));
        let mut file = std::fs::OpenOptions::new();
        file.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut file, 0o600);
        let secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        std::io::Write::write_all(&mut file.open(&token).unwrap(), secret.as_bytes()).unwrap();
        let config = format!(
            r#"role='server'
protocol='wsmux'
hub='127.0.0.1:8443'
map=['127.0.0.1:8080=9000']
receive=8
stream=8
resume_read_timeout=20
token_file={}"#,
            serde_json::to_string(&token).unwrap()
        );
        let cfg = Config::parse(toml::from_str(&config).unwrap());
        std::fs::remove_file(token).unwrap();
        let cfg = cfg.unwrap();
        let opts = cfg.opts;
        let app = App::new(
            cfg,
            descriptors::Budget {
                soft: None,
                users: 8,
                pending: 1,
            },
        );
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mut ctx = scope(app.halt.token(), 5);
        let tcp = Tcp::connect(listener.local_addr().unwrap(), &mut ctx)
            .await
            .unwrap();
        let other = listener.accept(&mut ctx).await.unwrap();
        let mut peer_ctx = scope(app.halt.token(), 5);
        let link = move |tcp| {
            let link = ws::Link::wsmux(tcp);
            if push { link.with_probe_push() } else { link }
        };
        let peer = tokio::spawn(async move {
            ws::connect(
                link(tcp),
                "test.local",
                if push { "/probe" } else { "/tunnel/sync" },
                secret,
                opts,
                &mut peer_ctx,
            )
            .await
            .unwrap()
        });
        let up = ws::accept(link(other), secret, opts, &mut ctx)
            .await
            .unwrap()
            .admit(true, &mut ctx)
            .await
            .unwrap();
        assert_eq!(up.info.ticket.is_some(), !push);
        assert_eq!(up.probe_push(), push);
        (app, up, peer.await.unwrap())
    }

    #[test]
    fn fragmented_records_leave_room_for_controls_and_grow_once() {
        let mut buf = vec![37; INITIAL_RECORD + CONTROL_ROOM].into_boxed_slice();
        reserve_fragment(&mut buf, INITIAL_RECORD);
        assert_eq!(buf.len(), INITIAL_RECORD + CONTROL_ROOM);
        let used = buf.len() - 1;
        reserve_fragment(&mut buf, used);
        assert_eq!(buf.len(), CHUNK + HEADER + CONTROL_ROOM);
        assert!(buf[..used].iter().all(|&b| b == 37));
        let full = buf.as_ptr();
        reserve_fragment(&mut buf, CHUNK + HEADER);
        assert_eq!(buf.as_ptr(), full);
        assert_eq!(buf[CHUNK + HEADER..].len(), CONTROL_ROOM);
    }

    #[test]
    fn idle_trimming_waits_for_small_commits_and_rearms_after_growth() {
        let mut idle = RecordIdle::default();
        let mut buf = vec![0; INITIAL_RECORD + CONTROL_ROOM].into_boxed_slice();
        for _ in 0..2 {
            reserve_fragment(&mut buf, INITIAL_RECORD + 1);
            let full = buf.as_ptr();
            idle.probe();
            idle.completed(&mut buf, HEADER);
            assert_eq!(buf.as_ptr(), full);
            idle.probe();
            // A delayed large record cancels trimming, even after two probes.
            idle.completed(&mut buf, CHUNK + HEADER);
            idle.probe();
            idle.completed(&mut buf, INITIAL_RECORD);
            assert_eq!(buf.as_ptr(), full);
            idle.probe();
            idle.completed(&mut buf, HEADER + 8);
            assert_eq!(buf.len(), INITIAL_RECORD + CONTROL_ROOM);
        }
    }

    #[test]
    fn stale_grace_and_queued_handshake_release_the_migration_driver() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (mut app, up, _peer) = wsmux_pair("stale-grace").await;
                let cfg = &mut Arc::get_mut(&mut app).unwrap().cfg;
                cfg.health = true;
                cfg.opts.probe_payload = true;
                let _busy = app.handshakes.acquire_many(8).await.unwrap();
                let path = TcpPath::default();
                let route = AtomicUsize::new(0);
                let mut driver = pin!(migrate(&app, up.info, Some(&route), &path));
                let mut poll = || {
                    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                    assert!(driver.as_mut().poll(&mut cx).is_pending());
                };
                let request = |epoch, expedited: bool| {
                    path.silence_epoch.store(epoch, Relaxed);
                    path.silent.store(true, Relaxed);
                    path.request_migration(MigrationRequest {
                        target: 0,
                        idle: false,
                        repair_epoch: Some(epoch),
                        prepared: None,
                        timing: expedited.then(|| RepairTiming {
                            started: Instant::now() - Duration::from_millis(200),
                            expedited: true,
                        }),
                    });
                };
                // Verify a fresh episode while an untimed repair is still
                // in its normal grace period.
                request(1, false);
                poll();
                assert_eq!(app.migrations.available_permits(), 6);
                request(2, true);
                poll();
                assert_eq!(app.migrations.available_permits(), 5);
                assert!(path.migration.lock().unwrap().is_none());

                // A late matching Pong also cancels a queued permit wait.
                let mut due = Some(Instant::now() + PONG_WAIT);
                confirm_probe(&mut due, &path, &app, true, PONG_WAIT);
                poll();
                assert_eq!(app.migrations.available_permits(), 6);
                assert_eq!(app.metrics.migration_queue_timeouts.load(Relaxed), 0);
                assert_eq!(app.metrics.repair_cancelled.load(Relaxed), 2);
                assert!(path.fast_repairs.lock().unwrap().available(0));
            });
    }

    #[test]
    fn server_peer_pings_do_not_hide_a_stalled_downlink() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("server-direction").await;
                assert!(!app.cfg.health && app.cfg.wan_fast);
                let path = TcpPath::new(None);
                let session = app
                    .start(up, Role::Client, &Generation::new(), None, path.clone())
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                sync(app.halt.token(), &mut reader, &mut writer, 0)
                    .await
                    .unwrap();
                // The reverse path works. Keep sending Pings faster than the
                // idle timer and withhold the reply to the server's own Ping.
                let mut ctx = scope(app.halt.token(), 8);
                let mut buf = [0; 256];
                let mut challenge = Vec::new();
                timeout(Duration::from_secs(4), async {
                    while !path.impaired() {
                        writer
                            .send(Kind::Ping, true, b"peer", &mut ctx)
                            .await
                            .unwrap();
                        loop {
                            let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                            if part.kind == Kind::Ping {
                                challenge = buf[..part.len].to_vec();
                            }
                            if part.kind == Kind::Pong {
                                break;
                            }
                        }
                        sleep(Duration::from_millis(80)).await;
                    }
                })
                .await
                .expect("ongoing peer Pings hid the failed direction");
                assert_eq!(challenge.len(), 4);
                writer
                    .send(Kind::Pong, true, b"late", &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Ping, true, b"sync", &mut ctx)
                    .await
                    .unwrap();
                loop {
                    let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                    if part.kind == Kind::Pong && &buf[..part.len] == b"sync" {
                        break;
                    }
                }
                assert!(path.impaired());
                writer
                    .send(Kind::Pong, true, &challenge, &mut ctx)
                    .await
                    .unwrap();
                timeout(Duration::from_secs(1), async {
                    while path.impaired() {
                        sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                assert!(!session.recovering());
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn maximum_record_survives_fragmentation_and_interleaved_ping() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("record-growth").await;
                let version = up.info.version as u8;
                let session = app
                    .start(
                        up,
                        Role::Server,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                sync(app.halt.token(), &mut reader, &mut writer, 0)
                    .await
                    .unwrap();
                let mut ctx = scope(app.halt.token(), 5);
                // Fill the record with smux NOPs and put a SYN at the very end.
                let mut record = vec![0; HEADER + CHUNK];
                for frame in record[HEADER..].as_chunks_mut::<8>().0 {
                    frame[..2].copy_from_slice(&[version, 3]);
                }
                record[HEADER + CHUNK - 8..].copy_from_slice(&[version, 0, 0, 0, 3, 0, 0, 0]);
                let split = INITIAL_RECORD + 1;
                writer
                    .send(Kind::Binary, false, &record[..split], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Ping, true, &[42; CONTROL_ROOM], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Continuation, false, &record[split..], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Ping, true, &[21; CONTROL_ROOM], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Continuation, true, &[], &mut ctx)
                    .await
                    .unwrap();
                let stream = timeout(Duration::from_secs(3), session.accept())
                    .await
                    .unwrap()
                    .unwrap();
                drop(stream);
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn sync_requires_exactly_eight_bytes() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("sync-length").await;
                let (mut reader, mut writer) = up.framed().unwrap().split();
                let (mut peer_reader, mut peer_writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 5);
                for len in [0, 7, 8, 9] {
                    peer_writer
                        .send(Kind::Binary, true, &[0; 9][..len], &mut ctx)
                        .await
                        .unwrap();
                    let result = sync(app.halt.token(), &mut reader, &mut writer, 0).await;
                    if len == 8 {
                        assert_eq!(result.unwrap(), Some(0));
                    } else {
                        assert!(result.is_err());
                    }
                    let mut buf = [0; 125];
                    loop {
                        let part = peer_reader.receive(&mut buf, &mut ctx).await.unwrap();
                        if part.message_end {
                            break;
                        }
                    }
                }
            })
    }

    #[test]
    fn negotiated_sync_releases_carrier_and_wakes_server_waiters() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("sync").await;
                let mut ctx = scope(app.halt.token(), 5);
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                // The real driver has sent its offset but cannot finish until the peer replies.
                let mut buf = [0; 125];
                let mut read = 0;
                loop {
                    let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                    assert_eq!(&buf[..part.len], &[0; 125][..part.len]);
                    read += part.len;
                    if part.message_end {
                        break;
                    }
                }
                assert_eq!(read, 8);
                assert!(session.recovering());
                // Observe the notification directly so the scheduler's 250 ms retry
                // cannot make this test pass if the driver forgets to wake waiters.
                let changed = app.carrier_changed.notified();
                writer
                    .send(Kind::Binary, true, &[0; 8], &mut ctx)
                    .await
                    .unwrap();
                timeout(Duration::from_secs(2), changed)
                    .await
                    .expect("missing carrier wakeup");
                assert!(!session.recovering());
                session.shutdown().await.unwrap();
            })
    }

    #[test]
    fn local_retirement_during_sync_notifies_the_waiting_peer() {
        check_retirement("sync-local-retirement", Retirement::LocalDuringSync);
    }

    #[test]
    fn remote_retirement_during_sync_releases_the_registration() {
        check_retirement("sync-remote-retirement", Retirement::RemoteDuringSync);
    }

    #[test]
    fn remote_retirement_after_sync_gets_close_reply() {
        check_retirement("active-remote-retirement", Retirement::RemoteActive);
    }

    enum Retirement {
        LocalDuringSync,
        RemoteDuringSync,
        RemoteActive,
    }

    fn check_retirement(label: &str, mode: Retirement) {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair(label).await;
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 2);
                let mut buf = [0; 125];
                loop {
                    let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                    assert_eq!(part.kind, Kind::Binary);
                    if part.message_end {
                        break;
                    }
                }
                assert!(session.recovering());
                if matches!(mode, Retirement::LocalDuringSync) {
                    session.evict();
                    let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                    assert_eq!(part.kind, Kind::Close);
                    assert_eq!(ws::close_code(&buf[..part.len]).unwrap(), Some(RETIRED));
                } else {
                    if matches!(mode, Retirement::RemoteActive) {
                        let changed = app.carrier_changed.notified();
                        writer
                            .send(Kind::Binary, true, &[0; 8], &mut ctx)
                            .await
                            .unwrap();
                        timeout(Duration::from_secs(1), changed).await.unwrap();
                        assert!(!session.recovering());
                    } else {
                        // A control frame may interrupt a fragmented offset.
                        writer
                            .send(Kind::Binary, false, &[0; 4], &mut ctx)
                            .await
                            .unwrap();
                    }
                    writer.close(RETIRED, "retired", &mut ctx).await.unwrap();
                    let reply = reader
                        .receive(&mut buf, &mut ctx)
                        .await
                        .expect("missing close reply");
                    assert_eq!(reply.kind, Kind::Close);
                    assert_eq!(ws::close_code(&buf[..reply.len]).unwrap(), Some(RETIRED));
                    timeout(Duration::from_secs(1), session.closed())
                        .await
                        .expect("waiting for replacement after explicit retirement");
                }
                session.shutdown().await.unwrap();
                assert!(app.registry.0.lock().unwrap().is_empty());
                assert_eq!(app.metrics.resumed.load(Relaxed), 0);
                assert_eq!(app.metrics.resume_failed.load(Relaxed), 0);
            });
    }

    #[test]
    fn shutdown_cancels_a_carrier_waiting_for_the_peer_offset() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("sync-shutdown").await;
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, _writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 5);
                let mut buf = [0; 125];
                let mut offset = Vec::new();
                loop {
                    let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                    offset.extend_from_slice(&buf[..part.len]);
                    if part.message_end {
                        break;
                    }
                }
                assert_eq!(offset, [0; 8]);
                assert!(session.recovering());

                // Keep the peer open without sending its offset. Shutdown
                // must finish before the managed driver's 150 ms fallback.
                tokio::time::pause();
                timeout(Duration::from_millis(75), session.shutdown())
                    .await
                    .expect("shutdown waited for the stalled offset exchange")
                    .unwrap();
                assert!(app.registry.0.lock().unwrap().is_empty());
                assert_eq!(app.metrics.resume_failed.load(Relaxed), 0);
            });
    }

    #[test]
    fn wsmux_keeps_streams_open_during_receive_stalls() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = wsmux_pair("receive-stall").await;
                assert!(server.info.stream_reset && client.info.stream_reset);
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
                out.write_all(b"1234").await.unwrap();
                out.flush().await.unwrap();
                timeout(Duration::from_secs(3), async {
                    while receiver.status().buffered != 4 {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("half-full receive bucket");
                assert!(!receiver.status().blocked);
                assert!(receiver.deprioritized());
                out.write_all(b"5678").await.unwrap();
                out.flush().await.unwrap();
                out.write_all(b"9").await.unwrap();
                out.flush().await.unwrap();
                timeout(Duration::from_secs(3), async {
                    while !receiver.status().blocked {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("receive bucket never blocked");
                assert_eq!(receiver.status().buffered, 8);
                assert!(receiver.deprioritized());

                tokio::time::pause();
                sleep(Duration::from_secs(16)).await;
                tokio::time::resume();
                assert!(receiver.status().blocked);
                assert_eq!(receiver.status().buffered, 8);
                assert_eq!(receiver.status().error, None);

                timeout(Duration::from_secs(3), async {
                    let mut data = [0; 9];
                    let mut read = 0;
                    while read < data.len() {
                        let n = input.read(&mut data[read..]).await.unwrap();
                        assert_ne!(n, 0, "unexpected EOF");
                        read += n;
                    }
                    assert_eq!(&data, b"123456789");
                    out.close_write().await.unwrap();
                    assert_eq!(input.read(&mut [0]).await.unwrap(), 0);
                })
                .await
                .unwrap();
                receiver.shutdown().await.unwrap();
                sender.shutdown().await.unwrap();
            });
    }

    #[test]
    fn accepted_replacement_immediately_removes_old_socket_from_placement() {
        check_active_handoff("placement-during-handoff", false);
    }

    #[test]
    fn stalled_close_grace_does_not_restart_the_recovery_window() {
        check_active_handoff("expired-during-handoff", true);
    }

    fn check_active_handoff(label: &str, expire: bool) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair(label).await;
                let ticket = up.info.ticket.unwrap();
                let ready = app.carrier_changed.notified();
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                assert_eq!(
                    sync(app.halt.token(), &mut reader, &mut writer, 0)
                        .await
                        .unwrap(),
                    Some(0)
                );
                timeout(Duration::from_secs(1), ready).await.unwrap();
                assert!(!session.recovering());
                let (_, next, next_peer) = wsmux_pair(&format!("{label}-next")).await;
                let slot = app.registry.0.lock().unwrap()[&ticket].clone();
                tokio::time::pause();
                slot.try_send((next.framed().unwrap(), None)).unwrap();
                // The one-slot channel has capacity again as soon as the
                // driver accepts the handoff, before the close grace ends.
                let permit = timeout(Duration::from_millis(5), slot.reserve())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    session.recovering(),
                    "old socket still eligible during handoff"
                );
                drop(permit);
                if expire {
                    // The handoff is already detected, but the driver cannot
                    // finish waiting for the old socket until after expiry.
                    tokio::time::advance(recovery_budget(&app) + Duration::from_secs(1)).await;
                }
                tokio::time::resume();
                if expire {
                    let (mut reader, _writer) = next_peer.framed().unwrap().split();
                    let mut ctx = scope(app.halt.token(), 2);
                    assert!(
                        matches!(
                            reader.receive(&mut [0; 125], &mut ctx).await,
                            Err(ws::Error::Truncated)
                        ),
                        "expired handoff sent a fresh offset"
                    );
                    timeout(Duration::from_secs(1), session.closed())
                        .await
                        .unwrap();
                    assert_eq!(app.metrics.resume_failed.load(Relaxed), 1);
                    assert_eq!(app.metrics.resumed.load(Relaxed), 0);
                }
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn queued_replacement_suppresses_ready_offset_from_old_socket() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("old-ready-offset").await;
                let ticket = up.info.ticket.unwrap();
                let (_reader, mut writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 3);
                writer
                    .send(Kind::Binary, true, &[0; 8], &mut ctx)
                    .await
                    .unwrap();
                let (_, next, peer) = wsmux_pair("queued-new-offset").await;
                let (mut new_reader, mut new_writer) = peer.framed().unwrap().split();
                // Queue the replacement before the driver polls the buffered offset.
                let stale = app.carrier_changed.notified();
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let slot = app.registry.0.lock().unwrap()[&ticket].clone();
                slot.try_send((next.framed().unwrap(), None)).unwrap();
                let mut buf = [0; 125];
                while !new_reader
                    .receive(&mut buf, &mut ctx)
                    .await
                    .unwrap()
                    .message_end
                {}
                assert!(
                    timeout(Duration::ZERO, stale).await.is_err(),
                    "superseded offset published readiness"
                );
                assert!(session.recovering());
                let fresh = app.carrier_changed.notified();
                new_writer
                    .send(Kind::Binary, true, &[0; 8], &mut ctx)
                    .await
                    .unwrap();
                timeout(Duration::from_secs(1), fresh).await.unwrap();
                assert!(!session.recovering());
                assert_eq!(app.metrics.resumed.load(Relaxed), 1);
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn replacement_interrupts_stalled_offset_exchange() {
        check_replacement_race(false);
    }

    #[test]
    fn buffered_retirement_wins_over_queued_replacement() {
        check_replacement_race(true);
    }

    fn check_replacement_race(retire: bool) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let label = if retire {
                    "pending-retire"
                } else {
                    "pending-offset"
                };
                let (app, up, peer) = wsmux_pair(label).await;
                let ticket = up.info.ticket.unwrap();
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 3);
                let mut buf = [0; 125];
                while !reader
                    .receive(&mut buf, &mut ctx)
                    .await
                    .unwrap()
                    .message_end
                {}
                let (_, next, peer) = wsmux_pair(&format!("{label}-next")).await;
                let (mut new_reader, mut new_writer) = peer.framed().unwrap().split();
                let slot = app.registry.0.lock().unwrap()[&ticket].clone();
                if retire {
                    let changed = app.carrier_changed.notified();
                    writer
                        .send(Kind::Binary, true, &[0; 8], &mut ctx)
                        .await
                        .unwrap();
                    timeout(Duration::from_secs(1), changed).await.unwrap();
                    writer.close(RETIRED, "retired", &mut ctx).await.unwrap();
                }
                let ready = app.carrier_changed.notified();
                slot.try_send((next.framed().unwrap(), None)).unwrap();
                if retire {
                    timeout(Duration::from_secs(1), session.closed())
                        .await
                        .expect("retirement ignored");
                    assert_eq!(app.metrics.resumed.load(Relaxed), 0);
                } else {
                    let offset = timeout(
                        Duration::from_secs(1),
                        sync(app.halt.token(), &mut new_reader, &mut new_writer, 0),
                    )
                    .await
                    .expect("replacement stuck behind stale sync")
                    .unwrap();
                    assert_eq!(offset, Some(0));
                    timeout(Duration::from_secs(1), ready).await.unwrap();
                    assert!(!session.recovering());
                    assert_eq!(app.metrics.resumed.load(Relaxed), 1);
                }
                session.shutdown().await.unwrap();
                assert!(app.registry.0.lock().unwrap().is_empty());
                assert_eq!(app.metrics.resume_failed.load(Relaxed), 0);
            });
    }

    #[test]
    fn queued_replacement_cannot_revive_an_expired_carrier() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("expired-recovery").await;
                let ticket = up.info.ticket.unwrap();
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                sync(app.halt.token(), &mut reader, &mut writer, 0)
                    .await
                    .unwrap()
                    .expect("expected an initial offset");
                let mut ctx = scope(app.halt.token(), 5);
                writer.close(1000, "", &mut ctx).await.unwrap();
                let mut buf = [0; 125];
                let reply = reader.receive(&mut buf, &mut ctx).await.unwrap();
                assert_eq!(reply.kind, Kind::Close);
                assert_eq!(ws::close_code(&buf[..reply.len]).unwrap(), Some(1000));
                assert!(session.recovering());

                let (_, next, peer) = wsmux_pair("queued-replacement").await;
                let (mut reader, _writer) = peer.framed().unwrap().split();
                let slot = app.registry.0.lock().unwrap()[&ticket].clone();
                // Queue a replacement, then delay the driver until
                // both the recovery timer and the replacement are ready.
                tokio::time::pause();
                slot.try_send((next.framed().unwrap(), None)).unwrap();
                tokio::time::advance(recovery_budget(&app) + Duration::from_secs(1)).await;
                tokio::time::resume();
                let mut ctx = scope(app.halt.token(), 2);
                assert!(
                    matches!(
                        reader.receive(&mut [0; 125], &mut ctx).await,
                        Err(ws::Error::Truncated)
                    ),
                    "sent a sync offset after the recovery deadline"
                );
                assert_eq!(app.metrics.resumed.load(Relaxed), 0);
                assert_eq!(app.metrics.resume_failed.load(Relaxed), 1);
                assert!(!app.registry.0.lock().unwrap().contains_key(&ticket));
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn retirement_keeps_socket_open_for_close_reply_after_crossed_ping() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair("retirement-ping").await;
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 2);
                let mut buf = [0; 125];
                while !reader
                    .receive(&mut buf, &mut ctx)
                    .await
                    .unwrap()
                    .message_end
                {}
                let changed = app.carrier_changed.notified();
                writer
                    .send(Kind::Binary, true, &[0; 8], &mut ctx)
                    .await
                    .unwrap();
                timeout(Duration::from_secs(2), changed).await.unwrap();
                session.evict();
                writer.send(Kind::Ping, true, &[], &mut ctx).await.unwrap();
                let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                assert_eq!(part.kind, Kind::Close);
                assert_eq!(ws::close_code(&buf[..part.len]).unwrap(), Some(RETIRED));
                assert!(
                    timeout(Duration::ZERO, session.shutdown()).await.is_err(),
                    "dropped socket before close reply"
                );
                writer
                    .respond(Kind::Close, &buf[..part.len], &mut ctx)
                    .await
                    .unwrap();
                session.shutdown().await.unwrap();
                assert!(app.registry.0.lock().unwrap().is_empty());
            });
    }

    #[test]
    fn missing_drain_confirmation_does_not_leave_peer_waiting_for_recovery() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = wsmux_pair("missing-drain-confirmation").await;
                let generation = Generation::new();
                let server = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let path = TcpPath::new(None);
                let client = app
                    .start(client, Role::Server, &generation, Some(0), path.clone())
                    .unwrap();
                timeout(Duration::from_secs(3), async {
                    while server.recovering() || client.recovering() {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                // Only the dialer has finished its local work. The listener
                // keeps the socket open without sending its own DONE.
                generation.retire(Duration::ZERO);
                let started = Instant::now();
                timeout(
                    Duration::from_secs(4),
                    generation.drain(&app, &client, &path, std::future::ready(())),
                )
                .await
                .unwrap();
                assert!(started.elapsed() >= Duration::from_secs(2));
                client.shutdown().await.unwrap();
                timeout(Duration::from_secs(1), server.closed())
                    .await
                    .expect("listener tried to recover a retired carrier");
                server.shutdown().await.unwrap();
                assert_eq!(app.metrics.resume_failed.load(Relaxed), 0);
                assert!(app.registry.0.lock().unwrap().is_empty());
            });
    }

    #[test]
    fn failed_replacement_offsets_back_off_until_sync_succeeds() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (mut app, up, peer) = wsmux_pair("resume-offset-backoff").await;
                let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                Arc::get_mut(&mut app).unwrap().cfg.hubs = vec![listener.local_addr().unwrap()];
                let session = app
                    .start(
                        peer,
                        Role::Server,
                        &Generation::new(),
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = up.framed().unwrap().split();
                assert_eq!(
                    sync(app.halt.token(), &mut reader, &mut writer, 0)
                        .await
                        .unwrap(),
                    Some(0)
                );
                drop((reader, writer));
                let mut ctx = scope(app.halt.token(), 6);
                let mut start = Instant::now();
                for minimum in [0, 190, 390] {
                    let tcp = listener.accept(&mut ctx).await.unwrap();
                    assert!(
                        start.elapsed() >= Duration::from_millis(minimum),
                        "redial after {:?}, expected at least {minimum}ms",
                        start.elapsed()
                    );
                    let up = ws::accept(
                        ws::Link::wsmux(tcp),
                        &app.cfg.credentials().token,
                        app.cfg.opts,
                        &mut ctx,
                    )
                    .await
                    .unwrap()
                    .admit(true, &mut ctx)
                    .await
                    .unwrap();
                    assert!(up.info.rejoining);
                    let (mut reader, mut writer) = up.framed().unwrap().split();
                    if minimum == 390 {
                        // Another carrier has little recovery time left. Its
                        // retry is already sleeping when this offset arrives.
                        let mut waiting =
                            pin!(client::retry_permit(&app.resume_retry, || async { Ok(()) }));
                        assert!(matches!(
                            either(&mut waiting, std::future::ready(())).await,
                            Side::Second(())
                        ));
                        assert_eq!(
                            sync(app.halt.token(), &mut reader, &mut writer, 0)
                                .await
                                .unwrap(),
                            Some(0)
                        );
                        timeout(Duration::from_secs(1), async {
                            while session.recovering() {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .unwrap();
                        assert_eq!(app.metrics.resumed.load(Relaxed), 1);
                        timeout(Duration::from_millis(100), waiting)
                            .await
                            .expect("waiting carrier slept through confirmed recovery")
                            .unwrap();
                        session.shutdown().await.unwrap();
                        break;
                    }
                    while !reader
                        .receive(&mut [0; 125], &mut ctx)
                        .await
                        .unwrap()
                        .message_end
                    {}
                    start = Instant::now();
                    writer
                        .send(Kind::Binary, true, &[0; 7], &mut ctx)
                        .await
                        .unwrap();
                }
            });
    }

    #[test]
    fn stopping_a_recovering_carrier_is_not_a_resume_failure() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = wsmux_pair("resume-cancellation").await;
                let generation = Generation::new();
                let server = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let client = app
                    .start(
                        client,
                        Role::Server,
                        &generation,
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                timeout(Duration::from_secs(3), async {
                    while server.recovering() || client.recovering() {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                app.resume_retry.lock().unwrap().failed(Instant::now());
                server.shutdown().await.unwrap();
                timeout(Duration::from_secs(3), async {
                    while !client.recovering() {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("client did not start recovery");
                client.shutdown().await.unwrap();
                assert_eq!(app.metrics.resume_failed.load(Relaxed), 0);
            });
    }

    #[test]
    fn ordinary_close_allows_replacement_before_and_after_sync() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                for active in [false, true] {
                    let (app, up, peer) = wsmux_pair("ordinary-close").await;
                    let ticket = up.info.ticket.unwrap();
                    let session = app
                        .start(
                            up,
                            Role::Client,
                            &Generation::new(),
                            None,
                            TcpPath::new(None),
                        )
                        .unwrap();
                    let (mut reader, mut writer) = peer.framed().unwrap().split();
                    let mut ctx = scope(app.halt.token(), 3);
                    let mut buf = [0; 125];
                    while !reader
                        .receive(&mut buf, &mut ctx)
                        .await
                        .unwrap()
                        .message_end
                    {}
                    if active {
                        let changed = app.carrier_changed.notified();
                        writer
                            .send(Kind::Binary, true, &[0; 8], &mut ctx)
                            .await
                            .unwrap();
                        timeout(Duration::from_secs(1), changed).await.unwrap();
                    }
                    writer.close(1001, "going away", &mut ctx).await.unwrap();
                    let reply = reader
                        .receive(&mut buf, &mut ctx)
                        .await
                        .expect("missing ordinary close reply");
                    assert_eq!(reply.kind, Kind::Close);
                    assert_eq!(ws::close_code(&buf[..reply.len]).unwrap(), Some(1001));
                    let (_, next, peer) = wsmux_pair("after-ordinary-close").await;
                    let (mut reader, mut writer) = peer.framed().unwrap().split();
                    let changed = app.carrier_changed.notified();
                    let slot = app.registry.0.lock().unwrap()[&ticket].clone();
                    slot.try_send((next.framed().unwrap(), None)).unwrap();
                    assert_eq!(
                        sync(app.halt.token(), &mut reader, &mut writer, 0)
                            .await
                            .unwrap(),
                        Some(0)
                    );
                    timeout(Duration::from_secs(1), changed).await.unwrap();
                    assert!(!session.recovering());
                    assert_eq!(app.metrics.resumed.load(Relaxed), 1);
                    session.shutdown().await.unwrap();
                }
            });
    }

    #[test]
    fn failed_initial_sync_releases_socket_while_waiting_for_replacement() {
        check_broken_socket_released("release-sync-socket", false);
    }

    #[test]
    fn failed_active_carrier_releases_socket_while_waiting_for_replacement() {
        check_broken_socket_released("release-active-socket", true);
    }

    fn check_broken_socket_released(label: &str, sync_first: bool) {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, up, peer) = wsmux_pair(label).await;
                let ticket = up.info.ticket.unwrap();
                let session = app
                    .start(
                        up,
                        Role::Client,
                        &Generation::new(),
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                let mut ctx = scope(app.halt.token(), 5);
                let mut buf = [0; 125];
                loop {
                    if reader
                        .receive(&mut buf, &mut ctx)
                        .await
                        .unwrap()
                        .message_end
                    {
                        break;
                    }
                }
                assert!(session.recovering());
                if sync_first {
                    let changed = app.carrier_changed.notified();
                    writer
                        .send(Kind::Binary, true, &[0; 8], &mut ctx)
                        .await
                        .unwrap();
                    timeout(Duration::from_secs(2), changed)
                        .await
                        .expect("initial synchronization did not finish");
                    assert!(!session.recovering());
                }
                // A short binary record fails both offset and active parsing.
                // Keep the peer open so we can observe TCP EOF directly.
                writer
                    .send(Kind::Binary, true, &[0], &mut ctx)
                    .await
                    .unwrap();
                let end = timeout(Duration::from_secs(1), async {
                    loop {
                        if let Err(error) = reader.receive(&mut buf, &mut ctx).await {
                            break error;
                        }
                    }
                })
                .await
                .expect("old socket stayed open while waiting for replacement");
                assert!(matches!(end, ws::Error::Truncated), "{end}");
                assert!(session.recovering());
                assert!(session.status().error.is_none());
                assert!(app.registry.0.lock().unwrap().contains_key(&ticket));
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn retiring_session_needs_an_uninterrupted_idle_interval_after_recovery() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (mut app, up, peer) = wsmux_pair("idle-after-recovery").await;
                let interval = Duration::from_secs(2);
                Arc::get_mut(&mut app).unwrap().cfg.drain_idle = interval;
                let generation = Generation::new();
                let path = TcpPath::new(None);
                let session = app
                    .start(up, Role::Client, &generation, None, path.clone())
                    .unwrap();
                let (mut reader, mut writer) = peer.framed().unwrap().split();
                let ready = app.carrier_changed.notified();
                sync(app.halt.token(), &mut reader, &mut writer, 0)
                    .await
                    .unwrap()
                    .expect("expected an initial offset");
                timeout(interval, ready).await.unwrap();
                tokio::time::pause();
                generation.retire(Duration::ZERO);
                let mut drain =
                    pin!(generation.drain(&app, &session, &path, std::future::pending()));
                assert!(timeout(Duration::ZERO, &mut drain).await.is_err());
                tokio::time::advance(interval / 2).await;
                // Both transitions occur between samples, without payload bytes.
                path.replace(None);
                path.replace(None);
                tokio::time::advance(interval / 2).await;
                assert!(
                    timeout(Duration::from_millis(10), &mut drain)
                        .await
                        .is_err()
                );
                assert!(!session.is_closed());
                timeout(interval, drain)
                    .await
                    .expect("idle session never expired");
                tokio::time::resume();
                session.shutdown().await.unwrap();
            });
    }

    #[test]
    fn reconnect_invalidates_old_scores_even_on_identical_addresses() {
        let addr = "127.0.0.1:8000".parse().unwrap();
        let pair = Some((addr, addr));
        let path = TcpPath::new(pair);
        path.penalty.store(4, Relaxed);
        path.loss_pressure.store(6, Relaxed);
        path.pacing_bytes_per_sec.store(8 << 20, Relaxed);
        path.replace(None);
        assert_eq!(path.loss_pressure.load(Relaxed), 0);
        assert_eq!(path.pacing_bytes_per_sec.load(Relaxed), 0);
        assert_eq!(path.penalty.load(Relaxed), 0);
        assert_eq!(path.socket.lock().unwrap().0, None);
        path.replace(pair);
        assert_eq!(*path.socket.lock().unwrap(), (pair, 2));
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
    fn blocked_delivery_releases_reverse_credit_without_advancing_rx() {
        let progress = Progress::new(0, 100);
        assert!(progress.publish_ack(500).unwrap());
        assert!(progress.needs_write(0, 100));
        assert!(!progress.publish_ack(500).unwrap());
        assert!(!progress.needs_write(500, 100));
        assert!(progress.publish_ack(499).is_err());
        assert_eq!(progress.ack.load(Relaxed), 500);
        assert_eq!(progress.received.load(Relaxed), 100);
        progress.received.store(99 + CREDIT_STEP, Relaxed);
        assert!(!progress.needs_write(500, 100));
        progress.received.store(100 + CREDIT_STEP, Relaxed);
        assert!(progress.needs_write(500, 100));
        let tx = Replay {
            base: 500,
            ..Default::default()
        };
        let mut bytes = Vec::new();
        tx.packet(&mut bytes, 500, 100);
        assert_eq!(bytes.len(), HEADER);
        assert_eq!(&bytes[8..], &100u64.to_be_bytes());
    }
    #[test]
    fn tiny_tail_is_balanced_without_changing_offsets() {
        for len in [16392, 16400, 16408] {
            let mut tx = Replay::default();
            tx.append(&vec![7; len]).unwrap();
            let mut header = [0; HEADER];
            let first = tx.parts(0, 0, 16384, &mut header).concat();
            assert_eq!(first.len(), HEADER + len / 2);
            let second = tx.parts((len / 2) as u64, 0, 16384, &mut header).concat();
            assert_eq!(&second[..8], &((len / 2) as u64).to_be_bytes());
            assert_eq!(second.len(), first.len());
        }
    }
    #[test]
    fn short_records_preserve_offsets_and_tail() {
        let mut tx = Replay::default();
        tx.append(&vec![1; CHUNK]).unwrap();
        let mut header = [0; HEADER];
        for cursor in (0..CHUNK).step_by(16384) {
            let record = tx.parts(cursor as u64, 42, 16384, &mut header).concat();
            assert_eq!(record.len(), HEADER + 16384);
            assert_eq!(&record[..8], &(cursor as u64).to_be_bytes());
            assert_eq!(&record[8..HEADER], &42u64.to_be_bytes());
        }
        assert_eq!(tx.bytes.len(), CHUNK);
    }
    #[test]
    fn clean_plain_batch_uses_one_record_and_can_resume_with_smaller_records() {
        let mut tx = Replay::default();
        let bytes: Vec<_> = (0..SEND_CHUNK).map(|n| n as u8).collect();
        tx.append(&bytes).unwrap();
        let mut header = [0; HEADER];
        let clean = plain_record(16400, SEND_CHUNK, 0, false);
        let first = tx.parts(0, 0, clean, &mut header).concat();
        assert_eq!(&first[HEADER..], bytes.as_slice());
        let mut cursor = 1000;
        tx.accept(cursor).unwrap();
        let mut tail = Vec::new();
        let busy = plain_record(16400, SEND_CHUNK, 0, true);
        while cursor < tx.end() {
            let frame = tx.parts(cursor, 0, busy, &mut header).concat();
            assert!((1..=16400).contains(&(frame.len() - HEADER)));
            assert_eq!(&frame[..8], &cursor.to_be_bytes());
            tail.extend_from_slice(&frame[HEADER..]);
            cursor += (frame.len() - HEADER) as u64;
        }
        assert_eq!(&tail, &bytes[1000..]);
        tx.accept(cursor).unwrap();
        tx.append(b"x").unwrap();
        assert_eq!(
            &tx.parts(cursor, 0, clean, &mut header).concat()[HEADER..],
            b"x"
        );
    }

    #[test]
    fn small_records_rearm_cold_replay_trimming_after_idle() {
        let mut tx = Replay::default();
        let mut last_bulk = None;
        for _ in 0..4 {
            tx.append(&[1; 4096]).unwrap();
            tx.observe_backlog(&mut last_bulk);
        }
        assert!(last_bulk.is_none());
        tx.append(&[2; 4096]).unwrap();
        tx.observe_backlog(&mut last_bulk);
        let armed = last_bulk.unwrap();
        tx.observe_backlog(&mut last_bulk);
        assert_eq!(last_bulk, Some(armed));
        tx.accept(16384).unwrap();
        tx.trim_cold();
        assert_eq!(tx.bytes.capacity(), 4096);
        assert!(tx.bytes.iter().all(|&b| b == 2));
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
    fn adaptive_window_bounds_large_budgets_and_preserves_small_ones() {
        for receive in [65536, 1 << 20, 4 << 20] {
            assert_eq!(sender_window(receive, true), replay_limit(receive));
        }
        assert_eq!(sender_window(8 << 20, true) + (132 << 10), 4 << 20);
        assert_eq!(sender_window(32 << 20, true) + (132 << 10), 4 << 20);
        assert_eq!(sender_window(8 << 20, false), 3 << 20);
    }

    #[test]
    fn large_replay_growth_preserves_wrapped_payload() {
        let mut tx = Replay::default();
        let chunk = vec![3; CHUNK];
        for _ in 0..64 {
            tx.append(&chunk).unwrap();
        }
        tx.accept((11 * CHUNK) as u64).unwrap();
        let tail = vec![9; CHUNK];
        for _ in 0..12 {
            tx.append(&tail).unwrap();
        }
        assert_eq!(tx.end(), (76 * CHUNK) as u64);
        assert!(tx.bytes.capacity() <= (4 << 20) + (512 << 10));
        assert!(tx.bytes.iter().take(53 * CHUNK).all(|&b| b == 3));
        assert!(tx.bytes.iter().skip(53 * CHUNK).all(|&b| b == 9));
    }

    #[test]
    fn replay_window_grows_with_budget_and_preserves_large_windows() {
        assert_eq!(replay_limit(65536), CHUNK);
        assert_eq!(replay_limit(1 << 20), 512 << 10);
        assert_eq!(replay_limit(4_129_776), 4_129_776 - (1 << 20));
        assert_eq!(replay_limit(7_456_540), 3 << 20);
        assert_eq!(replay_limit(8 << 20), 3 << 20);
        assert_eq!(replay_limit(24 << 20), 6 << 20);
        assert_eq!(replay_limit(32 << 20), (8 << 20) - (132 << 10));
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
            let n = frame.len() - HEADER;
            assert!((1..=SEND_CHUNK).contains(&n));
            assert_eq!(&frame[HEADER..], &payload[pos..pos + n]);
        }
        assert!(tx.accept(0).is_err());
        assert!(tx.accept(tx.end() + 1).is_err());
        tx.accept(tx.end()).unwrap();
        assert!(tx.bytes.is_empty());
    }
    #[test]
    fn replay_batch_copies_in_order_and_rejects_overflow_before_mutation() {
        let mut tx = Replay::default();
        tx.append(&[1; 64]).unwrap();
        tx.accept(48).unwrap();
        let parts = [&[2; 128][..], &[3; 512][..], &[4; 32][..]];
        tx.append_batch(parts.into_iter()).unwrap();
        assert_eq!(tx.bytes.len(), 688);
        let expected: Vec<_> = [&[1; 16][..], parts[0], parts[1], parts[2]].concat();
        assert!(tx.bytes.iter().copied().eq(expected));
        let mut overflow = Replay {
            base: u64::MAX - 2,
            last_stall: None,
            bytes: VecDeque::new(),
        };
        assert!(
            overflow
                .append_batch([&[5][..], &[6, 7][..]].into_iter())
                .is_err()
        );
        assert!(overflow.bytes.is_empty());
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
