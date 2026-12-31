use super::*;
use ring::rand::{SecureRandom, SystemRandom};
use rustls::pki_types::ServerName;
use std::borrow::Cow;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

// Keep each data dial within a single deadline, reserving time for later
// routes even when the first IP silently drops packets (BackPack #325).
type Candidate = (ws::Upgraded, Endpoints, Option<control::Maps>);

async fn dial(app: &App, path: &str, stop: Stop, first: usize) -> Result<(Candidate, usize)> {
    let single_wan = path == "/channel"
        && app.cfg.hubs.len() == 1
        && app.cfg.wan_fast
        && matches!(app.cfg.credentials().security, Security::WsMux);
    let dial = if single_wan {
        app.cfg.dial.min(4)
    } else {
        app.cfg.dial
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(dial);
    dial_with(app, path, stop, first, app.cfg.opts, deadline).await
}
#[derive(Default)]
struct ResumeRejections(AtomicUsize);

impl ResumeRejections {
    fn record(&self, err: Box<dyn Error + Send + Sync>) -> Box<dyn Error + Send + Sync> {
        if matches!(err.downcast_ref::<ws::Error>(), Some(ws::Error::Capacity)) {
            self.0.fetch_add(1, Relaxed);
            return ws::Error::Unavailable.into();
        }
        err
    }

    fn finish<T>(self, result: Result<T>, routes: usize) -> Result<T> {
        if result.is_err() && self.0.into_inner() == routes {
            return Err(ws::Error::Capacity.into());
        }
        result
    }
}

pub(super) async fn dial_with(
    app: &App,
    path: &str,
    stop: Stop,
    first: usize,
    opts: ws::Options,
    deadline: tokio::time::Instant,
) -> Result<(Candidate, usize)> {
    let hubs = &app.cfg.hubs;
    let control_rejoin = path == "/channel" && opts.rejoin.is_some();
    // TCP reachability does not imply a responsive WebSocket upgrade.
    // Give a second WSMux hub a chance before a short ingress TLS deadline.
    let fast_pair = hubs.len() > 1 && matches!(app.cfg.credentials().security, Security::WsMux);
    // Keep the alternate first on equal scores, but do not send a
    // recovering carrier back to a known payload black hole.
    let order = if control_rejoin {
        Some(
            app.metrics
                .rotation
                .lock()
                .unwrap()
                .rejoin_order(first, hubs.len()),
        )
    } else if fast_pair && matches!(path, "/channel" | "/tunnel/resume") {
        app.metrics
            .rotation
            .lock()
            .unwrap()
            .avoid_failed(first, hubs.len())
    } else {
        None
    };
    let mut offset = 0;
    let mut last = None;
    // A backup may connect to a different process. Its rejection cannot
    // invalidate a ticket on an unreachable route.
    let rejected = ResumeRejections::default();
    while offset < hubs.len() && !stop.requested() {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let left = deadline - now;
        let count = hubs.len() - offset;
        let (width, budget) = if control_rejoin || fast_pair {
            rejoin_batch(left, count, offset == 0)
        } else {
            batch(left, count, offset == 0)
        };
        let end = now + budget;
        let gate = UpgradeGate {
            deadline: (width == 2).then_some(end),
            fast_pair,
            ..Default::default()
        };
        let map_timeout = AtomicUsize::new(usize::MAX);
        let attempt = |pos: usize| {
            let map_timeout = &map_timeout;
            let index = order
                .as_ref()
                .map_or_else(|| (first + pos) % hubs.len(), |routes| routes[pos]);
            let gate = &gate;
            let rejected = &rejected;
            let stop = stop.clone();
            async move {
                let addr = hubs[index];
                let started = tokio::time::Instant::now();
                let mut stage = "tcp";
                let work = dial_peer(
                    app,
                    path,
                    scope(stop.clone(), app.cfg.dial),
                    addr,
                    opts,
                    gate,
                    &mut stage,
                );
                // Each staggered route owns a full TLS/WebSocket handshake.
                // Keep its state out of the nested deadline and generation futures.
                let result = within_deadline(end, Box::pin(work)).await;
                let reason = match &result {
                    Err(_) => "timeout",
                    Ok(Err(err)) => ops::failure_reason(err.as_ref()),
                    Ok(Ok(_)) => "ok",
                };
                if stage == "maps" && reason == "timeout" {
                    map_timeout.store(pos, Relaxed);
                }
                if !stop.requested() {
                    let mut routes = app.metrics.routes.lock().unwrap();
                    let counts = routes.entry(addr).or_default();
                    if reason == "ok" {
                        counts.success += 1;
                    } else if let Some((count, reason_count)) =
                        counts.failure(stage, reason, app.cfg.log)
                    {
                        drop(routes);
                        log_event!(
                            "{}",
                            serde_json::json!({"event":"route_failure","addr":addr,
                                "stage":stage,"reason":reason,"elapsed_ms":started.elapsed().as_millis(),
                                "count":count,"reason_count":reason_count})
                        );
                    }
                }
                match result {
                    Ok(Ok(up)) => Ok((up, index)),
                    Ok(Err(err)) if opts.rejoin.is_some() => Err(rejected.record(err)),
                    _ => Err(format!("{stage} {reason}").into()),
                }
            }
        };
        let mut result = if width == 2 {
            // Rejoining is about keeping an established generation. Give
            // the first ranked route a longer head start before a faster
            // but previously failed route can claim its replacement.
            let delay = if control_rejoin && offset == 0 {
                (budget / 2).min(Duration::from_millis(750))
            } else if fast_pair && path == "/channel" && offset == 0 && order.is_some() {
                (budget / 5).min(Duration::from_millis(75))
            } else {
                (budget / 5).min(Duration::from_millis(150))
            };
            relay::staggered(pin!(attempt(offset)), pin!(attempt(offset + 1)), delay).await
        } else {
            attempt(offset).await
        };
        // Both addresses may lead to one server. It can reject the second
        // upgrade until it observes the abandoned map exchange closing.
        // Retry only its sibling, once, inside the original pair deadline.
        let abandoned = map_timeout.load(Relaxed);
        if fast_pair && width == 2 && result.is_err() && abandoned != usize::MAX {
            let pause = Duration::from_millis(250);
            if tokio::time::Instant::now() + pause < end
                && stop.clone().until(sleep(pause)).await.is_ok()
                && tokio::time::Instant::now() < end
            {
                result = attempt(if abandoned == offset {
                    offset + 1
                } else {
                    offset
                })
                .await;
            }
        }
        offset += width;
        if let Ok((up, index)) = result {
            if path.starts_with("/tunnel") && index != first {
                app.metrics
                    .data_fallbacks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if app.cfg.log {
                    log_event!(
                        "{}",
                        serde_json::json!({"event":"data_fallback","addr":hubs[index]})
                    );
                }
            }
            return Ok((up, index));
        }
        last = result.err();
    }
    rejected.finish(
        Err(last.unwrap_or_else(|| "no available WSSMux route".into())),
        hubs.len(),
    )
}

fn rejoin_batch(left: Duration, count: usize, first: bool) -> (usize, Duration) {
    // Give the best two routes time for TCP, TLS and the upgrade.
    // Reserve half the window for any remaining fallbacks.
    if first && count > 1 {
        (2, if count == 2 { left } else { left / 2 })
    } else {
        batch(left, count, first)
    }
}

// When equal shares become too short, overlap at most two handshakes.
// Give the preferred pair more time while reserving half for later routes.
fn batch(left: Duration, count: usize, first: bool) -> (usize, Duration) {
    let share = left / count as u32;
    if count == 1 || share >= Duration::from_secs(1) {
        return (1, share);
    }
    let fair = left / count.div_ceil(2) as u32;
    // Repeatedly boosting every pair would starve the tail of a long list.
    let budget = if first {
        fair.max(Duration::from_secs(1).min(left / 2))
    } else {
        fair
    };
    (2, budget)
}

// Keep the primary identity when a backup route supplies the TCP address.
fn tls_identity(
    name: Option<&str>,
    primary: std::net::IpAddr,
) -> Result<(Cow<'_, str>, ServerName<'static>)> {
    match name {
        Some(host) => Ok((Cow::Borrowed(host), ServerName::try_from(host)?.to_owned())),
        None => Ok((Cow::Owned(primary.to_string()), primary.into())),
    }
}

fn host_with_port(name: &str, port: u16) -> String {
    name.parse().map_or_else(
        |_| format!("{name}:{port}"),
        |ip| std::net::SocketAddr::new(ip, port).to_string(),
    )
}

// Keep the TLS identity unchanged. Only the HTTP Host uses the route's port.
fn tls_host(name: Cow<'_, str>, port: u16) -> Cow<'_, str> {
    if port == 443 {
        name
    } else {
        Cow::Owned(host_with_port(&name, port))
    }
}

pub(super) struct Standby {
    link: ws::Link,
    host: String,
    endpoints: Endpoints,
    credentials: Weak<settings::Credentials>,
    hub: std::net::SocketAddr,
    started: tokio::time::Instant,
}

impl Standby {
    fn valid(&self, hub: std::net::SocketAddr, creds: &Arc<settings::Credentials>) -> bool {
        self.hub == hub
            && self.started.elapsed() < Duration::from_secs(3)
            && self.credentials.ptr_eq(&Arc::downgrade(creds))
    }
}

// Keep one published spare while its successor negotiates TLS. The dial
// uses the ordinary fresh handshake permit, leaving recovery capacity.
const RENEW_AFTER: Duration = Duration::from_millis(2400);

fn refresh_due(age: Duration, can_dial: bool) -> bool {
    can_dial && age >= RENEW_AFTER
}

#[test]
fn refresh_starts_before_expiry_only_on_an_active_path() {
    assert!(!refresh_due(Duration::from_millis(2399), true));
    assert!(refresh_due(Duration::from_millis(2400), true));
    assert!(!refresh_due(Duration::from_millis(2900), false));
    assert!(refresh_due(Duration::from_millis(2900), true));
}

async fn warm(app: &App) {
    let mut previous = 0u64;
    let mut next = tokio::time::Instant::now();
    loop {
        sleep(Duration::from_millis(100)).await;
        let now = tokio::time::Instant::now();
        let creds = app.cfg.credentials();
        let hub = app.cfg.hubs[0];
        let bytes = app
            .metrics
            .sent
            .load(Relaxed)
            .wrapping_add(app.metrics.received.load(Relaxed));
        let delta = bytes.saturating_sub(previous);
        previous = bytes;
        let can_dial =
            now >= next && delta >= 1 << 20 && !*app.pressure.borrow() && !app.in_maintenance();
        let mut expired = {
            let mut slot = app.standby.lock().unwrap();
            if let Some(s) = slot.as_ref().filter(|s| s.valid(hub, &creds)) {
                if !refresh_due(s.started.elapsed(), can_dial) {
                    continue;
                }
                // A concurrent recovery can still take this spare during prepare.
                None
            } else {
                slot.take()
            }
        };
        if can_dial
            && let Ok(_fresh) = app.fresh_handshakes.try_acquire()
            && let Ok(_permit) = app.handshakes.try_acquire()
        {
            next = now + RENEW_AFTER;
            let mut stage = "tcp";
            let mut ctx = scope(app.halt.token(), 2);
            if let Ok((link, host, endpoints, _)) =
                prepare(app, hub, &creds, &mut ctx, &mut stage).await
                && Arc::ptr_eq(&creds, &app.cfg.credentials())
                && !app.in_maintenance()
                && !*app.pressure.borrow()
            {
                let retired = app.standby.lock().unwrap().replace(Standby {
                    link,
                    host: host.into_owned(),
                    endpoints,
                    credentials: Arc::downgrade(&creds),
                    hub,
                    started: now,
                });
                expired = retired.or(expired);
                app.metrics.standby_opened.fetch_add(1, Relaxed);
            }
        }
        // Finish an unused handshake as a normal payload-free health probe.
        // Never send a token on a connection from a different credential generation.
        if let Some(s) = expired
            && Arc::ptr_eq(&creds, &app.cfg.credentials())
            && s.hub == hub
            && s.credentials.ptr_eq(&Arc::downgrade(&creds))
            && s.started.elapsed() < Duration::from_secs(4)
            && !app.in_maintenance()
        {
            let opts = ws::Options {
                probe_payload: false,
                ..app.cfg.opts
            };
            let mut ctx = scope(app.halt.token(), 1);
            let _ = ws::connect(s.link, &s.host, "/probe", &creds.token, opts, &mut ctx).await;
        }
    }
}

async fn prepare<'a>(
    app: &'a App,
    hub: std::net::SocketAddr,
    credentials: &settings::Credentials,
    ctx: &mut Scope,
    stage: &mut &'static str,
) -> Result<(ws::Link, Cow<'a, str>, Endpoints, Duration)> {
    let started = tokio::time::Instant::now();
    let tcp = Tcp::connect(hub, ctx).await?;
    let elapsed = started.elapsed();
    let endpoints = tcp.local_addr().ok().zip(tcp.peer_addr().ok());
    let (link, host) = match &credentials.security {
        Security::WsMux => {
            let port = hub.port();
            let host = match app.cfg.name.as_deref() {
                Some(name) => host_with_port(name, port),
                None => std::net::SocketAddr::new(hub.ip(), port).to_string(),
            };
            (ws::Link::wsmux(tcp), Cow::Owned(host))
        }
        Security::Dial(tls) => {
            *stage = "tls";
            let (host, identity) = tls_identity(app.cfg.name.as_deref(), app.cfg.hub.ip())?;
            let tls = tls.connect(tcp, identity, ctx).await?;
            // Optional pin is additive to full chain and identity validation.
            if let Some(pin) = credentials.pin {
                *stage = "pin";
                let leaf = tls
                    .state()
                    .peer_certificates()
                    .and_then(|chain| chain.first())
                    .ok_or(ops::Failure::MissingCertificate)?;
                if ring::digest::digest(&ring::digest::SHA256, leaf.as_ref()).as_ref() != pin {
                    return Err(ops::Failure::PinMismatch.into());
                }
            }
            (ws::Link::secure(tls, true)?, tls_host(host, hub.port()))
        }
        _ => unreachable!(),
    };
    Ok((link, host, endpoints, elapsed))
}

// Race two public OPTIONS challenges on one hub. Only the winner
// performs the probe upgrade. Neither candidate sends a resume ticket
// until the migration driver has independently verified the repair.
pub(super) async fn prepare_repair(
    app: &App,
    extra: bool,
    seconds: u64,
) -> Option<(Box<Standby>, Duration)> {
    if extra && (app.in_maintenance() || *app.pressure.borrow()) {
        return None;
    }
    // Only the staggered connection uses additional handshake capacity.
    let _permits = if extra {
        Some((
            app.fresh_handshakes.try_acquire().ok()?,
            app.handshakes.try_acquire().ok()?,
        ))
    } else {
        None
    };
    let credentials = app.cfg.credentials();
    let hub = app.cfg.hubs[0];
    let started = tokio::time::Instant::now();
    let mut ctx = scope(app.halt.token(), if extra { 1 } else { seconds });
    let mut stage = "tcp";
    let (mut link, host, endpoints, _) = prepare(app, hub, &credentials, &mut ctx, &mut stage)
        .await
        .ok()?;
    link.prepare_challenge(&host, &mut ctx).await.ok()?;
    Some((
        Box::new(Standby {
            link,
            host: host.into_owned(),
            endpoints,
            credentials: Arc::downgrade(&credentials),
            hub,
            started,
        }),
        started.elapsed(),
    ))
}

pub(super) async fn dial_peer(
    app: &App,
    path: &str,
    mut ctx: Scope,
    hub: std::net::SocketAddr,
    opts: ws::Options,
    gate: &UpgradeGate,
    stage: &mut &'static str,
) -> Result<Candidate> {
    #[cfg(feature = "diagnostics")]
    let started = std::time::Instant::now();
    let credentials = app.cfg.credentials();
    let spare = if path == "/probe" && gate.probe_start.is_some() {
        let candidate = gate
            .prepared
            .lock()
            .unwrap()
            .take()
            .ok_or("missing probe challenge")?;
        if !candidate.valid(hub, &credentials) {
            return Err("expired probe challenge".into());
        }
        Some(*candidate)
    } else if path == "/tunnel/resume" && opts.rejoin.is_some() {
        gate.prepared
            .lock()
            .unwrap()
            .take()
            .map(|s| *s)
            .filter(|s| s.started.elapsed() < Duration::from_secs(1))
            .or_else(|| app.standby.lock().unwrap().take())
            .filter(|s| s.valid(hub, &credentials))
    } else {
        None
    };
    let (mut link, host, endpoints, _connected) = if let Some(s) = spare {
        if path == "/tunnel/resume" {
            app.metrics.standby_taken.fetch_add(1, Relaxed);
        }
        (s.link, Cow::Owned(s.host), s.endpoints, Duration::ZERO)
    } else {
        prepare(app, hub, &credentials, &mut ctx, stage).await?
    };
    #[cfg(feature = "diagnostics")]
    let secured = started.elapsed();
    // A TCP-only standby cannot displace an operational primary.
    if gate.fast_pair || gate.probe_start.is_some() {
        *stage = "challenge";
        link.prepare_challenge(&host, &mut ctx).await?;
    }
    if let Some(clock) = &gate.probe_start {
        link = link.with_probe_push();
        let _ = clock.set(tokio::time::Instant::now());
    }
    // Only one contender may register a control or data channel at a time.
    *stage = "upgrade_queue";
    let _guard = gate.enter().await;
    *stage = "websocket";
    // Keep the alternate alive until the selected control route has
    // negotiated its maps. Share the original scope and batch deadline.
    let (upgraded, maps) = gate
        .upgrade(async {
            let mut up = ws::connect(link, &host, path, &credentials.token, opts, &mut ctx).await?;
            let maps = if path == "/channel" && opts.rejoin.is_none() && up.info.control_maps {
                *stage = "maps";
                let ws::Carrier::Framed(socket) = &mut up.carrier else {
                    return Err("unframed control socket".into());
                };
                let allow = app
                    .cfg
                    .allowed
                    .as_deref()
                    .ok_or("client targets required")?;
                Some(control::match_maps(socket, allow, &mut ctx).await?)
            } else {
                None
            };
            Ok((up, maps))
        })
        .await?;
    #[cfg(feature = "diagnostics")]
    if app.trace {
        trace_line!(
            "HANDSHAKE {} {} {} {}",
            u8::from(path == "/channel"),
            _connected.as_nanos(),
            secured.as_nanos(),
            started.elapsed().as_nanos()
        );
    }
    Ok((upgraded, endpoints, maps))
}
// All floor and on-demand dials on this control generation share a
// cooldown. A failed route does not count if a backup succeeds.
#[derive(Default)]
pub(super) struct UpgradeGate {
    probe_start: Option<std::sync::OnceLock<tokio::time::Instant>>,
    prepared: Mutex<Option<Box<Standby>>>,
    serial: tokio::sync::Mutex<()>,
    deadline: Option<tokio::time::Instant>,
    waiting: tokio::sync::Notify,
    fast_pair: bool,
}

impl UpgradeGate {
    pub(super) fn for_probe(challenge: Option<Box<Standby>>) -> Self {
        Self {
            probe_start: challenge.is_some().then(Default::default),
            prepared: Mutex::new(challenge),
            ..Default::default()
        }
    }

    pub(super) fn probe_sent(&self) -> Option<tokio::time::Instant> {
        self.probe_start.as_ref()?.get().copied()
    }

    pub(super) fn for_repair(prepared: Option<Box<Standby>>) -> Self {
        Self {
            prepared: Mutex::new(prepared),
            ..Default::default()
        }
    }

    async fn enter(&self) -> tokio::sync::MutexGuard<'_, ()> {
        if let Ok(guard) = self.serial.try_lock() {
            return guard;
        }
        // Both candidates are polled by staggered in one task. Leave no
        // stored permit that could cancel the fallback's own upgrade.
        self.waiting.notify_waiters();
        self.serial.lock().await
    }

    // Reserve the final third only while another route can still use it.
    // The outer batch deadline continues to bound both attempts.
    async fn upgrade<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let mut work = Box::pin(work);
        if let Some(end) = self.deadline {
            let waiting = self.waiting.notified();
            let left = end.saturating_duration_since(tokio::time::Instant::now());
            let share = left - left / 3;
            let share = if self.fast_pair {
                share.min(Duration::from_millis(750))
            } else {
                share
            };
            if let Ok(result) = timeout(share, &mut work).await {
                return result;
            }
            // A sibling still connecting over TCP or TLS cannot use the
            // serial upgrade slot yet. Yield only once it reaches the gate.
            return match either(work, waiting).await {
                Side::First(result) => result,
                Side::Second(()) => Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()),
            };
        }
        work.await
    }
}

fn jitter(ms: u64) -> u64 {
    let mut sample = [0; 2];
    if SystemRandom::new().fill(&mut sample).is_err() {
        return ms;
    }
    // Spread retries over the final fifth of the interval, even at the cap.
    ms - u64::from(u16::from_le_bytes(sample)) * (ms / 5) / u64::from(u16::MAX)
}

#[derive(Default)]
pub(super) struct Retry {
    next_route: Option<usize>,
    delay_ms: u64,
    next: Option<tokio::time::Instant>,
    stable_after: Option<tokio::time::Instant>,
    reopened: Arc<tokio::sync::Notify>,
}
impl Retry {
    pub(super) fn reset(&mut self) {
        std::mem::take(self).reopened.notify_waiters();
    }

    fn clear_if_stable(&mut self, now: tokio::time::Instant) {
        if self.stable_after.is_some_and(|due| now >= due) {
            self.reset();
        }
    }

    pub(super) fn failed(&mut self, now: tokio::time::Instant) {
        // A full pool may have made no reservations since the last recovery.
        self.clear_if_stable(now);
        self.stable_after = None;
        self.delay_ms = (self.delay_ms * 2).clamp(250, 2000);
        self.next = Some(now + Duration::from_millis(jitter(self.delay_ms)));
    }
    fn reserve(&mut self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.clear_if_stable(now);
        let at = self.next?;
        if at > now {
            return Some(at);
        }
        // Admit only one task per interval after a simultaneous outage.
        self.next = Some(now + Duration::from_millis(jitter(self.delay_ms)));
        None
    }

    fn wait_until(&self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let next = self.next?;
        let due = self.stable_after.map_or(next, |stable| stable.min(next));
        (due > now).then_some(due)
    }
}
pub(super) async fn retry_permit<T, F: Future<Output = Result<T>>>(
    retry: &Mutex<Retry>,
    acquire: impl Fn() -> F,
) -> Result<T> {
    loop {
        // Keep sleeping retries out of the shared handshake queue.
        // Subscribe under the same lock as the deadline check so a
        // successful recovery cannot race the start of this sleep.
        let wait = {
            let gate = retry.lock().unwrap();
            gate.wait_until(tokio::time::Instant::now())
                .map(|until| (until, gate.reopened.clone().notified_owned()))
        };
        if let Some((until, reopened)) = wait {
            let _ = either(tokio::time::sleep_until(until), reopened).await;
            continue;
        }
        // A failure can start a cooldown while we are queued. Reserve only
        // once the dial can start, and release all permits before sleeping.
        let permit = acquire().await?;
        if retry
            .lock()
            .unwrap()
            .reserve(tokio::time::Instant::now())
            .is_none()
        {
            return Ok(permit);
        }
        // Recheck the stability deadline as well as the next retry slot.
        drop(permit);
    }
}

async fn data(
    app: Arc<App>,
    epoch: Arc<Generation>,
    retry: &Mutex<Retry>,
    pairs: Arc<stripe::Pairs>,
) -> Result<()> {
    let mut stop = epoch.end.token();
    // Bound refill tasks independently of the handshake permits used by resume.
    let fresh = stop.until(app.fresh_handshakes.acquire()).await??;
    // A retiring carrier owns its slot until it drains. Never evict live
    // users just to refill the pool. Cancellation still follows the epoch.
    let (_carrier, setup) = stop
        .until(retry_permit(retry, || async {
            Ok((
                app.carriers.acquire().await?,
                app.handshakes.acquire().await?,
            ))
        }))
        .await??;
    app.record_slots();
    let preferred = app
        .metrics
        .preferred
        .load(std::sync::atomic::Ordering::Relaxed);
    let first = retry.lock().unwrap().next_route.unwrap_or_else(|| {
        if app.cfg.spread_routes {
            app.metrics
                .rotation
                .lock()
                .unwrap()
                .pick(preferred, app.cfg.hubs.len())
        } else {
            preferred
        }
    });
    let mut suffix = [0; 12];
    SystemRandom::new()
        .fill(&mut suffix)
        .map_err(|_| "entropy unavailable")?;
    // Release the two-route dial state once setup ends, even for long-lived carriers.
    let attempt = Box::pin(dial(
        &app,
        &prefixed_hex("/tunnel/", &suffix),
        stop.clone(),
        first,
    ))
    .await;
    if !stop.requested() {
        let mut gate = retry.lock().unwrap();
        if attempt.is_err() {
            gate.failed(tokio::time::Instant::now());
            gate.next_route = Some(next_start(first, None, app.cfg.hubs.len(), false));
        } else {
            gate.next_route = None;
        }
    }
    let ((up, endpoints, _), route) = attempt?;
    if stop.requested() {
        return Ok(());
    }
    drop(setup);
    drop(fresh);
    let established = tokio::time::Instant::now();
    #[cfg(feature = "diagnostics")]
    let init = std::time::Instant::now();
    let striped = up.info.stripe;
    let duplex = up.info.stripe_upload;
    let path = TcpPath::new(endpoints);
    let sess = app.start(up, Role::Server, &epoch, Some(route), path.clone())?;
    // A successful upgrade alone is insufficient during rapid flapping.
    // Reopen the gate after two seconds without a new setup failure.
    retry
        .lock()
        .unwrap()
        .stable_after
        .get_or_insert(established + Duration::from_secs(2));
    #[cfg(feature = "diagnostics")]
    if app.trace {
        trace_line!("SESSION {}", init.elapsed().as_nanos());
    }
    let mut tasks = JoinSet::new();
    let group = owner();
    loop {
        let accepted = if tasks.is_empty() {
            stop.until(sess.accept()).await
        } else {
            match stop.until(either(tasks.join_next(), sess.accept())).await {
                Ok(Side::First(done)) => {
                    if let Some(Err(e)) = done {
                        log_event!("relay panic {e}")
                    };
                    continue;
                }
                Ok(Side::Second(r)) => Ok(r),
                Err(_) => break,
            }
        };
        let Ok(Ok(stream)) = accepted else { break };
        if stop.requested() {
            stream.reset();
            break;
        }
        let Ok(permit) = app.users.clone().try_acquire_owned() else {
            app.metrics
                .capacity_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            stream.reset();
            continue;
        };
        if app.users.available_permits() == 0 {
            app.metrics.saturated.notify_one();
        }
        if app.in_maintenance() {
            app.metrics.maintenance_rejected.fetch_add(1, Relaxed);
            stream.reset();
            continue;
        }
        if !app.resources.admit() {
            app.metrics.capacity_rejected.fetch_add(1, Relaxed);
            stream.reset();
            continue;
        }
        let relay_app = app.clone();
        let incoming = stripe::Incoming {
            stream,
            _permit: permit,
            limit: tokio::time::Instant::now() + app.cfg.prelude_timeout,
        };
        let mut alive = group.token();
        let pairs = pairs.clone();
        app.pool.spawn(&mut tasks, true, async move {
            let app = relay_app;
            let token = alive.clone();
            let result = alive
                .until(pin!(stripe::serve(
                    &app, incoming, token, &pairs, striped, duplex,
                )))
                .await;
            if let Ok(Err(e)) = result {
                app.metrics
                    .connection_error("backend", e.as_ref(), app.cfg.log);
            }
        });
    }
    if !stop.requested() && established.elapsed() < Duration::from_secs(2) {
        retry.lock().unwrap().failed(tokio::time::Instant::now());
    }
    if stop.requested() {
        let drain = async {
            while let Some(done) = tasks.join_next().await {
                if let Err(e) = done {
                    log_event!("relay panic {e}");
                }
            }
            // A companion lane can be owned by the other carrier's relay
            // after its local pairing task has finished.
            while striped && sess.status().active != 0 {
                sleep(Duration::from_millis(50)).await;
            }
        };
        epoch.drain(&app, &sess, &path, drain).await;
    }
    group.request_stop();
    if let Some(error @ wssmux_smux::Error::ReceiveAccounting) = sess.status().error {
        app.metrics.connection_error("carrier", &error, app.cfg.log);
    }
    sess.shutdown().await?;
    finish(&mut tasks).await;
    Ok(())
}
// One owner for all generations. Only current IDs contribute to the
// refill goal. Completed tasks are reaped even during dial and backoff.
#[derive(Default)]
struct Carriers {
    tasks: JoinSet<()>,
    current: std::collections::HashSet<tokio::task::Id>,
}

impl Carriers {
    async fn reap(&mut self) -> bool {
        let id = match self.tasks.join_next_with_id().await {
            Some(Ok((id, ()))) => id,
            Some(Err(e)) => {
                log_event!("carrier panic {e}");
                e.id()
            }
            None => return std::future::pending().await,
        };
        self.current.remove(&id)
    }

    async fn during<F: Future>(&mut self, work: F) -> F::Output {
        let mut work = pin!(work);
        loop {
            if let Side::First(done) = either(&mut work, self.reap()).await {
                return done;
            }
        }
    }
}

// Rotate failed rounds too so each path can inherit unused time from fast refusals.
fn next_start(first: usize, active: Option<usize>, count: usize, primary_first: bool) -> usize {
    if primary_first {
        0
    } else {
        (active.unwrap_or(first) + 1) % count
    }
}

async fn generation(
    app: Arc<App>,
    first: &mut usize,
    delay: &mut u64,
    carriers: &mut Carriers,
) -> Result<()> {
    let authorization = app.cfg.credentials().authorization.clone();
    let attempt = carriers
        .during(pin!(dial(&app, "/channel", app.halt.token(), *first)))
        .await;
    *first = next_start(
        *first,
        attempt.as_ref().ok().map(|(_, i)| *i),
        app.cfg.hubs.len(),
        app.cfg.primary_first,
    );
    let ((up, _, maps), mut active) = attempt?;
    let peer = control::Peer::Server {
        heartbeat_3s: up.info.heartbeat_3s,
    };
    let ticket = up.info.ticket;
    let agreed = up.info.capacity;
    let sessions = agreed.map_or(app.cfg.sessions, |c| c.sessions);
    let floor = app.cfg.floor.min(sessions);
    let socket = up.framed()?;
    *app.metrics.control_maps.lock().unwrap() = maps;
    *app.metrics.agreed.lock().unwrap() = agreed;
    health::reset(&app, active);
    let restart_health = tokio::sync::Notify::new();
    let connected = tokio::time::Instant::now();
    app.report_peer(Some(app.cfg.hubs[active]));
    let (demand, mut rx) = mpsc::channel(sessions);
    let epoch = Generation::new();
    let retry = Arc::new(Mutex::new(Retry::default()));
    let pairs = Arc::new(stripe::Pairs::default());
    let pool = async {
        let mut goal = floor;
        loop {
            // At most one setup/refill task per current slot in addition
            // to the global carrier ceiling, including unjoined completions.
            while carriers.current.len() < goal
                && carriers.tasks.len() < carrier_limit(app.cfg.sessions) + sessions
            {
                let pairs = pairs.clone();
                let (app, epoch, retry) = (app.clone(), epoch.clone(), retry.clone());
                let handle = carriers.tasks.spawn(async move {
                    let mut stop = epoch.end.token();
                    let when = tokio::time::Instant::now();
                    if let Err(_e) = data(app, epoch, &retry, pairs).await {
                        #[cfg(feature = "diagnostics")]
                        log_event!("carrier ended {_e}");
                    }
                    let _ = stop
                        .until(tokio::time::sleep_until(when + Duration::from_millis(250)))
                        .await;
                });
                carriers.current.insert(handle.id());
            }
            match either(carriers.reap(), rx.recv()).await {
                Side::First(true) => goal = floor.max(carriers.current.len()),
                Side::First(false) => (),
                Side::Second(Some(())) => goal = (goal + 1).min(sessions),
                Side::Second(None) => break,
            }
        }
    };
    let work = async {
        let mut socket = socket;
        let mut requests = mpsc::channel(1).1;
        loop {
            let result = control::channel(
                &app,
                socket,
                &epoch.end,
                peer,
                &mut requests,
                demand.clone(),
                || {},
            )
            .await;
            let Some(id) = ticket else { return result };
            if result.is_ok() || app.halt.token().requested() {
                return result;
            }
            // The generation survives the handoff, but its control socket did not.
            app.report_peer(None);
            let opts = ws::Options {
                rejoin: Some(id),
                ..app.cfg.opts
            };
            // Leave half a second for the server's four-second handoff.
            let window = Duration::from_secs(app.cfg.dial).min(Duration::from_millis(3500));
            let deadline = tokio::time::Instant::now() + window;
            let Ok(((next, _, _), index)) =
                dial_with(&app, "/channel", app.halt.token(), active, opts, deadline).await
            else {
                return result;
            };
            if !next.info.rejoining || next.info.ticket != Some(id) || next.info.capacity != agreed
            {
                return result;
            }
            socket = next.framed()?;
            active = index;
            *first = next_start(active, None, app.cfg.hubs.len(), app.cfg.primary_first);
            health::reset(&app, active);
            restart_health.notify_one();
            app.report_peer(Some(app.cfg.hubs[active]));
        }
    };
    // Dropping the monitor cancels its pending probes with this epoch.
    let monitor = health::monitor(&app, epoch.end.token(), &restart_health);
    let background = either(pool, monitor);
    let result = match either(pin!(work), pin!(background)).await {
        Side::First(r) => r,
        _ => Ok(()),
    };
    // The local TCP close may precede the ingress observing it by an RTT.
    // Keep existing data listeners alive briefly for opens already dispatched
    // by that server. No user bytes are retried. Never delay a clean shutdown,
    // a protocol rejection, revocation or an explicit drain deadline.
    if app.cfg.drain.is_zero()
        && matches!(app.cfg.credentials().security, Security::WsMux)
        && result
            .as_ref()
            .is_err_and(|e| ops::failure_reason(e.as_ref()) == "closed")
    {
        app.report_peer(None);
        let _ = app
            .halt
            .token()
            .until(
                authorization
                    .token()
                    .until(sleep(Duration::from_millis(250))),
            )
            .await;
    }
    epoch.retire(app.cfg.drain);
    carriers.current.clear();
    if connected.elapsed() >= Duration::from_secs(30) {
        *delay = stable_retry_ms(
            app.cfg.wan_fast && matches!(app.cfg.credentials().security, Security::WsMux),
        );
    }
    *app.metrics.health.lock().unwrap() = serde_json::Value::Null;
    *app.metrics.agreed.lock().unwrap() = None;
    app.report_peer(None);
    *app.metrics.control_maps.lock().unwrap() = None;
    result
}

pub async fn connect(app: Arc<App>) -> Result<()> {
    if app.cfg.wan_fast
        && app.cfg.hubs.len() == 1
        && app.cfg.opts.resume
        && matches!(app.cfg.credentials().security, Security::Dial(_))
    {
        let result = match either(connect_loop(app.clone()), warm(&app)).await {
            Side::First(result) => result,
            Side::Second(()) => unreachable!(),
        };
        *app.standby.lock().unwrap() = None;
        result
    } else {
        connect_loop(app).await
    }
}

// Only the first fresh authenticated dial after a stable control generation
// gets a short delay. Repeated failures return to the ordinary backoff.
fn stable_retry_ms(plain_wan: bool) -> u64 {
    if plain_wan { 25 } else { 100 }
}

#[test]
fn quick_reconnect_does_not_accelerate_repeated_failures() {
    assert_eq!(stable_retry_ms(false), 100);
    assert_eq!(stable_retry_ms(true), 25);
    assert_eq!((2 * stable_retry_ms(true)).clamp(400, 10000), 400);
}

async fn connect_loop(app: Arc<App>) -> Result<()> {
    let mut stop = app.halt.token();
    let mut first = 0;
    let mut delay = 400;
    let cap = if (app.cfg.wan_fast || app.cfg.hubs.len() > 1)
        && matches!(app.cfg.credentials().security, Security::WsMux)
    {
        2000
    } else {
        10000
    };
    let mut carriers = Carriers::default();
    while !stop.requested() {
        if generation(app.clone(), &mut first, &mut delay, &mut carriers)
            .await
            .is_err()
            && !stop.requested()
            && app.cfg.log
        {
            log_event!(r#"{{"event":"control_retry"}}"#);
        }
        let _ = carriers
            .during(stop.until(sleep(Duration::from_millis(jitter(delay)))))
            .await;
        delay = (delay * 2).clamp(400, cap);
    }
    finish(&mut carriers.tasks).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_host_and_certificate_identity_match_the_original_text() {
        for primary in ["127.0.0.1", "::1", "::ffff:192.0.2.1"] {
            let ip = primary.parse().unwrap();
            for name in [
                None,
                Some("Test.local"),
                Some("192.0.2.4"),
                Some("2001:db8::1"),
            ] {
                let (host, identity) = tls_identity(name, ip).unwrap();
                let original = name.map(str::to_owned).unwrap_or_else(|| ip.to_string());
                assert_eq!(host, original);
                assert_eq!(identity, ServerName::try_from(original).unwrap());
                assert_eq!(matches!(host, Cow::Borrowed(_)), name.is_some());
            }
            assert!(tls_identity(Some("bad host"), ip).is_err());
        }
    }

    #[test]
    fn regression_tls_host_uses_route_port() {
        assert_eq!(tls_host("test.local".into(), 443), "test.local");
        assert_eq!(tls_host("test.local".into(), 8443), "test.local:8443");
        assert_eq!(tls_host("192.0.2.1".into(), 9443), "192.0.2.1:9443");
        assert_eq!(tls_host("2001:db8::1".into(), 8443), "[2001:db8::1]:8443");
    }

    #[test]
    fn resume_rejection_requires_every_route_and_success_still_wins() {
        for reverse in [true, false] {
            let mut errors: [Box<dyn Error + Send + Sync>; 2] =
                [ws::Error::Capacity.into(), "timeout".into()];
            if reverse {
                errors.reverse();
            }
            let rejected = ResumeRejections::default();
            let [first, last] = errors;
            drop(rejected.record(first));
            let last = rejected.record(last);
            assert!(!matches!(
                rejected
                    .finish::<()>(Err(last), 2)
                    .unwrap_err()
                    .downcast_ref::<ws::Error>(),
                Some(ws::Error::Capacity)
            ));
        }
        for routes in [1, 2] {
            let rejected = ResumeRejections::default();
            for _ in 0..routes {
                drop(rejected.record(ws::Error::Capacity.into()));
            }
            assert!(matches!(
                rejected
                    .finish::<()>(Err(ws::Error::Unavailable.into()), routes)
                    .unwrap_err()
                    .downcast_ref::<ws::Error>(),
                Some(ws::Error::Capacity)
            ));
        }
        let rejected = ResumeRejections::default();
        drop(rejected.record(ws::Error::Capacity.into()));
        assert!(rejected.finish(Ok(()), 2).is_ok());
    }

    #[test]
    fn control_rejoin_reserves_time_for_the_best_pair_and_remaining_routes() {
        let window = Duration::from_millis(3500);
        assert_eq!(rejoin_batch(window, 1, true), (1, window));
        assert_eq!(rejoin_batch(window, 2, true), (2, window));
        for routes in 3..=32 {
            let (width, budget) = rejoin_batch(window, routes, true);
            assert_eq!(width, 2);
            assert_eq!(budget, Duration::from_millis(1750));
            let (width, budget) = rejoin_batch(window - budget, routes - 2, false);
            assert!(width <= routes - 2 && budget <= window / 2);
        }
    }

    #[test]
    fn expired_route_does_not_start_a_staggered_attempt() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let end = tokio::time::Instant::now();
                let expired = within_deadline(end, async {
                    panic!("started a dial without remaining time");
                })
                .await;
                assert_eq!(expired.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
                let next = end + Duration::from_secs(1);
                assert_eq!(within_deadline(next, async { 42 }).await.unwrap(), 42);
            });
    }

    #[test]
    fn late_upgrade_cannot_win_an_expired_route_attempt() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (mut app, _, _) = resume::tests::wsmux_pair("late-upgrade").await;
                let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                let addr = listener.local_addr().unwrap();
                Arc::get_mut(&mut app).unwrap().cfg.hubs = vec![addr];
                let credentials = app.cfg.credentials();
                let mut ctx = scope(app.halt.token(), 5);
                let accept = async {
                    let tcp = listener.accept(&mut ctx).await.unwrap();
                    ws::accept(
                        ws::Link::wsmux(tcp),
                        &credentials.token,
                        app.cfg.opts,
                        &mut ctx,
                    )
                    .await
                    .unwrap()
                };
                let end = tokio::time::Instant::now() + Duration::from_secs(1);
                let mut attempt = pin!(dial_with(
                    &app,
                    "/channel",
                    app.halt.token(),
                    0,
                    app.cfg.opts,
                    end,
                ));
                let Side::Second(pending) = either(&mut attempt, accept).await else {
                    panic!("dial ended before admission");
                };
                let _peer = pending.admit(true, &mut ctx).await.unwrap();
                // Leave the reply readable but delay polling the dial past its deadline.
                sleep(Duration::from_millis(20)).await;
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(2)).await;
                let error = attempt.await.err().expect("late upgrade accepted");
                assert_eq!(error.to_string(), "websocket timeout");
                let routes = app.metrics.routes.lock().unwrap();
                assert_eq!(routes[&addr].success, 0);
                assert_eq!(routes[&addr].failed, 1);
            });
    }

    #[test]
    fn upgrade_yields_only_to_a_ready_route_and_preserves_the_batch_deadline() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                for (ready_ms, fast_pair) in [
                    (1000, false),
                    (2200, false),
                    (2800, false),
                    (150, true),
                    (1400, true),
                    (2800, true),
                ] {
                    let start = tokio::time::Instant::now();
                    let end = start + Duration::from_secs(3);
                    let gate = UpgradeGate {
                        deadline: Some(end),
                        fast_pair,
                        ..Default::default()
                    };
                    let primary = async {
                        let _guard = gate.enter().await;
                        gate.upgrade(async {
                            sleep(Duration::from_millis(2500)).await;
                            Ok("primary")
                        })
                        .await
                    };
                    let backup = async {
                        sleep(Duration::from_millis(ready_ms)).await;
                        let _guard = gate.enter().await;
                        gate.upgrade(async {
                            sleep(Duration::from_millis(100)).await;
                            Ok("backup")
                        })
                        .await
                    };
                    let result =
                        within_deadline(end, relay::staggered(primary, backup, Duration::ZERO))
                            .await
                            .unwrap()
                            .unwrap();
                    if ready_ms > 2500 {
                        assert_eq!(result, "primary");
                    } else {
                        assert_eq!(result, "backup");
                        let elapsed = start.elapsed().as_millis();
                        let expected =
                            ready_ms.max(if fast_pair { 750 } else { 2000 }) as u128 + 100;
                        assert!((expected..expected + 20).contains(&elapsed), "{elapsed}");
                    }
                }
            });
    }

    #[test]
    fn short_shares_overlap_without_extending_deadline() {
        assert_eq!(
            batch(Duration::from_secs(10), 32, true),
            (2, Duration::from_secs(1))
        );
        assert_eq!(
            batch(Duration::from_secs(10), 2, true),
            (1, Duration::from_secs(5))
        );
        let mut remaining = Duration::from_secs(10);
        for count in (2..=32).rev().step_by(2) {
            let (width, budget) = batch(remaining, count, count == 32);
            assert_eq!(width, 2);
            assert!(budget >= Duration::from_millis(600));
            remaining -= budget;
        }
        assert_eq!(remaining, Duration::ZERO);
        for count in 1..=32 {
            let left = Duration::from_millis(300);
            let (width, budget) = batch(left, count, true);
            assert!(width <= count && budget <= left);
            assert_eq!(width == count, budget == left);
        }
    }
    #[test]
    fn failed_round_rotates_and_pinned_primary_stays_first() {
        assert_eq!(next_start(0, None, 2, false), 1);
        assert_eq!(next_start(1, None, 2, false), 0);
        assert_eq!(next_start(0, Some(1), 3, false), 2);
        assert_eq!(next_start(0, None, 2, true), 0);
        assert_eq!(next_start(0, None, 1, false), 0);
    }
    #[test]
    fn queued_handshake_observes_stability_before_later_retry_slot() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let retry = Mutex::new(Retry::default());
                let slots = Semaphore::new(0);
                let mut waiting = pin!(retry_permit(&retry, || async {
                    Ok(slots.acquire().await?)
                }));
                assert!(matches!(
                    either(&mut waiting, std::future::ready(())).await,
                    Side::Second(())
                ));
                let now = tokio::time::Instant::now();
                {
                    let mut gate = retry.lock().unwrap();
                    gate.delay_ms = 2000;
                    gate.next = Some(now + Duration::from_secs(1));
                    gate.stable_after = Some(now + Duration::from_millis(100));
                }
                slots.add_permits(1);
                let _permit = timeout(Duration::from_millis(200), waiting)
                    .await
                    .expect("missed stability deadline")
                    .unwrap();
                assert!(now.elapsed() >= Duration::from_millis(100));
            });
    }

    #[test]
    fn retry_window_changes_while_waiting_for_a_permit() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let retry = Mutex::new(Retry::default());
                let slots = Semaphore::new(0);
                let acquire = || async { Ok(slots.acquire().await?) };
                let mut first = pin!(retry_permit(&retry, acquire));
                let mut second = pin!(retry_permit(&retry, acquire));
                for task in [&mut first, &mut second] {
                    assert!(matches!(
                        either(task, std::future::ready(())).await,
                        Side::Second(())
                    ));
                }
                retry.lock().unwrap().failed(tokio::time::Instant::now());
                slots.add_permits(2);
                for task in [&mut first, &mut second] {
                    assert!(matches!(
                        either(task, std::future::ready(())).await,
                        Side::Second(())
                    ));
                }
                assert_eq!(slots.available_permits(), 2);
                let _first = first.await.unwrap();
                let started = tokio::time::Instant::now();
                let _second = second.await.unwrap();
                assert!(started.elapsed() >= Duration::from_millis(200));
            });
    }

    #[test]
    fn retry_window_cancellation_neither_holds_slots_nor_spends_a_retry() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let retry = Mutex::new(Retry::default());
                retry.lock().unwrap().failed(tokio::time::Instant::now());
                let due = retry.lock().unwrap().next.unwrap();
                let carriers = Semaphore::new(1);
                let handshakes = Semaphore::new(0);
                let acquire =
                    || async { Ok((carriers.acquire().await?, handshakes.acquire().await?)) };
                {
                    let mut waiting = pin!(retry_permit(&retry, acquire));
                    assert!(matches!(
                        either(&mut waiting, std::future::ready(())).await,
                        Side::Second(())
                    ));
                    assert_eq!(carriers.available_permits(), 1);
                    tokio::time::sleep_until(due).await;
                    assert!(matches!(
                        either(&mut waiting, std::future::ready(())).await,
                        Side::Second(())
                    ));
                    assert_eq!(carriers.available_permits(), 0);
                }
                assert_eq!(carriers.available_permits(), 1);
                assert_eq!(retry.lock().unwrap().next, Some(due));
                handshakes.add_permits(1);
                assert!(matches!(
                    either(retry_permit(&retry, acquire), std::future::ready(())).await,
                    Side::First(Ok(_))
                ));
            });
    }

    #[test]
    fn retry_window_after_stability_starts_at_minimum_delay() {
        let now = tokio::time::Instant::now();
        let mut gate = Retry::default();
        for _ in 0..4 {
            gate.failed(now);
        }
        gate.stable_after = Some(now + Duration::from_secs(2));
        gate.failed(now + Duration::from_secs(10));
        assert_eq!(gate.delay_ms, 250);
    }

    #[test]
    fn stable_upgrade_restores_parallelism_but_flapping_does_not() {
        let mut gate = Retry::default();
        let now = tokio::time::Instant::now();
        gate.failed(now);
        gate.stable_after = Some(now + Duration::from_secs(2));
        gate.failed(now + Duration::from_secs(1));
        assert!(gate.stable_after.is_none());
        let stable = now + Duration::from_secs(4);
        gate.stable_after = Some(stable);
        assert!(gate.reserve(stable).is_none());
        assert!(gate.next.is_none());
    }

    #[test]
    fn failure_gate_caps_and_spaces_competing_dials() {
        let mut retry = Retry::default();
        let mut now = tokio::time::Instant::now();
        assert_eq!(retry.reserve(now), None);
        for ms in [250, 500, 1000, 2000, 2000] {
            retry.failed(now);
            let due = now + Duration::from_millis(ms);
            let reserved = retry.reserve(now).unwrap();
            assert!(reserved <= due && reserved >= now + Duration::from_millis(ms * 4 / 5));
            now = reserved;
            assert_eq!(retry.reserve(now), None);
            assert!(retry.reserve(now).is_some());
        }
    }
}
