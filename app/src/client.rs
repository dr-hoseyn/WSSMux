use super::*;
use ring::rand::{SecureRandom, SystemRandom};
// Keep each data dial within a single deadline, reserving time for later
// routes even when the first IP silently drops packets (BackPack #325).
pub async fn dial(
    app: &App,
    path: &str,
    stop: Stop,
    first: usize,
) -> Result<(ws::Upgraded, usize)> {
    let hubs = &app.cfg.hubs;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(app.cfg.dial);
    for offset in 0..hubs.len() {
        if stop.requested() {
            break;
        }
        let index = (first + offset) % hubs.len();
        let budget = deadline.saturating_duration_since(tokio::time::Instant::now())
            / (hubs.len() - offset) as u32;
        let attempt = dial_peer(app, path, stop.clone(), hubs[index]);
        let result = timeout(budget, attempt).await;
        if !stop.requested() {
            let mut routes = app.metrics.routes.lock().unwrap();
            let counts = routes.entry(hubs[index]).or_default();
            if matches!(result, Ok(Ok(_))) {
                counts.success += 1;
            } else {
                counts.failed += 1;
            }
        }
        if let Ok(Ok(up)) = result {
            if path.starts_with("/tunnel") && index != first {
                app.metrics
                    .data_fallbacks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if app.cfg.log {
                    eprintln!(
                        "{}",
                        serde_json::json!({"event":"data_fallback","addr":hubs[index]})
                    );
                }
            }
            return Ok((up, index));
        }
    }
    Err("no available WSSMux route".into())
}

pub(super) async fn dial_peer(
    app: &App,
    path: &str,
    stop: Stop,
    hub: std::net::SocketAddr,
) -> Result<ws::Upgraded> {
    let mut ctx = scope(stop, app.cfg.dial);
    #[cfg(feature = "diagnostics")]
    let started = std::time::Instant::now();
    let tcp = Tcp::connect(hub, &mut ctx).await?;
    #[cfg(feature = "diagnostics")]
    let connected = started.elapsed();
    let link = match &app.cfg.security {
        Security::Dial(tls) => {
            let name = app.cfg.name.clone().try_into()?;
            let tls = tls.connect(tcp, name, &mut ctx).await?;
            // Optional pin is additive to full chain and identity validation.
            if let Some(pin) = app.cfg.pin {
                let leaf = tls
                    .state()
                    .peer_certificates()
                    .and_then(|chain| chain.first())
                    .ok_or("missing TLS leaf")?;
                if ring::digest::digest(&ring::digest::SHA256, leaf.as_ref()).as_ref() != pin {
                    return Err("server certificate pin mismatch".into());
                }
            }
            ws::Link::secure(tls, true)?
        }
        _ => unreachable!(),
    };
    #[cfg(feature = "diagnostics")]
    let secured = started.elapsed();
    let upgraded = ws::connect(
        link,
        &app.cfg.name,
        path,
        &app.cfg.token,
        app.cfg.opts,
        &mut ctx,
    )
    .await?;
    #[cfg(feature = "diagnostics")]
    if app.trace {
        println!(
            "HANDSHAKE {} {} {} {}",
            u8::from(path == "/channel"),
            connected.as_nanos(),
            secured.as_nanos(),
            started.elapsed().as_nanos()
        );
    }
    Ok(upgraded)
}
// All floor and on-demand dials on this control generation share a
// cooldown. A failed route does not count if a backup succeeds.
fn jitter(ms: u64) -> u64 {
    let mut sample = [0; 2];
    if SystemRandom::new().fill(&mut sample).is_err() {
        return ms;
    }
    // Spread retries over the final fifth of the interval, even at the cap.
    ms - u64::from(u16::from_le_bytes(sample)) * (ms / 5) / u64::from(u16::MAX)
}

#[derive(Default)]
struct Retry {
    next_route: Option<usize>,
    delay_ms: u64,
    next: Option<tokio::time::Instant>,
    stable_after: Option<tokio::time::Instant>,
}
impl Retry {
    fn failed(&mut self, now: tokio::time::Instant) {
        self.stable_after = None;
        self.delay_ms = (self.delay_ms * 2).clamp(250, 2000);
        self.next = Some(now + Duration::from_millis(jitter(self.delay_ms)));
    }
    fn reserve(&mut self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let at = self.next?;
        if self.stable_after.is_some_and(|due| now >= due) {
            *self = Self::default();
            return None;
        }
        if at > now {
            return Some(at);
        }
        // Admit only one task per interval after a simultaneous outage.
        self.next = Some(now + Duration::from_millis(jitter(self.delay_ms)));
        None
    }
}
async fn data(
    app: Arc<App>,
    epoch: Arc<Generation>,
    retry: &Mutex<Retry>,
    pairs: Arc<stripe::Pairs>,
) -> Result<()> {
    let mut stop = epoch.end.token();
    let setup = stop.until(app.handshakes.acquire()).await??;
    loop {
        let until = retry.lock().unwrap().reserve(tokio::time::Instant::now());
        let Some(until) = until else { break };
        stop.until(tokio::time::sleep_until(until)).await?;
    }
    // Give idle carriers time to return their permits. Keep the same
    // semaphore waiter so a floor refill cannot jump ahead in the queue.
    let mut permit = pin!(app.carriers.acquire());
    let _carrier = match stop.until(timeout(SLOT_GRACE, &mut permit)).await? {
        Ok(result) => result?,
        Err(_) => {
            app.make_room();
            stop.until(permit).await??
        }
    };
    app.record_slots();
    let preferred = app
        .metrics
        .preferred
        .load(std::sync::atomic::Ordering::Relaxed);
    let first = retry.lock().unwrap().next_route.unwrap_or(preferred);
    let mut suffix = [0; 12];
    SystemRandom::new()
        .fill(&mut suffix)
        .map_err(|_| "entropy unavailable")?;
    let name = suffix
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect::<String>();
    let attempt = dial(&app, &format!("/tunnel/{name}"), stop.clone(), first).await;
    if !stop.requested() {
        let mut gate = retry.lock().unwrap();
        if attempt.is_err() {
            gate.failed(tokio::time::Instant::now());
            gate.next_route = Some(next_start(first, None, app.cfg.hubs.len(), false));
        } else {
            gate.next_route = None;
        }
    }
    let (up, route) = attempt?;
    if stop.requested() {
        return Ok(());
    }
    drop(setup);
    let established = tokio::time::Instant::now();
    #[cfg(feature = "diagnostics")]
    let init = std::time::Instant::now();
    let striped = up.info.stripe;
    let duplex = up.info.stripe_upload;
    let sess = app.start(up, Role::Server, &epoch, Some(route))?;
    // A successful upgrade alone is insufficient during rapid flapping.
    // Reopen the gate after two seconds without a new setup failure.
    retry
        .lock()
        .unwrap()
        .stable_after
        .get_or_insert(established + Duration::from_secs(2));
    #[cfg(feature = "diagnostics")]
    if app.trace {
        println!("SESSION {}", init.elapsed().as_nanos());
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
                        eprintln!("relay panic {e}")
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
                .rejected_users
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            stream.reset();
            continue;
        };
        let app = app.clone();
        let mut alive = group.token();
        let pairs = pairs.clone();
        tasks.spawn(async move {
            let token = alive.clone();
            let result = alive
                .until(stripe::serve(
                    &app, stream, permit, token, &pairs, striped, duplex,
                ))
                .await;
            if let Ok(Err(_e)) = result {
                app.metrics.connection_error("backend", app.cfg.log);
                #[cfg(feature = "diagnostics")]
                eprintln!("backend ended {_e}");
            }
        });
    }
    if !stop.requested() && established.elapsed() < Duration::from_secs(2) {
        retry.lock().unwrap().failed(tokio::time::Instant::now());
    }
    if stop.requested() && (!tasks.is_empty() || striped) {
        let drain = async {
            while let Some(done) = tasks.join_next().await {
                if let Err(e) = done {
                    eprintln!("relay panic {e}");
                }
            }
            // A companion lane can be owned by the other carrier's relay
            // after its local pairing task has finished.
            while striped && sess.status().active != 0 {
                sleep(Duration::from_millis(50)).await;
            }
        };
        epoch.drain(&app, &sess, drain).await;
    }
    group.request_stop();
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
                eprintln!("carrier panic {e}");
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
    let attempt = carriers
        .during(dial(&app, "/channel", app.halt.token(), *first))
        .await;
    *first = next_start(
        *first,
        attempt.as_ref().ok().map(|(_, i)| *i),
        app.cfg.hubs.len(),
        app.cfg.primary_first,
    );
    let (up, active) = attempt?;
    let peer = control::Peer::Server {
        heartbeat_3s: up.info.heartbeat_3s,
    };
    let agreed = up.info.capacity;
    let sessions = agreed.map_or(app.cfg.sessions, |c| c.sessions);
    let floor = app.cfg.floor.min(sessions);
    let socket = up.framed()?;
    *app.metrics.agreed.lock().unwrap() = agreed;
    health::prefer(&app, active, "control");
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
                        eprintln!("carrier ended {_e}");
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
    let work = control::channel(&app, socket, &epoch.end, peer, mpsc::channel(1).1, demand);
    // Dropping the monitor cancels its pending probes with this epoch.
    let result = match either(work, either(pool, health::monitor(&app, epoch.end.token()))).await {
        Side::First(r) => r,
        _ => Ok(()),
    };
    epoch.retire(app.cfg.drain);
    carriers.current.clear();
    if connected.elapsed() >= Duration::from_secs(30) {
        *delay = 100;
    }
    *app.metrics.health.lock().unwrap() = serde_json::Value::Null;
    *app.metrics.agreed.lock().unwrap() = None;
    app.report_peer(None);
    result
}

pub async fn connect(app: Arc<App>) -> Result<()> {
    let mut stop = app.halt.token();
    let mut first = 0;
    let mut delay = 400;
    let mut carriers = Carriers::default();
    while !stop.requested() {
        if generation(app.clone(), &mut first, &mut delay, &mut carriers)
            .await
            .is_err()
            && !stop.requested()
            && app.cfg.log
        {
            eprintln!(r#"{{"event":"control_retry"}}"#);
        }
        let _ = carriers
            .during(stop.until(sleep(Duration::from_millis(jitter(delay)))))
            .await;
        delay = (delay * 2).clamp(400, 10000);
    }
    finish(&mut carriers.tasks).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_round_rotates_and_pinned_primary_stays_first() {
        assert_eq!(next_start(0, None, 2, false), 1);
        assert_eq!(next_start(1, None, 2, false), 0);
        assert_eq!(next_start(0, Some(1), 3, false), 2);
        assert_eq!(next_start(0, None, 2, true), 0);
        assert_eq!(next_start(0, None, 1, false), 0);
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
