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
#[derive(Default)]
struct Retry {
    delay_ms: u64,
    next: Option<tokio::time::Instant>,
}
impl Retry {
    fn failed(&mut self, now: tokio::time::Instant) {
        self.delay_ms = (self.delay_ms * 2).clamp(250, 2000);
        self.next = Some(now + Duration::from_millis(self.delay_ms));
    }
    fn reserve(&mut self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let at = self.next?;
        if at > now {
            return Some(at);
        }
        // Admit only one task per interval after a simultaneous outage.
        self.next = Some(now + Duration::from_millis(self.delay_ms));
        None
    }
}
async fn data(
    app: Arc<App>,
    mut stop: Stop,
    retry: &Mutex<Retry>,
    pairs: Arc<stripe::Pairs>,
) -> Result<()> {
    loop {
        let until = retry.lock().unwrap().reserve(tokio::time::Instant::now());
        let Some(until) = until else { break };
        stop.until(tokio::time::sleep_until(until)).await?;
    }
    let first = app
        .metrics
        .preferred
        .load(std::sync::atomic::Ordering::Relaxed);
    let mut suffix = [0; 12];
    SystemRandom::new()
        .fill(&mut suffix)
        .map_err(|_| "entropy unavailable")?;
    let name = suffix
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect::<String>();
    let attempt = dial(&app, &format!("/tunnel/{name}"), stop.clone(), first).await;
    if attempt.is_err() && !stop.requested() {
        retry.lock().unwrap().failed(tokio::time::Instant::now());
    }
    let (up, _) = attempt?;
    *retry.lock().unwrap() = Retry::default();
    #[cfg(feature = "diagnostics")]
    let init = std::time::Instant::now();
    let striped = up.info.stripe;
    let sess = app.start(up, Role::Server)?;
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
                .until(stripe::serve(&app, stream, permit, token, &pairs, striped))
                .await;
            if let Ok(Err(_e)) = result {
                #[cfg(feature = "diagnostics")]
                eprintln!("backend ended {_e}");
            }
        });
    }
    group.request_stop();
    sess.shutdown().await?;
    finish(&mut tasks).await;
    Ok(())
}
async fn generation(app: Arc<App>, first: &mut usize, delay: &mut u64) -> Result<()> {
    let (up, active) = dial(&app, "/channel", app.halt.token(), *first).await?;
    // Only advance after losing this control generation (BackPack #324).
    *first = if app.cfg.primary_first {
        0
    } else {
        (active + 1) % app.cfg.hubs.len()
    };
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
    let mut tasks = JoinSet::new();
    let epoch = owner();
    let retry = Arc::new(Mutex::new(Retry::default()));
    let pairs = Arc::new(stripe::Pairs::default());
    let pool = async {
        let mut goal = floor;
        loop {
            while tasks.len() < goal {
                let pairs = pairs.clone();
                let (app, stop, retry) = (app.clone(), epoch.token(), retry.clone());
                tasks.spawn(async move {
                    let when = tokio::time::Instant::now();
                    if let Err(_e) = data(app, stop.clone(), &retry, pairs).await {
                        #[cfg(feature = "diagnostics")]
                        eprintln!("carrier ended {_e}");
                    }
                    let _ = stop
                        .clone()
                        .until(tokio::time::sleep_until(when + Duration::from_millis(250)))
                        .await;
                });
            }
            match either(tasks.join_next(), rx.recv()).await {
                Side::First(done) => {
                    if let Some(Err(e)) = done {
                        eprintln!("carrier panic {e}")
                    }
                    goal = floor.max(tasks.len())
                }
                Side::Second(Some(())) => goal = (goal + 1).min(sessions),
                Side::Second(None) => break,
            }
        }
    };
    let work = control::channel(&app, socket, &epoch, peer, mpsc::channel(1).1, demand);
    // Dropping the monitor cancels its pending probes with this epoch.
    let result = match either(work, either(pool, health::monitor(&app, epoch.token()))).await {
        Side::First(r) => r,
        _ => Ok(()),
    };
    if connected.elapsed() >= Duration::from_secs(30) {
        *delay = 100;
    }
    *app.metrics.health.lock().unwrap() = serde_json::Value::Null;
    *app.metrics.agreed.lock().unwrap() = None;
    app.report_peer(None);
    epoch.request_stop();
    finish(&mut tasks).await;
    result
}

pub async fn connect(app: Arc<App>) -> Result<()> {
    let mut stop = app.halt.token();
    let mut first = 0;
    let mut delay = 400;
    while !stop.requested() {
        if generation(app.clone(), &mut first, &mut delay)
            .await
            .is_err()
            && !stop.requested()
            && app.cfg.log
        {
            eprintln!(r#"{{"event":"control_retry"}}"#);
        }
        let _ = stop.until(sleep(Duration::from_millis(delay))).await;
        delay = (delay * 2).clamp(400, 10000);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failure_gate_caps_and_spaces_competing_dials() {
        let mut retry = Retry::default();
        let mut now = tokio::time::Instant::now();
        assert_eq!(retry.reserve(now), None);
        for ms in [250, 500, 1000, 2000, 2000] {
            retry.failed(now);
            let due = now + Duration::from_millis(ms);
            assert_eq!(retry.reserve(now), Some(due));
            now = due;
            assert_eq!(retry.reserve(now), None);
            assert!(retry.reserve(now).is_some());
        }
    }
}
