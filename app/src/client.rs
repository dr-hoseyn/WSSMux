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
async fn data(app: Arc<App>, mut stop: Stop, first: usize) -> Result<()> {
    let mut suffix = [0; 12];
    SystemRandom::new()
        .fill(&mut suffix)
        .map_err(|_| "entropy unavailable")?;
    let name = suffix
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect::<String>();
    let (up, _) = dial(&app, &format!("/tunnel/{name}"), stop.clone(), first).await?;
    #[cfg(feature = "diagnostics")]
    let init = std::time::Instant::now();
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
            stream.reset();
            continue;
        };
        let app = app.clone();
        let mut alive = group.token();
        tasks.spawn(async move {
            let _lease = permit;
            let token = alive.clone();
            let result = alive
                .until(async { relay::backend(&app, &stream, token).await })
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
async fn generation(app: Arc<App>, first: &mut usize) -> Result<()> {
    let (up, active) = dial(&app, "/channel", app.halt.token(), *first).await?;
    // Only advance after losing this control generation (BackPack #324).
    *first = (active + 1) % app.cfg.hubs.len();
    let peer = control::Peer::Server {
        heartbeat_3s: up.info.heartbeat_3s,
    };
    let socket = up.framed()?;
    health::prefer(&app, active, "control");
    app.report_peer(Some(app.cfg.hubs[active]));
    let (demand, mut rx) = mpsc::channel(app.cfg.sessions);
    let mut tasks = JoinSet::new();
    let epoch = owner();
    let pool = async {
        let mut goal = app.cfg.floor;
        loop {
            while tasks.len() < goal {
                let (app, stop) = (app.clone(), epoch.token());
                tasks.spawn(async move {
                    let when = tokio::time::Instant::now();
                    let first = app
                        .metrics
                        .preferred
                        .load(std::sync::atomic::Ordering::Relaxed);
                    if let Err(_e) = data(app, stop.clone(), first).await {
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
                    goal = app.cfg.floor.max(tasks.len())
                }
                Side::Second(Some(())) => goal = (goal + 1).min(app.cfg.sessions),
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
        let start = tokio::time::Instant::now();
        if generation(app.clone(), &mut first).await.is_err() && !stop.requested() && app.cfg.log {
            eprintln!(r#"{{"event":"control_retry"}}"#);
        }
        if start.elapsed() >= Duration::from_secs(30) {
            delay = 400
        }
        let _ = stop.until(sleep(Duration::from_millis(delay))).await;
        delay = (delay * 2).min(10000);
    }
    Ok(())
}
