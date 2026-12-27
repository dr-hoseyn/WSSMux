use super::*;
use std::net::SocketAddr;
#[derive(Clone, Copy)]
pub enum Peer {
    Client { heartbeat_3s: bool },
    Server { heartbeat_3s: bool },
}

impl Peer {
    fn timing(&self, managed: bool, silence: u64) -> (u64, u64) {
        // Only shorten the deadline when both peers explicitly agreed.
        // Older hubs can use a 40s interval even after a fast first beat.
        match self {
            Self::Client { heartbeat_3s: true } | Self::Server { heartbeat_3s: true } => {
                (3, silence)
            }
            Self::Server { .. } if managed => (10, 100),
            _ => (10, 30),
        }
    }
}

// Only negotiated on a fresh, authenticated control connection. Compare
// digests of the canonical target strings so the exchange has a fixed bound.
const MAP_DIGEST_BYTES: usize = 32;
const MAP_CHUNK_BYTES: usize = 1024;

#[derive(Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub(super) struct Maps {
    pub unmatched: Vec<usize>,
    pub allowed: Vec<usize>,
}

// Reader::receive needs room for an interleaved control frame even
// after a full chunk if the final continuation is empty.
const MAP_BUFFER_BYTES: usize = MAP_CHUNK_BYTES + 125;

async fn map_message<'a>(
    socket: &mut ws::Socket,
    ctx: &mut Scope,
    buffer: &'a mut [u8; MAP_BUFFER_BYTES],
) -> Result<&'a [u8]> {
    let mut len = 0;
    loop {
        let part = socket.next(&mut buffer[len..], ctx).await?;
        match part.kind {
            Kind::Binary => {
                len += part.len;
                if len > MAP_CHUNK_BYTES {
                    return Err("control map message too large".into());
                }
                if part.message_end {
                    return Ok(&buffer[..len]);
                }
            }
            Kind::Ping | Kind::Pong => {}
            _ => return Err("invalid control map message".into()),
        }
    }
}

fn target_digest(target: &str) -> [u8; MAP_DIGEST_BYTES] {
    ring::digest::digest(&ring::digest::SHA256, target.as_bytes())
        .as_ref()
        .try_into()
        .expect("SHA-256 digest width")
}

pub(super) async fn offer_maps(
    socket: &mut ws::Socket,
    maps: &[(SocketAddr, String)],
    ctx: &mut Scope,
) -> Result<Maps> {
    let mut buffer = [0; MAP_BUFFER_BYTES];
    for chunk in maps.chunks(MAP_CHUNK_BYTES / MAP_DIGEST_BYTES) {
        let payload = &mut buffer[..chunk.len() * MAP_DIGEST_BYTES];
        let (digests, _) = payload.as_chunks_mut::<MAP_DIGEST_BYTES>();
        for (dst, (_, target)) in digests.iter_mut().zip(chunk) {
            *dst = target_digest(target);
        }
        socket.writer.send(Kind::Binary, true, payload, ctx).await?;
    }
    socket.writer.send(Kind::Binary, true, &[], ctx).await?;
    let reply = map_message(socket, ctx, &mut buffer).await?;
    if reply.len() != maps.len() || reply.iter().any(|&matched| matched > 1) {
        return Err("invalid control map reply".into());
    }
    Ok(Maps {
        unmatched: reply
            .iter()
            .enumerate()
            .filter_map(|(i, &v)| (v == 0).then_some(i))
            .collect(),
        allowed: Vec::new(),
    })
}

pub(super) async fn match_maps(
    socket: &mut ws::Socket,
    allow: &[String],
    ctx: &mut Scope,
) -> Result<Maps> {
    let allowed: std::collections::HashMap<_, _> = allow
        .iter()
        .enumerate()
        .map(|(index, target)| (target_digest(target), index))
        .collect();
    let mut result = Maps::default();
    let mut reply = Vec::new();
    let mut buffer = [0; MAP_BUFFER_BYTES];
    loop {
        let message = map_message(socket, ctx, &mut buffer).await?;
        if message.is_empty() {
            break;
        }
        let (chunks, remainder) = message.as_chunks::<MAP_DIGEST_BYTES>();
        if !remainder.is_empty() || reply.len() + chunks.len() > settings::MAX_MAPS {
            return Err("invalid control map offer".into());
        }
        for digest in chunks {
            if let Some(&index) = allowed.get(digest) {
                result.allowed.push(index);
                reply.push(1);
            } else {
                result.unmatched.push(reply.len());
                reply.push(0);
            }
        }
    }
    if reply.is_empty() {
        return Err("empty control map offer".into());
    }
    result.allowed.sort_unstable();
    result.allowed.dedup();
    socket.writer.send(Kind::Binary, true, &reply, ctx).await?;
    Ok(result)
}

enum Message {
    Signal(u8),
    Pong(Vec<u8>),
}
/// Keep the reader future alive across heartbeat ticks. A cancelled WS read
/// cannot be resumed after a partial header.
pub async fn channel(
    app: &App,
    socket: ws::Socket,
    session: &Supervisor,
    peer: Peer,
    requests: &mut mpsc::Receiver<Arc<server::CarrierRequest>>,
    demand: mpsc::Sender<()>,
    heard: impl Fn(),
) -> Result<()> {
    let server = matches!(peer, Peer::Client { .. });
    let (interval, bound) = peer.timing(true, app.cfg.control_silence);
    let (mut read, mut writer) = socket.split();
    let (tx, mut rx) = mpsc::channel(16);
    let mut close = None;
    let watch = async {
        let mut buf = [0; 1024];
        let gap = Duration::from_secs(bound);
        let mut last = tokio::time::Instant::now();
        loop {
            let mut deadline = scope(session.token(), bound);
            let mut size = 0;
            let mut first = 0;
            let mut binary = false;
            // A delayed poll can find a complete frame and an expired
            // timer together. Never refresh the lease from that frame.
            let due = last + gap;
            loop {
                let part =
                    within_deadline(due, pin!(read.receive(&mut buf, &mut deadline))).await??;
                match part.kind {
                    Kind::Ping => {
                        within_deadline(due, tx.send(Message::Pong(buf[..part.len].to_vec())))
                            .await??;
                        continue;
                    }
                    Kind::Pong => continue,
                    Kind::Close => {
                        close = Some(buf[..part.len].to_vec());
                        return Result::Ok(());
                    }
                    _ => {}
                }
                if size == 0 && part.len > 0 {
                    first = buf[0];
                    binary = part.kind == Kind::Binary
                }
                size += part.len;
                if part.message_end {
                    break;
                }
            }
            if size != 1 || !binary {
                continue;
            }
            // Only a signal valid in this direction proves liveness.
            // Ignore unknown client replies without extending ownership.
            let reply = match first {
                3 => return Ok(()),
                0 | 6 => !server,
                1 if !server => {
                    let _ = demand.try_send(());
                    false
                }
                _ if server => continue,
                _ => return Err("unexpected control".into()),
            };
            last = tokio::time::Instant::now();
            heard();
            if reply {
                within_deadline(last + gap, tx.send(Message::Signal(first))).await??;
            }
        }
    };
    let output = async {
        let mut delay = Duration::from_millis(100);
        let mut beat = tokio::time::Instant::now() + delay;
        loop {
            let next = if server {
                match either(
                    tokio::time::sleep_until(beat),
                    either(rx.recv(), requests.recv()),
                )
                .await
                {
                    Side::First(()) => {
                        delay = (delay * 2).min(Duration::from_secs(interval));
                        beat = tokio::time::Instant::now() + delay;
                        Message::Signal(0)
                    }
                    Side::Second(Side::First(Some(m))) => m,
                    Side::Second(Side::Second(Some(request))) => {
                        // The request queue survives a control handoff. Its
                        // one-second leases can expire and be renewed meanwhile.
                        if !request.dispatch(tokio::time::Instant::now()) {
                            continue;
                        }
                        Message::Signal(1)
                    }
                    _ => return Result::Ok(()),
                }
            } else if let Some(m) = rx.recv().await {
                m
            } else {
                return Ok(());
            };
            let mut ctx = scope(session.token(), 10);
            match next {
                Message::Signal(b) => writer.send(Kind::Binary, true, &[b], &mut ctx).await?,
                Message::Pong(data) => writer.respond(Kind::Ping, &data, &mut ctx).await?,
            }
        }
    };
    // Keep a single copy of each I/O future across both cancellation scopes.
    let result = app
        .halt
        .token()
        .until(session.token().until(either(pin!(watch), pin!(output))))
        .await;
    if let Some(payload) = close {
        acknowledge_close(app.halt.token(), &mut writer, &payload).await;
    } else if app.halt.token().requested() {
        let temp = owner();
        let _ = writer
            .send(Kind::Binary, true, &[3], &mut scope(temp.token(), 1))
            .await;
    }
    match result {
        Ok(Ok(Side::First(r) | Side::Second(r))) => r,
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_close_echoes_status_without_renewing_the_lease() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for code in [Some(1001u16), None] {
                    let (app, server, client) = resume::tests::wsmux_pair("control-close").await;
                    let (mut reader, mut writer) = client.framed().unwrap().split();
                    let session = owner();
                    let (_tx, mut requests) = mpsc::channel(1);
                    let mut ctx = scope(session.token(), 2);
                    if let Some(code) = code {
                        writer.close(code, "going away", &mut ctx).await.unwrap();
                    } else {
                        writer.send(Kind::Close, true, &[], &mut ctx).await.unwrap();
                    }
                    timeout(
                        Duration::from_secs(1),
                        channel(
                            &app,
                            server.framed().unwrap(),
                            &session,
                            Peer::Server { heartbeat_3s: true },
                            &mut requests,
                            mpsc::channel(1).0,
                            || panic!("close renewed control lease"),
                        ),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    let mut buf = [0; 125];
                    let reply = reader
                        .receive(&mut buf, &mut ctx)
                        .await
                        .expect("missing close reply");
                    assert_eq!(reply.kind, Kind::Close);
                    assert_eq!(ws::close_code(&buf[..reply.len]).unwrap(), code);
                }
            });
    }

    #[test]
    fn control_handoff_skips_expired_requests_and_sends_fresh_demand() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair("control-queue").await;
                let (mut reader, _writer) = client.framed().unwrap().split();
                let session = owner();
                let (tx, mut requests) = mpsc::channel(4);
                let now = tokio::time::Instant::now();
                tx.try_send(server::CarrierRequest::new(now, false))
                    .unwrap();
                tx.try_send(server::CarrierRequest::new(now, false))
                    .unwrap();
                tx.try_send(server::CarrierRequest::new(
                    now + Duration::from_secs(1),
                    false,
                ))
                .unwrap();
                let work = channel(
                    &app,
                    server.framed().unwrap(),
                    &session,
                    Peer::Client { heartbeat_3s: true },
                    &mut requests,
                    mpsc::channel(1).0,
                    || {},
                );
                let observe = async {
                    let mut buf = [0; 125];
                    let mut ctx = scope(session.token(), 2);
                    let mut signals = Vec::new();
                    loop {
                        let part = reader.receive(&mut buf, &mut ctx).await.unwrap();
                        assert_eq!(part.kind, Kind::Binary);
                        assert_eq!(part.len, 1);
                        if buf[0] == 0 && !signals.is_empty() {
                            break;
                        }
                        if buf[0] != 0 {
                            signals.push(buf[0]);
                        }
                    }
                    assert_eq!(signals, [1]);
                };
                assert!(matches!(either(work, observe).await, Side::Second(())));
            });
    }

    #[test]
    fn ignored_messages_do_not_refresh_the_control_owner() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, server, client) =
                    resume::tests::wsmux_pair("control-invalid-owner").await;
                let (_, mut writer) = client.framed().unwrap().split();
                let session = owner();
                let (_tx, mut requests) = mpsc::channel(1);
                let heard = std::cell::Cell::new(0);
                let mut ctx = scope(session.token(), 2);
                writer
                    .send(Kind::Binary, true, &[], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Binary, true, &[0, 0], &mut ctx)
                    .await
                    .unwrap();
                writer.send(Kind::Text, true, b"0", &mut ctx).await.unwrap();
                writer
                    .send(Kind::Binary, true, &[255], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Binary, true, &[1], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Binary, true, &[0], &mut ctx)
                    .await
                    .unwrap();
                writer
                    .send(Kind::Binary, true, &[6], &mut ctx)
                    .await
                    .unwrap();
                writer.close(1000, "", &mut ctx).await.unwrap();
                timeout(
                    Duration::from_secs(2),
                    channel(
                        &app,
                        server.framed().unwrap(),
                        &session,
                        Peer::Client { heartbeat_3s: true },
                        &mut requests,
                        mpsc::channel(1).0,
                        || heard.set(heard.get() + 1),
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(heard.get(), 2, "ignored frames counted as heartbeats");
            });
    }

    #[test]
    fn ignored_message_does_not_extend_control_silence() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, server, client) =
                    resume::tests::wsmux_pair("control-invalid-silence").await;
                let (mut reader, mut writer) = server.framed().unwrap().split();
                let session = owner();
                let mut requests = mpsc::channel(1).1;
                let mut work = pin!(channel(
                    &app,
                    client.framed().unwrap(),
                    &session,
                    Peer::Server { heartbeat_3s: true },
                    &mut requests,
                    mpsc::channel(1).0,
                    || {}
                ));
                assert!(matches!(
                    either(&mut work, std::future::ready(())).await,
                    Side::Second(())
                ));
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(app.cfg.control_silence - 2)).await;
                tokio::time::resume();
                let mut ctx = scope(session.token(), 2);
                writer
                    .send(Kind::Binary, true, &[0, 1], &mut ctx)
                    .await
                    .unwrap();
                // A pong confirms the preceding invalid message was processed.
                writer.send(Kind::Ping, true, &[], &mut ctx).await.unwrap();
                let mut buf = [0; 125];
                assert!(
                    matches!(either(&mut work, reader.receive(&mut buf, &mut ctx)).await,
                    Side::Second(Ok(part)) if part.kind == Kind::Pong)
                );
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(3)).await;
                let result = timeout(Duration::from_millis(100), work)
                    .await
                    .expect("invalid message extended silence");
                assert_eq!(ops::failure_reason(result.unwrap_err().as_ref()), "timeout");
            });
    }

    #[test]
    fn late_control_demand_cannot_revive_a_silent_channel() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair("control-silence").await;
                let (_, mut writer) = server.framed().unwrap().split();
                let session = owner();
                let (demand, mut received) = mpsc::channel(2);
                let mut requests = mpsc::channel(1).1;
                let heard = std::cell::Cell::new(0);
                let mut work = pin!(channel(
                    &app,
                    client.framed().unwrap(),
                    &session,
                    Peer::Server { heartbeat_3s: true },
                    &mut requests,
                    demand,
                    || heard.set(heard.get() + 1),
                ));
                writer
                    .send(Kind::Binary, true, &[1], &mut scope(session.token(), 2))
                    .await
                    .unwrap();
                assert!(matches!(
                    either(&mut work, received.recv()).await,
                    Side::Second(Some(()))
                ));
                assert_eq!(heard.get(), 1);
                // The next read is pending. Delay its next poll past the
                // silence limit with a complete demand frame ready to read.
                writer
                    .send(Kind::Binary, true, &[1], &mut scope(session.token(), 2))
                    .await
                    .unwrap();
                sleep(Duration::from_millis(20)).await;
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(app.cfg.control_silence + 1)).await;
                let result = timeout(Duration::from_millis(100), work).await;
                assert_eq!(heard.get(), 1, "late demand refreshed the control lease");
                assert!(received.try_recv().is_err());
                assert_eq!(
                    ops::failure_reason(result.unwrap().unwrap_err().as_ref()),
                    "timeout"
                );
            });
    }

    #[test]
    fn map_chunks_preserve_payload_across_controls_and_enforce_bounds() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair("control-chunks").await;
                let mut socket = server.framed().unwrap();
                let mut peer = client.framed().unwrap();
                let mut ctx = scope(app.halt.token(), 5);
                let mut buffer = [0; MAP_BUFFER_BYTES];
                for (kind, fin, payload) in [
                    (Kind::Binary, false, &[7; MAP_CHUNK_BYTES][..]),
                    (Kind::Ping, true, &[9; 125][..]),
                    (Kind::Continuation, true, &[][..]),
                    (Kind::Binary, true, &[4, 5][..]),
                    (Kind::Binary, true, &[1; MAP_CHUNK_BYTES + 1][..]),
                ] {
                    peer.writer
                        .send(kind, fin, payload, &mut ctx)
                        .await
                        .unwrap();
                }
                assert_eq!(
                    map_message(&mut socket, &mut ctx, &mut buffer)
                        .await
                        .unwrap(),
                    &[7; MAP_CHUNK_BYTES]
                );
                assert_eq!(
                    map_message(&mut socket, &mut ctx, &mut buffer)
                        .await
                        .unwrap(),
                    &[4, 5]
                );
                assert!(
                    map_message(&mut socket, &mut ctx, &mut buffer)
                        .await
                        .is_err()
                );
            });
    }

    #[test]
    fn map_exchange_preserves_indices_across_full_and_partial_chunks() {
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair("control-maps").await;
                let mut server = server.framed().unwrap();
                let mut client = client.framed().unwrap();
                let addr = "127.0.0.1:8000".parse().unwrap();
                let maps: Vec<_> = (0..65)
                    .map(|i| (addr, format!("127.0.0.1:{}", 9000 + i % 64)))
                    .collect();
                let allowed = [maps[32].1.clone(), maps[0].1.clone()];
                let mut ctx = scope(app.halt.token(), 5);
                let mut peer_ctx = scope(app.halt.token(), 5);
                let task = tokio::spawn(async move {
                    match_maps(&mut client, &allowed, &mut peer_ctx)
                        .await
                        .unwrap()
                });
                let offered = offer_maps(&mut server, &maps, &mut ctx).await.unwrap();
                let matched = task.await.unwrap();
                assert_eq!(matched.allowed, [0, 1]);
                assert_eq!(offered.unmatched, matched.unmatched);
                assert_eq!(
                    matched.unmatched,
                    (1..64).filter(|&i| i != 32).collect::<Vec<_>>()
                );
            });
    }

    #[test]
    fn managed_control_deadlines() {
        let client = |heartbeat_3s| Peer::Client { heartbeat_3s };
        let server = |heartbeat_3s| Peer::Server { heartbeat_3s };
        assert_eq!(server(true).timing(true, 12), (3, 12));
        assert_eq!(client(true).timing(true, 7), (3, 7));
        assert_eq!(server(false).timing(true, 7), (10, 100));
        assert_eq!(server(false).timing(false, 7), (10, 30));
        assert_eq!(client(false).timing(true, 7), (10, 30));
    }
}
