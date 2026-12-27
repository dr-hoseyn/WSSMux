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
    requests: &mut mpsc::Receiver<()>,
    demand: mpsc::Sender<()>,
    heard: impl Fn(),
) -> Result<()> {
    let server = matches!(peer, Peer::Client { .. });
    let (interval, bound) = peer.timing(true, app.cfg.control_silence);
    let (mut read, mut writer) = socket.split();
    let (tx, mut rx) = mpsc::channel(16);
    let watch = async {
        let mut buf = [0; 1024];
        let gap = Duration::from_secs(bound);
        let mut last = tokio::time::Instant::now();
        loop {
            let mut deadline = scope(session.token(), bound);
            let mut size = 0;
            let mut first = 0;
            let mut binary = false;
            loop {
                let part =
                    tokio::time::timeout_at(last + gap, read.receive(&mut buf, &mut deadline))
                        .await??;
                match part.kind {
                    Kind::Ping => {
                        tx.send(Message::Pong(buf[..part.len].to_vec())).await?;
                        continue;
                    }
                    Kind::Pong => continue,
                    Kind::Close => return Result::Ok(()),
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
            last = tokio::time::Instant::now();
            heard();
            if size != 1 || !binary {
                continue;
            }
            match first {
                3 => return Ok(()),
                0 | 6 if !server => tx.send(Message::Signal(first)).await?,
                1 if !server => {
                    let _ = demand.try_send(());
                }
                _ if server => (),
                _ => return Err("unexpected control".into()),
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
                    Side::Second(Side::Second(Some(()))) => Message::Signal(1),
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
    let result = app
        .halt
        .token()
        .until(session.token().until(either(watch, output)))
        .await;
    if app.halt.token().requested() {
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
