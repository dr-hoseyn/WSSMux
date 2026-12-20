use super::*;
pub enum Peer {
    Client { heartbeat_3s: bool },
    Server { heartbeat_3s: bool },
}

impl Peer {
    fn timing(&self, managed: bool) -> (u64, u64) {
        // Only shorten the deadline when both peers explicitly agreed.
        // Older hubs can use a 40s interval even after a fast first beat.
        match self {
            Self::Client { heartbeat_3s: true } | Self::Server { heartbeat_3s: true } => (3, 12),
            Self::Server { .. } if managed => (10, 100),
            _ => (10, 30),
        }
    }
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
    mut requests: mpsc::Receiver<()>,
    demand: mpsc::Sender<()>,
) -> Result<()> {
    let server = matches!(peer, Peer::Client { .. });
    let (interval, bound) = peer.timing(false);
    let (mut read, mut writer) = socket.split();
    let (tx, mut rx) = mpsc::channel(16);
    let watch = async {
        let mut buf = [0; 1024];
        let mut gap = Duration::from_secs(bound);
        let mut last = tokio::time::Instant::now();
        let mut gaps = std::collections::VecDeque::with_capacity(4);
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
            if !server && bound == 30 {
                if gaps.len() == 4 {
                    gaps.pop_front();
                }
                gaps.push_back(last.elapsed());
                if gaps.len() >= 3 {
                    gap = (*gaps.iter().max().unwrap() * 3)
                        .clamp(Duration::from_secs(15), Duration::from_secs(30))
                } else if gaps.len() == 1 && last.elapsed() < Duration::from_millis(700) {
                    gap = Duration::from_secs(15)
                }
            }
            last = tokio::time::Instant::now();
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
    use super::Peer;
    #[test]
    fn managed_control_deadlines() {
        let client = |heartbeat_3s| Peer::Client { heartbeat_3s };
        let server = |heartbeat_3s| Peer::Server { heartbeat_3s };
        assert_eq!(server(true).timing(true), (3, 12));
        assert_eq!(client(true).timing(true), (3, 12));
        assert_eq!(server(false).timing(true), (10, 100));
        assert_eq!(server(false).timing(false), (10, 30));
        assert_eq!(client(false).timing(true), (10, 30));
    }
}
