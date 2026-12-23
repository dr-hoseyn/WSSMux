//! Only speculative replacements run this exchange, before Replay offsets.
//! Each side samples its own sender and must see the peer's approval.
use super::*;

const BLOCK: usize = 32768;
const BLOCKS: usize = 4;
const BYTES: u64 = (BLOCK * BLOCKS) as u64;
type Stats = (u64, u64, u32, u32, u32);

fn sample(endpoints: Endpoints) -> Result<Stats> {
    #[cfg(target_os = "linux")]
    if let Some(stats) = endpoints.and_then(server::feedback::snapshot) {
        return Ok(stats);
    }
    let _ = endpoints;
    Err("candidate TCP statistics unavailable".into())
}

fn passes(start: Stats, end: Stats, elapsed: Duration) -> bool {
    let (cookie, acked, rtt, retrans, queued) = end;
    cookie == start.0
        && (1..=220_000).contains(&rtt)
        && start.3 == 0
        && retrans == 0
        && queued == 0
        && acked.saturating_sub(start.1) >= BYTES
        && elapsed <= Duration::from_millis(500)
}

async fn expect(socket: &mut ws::Socket, buf: &mut [u8], ctx: &mut Scope) -> Result<()> {
    let mut n = 0;
    while n < buf.len() {
        // WebSocket reads require room for a control frame even on short tails.
        let chunk = if buf.len() - n >= 125 {
            socket.next(&mut buf[n..], ctx).await?
        } else {
            let mut tail = [0; 125];
            let part = socket.next(&mut tail, ctx).await?;
            if part.len > buf.len() - n {
                return Err("oversized candidate record".into());
            }
            buf[n..n + part.len].copy_from_slice(&tail[..part.len]);
            part
        };
        n += chunk.len;
        if chunk.kind != Kind::Binary || chunk.len == 0 || chunk.message_end != (n == buf.len()) {
            return Err("invalid candidate record".into());
        }
    }
    Ok(())
}

pub(super) async fn check(
    app: &App,
    endpoints: Endpoints,
    socket: &mut ws::Socket,
    client: bool,
) -> Result<()> {
    let mut ctx = scope(app.halt.token(), 2);
    let mut buf = vec![0; BLOCK];
    let start = sample(endpoints)?;
    let at = Instant::now();
    for _ in 0..BLOCKS {
        socket.send_binary(&buf, &mut ctx).await?;
    }
    for _ in 0..BLOCKS {
        expect(socket, &mut buf, &mut ctx).await?;
    }
    loop {
        let end = sample(endpoints)?;
        let elapsed = at.elapsed();
        if end.1.saturating_sub(start.1) >= BYTES || elapsed >= Duration::from_millis(500) {
            let ok = passes(start, end, elapsed);
            eprintln!("MODE quality {start:?} {end:?} {elapsed:?} pass={ok}");
            if !ok {
                return Err("candidate TCP quality rejected".into());
            }
            break;
        }
        sleep(Duration::from_millis(8)).await;
    }
    // Server offers first. Only the client's final commit can trigger replacement.
    if !client {
        socket.send_binary(b"ready", &mut ctx).await?;
    }
    let mut reply = [0; 5];
    expect(socket, &mut reply, &mut ctx).await?;
    if client && &reply == b"ready" {
        socket.send_binary(b"apply", &mut ctx).await?;
    } else if client || &reply != b"apply" {
        return Err("candidate not approved".into());
    }
    Ok(())
}

#[test]
fn rejects_stale_slow_lossy_or_undrained_candidates() {
    let a = (7, 100, 1000, 0, 0);
    let b = (7, 100 + BYTES, 120_000, 0, 0);
    let dt = Duration::from_millis(400);
    assert!(passes(a, b, dt));
    assert!(!passes(a, b, Duration::from_millis(501)));
    for bad in [
        (8, b.1, b.2, 0, 0),
        (7, b.1 - 1, b.2, 0, 0),
        (7, b.1, 221_000, 0, 0),
        (7, b.1, 0, 0, 0),
        (7, b.1, b.2, 1, 0),
        (7, b.1, b.2, 0, 1),
    ] {
        assert!(!passes(a, bad, dt));
    }
}
