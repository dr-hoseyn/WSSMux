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

// Estimate time to drain one probe plus queued bytes at the observed
// ACK rate. Below one block, scale confidence continuously down to zero
// for idle senders. A queue still counts even if ACKs stop. Normalize
// retransmissions per probe on busy senders, never discount higher RTT.
fn cost(a: Stats, b: Stats, ms: u64, fresh: bool) -> Option<u32> {
    let bytes = b.1.checked_sub(a.1)?;
    let lost = if fresh { b.3 } else { b.3.checked_sub(a.3)? };
    if a.0 != b.0 || b.2 == 0 || (fresh && (bytes < BYTES || b.4 > 0 || b.2 > 350_000)) {
        return None;
    }
    let rtt = u64::from(b.2).div_ceil(1000);
    let queued = u64::from(b.4);
    let floor = BYTES / 4;
    let work = BYTES * bytes.min(floor) / floor;
    let drain = ms * (work + queued) / bytes.max(floor);
    let loss = (rtt * u64::from(lost)).saturating_mul(BYTES) / bytes.max(BYTES);
    Some((rtt + loss + drain).min(10000) as u32)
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

async fn measure(
    app: &App,
    endpoints: Endpoints,
    socket: &mut ws::Socket,
    current: Endpoints,
) -> Result<(u32, u32)> {
    let mut ctx = scope(app.halt.token(), 2);
    let mut buf = vec![0; BLOCK];
    let original = sample(current)?;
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
        if elapsed > Duration::from_millis(850) {
            return Err("candidate drain timeout".into());
        }
        if end.1.saturating_sub(start.1) >= BYTES && end.4 == 0 {
            let ms = elapsed.as_millis() as u64;
            let old = sample(current)?;
            let baseline = cost(original, old, ms, false).ok_or("lost current path")?;
            let score = cost(start, end, ms, true).ok_or("invalid probe")?;
            let port = socket.writer.lab_port();
            eprintln!("MODE tcp {port} {ms}ms {original:?} {old:?} {start:?} {end:?}");
            return Ok((baseline, score));
        }
        sleep(Duration::from_millis(8)).await;
    }
}

pub(super) async fn offer(
    app: &App,
    current: Endpoints,
    endpoints: Endpoints,
    socket: &mut ws::Socket,
) -> Result<()> {
    let (old, new) = measure(app, endpoints, socket, current).await?;
    let mut ctx = scope(app.halt.token(), 3);
    let mut packet = [0; 8];
    packet[..4].copy_from_slice(&old.to_be_bytes());
    packet[4..].copy_from_slice(&new.to_be_bytes());
    socket.send_binary(&packet, &mut ctx).await?;
    let mut reply = [0; 5];
    expect(socket, &mut reply, &mut ctx).await?;
    if &reply != b"apply" {
        return Err("candidate not selected".into());
    }
    Ok(())
}

struct Candidate {
    link: Replacement,
    index: usize,
    score: u32,
    baseline: u32,
}

async fn probe(
    app: &App,
    opts: ws::Options,
    first: usize,
    current: Endpoints,
) -> Result<Candidate> {
    let dial = client::dial_with(app, "/tunnel/rank", app.halt.token(), first, opts);
    let ((up, endpoints), index) = dial.await?;
    if !up.info.rejoining || up.info.ticket != opts.rejoin {
        return Err("invalid resume offer".into());
    }
    let mut socket = up.framed()?;
    let (old, new) = measure(app, endpoints, &mut socket, current).await?;
    let mut packet = [0; 8];
    let mut ctx = scope(app.halt.token(), 2);
    expect(&mut socket, &mut packet, &mut ctx).await?;
    let peer_old = u32::from_be_bytes(packet[..4].try_into()?).min(10000);
    let peer_new = u32::from_be_bytes(packet[4..].try_into()?).min(10000);
    // Sustained replay pressure already costs at least 64 ms per 128 KiB.
    let baseline = old.max(peer_old).max(64);
    let score = new.max(peer_new);
    let port = socket.writer.lab_port();
    eprintln!("MODE score {port} old={baseline} new={score}");
    Ok(Candidate {
        link: (socket, endpoints),
        index,
        score,
        baseline,
    })
}

fn improves(score: u32, baseline: u32) -> bool {
    score * 10 <= baseline * 9
}

fn decisive(score: u32, baseline: u32) -> bool {
    score <= 850 && score * 3 <= baseline * 2
}

#[test]
fn early_commit_requires_absolute_and_relative_headroom() {
    assert!(decisive(600, 900));
    assert!(!decisive(601, 900));
    assert!(!decisive(900, 10000));
    assert!(improves(801, 900));
}

pub(super) async fn choose(
    app: &App,
    opts: ws::Options,
    first: usize,
    current: Endpoints,
) -> Result<(Replacement, usize)> {
    // Start just one probe, reusing the owner's permit. Hedge only after
    // a slow or unsuccessful probe, reserving capacity for real reconnects.
    let at = Instant::now();
    let make = |n: usize| {
        eprintln!("MODE launch {n}");
        let hub = (first + n) % app.cfg.hubs.len();
        Box::pin(probe(app, opts, hub, current))
    };
    let mut jobs = vec![make(0)];
    let mut permits = Vec::new();
    let mut launched = 1;
    let mut hedge = Box::pin(sleep(Duration::from_millis(650)));
    let mut grace = None;
    let mut best: Option<Candidate> = None;
    // The old carrier is still driven by the owner. Drop all unselected
    // sockets without sending an apply record, including timed-out probes.
    let race = poll_fn(|cx| {
        jobs.retain_mut(|job| {
            let Poll::Ready(result) = job.as_mut().poll(cx) else {
                return true;
            };
            if let Ok(c) = result
                && improves(c.score, c.baseline)
                && best.as_ref().is_none_or(|b| c.score < b.score)
            {
                best = Some(c);
            }
            false
        });
        if let Some(c) = best.as_ref() {
            if decisive(c.score, c.baseline) || jobs.is_empty() {
                return Poll::Ready(());
            }
            // Give already-running contenders a bounded chance to finish.
            let wait = grace.get_or_insert_with(|| Box::pin(sleep(Duration::from_millis(120))));
            return wait.as_mut().poll(cx);
        }
        if launched < 3 && (jobs.is_empty() || hedge.as_mut().poll(cx).is_ready()) {
            if app.handshakes.available_permits() > 2
                && let Ok(permit) = app.handshakes.try_acquire()
            {
                permits.push(permit);
                jobs.push(make(launched));
                launched += 1;
                hedge = Box::pin(sleep(Duration::from_millis(300)));
                cx.waker().wake_by_ref();
            } else {
                launched = 3;
            }
        }
        if jobs.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    let _ = timeout(Duration::from_millis(1800), race).await;
    eprintln!("MODE decision {} {}", at.elapsed().as_millis(), jobs.len());
    drop(jobs);
    let mut winner = best.ok_or("no better candidate")?;
    let mut ctx = scope(app.halt.token(), 1);
    let port = winner.link.0.writer.lab_port();
    eprintln!("MODE winner {port}");
    winner.link.0.send_binary(b"apply", &mut ctx).await?;
    Ok((winner.link, winner.index))
}

#[test]
fn relative_quality_includes_loss_and_queue_progress() {
    let a = (7, 100, 1000, 0, 0);
    let b = (7, 100 + BYTES, 100_000, 1, 0);
    let score = cost(a, b, 400, true).unwrap();
    assert_eq!(score, 600);
    assert!(!improves(score, cost(a, b, 400, false).unwrap()));
    assert!(improves(score, 800));
    assert!(!improves(score, 310));
    assert!(!improves(score, 100));
    assert!(cost(a, (8, b.1, b.2, 0, 0), 400, true).is_none());
    assert!(cost(a, (7, b.1 - 1, b.2, 0, 0), 400, true).is_none());
    assert!(cost(a, (7, b.1, b.2, 0, 1), 400, true).is_none());
}

#[test]
fn ranking_is_monotone_and_stable_across_ack_boundaries() {
    let a = (7, 0, 1000, 0, 0);
    let live = |bytes, lost, queued| cost(a, (7, bytes, 100_000, lost, queued), 400, false).unwrap();
    let candidate = |rtt| cost(a, (7, BYTES, rtt, 0, 0), 400, true).unwrap();
    assert!(candidate(40_000) < candidate(130_000));
    assert!(live(16383, 0, 0).abs_diff(live(16384, 0, 0)) <= 1);
    assert_eq!(live(0, 0, 0), 100);
    assert!(live(0, 0, BYTES as u32) > live(0, 0, 0));
    assert_eq!(
        live(BYTES, 1, 0) - live(BYTES, 0, 0),
        live(10 * BYTES, 10, 0) - live(10 * BYTES, 0, 0)
    );
}
