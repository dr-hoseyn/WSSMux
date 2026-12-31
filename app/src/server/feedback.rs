//! Sample TCP progress for carrier placement and optional sender pacing.
#[derive(Default, Clone, Copy)]
struct Sample {
    baseline_rate: u64,
    delivered: u64,
    cookie: u64,
    acked: u64,
    unsent: u32,
    rtt_us: u32,
    min_rtt_us: u32,
    retrans: u32,
    data_segments: u32,
    at: Option<std::time::Instant>,
}

impl Sample {
    // Only compare busy intervals. A quiet application is not a slow path.
    fn progress(self, old: Self) -> (u64, u64) {
        let (Some(t), Some(p)) = (self.at, old.at) else {
            return (0, 0);
        };
        let ms = t.saturating_duration_since(p).as_millis();
        if self.cookie != old.cookie
            || !(100..=2000).contains(&ms)
            || self.acked < old.acked
            || self.unsent < 65536
            || old.unsent < 65536
        {
            return (0, 0);
        }
        let rate = (self.acked - old.acked).saturating_mul(1000) / ms as u64;
        let base = old.baseline_rate;
        let drop = base >= 8 << 20 && rate < base / 2;
        let next = if base == 0 {
            rate
        } else {
            base - base / 4 + rate / 4
        };
        (next, if drop { 4 } else { 0 })
    }

    // When the path queues for two samples, leave about 15% above
    // the measured minimum-delay bandwidth product. Zero removes the hint.
    fn upload_hint(self, old: Self) -> usize {
        if self.rtt_us.saturating_sub(self.min_rtt_us) < (self.min_rtt_us / 8).max(9000)
            || old.rtt_us.saturating_sub(old.min_rtt_us) < (old.min_rtt_us / 8).max(9000)
        {
            return 0;
        }
        self.window_hint(old)
    }

    fn window_hint(self, old: Self) -> usize {
        let (Some(t), Some(p)) = (self.at, old.at) else {
            return 0;
        };
        let dt = t.saturating_duration_since(p).as_micros();
        let base = self.min_rtt_us;
        if self.cookie != old.cookie
            || !(100000..=2000000).contains(&dt)
            || base == 0
            || old.min_rtt_us == 0
            || self.rtt_us.saturating_sub(base) < (base / 12).max(6000)
            || old.rtt_us.saturating_sub(old.min_rtt_us) < (old.min_rtt_us / 12).max(6000)
        {
            return 0;
        }
        let bytes = self.acked.saturating_sub(old.acked);
        // Avoid shrinking credit solely because the receiver or the
        // application went quiet during a high RTT sample.
        if bytes < 524288 || (self.unsent < 16384 && old.unsent < 16384) {
            return 0;
        }
        // Preserve headroom on a fast path with mild queueing. Reduce it
        // only after a large delay increase persists across samples.
        let headroom = if self.rtt_us.saturating_sub(base) >= (base / 3).max(20000) {
            105
        } else if bytes as u128 * 1000000 >= (48 << 20) * dt {
            125
        } else {
            115
        };
        (u128::from(bytes) * u128::from(base) * headroom / (100 * dt)).clamp(2 << 20, 8 << 20)
            as usize
    }

    // Distinguish loss-limited TCP from persistent queue inflation. Retransmits
    // alone are not evidence that an application pacing cap will help.
    fn adaptive(self, prev: Self) -> (u64, u64, bool) {
        let (Some(now), Some(then)) = (self.at, prev.at) else {
            return (0, 0, false);
        };
        let ms = now.saturating_duration_since(then).as_millis();
        if self.cookie != prev.cookie
            || !(100..=2000).contains(&ms)
            || self.acked < prev.acked
            || self.retrans < prev.retrans
            || self.data_segments < prev.data_segments
        {
            return (0, 0, false);
        }
        let segments = self.data_segments - prev.data_segments;
        let retrans = self.retrans - prev.retrans;
        let lossy =
            retrans > 0 && (segments < 32 || u64::from(retrans) * 100 >= u64::from(segments));
        let excess = self.rtt_us.saturating_sub(self.min_rtt_us);
        let inflated = self.min_rtt_us > 0 && excess >= (self.min_rtt_us / 2).max(20000);
        // Fresh small-flow samples also distinguish a recently lossy/slow lane.
        let quality = if segments > 0 || retrans > 0 {
            u64::from(lossy)
                + if inflated {
                    u64::from(excess / 32000).min(2)
                } else {
                    0
                }
        } else {
            0
        };
        if self.unsent < 32768 || prev.unsent < 16384 {
            // Loss alone is a placement hint. Keep full-size writes when
            // TCP is not carrying a persistent backlog.
            return (quality, 0, false);
        }
        let ack_rate = ((u128::from(self.acked - prev.acked) * 1000) / ms) as u64;
        let drain_ms = u64::from(self.unsent) * 1000 / ack_rate.max(1);
        let delay = (drain_ms / 32).min(8) + quality;
        // Loss-limited flows need to let TCP refill its congestion window.
        // Pace only a demonstrably fast sender with actual RTT inflation.
        let target_ms = (u64::from(self.min_rtt_us) / 3000).clamp(20, 60);
        let sustained = prev.min_rtt_us > 0
            && prev.rtt_us.saturating_sub(prev.min_rtt_us) >= prev.min_rtt_us / 3;
        let rate = if !lossy && inflated && drain_ms >= target_ms && ack_rate >= 8 << 20 {
            let margin = if sustained && drain_ms >= 2 * target_ms {
                4
            } else {
                2
            };
            ack_rate
                .saturating_add(ack_rate / margin)
                .clamp(8 << 20, 256 << 20)
        } else {
            0
        };
        (delay, rate, lossy)
    }

    // Estimate time to drain unsent bytes at the recent TCP ACK rate.
    // Avoid charging for data merely in flight on a high-BDP link.
    // A stranded queue on a dead uplink also has a high penalty. Only
    // defer fast repair while the same socket is still delivering data.
    fn draining_queue(self, prev: Self) -> bool {
        self.acked > prev.acked && self.penalty(prev) > 0
    }

    fn penalty(self, prev: Self) -> u8 {
        if self.cookie != prev.cookie || self.unsent < 32768 || prev.unsent < 16384 {
            return 0;
        }
        let (Some(now), Some(then)) = (self.at, prev.at) else {
            return 0;
        };
        let ms = now.saturating_duration_since(then).as_millis();
        if !(100..=2000).contains(&ms) {
            return 0;
        }
        let Some(bytes) = self.acked.checked_sub(prev.acked) else {
            return 0;
        };
        let drain_ms = u128::from(self.unsent) * ms / u128::from(bytes.max(1));
        match drain_ms {
            0..=124 => 0,
            125..=249 => 1,
            250..=499 => 2,
            _ => 4,
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) use linux::publish;
#[cfg(target_os = "linux")]
pub(super) use linux::run;

#[cfg(target_os = "linux")]
mod linux {
    use super::Sample;
    use crate::server::{App, Pool};
    use socket2::{Domain, Protocol, Socket, Type};
    use std::{
        collections::HashMap,
        io::Read,
        net::{IpAddr, SocketAddr},
        sync::{Arc, atomic::Ordering::Relaxed},
        time::Duration,
    };

    type Pair = (SocketAddr, SocketAddr);
    fn addr(ip: IpAddr) -> [u8; 16] {
        match ip.to_canonical() {
            IpAddr::V6(v) => v.octets(),
            IpAddr::V4(v) => {
                let mut b = [0; 16];
                b[..4].copy_from_slice(&v.octets());
                b
            }
        }
    }

    // Linux UAPI inet_diag_req_v2: exact socket lookup, never dump the host table.
    fn query(mut sock: &Socket, (local, peer): Pair, seq: u32) -> Option<Sample> {
        let mut q = [0u8; 72];
        q[..4].copy_from_slice(&72u32.to_ne_bytes());
        q[4..6].copy_from_slice(&20u16.to_ne_bytes()); // SOCK_DIAG_BY_FAMILY
        q[6..8].copy_from_slice(&1u16.to_ne_bytes());
        q[8..12].copy_from_slice(&seq.to_ne_bytes());
        q[16] = if local.ip().to_canonical().is_ipv4() {
            2
        } else {
            10
        };
        q[17] = 6;
        q[18] = 2; // INET_DIAG_INFO
        q[20..24].fill(255);
        q[24..26].copy_from_slice(&local.port().to_be_bytes());
        q[26..28].copy_from_slice(&peer.port().to_be_bytes());
        q[28..44].copy_from_slice(&addr(local.ip()));
        q[44..60].copy_from_slice(&addr(peer.ip()));
        q[64..].fill(255);
        sock.send(&q).ok()?;
        let mut buf = [0; 2048];
        let n = sock.read(&mut buf).ok()?;
        let b = &buf[..n];
        if n < 88
            || b[4..6] != q[4..6]
            || b[8..12] != q[8..12]
            || b[16] != q[16]
            || b[17] != 1
            || b[20..56] != q[24..60]
        {
            return None;
        }
        let len = u32::from_ne_bytes(b[..4].try_into().ok()?) as usize;
        let mut attrs = b.get(88..len)?;
        while attrs.len() >= 4 {
            let size = u16::from_ne_bytes([attrs[0], attrs[1]]) as usize;
            let data = attrs.get(4..size)?;
            if u16::from_ne_bytes([attrs[2], attrs[3]]) == 2 {
                // Fixed offsets in linux/tcp.h struct tcp_info.
                return Some(Sample {
                    baseline_rate: 0,
                    delivered: 0,
                    cookie: u64::from_ne_bytes(b[60..68].try_into().ok()?),
                    acked: u64::from_ne_bytes(data.get(120..128)?.try_into().ok()?),
                    unsent: u32::from_ne_bytes(data.get(144..148)?.try_into().ok()?),
                    rtt_us: u32::from_ne_bytes(data.get(68..72)?.try_into().ok()?),
                    min_rtt_us: data
                        .get(148..152)
                        .and_then(|v| v.try_into().ok())
                        .map(u32::from_ne_bytes)
                        .unwrap_or(0),
                    retrans: u32::from_ne_bytes(data.get(100..104)?.try_into().ok()?),
                    data_segments: data
                        .get(156..160)
                        .and_then(|v| v.try_into().ok())
                        .map(u32::from_ne_bytes)
                        .unwrap_or(0),
                    at: Some(std::time::Instant::now()),
                });
            }
            attrs = attrs.get(size.next_multiple_of(4)..)?;
        }
        None
    }

    fn open() -> std::io::Result<Socket> {
        let socket = Socket::new(Domain::from(16), Type::DGRAM, Some(Protocol::from(4)))?; // NETLINK_SOCK_DIAG
        socket.set_nonblocking(true)?;
        Ok(socket)
    }

    fn feedback_socket(log: bool) -> Option<Socket> {
        static WARN: std::sync::Once = std::sync::Once::new();
        open()
            .inspect_err(|err| {
                if log {
                    WARN.call_once(|| {
                        let event = serde_json::json!({
                            "event": "tcp_feedback_unavailable",
                            "error": err.to_string()
                        });
                        log_event!("{event}");
                    });
                }
            })
            .ok()
    }

    // One snapshot per process, no per-session task or retained TCP handle.
    pub(crate) async fn publish(app: Arc<App>) {
        sample(app, None).await
    }
    pub(in crate::server) async fn run(app: Arc<App>, pool: Arc<Pool>) {
        sample(app, Some(pool)).await
    }
    fn remember(current: Option<Sample>, old: Option<(u64, u32)>) -> Option<(u64, u32)> {
        current.map(|s| (s.cookie, s.retrans)).or(old)
    }

    #[test]
    fn idle_sweeps_keep_only_retransmission_baseline() {
        let s = Sample {
            cookie: 42,
            retrans: 7,
            ..Default::default()
        };
        let mut counters = remember(Some(s), None);
        for _ in 0..3 {
            counters = remember(None, counters);
        }
        assert_eq!(counters, Some((42, 7)));
        assert_eq!(
            remember(
                Some(Sample {
                    cookie: 8,
                    retrans: 0,
                    ..s
                }),
                counters
            ),
            Some((8, 0))
        );
    }
    // Sparse traffic rarely leaves enough queued bytes to trigger bulk pacing.
    // Remember a fresh retransmission for five server samples, even if idle.
    fn retrans_hold(old: u8, current: Option<Sample>, prior: Option<Sample>) -> u8 {
        if let Some((a, b)) = current.zip(prior)
            && a.cookie == b.cookie
            && a.retrans > b.retrans
        {
            5
        } else {
            old.saturating_sub(1)
        }
    }
    #[test]
    fn short_flow_penalty_decays_and_ignores_socket_replacement() {
        let a = Sample {
            cookie: 1,
            ..Default::default()
        };
        let b = Sample { retrans: 1, ..a };
        assert_eq!(retrans_hold(0, Some(b), Some(a)), 5);
        assert_eq!(retrans_hold(5, None, None), 4);
        assert_eq!(retrans_hold(0, Some(Sample { cookie: 2, ..b }), Some(a)), 0);
        assert_eq!(retrans_hold(0, Some(b), Some(b)), 0);
    }
    // Two busy senders may be a striped upload or unrelated users. Keep
    // independent estimates, keyed by socket generation, with no wire changes.
    fn delivered(s: Sample, old: Sample) -> u64 {
        let (Some(t), Some(p)) = (s.at, old.at) else {
            return 0;
        };
        let dt = t.saturating_duration_since(p).as_micros();
        let delta = s.acked.saturating_sub(old.acked);
        if s.cookie != old.cookie || !(100000..=2000000).contains(&dt) || delta < 524288 {
            return 0;
        }
        let rate = (u128::from(delta) * 1_000_000 / dt).min(u64::MAX as u128);
        if old.delivered == 0 {
            return rate as u64;
        }
        // Follow a draining queue faster on recovery. Keep the slower
        // estimate for isolated ACK bursts and when delivery falls.
        if rate > u128::from(old.delivered) && s.unsent < old.unsent && s.rtt_us <= old.rtt_us {
            return ((rate + u128::from(old.delivered)) / 2) as u64;
        }
        ((rate + 2 * u128::from(old.delivered)) / 3) as u64
    }

    fn pair_limit(s: Sample, old: Sample) -> usize {
        if s.delivered == 0 || s.min_rtt_us == 0 {
            return 0;
        }
        let bdp = u128::from(s.delivered) * u128::from(s.min_rtt_us) / 1_000_000;
        let queued = [old, s].iter().all(|v| {
            v.min_rtt_us > 0
                && v.rtt_us.saturating_sub(v.min_rtt_us) >= (v.min_rtt_us / 8).max(9000)
        });
        // A fast, draining pair can probe beyond its recent delivery.
        // Apply the paired hint only on rising RTT or persistent backlog.
        // Another active limit (including upload_hint) still takes precedence.
        let rising = s.rtt_us.saturating_sub(s.min_rtt_us) >= (s.min_rtt_us / 12).max(6000);
        let pending = u128::from(s.unsent.min(old.unsent));
        if !rising && pending < (bdp / 4).max(65536) {
            return 0;
        }
        // Do not cut credit on the first rising sample as sharply
        // as for a confirmed queue. Back off further for severe inflation.
        let severe = queued
            && [old, s]
                .iter()
                .all(|v| v.rtt_us.saturating_sub(v.min_rtt_us) >= (v.min_rtt_us / 2).max(30000));
        let target = if severe {
            bdp * 9 / 10
        } else if queued {
            bdp
        } else if !rising {
            bdp * 13 / 10
        } else {
            bdp * 11 / 10
        };
        target.clamp(4352 << 10, 8 << 20) as usize
    }

    fn solo_download_hint(hint: usize, s: Sample, old: Sample) -> usize {
        // Only trim existing credit on a persistently queued download.
        // Leave the measured BDP plus headroom, and ignore loss recovery.
        if hint == 0
            || s.retrans != old.retrans
            || s.unsent.min(old.unsent) < 65536
            || [s, old].iter().any(|v| {
                v.min_rtt_us == 0
                    || v.rtt_us.saturating_sub(v.min_rtt_us) < (v.min_rtt_us / 5).max(12000)
            })
        {
            return hint;
        }
        // Preserve the faster estimate while ACKs accelerate. Do not cut
        // credit on a single low sample or after a socket change.
        let rate = s.delivered.max(old.delivered);
        if s.delivered == 0 || old.delivered == 0 || s.cookie != old.cookie {
            return hint;
        }
        let budget = u128::from(rate) * u128::from(s.min_rtt_us) * 11 / 10_000_000;
        hint.min(budget.clamp(1 << 20, 8 << 20) as usize)
    }

    #[test]
    fn solo_credit_respects_loss_and_persistent_queue() {
        let a = Sample {
            at: Some(std::time::Instant::now()),
            min_rtt_us: 100000,
            rtt_us: 130000,
            unsent: 131072,
            delivered: 10000000,
            ..Default::default()
        };
        let b = Sample {
            at: Some(a.at.unwrap() + std::time::Duration::from_millis(400)),
            acked: 4000000,
            ..a
        };
        assert_eq!(solo_download_hint(2 << 20, b, a), 1100000);
        assert_eq!(solo_download_hint(0, b, a), 0);
        let cold = Sample { delivered: 0, ..a };
        assert_eq!(solo_download_hint(2 << 20, b, cold), 2 << 20);
        let faster = Sample {
            delivered: 20000000,
            ..a
        };
        assert_eq!(solo_download_hint(2 << 20, b, faster), 2 << 20);
        assert_eq!(solo_download_hint(2 << 20, faster, a), 2 << 20);
        for sample in [
            Sample { retrans: 1, ..b },
            Sample { unsent: 0, ..b },
            Sample {
                rtt_us: 103000,
                ..b
            },
        ] {
            assert_eq!(solo_download_hint(2 << 20, sample, a), 2 << 20);
        }
    }

    // Upload ACKs and download payloads share the return path. Allow
    // extra credit to the download sender only while reverse traffic
    // is substantial and RTT is not already inflated.
    fn directional_cap(
        server: bool,
        senders: usize,
        reverse: u64,
        s: Sample,
        old: Sample,
    ) -> usize {
        let cap = shared_limit(senders, s, old);
        if cap == 0 || reverse < 512 * 1024 {
            return cap;
        }
        let clean = [s, old].iter().all(|v| {
            v.min_rtt_us > 0 && v.rtt_us.saturating_sub(v.min_rtt_us) < (v.min_rtt_us / 6).max(8000)
        });
        if !server && clean {
            return (cap + cap / 2).min(4 << 20);
        }
        if server && senders >= 8 && !clean {
            return (cap * 7 / 8).max(640 << 10);
        }
        cap
    }

    #[test]
    fn download_credit_needs_clean_rtt_and_reverse_traffic() {
        let a = Sample {
            min_rtt_us: 90000,
            rtt_us: 91000,
            ..Default::default()
        };
        let b = Sample {
            rtt_us: 150000,
            ..a
        };
        assert_eq!(directional_cap(false, 4, 1 << 20, a, a), 3 << 20);
        assert_eq!(directional_cap(true, 4, 1 << 20, a, a), 2 << 20);
        assert_eq!(directional_cap(false, 4, 1 << 20, b, b), 1536 << 10);
        assert_eq!(directional_cap(false, 4, 0, a, a), 2 << 20);
        assert_eq!(directional_cap(true, 16, 1 << 20, b, b), 672 << 10);
    }

    fn tighter(a: usize, b: usize) -> usize {
        if a == 0 || b == 0 { a.max(b) } else { a.min(b) }
    }

    // One weak interval should not open every sender's replay window.
    // Remember only the immediately preceding observation, never a
    // previously held value. Idle and one-way traffic reset the hold.
    fn duplex_senders(busy: usize, reverse: u64, previous: usize) -> (usize, usize) {
        let fresh = if busy >= 3 && reverse >= 512 * 1024 {
            busy
        } else {
            0
        };
        let held = if busy >= 2 && reverse >= 128 * 1024 {
            previous.min(busy + 1)
        } else {
            0
        };
        let active = fresh.max(held);
        (if active >= 3 { active } else { 0 }, fresh)
    }

    fn shared_limit(senders: usize, s: Sample, old: Sample) -> usize {
        if senders < 3 {
            return 0;
        }
        let queued = [s, old].iter().all(|v| {
            v.min_rtt_us > 0
                && v.rtt_us.saturating_sub(v.min_rtt_us) >= (v.min_rtt_us / 6).max(8000)
        });
        let budget = if queued
            && senders >= 4
            && [s, old]
                .iter()
                .all(|v| v.rtt_us.saturating_sub(v.min_rtt_us) >= (v.min_rtt_us / 2).max(24000))
        {
            6usize << 20
        } else if queued {
            7680usize << 10
        } else {
            8usize << 20
        };
        (budget / senders).clamp(768 << 10, 3 << 20)
    }

    #[test]
    fn duplex_hold_expires_and_cannot_follow_an_idle_interval() {
        assert_eq!(duplex_senders(4, 1 << 20, 0), (4, 4));
        assert_eq!(duplex_senders(3, 1 << 20, 4), (4, 3));
        assert_eq!(duplex_senders(2, 256 << 10, 3), (3, 0));
        assert_eq!(duplex_senders(2, 256 << 10, 0), (0, 0));
        assert_eq!(duplex_senders(4, 0, 4), (0, 0));
        assert_eq!(duplex_senders(1, 1 << 20, 4), (0, 0));
    }

    #[test]
    fn credit_only_contracts_after_two_inflated_samples() {
        let a = Sample {
            min_rtt_us: 90000,
            rtt_us: 90000,
            ..Default::default()
        };
        let b = Sample {
            rtt_us: 120000,
            ..a
        };
        assert_eq!(shared_limit(2, a, a), 0);
        assert_eq!(shared_limit(4, b, a), 2 << 20);
        assert_eq!(shared_limit(4, b, b), 1920 << 10);
        let c = Sample {
            rtt_us: 145000,
            ..b
        };
        assert_eq!(shared_limit(4, c, b), 1920 << 10);
        assert_eq!(shared_limit(4, c, c), 1536 << 10);
        assert_eq!(shared_limit(100, b, b), 768 << 10);
    }

    #[test]
    fn upload_samples_are_smoothed_and_reset_on_socket_change() {
        let t = std::time::Instant::now();
        let a = Sample {
            at: Some(t),
            min_rtt_us: 100000,
            rtt_us: 100000,
            ..Default::default()
        };
        let mut b = Sample {
            at: Some(t + Duration::from_millis(200)),
            acked: 10 << 20,
            ..a
        };
        b.delivered = delivered(b, a);
        assert_eq!(b.delivered, 50 << 20);
        assert_eq!(pair_limit(b, a), 0);
        let loaded = Sample {
            unsent: 2 << 20,
            ..b
        };
        assert_eq!(pair_limit(loaded, a), 0);
        assert_eq!(pair_limit(loaded, loaded), (5 << 20) * 13 / 10);
        let severe = Sample {
            rtt_us: 180000,
            ..loaded
        };
        assert_eq!(pair_limit(severe, severe), 4608 << 10);
        let slow = Sample {
            delivered: 10 << 20,
            unsent: 1000000,
            ..a
        };
        assert_eq!(delivered(b, slow), 30 << 20);
        let c = Sample {
            at: Some(t + Duration::from_millis(400)),
            acked: 14 << 20,
            ..b
        };
        assert_eq!(delivered(c, b), 40 << 20);
        assert_eq!(delivered(Sample { cookie: 1, ..c }, b), 0);
        assert_eq!(
            delivered(
                Sample {
                    acked: b.acked,
                    ..c
                },
                b
            ),
            0
        );
        assert_eq!(delivered(b, c), 0);
        assert_eq!(
            delivered(
                Sample {
                    at: Some(t + Duration::from_secs(5)),
                    ..c
                },
                b
            ),
            0
        );
        let q = Sample {
            rtt_us: 140000,
            ..b
        };
        assert_eq!(pair_limit(q, a), 5632 << 10);
        assert_eq!(pair_limit(q, q), 5 << 20);
        assert_eq!(pair_limit(Sample { delivered: 1, ..q }, a), 4352 << 10);
        assert_eq!(
            pair_limit(
                Sample {
                    delivered: u64::MAX,
                    ..q
                },
                a
            ),
            8 << 20
        );
        assert_eq!(pair_limit(a, a), 0);
    }

    #[test]
    fn publish_only_the_tightest_active_credit() {
        assert_eq!(tighter(0, 0), 0);
        assert_eq!(tighter(0, 10), 10);
        assert_eq!(tighter(10, 0), 10);
        assert_eq!(tighter(8, 10), 8);
        assert_eq!(tighter(10, 8), 8);
    }

    async fn sample(app: Arc<App>, pool: Option<Arc<Pool>>) {
        let fast_wsmux =
            app.cfg.wan_fast && matches!(app.cfg.credentials().security, crate::Security::WsMux);
        let manage = fast_wsmux && app.cfg.adaptive_pacing && app.cfg.adaptive_scheduler;
        let mut sweep = 0usize;
        let mut prior_busy = 0;
        let mut last_rx = app.metrics.received.load(Relaxed);
        type History = (Option<Sample>, u8, u8, Option<(u64, u32)>);
        let mut previous: HashMap<(Pair, u64), History> = HashMap::new();
        let mut scratch = HashMap::new();
        loop {
            // Smooth the sender's bursty ACK train over a longer interval.
            // Downloads still sample more often to react to short queues.
            let interval = if pool.is_some() { 400 } else { 200 };
            tokio::time::sleep(Duration::from_millis(interval)).await;
            if pool.is_some() && app.halt.token().requested() {
                return;
            }
            let received = app.metrics.received.load(Relaxed);
            let reverse = received.saturating_sub(last_rx);
            last_rx = received;
            let links: Vec<_> = if let Some(pool) = &pool {
                pool.state
                    .lock()
                    .unwrap()
                    .entries
                    .iter()
                    .map(|e| (e.link.path.clone(), e.link.session.clone()))
                    .collect()
            } else {
                app.sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|t| {
                        let session = t.session.upgrade()?;
                        if !app.cfg.adaptive_pacing && !session.tcp_score_requested() {
                            return None;
                        }
                        Some((t.path.clone(), session))
                    })
                    .collect()
            };
            if links.is_empty() {
                previous.clear();
                prior_busy = 0;
                continue;
            }
            sweep = sweep.wrapping_add(1);
            let server = pool.is_some();
            let owner = app.clone();
            (previous, scratch, prior_busy) = tokio::task::spawn_blocking(move || {
                let mut sock = None;
                let mut next = scratch;
                next.clear();
                next.reserve(previous.len());
                let mut busy = Vec::with_capacity(prior_busy.min(links.len()));
                let sample_quiet = owner.cfg.adaptive_scheduler && links.len() <= 8;
                let count = links.len();
                for (i, (path, session)) in links.into_iter().enumerate() {
                    let snapshot = *path.socket.lock().unwrap();
                    let (Some(pair), generation) = snapshot else {
                        continue;
                    };
                    let key = (pair, generation);
                    let state = previous.get(&key).copied();
                    let baseline = state.and_then(|v| v.3);
                    let prior =
                        state.and_then(|(sample, local, peer, _)| sample.map(|s| (s, local, peer)));
                    // Idle carriers need no netlink query. Continue sampling
                    // a blocked sender even when it admits no fresh payload.
                    let active = session.take_tcp_activity()
                        || (server
                            && owner.cfg.wan_fast
                            && i + 2 >= count
                            && (!manage || sweep.is_multiple_of(4)))
                        || sample_quiet
                        || prior.is_some_and(|(s, score, _)| s.unsent > 0 || score > 0);
                    let mut current = if active {
                        sock.get_or_insert_with(|| feedback_socket(owner.cfg.log))
                            .as_ref()
                            .and_then(|fd| query(fd, pair, i as u32 + 1))
                    } else {
                        None
                    };
                    // Serialize publication with replacement, never the syscall.
                    let guard = path.socket.lock().unwrap();
                    if *guard != snapshot {
                        continue;
                    }
                    if let Some(sample) = current
                        && sample.rtt_us > 0
                    {
                        path.rtt_us.store(sample.rtt_us, Relaxed);
                    }
                    if server && owner.cfg.wan_fast {
                        let penalty = retrans_hold(
                            path.recent_retrans.load(Relaxed),
                            current,
                            baseline.map(|(cookie, retrans)| Sample {
                                cookie,
                                retrans,
                                ..Default::default()
                            }),
                        );
                        path.recent_retrans.store(penalty, Relaxed);
                        // Age even an idle lane. Never let a stale sample exclude it.
                        if path.slow_reply_ticks.load(Relaxed) != 0 {
                            let _ = path
                                .slow_reply_ticks
                                .try_update(Relaxed, Relaxed, |n| Some(n.saturating_sub(1)));
                        }
                    }
                    let mut remote = state.map_or(0, |(_, _, peer, _)| peer / 2);
                    let slowdown = if owner.cfg.wan_fast
                        && let (Some(s), Some((old, _, _))) = (current.as_mut(), prior)
                    {
                        let (base, penalty) = s.progress(old);
                        s.baseline_rate = base;
                        penalty
                    } else {
                        0
                    };
                    let (delay, rate, lossy) =
                        if owner.cfg.adaptive_pacing || owner.cfg.adaptive_scheduler {
                            current
                                .zip(prior)
                                .map_or((0, 0, false), |(s, (old, _, _))| s.adaptive(old))
                        } else {
                            (0, 0, false)
                        };
                    path.tcp_feedback.store(
                        current
                            .zip(prior)
                            .is_some_and(|(s, (old, _, _))| s.cookie == old.cookie),
                        Relaxed,
                    );
                    let delay = delay + slowdown;
                    if owner.cfg.adaptive_pacing {
                        if owner.cfg.wan_fast {
                            let hint = current.zip(prior).map_or(0, |(s, (p, _, _))| {
                                if server {
                                    s.upload_hint(p)
                                } else {
                                    let hint = s.window_hint(p);
                                    // Preserve a small download lane's headroom under
                                    // simultaneous upload, except in severe queues.
                                    if manage
                                        && hint != 0
                                        && reverse >= 512 * 1024
                                        && s.rtt_us.saturating_sub(s.min_rtt_us) < s.min_rtt_us / 3
                                    {
                                        hint.max(3 << 20)
                                    } else {
                                        hint
                                    }
                                }
                            });
                            if manage
                                && let Some((s, (old, _, _))) = current.as_mut().zip(prior)
                                && s.cookie == old.cookie
                                && s.acked.saturating_sub(old.acked) >= 262144
                            {
                                // Retain a socket-local rate for both sending directions.
                                s.delivered = delivered(*s, old);
                                // Defer this store until aggregate pressure is known.
                                // A temporary zero would let a writer refill unbounded
                                // by the previous shared hint between two stores.
                                busy.push((path.clone(), snapshot, *s, old, hint));
                            } else {
                                path.window_hint.store(hint, Relaxed);
                            }
                        }
                        let old = path.loss_pressure.load(Relaxed);
                        let pressure = if lossy {
                            old.saturating_add(2).min(6)
                        } else {
                            old.saturating_sub(1)
                        };
                        path.loss_pressure.store(pressure, Relaxed);
                        path.pacing_bytes_per_sec
                            .store(if pressure >= 2 { 0 } else { rate }, Relaxed);
                    }
                    let mut local = 0;
                    if let Some(s) = current {
                        owner.metrics.tcp_samples.fetch_add(1, Relaxed);
                        if let Some((old, score, _)) = prior
                            && old.cookie == s.cookie
                        {
                            local = super::smooth(score, s.penalty(old));
                        }
                    }
                    if server {
                        if let Some(value) = session.take_tcp_score() {
                            remote = value;
                            owner.metrics.peer_scores.fetch_add(1, Relaxed);
                        }
                        if owner.cfg.adaptive_scheduler {
                            let old = path.adaptive_delay.load(Relaxed);
                            let delay = delay.max(u64::from(remote).div_ceil(2));
                            let smoothed = super::smooth_delay(old, delay);
                            path.adaptive_delay.store(smoothed, Relaxed);
                            if smoothed > 0 {
                                owner.metrics.adaptive_penalized.fetch_add(1, Relaxed);
                            }
                        }
                        let penalty = super::combined(local, remote);
                        if penalty > 0 {
                            owner.metrics.tcp_penalized.fetch_add(1, Relaxed);
                        }
                        path.penalty.store(penalty, Relaxed);
                        path.send_congested.store(local > 0, Relaxed);
                        path.peer_penalty.store(remote, Relaxed);
                    } else {
                        if fast_wsmux {
                            let draining = current
                                .zip(prior)
                                .is_some_and(|(s, (old, _, _))| s.draining_queue(old));
                            path.send_congested.store(draining, Relaxed);
                        }
                        // The reverse sender already has authenticated, bounded score
                        // hints. Feed adaptive pressure into the same score range.
                        let score = if owner.cfg.adaptive_scheduler {
                            local.max((delay * 2).min(16) as u8)
                        } else {
                            local
                        };
                        if score > 0 {
                            session.report_tcp_score(score);
                        }
                    }
                    // Retain the socket counters across skipped sweeps. Never feed an
                    // old interval into pacing, throughput, or RTT estimates.
                    let counters = if server && owner.cfg.wan_fast {
                        remember(current, baseline)
                    } else {
                        None
                    };
                    if current.is_some() || remote > 0 || counters.is_some() {
                        next.insert(key, (current, local, remote, counters));
                    }
                }
                let (shared, fresh) = duplex_senders(busy.len(), reverse, prior_busy);
                let pair = shared == 0 && server && busy.len() == 2 && reverse < 512 * 1024;
                let solo = !server && busy.len() == 1 && reverse < 512 * 1024;
                for (path, snapshot, s, old, hint) in busy {
                    let hint = if solo {
                        solo_download_hint(hint, s, old)
                    } else {
                        hint
                    };
                    let cap = if pair {
                        pair_limit(s, old)
                    } else {
                        directional_cap(server, shared, reverse, s, old)
                    };
                    let socket = path.socket.lock().unwrap();
                    if *socket == snapshot {
                        let limit = tighter(hint, cap);
                        if limit != 0 && (pair || shared != 0) {
                            let counter = if pair {
                                &owner.metrics.upload_limited
                            } else {
                                &owner.metrics.duplex_limited
                            };
                            counter.fetch_add(1, Relaxed);
                        }
                        path.window_hint.store(limit, Relaxed);
                    }
                }
                (next, previous, fresh)
            })
            .await
            .unwrap_or_default();
        }
    }
}

#[test]
fn slow_drain_requires_persistent_unsent_bytes_and_valid_ack_progress() {
    use std::time::{Duration, Instant};
    let now = Instant::now();
    let prev = Sample {
        cookie: 1,
        acked: 100,
        unsent: 65536,
        at: Some(now),
        ..Sample::default()
    };
    let mut next = Sample {
        at: Some(now + Duration::from_millis(400)),
        ..prev
    };
    assert_eq!(next.penalty(prev), 4);
    assert!(!next.draining_queue(prev));
    next.acked += 65536;
    assert!(next.draining_queue(prev));
    assert!(!next.draining_queue(Sample { cookie: 2, ..prev }));
    assert!(!next.draining_queue(Sample { unsent: 0, ..prev }));
    assert_eq!(next.penalty(prev), 2);
    next.acked += 65536;
    assert_eq!(next.penalty(prev), 1);
    next.acked += 65536 * 3;
    assert_eq!(next.penalty(prev), 0);
    next.acked = 99;
    assert_eq!(next.penalty(prev), 0);
    next.acked = 100;
    next.unsent = 1024;
    assert_eq!(next.penalty(prev), 0);
    next.unsent = 65536;
    assert_eq!(next.penalty(Sample { unsent: 0, ..prev }), 0);
    next.cookie = 2;
    assert_eq!(next.penalty(prev), 0);
    next.cookie = 1;
    next.at = Some(now + Duration::from_secs(3));
    assert_eq!(next.penalty(prev), 0);
}

// Round toward the new sample. Truncating (old + 3 * new) / 4
// permanently hides a sustained one-band increase from an idle link.
#[cfg(any(target_os = "linux", test))]
fn smooth_delay(old: u64, new: u64) -> u64 {
    if new >= old {
        new - (new - old) / 4
    } else {
        new + (old - new) / 4
    }
}

#[test]
fn adaptive_delay_tracks_small_changes_and_clears() {
    assert_eq!(smooth_delay(0, 1), 1);
    assert_eq!(smooth_delay(1, 2), 2);
    assert_eq!(smooth_delay(0, 8), 6);
    assert_eq!(smooth_delay(8, 0), 2);
    assert_eq!(smooth_delay(1, 0), 0);
    for old in 0..=16 {
        for new in 0..=16 {
            let mut value = old;
            for _ in 0..4 {
                value = smooth_delay(value, new);
                assert!((old.min(new)..=old.max(new)).contains(&value));
            }
            assert_eq!(value, new);
        }
    }
}

// EWMA alpha=1/2, in quarter-slot units. A missing peer update decays independently.
fn smooth(old: u8, current: u8) -> u8 {
    old / 2 + current * 2
}
// Direction is unknown at admission. Favor the worse sender without adding
// two full penalties for the same path.
fn combined(up: u8, down: u8) -> usize {
    usize::from(up.max(down) + up.min(down) / 2)
        .div_ceil(4)
        .min(4)
}
#[test]
fn sender_feedback_decays_and_is_symmetric() {
    assert_eq!(smooth(0, 4), 8);
    assert_eq!(smooth(8, 0), 4);
    assert_eq!(smooth(1, 0), 0);
    assert_eq!(combined(0, 12), combined(12, 0));
    assert_eq!(combined(16, 16), 4);
}

#[test]
fn backlog_drop_is_socket_local_and_idle_resets_history() {
    let now = std::time::Instant::now();
    let a = Sample {
        cookie: 1,
        unsent: 65536,
        baseline_rate: 16 << 20,
        at: Some(now),
        ..Default::default()
    };
    let b = Sample {
        acked: 1 << 20,
        at: Some(now + std::time::Duration::from_millis(250)),
        ..a
    };
    assert_eq!(b.progress(a), (13 << 20, 4));
    assert_eq!(Sample { cookie: 2, ..b }.progress(a), (0, 0));
    assert_eq!(Sample { unsent: 0, ..b }.progress(a), (0, 0));
    assert_eq!(
        Sample {
            acked: 4 << 20,
            ..b
        }
        .progress(a),
        (16 << 20, 0)
    );
}

#[test]
fn adaptive_feedback_distinguishes_loss_from_queue_inflation() {
    use std::time::{Duration, Instant};
    let now = Instant::now();
    let old = Sample {
        cookie: 1,
        acked: 100,
        unsent: 1048576,
        rtt_us: 30000,
        min_rtt_us: 30000,
        at: Some(now),
        ..Sample::default()
    };
    let next = Sample {
        acked: 100 + 4 * 1024 * 1024,
        data_segments: 3000,
        rtt_us: 90000,
        at: Some(now + Duration::from_millis(400)),
        ..old
    };
    let (delay, rate, lossy) = next.adaptive(old);
    assert!(delay > 0 && rate > 0 && !lossy);
    assert_eq!(
        next.adaptive(Sample {
            rtt_us: 90000,
            ..old
        })
        .1,
        13107200
    );
    let loss = Sample {
        retrans: 60,
        ..next
    };
    assert_eq!(loss.adaptive(old), (delay + 1, 0, true));
    assert_eq!(Sample { cookie: 2, ..next }.adaptive(old), (0, 0, false));
    assert_eq!(Sample { unsent: 0, ..loss }.adaptive(old), (2, 0, false));
    // A single backed-up sample does not justify splitting writes.
    assert_eq!(loss.adaptive(Sample { unsent: 0, ..old }), (2, 0, false));
    let fast = Sample {
        acked: 100 + 16 * 1024 * 1024,
        rtt_us: 30000,
        ..next
    };
    assert_eq!(fast.adaptive(old), (0, 0, false));
}

#[test]
fn window_hint_requires_two_queued_samples_on_the_same_socket() {
    let now = std::time::Instant::now();
    let a = Sample {
        cookie: 1,
        at: Some(now),
        min_rtt_us: 100000,
        rtt_us: 120000,
        unsent: 32768,
        ..Default::default()
    };
    let b = Sample {
        at: Some(now + std::time::Duration::from_millis(400)),
        acked: 16000000,
        ..a
    };
    assert_eq!(b.window_hint(a), 4600000);
    assert_eq!(
        Sample {
            acked: 24000000,
            ..b
        }
        .window_hint(a),
        7500000
    );
    assert_eq!(
        Sample {
            rtt_us: 140000,
            ..b
        }
        .window_hint(a),
        4200000
    );
    let queued = Sample {
        rtt_us: 109000,
        ..a
    };
    let next = Sample {
        at: Some(now + std::time::Duration::from_millis(200)),
        acked: 8000000,
        ..queued
    };
    assert_eq!(next.window_hint(queued), 4600000);
    assert_eq!(next.upload_hint(queued), 0);
    assert_eq!(b.upload_hint(a), 4600000);
    assert_eq!(
        Sample {
            rtt_us: 105000,
            ..next
        }
        .window_hint(queued),
        0
    );
    assert_eq!(
        Sample { unsent: 0, ..b }.window_hint(Sample { unsent: 0, ..a }),
        0
    );
    assert_eq!(b.window_hint(Sample { cookie: 2, ..a }), 0);
    assert_eq!(
        b.window_hint(Sample {
            rtt_us: 101000,
            ..a
        }),
        0
    );
    assert_eq!(Sample { acked: 0, ..b }.window_hint(a), 0);
    assert_eq!(
        Sample {
            acked: u64::MAX,
            ..b
        }
        .window_hint(a),
        8 << 20
    );
}
