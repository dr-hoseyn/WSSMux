//! Advisory only. Never change capacity, move a stream or wait for feedback.
#[derive(Default, Clone, Copy)]
struct Sample {
    cookie: u64,
    sent: u32,
    retrans: u32,
    rtt: u32,
    min_rtt: u32,
    lost: u32,
    cwnd: u32,
    unacked: u32,
}

impl Sample {
    fn penalty(self, prev: Self) -> usize {
        if self.cookie != prev.cookie {
            return 0;
        }
        let tx = self.sent.wrapping_sub(prev.sent);

        let retrans = self.retrans.wrapping_sub(prev.retrans);
        // Only the sender knows its own retransmission counters.
        let loss = if (tx >= 16 && retrans > tx / 50) || (self.lost > 0 && retrans > 0) {
            3
        } else if tx >= 16 && retrans > 0 {
            1
        } else {
            0
        };
        let delay = self.min_rtt > 0
            && self.rtt > self.min_rtt.saturating_add((self.min_rtt / 2).max(5000))
            && tx >= 8;
        // Window and in-flight counts are both in segments. A small idle
        // initial window is not evidence of congestion.
        let tight = self.cwnd > 0
            && tx >= 8
            && (u64::from(self.unacked) * 4 >= u64::from(self.cwnd) * 3
                || (self.unacked > 0 && self.cwnd <= prev.cwnd / 2));
        (loss + usize::from(delay) + usize::from(tight)).min(4)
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
                let field =
                    |i: usize| Some(u32::from_ne_bytes(data.get(i..i + 4)?.try_into().ok()?));
                return Some(Sample {
                    cookie: u64::from_ne_bytes(b[60..68].try_into().ok()?),
                    sent: field(156)?,

                    retrans: field(100)?,

                    rtt: field(68)?,
                    min_rtt: field(148)?,
                    lost: field(32)?,
                    cwnd: field(80)?,
                    unacked: field(24)?,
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

    // One snapshot per process, no per-session task or retained TCP handle.
    pub(crate) async fn publish(app: Arc<App>) {
        sample(app, None).await
    }
    pub(in crate::server) async fn run(app: Arc<App>, pool: Arc<Pool>) {
        sample(app, Some(pool)).await
    }
    async fn sample(app: Arc<App>, pool: Option<Arc<Pool>>) {
        let mut previous: HashMap<Pair, (Sample, u8, u8)> = HashMap::new();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if pool.is_some() && app.halt.token().requested() {
                return;
            }
            let links: Vec<_> = if let Some(pool) = &pool {
                pool.state
                    .lock()
                    .unwrap()
                    .entries
                    .iter()
                    .filter_map(|e| {
                        Some((
                            e.link.endpoints?,
                            e.link.session.clone(),
                            Some(e.link.clone()),
                        ))
                    })
                    .collect()
            } else {
                app.sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|t| {
                        let session = t.session.upgrade()?;
                        if !session.tcp_score_requested() {
                            return None;
                        }
                        Some((t.endpoints?, session, None))
                    })
                    .collect()
            };
            if links.is_empty() {
                previous.clear();
                continue;
            }
            let owner = app.clone();
            previous = tokio::task::spawn_blocking(move || {
                let sock = open().ok();
                let mut next = HashMap::new();
                for (i, (pair, session, link)) in links.into_iter().enumerate() {
                    let mut local = 0;
                    let mut remote = 0;
                    let current = sock.as_ref().and_then(|fd| query(fd, pair, i as u32 + 1));
                    if let Some(s) = current {
                        owner.metrics.tcp_samples.fetch_add(1, Relaxed);
                        if let Some(&(old, score, peer)) = previous.get(&pair)
                            && old.cookie == s.cookie
                        {
                            local = super::smooth(score, s.penalty(old) as u8);
                            remote = peer / 2;
                        }
                    }
                    if let Some(link) = link {
                        if let Some(value) = session.take_tcp_score() {
                            remote = value;
                            owner.metrics.peer_scores.fetch_add(1, Relaxed);
                        }
                        let penalty = super::combined(local, remote);
                        if penalty > 0 {
                            owner.metrics.tcp_penalized.fetch_add(1, Relaxed);
                        }
                        link.penalty.store(penalty, Relaxed);
                    } else if current.is_some() && local > 0 {
                        session.report_tcp_score(local);
                    }
                    if let Some(s) = current {
                        next.insert(pair, (s, local, remote));
                    }
                }
                next
            })
            .await
            .unwrap_or_default();
        }
    }
}

#[test]
fn window_pressure_requires_activity_and_a_known_window() {
    let old = Sample {
        cwnd: 80,
        ..Sample::default()
    };
    let mut s = Sample { unacked: 60, ..old };
    assert_eq!(s.penalty(old), 0);
    s.sent = 80;
    assert_eq!(s.penalty(old), 1);
    s.unacked = 10;
    assert_eq!(s.penalty(old), 0);
    s.cwnd = 36;
    assert_eq!(s.penalty(old), 1);
    s.cwnd = 0;
    assert_eq!(s.penalty(old), 0);
    s.sent = 5;
    s.retrans = 1;
    let wrapped = Sample {
        sent: u32::MAX - 30,
        retrans: u32::MAX,
        ..old
    };
    assert_eq!(s.penalty(wrapped), 3);
}
#[test]
fn feedback_is_bounded_and_expires() {
    let prev = Sample::default();
    let mut s = Sample {
        sent: 100,
        retrans: 5,

        min_rtt: 20000,
        rtt: 40000,
        ..prev
    };
    assert_eq!(s.penalty(prev), 4);
    assert_eq!(s.penalty(s), 0);
    s.retrans = 0;
    assert_eq!(s.penalty(prev), 1);
    s.cookie = 1;
    assert_eq!(s.penalty(prev), 0);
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
