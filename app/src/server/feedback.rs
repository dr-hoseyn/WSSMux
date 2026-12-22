//! Advisory only. Never change capacity, move a stream or wait for feedback.
#[derive(Default, Clone, Copy)]
struct Sample {
    cookie: u64,
    sent: u32,
    received: u32,
    retrans: u32,
    ooo: u32,
    rtt: u32,
    min_rtt: u32,
    lost: u32,
}

impl Sample {
    fn penalty(self, prev: Self) -> usize {
        if self.cookie != prev.cookie {
            return 0;
        }
        let tx = self.sent.wrapping_sub(prev.sent);
        let rx = self.received.wrapping_sub(prev.received);
        let retrans = self.retrans.wrapping_sub(prev.retrans);
        let reordered = self.ooo.wrapping_sub(prev.ooo);
        // Out-of-order delivery is weaker evidence than local retransmission.
        // Require recent activity and forget history after one idle interval.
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
        let disorder = rx >= 32 && reordered > rx / 20;
        (loss + usize::from(delay) + usize::from(disorder)).min(4)
    }
}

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
                // Fixed offsets in linux/tcp.h struct tcp_info. Older kernels
                // may omit the receive-side out-of-order counter.
                let field =
                    |i: usize| Some(u32::from_ne_bytes(data.get(i..i + 4)?.try_into().ok()?));
                return Some(Sample {
                    cookie: u64::from_ne_bytes(b[60..68].try_into().ok()?),
                    sent: field(156)?,
                    received: field(152)?,
                    retrans: field(100)?,
                    ooo: field(224).unwrap_or(0),
                    rtt: field(68)?,
                    min_rtt: field(148)?,
                    lost: field(32)?,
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

    pub(in crate::server) async fn run(app: Arc<App>, pool: Arc<Pool>) {
        let mut halt = app.halt.token();
        let mut previous = HashMap::new();
        while tokio::time::timeout(Duration::from_secs(1), halt.cancelled())
            .await
            .is_err()
        {
            let links: Vec<_> = pool
                .state
                .lock()
                .unwrap()
                .entries
                .iter()
                .map(|e| e.link.clone())
                .collect();
            let metrics = app.clone();
            let result = tokio::task::spawn_blocking(move || {
                let sock = open().ok();
                let mut next = HashMap::new();
                for (i, link) in links.iter().enumerate() {
                    let mut penalty = 0;
                    if let Some(pair) = link.endpoints
                        && let Some(s) = sock.as_ref().and_then(|fd| query(fd, pair, i as u32 + 1))
                    {
                        metrics.metrics.tcp_samples.fetch_add(1, Relaxed);
                        if let Some(old) = previous.get(&pair) {
                            penalty = s.penalty(*old);
                        }
                        next.insert(pair, s);
                    }
                    if penalty > 0 {
                        metrics.metrics.tcp_penalized.fetch_add(1, Relaxed);
                    }
                    link.penalty.store(penalty, Relaxed);
                }
                next
            })
            .await;
            previous = result.unwrap_or_default();
        }
    }
}

#[test]
fn feedback_is_bounded_and_expires() {
    let prev = Sample::default();
    let mut s = Sample {
        sent: 100,
        retrans: 5,
        received: 100,
        ooo: 10,
        min_rtt: 20000,
        rtt: 40000,
        ..prev
    };
    assert_eq!(s.penalty(prev), 4);
    assert_eq!(s.penalty(s), 0);
    s.retrans = 0;
    assert_eq!(s.penalty(prev), 2);
    s.cookie = 1;
    assert_eq!(s.penalty(prev), 0);
}
