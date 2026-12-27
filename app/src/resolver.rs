use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    sync::{Arc, Mutex},
    thread,
};
use tokio::sync::{OnceCell, mpsc, oneshot};
use wssmux_transport::Deadline;

const MAX_WORKERS: usize = 16;

struct Lookup {
    host: Arc<str>,
    budget: Deadline,
    reply: oneshot::Sender<io::Result<Vec<SocketAddr>>>,
}

#[derive(Default)]
pub(super) struct Resolver(OnceCell<mpsc::Sender<Lookup>>);

impl Resolver {
    pub(super) async fn lookup(
        &self,
        host: Arc<str>,
        backend_parallel: usize,
        budget: Deadline,
    ) -> io::Result<Vec<SocketAddr>> {
        // Borrow the shared sender. A failed worker startup leaves the cell
        // empty so the next request can retry.
        let queue = self
            .0
            .get_or_try_init(|| async { Self::start(backend_parallel.min(MAX_WORKERS)) })
            .await?;
        let (reply, result) = oneshot::channel();
        queue
            .send(Lookup {
                host,
                budget,
                reply,
            })
            .await
            .map_err(io::Error::other)?;
        result.await.map_err(io::Error::other)?
    }

    fn start(workers: usize) -> io::Result<mpsc::Sender<Lookup>> {
        let (queue, receiver) = mpsc::channel::<Lookup>(workers);
        let receiver = Arc::new(Mutex::new(receiver));
        for index in 0..workers {
            let receiver = receiver.clone();
            // The system resolver cannot be interrupted. Detached workers don't
            // occupy Tokio's blocking pool or extend its shutdown.
            let worker = thread::Builder::new()
                .name("wssmux-dns".into())
                .spawn(move || {
                    loop {
                        let job = receiver.lock().unwrap().blocking_recv();
                        let Some(Lookup {
                            host,
                            reply,
                            budget,
                        }) = job
                        else {
                            break;
                        };
                        // The caller may not have polled its timeout yet.
                        if !reply.is_closed() && !budget.remaining().is_zero() {
                            let addresses = host.to_socket_addrs().map(select_addresses);
                            let _ = reply.send(addresses);
                        }
                    }
                });
            if let Err(error) = worker {
                if index == 0 {
                    return Err(error);
                }
                // Keep using the workers that already started.
                break;
            }
        }
        Ok(queue)
    }
}

#[test]
fn worker_skips_expired_jobs_with_a_live_receiver() {
    use std::time::Duration;
    let queue = Resolver::start(1).unwrap();
    for duration in [Duration::ZERO, Duration::from_secs(10)] {
        let (reply, result) = oneshot::channel();
        queue
            .blocking_send(Lookup {
                host: "127.0.0.1:80".into(),
                budget: Deadline::after(duration).unwrap(),
                reply,
            })
            .unwrap();
        if duration.is_zero() {
            assert!(result.blocking_recv().is_err());
        } else {
            assert_eq!(
                result.blocking_recv().unwrap().unwrap(),
                ["127.0.0.1:80".parse::<SocketAddr>().unwrap()]
            );
        }
    }
}

// Keep distinct resolver answers in order, reserving the last slot for
// a late second family.
pub(super) fn select_addresses(resolved: impl Iterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut resolved = resolved.map(super::settings::dial_address);
    let mut addrs = Vec::with_capacity(resolved.size_hint().1.unwrap_or(8).min(8));
    for addr in resolved.by_ref() {
        if !addrs.contains(&addr) {
            addrs.push(addr);
            if addrs.len() == 8 {
                break;
            }
        }
    }
    if addrs.len() == 8 {
        let v4 = addrs[0].is_ipv4();
        if addrs.iter().all(|a| a.is_ipv4() == v4)
            && let Some(other) = resolved.find(|a| a.is_ipv4() != v4)
        {
            addrs[7] = other;
        }
    }
    addrs
}

#[cfg(test)]
mod tests {
    use super::{SocketAddr, select_addresses};

    #[test]
    fn cancelled_lookup_leaves_the_shared_queue_usable() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let resolver = super::Resolver::default();
                let (queue, mut requests) = super::mpsc::channel(1);
                assert!(resolver.0.set(queue).is_ok());
                let resolver = std::sync::Arc::new(resolver);
                let lookup = || {
                    let resolver = resolver.clone();
                    tokio::spawn(async move {
                        resolver
                            .lookup(
                                "localhost:80".into(),
                                1,
                                super::Deadline::after(std::time::Duration::from_secs(10)).unwrap(),
                            )
                            .await
                    })
                };
                let first = lookup();
                let cancelled = requests.recv().await.unwrap();
                assert_eq!(requests.sender_strong_count(), 1);
                first.abort();
                assert!(first.await.unwrap_err().is_cancelled());
                assert!(cancelled.reply.is_closed());

                let next = lookup();
                let request = requests.recv().await.unwrap();
                let addr = SocketAddr::from(([127, 0, 0, 1], 80));
                request.reply.send(Ok(vec![addr])).unwrap();
                assert_eq!(next.await.unwrap().unwrap(), [addr]);
                drop(resolver);
                assert!(requests.recv().await.is_none());
            });
    }

    #[test]
    fn short_exact_answer_sets_do_not_reserve_all_eight_slots() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 80));
        let one = select_addresses(std::iter::once(addr));
        assert_eq!(one, [addr]);
        assert_eq!(one.capacity(), 1);
        assert_eq!(select_addresses(std::iter::empty()).capacity(), 0);
    }

    #[test]
    fn worker_returns_addresses_after_invalid_input() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let resolver = super::Resolver::default();
                assert!(
                    resolver
                        .lookup(
                            "missing-port".into(),
                            1,
                            super::Deadline::after(std::time::Duration::from_secs(10)).unwrap()
                        )
                        .await
                        .is_err()
                );
                let expected = SocketAddr::from(([127, 0, 0, 1], 8080));
                assert_eq!(
                    resolver
                        .lookup(
                            "127.0.0.1:8080".into(),
                            1,
                            super::Deadline::after(std::time::Duration::from_secs(10)).unwrap()
                        )
                        .await
                        .unwrap(),
                    [expected]
                );
            });
    }

    #[test]
    fn late_dns_family_survives_address_cap() {
        let v4: SocketAddr = "127.0.0.1:80".parse().unwrap();
        let v6: SocketAddr = "[::1]:80".parse().unwrap();
        for (first, last) in [(v4, v6), (v6, v4)] {
            let same_family: Vec<_> = (80..89)
                .map(|port| SocketAddr::new(first.ip(), port))
                .collect();
            let answers = same_family.iter().copied();
            assert_eq!(select_addresses(answers.clone()), same_family[..8]);
            let picked = select_addresses(answers.chain([last]));
            assert_eq!(&picked[..7], &same_family[..7]);
            assert_eq!(picked[7], last);
        }
    }

    #[test]
    fn duplicate_dns_answers_leave_room_for_same_family_fallback() {
        let first = SocketAddr::from(([127, 0, 0, 1], 80));
        let next = SocketAddr::from(([127, 0, 0, 2], 80));
        let answers = std::iter::repeat_n(first, 12).chain([next, first, next]);
        assert_eq!(select_addresses(answers), [first, next]);
    }

    #[test]
    fn mixed_answers_stop_at_the_eighth_distinct_address() {
        let v6 = SocketAddr::from(([0u16; 8], 80));
        let answers = std::iter::once(v6)
            .chain((1..=7).map(|port| SocketAddr::from(([127, 0, 0, 1], port))))
            .chain(std::iter::once_with(|| {
                panic!("read past a complete mixed set")
            }));
        let selected = select_addresses(answers);
        assert_eq!(selected.len(), 8);
        assert_eq!(selected[0], v6);
        assert_eq!(selected[7].port(), 7);
        assert!(select_addresses(std::iter::empty()).is_empty());
    }
}
