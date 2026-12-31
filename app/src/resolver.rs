use super::{ops::Failure, settings};
use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    sync::{Arc, Mutex},
    thread,
};
use tokio::sync::{OnceCell, broadcast, mpsc};
use wssmux_transport::Deadline;

const MAX_WORKERS: usize = 16;

pub(super) type Answers = Result<Vec<SocketAddr>, Failure>;

type Flights = Arc<Mutex<std::collections::HashMap<Arc<str>, Arc<Flight>>>>;

#[derive(Debug)]
struct Flight {
    budget: Deadline,
    tx: broadcast::Sender<Option<Answers>>,
}

impl Flight {
    fn join(&self) -> Option<broadcast::Receiver<Option<Answers>>> {
        (!self.budget.remaining().is_zero()).then(|| self.tx.subscribe())
    }
}

// Share only a live request. If the system call stalls beyond its original
// budget, a new request can retry without waiting on it indefinitely.
#[derive(Debug)]
struct Lookup {
    host: Arc<str>,
    flights: Flights,
    flight: Arc<Flight>,
}

impl Lookup {
    #[cfg(test)]
    fn register(
        flights: &Flights,
        host: Arc<str>,
        budget: Deadline,
    ) -> (Option<Self>, broadcast::Receiver<Option<Answers>>) {
        let (job, rx, _) = Self::subscribe(flights, host, budget);
        (job, rx)
    }

    fn subscribe(
        flights: &Flights,
        host: Arc<str>,
        budget: Deadline,
    ) -> (Option<Self>, broadcast::Receiver<Option<Answers>>, Deadline) {
        let mut active = flights.lock().unwrap();
        if let Some(f) = active.get(&host)
            && let Some(rx) = f.join()
        {
            return (None, rx, f.budget);
        }
        // The previous OS call can remain blocked beyond its owner's
        // deadline. Carry live subscribers onto the replacement channel
        // without starting extra OS calls for a burst of near-simultaneous
        // timeouts. Each subscriber still has its own outer deadline.
        let (tx, rx) = match active.get(&host) {
            Some(old) if old.tx.receiver_count() != 0 => (old.tx.clone(), old.tx.subscribe()),
            _ => broadcast::channel(1),
        };
        let flight = Arc::new(Flight { budget, tx });
        active.insert(host.clone(), flight.clone());
        (
            Some(Self {
                host,
                flights: flights.clone(),
                flight,
            }),
            rx,
            budget,
        )
    }

    fn detach(&self, only_if_idle: bool) -> bool {
        let mut active = self.flights.lock().unwrap();
        if only_if_idle
            && self.flight.tx.receiver_count() > 0
            && !self.flight.budget.remaining().is_zero()
        {
            return false;
        }
        let current = active
            .get(&self.host)
            .is_some_and(|v| Arc::ptr_eq(v, &self.flight));
        if current {
            active.remove(&self.host);
        }
        // Skip obsolete queued jobs. Only the current owner may publish.
        only_if_idle || current
    }

    fn finish(self, result: Answers) {
        if self.detach(false) {
            let _ = self.flight.tx.send(Some(result));
        }
    }
}

// Cancellation before enqueue must release the registration.
struct Pending(Option<Lookup>);
impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(job) = self.0.take()
            && job.detach(false)
        {
            // A superseded OS lookup can keep this channel open indefinitely.
            // Explicitly release subscribers when the queue owner is cancelled.
            let _ = job.flight.tx.send(None);
        }
    }
}

#[derive(Default)]
pub(super) struct Resolver {
    flights: Flights,
    queue: OnceCell<mpsc::Sender<Lookup>>,
    metrics_bind: Option<SocketAddr>,
}

impl Resolver {
    pub(super) fn new(metrics_bind: Option<SocketAddr>) -> Self {
        Self {
            metrics_bind,
            ..Self::default()
        }
    }

    pub(super) async fn lookup(
        &self,
        host: Arc<str>,
        backend_parallel: usize,
        budget: Deadline,
    ) -> Answers {
        // Borrow the shared sender. A failed worker startup leaves the cell
        // empty so the next request can retry.
        let queue = self
            .queue
            .get_or_try_init(|| async {
                Self::start(backend_parallel.min(MAX_WORKERS), self.metrics_bind)
            })
            .await
            .map_err(|_| Failure::Dns)?;
        loop {
            if budget.remaining().is_zero() {
                return Err(Failure::Timeout);
            }
            // Publish before reserving capacity, so all overlapping waiters
            // share the same job even when the worker queue is full.
            let (job, mut result, leader) = Lookup::subscribe(&self.flights, host.clone(), budget);
            if let Some(job) = job {
                let mut pending = Pending(Some(job));
                let permit = queue.reserve().await.map_err(|_| Failure::Dns)?;
                if budget.remaining().is_zero() {
                    return Err(Failure::Timeout);
                }
                permit.send(pending.0.take().unwrap());
            }
            // A stalled worker can keep a sender alive after several
            // replacements. Never depend on channel closure to retry.
            let reply = match leader.run(result.recv()).await {
                Ok(reply) => reply,
                Err(_) if budget.remaining() > std::time::Duration::from_millis(20) => continue,
                // Coalesce nearly simultaneous timeouts while the channel
                // remains live. A cancelled owner must still allow a retry.
                Err(_) => budget
                    .run(result.recv())
                    .await
                    .map_err(|_| Failure::Timeout)?,
            };
            match reply {
                Ok(Some(reply)) => return reply,
                Ok(None) => continue,
                // A queued job may expire before the worker starts. A later
                // subscriber can still have time to enqueue a fresh lookup.
                Err(broadcast::error::RecvError::Closed) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => return Err(Failure::Dns),
            }
        }
    }

    fn start(workers: usize, metrics_bind: Option<SocketAddr>) -> io::Result<mpsc::Sender<Lookup>> {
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
                        let Some(job) = job else { break };
                        if job.detach(true) {
                            continue;
                        }
                        let addresses = job
                            .host
                            .to_socket_addrs()
                            .map_err(|_| Failure::Dns)
                            .and_then(|raw| backend_answers(raw, metrics_bind));
                        job.finish(addresses);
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
    let queue = Resolver::start(1, None).unwrap();
    let flights = Flights::default();
    for seconds in [0, 10] {
        let budget = Deadline::after(std::time::Duration::from_secs(seconds)).unwrap();
        let (job, mut result) = Lookup::register(&flights, "127.0.0.1:80".into(), budget);
        queue.blocking_send(job.unwrap()).unwrap();
        if seconds == 0 {
            assert!(result.blocking_recv().is_err());
        } else {
            assert_eq!(
                result.blocking_recv().unwrap().unwrap().unwrap(),
                ["127.0.0.1:80".parse::<SocketAddr>().unwrap()]
            );
        }
    }
}

#[test]
fn late_subscriber_retries_when_queued_leader_expires() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let resolver = Resolver::default();
            let (queue, mut pending) = mpsc::channel(1);
            assert!(resolver.queue.set(queue).is_ok());
            let host: Arc<str> = "localhost:80".into();
            let (job, first) = Lookup::register(
                &resolver.flights,
                host.clone(),
                Deadline::after(Duration::from_secs(1)).unwrap(),
            );
            let later = resolver.lookup(host, 1, Deadline::after(Duration::from_secs(10)).unwrap());
            let mut later = std::pin::pin!(later);
            assert!(
                tokio::time::timeout(Duration::ZERO, &mut later)
                    .await
                    .is_err()
            );
            let job = job.unwrap();
            assert_eq!(job.flight.tx.receiver_count(), 2);
            tokio::time::advance(Duration::from_secs(2)).await;
            drop(first);
            assert!(job.detach(true));
            drop(job);
            let expected = SocketAddr::from(([127, 0, 0, 1], 80));
            assert!(
                tokio::time::timeout(Duration::ZERO, &mut later)
                    .await
                    .is_err()
            );
            pending.try_recv().unwrap().finish(Ok(vec![expected]));
            let reply = later.await;
            assert_eq!(reply.unwrap(), [expected]);
        });
}

#[test]
fn late_subscribers_receive_the_replacement_even_if_the_os_call_stalls() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            for stale_finishes_first in [false, true] {
                let flights = Flights::default();
                let host: Arc<str> = "localhost:80".into();
                let budget = || Deadline::after(Duration::from_secs(3)).unwrap();
                let (mut stalled, first) = Lookup::register(&flights, host.clone(), budget());
                tokio::time::advance(Duration::from_secs(2)).await;
                let (joined, mut late) = Lookup::register(&flights, host.clone(), budget());
                assert!(joined.is_none());
                tokio::time::advance(Duration::from_millis(1100)).await;
                drop(first);
                let (next, mut fresh) = Lookup::register(&flights, host, budget());
                if stale_finishes_first {
                    stalled.take().unwrap().finish(Err(Failure::Dns));
                }
                let expected = SocketAddr::from(([127, 0, 0, 1], 80));
                next.unwrap().finish(Ok(vec![expected]));
                assert_eq!(late.try_recv().unwrap().unwrap().unwrap(), [expected]);
                assert_eq!(fresh.try_recv().unwrap().unwrap().unwrap(), [expected]);
                if let Some(old) = stalled {
                    old.finish(Err(Failure::Dns));
                }
                assert!(flights.lock().unwrap().is_empty());
                assert!(late.try_recv().is_err());
            }
        });
}

#[test]
fn shared_lookup_outlives_one_waiter_and_never_caches() {
    let flights = Flights::default();
    let host: Arc<str> = "localhost:80".into();
    let budget = Deadline::after(std::time::Duration::from_secs(10)).unwrap();
    let (job, first) = Lookup::register(&flights, host.clone(), budget);
    let (duplicate, mut second) = Lookup::register(&flights, host.clone(), budget);
    assert!(duplicate.is_none());
    drop(first);
    job.unwrap()
        .finish(Ok(vec!["127.0.0.1:80".parse().unwrap()]));
    assert_eq!(second.try_recv().unwrap().unwrap().unwrap().len(), 1);
    assert!(Lookup::register(&flights, host, budget).0.is_some());
}

// Keep an empty DNS reply distinct from a list containing only the exporter.
pub(super) fn backend_answers(
    resolved: impl Iterator<Item = SocketAddr>,
    metrics_bind: Option<SocketAddr>,
) -> Answers {
    let resolved = resolved.map(settings::dial_address);
    let Some(bind) = metrics_bind else {
        return Ok(select_addresses(resolved));
    };
    let mut excluded = false;
    let addrs = select_addresses(resolved.filter(|&dst| {
        let skip = settings::is_metrics_address(dst, bind);
        excluded |= skip;
        !skip
    }));
    if excluded && addrs.is_empty() {
        return Err(Failure::TargetNotAllowed);
    }
    Ok(addrs)
}

// Keep distinct resolver answers in order, reserving the last slot for
// a late second family.
fn select_addresses(mut resolved: impl Iterator<Item = SocketAddr>) -> Vec<SocketAddr> {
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
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let resolver = super::Resolver::default();
                let (queue, mut requests) = super::mpsc::channel(1);
                assert!(resolver.queue.set(queue).is_ok());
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
                assert_eq!(cancelled.flight.tx.receiver_count(), 0);
                cancelled.finish(Err(super::Failure::Dns));

                let next = lookup();
                let request = requests.recv().await.unwrap();
                let addr = SocketAddr::from(([127, 0, 0, 1], 80));
                request.finish(Ok(vec![addr]));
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
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let bind = "127.0.0.1:8081".parse().unwrap();
                let resolver = super::Resolver::new(Some(bind));
                let budget = super::Deadline::after(std::time::Duration::from_secs(10)).unwrap();
                assert!(matches!(
                    resolver
                        .lookup("[::ffff:127.0.0.1]:8081".into(), 1, budget)
                        .await,
                    Err(super::Failure::TargetNotAllowed)
                ));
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

#[test]
fn stalled_then_expired_replacement_cannot_strand_joiners() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let resolver = Resolver::default();
            let (queue, mut pending) = mpsc::channel(2);
            resolver.queue.set(queue).unwrap();
            let host: Arc<str> = "localhost:80".into();
            let budget = |n| Deadline::after(Duration::from_secs(n)).unwrap();
            let (stalled, _first) = Lookup::register(&resolver.flights, host.clone(), budget(1));
            let mut second = std::pin::pin!(resolver.lookup(host.clone(), 2, budget(3)));
            let mut third = std::pin::pin!(resolver.lookup(host, 2, budget(6)));
            for task in [&mut second, &mut third] {
                assert!(tokio::time::timeout(Duration::ZERO, task).await.is_err());
            }
            tokio::time::advance(Duration::from_secs(2)).await;
            for task in [&mut second, &mut third] {
                assert!(tokio::time::timeout(Duration::ZERO, task).await.is_err());
            }
            let queued = pending.try_recv().unwrap();
            tokio::time::advance(Duration::from_secs(2)).await;
            assert!(queued.detach(true));
            drop(queued);
            assert!(
                tokio::time::timeout(Duration::ZERO, &mut third)
                    .await
                    .is_err()
            );
            pending.try_recv().unwrap().finish(Ok(vec![]));
            assert!(third.await.is_ok());
            drop(stalled);
        });
}
#[test]
fn saturated_queue_shares_a_single_lookup() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let resolver = Resolver::default();
            let (queue, mut pending) = mpsc::channel(1);
            let full = queue.clone().reserve_owned().await.unwrap();
            resolver.queue.set(queue).unwrap();
            let lookup = || {
                resolver.lookup(
                    "localhost:80".into(),
                    64,
                    Deadline::after(Duration::from_secs(5)).unwrap(),
                )
            };
            let mut first = std::pin::pin!(lookup());
            let mut second = std::pin::pin!(lookup());
            for task in [&mut first, &mut second] {
                assert!(tokio::time::timeout(Duration::ZERO, task).await.is_err());
            }
            drop(full);
            assert!(
                tokio::time::timeout(Duration::ZERO, &mut first)
                    .await
                    .is_err()
            );
            pending.try_recv().unwrap().finish(Ok(vec![]));
            assert!(first.await.is_ok());
            assert!(second.await.is_ok());
            assert!(pending.try_recv().is_err());
        });
}

#[test]
fn cancelled_replacement_wakes_joiners_while_old_worker_is_stalled() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let resolver = Resolver::default();
            let (queue, mut pending) = mpsc::channel(1);
            let full = queue.clone().reserve_owned().await.unwrap();
            resolver.queue.set(queue).unwrap();
            let host: Arc<str> = "localhost:80".into();
            let budget = |n| Deadline::after(Duration::from_secs(n)).unwrap();
            let (_stalled, _rx) = Lookup::register(&resolver.flights, host.clone(), budget(1));
            tokio::time::advance(Duration::from_secs(2)).await;
            let mut owner = Box::pin(resolver.lookup(host.clone(), 2, budget(10)));
            let mut later = Box::pin(resolver.lookup(host, 2, budget(3)));
            for task in [&mut owner, &mut later] {
                assert!(tokio::time::timeout(Duration::ZERO, task).await.is_err());
            }
            drop(owner);
            drop(full);
            assert!(
                tokio::time::timeout(Duration::ZERO, &mut later)
                    .await
                    .is_err()
            );
            pending.try_recv().unwrap().finish(Ok(vec![]));
            assert!(later.await.is_ok());
        });
}

#[test]
fn short_remaining_budget_retries_on_channel_close_or_cancellation() {
    use std::time::Duration;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            for cancel in [false, true] {
                let resolver = Resolver::default();
                let (queue, mut pending) = mpsc::channel(1);
                resolver.queue.set(queue).unwrap();
                let host: Arc<str> = "localhost:80".into();
                let budget = |n| Deadline::after(Duration::from_millis(n)).unwrap();
                let (job, _first) = Lookup::register(&resolver.flights, host.clone(), budget(100));
                let mut later = std::pin::pin!(resolver.lookup(host, 1, budget(110)));
                assert!(
                    tokio::time::timeout(Duration::ZERO, &mut later)
                        .await
                        .is_err()
                );
                tokio::time::advance(Duration::from_millis(100)).await;
                assert!(
                    tokio::time::timeout(Duration::ZERO, &mut later)
                        .await
                        .is_err()
                );
                if cancel {
                    drop(Pending(job));
                } else {
                    let job = job.unwrap();
                    assert!(job.detach(true));
                    drop(job);
                }
                assert!(
                    tokio::time::timeout(Duration::ZERO, &mut later)
                        .await
                        .is_err()
                );
                pending.try_recv().unwrap().finish(Ok(vec![]));
                assert!(later.await.is_ok());
            }
        });
}
