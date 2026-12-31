use super::*;
use crate::settings::MAX_BACKEND_MEMBERS;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use tokio::time::Instant;

pub(super) async fn exact(stream: &Stream, mut buf: &mut [u8]) -> Result<()> {
    while !buf.is_empty() {
        let n = stream.read(buf).await?;
        if n == 0 {
            return Err("short target".into());
        }
        buf = &mut buf[n..]
    }
    Ok(())
}
// Bound both the number of
// peer-supplied lists and the number of members, as in the Go client.
#[derive(Default)]
pub(super) struct Backends {
    groups: Mutex<std::collections::HashMap<String, Group>>,
    next_attempt: AtomicU64,
}
#[derive(Default)]
struct Group {
    next: usize,
    ticket: u8,
    members: Vec<(u64, Member)>,
    probes: Arc<Probes>,
}

// Only first-choice dials compete for a probe. A last-resort fallback
// stays available even if another task is already trying that member.
#[derive(Default)]
struct Probes {
    active: AtomicUsize,
    changed: tokio::sync::Notify,
}

struct Probe {
    probes: Arc<Probes>,
    bit: usize,
    retry: bool,
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.probes.active.fetch_and(!self.bit, Relaxed);
        self.probes.changed.notify_waiters();
    }
}
#[derive(Clone, Copy)]
enum Member {
    Unknown,
    Connected,
    RetryAt(Instant),
}
// The order stays in the dial future across every fallback attempt.
const _: () = assert!(MAX_BACKEND_MEMBERS <= u8::MAX as usize + 1);
const _: () = assert!(MAX_BACKEND_MEMBERS <= usize::BITS as usize);
impl Group {
    fn refresh(&self, remaining: &mut [u8], now: Instant) {
        // Other streams can discover both working and cooling members
        // while this dial is pending. Preserve rotation within each class
        // and keep cooling members available as a last resort.
        remaining.sort_by_key(|&i| match self.members[usize::from(i)].1 {
            Member::Connected => 0,
            Member::RetryAt(due) if due > now => 2,
            _ => 1,
        });
    }
}

impl Backends {
    fn order(&self, key: &str, order: &mut [u8], budget: Deadline) -> Option<u8> {
        let mut groups = self.groups.lock().unwrap();
        // The budget may expire while waiting for the group lock. Leave
        // both the rotation cursor and the cache untouched in that case.
        if budget.remaining().is_zero() {
            return None;
        }
        let group = if let Some(group) = groups.get_mut(key) {
            group
        } else {
            if groups.len() >= 256 {
                let victim = groups.keys().next().unwrap().clone();
                groups.remove(&victim);
            }
            groups.entry(key.to_owned()).or_default()
        };
        let count = order.len();
        group.members.resize(count, (0, Member::Unknown));
        let now = Instant::now();
        let next = group.next % count;
        let (mut ready, mut cooling) = (0, count);
        // Keep failed members as last-resort choices during cooldown.
        for i in (next..count).chain(0..next) {
            if matches!(group.members[i].1, Member::RetryAt(t) if t > now) {
                cooling -= 1;
                order[cooling] = i as u8;
            } else {
                order[ready] = i as u8;
                ready += 1;
            }
        }
        order[cooling..].reverse();
        group.next = (usize::from(order[0]) + 1) % count;
        let ticket = group.ticket;
        group.ticket = ticket.wrapping_add(1);
        Some(ticket)
    }
    // Reserve an unknown or recovering first choice under the group
    // lock. A dropped dial releases its bit even if it never produced a result.
    async fn primary(&self, key: &str, order: &mut [u8], budget: Deadline) -> Option<Probe> {
        let probes = self.groups.lock().unwrap().get(key)?.probes.clone();
        // If all cold candidates are being tested, allow one short wait
        // for a result. Never consume the fallback budget on coordination.
        let wait = (budget.remaining() / 8).min(Duration::from_millis(50));
        for pass in 0..2 {
            let changed = probes.changed.notified();
            {
                let groups = self.groups.lock().unwrap();
                let group = groups.get(key)?;
                if !Arc::ptr_eq(&probes, &group.probes) {
                    return None;
                }
                let now = Instant::now();
                let active = probes.active.load(Relaxed);
                for pos in 0..order.len() {
                    let index = usize::from(order[pos]);
                    let state = group.members[index].1;
                    if matches!(state, Member::RetryAt(t) if t > now) {
                        continue;
                    }
                    let bit = 1usize << index;
                    if matches!(state, Member::Connected) {
                        order[..=pos].rotate_right(1);
                        return None;
                    }
                    if active & bit == 0 {
                        order[..=pos].rotate_right(1);
                        probes.active.fetch_or(bit, Relaxed);
                        return Some(Probe {
                            probes: probes.clone(),
                            bit,
                            retry: matches!(state, Member::RetryAt(_))
                                && group
                                    .members
                                    .iter()
                                    .any(|m| matches!(m.1, Member::Connected)),
                        });
                    }
                }
                if active == 0 || pass == 1 {
                    break;
                }
            }
            let _ = timeout(wait, changed).await;
        }
        None
    }

    fn record(&self, key: &str, index: usize, attempt: u64, ok: bool, remaining: &mut [u8]) {
        if let Some(group) = self.groups.lock().unwrap().get_mut(key) {
            let now = Instant::now();
            let (last, member) = &mut group.members[index];
            // Only completed attempts compete for the cached result. A slow
            // predecessor still returns its own outcome to the original stream.
            if attempt >= *last {
                *last = attempt;
                *member = if ok {
                    Member::Connected
                } else {
                    Member::RetryAt(now + Duration::from_secs(10))
                };
            }
            if !ok {
                group.refresh(remaining, now);
            }
        }
    }

    #[cfg(test)]
    fn observe(&self, key: &str, index: usize, ok: bool, remaining: &mut [u8]) {
        self.record(
            key,
            index,
            self.next_attempt.fetch_add(1, Relaxed),
            ok,
            remaining,
        );
    }
}

// Observe both lanes even when the relay is waiting on a different socket.
// A clean FIN leaves the opposite direction usable.
pub(super) async fn aborted(stream: &Stream, second: Option<&Stream>) -> wssmux_smux::Error {
    match second {
        Some(side) => match either(pin!(stream.aborted()), pin!(side.aborted())).await {
            Side::First(e) | Side::Second(e) => e,
        },
        None => stream.aborted().await,
    }
}

pub async fn backend(
    app: &App,
    stream: &Stream,
    stop: Stop,
    len: [u8; 2],
    second: Option<&Stream>,
    duplex: bool,
    limit: Instant,
) -> Result<()> {
    let prelude_started = Instant::now();
    let read_target = pin!(tokio::time::timeout_at(limit, async {
        // Keep common host:port targets inline only while reading the prelude.
        let mut inline = [0; 64];
        let mut large;
        let size = usize::from(u16::from_be_bytes(len));
        let bytes = if size <= inline.len() {
            &mut inline[..size]
        } else {
            large = vec![0; size];
            &mut large[..]
        };
        exact(stream, bytes).await?;
        // Buffered bytes can win the timer race on a delayed poll.
        if Instant::now() >= limit {
            return Err(ops::Failure::Timeout.into());
        }
        app.backend_dials.allowed_target(bytes)
    }));
    let target = if let Some(side) = second {
        match either(side.aborted(), read_target).await {
            Side::First(error) => return Err(error.into()),
            Side::Second(target) => target??,
        }
    } else {
        read_target.await??
    };
    let budget =
        Deadline::after(Duration::from_secs(app.cfg.dial)).ok_or("invalid dial deadline")?;
    // Drop queued permits, pacing waits and in-flight dials on reset. A
    // cancelled request says nothing about the health of the destination.
    let dial = connect_target(app, target, &stop, budget);
    let tcp = match either(aborted(stream, second), dial).await {
        Side::First(e) => return Err(e.into()),
        Side::Second(result) => result.inspect_err(|_| {
            app.metrics.backend_failures.fetch_add(1, Relaxed);
        })?,
    };
    app.metrics
        .backend_us_max
        .fetch_max(prelude_started.elapsed().as_micros() as u64, Relaxed);
    app.metrics.backend_count.fetch_add(1, Relaxed);
    #[cfg(feature = "diagnostics")]
    if app.trace
        && let Ok(addr) = tcp.local_addr()
    {
        trace_line!("BACKEND_US {} {}", addr.port(), crate::ops::event_us());
    }
    bridge(
        Endpoint::new(tcp, true),
        stream,
        stop,
        app,
        second,
        second.filter(|_| duplex),
        [None; 2],
    )
    .await
    .inspect_err(|_| {
        app.metrics.relay_failures.fetch_add(1, Relaxed);
    })
}

// Limit starts as well as concurrent connects. Fast local handshakes
// can fill a slow accept queue before any connect starts to block.
#[derive(Default)]
pub(super) struct Pacer {
    next: tokio::sync::Mutex<Option<Instant>>,
    recovering_until: Mutex<Option<Instant>>,
}

impl Pacer {
    pub(super) fn reconnected(&self) {
        *self.recovering_until.lock().unwrap() = Some(Instant::now() + Duration::from_secs(3));
    }

    fn effective_rate(&self, rate: u32, now: Instant) -> u32 {
        if rate > 1024
            && self
                .recovering_until
                .lock()
                .unwrap()
                .is_some_and(|end| now < end)
        {
            1024
        } else {
            rate
        }
    }

    // Let only one waiter per target join the global FIFO. Release the
    // local turn before TCP connect so handshakes can still overlap.
    async fn wait_target(
        &self,
        rate: u32,
        budget: Deadline,
        gate: Option<&tokio::sync::Mutex<()>>,
    ) -> bool {
        if rate != 0
            && let Some(gate) = gate
        {
            let Ok(_turn) = budget.run(gate.lock()).await else {
                return false;
            };
            return self.wait(rate, budget).await;
        }
        self.wait(rate, budget).await
    }

    async fn wait(&self, rate: u32, budget: Deadline) -> bool {
        if rate == 0 {
            return !budget.remaining().is_zero();
        }
        // Only the FIFO head sleeps. Commit its slot immediately before the
        // dial so cancellation anywhere in the queue leaves no pacing debt.
        let Ok(mut next) = budget.run(self.next.lock()).await else {
            return false;
        };
        let now = Instant::now();
        let rate = self.effective_rate(rate, now);
        let mut proposed = *next;
        let Some(due) = Self::reserve(&mut proposed, rate, now, budget.remaining()) else {
            return false;
        };
        if due > now {
            tokio::time::sleep_until(due).await;
            // A late wake can refill the entire burst. Charge this start
            // against that burst while retaining any outstanding pacing debt.
            let earliest = Instant::now() + Self::interval(rate);
            proposed = proposed.map(|slot| slot.max(earliest));
        }
        // A late timer wake must not start a TCP dial after the shared deadline.
        if budget.remaining().is_zero() {
            return false;
        }
        *next = proposed;
        true
    }

    fn interval(rate: u32) -> Duration {
        Duration::from_nanos(1_000_000_000u64.div_ceil(u64::from(rate)))
    }

    fn reserve(
        next: &mut Option<Instant>,
        rate: u32,
        now: Instant,
        remaining: Duration,
    ) -> Option<Instant> {
        let interval = Self::interval(rate);
        let burst = interval * (rate.min(32) - 1);
        let slot = next.unwrap_or(now).max(now);
        let due = slot.checked_sub(burst).unwrap_or(now).max(now);
        if due.duration_since(now) >= remaining {
            return None;
        }
        *next = Some(slot + interval);
        Some(due)
    }
}

#[test]
fn reconnect_pacing_is_temporary_and_never_raises_the_limit() {
    let pacer = Pacer::default();
    assert_eq!(pacer.effective_rate(8192, Instant::now()), 8192);
    pacer.reconnected();
    let now = Instant::now();
    assert_eq!(pacer.effective_rate(8192, now), 1024);
    assert_eq!(pacer.effective_rate(0, now), 0);
    assert_eq!(pacer.effective_rate(512, now), 512);
    assert_eq!(
        pacer.effective_rate(8192, now + Duration::from_secs(3)),
        8192
    );
}

pub(super) const READINESS_PARALLEL: usize = 16;

// Older peers do not send a map selection. Probe each distinct group once
// so repeated allow entries cannot queue behind their own per-target limit.
fn readiness_targets(targets: &[String]) -> Vec<usize> {
    let mut seen = std::collections::HashSet::new();
    targets
        .iter()
        .enumerate()
        .filter_map(|(i, target)| seen.insert(target).then_some(i))
        .collect()
}

/// Probe the mapped groups, or all allow groups when the peer is older.
pub(super) async fn check_backends(app: &Arc<App>, selected: Option<Vec<usize>>) -> Result<()> {
    let targets = app.cfg.allowed.as_ref().ok_or("client targets required")?;
    let mut selected = selected
        .unwrap_or_else(|| readiness_targets(targets))
        .into_iter();
    let mut probes = JoinSet::new();
    let mut failures = Vec::new();
    loop {
        while probes.len() < READINESS_PARALLEL {
            let Some(index) = selected.next() else { break };
            if index >= targets.len() {
                return Err("invalid readiness target".into());
            }
            let app = app.clone();
            probes.spawn(async move {
                // The task owns an Arc to the same immutable allow list.
                let target = &app.cfg.allowed.as_ref().unwrap()[index];
                let budget = Deadline::after(Duration::from_secs(app.cfg.dial.min(3))).unwrap();
                let result = match app.backend_dials.target(target) {
                    Ok(target) => connect_target(&app, target, &app.halt.token(), budget).await,
                    Err(error) => Err(error),
                };
                (
                    index,
                    result
                        .err()
                        .map(|error| ops::failure_reason(error.as_ref())),
                )
            });
        }
        let Some(result) = probes.join_next().await else {
            break;
        };
        let (index, reason) = result?;
        if let Some(reason) = reason {
            failures.push((index, reason));
        }
    }
    if failures.is_empty() {
        return Ok(());
    }
    failures.sort_unstable();
    let details: Vec<_> = failures
        .iter()
        .map(|&(i, reason)| format!("{} ({reason})", targets[i]))
        .collect();
    Err(format!("backends not ready: {}", details.join(", ")).into())
}

pub(super) struct BackendDials {
    global: Semaphore,
    targets: std::collections::HashMap<String, DialPlan>,
}

struct DialPlan {
    limit: Option<Semaphore>,
    pace: Option<tokio::sync::Mutex<()>>,
    members: Box<[Destination]>,
}

enum Destination {
    Address(SocketAddr),
    Host(Arc<str>),
}

impl Destination {
    fn parse(entry: &str) -> Self {
        match settings::backend_address(entry) {
            Some(dst) => Self::Address(dst),
            None => Self::Host(entry.into()),
        }
    }
}

struct AllowedTarget<'a> {
    name: &'a str,
    plan: &'a DialPlan,
}

struct BackendDialPermit<'a> {
    _global: tokio::sync::SemaphorePermit<'a>,
    _target: Option<tokio::sync::SemaphorePermit<'a>>,
}

impl BackendDials {
    pub(super) fn new(parallel: usize, allowed: Option<&[String]>) -> Self {
        let unique: std::collections::HashSet<_> = allowed.unwrap_or_default().iter().collect();
        let per_target =
            (parallel > 1 && unique.len() > 1).then(|| parallel.div_ceil(unique.len().min(4)));
        let targets = unique
            .into_iter()
            // Validate each immutable key once. Incoming targets must match it exactly.
            .filter(|target| {
                !target.is_empty()
                    && !target.contains("://")
                    && !target.chars().any(char::is_control)
            })
            .map(|target| {
                let members = target
                    .split('|')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .take(MAX_BACKEND_MEMBERS)
                    .map(Destination::parse)
                    .collect();
                let plan = DialPlan {
                    limit: per_target.map(Semaphore::new),
                    pace: per_target.map(|_| tokio::sync::Mutex::new(())),
                    members,
                };
                (target.clone(), plan)
            })
            .collect();
        Self {
            global: Semaphore::new(parallel),
            targets,
        }
    }

    fn allowed_target(&self, bytes: &[u8]) -> Result<AllowedTarget<'_>> {
        self.target(std::str::from_utf8(bytes)?)
    }

    fn target(&self, target: &str) -> Result<AllowedTarget<'_>> {
        let Some((name, plan)) = self.targets.get_key_value(target) else {
            return Err(ops::Failure::TargetNotAllowed.into());
        };
        Ok(AllowedTarget { name, plan })
    }

    async fn acquire<'a>(&'a self, plan: &'a DialPlan) -> Result<BackendDialPermit<'a>> {
        // A waiter for a busy target must not hold any shared capacity.
        let local = match &plan.limit {
            Some(limit) => Some(limit.acquire().await?),
            None => None,
        };
        Ok(BackendDialPermit {
            _global: self.global.acquire().await?,
            _target: local,
        })
    }

    async fn acquire_until<'a>(
        &'a self,
        target: &'a DialPlan,
        budget: Deadline,
        metrics: &ops::Metrics,
    ) -> Result<BackendDialPermit<'a>> {
        // Tokio can poll a newly available permit before its expired timer.
        // Do not start DNS or rotate a backend group after the queue deadline.
        if let Ok(result) = budget.run(self.acquire(target)).await {
            let permit = result?;
            if !budget.remaining().is_zero() {
                return Ok(permit);
            }
        }
        metrics.backend_queue_timeouts.fetch_add(1, Relaxed);
        metrics.backend_timeouts.fetch_add(1, Relaxed);
        Err(ops::Failure::Timeout.into())
    }
}

async fn connect_target(
    app: &App,
    target: AllowedTarget<'_>,
    stop: &Stop,
    budget: Deadline,
) -> Result<Tcp> {
    let _permit = app
        .backend_dials
        .acquire_until(target.plan, budget, &app.metrics)
        .await?;
    match target.plan.members.as_ref() {
        [] => Err("empty backend list".into()),
        [only] => dial_backend(only, stop, budget, app, target.plan).await,
        entries => {
            app.backends
                .connect(target.name, entries.len(), budget, |index, limit| {
                    dial_backend(&entries[index], stop, limit, app, target.plan)
                })
                .await
        }
    }
}

// Share the remaining time, so an early timeout cannot consume the
// entire dial budget. Fast failures leave more time for later choices.
fn attempt(remaining: Duration, count: usize) -> Duration {
    if count == 1 {
        // No subsequent candidate needs a reservation. The TCP handshake
        // still has its own cap after pacing.
        remaining
    } else {
        (remaining / count as u32).min(Duration::from_secs(3))
    }
}

// Spread a burst of first-attempt timeouts across eight slots. No sleep
// or extra timer is needed. Leave at least 80% of the first share and
// give unused time back to the remaining members.
fn first_share(share: Duration, ticket: u8) -> Duration {
    let spread = (share / 5).min(Duration::from_millis(50));
    share - spread * u32::from(ticket % 8) / 7
}

impl Backends {
    async fn connect<T, F: Future<Output = Result<T>>>(
        &self,
        key: &str,
        count: usize,
        budget: Deadline,
        dial: impl Fn(usize, Deadline) -> F,
    ) -> Result<T> {
        let mut order = [0; MAX_BACKEND_MEMBERS];
        let order = &mut order[..count];
        let ticket = self
            .order(key, order, budget)
            .ok_or(ops::Failure::BackendConnectNotStarted)?;
        let mut probe = self.primary(key, order, budget).await;
        let mut failure = None;
        for pos in 0..count {
            let index = usize::from(order[pos]);
            let mut share = attempt(budget.remaining(), count - pos);
            if pos == 0 && count > 1 {
                if probe.as_ref().is_some_and(|p| p.retry) {
                    share = share.min(Duration::from_millis(500));
                }
                share = first_share(share, ticket);
            }
            if share.is_zero() {
                break;
            }
            let limit = budget.capped(share);
            // The dial bounds DNS, pacing and TCP with this deadline. Let
            // those stages report their own errors before updating cooldown.
            let attempt_id = self.next_attempt.fetch_add(1, Relaxed);
            match dial(index, limit).await {
                Ok(tcp) => {
                    self.record(key, index, attempt_id, true, &mut order[pos + 1..]);
                    return Ok(tcp);
                }
                // A locally paced attempt says nothing about the destination.
                Err(error) if connect_not_started(error.as_ref()) => {
                    let remaining = &mut order[pos + 1..];
                    if remaining.len() > 1
                        && let Some(group) = self.groups.lock().unwrap().get(key)
                    {
                        group.refresh(remaining, Instant::now());
                    }
                }
                Err(error) => {
                    self.record(key, index, attempt_id, false, &mut order[pos + 1..]);
                    failure = Some(error);
                }
            }
            drop(probe.take());
        }
        Err(failure.unwrap_or_else(|| ops::Failure::BackendConnectNotStarted.into()))
    }
}

async fn dial_backend(
    entry: &Destination,
    stop: &Stop,
    budget: Deadline,
    app: &App,
    plan: &DialPlan,
) -> Result<Tcp> {
    match entry {
        Destination::Address(dst) => {
            connect_address(*dst, stop, budget, app, plan.pace.as_ref()).await
        }
        // Share the configured name, never the DNS response.
        Destination::Host(host) => Box::pin(dial_hostname(host, stop, budget, app, plan)).await,
    }
}

async fn connect_address(
    dst: SocketAddr,
    stop: &Stop,
    limit: Deadline,
    app: &App,
    gate: Option<&tokio::sync::Mutex<()>>,
) -> Result<Tcp> {
    if !app
        .backend_pacer
        .wait_target(app.cfg.backend_rate, limit, gate)
        .await
    {
        app.metrics.backend_pacing_timeouts.fetch_add(1, Relaxed);
        app.metrics.backend_timeouts.fetch_add(1, Relaxed);
        return Err(ops::Failure::BackendConnectNotStarted.into());
    }
    // Pacing can use the whole address budget. Cap only the TCP handshake,
    // preserving any shorter deadline reserved for fallback addresses.
    let limit = limit.capped(Duration::from_secs(3));
    Ok(Tcp::connect(dst, &mut Scope::new(stop.clone(), limit))
        .await
        .and_then(|tcp| {
            // The socket and timer may both be ready after a delayed poll.
            // No user bytes have been sent yet, so fallback is still safe.
            if limit.remaining().is_zero() {
                Err(std::io::ErrorKind::TimedOut.into())
            } else {
                Ok(tcp)
            }
        })
        .inspect_err(|e| match e.kind() {
            std::io::ErrorKind::ConnectionRefused => {
                app.metrics.backend_refused.fetch_add(1, Relaxed);
            }
            std::io::ErrorKind::TimedOut => {
                app.metrics.backend_connect_timeouts.fetch_add(1, Relaxed);
                app.metrics.backend_timeouts.fetch_add(1, Relaxed);
            }
            _ => {}
        })?)
}

fn backend_addresses(
    resolved: resolver::Answers,
    metrics: &ops::Metrics,
) -> Result<(Vec<SocketAddr>, bool)> {
    match resolved {
        Ok(addrs) if !addrs.is_empty() => {
            let ipv4 = addrs[0].is_ipv4();
            Ok((addrs, ipv4))
        }
        Ok(_) | Err(ops::Failure::Dns) => {
            metrics.dns_failures.fetch_add(1, Relaxed);
            Err(ops::Failure::Dns.into())
        }
        Err(error) => Err(error.into()),
    }
}

async fn resolve_backend(
    lookup: impl Future<Output = resolver::Answers>,
    budget: Deadline,
    metrics: &ops::Metrics,
) -> Result<(Vec<SocketAddr>, bool)> {
    // The resolver reply and the timer can both be ready after a delayed poll.
    if !budget.remaining().is_zero()
        && let Ok(resolved) = budget.run(lookup).await
        && !budget.remaining().is_zero()
    {
        return backend_addresses(resolved, metrics);
    }
    metrics.backend_dns_timeouts.fetch_add(1, Relaxed);
    metrics.backend_timeouts.fetch_add(1, Relaxed);
    Err(ops::Failure::Timeout.into())
}

async fn dial_hostname(
    entry: &Arc<str>,
    stop: &Stop,
    budget: Deadline,
    app: &App,
    plan: &DialPlan,
) -> Result<Tcp> {
    let lookup = app
        .resolver
        .lookup(entry.clone(), app.cfg.backend_parallel, budget);
    let (addrs, ipv4) = resolve_backend(lookup, budget, &app.metrics).await?;
    let connect = |addr, limit| connect_address(addr, stop, limit, app, plan.pace.as_ref());
    let primary = dial_family(&addrs, ipv4, stop, budget, connect);
    if addrs.iter().all(|addr| addr.is_ipv4() == ipv4) {
        return primary.await;
    }
    let delay = Duration::from_millis(250).min(budget.remaining() / 2);
    staggered(
        primary,
        dial_family(&addrs, !ipv4, stop, budget, connect),
        delay,
    )
    .await
}

fn connect_not_started(error: &(dyn Error + 'static)) -> bool {
    matches!(
        error.downcast_ref::<ops::Failure>(),
        Some(ops::Failure::BackendConnectNotStarted)
    )
}

// Keep the last destination failure when local pacing prevents a later dial.
fn prefer_dial_error(
    previous: Box<dyn Error + Send + Sync>,
    next: Box<dyn Error + Send + Sync>,
) -> Box<dyn Error + Send + Sync> {
    if connect_not_started(next.as_ref()) {
        previous
    } else {
        next
    }
}

// Start the fallback on failure or delay. Drop the loser before returning.
pub(super) async fn staggered<T>(
    primary: impl Future<Output = Result<T>>,
    fallback: impl Future<Output = Result<T>>,
    delay: Duration,
) -> Result<T> {
    let mut primary = pin!(primary);
    match timeout(delay, &mut primary).await {
        Ok(Ok(value)) => return Ok(value),
        Ok(Err(first)) => {
            return fallback
                .await
                .map_err(|next| prefer_dial_error(first, next));
        }
        Err(_) => {}
    }
    let mut fallback = pin!(fallback);
    match either(&mut primary, &mut fallback).await {
        Side::First(Ok(value)) | Side::Second(Ok(value)) => Ok(value),
        Side::First(Err(first)) => fallback
            .await
            .map_err(|next| prefer_dial_error(first, next)),
        Side::Second(Err(first)) => primary.await.map_err(|next| prefer_dial_error(first, next)),
    }
}

async fn dial_family<T, F: Future<Output = Result<T>>>(
    addrs: &[SocketAddr],
    ipv4: bool,
    stop: &Stop,
    budget: Deadline,
    connect: impl Fn(SocketAddr, Deadline) -> F,
) -> Result<T> {
    let choices = addrs.iter().filter(|addr| addr.is_ipv4() == ipv4);
    let count = choices.clone().count();
    let mut failure = None;
    for (pos, &dst) in choices.enumerate() {
        let share = attempt(budget.remaining(), count - pos);
        if share.is_zero() || stop.requested() {
            break;
        }
        match connect(dst, budget.capped(share)).await {
            Ok(tcp) => return Ok(tcp),
            Err(error) if failure.is_some() && connect_not_started(error.as_ref()) => {}
            Err(error) => failure = Some(error),
        }
    }
    Err(failure.unwrap_or_else(|| ops::Failure::BackendConnectNotStarted.into()))
}
const MAX_PROXY_HEADER: usize = 52;
const COMPACT_PRELUDE: usize = 512;

fn proxy(src: SocketAddr, dst: SocketAddr, out: &mut [u8]) -> Result<usize> {
    out[..13].copy_from_slice(b"\r\n\r\n\0\r\nQUIT\n\x21");
    let ports = match (src.ip().to_canonical(), dst.ip().to_canonical()) {
        (IpAddr::V4(a), IpAddr::V4(b)) => {
            out[13..16].copy_from_slice(&[0x11, 0, 12]);
            out[16..20].copy_from_slice(&a.octets());
            out[20..24].copy_from_slice(&b.octets());
            24
        }
        (IpAddr::V6(a), IpAddr::V6(b)) => {
            out[13..16].copy_from_slice(&[0x21, 0, 36]);
            out[16..32].copy_from_slice(&a.octets());
            out[32..48].copy_from_slice(&b.octets());
            48
        }
        _ => return Err("address families differ".into()),
    };
    out[ports..ports + 2].copy_from_slice(&src.port().to_be_bytes());
    out[ports + 2..ports + 4].copy_from_slice(&dst.port().to_be_bytes());
    Ok(ports + 4)
}

// The length and target are identical for every stream on a mapping.
pub(super) struct TargetPrelude(Box<[u8]>);

impl TargetPrelude {
    pub(super) fn new(target: &str) -> Result<Self> {
        let len = u16::try_from(target.len())?;
        let mut bytes = Vec::with_capacity(2 + target.len());
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(target.as_bytes());
        Ok(Self(bytes.into_boxed_slice()))
    }
}

pub(super) async fn prelude(
    st: &Stream,
    tcp: &mut Tcp,
    target: &TargetPrelude,
    with_proxy: bool,
    compact: bool,
) -> Result<(usize, usize)> {
    let target = &target.0[..];
    let target_end = target.len();
    if !with_proxy && (!compact || target_end >= COMPACT_PRELUDE) {
        st.write_relay(target).await?;
        return Ok((0, 0));
    }
    let capacity = target_end + if with_proxy { MAX_PROXY_HEADER } else { 0 };
    let mut inline = [0; COMPACT_PRELUDE];
    let mut large;
    let bytes = if capacity <= inline.len() {
        &mut inline[..]
    } else {
        large = vec![0; capacity];
        &mut large[..]
    };
    let mut header = target_end;
    if with_proxy {
        header += proxy(
            tcp.peer_addr()?,
            tcp.local_addr()?,
            &mut bytes[target_end..],
        )?;
    }
    // A compact PSH fits beside SYN in the existing short-frame batch.
    // Never wait on a server-first protocol or read before committing to
    // this carrier. The peer consumes the exact target length before relay.
    let early = if compact && header < COMPACT_PRELUDE {
        match tcp
            .relay_halves()
            .0
            .try_read(&mut bytes[header..COMPACT_PRELUDE])
        {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => 0,
            Err(e) => return Err(e.into()),
        }
    } else {
        0
    };
    let end = header + early;
    let payload = if end == target_end {
        target
    } else {
        bytes[..target_end].copy_from_slice(target);
        &bytes[..end]
    };
    st.write_relay(payload).await?;
    Ok((early, end - target_end))
}
// No parked stream owns a scratch buffer. Cache only one per worker
// and size tier. A blocked socket may keep its own bounded lease.
const SMALL: usize = 2048;
const NORMAL: usize = 32768;
const BULK: usize = 131072;
const BULK_SLOTS: usize = 24;

// Keep a normal 32 KiB read together. smux can group its 16-byte tail with
// the first PSH in one writer turn. Only trim large reads to four full frames.
fn relay_limit(capacity: usize, frame: u16) -> usize {
    if matches!(frame, 32752 | 32744) && capacity == BULK {
        capacity / NORMAL * usize::from(frame)
    } else {
        capacity
    }
}
thread_local! {
    static CACHE: std::cell::RefCell<[Vec<u8>; 3]> = const {
        std::cell::RefCell::new([Vec::new(), Vec::new(), Vec::new()])
    };
}
pub(super) struct Grants {
    normal: Semaphore,
    bulk: Semaphore,
}
struct Buffer<'a> {
    bytes: Vec<u8>,
    len: usize,
    tier: usize,
    _lease: Option<tokio::sync::SemaphorePermit<'a>>,
}
impl Grants {
    pub(super) fn new() -> Self {
        Self {
            normal: Semaphore::new(1024),
            bulk: Semaphore::new(BULK_SLOTS),
        }
    }
    fn for_read(&self, available: usize) -> Buffer<'_> {
        let (tier, len, lease) = if available <= SMALL {
            (0, SMALL, None)
        } else if available > NORMAL
            && let Ok(g) = self.bulk.try_acquire()
        {
            (2, BULK, Some(g))
        } else if let Ok(g) = self.normal.try_acquire() {
            (1, NORMAL, Some(g))
        } else {
            (0, SMALL, None)
        };
        let mut bytes = CACHE.with(|pool| std::mem::take(&mut pool.borrow_mut()[tier]));
        bytes.resize(len, 0);
        Buffer {
            bytes,
            len,
            tier,
            _lease: lease,
        }
    }
}
impl AsRef<[u8]> for Buffer<'_> {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}
impl AsMut<[u8]> for Buffer<'_> {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[..self.len]
    }
}
impl Drop for Buffer<'_> {
    fn drop(&mut self) {
        let _ = CACHE.try_with(|pool| {
            let mut cached = pool.borrow_mut();
            if cached[self.tier].is_empty() {
                cached[self.tier] = std::mem::take(&mut self.bytes);
            }
        });
    }
}
#[cfg(test)]
mod grant_tests {
    use super::*;
    #[test]
    fn aligned_relay_fits_four_pushes_and_websocket_header() {
        let frame = MuxConfig::frame_size(32768, true).unwrap();
        assert_eq!(relay_limit(SMALL, frame), SMALL);
        assert_eq!(relay_limit(NORMAL, frame), NORMAL);
        let n = relay_limit(BULK, frame);
        assert_eq!(n, 4 * usize::from(frame));
        assert_eq!(relay_limit(BULK, 32744), 4 * 32744);
        assert!(n + 4 * 8 + 14 <= BULK);
        assert_eq!(relay_limit(BULK, 8192), BULK);
    }
    #[test]
    fn queued_size_selects_the_smallest_available_tier() {
        let g = Grants::new();
        let small = g.for_read(1);
        assert_eq!(small.len, SMALL);
        assert_eq!(g.normal.available_permits(), 1024);
        assert_eq!(g.for_read(SMALL + 1).len, NORMAL);
        assert_eq!(g.for_read(NORMAL).len, NORMAL);
        assert_eq!(g.for_read(NORMAL + 1).len, BULK);
        let _busy = g.bulk.try_acquire_many(BULK_SLOTS as u32).unwrap();
        assert_eq!(g.for_read(BULK).len, NORMAL);
    }
    #[test]
    fn bounded_fallback_and_release() {
        let grants = Grants::new();
        let big = grants.bulk.try_acquire_many(BULK_SLOTS as u32).unwrap();
        let normal = grants.for_read(BULK);
        assert_eq!(normal.len, NORMAL);
        let rest = grants.normal.try_acquire_many(1023).unwrap();
        assert_eq!(grants.for_read(BULK).len, SMALL);
        drop((normal, big, rest));
        assert_eq!(grants.for_read(BULK).len, BULK);
        assert_eq!(grants.normal.available_permits(), 1024);
        assert_eq!(grants.bulk.available_permits(), BULK_SLOTS);
    }
    #[test]
    fn reused_buffer_exposes_only_filled_prefix() {
        let grants = Grants::new();
        let mut b = grants.for_read(NORMAL);
        b.bytes.fill(42);
        let ptr = b.bytes.as_ptr();
        drop(b);
        let mut next = grants.for_read(NORMAL);
        assert_eq!(next.bytes.as_ptr(), ptr);
        next.bytes[0] = 7;
        next.len = 1;
        assert_eq!(next.as_ref(), &[7]);
    }
}

// Arm before waiting for a carrier. A rejected or cancelled connection
// must not look like a successful empty response. Only a remote FIN
// followed by a successful TCP half-close disarms the guard.
pub(super) struct Endpoint {
    pub(super) tcp: Tcp,
    incomplete: bool,
    pub(super) upload_prefix: usize,
    pub(super) upload_history: Option<Arc<stripe::History>>,
    pub(super) early_bytes: usize,
    pub(super) history: Option<Arc<stripe::History>>,
    pub(super) carrier_path: Option<Arc<TcpPath>>,
    pub(super) companion_path: Option<Weak<TcpPath>>,
}
impl Endpoint {
    pub(super) fn new(tcp: Tcp, managed: bool) -> Self {
        #[cfg(target_os = "linux")]
        let mut tcp = tcp;
        #[cfg(target_os = "linux")]
        {
            let options = socket2::TcpKeepalive::new()
                .with_time(Duration::from_secs(60))
                .with_interval(Duration::from_secs(10))
                .with_retries(3);
            let (_, write) = tcp.relay_halves();
            let _ = socket2::SockRef::from(write.as_ref()).set_tcp_keepalive(&options);
        }
        Self {
            tcp,
            incomplete: managed,
            history: None,
            carrier_path: None,
            companion_path: None,
            upload_prefix: 0,
            upload_history: None,
            early_bytes: 0,
        }
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        if self.incomplete {
            let _ = self.tcp.relay_halves().1.as_ref().set_zero_linger();
        }
    }
}

// Keep a bounded placement penalty through gaps between TCP bursts.
// Dropping the download future releases both lanes even on cancellation.
pub(super) struct BulkDownload<'a> {
    lanes: [Option<&'a AtomicUsize>; 2],
    expires: Instant,
}

const BULK_IDLE: Duration = Duration::from_secs(4);

// A long-lived stream must earn each renewal from recent payload.
// Lifetime bytes are still used for transfer-rate history.
#[derive(Default)]
struct BulkWindow {
    until: Option<Instant>,
    bytes: usize,
}

impl BulkWindow {
    fn record(&mut self, now: Instant, sent: usize) -> bool {
        if self.until.is_none_or(|end| now >= end) {
            self.until = Some(now + BULK_IDLE);
            self.bytes = 0;
        }
        self.bytes = self.bytes.saturating_add(sent);
        if self.bytes < 256 * 1024 {
            return false;
        }
        self.until = None;
        true
    }
}

#[test]
fn tiny_replies_cannot_renew_bulk_after_a_download() {
    let mut window = BulkWindow::default();
    let start = Instant::now();
    assert!(window.record(start, 256 * 1024));
    for sec in 1..=16 {
        assert!(!window.record(start + Duration::from_secs(sec), 32 * 1024));
    }
    assert!(!window.record(start + Duration::from_secs(17), 128 * 1024));
    assert!(window.record(start + Duration::from_secs(18), 128 * 1024));
}

impl<'a> BulkDownload<'a> {
    pub(super) fn mark(lanes: [Option<&'a AtomicUsize>; 2]) -> Self {
        for lane in lanes.into_iter().flatten() {
            lane.fetch_add(1, Relaxed);
        }
        Self {
            lanes,
            expires: Instant::now() + BULK_IDLE,
        }
    }
}

impl Drop for BulkDownload<'_> {
    fn drop(&mut self) {
        for lane in self.lanes.into_iter().flatten() {
            lane.fetch_sub(1, Relaxed);
        }
    }
}

// Pin each I/O future at its call site. The nested timeout and timing
// helpers only need a reference while the relay is suspended.
async fn expire_bulk<F: Future>(
    mut io: Pin<&mut F>,
    bulk: &mut Option<BulkDownload<'_>>,
) -> F::Output {
    if let Some(mark) = bulk {
        match tokio::time::timeout_at(mark.expires, &mut io).await {
            Ok(result) => return result,
            Err(_) => *bulk = None,
        }
    }
    io.await
}

type ReceivePressure = [Option<u64>; 2];

// Across buffers, retain evidence only while the same carrier stays pressured.
#[derive(Default)]
struct SlowWriter {
    waiting: Duration,
    bytes: u64,
    pressure: ReceivePressure,
}

impl SlowWriter {
    fn sample(&mut self, pressure: ReceivePressure) -> bool {
        for (previous, current) in self.pressure.iter_mut().zip(pressure) {
            if *previous != current {
                *previous = None;
            }
        }
        if self.pressure.iter().any(Option::is_some) {
            return true;
        }
        *self = Self {
            pressure,
            ..Self::default()
        };
        false
    }

    fn stalled(&mut self, n: usize, elapsed: Duration, pressure: ReceivePressure) -> bool {
        if !self.sample(pressure) {
            return false;
        }
        self.waiting += elapsed;
        self.bytes += n as u64;
        if self.waiting < Duration::from_secs(15) {
            return false;
        }
        let stalled = u128::from(self.bytes) * 1000 < self.waiting.as_millis() * 1024;
        *self = Self::default();
        stalled
    }
}

#[test]
fn trickle_requires_persistent_pressure() {
    let mut slow = SlowWriter::default();
    let pressure = [Some(1), None];
    let tick = Duration::from_secs(4);
    slow.sample(pressure);
    for _ in 0..3 {
        assert!(!slow.stalled(1024, tick, pressure));
    }
    assert!(slow.stalled(1024, tick, pressure));
    slow.sample(pressure);
    for _ in 0..8 {
        assert!(!slow.stalled(4096, tick, pressure));
    }
}

#[test]
fn trickle_discards_time_before_pressure_and_across_episodes() {
    let mut slow = SlowWriter::default();
    slow.sample([None, None]);
    assert!(!slow.stalled(1, Duration::from_secs(16), [Some(1), None]));
    assert!(slow.waiting.is_zero());

    for _ in 0..3 {
        assert!(!slow.stalled(1, Duration::from_secs(4), [Some(1), None]));
    }
    let next = [Some(2), None];
    assert!(!slow.stalled(1, Duration::from_secs(4), next));
    assert!(slow.waiting.is_zero());
    assert!(!slow.stalled(1, Duration::from_secs(4), next));
}

// Fast writes need no extra mux lookup. Once blocked, a reset must wake
// this task even if the reset already emptied the shared receive queue.
async fn write_or_abort(
    write: impl Future<Output = std::io::Result<usize>>,
    stream: &Stream,
    second: Option<&Stream>,
) -> std::io::Result<usize> {
    match either(pin!(write), pin!(aborted(stream, second))).await {
        Side::First(result) => result,
        Side::Second(e) => Err(std::io::Error::other(e)),
    }
}

// Poll one write throughout. Each successful partial write starts a fresh interval.
// A paused reader is legitimate while the carrier still has room for others.
// Keepalive releases dead peers. Shed a live one only for holding up the carrier.
async fn write_progress(
    mut write: Pin<&mut impl Future<Output = std::io::Result<usize>>>,
    interval: Duration,
    slow: &mut SlowWriter,
    pressure: impl Fn() -> ReceivePressure,
) -> Result<usize> {
    if let Side::First(result) = either(&mut write, std::future::ready(())).await {
        let sent = result?;
        if sent != 0 && !slow.waiting.is_zero() && slow.sample(pressure()) {
            slow.bytes += sent as u64;
        }
        return Ok(sent);
    }
    slow.sample(pressure());
    let mut started = Instant::now();
    loop {
        if let Ok(result) = timeout(interval, &mut write).await {
            let sent = result?;
            if sent != 0 && slow.stalled(sent, started.elapsed(), pressure()) {
                return Err("slow TCP writer under sustained carrier pressure".into());
            }
            return Ok(sent);
        }
        let current = pressure();
        if current.iter().any(Option::is_some) {
            return Err("stalled TCP writer under carrier pressure".into());
        }
        slow.sample(current);
        started = Instant::now();
    }
}

#[test]
fn reply_delay_needs_a_known_rtt_and_bounded_sample() {
    assert_eq!(reply_ticks(0, Duration::from_millis(300)), 0);
    assert_eq!(reply_ticks(100000, Duration::from_millis(140)), 0);
    assert_eq!(reply_ticks(100000, Duration::from_millis(230)), 4);
    assert_eq!(reply_ticks(100000, Duration::from_millis(520)), 8);
    assert_eq!(reply_ticks(100000, Duration::from_secs(5)), 0);
}

// A first response includes backend time. Treat it as a bounded hint only,
// and ignore long waits that are more likely to reflect application work.
fn reply_ticks(rtt: u32, elapsed: Duration) -> u8 {
    if rtt == 0 || elapsed > Duration::from_secs(3) {
        return 0;
    }
    let base = u64::from(rtt);
    let extra = (elapsed.as_micros() as u64).saturating_sub(base);
    if extra >= base.saturating_mul(2).max(200000) {
        8
    } else if extra >= (base / 2).max(60000) {
        4
    } else {
        0
    }
}

#[test]
fn stalled_write_checks_its_own_receive_pressure() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            for pressured_at in [1, 20] {
                let polls = std::cell::Cell::new(0);
                let result = write_progress(
                    pin!(std::future::pending()),
                    Duration::from_millis(1),
                    &mut SlowWriter::default(),
                    || {
                        let pressured = polls.get() == pressured_at;
                        polls.set(polls.get() + 1);
                        [pressured.then_some(1), None]
                    },
                )
                .await;
                assert!(result.is_err());
                assert_eq!(polls.get(), pressured_at + 1);
            }
        });
}

#[test]
fn bulk_mark_expires_without_cancelling_a_pending_write() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            let primary = AtomicUsize::new(0);
            let secondary = AtomicUsize::new(0);
            let mut mark = BulkDownload::mark([Some(&primary), Some(&secondary)]);
            mark.expires = Instant::now();
            let mut bulk = Some(mark);
            let mut first_poll = true;
            let write = poll_fn(|_| {
                if std::mem::take(&mut first_poll) {
                    assert_eq!(primary.load(Relaxed), 1);
                    assert_eq!(secondary.load(Relaxed), 1);
                }
                if primary.load(Relaxed) != 0 {
                    return Poll::Pending;
                }
                assert_eq!(secondary.load(Relaxed), 0);
                Poll::Ready(Ok(1))
            });
            let mut slow = SlowWriter::default();
            let write = pin!(write);
            let write = write_progress(write, Duration::from_secs(5), &mut slow, || [None, None]);
            let sent = timeout(Duration::from_secs(1), expire_bulk(pin!(write), &mut bulk))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(sent, 1);
            assert!(bulk.is_none());
        });
}

/// Record only time spent waiting after the initial poll.
async fn measure_pending<F: Future>(
    mut io: Pin<&mut F>,
    elapsed: Option<&mut Duration>,
    mut on_wait: impl FnMut(),
) -> F::Output {
    let Some(elapsed) = elapsed else {
        return io.await;
    };
    let mut started = None;
    let result = poll_fn(|cx| {
        let result = io.as_mut().poll(cx);
        if result.is_pending() {
            started.get_or_insert_with(Instant::now);
            on_wait();
        }
        result
    })
    .await;
    if let Some(started) = started {
        *elapsed += started.elapsed();
        on_wait();
    }
    result
}

#[test]
fn timing_preserves_the_pending_operation_and_releases_it_on_cancellation() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let mut elapsed = Duration::ZERO;
            let mut waits = 0;
            let ready = measure_pending(pin!(std::future::ready(7)), Some(&mut elapsed), || {
                waits += 1;
            })
            .await;
            assert_eq!((ready, waits, elapsed), (7, 0, Duration::ZERO));

            let mut starts = 0;
            let delayed = async {
                starts += 1;
                sleep(Duration::from_millis(50)).await;
                42
            };
            let result = measure_pending(pin!(delayed), Some(&mut elapsed), || waits += 1).await;
            assert_eq!((result, starts), (42, 1));
            assert!(waits >= 2);
            assert_eq!(elapsed, Duration::from_millis(50));

            let grants = Grants::new();
            let blocked = async {
                let _buffer = grants.for_read(BULK);
                std::future::pending::<()>().await;
            };
            let cancelled = timeout(
                Duration::from_millis(1),
                measure_pending(pin!(blocked), Some(&mut elapsed), || {
                    assert_eq!(grants.bulk.available_permits(), BULK_SLOTS - 1)
                }),
            )
            .await;
            assert!(cancelled.is_err());
            assert_eq!(grants.bulk.available_permits(), BULK_SLOTS);
            assert_eq!(elapsed, Duration::from_millis(50));
        });
}

#[cfg(target_os = "linux")]
fn bound_local_queue(stream: &tokio::net::TcpStream) {
    if stream
        .peer_addr()
        .is_ok_and(|peer| peer.ip().to_canonical().is_loopback())
    {
        // Linux doubles the requested buffer. Two bulk reads fit without
        // letting an idle application accumulate megabytes per stream.
        let _ = socket2::SockRef::from(stream).set_recv_buffer_size(BULK);
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn loopback_budget_is_local_to_one_relay_socket() {
    runtime(RuntimeConfig::new(1, 8).unwrap())
        .unwrap()
        .block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (relay, _) = listener.accept().await.unwrap();
            let other = socket2::SockRef::from(&peer);
            let before = other.recv_buffer_size().unwrap();
            bound_local_queue(&relay);
            let size = socket2::SockRef::from(&relay).recv_buffer_size().unwrap();
            assert!(size > 0 && size <= 2 * BULK);
            assert_eq!(other.recv_buffer_size().unwrap(), before);
        });
}

/// Poll both directions independently. EOF seals only that half.
/// Drop on error cancels the opposite future and the owner resets this stream.
pub(super) async fn bridge(
    mut endpoint: Endpoint,
    stream: &Stream,
    stop: Stop,
    app: &App,
    extra_tx: Option<&Stream>,
    extra_rx: Option<&Stream>,
    download_lanes: [Option<&AtomicUsize>; 2],
) -> Result<()> {
    let observe_reply = endpoint.early_bytes > 0
        && endpoint.early_bytes <= 2048
        && extra_rx.is_none()
        && endpoint.carrier_path.is_some()
        && app.cfg.wan_fast
        && app.cfg.adaptive_scheduler
        && matches!(app.cfg.credentials().security, Security::WsMux);
    let half = app.cfg.half;
    use tokio::io::AsyncWriteExt;
    let (r, mut writer) = endpoint.tcp.relay_halves();
    // Backpressure local producers at the application socket. A WAN
    // carrier or a backend on another host needs its own TCP receive window.
    #[cfg(target_os = "linux")]
    if app.cfg.lossy_wan && app.cfg.adaptive_scheduler {
        bound_local_queue(r.as_ref());
    }
    let check = || -> Result<()> {
        if stop.requested() {
            return Err("relay stopped".into());
        }
        Ok(())
    };
    let start = Instant::now();
    let last = AtomicU64::new(0);
    let progress = || {
        if !half.is_zero() {
            last.store(start.elapsed().as_millis() as u64, Relaxed)
        }
    };
    // A small transfer can stay on one lane for the entire idle interval.
    // Mark only these two carriers, and only on actual payload progress.
    let partner = extra_tx
        .or(extra_rx)
        .filter(|_| app.cfg.drain.is_zero() && !app.cfg.drain_idle.is_zero());
    let payload_progress = || {
        if let Some(other) = partner {
            stream.note_pair_activity();
            other.note_pair_activity();
        }
        progress();
    };
    let mut up = pin!(async {
        let mut tx = stripe::Cursor::new(stream, extra_tx);
        // PROXY and coalesced user bytes after the target belong to the first run.
        tx.advance(endpoint.upload_prefix);
        let mut uploaded = endpoint.early_bytes as u64;
        if let Some(history) = &endpoint.upload_history {
            history.note_progress(0, uploaded);
        }
        let mut upload_start = (uploaded > 0).then(Instant::now);
        let mut carrier_write_wait = Duration::ZERO;
        let mut send_congested = false;
        let mut bulk = false;
        loop {
            check()?;
            r.readable().await?;
            // Do not reserve a bulk buffer for the tail of a striped run.
            let mut b = app
                .grants
                .for_read(tx.cap(if bulk { BULK } else { NORMAL }));
            b.len = tx.cap(relay_limit(b.len, tx.current().frame_size()));
            let n = match r.try_read(b.as_mut()) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                other => other?,
            };
            if n == 0 {
                drop(b);
                let elapsed = upload_start.map_or(Duration::ZERO, |t| t.elapsed());
                stream.close_write().await?;
                if let Some(side) = extra_tx {
                    side.close_write().await?;
                }
                if let Some(history) = &endpoint.upload_history {
                    history.record_upload(
                        uploaded,
                        elapsed,
                        extra_tx.is_some(),
                        carrier_write_wait,
                        send_congested,
                    );
                }
                return Result::Ok(());
            }
            bulk = n >= relay_limit(NORMAL, app.cfg.frame);
            b.len = n;
            if endpoint.upload_history.is_some() {
                upload_start.get_or_insert_with(Instant::now);
                uploaded = uploaded.saturating_add(n as u64);
            }
            measure_pending(
                pin!(tx.current().write_buffer_with_progress(b, payload_progress)),
                endpoint
                    .upload_history
                    .is_some()
                    .then_some(&mut carrier_write_wait),
                || {
                    send_congested |= endpoint
                        .carrier_path
                        .as_ref()
                        .is_some_and(|path| path.send_congested.load(Relaxed));
                },
            )
            .await?;
            if let Some(history) = &endpoint.upload_history {
                history.note_progress(uploaded.saturating_sub(n as u64), uploaded);
            }
            tx.advance(n);
            app.metrics.sent.fetch_add(n as u64, Relaxed);
            progress()
        }
    });
    let receive = async {
        let mut download_bytes = 0u64;
        let mut bulk_guard = None;
        let mut bulk_window = BulkWindow::default();
        let mut slow = SlowWriter::default();
        let pressure = || {
            [
                stream.receive_pressure_epoch(),
                extra_rx.and_then(Stream::receive_pressure_epoch),
            ]
        };
        let mut first_byte = None;
        let mut timing = stripe::DownloadTiming::default();
        let mut saw_congestion = false;
        let mut rx = stripe::Cursor::new(stream, extra_rx);
        loop {
            let next = {
                // The callback holds the mux lock. Sample only the current queue.
                let read = rx.current().read_sized(|available| {
                    if extra_rx.is_some() && endpoint.history.is_some() {
                        timing.skew.sample_queue(download_bytes, available);
                    }
                    let mut b = app.grants.for_read(rx.cap(available));
                    b.len = rx.cap(b.len);
                    b
                });
                let mut read = pin!(read);
                let read = pin!(poll_fn(|cx| {
                    let result = read.as_mut().poll(cx);
                    if result.is_pending() {
                        slow = SlowWriter::default();
                    }
                    result
                }));
                measure_pending(
                    pin!(expire_bulk(read, &mut bulk_guard)),
                    first_byte.is_some().then_some(&mut timing.read_wait),
                    || {
                        saw_congestion |= endpoint
                            .carrier_path
                            .as_ref()
                            .is_some_and(|path| path.peer_penalty.load(Relaxed) > 0);
                    },
                )
                .await?
            };
            let Some((b, n)) = next else {
                rx.finish().await?;
                check()?;
                writer.shutdown().await?;
                endpoint.incomplete = false;
                if let Some(history) = &endpoint.history {
                    timing.carrier_congested = saw_congestion;
                    timing.primary = endpoint.carrier_path.as_ref().map(Arc::downgrade);
                    timing.companion = endpoint.companion_path.clone();
                    history.record_download(
                        download_bytes,
                        first_byte.map_or(Duration::ZERO, |t: Instant| t.elapsed()),
                        extra_rx.is_some(),
                        timing,
                    );
                }
                return Result::Ok(());
            };
            rx.advance(n);
            if download_lanes[0].is_some() || endpoint.history.is_some() {
                let previous = download_bytes;
                download_bytes = download_bytes.saturating_add(n as u64);
                if let Some(history) = &endpoint.history {
                    history.note_progress(previous, download_bytes);
                }
                if previous == 0 && endpoint.history.is_some() {
                    first_byte = Some(Instant::now());
                    if observe_reply
                        && n <= 2048
                        && let Some(path) = &endpoint.carrier_path
                    {
                        let elapsed = start.elapsed();
                        app.metrics.note_delay("reply", elapsed);
                        let ticks = reply_ticks(path.rtt_us.load(Relaxed), elapsed);
                        if ticks > 0 {
                            path.slow_reply_ticks.fetch_max(ticks, Relaxed);
                        }
                    }
                }
            }
            // Do not charge the preceding wait for inbound data.
            let mut off = 0;
            while off < n {
                check()?;
                let write = pin!(write_or_abort(
                    writer.write(&b.as_ref()[off..n]),
                    stream,
                    extra_rx.or(extra_tx),
                ));
                let sent = pin!(write_progress(
                    write,
                    Duration::from_secs(5),
                    &mut slow,
                    pressure
                ));
                let sent = measure_pending(
                    pin!(expire_bulk(sent, &mut bulk_guard)),
                    first_byte.is_some().then_some(&mut timing.write_wait),
                    || {},
                )
                .await?;
                if sent == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into());
                }
                app.metrics.received.fetch_add(sent as u64, Relaxed);
                off += sent;
                if download_lanes[0].is_some() && bulk_window.record(Instant::now(), sent) {
                    if let Some(mark) = &mut bulk_guard {
                        mark.expires = Instant::now() + BULK_IDLE;
                    } else {
                        bulk_guard = Some(BulkDownload::mark(download_lanes));
                    }
                }
                payload_progress()
            }
        }
    };
    // A read on one lane cannot see a reset on its idle partner. Keep the
    // watcher alive through TCP half-close, including the wait for both FINs.
    let second = extra_rx.or(extra_tx);
    let mut down = pin!(async {
        if second.is_none() {
            return receive.await;
        }
        match either(aborted(stream, second), receive).await {
            Side::First(error) => Err(error.into()),
            Side::Second(result) => result,
        }
    });
    let first = either(&mut up, &mut down).await;
    // After mux EOF there is no reader left to observe a later reset.
    // Wake even when the TCP source is idle and half expiry is disabled.
    let mut send_rest = pin!(async {
        match either(up, pin!(aborted(stream, second))).await {
            Side::First(done) => done,
            Side::Second(e) => Err(e.into()),
        }
    });
    let rest: &mut (dyn Future<Output = Result<()>> + Send + Unpin) = match first {
        Side::First(a) => {
            a?;
            &mut down
        }
        Side::Second(b) => {
            b?;
            &mut send_rest
        }
    };
    struct HalfClosed<'a>(&'a std::sync::atomic::AtomicUsize);
    impl Drop for HalfClosed<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
        }
    }
    app.metrics.half_open.fetch_add(1, Relaxed);
    let _half_closed = HalfClosed(&app.metrics.half_open);
    if half.is_zero() {
        return rest.await;
    }
    progress();
    let expires = || start + Duration::from_millis(last.load(Relaxed)) + half;
    loop {
        // Check the timer before polling I/O. Otherwise buffered data can
        // renew an already expired relay after a delayed wake. Earlier
        // progress may have moved the deadline while this timer was armed.
        let due = expires();
        if due <= Instant::now() {
            app.metrics.half_expired.fetch_add(1, Relaxed);
            return Err(ops::Failure::Timeout.into());
        }
        if let Side::Second(done) = either(tokio::time::sleep_until(due), &mut *rest).await {
            return done;
        }
    }
}
#[cfg(test)]
mod tests {
    #[derive(Clone, Copy)]
    enum StripeEnd {
        Reset,
        ResetDuringWrite,
        ResetAfterFin,
        CarrierLoss,
        Clean,
    }

    #[test]
    fn late_reply_does_not_restart_half_closed_relay() {
        use super::*;
        use tokio::io::AsyncWriteExt;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (mut app, server, client) = resume::tests::wsmux_pair("half-expiry").await;
                Arc::get_mut(&mut app).unwrap().cfg.half = Duration::from_secs(2);
                let generation = Generation::new();
                let tx = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let rx = app
                    .start(
                        client,
                        Role::Server,
                        &generation,
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let local = tx.open().await.unwrap();
                let remote = rx.accept().await.unwrap();
                let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                let mut ctx = scope(app.halt.token(), 5);
                let tcp = Tcp::connect(listener.local_addr().unwrap(), &mut ctx)
                    .await
                    .unwrap();
                let mut peer = listener.accept(&mut ctx).await.unwrap();
                peer.relay_halves().1.shutdown().await.unwrap();
                let mut work = pin!(bridge(
                    Endpoint::new(tcp, true),
                    &local,
                    app.halt.token(),
                    &app,
                    None,
                    None,
                    [None; 2],
                ));
                let half_closed = async {
                    assert_eq!(remote.read(&mut [0]).await.unwrap(), 0);
                    while app.metrics.half_open.load(Relaxed) == 0 {
                        tokio::task::yield_now().await;
                    }
                };
                assert!(matches!(
                    timeout(Duration::from_secs(1), either(&mut work, half_closed))
                        .await
                        .unwrap(),
                    Side::Second(())
                ));
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(3)).await;
                tokio::time::resume();
                remote.write_relay(b"late").await.unwrap();
                remote.close_write().await.unwrap();
                timeout(Duration::from_secs(1), async {
                    while tx.status().buffered < 4 {
                        sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                let result = timeout(Duration::from_secs(1), work).await.unwrap();
                assert_eq!(app.metrics.received.load(Relaxed), 0);
                assert_eq!(app.metrics.half_expired.load(Relaxed), 1);
                assert_eq!(app.metrics.half_open.load(Relaxed), 0);
                assert_eq!(ops::failure_reason(result.unwrap_err().as_ref()), "timeout");
                tx.shutdown().await.unwrap();
                rx.shutdown().await.unwrap();
            });
    }

    #[test]
    fn idle_stripe_reset_interrupts_primary_read() {
        check_idle_stripe("idle-stripe", StripeEnd::Reset);
    }

    #[test]
    fn idle_stripe_reset_interrupts_blocked_upload_after_remote_fin() {
        check_idle_stripe("blocked-stripe", StripeEnd::ResetDuringWrite);
    }

    #[test]
    fn idle_stripe_reset_interrupts_half_closed_relay() {
        check_idle_stripe("half-closed-stripe", StripeEnd::ResetAfterFin);
    }

    #[test]
    fn idle_stripe_carrier_loss_interrupts_primary_read() {
        check_idle_stripe("lost-stripe", StripeEnd::CarrierLoss);
    }

    #[test]
    fn idle_stripe_fin_allows_primary_reply_after_half_close() {
        check_idle_stripe("clean-stripe", StripeEnd::Clean);
    }

    fn check_idle_stripe(label: &str, end: StripeEnd) {
        use super::*;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        runtime(RuntimeConfig::new(1, 8).unwrap())
            .unwrap()
            .block_on(async {
                let (app, server, client) = resume::tests::wsmux_pair(label).await;
                let generation = Generation::new();
                let tx = app
                    .start(server, Role::Client, &generation, None, TcpPath::new(None))
                    .unwrap();
                let rx = app
                    .start(
                        client,
                        Role::Server,
                        &generation,
                        Some(0),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let primary = tx.open().await.unwrap();
                let remote = rx.accept().await.unwrap();
                let (_, side_server, side_client) =
                    resume::tests::wsmux_pair(&format!("{label}-other")).await;
                let side_tx = app
                    .start(
                        side_server,
                        Role::Client,
                        &generation,
                        None,
                        TcpPath::new(None),
                    )
                    .unwrap();
                let side_rx = app
                    .start(
                        side_client,
                        Role::Server,
                        &generation,
                        Some(1),
                        TcpPath::new(None),
                    )
                    .unwrap();
                let side = side_tx.open().await.unwrap();
                let remote_side = side_rx.accept().await.unwrap();
                let listener = Listener::bind("127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                let mut ctx = scope(app.halt.token(), 5);
                let tcp = Tcp::connect(listener.local_addr().unwrap(), &mut ctx)
                    .await
                    .unwrap();
                let mut peer = listener.accept(&mut ctx).await.unwrap();
                let mut work = pin!(bridge(
                    Endpoint::new(tcp, true),
                    &primary,
                    app.halt.token(),
                    &app,
                    Some(&side),
                    Some(&side),
                    [None; 2],
                ));
                let finish = async {
                    if matches!(end, StripeEnd::ResetDuringWrite) {
                        // Learn the tiny fixture window before filling it.
                        peer.relay_halves().1.write_all(&[1; 8]).await.unwrap();
                        exact(&remote, &mut [0; 8]).await.unwrap();
                        while primary.available().unwrap() != 8 {
                            sleep(Duration::from_millis(1)).await;
                        }
                        remote_side.close_write().await.unwrap();
                        remote.close_write().await.unwrap();
                        assert_eq!(peer.relay_halves().0.read(&mut [0]).await.unwrap(), 0);
                        peer.relay_halves().1.write_all(&[2; 128]).await.unwrap();
                        while rx.status().buffered != 8 || primary.available().unwrap() != 0 {
                            sleep(Duration::from_millis(1)).await;
                        }
                    }
                    if matches!(end, StripeEnd::ResetAfterFin | StripeEnd::Clean) {
                        peer.relay_halves().1.shutdown().await.unwrap();
                        assert_eq!(remote.read(&mut [0]).await.unwrap(), 0);
                        assert_eq!(remote_side.read(&mut [0]).await.unwrap(), 0);
                    }
                    if matches!(end, StripeEnd::Clean) {
                        remote_side.close_write().await.unwrap();
                        remote.write_relay(b"ok").await.unwrap();
                        remote.close_write().await.unwrap();
                    } else if matches!(end, StripeEnd::CarrierLoss) {
                        side_tx.close();
                    } else {
                        remote_side.reset();
                    }
                };
                let limit = Duration::from_secs(2);
                let result = timeout(limit, async {
                    match either(&mut work, finish).await {
                        Side::First(result) => result,
                        Side::Second(()) => work.await,
                    }
                })
                .await
                .expect("idle lane left the relay waiting");
                if matches!(end, StripeEnd::Clean) {
                    result.unwrap();
                    let mut reply = Vec::new();
                    timeout(limit, peer.relay_halves().0.read_to_end(&mut reply))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(reply, b"ok");
                } else if matches!(end, StripeEnd::CarrierLoss) {
                    assert_eq!(
                        result.unwrap_err().downcast_ref(),
                        Some(&wssmux_smux::Error::Closed)
                    );
                } else {
                    assert_eq!(
                        result.unwrap_err().downcast_ref(),
                        Some(&wssmux_smux::Error::Reset)
                    );
                }
                assert_eq!(app.metrics.half_open.load(Relaxed), 0);
                assert!(!tx.is_closed());
                side_tx.shutdown().await.unwrap();
                side_rx.shutdown().await.unwrap();
                tx.shutdown().await.unwrap();
                rx.shutdown().await.unwrap();
            });
    }

    fn order<const N: usize>(pool: &super::Backends, key: &str) -> ([u8; N], u8) {
        let mut plan = [0; N];
        let ticket = pool
            .order(
                key,
                &mut plan,
                super::Deadline::after(std::time::Duration::from_secs(2)).unwrap(),
            )
            .unwrap();
        (plan, ticket)
    }

    #[test]
    fn legacy_readiness_checks_each_group_once_in_allow_order() {
        let targets = ["a:1|b:2", "a:1", "a:1|b:2", "b:2", "a:1"].map(str::to_owned);
        assert_eq!(super::readiness_targets(&targets), [0, 1, 3]);
    }

    #[test]
    fn late_backend_permit_is_counted_as_a_queue_timeout() {
        use super::*;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let targets = ["localhost:80".to_owned(), "81|82".to_owned()];
                let metrics = ops::Metrics::default();
                for parallel in [1, 2] {
                    let pool = BackendDials::new(parallel, Some(&targets));
                    let held = pool
                        .acquire(pool.target(&targets[0]).unwrap().plan)
                        .await
                        .unwrap();
                    let deadline = Deadline::after(Duration::from_secs(1)).unwrap();
                    let mut waiting = pin!(pool.acquire_until(
                        pool.target(&targets[0]).unwrap().plan,
                        deadline,
                        &metrics
                    ));
                    assert!(timeout(Duration::ZERO, &mut waiting).await.is_err());
                    tokio::time::advance(Duration::from_secs(2)).await;
                    drop(held);
                    assert!(waiting.await.is_err());
                    assert_eq!(pool.global.available_permits(), parallel);
                    let fresh = Deadline::after(Duration::from_secs(1)).unwrap();
                    assert!(
                        pool.acquire_until(pool.target(&targets[0]).unwrap().plan, fresh, &metrics)
                            .await
                            .is_ok()
                    );
                }
                assert_eq!(metrics.backend_queue_timeouts.load(Relaxed), 2);
                assert_eq!(metrics.backend_timeouts.load(Relaxed), 2);
            });
    }

    #[test]
    fn busy_backend_dials_leave_shared_capacity_for_other_targets() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let targets = ["slow", "ready", "third", "fourth"].map(str::to_owned);
                let pool = BackendDials::new(64, Some(&targets));
                let slow_plan = pool.target("slow").unwrap().plan;
                let ready_plan = pool.target("ready").unwrap().plan;
                let mut slow = Vec::new();
                for _ in 0..16 {
                    slow.push(pool.acquire(slow_plan).await.unwrap());
                }
                let mut waiting = pin!(pool.acquire(slow_plan));
                assert!(timeout(Duration::ZERO, &mut waiting).await.is_err());
                assert_eq!(pool.global.available_permits(), 48);

                let ready = timeout(Duration::from_secs(1), pool.acquire(ready_plan))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(pool.global.available_permits(), 47);
                drop(slow.pop());
                let _next = timeout(Duration::from_secs(1), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                drop(ready);
                assert_eq!(pool.global.available_permits(), 48);
            });
    }

    #[test]
    fn one_backend_keeps_the_whole_dial_pool() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let targets = ["only".to_owned(), "only".to_owned()];
                let pool = BackendDials::new(2, Some(&targets));
                assert_eq!(pool.targets.len(), 1);
                assert!(pool.targets["only"].limit.is_none());
                assert!(pool.target("not allowed").is_err());
                let plan = pool.target("only").unwrap().plan;
                let _first = pool.acquire(plan).await.unwrap();
                let _second = timeout(Duration::from_secs(1), pool.acquire(plan))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(pool.global.available_permits(), 0);
            });
    }

    #[test]
    fn configured_destinations_preserve_order_duplicates_and_address_families() {
        use super::*;
        let group = "8000|example.test:81|[::1]:82|127.0.0.2:83|8000";
        let targets = [group.to_owned(), group.to_owned()];
        let pool = BackendDials::new(2, Some(&targets));
        let from_wire = pool.allowed_target(group.as_bytes()).unwrap();
        let from_probe = pool.target(group).unwrap();
        assert!(std::ptr::eq(from_wire.plan, from_probe.plan));
        let members = &from_wire.plan.members;
        assert_eq!(members.len(), 5);
        for (index, addr) in [
            (0, "127.0.0.1:8000"),
            (2, "[::1]:82"),
            (3, "127.0.0.2:83"),
            (4, "127.0.0.1:8000"),
        ] {
            assert!(
                matches!(members[index], Destination::Address(a) if a == addr.parse().unwrap())
            );
        }
        assert!(matches!(&members[1], Destination::Host(host) if &**host == "example.test:81"));
        assert!(pool.allowed_target(b"8000").is_err());
    }

    #[test]
    fn cancelled_global_wait_returns_the_target_permit() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let targets = ["a:1".to_owned(), "b:2".to_owned()];
                let pool = BackendDials::new(2, Some(&targets));
                let plan = pool.target("a:1").unwrap().plan;
                let limit = plan.limit.as_ref().unwrap();
                let _busy = pool.global.acquire_many(2).await.unwrap();
                {
                    let mut pending = pin!(pool.acquire(plan));
                    assert!(timeout(Duration::ZERO, &mut pending).await.is_err());
                    assert_eq!(limit.available_permits(), 0);
                }
                assert_eq!(limit.available_permits(), 1);
            });
    }

    #[test]
    fn backend_target_borrows_the_configured_key_after_validation() {
        let long = "127.0.0.1:8080|".repeat(6) + "localhost:80";
        let targets = [
            "localhost:80".to_owned(),
            long,
            String::new(),
            "a\nb".to_owned(),
            "http://host".to_owned(),
            "host\u{85}:80".to_owned(),
        ];
        let pool = super::BackendDials::new(4, Some(&targets));
        assert_eq!(pool.targets.len(), 2);
        assert!(pool.allowed_target("host\u{85}:80".as_bytes()).is_err());
        for target in &targets[..2] {
            let resolved = pool.allowed_target(target.as_bytes()).unwrap();
            assert_eq!(resolved.name, target);
            assert_eq!(
                resolved.name.as_ptr(),
                pool.targets.get_key_value(target).unwrap().0.as_ptr()
            );
        }
        for invalid in [b"".as_slice(), b"a\nb", b"http://host", b"unknown", &[0xff]] {
            assert!(pool.allowed_target(invalid).is_err());
        }
    }

    #[test]
    fn allowed_targets_remain_indexed_with_one_global_slot() {
        use super::BackendDials;
        let targets = ["a".to_owned(), "b".to_owned(), "a".to_owned()];
        let pool = BackendDials::new(1, Some(&targets));
        assert_eq!(pool.targets.len(), 2);
        assert!(pool.targets["a"].limit.is_none() && pool.targets["b"].limit.is_none());
        assert!(!pool.targets.contains_key("A"));
    }

    #[test]
    fn late_tcp_success_is_discarded_before_backend_relay() {
        use super::*;
        use tokio::io::AsyncReadExt;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (app, _, _) = resume::tests::wsmux_pair("late-backend-connect").await;
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let dst = listener.local_addr().unwrap();
                let stop = app.halt.token();
                let budget = Deadline::after(Duration::from_secs(10)).unwrap();
                let mut dial = pin!(connect_address(dst, &stop, budget, &app, None));
                std::future::poll_fn(|cx| {
                    assert!(dial.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                let (mut peer, _) = timeout(Duration::from_secs(2), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
                // Delay the next poll beyond the handshake cap but not the dial budget.
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(4)).await;
                let error = dial.await.err().expect("late backend connection accepted");
                assert_eq!(ops::failure_reason(error.as_ref()), "timeout");
                assert_eq!(app.metrics.backend_connect_timeouts.load(Relaxed), 1);
                assert_eq!(app.metrics.backend_timeouts.load(Relaxed), 1);
                assert_eq!(app.metrics.backend_refused.load(Relaxed), 0);
                tokio::time::resume();
                assert_eq!(
                    timeout(Duration::from_secs(2), peer.read(&mut [0]))
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
                assert!(
                    connect_address(dst, &stop, budget, &app, None)
                        .await
                        .is_ok()
                );
            });
    }

    #[test]
    fn late_dns_replies_count_as_timeouts_even_when_ready_to_poll() {
        use super::*;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let metrics = ops::Metrics::default();
                let addr = "127.0.0.1:80".parse().unwrap();
                for reply in [Ok(vec![addr]), Err(ops::Failure::Dns)] {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let budget = Deadline::after(Duration::from_secs(1)).unwrap();
                    let mut lookup = pin!(resolve_backend(
                        async { rx.await.unwrap() },
                        budget,
                        &metrics,
                    ));
                    assert!(timeout(Duration::ZERO, &mut lookup).await.is_err());
                    tokio::time::advance(Duration::from_secs(2)).await;
                    tx.send(reply).unwrap();
                    let error = lookup.await.unwrap_err();
                    assert_eq!(ops::failure_reason(error.as_ref()), "timeout");
                }
                let expired = Deadline::after(Duration::ZERO).unwrap();
                let never = async { panic!("expired DNS lookup started") };
                assert!(resolve_backend(never, expired, &metrics).await.is_err());
                assert_eq!(metrics.dns_failures.load(Relaxed), 0);
                assert_eq!(metrics.backend_dns_timeouts.load(Relaxed), 3);
                assert_eq!(metrics.backend_timeouts.load(Relaxed), 3);
            });
    }

    #[test]
    fn backend_reporting_counts_empty_dns_answers_once() {
        use super::*;
        let metrics = ops::Metrics::default();
        let addr = "[::1]:80".parse().unwrap();
        assert_eq!(
            backend_addresses(Ok(vec![addr]), &metrics).unwrap(),
            (vec![addr], false)
        );
        assert_eq!(metrics.dns_failures.load(Relaxed), 0);
        for reply in [Err(ops::Failure::Dns), Ok(vec![])] {
            let before = metrics.dns_failures.load(Relaxed);
            let error = backend_addresses(reply, &metrics).unwrap_err();
            assert_eq!(ops::failure_reason(error.as_ref()), "dns");
            assert_eq!(metrics.dns_failures.load(Relaxed), before + 1);
        }
    }

    #[test]
    fn metrics_listener_cannot_displace_a_late_dns_fallback() {
        use super::*;
        let metrics = ops::Metrics::default();
        let v4: SocketAddr = "127.0.0.1:9108".parse().unwrap();
        let v6: SocketAddr = "[::1]:9108".parse().unwrap();
        for (first, bind) in [(v4, v6), (v6, v4)] {
            let mut expected = Vec::new();
            for n in 2..=9 {
                expected.push(if first.is_ipv4() {
                    SocketAddr::from(([127, 0, 0, n], 9108))
                } else {
                    SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, u16::from(n)], 9108))
                });
            }
            for pos in [0, 7, 8] {
                let mut raw = expected.clone();
                raw.insert(pos, bind);
                let answers = resolver::backend_answers(raw.into_iter(), Some(bind));
                let (selected, ipv4) = backend_addresses(answers, &metrics).unwrap();
                assert_eq!(selected, expected);
                assert_eq!(ipv4, first.is_ipv4());
            }
            // A blocked answer from the other family must not end the search.
            let late: SocketAddr = if bind.is_ipv4() {
                "127.0.0.2:9108"
            } else {
                "[2001:db8::1]:9108"
            }
            .parse()
            .unwrap();
            let raw = expected.iter().copied().chain([bind, late]);
            let selected = resolver::backend_answers(raw, Some(bind)).unwrap();
            assert_eq!(selected.len(), 8);
            assert_eq!(&selected[..7], &expected[..7]);
            assert_eq!(selected[7], late);
        }
    }

    #[test]
    fn metrics_listener_is_excluded_before_dns_family_selection() {
        use super::*;
        let metrics = ops::Metrics::default();
        let bind = "127.0.0.1:9108".parse().unwrap();
        let other = "127.0.0.2:9108".parse().unwrap();
        let v6 = "[::1]:9108".parse().unwrap();
        let mapped = "[::ffff:127.0.0.1]:9108".parse().unwrap();
        let answers = resolver::backend_answers([mapped, v6, other].into_iter(), Some(bind));
        assert_eq!(
            backend_addresses(answers, &metrics).unwrap(),
            (vec![v6, other], false)
        );
        let error = backend_addresses(
            resolver::backend_answers([bind].into_iter(), Some(bind)),
            &metrics,
        )
        .unwrap_err();
        assert_eq!(ops::failure_reason(error.as_ref()), "target_not_allowed");
        assert_eq!(metrics.dns_failures.load(Relaxed), 0);
    }

    #[test]
    fn mapped_dns_answers_use_ipv4_without_displacing_native_ipv6() {
        use super::*;
        let mapped = "[::ffff:127.0.0.1]:80".parse().unwrap();
        let ipv4 = "127.0.0.1:80".parse().unwrap();
        let ipv6 = "[::1]:80".parse().unwrap();
        let metrics = ops::Metrics::default();
        let answers = resolver::backend_answers([mapped, ipv4, ipv6].into_iter(), None);
        assert_eq!(
            backend_addresses(answers, &metrics).unwrap(),
            (vec![ipv4, ipv6], true)
        );
        let many = (80..88).map(|port| SocketAddr::new(ipv4.ip(), port));
        let selected = resolver::backend_answers(many.chain([mapped, ipv6]), None).unwrap();
        assert_eq!(selected[7], ipv6);
    }

    #[test]
    fn rejected_managed_user_observes_reset_even_before_a_carrier_is_assigned() {
        use super::*;
        use tokio::io::AsyncReadExt;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut user = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let (socket, _) = listener.accept().await.unwrap();
                drop(Endpoint::new(Tcp::adopt(socket).unwrap(), true));
                let error = timeout(Duration::from_secs(2), user.read(&mut [0]))
                    .await
                    .unwrap()
                    .unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
            });
    }
    #[test]
    fn dual_stack_dial_uses_first_success_and_cancels_the_loser() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let delay = Duration::from_millis(10);
                let first = staggered(
                    async { Ok(1) },
                    async { panic!("unnecessary fallback") },
                    delay,
                );
                assert_eq!(first.await.unwrap(), 1);
                let early = staggered(
                    async { Err("refused".into()) },
                    async { Ok(2) },
                    Duration::from_secs(30),
                );
                assert_eq!(
                    timeout(Duration::from_secs(2), early)
                        .await
                        .unwrap()
                        .unwrap(),
                    2
                );
                let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
                let stalled = staggered(
                    async move {
                        receiver.await?;
                        Ok(1)
                    },
                    async { Ok(2) },
                    delay,
                );
                assert_eq!(
                    timeout(Duration::from_secs(2), stalled)
                        .await
                        .unwrap()
                        .unwrap(),
                    2
                );
                assert!(sender.is_closed());
                let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
                let recovered = staggered(
                    async move {
                        receiver.await?;
                        Ok(1)
                    },
                    async move {
                        sender.send(()).unwrap();
                        Err("fallback refused".into())
                    },
                    delay,
                );
                assert_eq!(
                    timeout(Duration::from_secs(2), recovered)
                        .await
                        .unwrap()
                        .unwrap(),
                    1
                );
            });
    }

    #[test]
    fn dual_stack_pacing_timeout_preserves_refusal_in_either_family() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let refused = || std::io::Error::from(std::io::ErrorKind::ConnectionRefused).into();
                let paced = || ops::Failure::BackendConnectNotStarted.into();
                for (first, second) in [(refused(), paced()), (paced(), refused())] {
                    let error = staggered(
                        std::future::ready(Err::<(), _>(first)),
                        std::future::ready(Err(second)),
                        Duration::from_secs(1),
                    )
                    .await
                    .unwrap_err();
                    assert_eq!(ops::failure_reason(error.as_ref()), "refused");
                }
            });
    }

    #[test]
    fn pacing_rejects_an_expired_dial_even_when_unlimited() {
        use super::{Deadline, Duration, Pacer};
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let pacer = Pacer::default();
            let expired = Deadline::after(Duration::ZERO).unwrap();
            assert!(!pacer.wait(0, expired).await);
            assert!(!pacer.wait(2048, expired).await);
            let budget = Deadline::after(Duration::from_millis(100)).unwrap();
            assert!(pacer.wait(1, budget).await);
            assert!(!pacer.wait(1, budget).await);
        });
    }

    #[test]
    fn queued_target_cannot_fill_the_global_pacing_fifo() {
        use super::*;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let p = Pacer::default();
                let busy = tokio::sync::Mutex::new(());
                let quiet = tokio::sync::Mutex::new(());
                let budget = Deadline::after(Duration::from_secs(5)).unwrap();
                for _ in 0..4 {
                    assert!(p.wait_target(4, budget, Some(&busy)).await);
                }
                let start = Instant::now();
                let mut first = pin!(p.wait_target(4, budget, Some(&busy)));
                let mut second = pin!(p.wait_target(4, budget, Some(&busy)));
                for waiter in [&mut first, &mut second] {
                    assert!(matches!(
                        either(waiter, std::future::ready(())).await,
                        Side::Second(())
                    ));
                }
                let quiet_slot = async {
                    assert!(p.wait_target(4, budget, Some(&quiet)).await);
                    start.elapsed()
                };
                let mut quiet_slot = pin!(quiet_slot);
                assert!(matches!(
                    either(&mut quiet_slot, std::future::ready(())).await,
                    Side::Second(())
                ));
                assert!(first.await);
                // Poll the second busy request before the quiet request.
                // It must still queue behind the quiet target's first turn.
                assert!(matches!(
                    either(&mut second, std::future::ready(())).await,
                    Side::Second(())
                ));
                let elapsed = quiet_slot.await;
                assert!(elapsed >= Duration::from_millis(500));
                assert!(elapsed < Duration::from_millis(730));
                assert!(second.await);
                assert!(start.elapsed() >= Duration::from_millis(750));
            });
    }

    #[test]
    fn recovering_member_has_one_probe_and_cancellation_releases_it() {
        use super::*;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "slow|live";
                order::<2>(&pool, key);
                pool.observe(key, 0, false, &mut []);
                pool.observe(key, 1, true, &mut []);
                tokio::time::advance(Duration::from_secs(11)).await;
                let budget = Deadline::after(Duration::from_secs(3)).unwrap();
                let first = pool.primary(key, &mut [0, 1], budget).await.unwrap();
                assert!(first.retry);
                let mut competing = [0, 1];
                assert!(pool.primary(key, &mut competing, budget).await.is_none());
                assert_eq!(competing, [1, 0]);
                drop(first);
                assert!(pool.primary(key, &mut [0, 1], budget).await.unwrap().retry);
            });
    }

    #[test]
    fn cold_backend_probes_rotate_and_keep_last_resort_available() {
        use super::*;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "a|b";
                order::<2>(&pool, key);
                let budget = Deadline::after(Duration::from_secs(1)).unwrap();
                let _first = pool.primary(key, &mut [0, 1], budget).await.unwrap();
                let mut competing = [0, 1];
                let _second = pool.primary(key, &mut competing, budget).await.unwrap();
                assert_eq!(competing, [1, 0]);
                let start = Instant::now();
                assert!(pool.primary(key, &mut [0, 1], budget).await.is_none());
                assert!(start.elapsed() < Duration::from_millis(100));
            });
    }

    #[test]
    fn late_pacing_wakeup_counts_toward_the_refilled_burst() {
        use super::*;
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                for rate in [1u32, 4, 100] {
                    let pacer = Pacer::default();
                    let budget = Deadline::after(Duration::from_secs(10)).unwrap();
                    for _ in 0..rate.min(32) {
                        assert!(pacer.wait(rate, budget).await);
                    }
                    let mut queued = pin!(pacer.wait(rate, budget));
                    assert!(timeout(Duration::ZERO, &mut queued).await.is_err());
                    // Simulate a worker resuming after the entire burst refills.
                    tokio::time::advance(Duration::from_secs(3)).await;
                    assert!(queued.await);
                    let short = Deadline::after(Duration::from_millis(2)).unwrap();
                    for _ in 1..rate.min(32) {
                        assert!(pacer.wait(rate, short).await);
                    }
                    assert!(!pacer.wait(rate, short).await, "rate {rate}");
                }
            });
    }

    #[test]
    fn pacing_allows_a_burst_and_skips_expired_reservations() {
        use super::{Duration, Instant, Pacer};
        let mut next = None;
        let now = Instant::now();
        let second = Duration::from_secs(1);
        for _ in 0..32 {
            assert_eq!(Pacer::reserve(&mut next, 100, now, second), Some(now));
        }
        assert_eq!(
            Pacer::reserve(&mut next, 100, now, Duration::from_millis(5)),
            None
        );
        assert_eq!(
            Pacer::reserve(&mut next, 100, now, second),
            Some(now + Duration::from_millis(10))
        );
        assert_eq!(
            Pacer::reserve(&mut next, 100, now + second, second),
            Some(now + second)
        );
    }

    #[test]
    fn expired_backend_request_does_not_consume_a_rotation_slot() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "a|b|c";
                assert_eq!(order::<3>(&pool, key), ([0, 1, 2], 0));
                let expired = Deadline::after(Duration::ZERO).unwrap();
                let result = pool
                    .connect(key, 3, expired, |_, _| std::future::ready(Ok(())))
                    .await;
                assert!(connect_not_started(result.unwrap_err().as_ref()));
                assert_eq!(order::<3>(&pool, key), ([1, 2, 0], 1));
                assert!(pool.order("unused|target", &mut [0; 2], expired).is_none());
                assert!(!pool.groups.lock().unwrap().contains_key("unused|target"));
            });
    }

    #[test]
    fn backend_timeout_preserves_fallback_and_cooldown() {
        use super::*;
        assert_eq!(attempt(Duration::from_secs(10), 2), Duration::from_secs(3));
        assert_eq!(
            attempt(Duration::from_secs(1), 2),
            Duration::from_millis(500)
        );
        assert_eq!(attempt(Duration::ZERO, 1), Duration::ZERO);
        assert_eq!(attempt(Duration::from_secs(10), 1), Duration::from_secs(10));
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "slow|ready";
                let budget = || Deadline::after(Duration::from_secs(1)).unwrap();
                let result = pool
                    .connect(key, 2, budget(), |index, limit| async move {
                        if index == 0 {
                            limit.run(std::future::pending::<()>()).await?;
                        }
                        Ok(index)
                    })
                    .await
                    .unwrap();
                assert_eq!(result, 1);
                // The rotation wraps around after the next success. A timed-out
                // member must still sort behind the responsive one.
                for _ in 0..3 {
                    assert_eq!(order::<2>(&pool, key).0, [1, 0]);
                }
                assert!(
                    pool.connect(key, 2, Deadline::after(Duration::ZERO).unwrap(), |_, _| {
                        std::future::ready(Result::Ok(()))
                    })
                    .await
                    .is_err()
                );
            });
    }

    #[test]
    fn address_family_without_a_candidate_never_starts_a_dial() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let supervisor = owner();
                let stop = supervisor.token();
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let addrs = [SocketAddr::from(([127, 0, 0, 1], 80))];
                let result = dial_family::<(), _>(&addrs, false, &stop, budget, |_, _| async {
                    panic!("unexpected IPv4 dial");
                })
                .await;
                assert!(connect_not_started(result.unwrap_err().as_ref()));
            });
    }

    #[test]
    fn refused_address_then_pacing_timeout_keeps_backend_in_cooldown() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let backends = Backends::default();
                let key = "host:80|backup:80";
                let supervisor = owner();
                let stop = &supervisor.token();
                let addresses = &[
                    SocketAddr::from(([127, 0, 0, 1], 80)),
                    SocketAddr::from(([127, 0, 0, 2], 80)),
                ];
                let pacer = &Pacer::default();
                let budget = Deadline::after(Duration::from_secs(1)).unwrap();
                let connect = |addr, slot| async move {
                    if !pacer.wait(1, slot).await {
                        assert_eq!(addr, addresses[1]);
                        return Err(ops::Failure::BackendConnectNotStarted.into());
                    }
                    assert_eq!(addr, addresses[0]);
                    Err::<usize, _>(
                        std::io::Error::from(std::io::ErrorKind::ConnectionRefused).into(),
                    )
                };
                let used = backends
                    .connect(key, 2, budget, |index, limit| async move {
                        if index == 1 {
                            return Ok(index);
                        }
                        let error = dial_family(addresses, true, stop, limit, connect)
                            .await
                            .unwrap_err();
                        assert_eq!(ops::failure_reason(error.as_ref()), "refused");
                        Err(error)
                    })
                    .await
                    .unwrap();
                assert_eq!(used, 1);
                assert_eq!(order::<2>(&backends, key).0, [1, 0]);
                assert_eq!(order::<2>(&backends, key).0, [1, 0]);
            });
    }

    #[test]
    fn backend_pacing_timeout_keeps_member_in_rotation() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let backends = Backends::default();
                let key = "a|b";
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let used = backends
                    .connect(key, 2, budget, |index, _| async move {
                        if index == 0 {
                            return Err(ops::Failure::BackendConnectNotStarted.into());
                        }
                        Ok(index)
                    })
                    .await
                    .unwrap();
                assert_eq!(used, 1);
                assert_eq!(order::<2>(&backends, key).0, [1, 0]);
                assert_eq!(order::<2>(&backends, key).0, [0, 1]);
            });
    }

    #[test]
    fn full_backend_group_rotates_every_position_before_wrapping() {
        use super::*;
        let pool = Backends::default();
        for start in 0..=MAX_BACKEND_MEMBERS {
            let (plan, _) = order::<MAX_BACKEND_MEMBERS>(&pool, "full");
            for (offset, index) in plan.into_iter().enumerate() {
                assert_eq!(usize::from(index), (start + offset) % MAX_BACKEND_MEMBERS);
            }
        }
    }

    #[test]
    fn first_attempt_spreads_across_a_bounded_window() {
        use super::*;
        let pool = Backends::default();
        for n in 0..=u8::MAX {
            let (plan, ticket) = order::<2>(&pool, "a|b");
            assert_eq!(plan[0], n % 2);
            assert_eq!(ticket, n);
            let d = first_share(Duration::from_millis(250), ticket);
            assert!((Duration::from_millis(200)..=Duration::from_millis(250)).contains(&d));
        }
        assert_eq!(order::<2>(&pool, "a|b").1, 0);
        assert_eq!(
            first_share(Duration::from_secs(3), 7),
            Duration::from_millis(2950)
        );
    }

    #[test]
    fn backend_reporting_preserves_refusal_across_paced_members() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let backends = Backends::default();
                let key = "a|b|c";
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let error = backends
                    .connect(key, 3, budget, |index, _| async move {
                        if index == 0 {
                            return Err(std::io::Error::from(
                                std::io::ErrorKind::ConnectionRefused,
                            )
                            .into());
                        }
                        Err::<(), _>(ops::Failure::BackendConnectNotStarted.into())
                    })
                    .await
                    .unwrap_err();
                assert_eq!(ops::failure_reason(error.as_ref()), "refused");
                assert_eq!(order::<3>(&backends, key).0, [1, 2, 0]);
                assert_eq!(order::<3>(&backends, key).0, [2, 1, 0]);
            });
    }

    #[test]
    fn backend_fallback_preserves_the_last_failure_reason() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let backends = Backends::default();
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let result = backends
                    .connect("a|b", 2, budget, |index, _| async move {
                        if index == 0 {
                            Err::<(), _>(ops::Failure::Dns.into())
                        } else {
                            Err(std::io::Error::from(std::io::ErrorKind::ConnectionRefused).into())
                        }
                    })
                    .await;
                assert_eq!(ops::failure_reason(result.unwrap_err().as_ref()), "refused");
            });
    }

    #[test]
    fn late_timeout_does_not_demote_a_newer_success() {
        check_late_backend_result(false);
    }

    #[test]
    fn late_success_does_not_cancel_a_newer_cooldown() {
        check_late_backend_result(true);
    }

    fn check_late_backend_result(old_success: bool) {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "a|b";
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let response = |success: bool| -> Result<usize> {
                    if success {
                        Ok(0)
                    } else {
                        Err(ops::Failure::Timeout.into())
                    }
                };
                let release = &tokio::sync::Notify::new();
                let mut older = pin!(pool.connect(key, 2, budget, |index, _| async move {
                    if index == 0 {
                        release.notified().await;
                        response(old_success)
                    } else {
                        Ok(index)
                    }
                }));
                assert!(matches!(
                    either(&mut older, std::future::ready(())).await,
                    Side::Second(())
                ));
                // The second stream rotates to b, then tries a while its
                // predecessor is still waiting for that same address.
                let newer = pool
                    .connect(key, 2, budget, |index, _| async move {
                        if index == 1 {
                            Err(ops::Failure::BackendConnectNotStarted.into())
                        } else {
                            response(!old_success)
                        }
                    })
                    .await;
                assert_eq!(newer.is_ok(), !old_success);
                release.notify_one();
                assert_eq!(older.await.unwrap(), usize::from(!old_success));
                let expected = if old_success { [1, 0] } else { [0, 1] };
                assert_eq!(order::<2>(&pool, key).0, expected);
            });
    }

    #[test]
    fn paced_attempt_uses_newly_confirmed_fallback_without_penalizing_first_choice() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "first|second|third";
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let chosen = pool
                    .connect(key, 3, budget, |index, _| {
                        std::future::ready(match index {
                            0 => {
                                pool.observe(key, 2, true, &mut []);
                                Err(ops::Failure::BackendConnectNotStarted.into())
                            }
                            _ => Ok(index),
                        })
                    })
                    .await
                    .unwrap();
                assert_eq!(chosen, 2, "ignored the working alternative");
                assert_eq!(order::<3>(&pool, key).0, [1, 2, 0]);
                assert_eq!(order::<3>(&pool, key).0, [2, 0, 1]);
            });
    }

    #[test]
    fn backend_retry_observes_concurrent_failure_without_losing_last_resort() {
        use super::*;
        runtime(RuntimeConfig::new(1, 2).unwrap())
            .unwrap()
            .block_on(async {
                let pool = Backends::default();
                let key = "first|second|third|fourth";
                let calls = std::cell::RefCell::new(Vec::new());
                let budget = Deadline::after(Duration::from_secs(2)).unwrap();
                let result = pool
                    .connect(key, 4, budget, |index, _| {
                        calls.borrow_mut().push(index);
                        if index == 0 {
                            // A concurrent stream reports the second address down
                            // after this stream has already chosen its initial order.
                            pool.observe(key, 1, false, &mut []);
                        }
                        std::future::ready(if index == 1 {
                            Ok(index)
                        } else {
                            Err(ops::Failure::Dns.into())
                        })
                    })
                    .await
                    .unwrap();
                assert_eq!(result, 1);
                assert_eq!(calls.into_inner(), [0, 2, 3, 1]);
            });
    }

    #[test]
    fn backend_retry_uses_concurrent_success_without_replaying() {
        let pool = super::Backends::default();
        let key = "a|b|c|d";
        let mut plan = order::<4>(&pool, key).0;
        pool.observe(key, 3, true, &mut []);
        pool.observe(key, 0, false, &mut plan[1..]);
        assert_eq!(plan, [0, 3, 1, 2]);
        pool.observe(key, 3, false, &mut plan[2..]);
        assert_eq!(plan, [0, 3, 1, 2]);
        assert_eq!(order::<4>(&pool, key).0, [1, 2, 3, 0]);
    }

    #[test]
    fn backend_rotation_and_recovery() {
        let pool = super::Backends::default();
        let key = "a|b|c";
        assert_eq!(order::<3>(&pool, key).0, [0, 1, 2]);
        assert_eq!(order::<3>(&pool, key).0, [1, 2, 0]);
        pool.observe(key, 2, false, &mut []);
        assert_eq!(order::<3>(&pool, key).0, [0, 1, 2]);
        assert_eq!(order::<3>(&pool, key).0, [1, 0, 2]);
        pool.observe(key, 2, true, &mut []);
        assert_eq!(order::<3>(&pool, key).0, [2, 0, 1]);
    }

    #[test]
    fn cooldown_partition_keeps_rotated_order_within_both_groups() {
        let pool = super::Backends::default();
        let key = "a|b|c|d";
        assert_eq!(order::<4>(&pool, key).0, [0, 1, 2, 3]);
        pool.observe(key, 0, false, &mut []);
        pool.observe(key, 2, false, &mut []);
        assert_eq!(order::<4>(&pool, key).0, [1, 3, 2, 0]);
        assert_eq!(order::<4>(&pool, key).0, [3, 1, 2, 0]);
    }
    #[test]
    fn target_prelude_preserves_wire_length_and_bytes() {
        for n in [1, 255, 256, 458, 459, 509, 510, 511, u16::MAX as usize] {
            let name = "a".repeat(n);
            let encoded = super::TargetPrelude::new(&name).unwrap();
            assert_eq!(&encoded.0[..2], &(n as u16).to_be_bytes());
            assert_eq!(&encoded.0[2..], name.as_bytes());
        }
        assert!(super::TargetPrelude::new(&"a".repeat(u16::MAX as usize + 1)).is_err());
    }

    #[test]
    fn mapped_proxy_endpoints_encode_the_same_tcp4_header_as_native_ipv4() {
        let mut native = [0; super::MAX_PROXY_HEADER];
        let mut mapped = [0; super::MAX_PROXY_HEADER];
        let src = "192.0.2.1:1234".parse().unwrap();
        let dst = "198.51.100.2:443".parse().unwrap();
        let src6 = "[::ffff:192.0.2.1]:1234".parse().unwrap();
        let dst6 = "[::ffff:198.51.100.2]:443".parse().unwrap();
        let expected = super::proxy(src, dst, &mut native).unwrap();
        for (a, b) in [(src6, dst6), (src6, dst), (src, dst6)] {
            let len = super::proxy(a, b, &mut mapped).unwrap();
            assert_eq!(len, 28);
            assert_eq!(&mapped[..len], &native[..expected]);
        }
    }

    #[test]
    fn proxy_addresses() {
        let mut bytes = [0; super::MAX_PROXY_HEADER];
        let src4 = "127.0.0.1:42".parse().unwrap();
        let dst4 = "127.0.0.2:443".parse().unwrap();
        let src6 = "[::1]:42".parse().unwrap();
        let dst6 = "[::2]:443".parse().unwrap();
        let len = super::proxy(src4, dst4, &mut bytes).unwrap();
        assert_eq!(&bytes[..12], b"\r\n\r\n\0\r\nQUIT\n");
        assert_eq!(
            &bytes[12..len],
            &[33, 17, 0, 12, 127, 0, 0, 1, 127, 0, 0, 2, 0, 42, 1, 187]
        );
        let len = super::proxy(src6, dst6, &mut bytes).unwrap();
        assert_eq!(len, 52);
        assert_eq!(&bytes[12..16], &[33, 33, 0, 36]);
        assert_eq!(bytes[31], 1);
        assert_eq!(bytes[47], 2);
        assert_eq!(&bytes[48..len], &[0, 42, 1, 187]);
        assert!(super::proxy(src4, dst6, &mut bytes).is_err());
    }
}
