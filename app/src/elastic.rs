//! Keep listeners and carriers on the original runtime. Only new user
//! relays can move to an extra single-thread runtime.
use super::*;
mod guard;
use guard::{Action, Guard, Snapshot};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::{
    runtime::{Builder, Handle},
    sync::oneshot,
};

struct Worker {
    handle: Handle,
    // Closing this channel releases block_on and its IO driver.
    _stop: oneshot::Sender<()>,
}

impl Worker {
    async fn launch() -> Option<Self> {
        let (ready, rx) = oneshot::channel();
        let (stop, done) = oneshot::channel();
        std::thread::Builder::new()
            .name("wssmux-relay".into())
            .spawn(move || {
                if let Ok(rt) = Builder::new_current_thread().enable_all().build()
                    && ready.send(rt.handle().clone()).is_ok()
                {
                    let _ = rt.block_on(done);
                }
            })
            .ok()?;
        Some(Self {
            handle: rx.await.ok()?,
            _stop: stop,
        })
    }
}

#[derive(Default)]
struct State {
    // The active prefix accepts work. Reuse draining workers before
    // starting another thread, even if a relay lasts indefinitely.
    extra: Vec<Worker>,
    active: usize,
    next: usize,
    report: serde_json::Value,
}

impl State {
    fn reap(&mut self) {
        let mut i = self.active;
        while i < self.extra.len() {
            if self.extra[i].handle.metrics().num_alive_tasks() == 0 {
                self.extra.swap_remove(i);
            } else {
                i += 1;
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Pool {
    base: usize,
    max: usize,
    enabled: Arc<AtomicBool>,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct Policy {
    hot: u8,
    cold: u8,
}

impl Policy {
    fn step(&mut self, load: f64, can_grow: bool) -> i8 {
        self.hot = if can_grow && load >= 0.85 {
            self.hot + 1
        } else {
            0
        };
        self.cold = if load <= 0.35 { self.cold + 1 } else { 0 };
        if self.hot == 6 {
            self.hot = 0;
            1
        } else if self.cold == 30 {
            self.cold = 0;
            -1
        } else {
            0
        }
    }
}

fn busy(handle: &Handle) -> Duration {
    let m = handle.metrics();
    (0..m.num_workers())
        .map(|i| m.worker_total_busy_duration(i))
        .sum()
}

impl Pool {
    pub fn new(base: usize, max: usize) -> Self {
        Self {
            base,
            max,
            enabled: Default::default(),
            state: Default::default(),
        }
    }

    pub fn guard_status(&self) -> serde_json::Value {
        self.state.lock().unwrap().report.clone()
    }

    pub fn counts(&self) -> (usize, usize) {
        let s = self.state.lock().unwrap();
        (self.base + s.active, s.extra.len() - s.active)
    }

    pub fn extra_tasks(&self) -> usize {
        self.state
            .lock()
            .unwrap()
            .extra
            .iter()
            .map(|w| w.handle.metrics().num_alive_tasks())
            .sum()
    }

    pub fn spawn(
        &self,
        tasks: &mut JoinSet<()>,
        relay: bool,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        // This flag is a hint only. The lock protects the actual membership.
        if relay && self.enabled.load(Relaxed) {
            let mut s = self.state.lock().unwrap();
            let slot = s.next % (self.base + s.active);
            s.next = s.next.wrapping_add(1);
            // Register under the same lock as reap. No handle can escape
            // between choosing a worker and incrementing its task count.
            if slot >= self.base {
                tasks.spawn_on(task, &s.extra[slot - self.base].handle);
                return;
            }
        }
        tasks.spawn(task);
    }

    // Only the controller changes the active prefix.
    async fn resize(&self, action: Action) {
        {
            let mut s = self.state.lock().unwrap();
            if action != Action::Grow {
                if s.active == 0 {
                    return;
                }
                let index = if action == Action::Rollback {
                    // Growth always appends to the active prefix.
                    s.active - 1
                } else {
                    (0..s.active)
                        .min_by_key(|&i| s.extra[i].handle.metrics().num_alive_tasks())
                        .unwrap()
                };
                s.active -= 1;
                let last = s.active;
                s.extra.swap(index, last);
                self.enabled.store(last > 0, Relaxed);
                s.reap();
                return;
            }
            if self.base + s.active >= self.max {
                return;
            }
            if s.active < s.extra.len() {
                s.active += 1;
                self.enabled.store(true, Relaxed);
                return;
            }
        }
        if let Some(worker) = Worker::launch().await {
            let mut s = self.state.lock().unwrap();
            s.extra.push(worker);
            s.active += 1;
            self.enabled.store(true, Relaxed);
        } else {
            log_event!(r#"{{"event":"relay_worker_unavailable"}}"#);
        }
    }

    fn sample(&self, main: &Handle) -> (Duration, usize) {
        let mut s = self.state.lock().unwrap();
        s.reap();
        let mut total = busy(main);
        for worker in &s.extra[..s.active] {
            total += busy(&worker.handle);
        }
        (total, self.base + s.active)
    }

    pub fn start(&self, app: Weak<App>) {
        if self.base >= self.max {
            return;
        }
        let pool = self.clone();
        tokio::spawn(async move {
            let main = Handle::current();
            let mut guard = Guard::default();
            let mut old = {
                let Some(owner) = app.upgrade() else { return };
                Snapshot::read(&owner.metrics).await
            };
            loop {
                // Reset the baseline after each change in membership.
                let (before, n) = pool.sample(&main);
                let start = std::time::Instant::now();
                sleep(Duration::from_secs(5)).await;
                let (after, _) = pool.sample(&main);
                let load = after.saturating_sub(before).as_secs_f64()
                    / start.elapsed().as_secs_f64()
                    / n as f64;
                let Some(app) = app.upgrade() else { return };
                if app.halt.token().requested() {
                    return;
                }
                let can_grow = !app.in_maintenance()
                    && !*app.pressure.borrow()
                    && app.resources.has_capacity()
                    && app.users.available_permits() > 0;
                let now = Snapshot::read(&app.metrics).await;
                let usage = now.usage(old);
                if let Some(action) = guard.step(old, now, load, can_grow && n < pool.max) {
                    pool.resize(action).await;
                    let (workers, draining) = pool.counts();
                    if n != workers {
                        guard.changed(action, now);
                    }
                    if n != workers && app.cfg.log {
                        log_event!(
                            "{}",
                            serde_json::json!({"event":"relay_workers_changed",
                            "reason":format!("{action:?}"),"previous":n,"workers":workers,"draining_workers":draining,"busy_percent":(100.0*load).round()})
                        );
                    }
                }
                pool.state.lock().unwrap().report = guard.report(load, usage);
                old = now;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    #[test]
    fn sustained_load_only() {
        let mut policy = Policy::default();
        for _ in 0..5 {
            assert_eq!(policy.step(0.9, true), 0);
        }
        assert_eq!(policy.step(0.99, false), 0);
        for _ in 0..5 {
            assert_eq!(policy.step(0.85, true), 0);
        }
        assert_eq!(policy.step(0.85, true), 1);
        for _ in 0..29 {
            assert_eq!(policy.step(0.3, true), 0);
        }
        assert_eq!(policy.step(0.35, true), -1);
        assert_eq!(policy.step(0.35, true), 0);
    }

    #[test]
    fn retire_idle_before_busy_and_release_cancelled_tasks() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let pool = Pool::new(1, 3);
                pool.resize(Action::Grow).await;
                pool.resize(Action::Grow).await;
                let mut jobs = JoinSet::new();
                // The first extra is idle, the last has a live relay.
                pool.state.lock().unwrap().next = 2;
                pool.spawn(&mut jobs, true, std::future::pending());
                pool.resize(Action::Retire).await;
                assert_eq!(pool.counts(), (2, 0));
                assert_eq!(pool.extra_tasks(), 1);
                pool.resize(Action::Retire).await;
                assert_eq!(pool.counts(), (1, 1));
                timeout(Duration::from_secs(5), async {
                    jobs.shutdown().await;
                    while pool.counts() != (1, 0) {
                        pool.sample(&Handle::current());
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(pool.extra_tasks(), 0);
            });
    }

    #[test]
    fn tcp_survives_drain_and_reactivation() {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                timeout(Duration::from_secs(10), exercise()).await.unwrap();
            });
    }

    async fn exercise() {
        let pool = Pool::new(1, 2);
        let mut jobs = JoinSet::new();
        pool.resize(Action::Retire).await;
        assert_eq!(pool.counts(), (1, 0));
        pool.resize(Action::Grow).await;
        pool.resize(Action::Grow).await;
        assert_eq!(pool.counts(), (2, 0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut sockets = Vec::new();
        for extra in [false, true] {
            let client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            pool.spawn(&mut jobs, true, async move {
                assert_eq!(std::thread::current().name() == Some("wssmux-relay"), extra);
                let (mut rd, mut wr) = socket.split();
                tokio::io::copy(&mut rd, &mut wr).await.unwrap();
            });
            sockets.push(client);
        }
        assert_eq!(pool.extra_tasks(), 1);
        for (i, action) in [Action::Rollback, Action::Grow, Action::Retire]
            .into_iter()
            .enumerate()
        {
            pool.resize(action).await;
            assert_eq!(
                pool.counts(),
                if action == Action::Grow {
                    (2, 0)
                } else {
                    (1, 1)
                }
            );
            for socket in &mut sockets {
                socket.write_all(&[i as u8; 32]).await.unwrap();
                let mut buf = [0; 32];
                socket.read_exact(&mut buf).await.unwrap();
                assert_eq!(buf, [i as u8; 32]);
            }
        }
        drop(sockets);
        while let Some(done) = jobs.join_next().await {
            done.unwrap();
        }
        while pool.counts() != (1, 0) {
            pool.sample(&Handle::current());
            tokio::task::yield_now().await;
        }
    }
}
