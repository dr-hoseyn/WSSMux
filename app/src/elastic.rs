//! Keep listeners and carriers on the original runtime. Only new user
//! relays can move to an extra single-thread runtime.
use super::*;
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
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct Policy {
    hot: u8,
    cold: u8,
}

impl Policy {
    fn step(&mut self, load: f64) -> i8 {
        self.hot = if load >= 0.85 { self.hot + 1 } else { 0 };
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
            state: Default::default(),
        }
    }

    pub fn counts(&self) -> (usize, usize) {
        let s = self.state.lock().unwrap();
        (self.base + s.active, s.extra.len() - s.active)
    }

    pub fn spawn(
        &self,
        tasks: &mut JoinSet<()>,
        relay: bool,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        if relay && self.max > self.base {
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
    async fn resize(&self, direction: i8) {
        {
            let mut s = self.state.lock().unwrap();
            if direction < 0 {
                s.active = s.active.saturating_sub(1);
                s.reap();
                return;
            }
            if self.base + s.active >= self.max {
                return;
            }
            if s.active < s.extra.len() {
                s.active += 1;
                return;
            }
        }
        if let Some(worker) = Worker::launch().await {
            let mut s = self.state.lock().unwrap();
            s.extra.push(worker);
            s.active += 1;
        } else {
            eprintln!(r#"{{"event":"relay_worker_unavailable"}}"#);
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

    pub fn start(&self) {
        if self.base >= self.max {
            return;
        }
        let pool = self.clone();
        tokio::spawn(async move {
            let main = Handle::current();
            let mut policy = Policy::default();
            loop {
                // Reset the baseline after each change in membership.
                let (before, n) = pool.sample(&main);
                let start = std::time::Instant::now();
                sleep(Duration::from_secs(5)).await;
                let (after, _) = pool.sample(&main);
                let load = after.saturating_sub(before).as_secs_f64()
                    / start.elapsed().as_secs_f64()
                    / n as f64;
                let direction = policy.step(load);
                if direction != 0 {
                    pool.resize(direction).await;
                }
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
            assert_eq!(policy.step(0.9), 0);
        }
        assert_eq!(policy.step(0.5), 0);
        for _ in 0..5 {
            assert_eq!(policy.step(0.85), 0);
        }
        assert_eq!(policy.step(0.85), 1);
        for _ in 0..29 {
            assert_eq!(policy.step(0.3), 0);
        }
        assert_eq!(policy.step(0.35), -1);
        assert_eq!(policy.step(0.35), 0);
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
        pool.resize(-1).await;
        assert_eq!(pool.counts(), (1, 0));
        pool.resize(1).await;
        pool.resize(1).await;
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
        for (i, direction) in [-1, 1, -1].into_iter().enumerate() {
            pool.resize(direction).await;
            assert_eq!(pool.counts(), if direction < 0 { (1, 1) } else { (2, 0) });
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
