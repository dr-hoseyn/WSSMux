//! A bounded group of cooperative tasks. Call shutdown from inside the runtime.
use crate::config::RuntimeConfig;
use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    task::Poll,
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::watch,
    task::{JoinError, JoinSet},
};
use wssmux_protocol::Error;

/// Absolute monotonic deadlines keep a retry from resetting the original budget.
#[derive(Debug, Clone, Copy)]
pub struct Deadline(tokio::time::Instant);
impl Deadline {
    pub fn after(duration: Duration) -> Option<Self> {
        tokio::time::Instant::now().checked_add(duration).map(Self)
    }
    /// Limit a child operation without extending the parent deadline,
    /// even if the task was descheduled while calculating its budget.
    pub fn capped(self, duration: Duration) -> Self {
        let now = tokio::time::Instant::now();
        match now.checked_add(duration) {
            Some(end) if end < self.0 => Self(end),
            _ => self,
        }
    }
    pub fn remaining(self) -> Duration {
        self.0
            .saturating_duration_since(tokio::time::Instant::now())
    }
    pub async fn run<F: Future>(self, work: F) -> Result<F::Output, tokio::time::error::Elapsed> {
        tokio::time::timeout_at(self.0, work).await
    }
}

pub fn build(config: RuntimeConfig) -> io::Result<Runtime> {
    Builder::new_multi_thread()
        .worker_threads(config.workers())
        .thread_name("wssmux")
        .enable_time()
        .build()
}

#[derive(Debug)]
pub enum Fault {
    Protocol(Error),
    Io(io::Error),
    Task(JoinError),
    Cancelled,
}
impl From<Error> for Fault {
    fn from(v: Error) -> Self {
        Self::Protocol(v)
    }
}
impl From<io::Error> for Fault {
    fn from(v: io::Error) -> Self {
        Self::Io(v)
    }
}
impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(e) => write!(f, "protocol: {e}"),
            Self::Io(e) => write!(f, "I/O: {e}"),
            Self::Task(e) => write!(f, "task: {e}"),
            Self::Cancelled => f.write_str("operation cancelled"),
        }
    }
}
impl std::error::Error for Fault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Protocol(e) => Some(e),
            Self::Task(e) => Some(e),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Stop(watch::Receiver<bool>);
impl Stop {
    pub fn requested(&self) -> bool {
        *self.0.borrow() || self.0.has_changed().is_err()
    }
    pub async fn cancelled(&mut self) {
        if !self.requested() {
            let _closed_or_changed = self.0.changed().await;
        }
    }
    /// Stop wins when both sides are ready. Use only with cancellation-safe futures.
    pub async fn until<F: Future>(&mut self, f: F) -> Result<F::Output, Fault> {
        let mut cancel = pin!(self.cancelled());
        let mut job = pin!(f);
        poll_fn(move |cx| {
            if cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(Fault::Cancelled));
            }
            job.as_mut().poll(cx).map(Ok)
        })
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Full,
    Stopping,
    NoRuntime,
}
#[derive(Debug, Default)]
pub struct Shutdown {
    pub completed: usize,
    pub cancelled: usize,
    pub aborted: usize,
    pub failures: Vec<Fault>,
}

pub struct Supervisor {
    limit: usize,
    signal: watch::Sender<bool>,
    tasks: JoinSet<Result<(), Fault>>,
}
impl Supervisor {
    pub fn new(cfg: RuntimeConfig) -> Self {
        Self {
            limit: cfg.max_tasks(),
            signal: watch::channel(false).0,
            tasks: JoinSet::new(),
        }
    }
    pub fn token(&self) -> Stop {
        Stop(self.signal.subscribe())
    }
    pub fn tracked(&self) -> usize {
        self.tasks.len()
    }
    pub fn request_stop(&self) {
        self.signal.send_if_modified(|stopped| {
            let changed = !*stopped;
            *stopped = true;
            changed
        });
    }
    /// Completed jobs count until joined. This bounds retained results as well as work.
    pub fn spawn<F, J>(&mut self, make: F) -> Result<(), Admission>
    where
        F: FnOnce(Stop) -> J,
        J: Future<Output = Result<(), Fault>> + Send + 'static,
    {
        if *self.signal.borrow() {
            return Err(Admission::Stopping);
        }
        if self.tracked() >= self.limit {
            return Err(Admission::Full);
        }
        let handle = tokio::runtime::Handle::try_current().map_err(|_| Admission::NoRuntime)?;
        let task = make(self.token());
        self.tasks.spawn_on(task, &handle);
        Ok(())
    }
    /// A non-cancellation failure seals admissions and notifies siblings immediately on observation.
    pub async fn join_next(&mut self) -> Option<Result<(), Fault>> {
        let event = self.tasks.join_next().await?;
        let result = event.unwrap_or_else(|e| Err(Fault::Task(e)));
        if matches!(&result,Err(e) if !matches!(e,Fault::Cancelled)) {
            self.request_stop()
        }
        Some(result)
    }
    pub async fn shutdown(mut self, grace: Duration) -> Shutdown {
        self.request_stop();
        let mut report = Shutdown::default();
        let drained = tokio::time::timeout(grace, async {
            while let Some(res) = self.join_next().await {
                report.record(res)
            }
        })
        .await;
        if drained.is_err() {
            self.tasks.abort_all();
            while let Some(res) = self.join_next().await {
                report.record(res)
            }
        }
        report
    }
}
impl Shutdown {
    fn record(&mut self, result: Result<(), Fault>) {
        match result {
            Ok(()) => self.completed += 1,
            Err(Fault::Cancelled) => self.cancelled += 1,
            Err(Fault::Task(e)) if e.is_cancelled() => self.aborted += 1,
            Err(e) => self.failures.push(e),
        }
    }
}
impl Drop for Supervisor {
    fn drop(&mut self) {
        self.request_stop();
        self.tasks.abort_all();
    }
}
