//! Local resource policy. No TOML keys or user defaults are interpreted here.
use std::num::NonZeroUsize;
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Invalid {
    Workers,
    Tasks,
    Entries,
    Bytes,
    Session,
}
impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid WSSMux limit: {self:?}")
    }
}
impl std::error::Error for Invalid {}

pub(crate) fn count(n: usize, kind: Invalid) -> Result<NonZeroUsize, Invalid> {
    NonZeroUsize::new(n)
        .filter(|v| v.get() <= Semaphore::MAX_PERMITS)
        .ok_or(kind)
}
pub(crate) fn byte_limit(n: usize) -> Result<u32, Invalid> {
    count(n, Invalid::Bytes)?;
    u32::try_from(n).map_err(|_| Invalid::Bytes)
}

#[derive(Clone, Copy, Debug)]
pub struct RuntimeConfig {
    pub(crate) workers: NonZeroUsize,
    pub(crate) tasks: NonZeroUsize,
}
impl RuntimeConfig {
    pub fn new(workers: usize, max_tasks: usize) -> Result<Self, Invalid> {
        // Explicit guard on operator input before requesting OS threads.
        if workers > 256 {
            return Err(Invalid::Workers);
        }
        Ok(Self {
            workers: count(workers, Invalid::Workers)?,
            tasks: count(max_tasks, Invalid::Tasks)?,
        })
    }
    pub fn workers(self) -> usize {
        self.workers.get()
    }
    pub fn max_tasks(self) -> usize {
        self.tasks.get()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SessionLimits {
    pub(crate) streams: NonZeroUsize,
    pub(crate) chunks: NonZeroUsize,
    pub(crate) frame: u16,
    pub(crate) receive: u32,
    pub(crate) stream: u32,
}
impl SessionLimits {
    pub fn new(
        max_streams: usize,
        max_chunks: usize,
        frame_bytes: usize,
        receive_bytes: u32,
        stream_bytes: u32,
    ) -> Result<Self, Invalid> {
        if stream_bytes == 0
            || stream_bytes > receive_bytes
            || receive_bytes > i32::MAX as u32
            || frame_bytes == 0
        {
            return Err(Invalid::Session);
        }
        Ok(Self {
            streams: count(max_streams, Invalid::Entries)?,
            chunks: count(max_chunks, Invalid::Entries)?,
            frame: u16::try_from(frame_bytes).map_err(|_| Invalid::Session)?,
            receive: receive_bytes,
            stream: stream_bytes,
        })
    }
    pub fn stream_count(self) -> usize {
        self.streams.get()
    }
    pub fn frame_size(self) -> u16 {
        self.frame
    }
    pub fn receive_bytes(self) -> u32 {
        self.receive
    }
    pub fn stream_bytes(self) -> u32 {
        self.stream
    }
}
