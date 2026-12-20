//! Feature-gated, owner-local counters. No global sink, polling loop or payload data.
use crate::{
    buffer::Budget,
    channel::Writer,
    session::{Phase, Session, StreamKey},
};

#[derive(Default, Debug)]
pub struct Counters {
    pressure: u64,
    recoveries: u64,
}
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Snapshot {
    pub phase: Phase,
    pub streams: usize,
    pub buffered: u32,
    pub queue_items: usize,
    pub queue_bytes: usize,
    pub reserved: usize,
    pub pressure: u64,
    pub recoveries: u64,
}
impl Counters {
    pub fn backpressure(&mut self) {
        self.pressure = self.pressure.saturating_add(1)
    }
    pub fn recovered(&mut self) {
        self.recoveries = self.recoveries.saturating_add(1)
    }
    /// Cross-owner readings are independent samples, never a global transaction.
    pub fn snapshot(&self, s: &Session, q: &Writer, m: &Budget) -> Snapshot {
        Snapshot {
            phase: s.phase(),
            streams: s.len(),
            buffered: s.buffered(),
            queue_items: q.queued_items(),
            queue_bytes: q.queued_bytes(),
            reserved: m.used(),
            pressure: self.pressure,
            recoveries: self.recoveries,
        }
    }
    pub fn stream(&self, s: &Session, id: StreamKey) -> Option<(bool, bool, u32)> {
        s.stream(id)
            .map(|state| (state.local_fin(), state.remote_fin(), state.unread()))
    }
}
