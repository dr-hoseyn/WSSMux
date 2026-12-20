//! Local ownership state. No socket I/O, dispatch loop, ACK queue, or automatic reconnect.
use crate::{AsyncRead, AsyncWrite, buffer::Payload, config::SessionLimits};
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroU64,
};
use wssmux_protocol::{
    Bucket, Error, Ids, ReceiveWindow, Role, SendWindow, StreamId, Update, Version,
};

/// Allocated by the parent. Never reuse a generation while old work can return.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct CarrierId(pub NonZeroU64);

/// Supply genuinely independent I/O capabilities. Moving them out transfers ownership once.
pub struct Carrier<R: AsyncRead, W: AsyncWrite> {
    session: Session,
    read: R,
    write: W,
}
impl<R: AsyncRead, W: AsyncWrite> Carrier<R, W> {
    pub fn new(session: Session, read: R, write: W) -> Self {
        Self {
            session,
            read,
            write,
        }
    }
    pub fn into_parts(self) -> (Session, R, W) {
        (self.session, self.read, self.write)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Active,
    Draining,
    Interrupted,
    Closed,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateError {
    Inactive,
    Capacity,
    Unknown,
    WriteClosed,
    WrongRole,
    Duplicate,
    Range,
    Wire(Error),
}
impl From<Error> for StateError {
    fn from(v: Error) -> Self {
        Self::Wire(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct StreamKey {
    carrier: CarrierId,
    id: StreamId,
    serial: u64,
}
impl StreamKey {
    pub fn id(self) -> StreamId {
        self.id
    }
    pub fn carrier(self) -> CarrierId {
        self.carrier
    }
}
#[derive(Debug)]
pub struct Stream {
    key: StreamKey,
    local_fin: bool,
    remote_fin: bool,
    ready: bool,
    unread: u32,
    queue: VecDeque<Payload>,
    sender: SendWindow,
    receiver: ReceiveWindow,
}
impl Stream {
    pub fn local_fin(&self) -> bool {
        self.local_fin
    }
    pub fn remote_fin(&self) -> bool {
        self.remote_fin
    }
    pub fn unread(&self) -> u32 {
        self.unread
    }
    pub fn read_eof(&self) -> bool {
        self.remote_fin && self.unread == 0
    }
}

/// A blocked body stays with the caller. Discarded bodies are released immediately.
#[derive(Debug)]
pub enum Ingress {
    Queued,
    Discarded,
    Blocked(Payload),
}
#[derive(Debug)]
pub struct Read {
    pub data: Payload,
    pub update: Option<Update>,
    pub resumed: bool,
}

pub struct Session {
    owner: CarrierId,
    role: Role,
    version: Version,
    phase: Phase,
    limits: SessionLimits,
    ids: Ids,
    sequence: u64,
    streams: BTreeMap<StreamId, Stream>,
    ready: VecDeque<StreamKey>,
    bucket: Bucket,
    chunks: usize,
}
impl Session {
    pub fn ordinary(
        owner: CarrierId,
        role: Role,
        version: Version,
        limits: SessionLimits,
    ) -> Result<Self, Error> {
        Ok(Self {
            owner,
            role,
            version,
            phase: Phase::Active,
            limits,
            ids: Ids::new(role),
            sequence: 0,
            streams: BTreeMap::new(),
            ready: VecDeque::new(),
            bucket: Bucket::new(limits.receive)?,
            chunks: 0,
        })
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn len(&self) -> usize {
        self.streams.len()
    }
    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }
    pub fn buffered(&self) -> u32 {
        self.bucket.used()
    }
    pub fn stream(&self, k: StreamKey) -> Option<&Stream> {
        self.streams.get(&k.id).filter(|s| s.key == k)
    }
    fn get_mut(&mut self, k: StreamKey) -> Result<&mut Stream, StateError> {
        self.streams
            .get_mut(&k.id)
            .filter(|s| s.key == k)
            .ok_or(StateError::Unknown)
    }
    fn admit(&self) -> Result<(), StateError> {
        if self.phase != Phase::Active {
            return Err(StateError::Inactive);
        }
        if self.len() >= self.limits.stream_count() {
            return Err(StateError::Capacity);
        }
        Ok(())
    }
    /// Register locally before the caller can submit a SYN.
    pub fn open(&mut self) -> Result<StreamKey, StateError> {
        if self.role != Role::Server {
            return Err(StateError::WrongRole);
        }
        self.admit()?;
        let id = self.ids.allocate()?;
        self.insert(id)
    }
    /// Duplicate live SYN is a no-op, even when the map is at capacity.
    /// Unexpected reverse opens are surfaced to the future sentinel owner.
    pub fn accept(&mut self, id: StreamId) -> Result<Option<StreamKey>, StateError> {
        if self.streams.contains_key(&id) {
            return Ok(None);
        }
        if self.role != Role::Client {
            return Err(StateError::WrongRole);
        }
        self.admit()?;
        self.insert(id).map(Some)
    }
    fn insert(&mut self, id: StreamId) -> Result<StreamKey, StateError> {
        if self.streams.contains_key(&id) {
            return Err(StateError::Duplicate);
        }
        self.sequence = self.sequence.checked_add(1).ok_or(Error::Exhausted)?;
        let key = StreamKey {
            carrier: self.owner,
            id,
            serial: self.sequence,
        };
        let receiver =
            ReceiveWindow::ordinary(self.version, self.limits.stream, self.limits.receive)?;
        self.streams.insert(
            id,
            Stream {
                key,
                local_fin: false,
                remote_fin: false,
                ready: false,
                unread: 0,
                queue: VecDeque::new(),
                sender: SendWindow::new(self.version),
                receiver,
            },
        );
        Ok(key)
    }
    pub fn push(&mut self, id: StreamId, data: Payload) -> Result<Ingress, StateError> {
        let len = u16::try_from(data.as_ref().len()).map_err(|_| StateError::Range)?;
        let Some(s) = self.streams.get_mut(&id) else {
            return Ok(Ingress::Discarded);
        };
        if s.remote_fin {
            return Ok(Ingress::Discarded);
        }
        if self.chunks >= self.limits.chunks.get() || self.bucket.remaining() <= 0 {
            return Ok(Ingress::Blocked(data));
        }
        self.bucket.admit(len)?;
        s.unread += u32::from(len);
        self.chunks += 1;
        s.queue.push_back(data);
        Ok(Ingress::Queued)
    }
    /// Return up to one chunk. None means no bytes ready. Inspect read_eof to distinguish EOF.
    pub fn read(&mut self, k: StreamKey, max: usize) -> Result<Option<Read>, StateError> {
        if max == 0 {
            return Err(StateError::Range);
        }
        let free = self.bucket.remaining();
        let s = self.get_mut(k)?;
        let Some(front) = s.queue.front() else {
            return Ok(None);
        };
        let len = front.as_ref().len();
        let n = len.min(max);
        let update = s.receiver.consume(n as u32, free)?;
        let data = if n < len {
            let part = front.slice(0..n).ok_or(StateError::Range)?;
            let tail = front.slice(n..len).ok_or(StateError::Range)?;
            s.queue[0] = tail;
            part
        } else {
            s.queue.pop_front().ok_or(StateError::Range)?
        };
        s.unread -= n as u32;
        // Avoid retaining the high-water queue of a burst on every idle stream.
        if s.queue.is_empty() && s.queue.capacity() > 8 {
            s.queue = VecDeque::new();
        }
        let completed = s.local_fin && s.read_eof();
        let blocked_before = free <= 0 || self.chunks == self.limits.chunks.get();
        let released_chunk = n == len;
        if released_chunk {
            self.chunks -= 1
        }
        self.bucket.release(n as u32)?;
        let resumed =
            blocked_before && self.bucket.remaining() > 0 && self.chunks < self.limits.chunks.get();
        if completed {
            self.retire(k)?
        }
        let update = if matches!(self.phase, Phase::Closed | Phase::Interrupted) {
            None
        } else {
            update
        };
        Ok(Some(Read {
            data,
            update,
            resumed,
        }))
    }
    pub fn write_limit(&self, k: StreamKey) -> Result<u16, StateError> {
        let s = self.stream(k).ok_or(StateError::Unknown)?;
        if s.local_fin {
            return Err(StateError::WriteClosed);
        }
        Ok(s.sender.available()?.min(u32::from(self.limits.frame)) as u16)
    }
    pub fn wrote(&mut self, k: StreamKey, n: u16) -> Result<(), StateError> {
        if n > self.write_limit(k)? {
            return Err(StateError::Range);
        }
        self.get_mut(k)?.sender.commit(n)?;
        Ok(())
    }
    pub fn update(&mut self, id: StreamId, u: Update) -> Result<bool, StateError> {
        if self.version == Version::V1 {
            return Err(Error::UpdateOnV1.into());
        }
        match self.streams.get_mut(&id) {
            None => Ok(false),
            Some(s) => Ok(s.sender.update(u)?),
        }
    }
    /// Coalesce duplicate readiness. Requeue a still-ready stream only after its turn.
    pub fn schedule(&mut self, k: StreamKey) -> Result<bool, StateError> {
        let s = self.get_mut(k)?;
        if s.local_fin {
            return Err(StateError::WriteClosed);
        }
        if s.ready {
            return Ok(false);
        }
        s.ready = true;
        self.ready.push_back(k);
        Ok(true)
    }
    pub fn next_ready(&mut self) -> Option<StreamKey> {
        let k = self.ready.pop_front()?;
        self.streams.get_mut(&k.id)?.ready = false;
        Some(k)
    }
    /// Record a committed local FIN. The other direction remains readable.
    pub fn finish_write(&mut self, k: StreamKey) -> Result<bool, StateError> {
        let s = self.get_mut(k)?;
        if s.local_fin {
            return Ok(false);
        }
        s.local_fin = true;
        s.ready = false;
        let done = s.read_eof();
        self.ready.retain(|v| *v != k);
        if done {
            self.retire(k)?
        }
        Ok(true)
    }
    pub fn peer_fin(&mut self, id: StreamId) -> Result<bool, StateError> {
        let Some(s) = self.streams.get_mut(&id) else {
            return Ok(false);
        };
        if s.remote_fin {
            return Ok(false);
        }
        s.remote_fin = true;
        let k = s.key;
        if s.local_fin && s.unread == 0 {
            self.retire(k)?
        }
        Ok(true)
    }
    /// Forced local retirement. Return all unread session credit exactly once.
    pub fn retire(&mut self, k: StreamKey) -> Result<(), StateError> {
        self.get_mut(k)?;
        let s = self.streams.remove(&k.id).ok_or(StateError::Unknown)?;
        self.ready.retain(|v| *v != k);
        self.chunks -= s.queue.len();
        self.bucket.release(s.unread)?;
        self.close_if_empty();
        Ok(())
    }
    fn close_if_empty(&mut self) {
        if self.is_empty() && self.phase != Phase::Active {
            self.phase = Phase::Closed
        }
    }
    pub fn drain(&mut self) {
        if self.phase == Phase::Active {
            self.phase = Phase::Draining
        }
        self.close_if_empty()
    }
    /// Retain only peer-finished tails. The carrier owner sets the grace deadline
    /// and calls abort when the deadline expires. Never replay a partial response.
    pub fn interrupt(&mut self) -> Result<usize, StateError> {
        if self.phase == Phase::Closed {
            return Ok(0);
        }
        self.phase = Phase::Interrupted;
        self.ready.clear();
        let mut lost = 0;
        let mut returned = 0;
        self.streams.retain(|_, s| {
            s.local_fin = true;
            s.ready = false;
            if s.remote_fin && s.unread > 0 {
                return true;
            }
            if !s.remote_fin {
                lost += 1
            }
            returned += s.unread;
            self.chunks -= s.queue.len();
            false
        });
        self.bucket.release(returned)?;
        self.close_if_empty();
        Ok(lost)
    }
    pub fn abort(&mut self) {
        self.streams.clear();
        self.ready.clear();
        self.chunks = 0;
        self.bucket
            .release(self.bucket.used())
            .expect("return exactly outstanding credit");
        self.phase = Phase::Closed;
    }
}
