//! Payload storage. A range can outlive its owner but cannot shed its reservation.
use crate::config::{Invalid, byte_limit};
use bytes::{Bytes, BytesMut};
use std::{ops::Range, sync::Arc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReserveError {
    InvalidSize,
    Pressure,
}

#[derive(Debug, Clone)]
pub struct Budget {
    capacity: u32,
    gate: Arc<Semaphore>,
}
impl Budget {
    pub fn new(bytes: usize) -> Result<Self, Invalid> {
        Ok(Self {
            capacity: byte_limit(bytes)?,
            gate: Arc::new(Semaphore::new(bytes)),
        })
    }
    pub fn capacity(&self) -> usize {
        self.capacity as usize
    }
    pub fn used(&self) -> usize {
        self.capacity() - self.gate.available_permits()
    }
    fn size(&self, n: usize) -> Result<u32, ReserveError> {
        if n == 0 || n > self.capacity() {
            return Err(ReserveError::InvalidSize);
        }
        Ok(n as u32)
    }
    pub fn try_buffer(&self, n: usize) -> Result<ReadBuffer, ReserveError> {
        let size = self.size(n)?;
        let lease = self
            .gate
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| ReserveError::Pressure)?;
        Ok(ReadBuffer::new(n, lease))
    }
    /// No storage is allocated before admission. Dropping this future cancels a wait.
    pub async fn buffer(&self, n: usize) -> Result<ReadBuffer, ReserveError> {
        let size = self.size(n)?;
        let lease = self
            .gate
            .clone()
            .acquire_many_owned(size)
            .await
            .map_err(|_| ReserveError::Pressure)?;
        Ok(ReadBuffer::new(n, lease))
    }
}
pub struct ReadBuffer {
    data: BytesMut,
    lease: OwnedSemaphorePermit,
}
impl std::fmt::Debug for ReadBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadBuffer")
            .field("capacity", &self.data.len())
            .finish()
    }
}
impl ReadBuffer {
    fn new(n: usize, lease: OwnedSemaphorePermit) -> Self {
        Self {
            data: BytesMut::zeroed(n),
            lease,
        }
    }
    pub fn writable(&mut self) -> &mut [u8] {
        &mut self.data
    }
    /// The full scratch reservation stays charged, including unused tail space.
    pub fn freeze(mut self, len: usize) -> Result<Payload, ReserveError> {
        if len == 0 || len > self.data.len() {
            return Err(ReserveError::InvalidSize);
        }
        self.data.truncate(len);
        let inner = Backing {
            data: self.data.freeze(),
            lease: self.lease,
        };
        Ok(Payload {
            inner: Arc::new(inner),
            range: 0..len,
        })
    }
}
struct Backing {
    data: Bytes,
    lease: OwnedSemaphorePermit,
}
#[derive(Clone)]
pub struct Payload {
    inner: Arc<Backing>,
    range: Range<usize>,
}
impl std::fmt::Debug for Payload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Payload")
            .field("len", &self.range.len())
            .field("charged", &self.charged())
            .finish()
    }
}
impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.inner.data[self.range.clone()]
    }
}
impl Payload {
    pub fn charged(&self) -> usize {
        self.inner.lease.num_permits()
    }
    pub fn slice(&self, range: Range<usize>) -> Option<Self> {
        if range.is_empty() || range.end > self.range.len() {
            return None;
        }
        let base = self.range.start;
        Some(Self {
            inner: self.inner.clone(),
            range: base + range.start..base + range.end,
        })
    }
    /// Only unique ownership can reclaim mutable scratch space.
    pub fn try_reuse(self) -> Result<ReadBuffer, Self> {
        let Self { inner, range } = self;
        let Backing { data, lease } = Arc::try_unwrap(inner).map_err(|inner| Self {
            inner,
            range: range.clone(),
        })?;
        match data.try_into_mut() {
            Ok(mut data) => {
                data.resize(lease.num_permits(), 0);
                data.fill(0);
                Ok(ReadBuffer { data, lease })
            }
            Err(data) => Err(Self {
                inner: Arc::new(Backing { data, lease }),
                range,
            }),
        }
    }
}
