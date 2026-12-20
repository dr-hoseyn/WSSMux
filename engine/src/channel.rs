//! A bounded FIFO for owned writes. Both limits must be acquired before publishing.
use crate::session::StreamKey;
use crate::{
    buffer::Payload,
    config::{Invalid, byte_limit, count},
};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

#[derive(Debug)]
pub struct Write {
    /// Validate against the live session on dequeue, before submitting any bytes.
    pub key: StreamKey,
    pub data: Payload,
}
impl Write {
    fn size(&self) -> usize {
        self.data.as_ref().len()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blocked {
    TooLarge,
    Full,
    Closed,
}
#[derive(Debug)]
pub struct Rejected(pub Blocked, pub Write);
struct Entry {
    write: Write,
    _bytes: OwnedSemaphorePermit,
}
#[derive(Clone)]
pub struct Writer {
    tx: mpsc::Sender<Entry>,
    gate: Arc<Semaphore>,
    limit: u32,
}
pub struct Reader {
    rx: mpsc::Receiver<Entry>,
    gate: Arc<Semaphore>,
}
pub fn channel(items: usize, bytes: usize) -> Result<(Writer, Reader), Invalid> {
    let items = count(items, Invalid::Entries)?.get();
    let limit = byte_limit(bytes)?;
    let (tx, rx) = mpsc::channel(items);
    let gate = Arc::new(Semaphore::new(bytes));
    Ok((
        Writer {
            tx,
            gate: gate.clone(),
            limit,
        },
        Reader { rx, gate },
    ))
}
impl Writer {
    pub fn queued_bytes(&self) -> usize {
        self.limit as usize - self.gate.available_permits()
    }
    pub fn queued_items(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }
    pub fn try_send(&self, w: Write) -> Result<(), Rejected> {
        if w.size() > self.limit as usize {
            return Err(Rejected(Blocked::TooLarge, w));
        }
        let slot = match self.tx.try_reserve() {
            Ok(slot) => slot,
            Err(mpsc::error::TrySendError::Full(_)) => return Err(Rejected(Blocked::Full, w)),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(Rejected(Blocked::Closed, w)),
        };
        let Ok(bytes) = self.gate.clone().try_acquire_many_owned(w.size() as u32) else {
            return Err(Rejected(
                if self.gate.is_closed() {
                    Blocked::Closed
                } else {
                    Blocked::Full
                },
                w,
            ));
        };
        slot.send(Entry {
            write: w,
            _bytes: bytes,
        });
        Ok(())
    }
    /// Waiting owns the write. Cancel by dropping the future to release all reservations.
    /// One FIFO slot is reserved before waiting for bytes. The consumer never needs this gate.
    pub async fn send(&self, w: Write) -> Result<(), Rejected> {
        if w.size() > self.limit as usize {
            return Err(Rejected(Blocked::TooLarge, w));
        }
        let Ok(slot) = self.tx.reserve().await else {
            return Err(Rejected(Blocked::Closed, w));
        };
        let Ok(bytes) = self.gate.clone().acquire_many_owned(w.size() as u32).await else {
            return Err(Rejected(Blocked::Closed, w));
        };
        slot.send(Entry {
            write: w,
            _bytes: bytes,
        });
        Ok(())
    }
}
impl Reader {
    /// Dequeue releases channel bytes. The allocation remains charged to the payload.
    pub async fn recv(&mut self) -> Option<Write> {
        self.rx.recv().await.map(|e| e.write)
    }
    pub fn close(&mut self) {
        self.rx.close();
        self.gate.close()
    }
}
impl Drop for Reader {
    fn drop(&mut self) {
        self.close()
    }
}
