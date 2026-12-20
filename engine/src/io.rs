//! Incremental operations over caller-supplied I/O. No socket creation or transport policy.
use crate::{
    AsyncRead, AsyncWrite,
    buffer::{Payload, ReadBuffer},
};
use std::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// One cancellation-safe read. Zero indicates EOF since reservations are nonempty.
pub async fn read_once<R: AsyncRead + Unpin>(
    src: &mut R,
    buf: &mut ReadBuffer,
) -> io::Result<usize> {
    src.read(buf.writable()).await
}

/// Progress survives cancellation of a pending poll. Keep this value with one writer.
#[derive(Debug)]
pub struct PendingWrite {
    data: Payload,
    offset: usize,
}
impl PendingWrite {
    pub fn new(data: Payload) -> Self {
        Self { data, offset: 0 }
    }
    pub fn remaining(&self) -> usize {
        self.data.as_ref().len() - self.offset
    }
    pub fn committed(&self) -> usize {
        self.offset
    }
    /// Return zero only after completion. Never repeat the committed prefix.
    pub async fn advance<W: AsyncWrite + Unpin>(&mut self, dst: &mut W) -> io::Result<usize> {
        if self.remaining() == 0 {
            return Ok(0);
        }
        let n = dst.write(&self.data.as_ref()[self.offset..]).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        if n > self.remaining() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.offset += n;
        Ok(n)
    }
}
