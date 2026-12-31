#![forbid(unsafe_code)]
//! Streaming WebSocket over the established transport. No detached tasks.
pub mod frame;
mod upgrade;
use frame::{Header, Sequence, xor};
pub use frame::{Kind, close_code};
use ring::rand::{SecureRandom, SystemRandom};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
};
pub use upgrade::*;
use wssmux_transport::{Rx, STEP, Scope, Tx};

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub fn fuzz_frame(data: &[u8]) {
    for masked in [false, true] {
        let mut input = data;
        let mut sequence = Sequence::default();
        while let Ok(Some((header, size))) = Header::parse(input, masked) {
            let mut encoded = [0; 14];
            assert_eq!(header.encode(&mut encoded).unwrap(), size);
            assert_eq!(encoded[..size], input[..size]);
            assert!(matches!(
                Header::parse(&input[..size - 1], masked),
                Ok(None)
            ));
            let Ok(kind) = sequence.start(header, Limits::DATA) else {
                break;
            };
            input = &input[size..];
            if header.len > input.len() as u64 {
                break;
            }
            let (body, rest) = input.split_at(header.len as usize);
            let mut body = body.to_vec();
            if let Some(key) = header.mask {
                xor(&mut body, key, 0);
            }
            if sequence.body(kind, &body, header.fin).is_err() {
                break;
            }
            input = rest;
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Handshake,
    Authentication,
    Capacity,
    Unavailable,
    Admission,
    Protocol(u16),
    Closed,
    Truncated,
    Entropy,
    InvalidBuffer,
}
impl From<io::Error> for Error {
    fn from(v: io::Error) -> Self {
        Self::Io(v)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WebSocket {self:?}")
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Self::Io(e) = self {
            Some(e)
        } else {
            None
        }
    }
}
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    frame: u64,
    message: u64,
}
impl Limits {
    pub const DATA: Self = Self {
        frame: i64::MAX as u64,
        message: i64::MAX as u64,
    };
    pub const CONTROL: Self = Self {
        frame: 1024,
        message: 1024,
    };
    pub fn new(frame: u64, message: u64) -> Result<Self> {
        if frame == 0 || message == 0 || frame > Self::DATA.frame || message > Self::DATA.message {
            return Err(Error::InvalidBuffer);
        }
        Ok(Self { frame, message })
    }
    fn buffer_size(self) -> usize {
        // Allow a maximum control-channel message plus its masked header.
        if self.frame <= Self::CONTROL.frame {
            (Self::CONTROL.frame as usize + 14).next_power_of_two()
        } else {
            STEP
        }
    }
}
/// One application chunk. Control payloads are complete. A zero length is a real empty frame.
#[derive(Clone, Copy, Debug)]
pub struct Chunk {
    pub kind: Kind,
    pub len: usize,
    pub frame_end: bool,
    pub message_end: bool,
}

/// Own any bytes read in the same transport operation as the end of the HTTP header.
pub struct Input {
    rx: Rx,
    buf: Box<[u8]>,
    lo: usize,
    hi: usize,
}
impl Input {
    fn new(rx: Rx, tail: &[u8], limits: Limits) -> Self {
        // The upgrade may have read several complete frames in one go.
        let mut buf = vec![0; limits.buffer_size().max(tail.len())].into_boxed_slice();
        buf[..tail.len()].copy_from_slice(tail);
        Self {
            rx,
            buf,
            lo: 0,
            hi: tail.len(),
        }
    }
    // Raw carriers read straight into the caller buffer after the HTTP tail.
    fn raw(rx: Rx, tail: &[u8]) -> Self {
        Self {
            rx,
            buf: Box::from(tail),
            lo: 0,
            hi: tail.len(),
        }
    }

    fn pending(&self) -> &[u8] {
        &self.buf[self.lo..self.hi]
    }
    fn take_pending(&mut self, limit: usize) -> &[u8] {
        let start = self.lo;
        self.lo += limit.min(self.hi - start);
        &self.buf[start..self.lo]
    }
    async fn more(&mut self, ctx: &mut Scope) -> Result<()> {
        if self.lo > 0 {
            self.buf.copy_within(self.lo..self.hi, 0);
            self.hi -= self.lo;
            self.lo = 0
        }
        let n = self.rx.read(&mut self.buf[self.hi..], ctx).await?;
        if n == 0 {
            return Err(Error::Truncated);
        }
        self.hi += n;
        Ok(())
    }
    pub async fn read(&mut self, out: &mut [u8], ctx: &mut Scope) -> Result<usize> {
        if out.is_empty() {
            return Err(Error::InvalidBuffer);
        }
        if self.lo == self.hi {
            return Ok(self.rx.read(out, ctx).await?);
        }
        let pending = self.take_pending(out.len());
        out[..pending.len()].copy_from_slice(pending);
        Ok(pending.len())
    }
}
const SENT: u8 = 1;
const RECEIVED: u8 = 2;
const FAILED: u8 = 4;
struct Inflight {
    header: Header,
    kind: Kind,
    offset: u64,
}
pub struct Reader {
    probe_push: bool,
    input: Input,
    server: bool,
    limits: Limits,
    seq: Sequence,
    active: Option<Inflight>,
    flags: Arc<AtomicU8>,
    terminal: bool,
}
impl Reader {
    /// Supply at least 125 bytes so every legal control fits. A pending read
    /// leaves partial header, mask offset and fragmented text state in this owner.
    pub async fn receive(&mut self, out: &mut [u8], ctx: &mut Scope) -> Result<Chunk> {
        if out.len() < 125 {
            return Err(Error::InvalidBuffer);
        }
        if self.terminal || self.flags.load(Ordering::Acquire) & (RECEIVED | FAILED) != 0 {
            return Err(Error::Closed);
        }
        let result = self.step(out, ctx).await;
        match &result {
            Err(Error::Io(e))
                if matches!(
                    e.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
                ) => {}
            Err(_) => {
                self.terminal = true;
                self.flags.fetch_or(FAILED, Ordering::Release);
            }
            _ => (),
        }
        result
    }
    async fn step(&mut self, out: &mut [u8], ctx: &mut Scope) -> Result<Chunk> {
        if self.active.is_none() {
            let (h, size) = loop {
                if let Some(h) = Header::parse(self.input.pending(), self.server)? {
                    break h;
                }
                self.input.more(ctx).await?
            };
            self.input.lo += size;
            let kind = self.seq.start(h, self.limits)?;
            self.active = Some(Inflight {
                header: h,
                kind,
                offset: 0,
            });
        }
        let state = self.active.as_mut().ok_or(Error::Closed)?;
        let h = state.header;
        let kind = state.kind;
        let want = (h.len - state.offset).min(out.len() as u64) as usize;
        if kind.control() {
            while self.input.pending().len() < want {
                self.input.more(ctx).await?
            }
        }
        let n = if want == 0 {
            0
        } else if !self.input.pending().is_empty() {
            // A header read often brings in payload too. Unmask it as
            // we copy, without modifying bytes belonging to later frames.
            let src = self.input.take_pending(want);
            let dst = &mut out[..src.len()];
            if let Some(key) = h.mask {
                frame::copy_masked(dst, src, key, state.offset);
            } else {
                dst.copy_from_slice(src);
            }
            src.len()
        } else {
            let n = self.input.rx.read(&mut out[..want], ctx).await?;
            if n == 0 {
                return Err(Error::Truncated);
            }
            if let Some(key) = h.mask {
                xor(&mut out[..n], key, state.offset);
            }
            n
        };
        state.offset += n as u64;
        let frame_end = state.offset == h.len;
        let message_end = frame_end && h.fin;
        self.seq.body(kind, &out[..n], message_end)?;
        if frame_end {
            self.active = None
        }
        if kind == Kind::Close {
            self.flags.fetch_or(RECEIVED, Ordering::Release);
        }
        Ok(Chunk {
            kind,
            len: n,
            frame_end,
            message_end,
        })
    }
}

// Even a masked frame with a 256-byte payload fits in this buffer.
const SMALL_FRAME: usize = 270;
const PACKED_FRAME: usize = 128 * 1024;

pub struct Writer {
    tx: Tx,
    client: bool,
    seq: Sequence,
    limits: Limits,
    flags: Arc<AtomicU8>,
    scratch: Box<[u8]>,
    scratch_limit: usize,
    busy: bool,
    random: SystemRandom,
}
async fn all(tx: &mut Tx, data: &[u8], ctx: &mut Scope) -> Result<()> {
    frame_all(tx, STEP, data, ctx).await
}
async fn frame_all(tx: &mut Tx, quantum: usize, mut data: &[u8], ctx: &mut Scope) -> Result<()> {
    while !data.is_empty() {
        let n = tx
            .write_frame(&data[..data.len().min(quantum)], ctx)
            .await?;
        data = &data[n..]
    }
    Ok(())
}
impl Writer {
    /// Gather a server header into the first plaintext block without a
    /// separate short TLS write. No change to frame boundaries or masking.
    pub fn pack_prefix(&mut self) {
        // Idle carriers only send small control messages. Defer allocation
        // until a validated frame actually needs the larger write buffer.
        self.scratch_limit = PACKED_FRAME;
    }
    /// Release large packing storage after an externally observed quiet
    /// period. A partial frame still owns its scratch until the socket closes.
    pub fn trim_idle_scratch(&mut self) {
        if !self.busy && self.scratch.len() > STEP {
            self.scratch = vec![0; STEP].into_boxed_slice();
        }
    }

    /// Gather a replay header and both ring slices into one TLS write buffer.
    /// No source bytes are modified, even on cancellation or partial writes.
    pub async fn send_parts(&mut self, parts: [&[u8]; 3], ctx: &mut Scope) -> Result<()> {
        let len = parts
            .iter()
            .try_fold(0usize, |n, p| n.checked_add(p.len()))
            .ok_or(Error::Protocol(1009))?;
        // Unmasked plaintext replay can borrow both halves of a wrapped ring.
        // Clients still mask into scratch and TLS still packs before encryption.
        if !self.client && self.tx.is_plain() && len >= 4096 {
            if self.busy || self.flags.load(Ordering::Acquire) != 0 {
                return Err(Error::Closed);
            }
            if len > 65536 {
                return Err(Error::Protocol(1009));
            }
            let h = Header {
                kind: Kind::Binary,
                fin: true,
                len: len as u64,
                mask: None,
            };
            let mut header = [0; 14];
            let size = h.encode(&mut header)?;
            let mut seq = self.seq;
            let actual = seq.start(h, self.limits)?;
            seq.body(actual, &[], true)?;
            let mut slices =
                [&header[..size], parts[0], parts[1], parts[2]].map(std::io::IoSlice::new);
            self.busy = true;
            self.tx.write_plain_slices(&mut slices, ctx).await?;
            self.seq = seq;
            self.busy = false;
            return Ok(());
        }
        self.send_binary_parts(len, parts, ctx).await
    }

    /// Gather a complete binary frame directly into the write buffer.
    /// The caller's byte count is checked before any bytes reach the wire.
    pub async fn send_binary_parts<'a>(
        &mut self,
        len: usize,
        parts: impl IntoIterator<Item = &'a [u8]>,
        ctx: &mut Scope,
    ) -> Result<()> {
        if self.busy || self.flags.load(Ordering::Acquire) != 0 {
            return Err(Error::Closed);
        }
        if len > 65536 {
            return Err(Error::Protocol(1009));
        }
        let mask = if self.client {
            let mut k = [0; 4];
            self.random.fill(&mut k).map_err(|_| Error::Entropy)?;
            Some(k)
        } else {
            None
        };
        let h = Header {
            kind: Kind::Binary,
            fin: true,
            len: len as u64,
            mask,
        };
        let mut header = [0; 14];
        let size = h.encode(&mut header)?;
        let mut seq = self.seq;
        let actual = seq.start(h, self.limits)?;
        let total = size + len;
        if total > self.scratch.len() {
            let cap = total.next_power_of_two().max(self.limits.buffer_size());
            self.scratch = vec![0; cap].into_boxed_slice();
        }
        self.scratch[..size].copy_from_slice(&header[..size]);
        let mut pos = size;
        // Binary messages have no incremental UTF-8 or close-code checks.
        seq.body(actual, &[], true)?;
        for part in parts {
            if part.len() > total - pos {
                return Err(Error::InvalidBuffer);
            }
            let dst = &mut self.scratch[pos..pos + part.len()];
            if let Some(key) = mask {
                frame::copy_masked(dst, part, key, (pos - size) as u64);
            } else {
                dst.copy_from_slice(part);
            }
            pos += part.len();
        }
        if pos != total {
            return Err(Error::InvalidBuffer);
        }
        self.busy = true;
        frame_all(&mut self.tx, PACKED_FRAME, &self.scratch[..total], ctx).await?;
        self.tx.flush(ctx).await?;
        self.seq = seq;
        self.busy = false;
        Ok(())
    }

    /// Each send is a frame transaction. If a partially polled send is dropped,
    /// discard the connection. Starting a new frame here could corrupt the wire.
    pub async fn send(
        &mut self,
        kind: Kind,
        fin: bool,
        data: &[u8],
        ctx: &mut Scope,
    ) -> Result<()> {
        let flags = self.flags.load(Ordering::Acquire);
        if self.busy || flags & SENT != 0 || (flags != 0 && kind != Kind::Close) {
            return Err(Error::Closed);
        }
        let mask = if self.client {
            let mut k = [0; 4];
            self.random.fill(&mut k).map_err(|_| Error::Entropy)?;
            Some(k)
        } else {
            None
        };
        let h = Header {
            kind,
            fin,
            len: data.len() as u64,
            mask,
        };
        let mut header = [0; 14];
        let size = h.encode(&mut header)?;
        let mut seq = self.seq;
        let actual = seq.start(h, self.limits)?;
        seq.body(actual, data, fin)?;
        if self.scratch.len() < self.scratch_limit && data.len() > self.scratch.len() - size {
            // Grow to the next fitting tier instead of allocating the full
            // packed buffer for one medium-sized frame.
            let total = data.len().min(self.scratch_limit - size) + size;
            let capacity = total.next_power_of_two().max(self.limits.buffer_size());
            self.scratch = vec![0; capacity].into_boxed_slice();
        }
        self.busy = true;
        if kind == Kind::Close {
            self.flags.fetch_or(SENT, Ordering::Release);
        }
        if mask.is_none() && data.len() > 256 && self.scratch.len() >= STEP {
            let n = data.len().min(self.scratch.len() - size);
            self.scratch[..size].copy_from_slice(&header[..size]);
            self.scratch[size..size + n].copy_from_slice(&data[..n]);
            frame_all(
                &mut self.tx,
                self.scratch.len().max(STEP),
                &self.scratch[..size + n],
                ctx,
            )
            .await?;
            frame_all(&mut self.tx, self.scratch.len().max(STEP), &data[n..], ctx).await?;
        } else if mask.is_some() || data.len() <= self.scratch.len() - size {
            self.scratch[..size].copy_from_slice(&header[..size]);
            let mut pos = 0;
            let mut prefix = size;
            loop {
                let n = (self.scratch.len() - prefix).min(data.len() - pos);
                let dst = &mut self.scratch[prefix..prefix + n];
                let src = &data[pos..pos + n];
                if let Some(key) = mask {
                    frame::copy_masked(dst, src, key, pos as u64);
                } else {
                    dst.copy_from_slice(src);
                }
                frame_all(
                    &mut self.tx,
                    self.scratch.len().max(STEP),
                    &self.scratch[..prefix + n],
                    ctx,
                )
                .await?;
                pos += n;
                if pos == data.len() {
                    break;
                }
                prefix = 0;
            }
        } else {
            frame_all(
                &mut self.tx,
                self.scratch.len().max(STEP),
                &header[..size],
                ctx,
            )
            .await?;
            frame_all(&mut self.tx, self.scratch.len().max(STEP), data, ctx).await?;
        }
        self.tx.flush(ctx).await?;
        self.seq = seq;
        self.busy = false;
        Ok(())
    }
    pub async fn close(&mut self, code: u16, reason: &str, ctx: &mut Scope) -> Result<()> {
        if reason.len() > 123 {
            return Err(Error::Protocol(1002));
        }
        let mut body = [0; 125];
        body[..2].copy_from_slice(&code.to_be_bytes());
        body[2..2 + reason.len()].copy_from_slice(reason.as_bytes());
        self.send(Kind::Close, true, &body[..2 + reason.len()], ctx)
            .await
    }
    /// Service a control event from the corresponding split reader.
    pub async fn respond(&mut self, kind: Kind, payload: &[u8], ctx: &mut Scope) -> Result<()> {
        if self.flags.load(Ordering::Acquire) & SENT == 0 {
            match kind {
                Kind::Ping => self.send(Kind::Pong, true, payload, ctx).await?,
                Kind::Close => {
                    close_code(payload)?;
                    self.send(Kind::Close, true, &payload[..payload.len().min(2)], ctx)
                        .await?
                }
                _ => (),
            }
        }
        if kind == Kind::Close {
            self.tx.finish(ctx).await?
        }
        Ok(())
    }
}

/// The combined interface handles control replies. Split owners service controls
/// explicitly at frame boundaries, with no hidden queues.
pub struct Socket {
    pub rejoin_offset: Option<u64>,
    pub congestion: Option<Box<str>>,
    pub reader: Reader,
    pub writer: Writer,
}
impl Socket {
    fn open(rx: Rx, tail: &[u8], tx: Tx, server: bool, limits: Limits) -> Self {
        let flags = Arc::new(AtomicU8::new(0));
        Self {
            congestion: None,
            rejoin_offset: None,
            reader: Reader {
                probe_push: false,
                input: Input::new(rx, tail, limits),
                server,
                limits,
                flags: flags.clone(),
                terminal: false,
                active: None,
                seq: Sequence::default(),
            },
            writer: Writer {
                tx,
                client: !server,
                limits,
                flags,
                seq: Sequence::default(),
                scratch: vec![0; SMALL_FRAME].into_boxed_slice(),
                scratch_limit: if server { SMALL_FRAME } else { STEP },
                busy: false,
                random: SystemRandom::new(),
            },
        }
    }
    pub fn split(self) -> (Reader, Writer) {
        (self.reader, self.writer)
    }
    pub async fn next(&mut self, out: &mut [u8], ctx: &mut Scope) -> Result<Chunk> {
        match self.reader.receive(out, ctx).await {
            Ok(c) => {
                if c.kind.control() {
                    self.writer.respond(c.kind, &out[..c.len], ctx).await?
                }
                Ok(c)
            }
            Err(Error::Protocol(code)) => {
                let _ = self.writer.close(code, "", ctx).await;
                Err(Error::Protocol(code))
            }
            Err(e) => Err(e),
        }
    }
    /// The WSSMux byte path skips empty messages and control events. A close
    /// returns zero. Text, malformed data and truncation are terminal.
    pub async fn binary(&mut self, out: &mut [u8], ctx: &mut Scope) -> Result<usize> {
        loop {
            let c = self.next(out, ctx).await?;
            match c.kind {
                Kind::Binary if c.len != 0 => return Ok(c.len),
                Kind::Close => return Ok(0),
                Kind::Text => {
                    self.reader.terminal = true;
                    let _ = self.writer.close(1003, "", ctx).await;
                    return Err(Error::Protocol(1003));
                }
                _ => (),
            }
        }
    }
    pub async fn shutdown(&mut self, code: u16, ctx: &mut Scope) -> Result<()> {
        if self.writer.flags.load(Ordering::Acquire) & SENT == 0 {
            self.writer.close(code, "", ctx).await?
        }
        let mut buf = [0; 1024];
        while self.reader.flags.load(Ordering::Acquire) & RECEIVED == 0 {
            self.next(&mut buf, ctx).await?;
        }
        self.writer.tx.finish(ctx).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
