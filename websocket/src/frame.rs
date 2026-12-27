use crate::{Error, Limits, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Continuation = 0,
    Text = 1,
    Binary = 2,
    Close = 8,
    Ping = 9,
    Pong = 10,
}
impl Kind {
    pub fn control(self) -> bool {
        self as u8 >= 8
    }
}
fn protocol() -> Error {
    Error::Protocol(1002)
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub kind: Kind,
    pub fin: bool,
    pub len: u64,
    pub mask: Option<[u8; 4]>,
}
impl Header {
    /// Returns None only for a valid incomplete prefix.
    pub fn parse(b: &[u8], masked: bool) -> Result<Option<(Self, usize)>> {
        let Some(&first) = b.first() else {
            return Ok(None);
        };
        if first & 112 != 0 {
            return Err(protocol());
        }
        let kind = match first & 15 {
            0 => Kind::Continuation,
            1 => Kind::Text,
            2 => Kind::Binary,
            8 => Kind::Close,
            9 => Kind::Ping,
            10 => Kind::Pong,
            _ => return Err(protocol()),
        };
        let fin = first & 128 != 0;
        if kind.control() && !fin {
            return Err(protocol());
        }
        if b.len() < 2 {
            return Ok(None);
        }
        if (b[1] & 128 != 0) != masked {
            return Err(protocol());
        }
        let short = b[1] & 127;
        if kind.control() && (short > 125 || (short == 1 && kind == Kind::Close)) {
            return Err(protocol());
        }
        let (len, n) = match short {
            126 => {
                if b.len() < 4 {
                    return Ok(None);
                }
                let len = u16::from_be_bytes([b[2], b[3]]) as u64;
                if len < 126 {
                    return Err(protocol());
                }
                (len, 4)
            }
            127 => {
                if b.len() > 2 && b[2] >= 128 {
                    return Err(protocol());
                }
                if b.len() < 10 {
                    return Ok(None);
                }
                let len = u64::from_be_bytes(b[2..10].try_into().map_err(|_| protocol())?);
                if len < 65536 {
                    return Err(protocol());
                }
                (len, 10)
            }
            _ => (short as u64, 2),
        };
        let mask = if masked {
            if b.len() < n + 4 {
                return Ok(None);
            }
            Some(b[n..n + 4].try_into().map_err(|_| protocol())?)
        } else {
            None
        };
        Ok(Some((
            Self {
                kind,
                fin,
                len,
                mask,
            },
            n + if masked { 4 } else { 0 },
        )))
    }
    pub fn encode(self, out: &mut [u8; 14]) -> Result<usize> {
        if self.len > i64::MAX as u64
            || self.kind.control()
                && (!self.fin || self.len > 125 || (self.len == 1 && self.kind == Kind::Close))
        {
            return Err(protocol());
        }
        out[0] = self.kind as u8 | if self.fin { 128 } else { 0 };
        let n = match self.len {
            0..=125 => {
                out[1] = self.len as u8;
                2
            }
            126..=65535 => {
                out[1] = 126;
                out[2..4].copy_from_slice(&(self.len as u16).to_be_bytes());
                4
            }
            _ => {
                out[1] = 127;
                out[2..10].copy_from_slice(&self.len.to_be_bytes());
                10
            }
        };
        if let Some(key) = self.mask {
            out[1] |= 128;
            out[n..n + 4].copy_from_slice(&key);
            Ok(n + 4)
        } else {
            Ok(n)
        }
    }
}

// A byte rotation of the little-endian word preserves wire order on
// either host endianness, including when a read splits a mask cycle.
fn mask_at(key: [u8; 4], offset: u64) -> [u8; 4] {
    u32::from_le_bytes(key)
        .rotate_right((offset % 4) as u32 * 8)
        .to_le_bytes()
}

/// Carry the mask offset across arbitrary transport reads within one frame.
pub fn xor(data: &mut [u8], key: [u8; 4], offset: u64) {
    let key = mask_at(key, offset);
    let word = u32::from_ne_bytes(key);
    let (groups, tail) = data.as_chunks_mut::<4>();
    for chunk in groups {
        *chunk = (u32::from_ne_bytes(*chunk) ^ word).to_ne_bytes();
    }
    for (v, k) in tail.iter_mut().zip(key) {
        *v ^= k
    }
}

// Apply or remove the client mask while copying buffered bytes.
pub(crate) fn copy_masked(dst: &mut [u8], src: &[u8], key: [u8; 4], offset: u64) {
    debug_assert_eq!(dst.len(), src.len());
    let key = mask_at(key, offset);
    let word = u32::from_ne_bytes(key);
    let (out, tail) = dst.as_chunks_mut::<4>();
    let (input, rest) = src.as_chunks::<4>();
    for (out, input) in out.iter_mut().zip(input) {
        *out = (u32::from_ne_bytes(*input) ^ word).to_ne_bytes();
    }
    for ((v, b), k) in tail.iter_mut().zip(rest).zip(key) {
        *v = b ^ k;
    }
}

pub fn close_code(data: &[u8]) -> Result<Option<u16>> {
    if data.is_empty() {
        return Ok(None);
    }
    if data.len() < 2 || data.len() > 125 {
        return Err(protocol());
    }
    let code = u16::from_be_bytes([data[0], data[1]]);
    if !matches!(code,1000..=1003|1007..=1013|3000..=4999) {
        return Err(protocol());
    }
    std::str::from_utf8(&data[2..]).map_err(|_| Error::Protocol(1007))?;
    Ok(Some(code))
}

#[derive(Default, Clone, Copy)]
struct Utf8 {
    buf: [u8; 4],
    n: usize,
}
impl Utf8 {
    fn push(&mut self, mut data: &[u8], end: bool) -> Result<()> {
        let invalid = Error::Protocol(1007);
        while self.n > 0 && !data.is_empty() {
            self.buf[self.n] = data[0];
            self.n += 1;
            data = &data[1..];
            match std::str::from_utf8(&self.buf[..self.n]) {
                Ok(_) => self.n = 0,
                Err(e) if e.error_len().is_none() && self.n < 4 => (),
                Err(_) => return Err(invalid),
            }
        }
        if let Err(e) = std::str::from_utf8(data) {
            if e.error_len().is_some() {
                return Err(invalid);
            }
            let tail = &data[e.valid_up_to()..];
            self.n = tail.len();
            self.buf[..tail.len()].copy_from_slice(tail);
        }
        if end && self.n != 0 {
            return Err(invalid);
        }
        Ok(())
    }
}
#[derive(Default, Clone, Copy)]
pub(crate) struct Sequence {
    active: Option<Kind>,
    len: u64,
    utf: Utf8,
}
impl Sequence {
    pub fn start(&mut self, h: Header, limits: Limits) -> Result<Kind> {
        if h.kind.control() {
            return Ok(h.kind);
        }
        let kind = match (self.active, h.kind) {
            (Some(k), Kind::Continuation) => k,
            (None, k @ (Kind::Text | Kind::Binary)) => k,
            _ => return Err(protocol()),
        };
        if h.len > limits.frame {
            return Err(Error::Protocol(1009));
        }
        self.len = self
            .len
            .checked_add(h.len)
            .filter(|v| *v <= limits.message)
            .ok_or(Error::Protocol(1009))?;
        self.active = Some(kind);
        Ok(kind)
    }
    pub fn body(&mut self, kind: Kind, b: &[u8], end: bool) -> Result<()> {
        if kind == Kind::Close {
            close_code(b)?;
        }
        if kind == Kind::Text {
            self.utf.push(b, end)?
        }
        if end && !kind.control() {
            *self = Self::default()
        }
        Ok(())
    }
}
