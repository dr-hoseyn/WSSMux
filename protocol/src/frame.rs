use core::fmt;

pub const HEADER_LEN: usize = 8;
pub const MAX_BODY: usize = u16::MAX as usize;

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Version {
    V1 = 1,
    V2 = 2,
}
impl TryFrom<u8> for Version {
    type Error = Error;
    fn try_from(v: u8) -> Result<Self, Error> {
        match v {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            _ => Err(Error::Version),
        }
    }
}

/// The parser deliberately accepts all 32-bit inbound IDs, including zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(pub u32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    /// Exact additional bytes required at this boundary. EOF here means truncation.
    Need(usize),
    Version,
    Command(u8),
    Length,
    UpdateOnV1,
    Offer,
    NoCommonVersion,
    Floor,
    ConsumedAhead,
    Credit,
    Limits,
    Exhausted,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WSSMux {self:?}")
    }
}
impl core::error::Error for Error {}

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Syn = 0,
    Fin = 1,
    Push = 2,
    Nop = 3,
    Update = 4,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Update {
    pub consumed: u32,
    pub window: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    version: Version,
    command: Command,
    id: StreamId,
    len: u16,
}
fn enough(have: usize, want: usize) -> Result<(), Error> {
    if have < want {
        Err(Error::Need(want - have))
    } else {
        Ok(())
    }
}
impl Header {
    pub fn new(
        version: Version,
        command: Command,
        id: StreamId,
        len: usize,
    ) -> Result<Self, Error> {
        let len = u16::try_from(len).map_err(|_| Error::Length)?;
        match command {
            Command::Update if version == Version::V1 => Err(Error::UpdateOnV1),
            Command::Update if len != 8 => Err(Error::Length),
            Command::Syn | Command::Fin | Command::Nop if len != 0 => Err(Error::Length),
            _ => Ok(Self {
                version,
                command,
                id,
                len,
            }),
        }
    }
    /// Validate the complete header before attaching or reserving any body.
    pub fn parse(version: Version, input: &[u8]) -> Result<Self, Error> {
        enough(input.len(), HEADER_LEN)?;
        if input[0] != version as u8 {
            return Err(Error::Version);
        }
        let command = match input[1] {
            0 => Command::Syn,
            1 => Command::Fin,
            2 => Command::Push,
            3 => Command::Nop,
            4 => Command::Update,
            n => return Err(Error::Command(n)),
        };
        let len = u16::from_le_bytes([input[2], input[3]]);
        let id = StreamId(u32::from_le_bytes([input[4], input[5], input[6], input[7]]));
        Self::new(version, command, id, len as usize)
    }
    pub fn encode(self) -> [u8; HEADER_LEN] {
        let [lo, hi] = self.len.to_le_bytes();
        let [a, b, c, d] = self.id.0.to_le_bytes();
        [self.version as u8, self.command as u8, lo, hi, a, b, c, d]
    }
    pub fn id(self) -> StreamId {
        self.id
    }
    pub fn command(self) -> Command {
        self.command
    }
    pub fn body_len(self) -> usize {
        self.len as usize
    }
    pub fn version(self) -> Version {
        self.version
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Body<'a> {
    Syn,
    Fin,
    Push(&'a [u8]),
    Nop,
    Update(Update),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Frame<'a> {
    pub id: StreamId,
    pub body: Body<'a>,
}

impl<'a> Frame<'a> {
    /// Consume exactly one record, leaving subsequent frames untouched.
    pub fn parse(v: Version, src: &'a [u8]) -> Result<(Self, &'a [u8]), Error> {
        let h = Header::parse(v, src)?;
        enough(src.len(), HEADER_LEN + h.body_len())?;
        let (payload, rest) = src[HEADER_LEN..].split_at(h.body_len());
        let body = match h.command {
            Command::Syn => Body::Syn,
            Command::Fin => Body::Fin,
            Command::Nop => Body::Nop,
            Command::Push => Body::Push(payload),
            Command::Update => Body::Update(Update {
                consumed: u32::from_le_bytes(payload[..4].try_into().map_err(|_| Error::Length)?),
                window: u32::from_le_bytes(payload[4..].try_into().map_err(|_| Error::Length)?),
            }),
        };
        Ok((Self { id: h.id, body }, rest))
    }
    pub fn header(self, v: Version) -> Result<Header, Error> {
        let (op, len) = match self.body {
            Body::Syn => (Command::Syn, 0),
            Body::Fin => (Command::Fin, 0),
            Body::Push(p) => (Command::Push, p.len()),
            Body::Nop => (Command::Nop, 0),
            Body::Update(_) => (Command::Update, 8),
        };
        Header::new(v, op, self.id, len)
    }
    /// The destination is unchanged on any error.
    pub fn encode(self, v: Version, dst: &mut [u8]) -> Result<usize, Error> {
        let h = self.header(v)?;
        let len = HEADER_LEN + h.body_len();
        enough(dst.len(), len)?;
        dst[..HEADER_LEN].copy_from_slice(&h.encode());
        let payload = &mut dst[HEADER_LEN..len];
        match self.body {
            Body::Push(p) => payload.copy_from_slice(p),
            Body::Update(u) => {
                payload[..4].copy_from_slice(&u.consumed.to_le_bytes());
                payload[4..].copy_from_slice(&u.window.to_le_bytes());
            }
            _ => {}
        }
        Ok(len)
    }
}

/// Target bytes use network order and may span more than one PSH.
pub fn target_prefix(target: &[u8]) -> Result<[u8; 2], Error> {
    Ok(u16::try_from(target.len())
        .map_err(|_| Error::Length)?
        .to_be_bytes())
}
pub fn parse_target(input: &[u8]) -> Result<(&[u8], &[u8]), Error> {
    enough(input.len(), 2)?;
    let n = u16::from_be_bytes([input[0], input[1]]) as usize;
    enough(input.len(), n + 2)?;
    Ok(input[2..].split_at(n))
}
