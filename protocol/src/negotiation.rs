use crate::{Error, StreamId, Version};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Selection {
    pub version: Version,
    pub floor: Option<u32>,
}

/// Apply SelectWSMux to already extracted header values. An absent/empty offer
/// skips pool validation. Static auto prefers v1 even when v2 is offered first.
pub fn negotiate(
    pin: Option<Version>,
    offer: Option<&str>,
    pool: Option<&str>,
) -> Result<Selection, Error> {
    let preferred = pin.unwrap_or(Version::V1);
    let Some(raw) = offer.filter(|v| !v.is_empty()) else {
        return Ok(Selection {
            version: preferred,
            floor: None,
        });
    };
    let mut supported = [false; 3];
    for part in raw.split(',') {
        match part.trim() {
            "1" => supported[1] = true,
            "2" => supported[2] = true,
            _ => return Err(Error::Offer),
        }
    }
    let version = if supported[preferred as usize] {
        preferred
    } else if pin.is_none() && supported[2] {
        Version::V2
    } else {
        return Err(Error::NoCommonVersion);
    };
    let floor = pool
        .filter(|v| !v.is_empty())
        .map(|v| {
            v.parse::<u32>()
                .ok()
                .filter(|f| (1..=65536).contains(f))
                .ok_or(Error::Floor)
        })
        .transpose()?;
    Ok(Selection { version, floor })
}

/// Physical reverse-tunnel roles. The server is the smux opening client.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Role {
    Server,
    Client,
}
#[derive(Debug)]
pub struct Ids(u32);
impl Ids {
    pub fn new(role: Role) -> Self {
        Self(if role == Role::Server { 1 } else { 0 })
    }
    pub fn allocate(&mut self) -> Result<StreamId, Error> {
        self.0 = self.0.checked_add(2).ok_or(Error::Exhausted)?;
        Ok(StreamId(self.0))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exhaustion_is_permanent() {
        for last in [u32::MAX, u32::MAX - 1] {
            let mut ids = Ids(last - 2);
            assert_eq!(ids.allocate(), Ok(StreamId(last)));
            for _ in 0..2 {
                assert_eq!(ids.allocate(), Err(Error::Exhausted));
            }
        }
    }
}
