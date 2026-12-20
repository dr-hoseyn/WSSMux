use super::*;
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{env, fs, net::SocketAddr};
use wssmux_transport::tls::{Client, Server, Versions};

pub fn value(name: &str, default: &str) -> String {
    env::var(format!("W7_{name}")).unwrap_or_else(|_| default.into())
}
fn required(name: &str) -> Result<String> {
    let s = value(name, "");
    if s.trim().is_empty() {
        return Err(format!("missing W7_{name}").into());
    }
    Ok(s)
}
fn number(name: &str, default: usize, max: usize) -> Result<usize> {
    let v = value(name, &default.to_string()).parse::<usize>()?;
    if v > max {
        return Err(format!("W7_{name} too large").into());
    }
    Ok(v)
}
fn certs(name: &str) -> Result<Vec<CertificateDer<'static>>> {
    let b = fs::read(required(name)?)?;
    if b.starts_with(b"-----") {
        Ok(CertificateDer::pem_slice_iter(&b).collect::<std::result::Result<_, _>>()?)
    } else {
        Ok(vec![CertificateDer::from(b)])
    }
}
pub enum Security {
    Listen(Server),
    Dial(Client),
}
pub struct Config {
    pub hub: SocketAddr,
    pub role: String,
    pub name: String,
    pub token: String,
    pub security: Security,
    pub hubs: Vec<SocketAddr>,
    pub opts: ws::Options,
    pub maps: Vec<(SocketAddr, String)>,
    pub allowed: Option<Vec<String>>,
    pub frame: u16,
    pub receive: u32,
    pub stream: u32,
    pub dial: u64,
    pub max: usize,
    pub sessions: usize,
    pub per: usize,
    pub floor: usize,
    pub half: Duration,
    pub proxy: bool,
    pub workers: usize,
}
impl Config {
    pub fn parse() -> Result<Self> {
        let role = env::args()
            .nth(1)
            .ok_or("usage: wssmux server|client|probe")?;
        if !matches!(role.as_str(), "server" | "client" | "probe") {
            return Err("invalid role".into());
        }
        let server = role == "server";
        let hub: SocketAddr = required("HUB")?.parse()?;
        let hubs = addresses(hub, &value("BACKUPS", ""))?;
        if server && hubs.len() != 1 {
            return Err("W7_BACKUPS is client-only".into());
        }
        let token = required("TOKEN")?;
        if token.len() > 4096 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid token".into());
        }
        let version = match value("VERSION", "auto").as_str() {
            "1" => Some(Version::V1),
            "2" => Some(Version::V2),
            "auto" => None,
            _ => return Err("bad mux version".into()),
        };
        let tls = match value("TLS", "both").as_str() {
            "12" => Versions::V12,
            "13" => Versions::V13,
            "both" => Versions::Both,
            _ => return Err("bad TLS version".into()),
        };
        let security = if server {
            let b = fs::read(required("KEY")?)?;
            let key = if b.starts_with(b"-----") {
                PrivateKeyDer::from_pem_slice(&b)?
            } else {
                PrivateKeyDer::try_from(b)?
            };
            Security::Listen(Server::new(certs("CERT")?, key, tls, false)?)
        } else {
            let mut store = RootCertStore::empty();
            for ca in certs("CA")? {
                store.add(ca)?
            }
            Security::Dial(Client::new(store, tls, false)?)
        };
        let sessions = number("SESSIONS", 4, 1024)?;
        let floor = number("POOL", 1, sessions)?;
        let max = number("LIMIT", 4096, 65536)?;
        let per = number("PER", 4096, 65536)?;
        let workers = number("WORKERS", 2, 128)?;
        if floor == 0 || max == 0 || per == 0 || workers == 0 {
            return Err("limits must be positive".into());
        }
        let mut maps = Vec::new();
        if server {
            for rule in required("MAP")?.split(';') {
                let (addr, target) = rule
                    .split_once('=')
                    .ok_or("mapping must be listener=target")?;
                if target.is_empty()
                    || target.len() > 65535
                    || maps.len() >= 256
                    || target.contains("://")
                {
                    return Err("invalid mapping".into());
                }
                maps.push((addr.parse()?, target.into()))
            }
        }
        let allowed = if role == "client" {
            Some(required("ALLOW")?.split(';').map(String::from).collect())
        } else {
            None
        };
        let opts = ws::Options {
            version,
            floor: Some(floor as u32),
            idle: true,
            admission: true,
            heartbeat_3s: true,
            data_heartbeat_4s: true,
            stream_reset: true,
            allow_raw: false,
            ..Default::default()
        };
        let dial = number("DIAL", 10, 86400)?;
        if dial == 0 {
            return Err("W7_DIAL must be positive".into());
        }
        Ok(Self {
            role,
            hub,
            name: value("NAME", &hub.ip().to_string()),
            token,
            security,
            hubs,
            opts,
            maps,
            allowed,
            frame: MuxConfig::frame_size(number("FRAME", 32768, 65536)? as u32, true)?,
            receive: number("RECV", 32 << 20, i32::MAX as usize)? as u32,
            stream: number("STREAM", 16 << 20, i32::MAX as usize)? as u32,
            dial: dial as u64,
            max,
            sessions,
            per,
            floor,
            half: Duration::from_secs(number("HALF", 0, 86400)? as u64),
            proxy: number("PROXY", 0, 1)? == 1,
            workers,
        })
    }
}

fn addresses(primary: SocketAddr, backups: &str) -> Result<Vec<SocketAddr>> {
    let mut hubs = vec![primary];
    if primary.port() == 0 {
        return Err("missing primary port".into());
    }
    if !backups.trim().is_empty() {
        for raw in backups.split(',').map(str::trim) {
            let addr = match raw.parse::<std::net::IpAddr>() {
                Ok(ip) => SocketAddr::new(ip, primary.port()),
                Err(_) => raw.parse::<SocketAddr>()?,
            };
            if addr.port() == 0 || addr.ip().is_unspecified() {
                return Err("invalid backup address".into());
            }
            if !hubs.contains(&addr) {
                hubs.push(addr);
            }
            if hubs.len() > 32 {
                return Err("too many backup addresses".into());
            }
        }
    }
    Ok(hubs)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backup_order_ports_and_validation() {
        let hub = "192.0.2.1:443".parse().unwrap();
        let peers = addresses(hub, "192.0.2.1, ::1, [::1]:444, ::1").unwrap();
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[0], hub);
        assert_eq!(peers[1].to_string(), "[::1]:443");
        assert_eq!(peers[2].to_string(), "[::1]:444");
        for bad in ["bad", "127.0.0.1:0", "0.0.0.0", "::1,"] {
            assert!(addresses(hub, bad).is_err());
        }
    }
}
