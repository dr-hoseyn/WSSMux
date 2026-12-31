use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ring::{digest, hmac};
use std::borrow::Cow;
use std::fmt::Write as _;
use std::net::Ipv6Addr;
use wssmux_protocol::{Version, negotiate};
use wssmux_transport::{Tcp, tls::Tls};

pub const HTTP_LIMIT: usize = 65536;
const MUX: &str = "X-Backpack-Mux-";
const BAD: Error = Error::Handshake;
const GUID: &[u8] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Physical transport and optional pre-upgrade TLS channel binding.
pub struct Link {
    rx: Rx,
    tx: Tx,
    handshake: Handshake,
}

#[derive(Default)]
struct Handshake {
    secure: bool,
    wsmux: bool,
    probe_push: bool,
    challenge: Option<[u8; 32]>,
    binding: Option<[u8; 32]>,
}
impl Link {
    /// Opt in on both WSMux endpoints to send a negotiated probe payload
    /// immediately after the upgrade. Other routes and TLS are unchanged.
    pub fn with_probe_push(mut self) -> Self {
        self.handshake.probe_push = self.handshake.wsmux;
        self
    }

    /// Prepare a WSMux candidate without registering a channel. Only the
    /// serialized winner sends an authenticated upgrade on this link.
    pub async fn prepare_challenge(&mut self, host: &str, ctx: &mut Scope) -> Result<()> {
        if !self.handshake.wsmux || !host_ok(host) {
            return Err(BAD);
        }
        if self.handshake.challenge.is_none() {
            ws_challenge(self, Some(&request_host(host)), ctx).await?;
        }
        Ok(())
    }

    pub fn plain(socket: Tcp) -> Self {
        let (rx, tx) = socket.split();
        Self {
            rx,
            tx,
            handshake: Handshake::default(),
        }
    }
    /// Explicit unencrypted WSMux. Never selected by TLS negotiation or fallback.
    pub fn wsmux(socket: Tcp) -> Self {
        Self {
            handshake: Handshake {
                wsmux: true,
                ..Default::default()
            },
            ..Self::plain(socket)
        }
    }
    /// Set bound for the mutual exporter proof profile. Unbound verified TLS uses bearer authentication.
    pub fn secure(socket: Tls, bound: bool) -> Result<Self> {
        let binding = if bound {
            Some(socket.export(None).map_err(|_| Error::Authentication)?)
        } else {
            None
        };
        let (rx, tx) = socket.split();
        Ok(Self {
            rx,
            tx,
            handshake: Handshake {
                secure: true,
                binding,
                ..Default::default()
            },
        })
    }
}

impl Handshake {
    fn extensions(&self) -> bool {
        self.secure || self.wsmux
    }

    // Bind the exact resume offer to this challenge, including on rejoin.
    fn auth_key(&self, key: &str, path: &str, offer: Option<&str>) -> Result<Option<[u8; 32]>> {
        if !self.wsmux {
            return Ok(self.binding);
        }
        let nonce = self.challenge.ok_or(Error::Authentication)?;
        let mut hash = digest::Context::new(&digest::SHA256);
        hash.update(b"WSMux challenge v1\0");
        hash.update(&nonce);
        hash.update(key.as_bytes());
        hash.update(path.as_bytes());
        if let Some(value) = offer {
            hash.update(b"\0resume\0");
            hash.update(value.as_bytes());
        }
        Ok(Some(
            hash.finish().as_ref().try_into().expect("SHA256 length"),
        ))
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Route {
    Data,
    Control,
    Probe,
}
const CAPACITY_HEADER: &str = "X-WSSMux-Capacity";

/// Upper bounds scoped to one authenticated control generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capacity {
    pub sessions: usize,
    pub users: usize,
}

impl Capacity {
    fn agree(self, value: &str) -> Result<Self> {
        let (sessions, users) = value.split_once('/').ok_or(BAD)?;
        let sessions = sessions.parse::<usize>().map_err(|_| BAD)?;
        let users = users.parse::<usize>().map_err(|_| BAD)?;
        if !(1..=1024).contains(&sessions) || !(1..=65536).contains(&users) {
            return Err(BAD);
        }
        Ok(Self {
            sessions: self.sessions.min(sessions),
            users: self.users.min(users),
        })
    }

    fn append(self, head: &mut String) {
        write!(
            head,
            "{CAPACITY_HEADER}: {}/{}\r\n",
            self.sessions, self.users
        )
        .unwrap();
    }
}

const CONTROL_MAPS: &str = "X-WSSMux-Control-Maps";
const CONTROL_RESUME: &str = "X-WSSMux-Control-Resume";
const RESUME: &str = "X-WSSMux-Resume";

/// Random server-issued capability scoped to one live logical carrier.
/// Never include the capability in diagnostic output or a URL.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ticket([u8; 24]);
impl std::fmt::Debug for Ticket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Ticket(..)")
    }
}
impl Ticket {
    fn parse(value: &str) -> Result<Self> {
        let value = value
            .strip_prefix("1.")
            .filter(|v| v.len() == 32)
            .ok_or(BAD)?;
        let bytes = STANDARD.decode(value).map_err(|_| BAD)?;
        Ok(Self(bytes.try_into().map_err(|_| BAD)?))
    }
    fn issue() -> Result<Self> {
        let mut id = [0; 24];
        SystemRandom::new()
            .fill(&mut id)
            .map_err(|_| Error::Entropy)?;
        Ok(Self(id))
    }
}

#[derive(Clone, Copy)]
pub struct Options {
    /// Local only. Never advertised to the peer.
    pub carrier_congestion: wssmux_transport::CarrierCongestion,
    /// Optional local limit for unsent TCP bytes on data carriers.
    pub carrier_lowat: Option<u32>,
    pub version: Option<Version>,
    pub floor: Option<u32>,
    pub capacity: Option<Capacity>,
    pub idle: bool,
    pub admission: bool,
    /// A secure control server promises heartbeats at most three seconds apart.
    pub heartbeat_3s: bool,
    /// Both framed WSS peers send a smux keepalive every four seconds.
    pub data_heartbeat_4s: bool,
    /// An empty smux PUSH signals abnormal stream termination.
    pub stream_reset: bool,
    pub stripe: bool,
    pub stripe_upload: bool,
    pub probe_payload: bool,
    pub resume: bool,
    pub control_resume: bool,
    pub control_maps: bool,
    pub rejoin: Option<Ticket>,
    /// Optional client receive position for a TLS data rejoin.
    pub rejoin_offset: Option<u64>,
    pub allow_raw: bool,
    pub limits: Limits,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            carrier_congestion: Default::default(),
            carrier_lowat: None,
            version: None,
            floor: None,
            capacity: None,
            idle: false,
            admission: false,
            heartbeat_3s: false,
            control_maps: false,
            data_heartbeat_4s: false,
            stream_reset: false,
            stripe: false,
            stripe_upload: false,
            probe_payload: false,
            resume: false,
            control_resume: false,
            rejoin: None,
            rejoin_offset: None,
            allow_raw: false,
            limits: Limits::DATA,
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Negotiated {
    pub route: Route,
    pub version: Version,
    pub floor: Option<u32>,
    pub capacity: Option<Capacity>,
    pub idle: bool,
    pub admission: bool,
    /// A secure control server promises heartbeats at most three seconds apart.
    pub heartbeat_3s: bool,
    pub control_maps: bool,
    /// Both framed WSS peers send a smux keepalive every four seconds.
    pub data_heartbeat_4s: bool,
    /// An empty smux PUSH signals abnormal stream termination.
    pub stream_reset: bool,
    pub stripe: bool,
    pub stripe_upload: bool,
    pub probe_payload: bool,
    pub ticket: Option<Ticket>,
    pub rejoining: bool,
    pub rejoin_offset: Option<u64>,
}
pub enum Carrier {
    Framed(Box<Socket>),
    Raw(Input, Tx),
}
pub struct Upgraded {
    pub info: Negotiated,
    pub carrier: Carrier,
}
impl Upgraded {
    /// True only when both peers selected the immediate probe response.
    pub fn probe_push(&self) -> bool {
        matches!(&self.carrier, Carrier::Framed(s) if s.reader.probe_push)
    }

    pub fn framed(self) -> Result<Socket> {
        match self.carrier {
            Carrier::Framed(c) => Ok(*c),
            _ => Err(BAD),
        }
    }
}

fn route(path: &str) -> Result<Route> {
    if path.len() > 8192 || !visible(path) || path.contains('#') {
        return Err(BAD);
    }
    match path.split('?').next() {
        Some("/channel") => Ok(Route::Control),
        Some("/probe") => Ok(Route::Probe),
        Some(p) if p.starts_with("/tunnel") => Ok(Route::Data),
        _ => Err(BAD),
    }
}
fn visible(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|v| v.is_ascii_graphic())
}
fn host_ok(host: &str) -> bool {
    host.len() <= 1024
        && visible(host)
        && host
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b".-:[]_".contains(&v))
}
fn request_host(host: &str) -> Cow<'_, str> {
    if host.parse::<Ipv6Addr>().is_ok() {
        Cow::Owned(format!("[{host}]"))
    } else {
        Cow::Borrowed(host)
    }
}
fn accept_key(key: &str) -> String {
    // SHA-1 is required solely for the public RFC 6455 handshake transform.
    let mut sha = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    sha.update(key.as_bytes());
    sha.update(GUID);
    STANDARD.encode(sha.finish())
}
fn valid_key(key: &str) -> bool {
    let mut raw = [0u8; 16];
    key.len() == 24 && STANDARD.decode_slice(key, &mut raw) == Ok(16)
}
fn proof(token: &str, key: &[u8; 32], server: bool) -> String {
    let mut h = hmac::Context::with_key(&hmac::Key::new(hmac::HMAC_SHA256, token.as_bytes()));
    if server {
        h.update(b"server")
    }
    h.update(key);
    let mut s = String::with_capacity(64);
    for b in h.sign().as_ref() {
        write!(&mut s, "{b:02x}").expect("String formatting")
    }
    s
}
fn authenticate(expected: &str, got: &str) -> Result<()> {
    let key = hmac::Key::new(hmac::HMAC_SHA256, expected.as_bytes());
    let tag = hmac::sign(&key, expected.as_bytes());
    hmac::verify(&key, got.as_bytes(), tag.as_ref()).map_err(|_| Error::Authentication)
}
fn token_ok(token: &str) -> Result<()> {
    if token.len() > 8192 || !visible(token) {
        return Err(Error::Authentication);
    }
    Ok(())
}
const OFFSET: &str = "X-WSSMux-Rejoin-Offset";

fn parse_offset(text: &str) -> Result<u64> {
    let n = text.parse::<u64>().map_err(|_| BAD)?;
    if n.to_string() != text {
        return Err(BAD);
    }
    Ok(n)
}

#[test]
fn rejoin_offset_is_canonical() {
    assert_eq!(parse_offset("0").unwrap(), 0);
    assert_eq!(parse_offset(&u64::MAX.to_string()).unwrap(), u64::MAX);
    for value in ["", "+1", "00", "-1", "18446744073709551616"] {
        assert!(parse_offset(value).is_err());
    }
}

type Fields<'a> = &'a [httparse::Header<'a>];
fn field<'a>(headers: Fields<'a>, name: &str) -> Result<Option<&'a str>> {
    let mut v = None;
    for h in headers.iter().filter(|h| h.name.eq_ignore_ascii_case(name)) {
        if v.is_some() {
            return Err(BAD);
        }
        v = Some(std::str::from_utf8(h.value).map_err(|_| BAD)?);
    }
    Ok(v)
}
fn list(headers: Fields<'_>, name: &str, want: &str, case_sensitive: bool) -> Result<bool> {
    let mut yes = false;
    for h in headers.iter().filter(|h| h.name.eq_ignore_ascii_case(name)) {
        for part in std::str::from_utf8(h.value).map_err(|_| BAD)?.split(',') {
            let v = part.trim_matches([' ', '\t']);
            if v.is_empty()
                || !v
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            {
                return Err(BAD);
            }
            yes |= if case_sensitive {
                v == want
            } else {
                v.eq_ignore_ascii_case(want)
            };
        }
    }
    Ok(yes)
}
fn common(headers: Fields<'_>) -> Result<()> {
    if !list(headers, "Connection", "upgrade", false)?
        || !list(headers, "Upgrade", "websocket", false)?
        || field(headers, "Transfer-Encoding")?.is_some()
        || !matches!(field(headers, "Content-Length")?, None | Some("0"))
    {
        return Err(BAD);
    }
    Ok(())
}
fn lines(data: &[u8]) -> Result<()> {
    for (i, b) in data.iter().enumerate() {
        if (*b == b'\n' && (i == 0 || data[i - 1] != b'\r'))
            || (*b == b'\r' && data.get(i + 1) != Some(&b'\n'))
        {
            return Err(BAD);
        }
    }
    Ok(())
}
async fn head(rx: &mut Rx, ctx: &mut Scope) -> Result<(Vec<u8>, usize)> {
    let mut data = vec![0; 4096];
    let mut used = 0usize;
    loop {
        if used == HTTP_LIMIT {
            return Err(BAD);
        }
        if used == data.len() {
            data.resize((used * 2).min(HTTP_LIMIT), 0)
        }
        let n = rx.read(&mut data[used..], ctx).await?;
        if n == 0 {
            return Err(Error::Truncated);
        }
        let from = used.saturating_sub(3);
        used += n;
        if let Some(i) = data[from..used].windows(4).position(|w| w == b"\r\n\r\n") {
            let end = from + i + 4;
            lines(&data[..end])?;
            data.truncate(used);
            return Ok((data, end));
        }
    }
}
async fn send_head(tx: &mut Tx, data: &str, ctx: &mut Scope) -> Result<()> {
    if data.len() > HTTP_LIMIT {
        return Err(BAD);
    }
    all(tx, data.as_bytes(), ctx).await?;
    tx.flush(ctx).await?;
    Ok(())
}
// WSMux runs a single HTTP challenge on the same connection before the
// upgrade. A new connection gets a new nonce. Do not retry with a bearer.
async fn ws_challenge(link: &mut Link, host: Option<&str>, ctx: &mut Scope) -> Result<()> {
    let mut nonce = [0u8; 32];
    let mut fields = [httparse::EMPTY_HEADER; 16];
    if let Some(host) = host {
        send_head(
            &mut link.tx,
            &format!("OPTIONS * HTTP/1.1\r\nHost: {host}\r\nX-WSMux-Challenge: 1\r\n\r\n"),
            ctx,
        )
        .await?;
        let (bytes, end) = head(&mut link.rx, ctx).await?;
        let mut res = httparse::Response::new(&mut fields);
        if end != bytes.len()
            || !res.parse(&bytes).map_err(|_| BAD)?.is_complete()
            || res.version != Some(1)
            || res.code != Some(204)
            || field(res.headers, "Transfer-Encoding")?.is_some()
            || field(res.headers, "Content-Length")?.is_some()
        {
            return Err(BAD);
        }
        let value = field(res.headers, "X-WSMux-Nonce")?.ok_or(BAD)?;
        if STANDARD.decode_slice(value, &mut nonce) != Ok(32) {
            return Err(BAD);
        }
    } else {
        let (bytes, end) = head(&mut link.rx, ctx).await?;
        let mut req = httparse::Request::new(&mut fields);
        if end != bytes.len()
            || !req.parse(&bytes).map_err(|_| BAD)?.is_complete()
            || req.version != Some(1)
            || req.method != Some("OPTIONS")
            || req.path != Some("*")
            || !host_ok(field(req.headers, "Host")?.ok_or(BAD)?)
            || field(req.headers, "X-WSMux-Challenge")? != Some("1")
            || field(req.headers, "Transfer-Encoding")?.is_some()
            || field(req.headers, "Content-Length")?.is_some()
        {
            return Err(BAD);
        }
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| Error::Entropy)?;
        send_head(
            &mut link.tx,
            &format!(
                "HTTP/1.1 204 No Content\r\nCache-Control: no-store\r\nX-WSMux-Nonce: {}\r\n\r\n",
                STANDARD.encode(nonce)
            ),
            ctx,
        )
        .await?;
    }
    link.handshake.challenge = Some(nonce);
    Ok(())
}

fn carrier(
    link: Link,
    tail: &[u8],
    server: bool,
    raw: bool,
    opts: Options,
    info: Negotiated,
) -> Result<Upgraded> {
    let (rx, tx) = (link.rx, link.tx);
    #[cfg(target_os = "linux")]
    let (rx, tx, congestion) = if info.route == Route::Data
        && !raw
        && (info.data_heartbeat_4s
            || opts.carrier_congestion != wssmux_transport::CarrierCongestion::Auto)
    {
        if let Some(limit) = opts.carrier_lowat {
            opts.carrier_congestion.tune_with_lowat(rx, tx, limit)?
        } else {
            opts.carrier_congestion.tune(rx, tx)?
        }
    } else {
        (rx, tx, None)
    };
    let limits = if info.route == Route::Control {
        Limits::CONTROL
    } else {
        opts.limits
    };
    let carrier = if raw {
        Carrier::Raw(Input::raw(rx, tail), tx)
    } else {
        let mut socket = Socket::open(rx, tail, tx, server, limits);
        socket.rejoin_offset = info.rejoin_offset;
        socket.reader.probe_push = link.handshake.probe_push && info.probe_payload;
        #[cfg(target_os = "linux")]
        let socket = Socket {
            congestion: congestion.map(String::into_boxed_str),
            ..socket
        };
        Carrier::Framed(Box::new(socket))
    };
    Ok(Upgraded { carrier, info })
}
enum ServerProof<'a> {
    Expected(&'a str),
    WsMux(&'a str, &'a [u8; 32]),
}

// Authenticate the server's ticket (or absence of one) as well as the offer.
fn ws_server_proof(token: &str, key: &[u8; 32], resume: Option<&str>) -> String {
    let Some(value) = resume else {
        return proof(token, key, true);
    };
    let mut hash = digest::Context::new(&digest::SHA256);
    hash.update(key);
    hash.update(b"\0reply\0");
    hash.update(value.as_bytes());
    proof(
        token,
        hash.finish().as_ref().try_into().expect("SHA256 length"),
        true,
    )
}

fn validate_response(
    data: &[u8],
    key: &str,
    path: Route,
    opts: Options,
    bound: Option<ServerProof<'_>>,
    extensions: bool,
) -> Result<(Negotiated, bool, bool)> {
    let mut buf = [httparse::EMPTY_HEADER; 128];
    let mut resp = httparse::Response::new(&mut buf);
    if !resp.parse(data).map_err(|_| BAD)?.is_complete() || resp.version != Some(1) {
        return Err(BAD);
    }
    let h = resp.headers;
    if resp.code == Some(503) && path == Route::Data {
        return Err(
            if field(h, "X-Backpack-Mux-Capacity")? == Some("exhausted") {
                Error::Capacity
            } else {
                Error::Unavailable
            },
        );
    }
    if resp.code != Some(101) {
        return Err(BAD);
    }
    common(h)?;
    if field(h, "Sec-WebSocket-Accept")? != Some(accept_key(key).as_str())
        || field(h, "Sec-WebSocket-Extensions")?.is_some()
    {
        return Err(BAD);
    }
    if let Some(ref expected) = bound {
        let computed;
        let expected = match expected {
            ServerProof::Expected(value) => *value,
            ServerProof::WsMux(token, key) => {
                computed = ws_server_proof(token, key, field(h, RESUME)?);
                &computed
            }
        };
        authenticate(
            expected,
            field(h, "X-Backpack-Proof")?.ok_or(Error::Authentication)?,
        )?
    }
    if path == Route::Probe && field(h, "X-Backpack-Probe")? != Some("1") {
        return Err(BAD);
    }
    let raw = match (path, field(h, "Sec-WebSocket-Protocol")?) {
        (Route::Data, Some("binary")) => false,
        (Route::Data, None) if opts.allow_raw => true,
        (Route::Control | Route::Probe, None) => false,
        _ => return Err(BAD),
    };
    let mut info = Negotiated {
        route: path,
        version: opts.version.unwrap_or(Version::V1),
        floor: None,
        capacity: None,
        idle: false,
        admission: false,
        heartbeat_3s: false,
        control_maps: false,
        data_heartbeat_4s: false,
        stream_reset: false,
        stripe: false,
        stripe_upload: false,
        probe_payload: false,
        ticket: None,
        rejoining: false,
        rejoin_offset: None,
    };
    info.probe_payload = path == Route::Probe
        && extensions
        && opts.probe_payload
        && field(h, "X-WSSMux-Probe-Bytes")? == Some("16384");
    if path == Route::Control
        && extensions
        && let Some(local) = opts.capacity
        && let Some(value) = field(h, CAPACITY_HEADER)?
    {
        info.capacity = Some(local.agree(value)?);
    }
    if path == Route::Control && extensions && opts.heartbeat_3s {
        info.heartbeat_3s = field(h, "X-Backpack-Control-Heartbeat")? == Some("3");
        if opts.control_resume && info.heartbeat_3s {
            info.ticket = field(h, CONTROL_RESUME)?.map(Ticket::parse).transpose()?;
            if let Some(expected) = opts.rejoin {
                if info.ticket != Some(expected) {
                    return Err(BAD);
                }
                info.rejoining = true;
            }
        }
    }
    info.control_maps = path == Route::Control
        && extensions
        && opts.control_maps
        && opts.rejoin.is_none()
        && field(h, CONTROL_MAPS)? == Some("1");
    if path == Route::Data {
        if let Some(s) = field(h, "X-Backpack-Mux-Version")?.filter(|s| !s.is_empty()) {
            let v = match s.parse::<u32>() {
                Ok(1) => Version::V1,
                Ok(2) => Version::V2,
                _ => return Err(BAD),
            };
            if opts.version.is_some_and(|p| p != v) {
                return Err(BAD);
            }
            info.version = v;
            info.data_heartbeat_4s = extensions
                && !raw
                && opts.data_heartbeat_4s
                && field(h, "X-Backpack-Mux-Heartbeat")? == Some("4");
            info.stream_reset = extensions
                && !raw
                && opts.stream_reset
                && field(h, "X-Backpack-Mux-Reset")? == Some("1");
            info.stripe = info.stream_reset
                && info.version == Version::V2
                && opts.stripe
                && field(h, "X-Backpack-Mux-Stripe")? == Some("1");
            info.stripe_upload = info.stripe
                && opts.stripe_upload
                && field(h, "X-Backpack-Mux-Stripe-Upload")? == Some("1");
            let floor = field(h, "X-Backpack-Mux-Pool")?;
            info.floor = opts.floor.filter(|n| Some(n.to_string().as_str()) == floor);
            info.idle = extensions
                && opts.idle
                && info.floor.is_some()
                && field(h, "X-Backpack-Mux-Idle")? == Some("1");
        }
        info.admission =
            extensions && opts.admission && field(h, "X-Backpack-Mux-Admission")? == Some("1");
        if let Some(value) = field(h, RESUME)? {
            if !(opts.resume && bound.is_some() && info.admission && info.data_heartbeat_4s) {
                return Err(BAD);
            }
            info.ticket = Some(Ticket::parse(value)?);
        }
        if let Some(ticket) = opts.rejoin {
            if info.ticket != Some(ticket) {
                return Err(Error::Admission);
            }
            info.rejoining = true;
        }
        if let Some(value) = field(h, OFFSET)? {
            let n = parse_offset(value)?;
            if !info.rejoining
                || !matches!(bound, Some(ServerProof::Expected(_)))
                || opts.rejoin_offset != Some(n)
            {
                return Err(BAD);
            }
            info.rejoin_offset = Some(n);
        }
        if raw && info.admission {
            return Err(Error::Admission);
        }
    }
    let push = info.probe_payload && field(h, "X-WSMux-Probe-Push")? == Some("1");
    Ok((info, raw, push))
}

/// The path is the final request target including any caller-selected tunnel suffix.
pub async fn connect(
    link: Link,
    host: &str,
    path: &str,
    token: &str,
    opts: Options,
    ctx: &mut Scope,
) -> Result<Upgraded> {
    connect_inner(link, host, path, token, opts, ctx, true).await
}
/// Explicit compatibility offer for a data peer without binary framing.
pub async fn connect_legacy(
    link: Link,
    host: &str,
    path: &str,
    token: &str,
    opts: Options,
    ctx: &mut Scope,
) -> Result<Upgraded> {
    if !opts.allow_raw || route(path)? != Route::Data {
        return Err(BAD);
    }
    connect_inner(
        link,
        host,
        path,
        token,
        Options {
            admission: false,
            ..opts
        },
        ctx,
        false,
    )
    .await
}
async fn connect_inner(
    mut link: Link,
    host: &str,
    path: &str,
    token: &str,
    opts: Options,
    ctx: &mut Scope,
    binary: bool,
) -> Result<Upgraded> {
    token_ok(token)?;
    if !host_ok(host) || opts.floor.is_some_and(|v| !(1..=65536).contains(&v)) {
        return Err(BAD);
    }
    let host = request_host(host);
    let purpose = route(path)?;
    if link.handshake.wsmux {
        if !binary {
            return Err(BAD);
        }
        if link.handshake.challenge.is_none() {
            ws_challenge(&mut link, Some(&host), ctx).await?;
        }
    }
    let mut nonce = [0u8; 16];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| Error::Entropy)?;
    let key = STANDARD.encode(nonce);
    let offer = (purpose == Route::Data
        && opts.resume
        && (link.handshake.binding.is_some() || link.handshake.wsmux)
        && binary
        && opts.admission
        && opts.data_heartbeat_4s)
        .then(|| {
            opts.rejoin.map_or_else(
                || "1".to_owned(),
                |ticket| format!("1.{}", STANDARD.encode(ticket.0)),
            )
        });
    if link.handshake.wsmux && opts.rejoin.is_some() && offer.is_none() {
        return Err(BAD);
    }
    let auth_key = link.handshake.auth_key(&key, path, offer.as_deref())?;
    let auth = auth_key.as_ref().map(|k| proof(token, k, false));
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: wssmux-rust\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\nAuthorization: Bearer {}\r\n",
        auth.as_deref().unwrap_or(token)
    );
    if purpose == Route::Control
        && link.handshake.extensions()
        && let Some(cap) = opts.capacity
    {
        cap.append(&mut req);
    }
    if purpose == Route::Probe && link.handshake.extensions() && opts.probe_payload {
        req.push_str("X-WSSMux-Probe-Bytes: 16384\r\n");
        if link.handshake.probe_push {
            req.push_str("X-WSMux-Probe-Push: 1\r\n");
        }
    }
    if purpose == Route::Control && link.handshake.extensions() && opts.heartbeat_3s {
        req.push_str("X-Backpack-Control-Heartbeat: 3\r\n");
        if opts.control_resume && link.handshake.binding.is_some() {
            if let Some(ticket) = opts.rejoin {
                write!(req, "{CONTROL_RESUME}: 1.{}\r\n", STANDARD.encode(ticket.0)).unwrap();
            } else {
                write!(req, "{CONTROL_RESUME}: 1\r\n").unwrap();
            }
        }
    }
    if purpose == Route::Control
        && link.handshake.extensions()
        && opts.control_maps
        && opts.rejoin.is_none()
    {
        write!(req, "{CONTROL_MAPS}: 1\r\n").unwrap();
    }
    if purpose == Route::Data {
        let versions = match opts.version {
            // Older servers ignore ordering and retain their original selection.
            None if opts.resume
                && (link.handshake.binding.is_some() || link.handshake.wsmux)
                && binary
                && opts.rejoin.is_none() =>
            {
                "2,1"
            }
            None => "1,2",
            Some(Version::V1) => "1",
            Some(Version::V2) => "2",
        };
        if binary {
            req.push_str("Sec-WebSocket-Protocol: binary\r\n")
        }
        write!(req, "{MUX}Versions: {versions}\r\n").unwrap();
        if let Some(n) = opts.floor {
            write!(req, "{MUX}Pool: {n}\r\n").unwrap()
        }
        if let Some(ref value) = offer {
            write!(req, "{RESUME}: {value}\r\n").unwrap();
        }
        if link.handshake.extensions() && binary && opts.stripe && opts.stream_reset {
            write!(req, "{MUX}Stripe: 1\r\n").unwrap();
            if opts.stripe_upload {
                write!(req, "{MUX}Stripe-Upload: 1\r\n").unwrap();
            }
        }
        if link.handshake.extensions() && binary && opts.stream_reset {
            write!(req, "{MUX}Reset: 1\r\n").unwrap()
        }
        if link.handshake.extensions() && binary && opts.data_heartbeat_4s {
            write!(req, "{MUX}Heartbeat: 4\r\n").unwrap()
        }
        if link.handshake.extensions() && opts.idle {
            write!(req, "{MUX}Idle: 1\r\n").unwrap()
        }
        if link.handshake.binding.is_some()
            && !link.handshake.wsmux
            && offer.is_some()
            && opts.rejoin.is_some()
            && let Some(n) = opts.rejoin_offset
        {
            write!(req, "{OFFSET}: {n}\r\n").unwrap();
        }
        if link.handshake.extensions() && opts.admission {
            write!(req, "{MUX}Admission: 1\r\n").unwrap()
        }
    }
    req.push_str("\r\n");
    send_head(&mut link.tx, &req, ctx).await?;
    let (data, end) = head(&mut link.rx, ctx).await?;
    let proof = link
        .handshake
        .binding
        .as_ref()
        .map(|k| proof(token, k, true));
    let mut response_opts = opts;
    response_opts.control_resume &= link.handshake.binding.is_some();
    if link.handshake.wsmux {
        response_opts.allow_raw = false;
    }
    let (info, raw, push) = validate_response(
        &data[..end],
        &key,
        purpose,
        response_opts,
        if link.handshake.wsmux {
            Some(ServerProof::WsMux(
                token,
                auth_key.as_ref().ok_or(Error::Authentication)?,
            ))
        } else {
            proof.as_deref().map(ServerProof::Expected)
        },
        link.handshake.extensions(),
    )?;
    link.handshake.probe_push &= push;
    let mut ws = carrier(link, &data[end..], false, raw, opts, info)?;
    if info.admission {
        let Carrier::Framed(socket) = &mut ws.carrier else {
            return Err(Error::Admission);
        };
        let mut got = false;
        let mut buf = [0; 125];
        loop {
            let part = match socket.reader.receive(&mut buf, ctx).await {
                Err(Error::Protocol(code)) => {
                    let _ = socket.writer.close(code, "", ctx).await;
                    return Err(Error::Protocol(code));
                }
                res => res?,
            };
            match part.kind {
                Kind::Ping | Kind::Pong => {
                    socket
                        .writer
                        .respond(part.kind, &buf[..part.len], ctx)
                        .await?;
                    continue;
                }
                Kind::Close => {
                    // The Go admission gate closes immediately after publishing the
                    // rejection. A lost acknowledgement must not erase the reason.
                    let code = close_code(&buf[..part.len])?;
                    let _ = socket
                        .writer
                        .respond(Kind::Close, &buf[..part.len], ctx)
                        .await;
                    return Err(if code == Some(4429) {
                        Error::Capacity
                    } else {
                        Error::Admission
                    });
                }
                Kind::Binary => {
                    if part.len > 0 {
                        if got || part.len != 1 || buf[0] != 1 {
                            return Err(Error::Admission);
                        }
                        got = true
                    }
                    if part.message_end {
                        if !got {
                            return Err(Error::Admission);
                        }
                        break;
                    }
                }
                _ => return Err(Error::Admission),
            }
        }
    }
    Ok(ws)
}

fn response(
    ctx: &Handshake,
    bytes: &[u8],
    token: &str,
    opts: Options,
) -> Result<(String, Negotiated, bool, bool)> {
    token_ok(token)?;
    let mut storage = [httparse::EMPTY_HEADER; 128];
    let mut req = httparse::Request::new(&mut storage);
    if !req.parse(bytes).map_err(|_| BAD)?.is_complete()
        || req.method != Some("GET")
        || req.version != Some(1)
    {
        return Err(BAD);
    }
    let h = req.headers;
    common(h)?;
    if !host_ok(field(h, "Host")?.ok_or(BAD)?) || field(h, "Sec-WebSocket-Version")? != Some("13") {
        return Err(BAD);
    }
    let path = route(req.path.ok_or(BAD)?)?;
    let key = field(h, "Sec-WebSocket-Key")?
        .filter(|k| valid_key(k))
        .ok_or(BAD)?;
    let auth = field(h, "Authorization")?.ok_or(Error::Authentication)?;
    let auth_key = ctx.auth_key(
        key,
        req.path.ok_or(BAD)?,
        if ctx.wsmux { field(h, RESUME)? } else { None },
    )?;
    let expected = auth_key.as_ref().map(|k| proof(token, k, false));
    authenticate(
        expected.as_deref().unwrap_or(token),
        auth.strip_prefix("Bearer ").unwrap_or(auth),
    )?;
    let mut res = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n",
        accept_key(key)
    );
    if let Some(k) = ctx.binding.as_ref() {
        write!(res, "X-Backpack-Proof: {}\r\n", proof(token, k, true)).unwrap()
    }
    let mut info = Negotiated {
        route: path,
        version: opts.version.unwrap_or(Version::V1),
        floor: None,
        capacity: None,
        idle: false,
        admission: false,
        heartbeat_3s: false,
        control_maps: false,
        data_heartbeat_4s: false,
        stream_reset: false,
        stripe: false,
        stripe_upload: false,
        probe_payload: false,
        ticket: None,
        rejoining: false,
        rejoin_offset: None,
    };
    let mut raw = false;
    let mut push = false;
    if path == Route::Probe {
        res.push_str("X-Backpack-Probe: 1\r\n");
        info.probe_payload = ctx.extensions()
            && opts.probe_payload
            && field(h, "X-WSSMux-Probe-Bytes")? == Some("16384");
        if info.probe_payload {
            res.push_str("X-WSSMux-Probe-Bytes: 16384\r\n");
            push = ctx.probe_push && field(h, "X-WSMux-Probe-Push")? == Some("1");
            if push {
                res.push_str("X-WSMux-Probe-Push: 1\r\n");
            }
        }
    }
    if path == Route::Control
        && ctx.extensions()
        && let Some(local) = opts.capacity
        && let Some(value) = field(h, CAPACITY_HEADER)?
    {
        let agreed = local.agree(value)?;
        agreed.append(&mut res);
        info.capacity = Some(agreed);
    }
    if path == Route::Control
        && ctx.extensions()
        && opts.heartbeat_3s
        && field(h, "X-Backpack-Control-Heartbeat")? == Some("3")
    {
        info.heartbeat_3s = true;
        res.push_str("X-Backpack-Control-Heartbeat: 3\r\n");
        if ctx.binding.is_some()
            && let Some(value) = field(h, CONTROL_RESUME)?
        {
            if value != "1" && !opts.control_resume {
                return Err(BAD);
            }
            if opts.control_resume {
                let ticket = if value == "1" {
                    Ticket::issue()?
                } else {
                    info.rejoining = true;
                    Ticket::parse(value)?
                };
                info.ticket = Some(ticket);
                write!(res, "{CONTROL_RESUME}: 1.{}\r\n", STANDARD.encode(ticket.0)).unwrap();
            }
        }
    }
    if path == Route::Control
        && ctx.extensions()
        && opts.control_maps
        && !info.rejoining
        && field(h, CONTROL_MAPS)? == Some("1")
    {
        info.control_maps = true;
        write!(res, "{CONTROL_MAPS}: 1\r\n").unwrap();
    }
    if path == Route::Data {
        let binary = list(h, "Sec-WebSocket-Protocol", "binary", true)?;
        if binary {
            res.push_str("Sec-WebSocket-Protocol: binary\r\n")
        } else if opts.allow_raw && !ctx.wsmux {
            raw = true
        } else {
            return Err(BAD);
        }
        let versions = field(h, "X-Backpack-Mux-Versions")?.filter(|s| !s.is_empty());
        // Mutual preference for per-stream credit on new, resumable data links.
        // Old clients advertise "1,2". A reconnect pins the established version.
        let prefer_credit = opts.resume
            && opts.admission
            && opts.data_heartbeat_4s
            && binary
            && (ctx.binding.is_some() || ctx.wsmux)
            && versions == Some("2,1")
            && field(h, RESUME)? == Some("1");
        let pin = opts.version.or(prefer_credit.then_some(Version::V2));
        let choice = negotiate(pin, versions, field(h, "X-Backpack-Mux-Pool")?).map_err(|_| BAD)?;
        info.version = choice.version;
        info.floor = choice.floor;
        if versions.is_some() {
            write!(res, "{MUX}Version: {}\r\n", choice.version as u8).unwrap();
            if let Some(n) = choice.floor {
                write!(res, "{MUX}Pool: {n}\r\n").unwrap()
            }
            info.idle = ctx.extensions()
                && opts.idle
                && choice.floor.is_some()
                && field(h, "X-Backpack-Mux-Idle")? == Some("1");
            info.admission = ctx.extensions()
                && opts.admission
                && binary
                && field(h, "X-Backpack-Mux-Admission")? == Some("1");
            info.data_heartbeat_4s = ctx.extensions()
                && binary
                && opts.data_heartbeat_4s
                && field(h, "X-Backpack-Mux-Heartbeat")? == Some("4");
            info.stream_reset = ctx.extensions()
                && binary
                && opts.stream_reset
                && field(h, "X-Backpack-Mux-Reset")? == Some("1");
            info.stripe = info.stream_reset
                && info.version == Version::V2
                && opts.stripe
                && field(h, "X-Backpack-Mux-Stripe")? == Some("1");
            info.stripe_upload = info.stripe
                && opts.stripe_upload
                && field(h, "X-Backpack-Mux-Stripe-Upload")? == Some("1");
            if opts.resume
                && (ctx.binding.is_some() || ctx.wsmux)
                && info.admission
                && info.data_heartbeat_4s
                && let Some(offer) = field(h, RESUME)?
            {
                let ticket = if offer == "1" {
                    Ticket::issue()?
                } else {
                    info.rejoining = true;
                    Ticket::parse(offer)?
                };
                info.ticket = Some(ticket);
                if info.rejoining
                    && ctx.binding.is_some()
                    && !ctx.wsmux
                    && let Some(value) = field(h, OFFSET)?
                {
                    let n = parse_offset(value)?;
                    info.rejoin_offset = Some(n);
                    write!(res, "{OFFSET}: {n}\r\n").unwrap();
                }
                write!(res, "{RESUME}: 1.{}\r\n", STANDARD.encode(ticket.0)).unwrap();
            }
            if info.stripe {
                write!(res, "{MUX}Stripe: 1\r\n").unwrap();
                if info.stripe_upload {
                    write!(res, "{MUX}Stripe-Upload: 1\r\n").unwrap();
                }
            }
            if info.stream_reset {
                write!(res, "{MUX}Reset: 1\r\n").unwrap()
            }
            if info.data_heartbeat_4s {
                write!(res, "{MUX}Heartbeat: 4\r\n").unwrap()
            }
            if info.idle {
                write!(res, "{MUX}Idle: 1\r\n").unwrap()
            }
            if info.admission {
                write!(res, "{MUX}Admission: 1\r\n").unwrap()
            }
        }
    }
    if ctx.wsmux {
        let reply = info
            .ticket
            .map(|ticket| format!("1.{}", STANDARD.encode(ticket.0)));
        let signed = ws_server_proof(
            token,
            auth_key.as_ref().ok_or(Error::Authentication)?,
            reply.as_deref(),
        );
        write!(res, "X-Backpack-Proof: {signed}\r\n").unwrap();
    }
    res.push_str("\r\n");
    Ok((res, info, raw, push))
}

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub fn fuzz_upgrade(data: &[u8]) {
    let data = &data[..data.len().min(HTTP_LIMIT)];
    let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
        return;
    };
    let head = &data[..end + 4];
    if lines(head).is_err() {
        return;
    }
    let opts = Options {
        admission: true,
        heartbeat_3s: true,
        data_heartbeat_4s: true,
        stream_reset: true,
        stripe: true,
        stripe_upload: true,
        resume: true,
        control_resume: true,
        ..Default::default()
    };
    let handshake = Handshake {
        secure: true,
        ..Default::default()
    };
    if head.len() == data.len()
        && let Ok((reply, info, raw, _)) = response(&handshake, head, "token", opts)
    {
        assert!(reply.starts_with("HTTP/1.1 101 "));
        assert!(reply.ends_with("\r\n\r\n"));
        assert!(!raw);
        assert!(!info.stripe_upload || info.stripe);
        assert!(!info.stripe || (info.stream_reset && info.version == Version::V2));
    }
    for route in [Route::Data, Route::Control, Route::Probe] {
        if let Ok((info, raw, _)) =
            validate_response(head, "dGhlIHNhbXBsZSBub25jZQ==", route, opts, None, true)
        {
            assert!(info.route == route);
            assert!(!raw);
            assert!(!info.stripe_upload || info.stripe);
        }
    }
}

/// A server-side upgrade cannot expose its payload carrier until resolved.
pub struct Pending(Upgraded);
impl Pending {
    pub fn info(&self) -> Negotiated {
        self.0.info
    }
}
pub async fn accept(link: Link, token: &str, opts: Options, ctx: &mut Scope) -> Result<Pending> {
    accept_if(link, token, opts, ctx, |_| true).await
}

/// Validate authentication before asking the service to reserve a live owner.
pub async fn accept_if(
    mut link: Link,
    token: &str,
    opts: Options,
    ctx: &mut Scope,
    mut permitted: impl FnMut(Negotiated) -> bool,
) -> Result<Pending> {
    if link.handshake.wsmux {
        ws_challenge(&mut link, None, ctx).await?;
    }
    let (data, end) = head(&mut link.rx, ctx).await?;
    let decision = if end != data.len() {
        Err(BAD)
    } else {
        response(&link.handshake, &data, token, opts)
    };
    let (res, info, raw, push) = match decision {
        Ok(v) => v,
        Err(e) => {
            let _ = send_head(
                &mut link.tx,
                "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                ctx,
            )
            .await;
            return Err(e);
        }
    };
    if !permitted(info) {
        send_head(
            &mut link.tx,
            "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            ctx,
        )
        .await?;
        return Err(Error::Admission);
    }
    send_head(&mut link.tx, &res, ctx).await?;
    link.handshake.probe_push = push;
    Ok(Pending(carrier(link, &[], true, raw, opts, info)?))
}
impl Pending {
    pub async fn admit(self, accepted: bool, ctx: &mut Scope) -> Result<Upgraded> {
        let mut x = self.0;
        if x.info.admission {
            let Carrier::Framed(ws) = &mut x.carrier else {
                return Err(Error::Admission);
            };
            if !accepted {
                ws.writer
                    .close(4429, "wssmux capacity unavailable", ctx)
                    .await?;
                return Err(Error::Capacity);
            }
            ws.writer.send(Kind::Binary, true, &[1], ctx).await?;
        } else if !accepted {
            return Err(Error::Unavailable);
        }
        Ok(x)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tickets_are_versioned_fixed_length_and_redacted() {
        let ticket = Ticket::issue().unwrap();
        let encoded = format!("1.{}", STANDARD.encode(ticket.0));
        assert_eq!(Ticket::parse(&encoded).unwrap(), ticket);
        assert_eq!(format!("{ticket:?}"), "Ticket(..)");
        assert!(Ticket::parse(&encoded[2..]).is_err());
        assert!(Ticket::parse(&encoded[..30]).is_err());
        assert!(Ticket::parse(&encoded.replacen("1.", "2.", 1)).is_err());
    }
    #[test]
    fn accept_vector_and_nonce() {
        let k = "dGhlIHNhbXBsZSBub25jZQ==";
        assert!(valid_key(k));
        assert_eq!(accept_key(k), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
        for bad in [
            "",
            "QQ==",
            "dGhlIHNhbXBsZSBub25jZR==",
            "dGhlIHNhbXBsZSBub25jZQ=!",
        ] {
            assert!(!valid_key(bad))
        }
    }
    #[test]
    fn bad_responses() {
        let k = "dGhlIHNhbXBsZSBub25jZQ==";
        let base = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: keep-alive, UpGrAdE\r\nSec-WebSocket-Accept: {}\r\nSec-WebSocket-Protocol: binary\r\n",
            accept_key(k)
        );
        for (extra, ok) in [
            ("", true),
            ("Sec-WebSocket-Accept: other\r\n", false),
            ("Sec-WebSocket-Extensions: permessage-deflate\r\n", false),
            ("X-Backpack-Mux-Version: 3\r\n", false),
            ("Content-Length: 1\r\n", false),
        ] {
            assert_eq!(
                validate_response(
                    format!("{base}{extra}\r\n").as_bytes(),
                    k,
                    Route::Data,
                    Options::default(),
                    None,
                    false
                )
                .is_ok(),
                ok
            );
        }
    }
}

#[cfg(test)]
#[path = "handshakes.rs"]
mod handshakes;

#[test]
fn control_capacity_only_reduces_local_limits() {
    let local = Capacity {
        sessions: 32,
        users: 4096,
    };
    assert_eq!(
        local.agree("16/65536").unwrap(),
        Capacity {
            sessions: 16,
            users: 4096
        }
    );
    assert_eq!(
        local.agree("64/500").unwrap(),
        Capacity {
            sessions: 32,
            users: 500
        }
    );
    for value in ["0/1", "1/0", "1025/1", "1/65537", "1", "1/2/3"] {
        assert!(local.agree(value).is_err());
    }
}
