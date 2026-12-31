use super::*;
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{
    fs,
    io::Read,
    net::{IpAddr, SocketAddr},
    path::Path,
};
use wssmux_transport::tls::{Client, Server, Versions};

#[cfg(any(unix, test))]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ReloadFailure {
    Read,
    InvalidConfig,
    InvalidHealthPolicy,
    CertificateValidity,
    #[cfg(unix)]
    CertificateMetadata,
    KeyRead,
    KeyPermissions,
    KeyInvalid,
    RestartRequired,
}

#[cfg(any(unix, test))]
impl ReloadFailure {
    fn credentials(error: Box<dyn std::error::Error + Send + Sync>) -> Self {
        match error.downcast_ref::<KeyFailure>() {
            Some(KeyFailure::Read) => Self::KeyRead,
            Some(KeyFailure::Permissions) => Self::KeyPermissions,
            Some(KeyFailure::Invalid) => Self::KeyInvalid,
            None if error.is::<LeafDateError>() => Self::CertificateValidity,
            None => Self::InvalidConfig,
        }
    }

    pub(super) fn reason(&self) -> &'static str {
        match self {
            Self::Read => "config_read_failed",
            Self::InvalidConfig => "invalid_config",
            Self::InvalidHealthPolicy => "invalid_health_policy",
            Self::CertificateValidity => "certificate_validity_failed",
            #[cfg(unix)]
            Self::CertificateMetadata => "certificate_metadata_failed",
            Self::KeyRead => "private_key_read_failed",
            Self::KeyPermissions => "private_key_permissions",
            Self::KeyInvalid => "private_key_invalid",
            Self::RestartRequired => "restart_required",
        }
    }
}

#[derive(serde::Deserialize, serde::Serialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub role: String,
    hub: SocketAddr,
    #[serde(default)]
    backups: Vec<String>,
    primary_first: Option<bool>,
    spread_routes: Option<bool>,
    control_silence: Option<u64>,
    control_resume: Option<bool>,
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allow_plaintext_remote: Option<bool>,
    token_file: String,
    cert: Option<String>,
    key: Option<String>,
    ca: Option<String>,
    leaf_sha256: Option<String>,
    tls: Option<String>,
    version: Option<String>,
    sessions: Option<usize>,
    pool: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    carrier_congestion: Option<String>,
    lossy_wan: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wan_cold_burst: Option<bool>,
    stripe: Option<bool>,
    stripe_upload: Option<bool>,
    probe_payload: Option<bool>,
    stripe_adaptive: Option<bool>,
    stripe_first: Option<bool>,
    load_aware: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    adaptive_scheduler: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    manual_tuning: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wan_fast: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    adaptive_pacing: Option<bool>,
    limit: Option<usize>,
    per: Option<usize>,
    workers: Option<tuning::Setting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_workers: Option<usize>,
    #[serde(default)]
    pub(super) map: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    map_sources: Vec<IpAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allow_unrestricted_maps: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revoke_on_token_reload: Option<bool>,
    #[serde(default)]
    allow: Vec<String>,
    frame: Option<u32>,
    resume_record_bytes: Option<usize>,
    resume_read_timeout: Option<u64>,
    receive: Option<u32>,
    receive_total: Option<u64>,
    backend_parallel: Option<usize>,
    backend_rate: Option<u32>,
    stream: Option<u32>,
    dial: Option<u64>,
    drain_seconds: Option<u64>,
    drain_idle_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    shutdown_drain_seconds: Option<u64>,
    queue_limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    users_per_ip: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    users_per_map: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prelude_timeout: Option<u64>,
    queue_per_map: Option<usize>,
    route_timeout: Option<u64>,
    half: Option<u64>,
    proxy: Option<bool>,
    health: Option<bool>,
    #[serde(skip_serializing)]
    interval: Option<u64>,
    #[serde(skip_serializing)]
    probe_timeout: Option<u64>,
    #[serde(skip_serializing)]
    improvement: Option<u32>,
    #[serde(skip_serializing)]
    streak: Option<usize>,
    pub status_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics_bind: Option<SocketAddr>,
    log: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, serde::Serialize)]
pub struct Policy {
    pub interval: u64,
    pub probe_timeout: u64,
    pub improvement: u32,
    pub streak: usize,
}
// A full framed record (including the replay and masked WebSocket
// headers) fits four TLS fragments. Keep short writes on legacy paths.
fn default_record_bytes(wan: bool, pacing: bool, cc: Option<&str>) -> usize {
    if !wan || (pacing && cc == Some("bbr")) {
        65504
    } else {
        16400
    }
}

// The automatic WSMux profile can send two ready smux pushes in one
// WebSocket record. Keep the previous limit for busy paths and manual tuning.
fn clean_record_limit(plain: bool, manual: Option<bool>, normal: usize) -> usize {
    if plain && manual != Some(true) {
        crate::resume::SEND_CHUNK
    } else {
        normal
    }
}

#[test]
fn clean_bulk_only_changes_automatic_plain_carriers() {
    for manual in [None, Some(false), Some(true)] {
        for limit in [16384, 16400, 32768, 65504] {
            assert_eq!(clean_record_limit(false, manual, limit), limit);
            assert_eq!(
                clean_record_limit(true, manual, limit),
                if manual == Some(true) { limit } else { 65504 }
            );
        }
    }
}

#[test]
fn adaptive_bbr_batches_without_changing_other_wan_defaults() {
    assert_eq!(default_record_bytes(true, true, Some("bbr")), 65504);
    assert_eq!(default_record_bytes(true, false, Some("bbr")), 16400);
    assert_eq!(default_record_bytes(true, true, Some("cubic")), 16400);
    assert_eq!(default_record_bytes(true, true, None), 16400);
    assert_eq!(default_record_bytes(false, false, None), 65504);
}

fn carrier_congestion(value: Option<&str>) -> Result<wssmux_transport::CarrierCongestion> {
    use wssmux_transport::CarrierCongestion::*;
    let name = value.unwrap_or("auto");
    let policy = match name {
        "auto" => Auto,
        "system" => System,
        "bbr" => Bbr,
        "cubic" => Cubic,
        _ => return Err("carrier_congestion must be auto, system, bbr or cubic".into()),
    };
    policy
        .check()
        .map_err(|e| format!("carrier_congestion={name}: {e}"))?;
    Ok(policy)
}

fn backend_limits(rate: Option<u32>, parallel: Option<usize>, workers: usize) -> (u32, usize) {
    let scale = workers.clamp(1, 4);
    (
        rate.unwrap_or(2048 * scale as u32),
        parallel.unwrap_or(64 * scale),
    )
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FileStamp {
    device: u64,
    inode: u64,
    size: u64,
    mode: u32,
    modified: (i64, i64),
    changed: (i64, i64),
}

#[cfg(unix)]
pub(super) type CertificateStamp = [FileStamp; 2];

impl File {
    // Policy is compared independently because it can change without a restart.
    // Hash parsed settings, never secret file contents or the original TOML.
    pub fn restart_id(&self) -> Result<String> {
        use ring::digest::{SHA256, digest};
        let sum = digest(&SHA256, &serde_json::to_vec(self)?);
        Ok(prefixed_hex("", sum.as_ref()))
    }

    /// Follow renewal symlinks. A chmod can share the previous ctime tick,
    /// so compare the mode directly as well as file identity and timestamps.
    #[cfg(unix)]
    pub(super) fn certificate_stamp(
        &self,
    ) -> Option<std::result::Result<CertificateStamp, ReloadFailure>> {
        use std::os::unix::fs::MetadataExt;
        if self.role != "server" {
            return None;
        }
        let stamp = |path: &str, failure| {
            let m = fs::metadata(path).map_err(|_| failure)?;
            Ok(FileStamp {
                device: m.dev(),
                inode: m.ino(),
                size: m.len(),
                mode: m.mode(),
                modified: (m.mtime(), m.mtime_nsec()),
                changed: (m.ctime(), m.ctime_nsec()),
            })
        };
        let cert = self.cert.as_deref()?;
        let key = self.key.as_deref()?;
        Some(
            stamp(cert, ReloadFailure::CertificateMetadata)
                .and_then(|cert| stamp(key, ReloadFailure::KeyRead).map(|key| [cert, key])),
        )
    }

    // Replace legacy tuning in memory. Keep the file and its restart fingerprint intact.
    fn apply_wan(&mut self) -> Result<()> {
        if self.manual_tuning != Some(true) {
            self.version = Some("2".into());
            self.lossy_wan = Some(true);
            self.wan_fast = Some(true);
            self.workers = Some(tuning::Setting::Auto);
            self.max_workers = None;
            self.sessions = Some(26);
            self.per = None;
            self.pool = (self.role == "client").then_some(24);
            self.adaptive_scheduler = Some(true);
            self.adaptive_pacing = Some(true);
            self.stripe = Some(true);
            self.stripe_upload = Some(true);
            self.resume_read_timeout = Some(7);
            self.resume_record_bytes = None;
            if self.protocol.as_deref() != Some("wsmux") {
                self.control_resume = Some(true);
            }
            // Probe locally so hosts without BBR can still start.
            let cc = if wssmux_transport::CarrierCongestion::Bbr.check().is_ok() {
                "bbr"
            } else {
                "auto"
            };
            self.carrier_congestion = Some(cc.into());
            if self.role == "server" {
                self.load_aware = Some(true);
                self.stripe_adaptive = Some(true);
                self.stripe_first = Some(true);
                self.wan_cold_burst = Some(false);
            }
            return Ok(());
        }
        if self.wan_cold_burst.is_some() && (self.role != "server" || self.lossy_wan != Some(true))
        {
            return Err("wan_cold_burst requires lossy_wan on the server".into());
        }
        if self.wan_fast == Some(true) {
            if self.lossy_wan != Some(true) {
                return Err("wan_fast requires lossy_wan".into());
            }
            self.adaptive_scheduler.get_or_insert(true);
            self.adaptive_pacing.get_or_insert(true);
            self.resume_read_timeout.get_or_insert(7);
            if self.stripe != Some(false) {
                self.stripe_upload.get_or_insert(true);
            }
        }
        if self.lossy_wan != Some(true) {
            return Ok(());
        }
        if !matches!(self.version.as_deref(), None | Some("auto" | "2")) {
            return Err("lossy_wan requires mux version 2".into());
        }
        self.version = Some("2".into());
        let stripe = *self.stripe.get_or_insert(true);
        if self.role == "server" {
            self.load_aware.get_or_insert(true);
            self.stripe_adaptive.get_or_insert(stripe);
            if self.stripe_adaptive == Some(true) && stripe {
                self.stripe_first.get_or_insert(true);
            }
            self.wan_cold_burst.get_or_insert(true);
        } else {
            self.pool.get_or_insert(self.sessions.unwrap_or(8).min(8));
        }
        Ok(())
    }

    pub fn policy(&self) -> Result<Policy> {
        let interval = self.interval.unwrap_or(5);
        let probe_timeout = self.probe_timeout.unwrap_or(3);
        let improvement = self.improvement.unwrap_or(15);
        let streak = self.streak.unwrap_or(3);
        if !(1..=3600).contains(&interval)
            || !(1..=60).contains(&probe_timeout)
            || !(1..=99).contains(&improvement)
            || !(1..=100).contains(&streak)
        {
            return Err("invalid health policy".into());
        }
        Ok(Policy {
            interval,
            probe_timeout,
            improvement,
            streak,
        })
    }
    #[cfg(any(unix, test))]
    pub fn reload(
        &self,
        path: &Path,
    ) -> std::result::Result<(Policy, Arc<Credentials>), ReloadFailure> {
        let candidate = read(path).map_err(|error| {
            if error.is::<std::io::Error>() {
                ReloadFailure::Read
            } else {
                ReloadFailure::InvalidConfig
            }
        })?;
        let mut next = candidate.clone();
        let policy = next
            .policy()
            .map_err(|_| ReloadFailure::InvalidHealthPolicy)?;
        // Permit rotation of an existing pin without ever dropping pinning.
        if self.leaf_sha256.is_some() && next.leaf_sha256.is_some() {
            next.leaf_sha256.clone_from(&self.leaf_sha256);
        }
        next.interval = self.interval;
        next.probe_timeout = self.probe_timeout;
        next.improvement = self.improvement;
        next.streak = self.streak;
        if &next != self {
            return Err(ReloadFailure::RestartRequired);
        }
        let credentials = Config::parse(candidate)
            .map_err(ReloadFailure::credentials)?
            .credentials();
        Ok((policy, credentials))
    }

    #[cfg(any(unix, test))]
    pub(super) fn reload_certificate(&self) -> std::result::Result<(Security, u64), ReloadFailure> {
        tls_versions(self.tls.as_deref())
            .and_then(|tls| server_tls(self.cert.as_deref(), self.key.as_deref(), tls))
            .map_err(ReloadFailure::credentials)
    }
}

fn config_location(bytes: &[u8], offset: usize) -> String {
    let prefix = &bytes[..offset.min(bytes.len())];
    let line = 1 + prefix.iter().filter(|&&b| b == b'\n').count();
    let tail = prefix.rsplit(|&b| b == b'\n').next().unwrap_or_default();
    let column = 1 + String::from_utf8_lossy(tail).chars().count();
    format!("byte {offset} (line {line}, column {column})")
}

// Parser diagnostics can quote arbitrary keys and values. Only report fixed
// descriptions, even if a future parser version changes its message format.
fn config_reason(message: &str) -> &'static str {
    for reason in [
        "unknown field",
        "duplicate key",
        "duplicate field",
        "invalid socket address",
        "invalid IP address",
        "missing field `role`",
        "missing field `hub`",
        "missing field `token_file`",
        "invalid string",
        "invalid basic string",
        "invalid literal string",
        "invalid boolean",
        "invalid integer",
        "unclosed array",
        "unclosed table",
        "string values must be quoted",
        "unexpected key or value",
    ] {
        if message.starts_with(reason) {
            return reason;
        }
    }
    if message == "data did not match any variant of untagged enum Setting" {
        return "workers expects an integer or `auto`";
    }
    if message.starts_with("invalid type") || message.starts_with("invalid value") {
        return match message.rsplit_once(", expected ").map(|(_, ty)| ty) {
            Some("a boolean") => "expected a boolean",
            Some("a string") => "expected a string",
            Some("a sequence") => "expected an array",
            Some("usize" | "u32" | "u64") => "expected a nonnegative integer",
            Some("socket address") => "expected a socket address",
            _ => "invalid type or value",
        };
    }
    "invalid syntax or value"
}

pub fn read(path: &Path) -> Result<File> {
    let bytes = read_input(
        path,
        "configuration must be a regular file",
        "configuration too large",
    )?;
    let source = std::str::from_utf8(&bytes).map_err(|error| {
        let location = config_location(&bytes, error.valid_up_to());
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid configuration UTF-8 at {location}"),
        )
    })?;
    toml::from_str(source).map_err(|e| {
        format!(
            "invalid TOML at {}: {}",
            config_location(&bytes, e.span().map_or(0, |v| v.start)),
            config_reason(e.message())
        )
        .into()
    })
}

enum KeyFailure {
    Read,
    Permissions,
    Invalid,
}
// Returning an error from main uses Debug. Keep CLI diagnostics as specific
// as Display without printing secret contents or the underlying parser error.
impl std::fmt::Debug for KeyFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, out)
    }
}
impl std::fmt::Display for KeyFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(match self {
            Self::Read => "private key could not be read",
            Self::Permissions => "private key must have mode 0600 or 0400",
            Self::Invalid => "invalid private key file",
        })
    }
}
impl std::error::Error for KeyFailure {}

fn read_private_key(path: &str) -> Result<PrivateKeyDer<'static>> {
    let bytes = secret(path).map_err(|e| {
        #[cfg(unix)]
        if e.is::<SecretPermissions>() {
            return KeyFailure::Permissions;
        }
        if e.downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied)
        {
            KeyFailure::Permissions
        } else if e.is::<std::io::Error>() {
            KeyFailure::Read
        } else {
            KeyFailure::Invalid
        }
    })?;
    private_key(bytes).map_err(|_| KeyFailure::Invalid.into())
}

#[cfg(unix)]
struct SecretPermissions;
#[cfg(unix)]
impl std::fmt::Debug for SecretPermissions {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, out)
    }
}
#[cfg(unix)]
impl std::fmt::Display for SecretPermissions {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("key and token require mode 0600 or 0400")
    }
}
#[cfg(unix)]
impl std::error::Error for SecretPermissions {}

const MAX_INPUT_BYTES: u64 = 1024 * 1024;

fn open_input(path: &Path, invalid: &'static str) -> Result<(fs::File, fs::Metadata)> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    // Let metadata reject FIFOs without waiting for a writer on Unix.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(invalid.into());
    }
    Ok((file, meta))
}

fn read_bounded(file: fs::File, too_large: &'static str) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(MAX_INPUT_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_INPUT_BYTES {
        return Err(too_large.into());
    }
    Ok(bytes)
}

pub(super) fn read_input(
    path: impl AsRef<Path>,
    invalid: &'static str,
    too_large: &'static str,
) -> Result<Vec<u8>> {
    let (file, meta) = open_input(path.as_ref(), invalid)?;
    if meta.len() > MAX_INPUT_BYTES {
        return Err(too_large.into());
    }
    read_bounded(file, too_large)
}

fn secret(path: &str) -> Result<Vec<u8>> {
    let (file, meta) = open_input(Path::new(path), "invalid secret file")?;
    if meta.len() > MAX_INPUT_BYTES {
        return Err("invalid secret file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(SecretPermissions.into());
        }
    }
    read_bounded(file, "invalid secret file")
}
fn is_pem(bytes: &[u8]) -> bool {
    bytes
        .split(|&byte| matches!(byte, b'\r' | b'\n'))
        .any(|line| line.starts_with(b"-----BEGIN "))
}

fn certs(bytes: Vec<u8>) -> Result<Vec<CertificateDer<'static>>> {
    if is_pem(&bytes) {
        Ok(CertificateDer::pem_slice_iter(&bytes).collect::<std::result::Result<_, _>>()?)
    } else {
        Ok(vec![CertificateDer::from(bytes)])
    }
}

fn private_key(bytes: Vec<u8>) -> Result<PrivateKeyDer<'static>> {
    if is_pem(&bytes) {
        Ok(PrivateKeyDer::from_pem_slice(&bytes)?)
    } else {
        Ok(PrivateKeyDer::try_from(bytes)?)
    }
}

fn root_store(bytes: Vec<u8>) -> Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    if is_pem(&bytes) {
        let mut malformed = 0;
        let certs = CertificateDer::pem_slice_iter(&bytes)
            .filter_map(|cert| cert.map_err(|_| malformed += 1).ok());
        let (added, invalid) = store.add_parsable_certificates(certs);
        if added == 0 {
            return Err("CA bundle contains no usable trust roots".into());
        }
        let ignored = malformed + invalid;
        if ignored > 0 {
            log_event!(
                "{}",
                serde_json::json!({"event": "ca_bundle_ignored_entries", "count": ignored})
            );
        }
    } else {
        store.add(CertificateDer::from(bytes))?;
    }
    Ok(store)
}
fn listeners_overlap(a: SocketAddr, b: SocketAddr, dual_stack: bool) -> bool {
    if a.port() != b.port() || (a.is_ipv4() != b.is_ipv4() && !dual_stack) {
        return false;
    }
    // Test the native IPv6 wildcard before converting mapped addresses.
    // Linux binds ::ffff:0.0.0.0 as an IPv4 wildcard only.
    let any_v6 = IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED);
    if a.ip() == any_v6 || b.ip() == any_v6 {
        return true;
    }
    match (a.ip().to_canonical(), b.ip().to_canonical()) {
        (IpAddr::V4(x), IpAddr::V4(y)) => x == y || x.is_unspecified() || y.is_unspecified(),
        // The interface distinguishes link-local addresses, but has no
        // effect on a bind to e.g. ::1.
        (IpAddr::V6(x), IpAddr::V6(_)) if x.is_unicast_link_local() || x.is_multicast() => a == b,
        (IpAddr::V6(x), IpAddr::V6(y)) => x == y,
        _ => false,
    }
}

fn dual_stack_default() -> bool {
    // Match Listener::bind without claiming a port or assuming a sysctl
    // value. Linux permits separate wildcard listeners with bindv6only=1.
    #[cfg(target_os = "linux")]
    {
        use socket2::{Domain, Socket, Type};
        Socket::new(Domain::IPV6, Type::STREAM, None)
            .and_then(|socket| socket.only_v6())
            .is_ok_and(|only_v6| !only_v6)
    }
    #[cfg(not(target_os = "linux"))]
    false
}

fn backend_port(raw: &str) -> Option<u16> {
    // Rust's integer parser also accepts a leading '+' unlike SocketAddr.
    if !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u16>().ok().filter(|&port| port != 0)
}

pub(super) fn backend_address(entry: &str) -> Option<SocketAddr> {
    backend_port(entry)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .or_else(|| entry.parse().ok().map(dial_address))
}

// Both literal and resolved backend addresses are canonicalized before use.
// Some systems route connections to an unspecified address to localhost.
pub(super) fn is_metrics_address(dst: SocketAddr, metrics: SocketAddr) -> bool {
    let ip = match dst.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    dst.port() == metrics.port() && ip == metrics.ip()
}

fn normalize_target(target: &str) -> Result<String> {
    let target = match target
        .strip_prefix("loopback4(")
        .and_then(|port| port.strip_suffix(')'))
    {
        Some(port) => {
            let port = backend_port(port).ok_or("invalid backend target")?;
            (1..=4)
                .map(|host| format!("127.0.0.{host}:{port}"))
                .collect::<Vec<_>>()
                .join("|")
        }
        None => target.to_owned(),
    };
    if !valid_target(&target) {
        return Err("invalid backend target".into());
    }
    Ok(target)
}

pub(super) const MAX_BACKEND_MEMBERS: usize = 32;
pub(super) const MAX_MAPS: usize = 256;

fn valid_backend_host(host: &str) -> bool {
    // The system resolver also supports local aliases outside DNS wire limits.
    !host.is_empty()
        && host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-_".contains(&c))
}

fn valid_target(t: &str) -> bool {
    !t.is_empty()
        && t.len() <= 65535
        && t.split('|').count() <= MAX_BACKEND_MEMBERS
        && t.split('|').all(|addr| {
            if let Some(a) = backend_address(addr) {
                return a.port() != 0;
            }
            addr.rsplit_once(':').is_some_and(|(host, port)| {
                valid_backend_host(host) && backend_port(port).is_some()
            })
        })
}
pub enum Security {
    WsMux,
    Listen(Server),
    Dial(Client),
}

fn tls_versions(configured: Option<&str>) -> Result<Versions> {
    match configured.unwrap_or("both") {
        "12" => Ok(Versions::V12),
        "13" => Ok(Versions::V13),
        "both" => Ok(Versions::Both),
        _ => Err("bad TLS version".into()),
    }
}

fn server_tls(cert: Option<&str>, key: Option<&str>, tls: Versions) -> Result<(Security, u64)> {
    let key = read_private_key(key.ok_or("missing key")?)?;
    let chain = certs(read_input(
        cert.ok_or("missing cert")?,
        "certificate chain must be a regular file",
        "certificate chain too large",
    )?)?;
    let expires = leaf_expiry(&chain, unix_seconds())?;
    Ok((
        Security::Listen(Server::new(chain, key, tls, false)?),
        expires,
    ))
}
const RENEW_SOON: u64 = 30 * 86400;

#[derive(Debug)]
struct LeafDateError(&'static str);

impl std::fmt::Display for LeafDateError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(self.0)
    }
}
impl std::error::Error for LeafDateError {}

fn leaf_expiry(chain: &[CertificateDer<'_>], now: u64) -> Result<u64> {
    use x509_cert::{Certificate, der::Decode};
    let der = chain.first().ok_or("empty server certificate chain")?;
    let leaf = Certificate::from_der(der.as_ref())
        .map_err(|_| LeafDateError("cannot read server certificate validity"))?;
    let validity = leaf.tbs_certificate().validity();
    let start = validity.not_before.to_unix_duration().as_secs();
    let end = validity.not_after.to_unix_duration().as_secs();
    if now < start {
        return Err(LeafDateError("server certificate is not yet valid").into());
    }
    if now > end {
        return Err(LeafDateError("server certificate has expired").into());
    }
    Ok(end)
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub struct Credentials {
    pub leaf_expires_at: Option<u64>,
    pub restart_id: String,
    pub pin: Option<[u8; 32]>,
    pub token: String,
    pub security: Security,
    pub authorization: Arc<Supervisor>,
}

impl Credentials {
    pub fn leaf_seconds_left(&self) -> Option<i64> {
        self.leaf_expires_at
            .map(|end| end as i64 - unix_seconds() as i64)
    }

    pub fn warn_if_expiring(&self) {
        use std::io::Write;
        if let Some(left) = self.leaf_seconds_left()
            && left <= RENEW_SOON as i64
        {
            let _ = writeln!(
                std::io::stderr(),
                "WARNING: server certificate expires in {} whole days. Renew and reload the service.",
                left / 86400
            );
        }
    }

    pub fn warn_if_short(&self) {
        if self.token.len() < 32 {
            log_event!(
                "WARNING: token is shorter than 32 characters. Use a random token generated with openssl rand -hex 32."
            );
        }
    }
}

pub struct Config {
    #[cfg(unix)]
    pub(super) certificate_stamp: Option<CertificateStamp>,
    pub hub: SocketAddr,
    pub role: String,
    pub health: bool,
    pub policy: tokio::sync::watch::Sender<Policy>,
    pub status_file: Option<String>,
    pub metrics_bind: Option<SocketAddr>,
    pub log: bool,
    pub name: Option<String>,
    pub credentials: std::sync::RwLock<Arc<Credentials>>,
    pub hubs: Vec<SocketAddr>,
    pub primary_first: bool,
    pub spread_routes: bool,
    pub control_silence: u64,
    pub opts: ws::Options,
    pub stripe_adaptive: bool,
    pub stripe_first: bool,
    pub lossy_wan: bool,
    pub wan_cold_burst: bool,
    pub load_aware: bool,
    pub adaptive_scheduler: bool,
    pub wan_fast: bool,
    pub adaptive_pacing: bool,
    pub maps: Vec<(SocketAddr, String)>,
    pub map_sources: Vec<IpAddr>,
    #[cfg(unix)]
    pub revoke_on_token_reload: bool,
    pub allowed: Option<Vec<String>>,
    pub frame: u16,
    pub resume_record_bytes: usize,
    pub clean_record_bytes: usize,
    pub resume_read_timeout: u64,
    pub receive_total: u64,
    pub receive_total_auto: bool,
    pub receive: u32,
    pub backend_parallel: usize,
    pub backend_rate: u32,
    pub pace_reconnect: bool,
    pub stream: u32,
    pub dial: u64,
    pub max: usize,
    pub sessions: usize,
    pub per: usize,
    pub floor: usize,
    pub drain: Duration,
    pub drain_idle: Duration,
    pub shutdown_drain: Duration,
    pub queue_limit: usize,
    pub users_per_ip: Option<usize>,
    pub users_per_map: Option<usize>,
    pub prelude_timeout: Duration,
    pub queue_per_map: usize,
    pub route_timeout: Duration,
    pub half: Duration,
    pub proxy: bool,
    pub workers: usize,
    pub max_workers: usize,
    pub growth_target: Option<usize>,
}
impl Config {
    pub fn credentials(&self) -> Arc<Credentials> {
        self.credentials.read().unwrap().clone()
    }
    pub fn parse(mut f: File) -> Result<Self> {
        #[cfg(unix)]
        let certificate_stamp = f.certificate_stamp().and_then(std::result::Result::ok);
        let restart_id = f.restart_id()?;
        f.apply_wan()?;
        let policy = tokio::sync::watch::Sender::new(f.policy()?);
        let role = f.role;
        if !matches!(role.as_str(), "server" | "client") {
            return Err("expected server or client role".into());
        }
        let server = role == "server";
        if !server
            && (!f.map_sources.is_empty()
                || f.allow_unrestricted_maps.is_some()
                || f.revoke_on_token_reload.is_some())
        {
            return Err("map_sources, allow_unrestricted_maps and revoke_on_token_reload require server role".into());
        }
        if server && f.primary_first.is_some() {
            return Err("primary_first is a client option".into());
        }
        if server && f.spread_routes.is_some() {
            return Err("spread_routes is a client option".into());
        }
        let control_silence = f.control_silence.unwrap_or(12);
        if !(7..=12).contains(&control_silence) {
            return Err("control_silence must be 7..12 seconds".into());
        }
        let hub = f.hub;
        if !server && hub.ip().to_canonical().is_unspecified() {
            return Err("client requires a specific hub IP".into());
        }
        if f.backups
            .iter()
            .any(|a| a.trim().is_empty() || a.contains(','))
        {
            return Err("one IP per backup required".into());
        }
        let hubs = addresses(hub, &f.backups.join(","))?;
        let health = f.health.unwrap_or(!server);
        if server
            && (!f.backups.is_empty()
                || health
                || !f.allow.is_empty()
                || f.ca.is_some()
                || f.leaf_sha256.is_some()
                || f.name.is_some())
        {
            return Err("client-only option on server".into());
        }
        if !server
            && (!f.map.is_empty() || f.key.is_some() || f.cert.is_some() || f.proxy.is_some())
        {
            return Err("server-only option on client".into());
        }
        let plain = match f.protocol.as_deref().unwrap_or("wssmux") {
            "wssmux" => false,
            "wsmux" => true,
            _ => return Err("protocol must be wssmux or wsmux".into()),
        };
        if plain
            && (f.cert.is_some()
                || f.key.is_some()
                || f.ca.is_some()
                || f.tls.is_some()
                || f.leaf_sha256.is_some())
        {
            return Err(
                "wsmux is plaintext and cannot use cert, key, ca, tls or leaf_sha256".into(),
            );
        }
        if plain && f.control_resume == Some(true) {
            return Err("control_resume requires wssmux with TLS".into());
        }
        if !plain && f.allow_plaintext_remote.is_some() {
            return Err("allow_plaintext_remote requires protocol = wsmux".into());
        }
        if plain
            && hubs
                .iter()
                .any(|addr| !addr.ip().to_canonical().is_loopback())
            && f.allow_plaintext_remote != Some(true)
        {
            return Err("non-loopback wsmux hubs require allow_plaintext_remote = true".into());
        }
        if let Some(name) = f.name.as_deref() {
            rustls::pki_types::ServerName::try_from(name)?;
        }
        let pin = f.leaf_sha256.as_deref().map(parse_pin).transpose()?;
        let token =
            String::from_utf8(secret(&f.token_file)?).map_err(|_| "invalid token encoding")?;
        let token = token.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() {
            return Err("empty token".into());
        }
        if token.len() > 4096 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid token".into());
        }
        if plain && (token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err(
                "wsmux requires a 64-digit hexadecimal token; use openssl rand -hex 32".into(),
            );
        }
        let version = match f.version.as_deref().unwrap_or("auto") {
            "1" => Some(Version::V1),
            "2" => Some(Version::V2),
            "auto" if plain => Some(Version::V2),
            "auto" => None,
            _ => return Err("bad mux version".into()),
        };
        let tls = tls_versions(f.tls.as_deref())?;
        let (security, leaf_expires_at) = if plain {
            (Security::WsMux, None)
        } else if server {
            let (security, expires) = server_tls(f.cert.as_deref(), f.key.as_deref(), tls)?;
            (security, Some(expires))
        } else {
            let store = root_store(read_input(
                f.ca.as_deref().ok_or("missing ca")?,
                "CA bundle must be a regular file",
                "CA bundle too large",
            )?)?;
            (Security::Dial(Client::new(store, tls, false)?), None)
        };
        let tuning::Plan {
            default_receive_total,
            max_workers,
            workers,
            sessions,
            floor,
            per,
            max,
            growth_target,
        } = tuning::Settings {
            server,
            max_workers: f.max_workers,
            workers: f.workers,
            sessions: f.sessions,
            pool: f.pool,
            limit: f.limit,
            per: f.per,
        }
        .detect()?;
        let resume_record_bytes = f.resume_record_bytes.unwrap_or_else(|| {
            default_record_bytes(
                f.lossy_wan == Some(true),
                f.adaptive_pacing == Some(true),
                f.carrier_congestion.as_deref(),
            )
        });
        let clean_record_bytes = clean_record_limit(plain, f.manual_tuning, resume_record_bytes);
        let resume_read_timeout = f
            .resume_read_timeout
            .unwrap_or(if f.lossy_wan == Some(true) {
                crate::resume::WAN_READ_TIMEOUT
            } else {
                5
            });
        if !(16384..=65504).contains(&resume_record_bytes)
            || !(5..=20).contains(&resume_read_timeout)
        {
            return Err(
                "resume_record_bytes must be 16384..65504 and resume_read_timeout 5..20".into(),
            );
        }
        let receive = f.receive.unwrap_or(32 << 20);
        let stream = f.stream.unwrap_or(16 << 20);
        if stream == 0 || stream > receive || receive > i32::MAX as u32 {
            return Err("require 0 < stream <= receive <= 2147483647".into());
        }
        // Divide credit across the worst-case overlap, including draining
        // sessions. Retain the configured stream-to-bucket invariant.
        let total = f.receive_total.unwrap_or(default_receive_total);
        let share = total / carrier_limit(sessions) as u64;
        if share < 65536 {
            return Err(
                "receive_total must allow at least 64 KiB per carrier including overlap".into(),
            );
        }
        let receive = share.min(u64::from(receive)) as u32;
        let stream = stream.min(receive);
        let (backend_rate, backend_parallel) =
            backend_limits(f.backend_rate, f.backend_parallel, workers);
        if backend_rate > 1_000_000 {
            return Err("backend_rate must be in 0..=1000000".into());
        }
        if !(1..=65536).contains(&backend_parallel) {
            return Err("backend_parallel must be in 1..=65536".into());
        }
        let mut maps = Vec::new();
        let map_sources: Vec<_> = f.map_sources.iter().map(|ip| ip.to_canonical()).collect();
        if map_sources.len() > 1024 || map_sources.iter().any(|ip| ip.is_unspecified()) {
            return Err("map_sources must contain at most 1024 concrete IP addresses".into());
        }
        let unrestricted = f.allow_unrestricted_maps.unwrap_or(false);
        if unrestricted && !map_sources.is_empty() {
            return Err("map_sources and allow_unrestricted_maps = true conflict".into());
        }
        let dual_stack = server
            && (hub.is_ipv6() || f.map.iter().any(|rule| rule.starts_with('[')))
            && dual_stack_default();
        if server {
            if !(1..=MAX_MAPS).contains(&f.map.len()) {
                return Err("require 1 to 256 mappings".into());
            }
            for rule in f.map {
                let (addr, target) = rule.split_once('=').ok_or("map must be listener=target")?;
                let addr: SocketAddr = addr.parse()?;
                if !addr.ip().to_canonical().is_loopback()
                    && map_sources.is_empty()
                    && !unrestricted
                {
                    return Err(format!("non-loopback map {addr} requires map_sources or allow_unrestricted_maps = true").into());
                }
                let target = normalize_target(target)?;
                if addr.port() == 0
                    || listeners_overlap(addr, hub, dual_stack)
                    || maps
                        .iter()
                        .any(|(a, _)| listeners_overlap(addr, *a, dual_stack))
                {
                    return Err(format!("invalid or overlapping listener: {addr}").into());
                }
                maps.push((addr, target));
            }
        }
        let allowed = if server {
            None
        } else {
            if f.allow.is_empty() {
                return Err("require valid allow list".into());
            }
            Some(
                f.allow
                    .iter()
                    .map(|target| normalize_target(target))
                    .collect::<Result<Vec<_>>>()?,
            )
        };
        if !server && f.load_aware.is_some() {
            return Err("load_aware is a server option".into());
        }
        let stripe_adaptive = f.stripe_adaptive.unwrap_or(false);
        if stripe_adaptive && !(server && f.stripe == Some(true)) {
            return Err("stripe_adaptive requires server role and stripe = true".into());
        }
        if f.stripe_upload == Some(true) && (f.stripe != Some(true) || version != Some(Version::V2))
        {
            return Err("stripe_upload requires stripe=true and mux version 2".into());
        }
        let stripe_first = f.stripe_first.unwrap_or(false);
        if stripe_first && (!stripe_adaptive || version != Some(Version::V2)) {
            return Err("stripe_first requires adaptive striping on a v2 server".into());
        }
        let opts = ws::Options {
            carrier_congestion: carrier_congestion(f.carrier_congestion.as_deref())?,
            carrier_lowat: f.adaptive_pacing.unwrap_or(false).then_some(64 * 1024),
            stripe_upload: f.stripe_upload.unwrap_or(false),
            probe_payload: f.probe_payload.unwrap_or(true),
            version,
            floor: Some(floor as u32),
            idle: true,
            admission: true,
            resume: true,
            control_resume: !plain && f.control_resume.unwrap_or(f.lossy_wan == Some(true)),
            heartbeat_3s: true,
            control_maps: true,
            data_heartbeat_4s: true,
            stream_reset: true,
            stripe: f.stripe.unwrap_or(false),
            allow_raw: false,
            ..Default::default()
        };
        let shutdown_drain = f.shutdown_drain_seconds.unwrap_or(5);
        if shutdown_drain > 300 {
            return Err("shutdown_drain_seconds must be 0..300".into());
        }
        let drain_idle = f.drain_idle_seconds.unwrap_or(300);
        if drain_idle > 86400 {
            return Err("drain_idle_seconds must be 0..86400".into());
        }
        let drain = f.drain_seconds.unwrap_or(0);
        if drain > 86400 {
            return Err("drain_seconds must be 0..86400".into());
        }
        if !server
            && (f.queue_limit.is_some() || f.queue_per_map.is_some() || f.route_timeout.is_some())
        {
            return Err("queue_limit, queue_per_map and route_timeout require server role".into());
        }
        let queue_limit = f.queue_limit.unwrap_or(2048);
        let prelude_timeout = f.prelude_timeout.unwrap_or(30);
        if !server && (f.users_per_ip.is_some() || f.users_per_map.is_some()) {
            return Err("users_per_ip and users_per_map require server role".into());
        }
        if f.users_per_ip == Some(0)
            || f.users_per_map == Some(0)
            || !(1..=300).contains(&prelude_timeout)
        {
            return Err("user limits must be positive and prelude_timeout 1..300".into());
        }
        let queue_per_map = f.queue_per_map.unwrap_or_else(|| {
            if maps.len() > 1 {
                queue_limit.div_ceil(2)
            } else {
                queue_limit
            }
        });
        if !(1..=queue_limit).contains(&queue_per_map) {
            return Err("queue_per_map must be positive and at most queue_limit".into());
        }
        let route_timeout = f.route_timeout.unwrap_or(12);
        if !(1..=65536).contains(&queue_limit) || !(1..=300).contains(&route_timeout) {
            return Err("queue_limit must be 1..65536 and route_timeout 1..300".into());
        }
        let dial = f.dial.unwrap_or(10);
        let half = f.half.unwrap_or(300);
        if !(1..=86400).contains(&dial) || half > 86400 {
            return Err("invalid dial or half-close timeout".into());
        }
        if let Some(ref path) = f.status_file {
            ops::check_status_path(path, &role)?;
        }
        if !server
            && let Some(addr) = f.metrics_bind
            && hubs.iter().any(|route| {
                route.port() == addr.port() && route.ip().to_canonical() == addr.ip().to_canonical()
            })
        {
            return Err("metrics_bind conflicts with a client hub or backup".into());
        }
        if let (Some(addr), Some(targets)) = (f.metrics_bind, &allowed)
            && targets
                .iter()
                .flat_map(|group| group.split('|'))
                .filter_map(backend_address)
                .any(|dst| is_metrics_address(dst, addr))
        {
            return Err("metrics_bind conflicts with a client backend".into());
        }
        if let Some(addr) = f.metrics_bind
            && (!addr.ip().is_loopback()
                || addr.port() == 0
                || (server
                    && (listeners_overlap(addr, hub, dual_stack)
                        || maps
                            .iter()
                            .any(|(listener, _)| listeners_overlap(addr, *listener, dual_stack)))))
        {
            return Err(
                "metrics_bind requires a separate loopback address and nonzero port".into(),
            );
        }
        Ok(Self {
            #[cfg(unix)]
            certificate_stamp,
            role,
            hub,
            name: f.name,
            health,
            policy,
            status_file: f.status_file,
            metrics_bind: f.metrics_bind,
            log: f.log.unwrap_or(true),
            credentials: std::sync::RwLock::new(Arc::new(Credentials {
                token,
                security,
                leaf_expires_at,
                pin,
                restart_id,
                authorization: Arc::new(owner()),
            })),
            hubs,
            primary_first: f.primary_first.unwrap_or(false),
            spread_routes: f.spread_routes.unwrap_or(false),
            control_silence,
            opts,
            stripe_adaptive,
            stripe_first,
            lossy_wan: f.lossy_wan.unwrap_or(false),
            wan_cold_burst: f.wan_cold_burst.unwrap_or(false),
            load_aware: f.load_aware.unwrap_or(false)
                || (server && f.adaptive_scheduler.unwrap_or(false)),
            adaptive_scheduler: f.adaptive_scheduler.unwrap_or(false),
            wan_fast: f.wan_fast.unwrap_or(false),
            adaptive_pacing: f.adaptive_pacing.unwrap_or(false),
            maps,
            map_sources,
            #[cfg(unix)]
            revoke_on_token_reload: f.revoke_on_token_reload.unwrap_or(true),
            allowed,
            resume_record_bytes,
            clean_record_bytes,
            resume_read_timeout,
            frame: MuxConfig::frame_size(f.frame.unwrap_or(32768), true)?,
            receive_total: total,
            receive_total_auto: f.receive_total.is_none(),
            receive,
            backend_parallel,
            backend_rate,
            pace_reconnect: plain && f.backend_rate.is_none(),
            stream,
            dial,
            max,
            sessions,
            per,
            floor,
            drain: Duration::from_secs(drain),
            drain_idle: Duration::from_secs(drain_idle),
            shutdown_drain: Duration::from_secs(shutdown_drain),
            queue_limit,
            prelude_timeout: Duration::from_secs(prelude_timeout),
            users_per_ip: f.users_per_ip,
            users_per_map: f.users_per_map,
            queue_per_map,
            route_timeout: Duration::from_secs(route_timeout),
            half: Duration::from_secs(half),
            proxy: f.proxy.unwrap_or(false),
            max_workers,
            workers,
            growth_target,
        })
    }
}

fn parse_pin(s: &str) -> Result<[u8; 32]> {
    if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("leaf_sha256 must be 64 hex digits".into());
    }
    let mut pin = [0; 32];
    for (i, b) in pin.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)?;
    }
    Ok(pin)
}

// Dial mapped IPv4 routes with an IPv4 socket. Keep native IPv6 addresses
// intact so link-local routes on distinct interfaces remain independent.
pub(super) fn dial_address(addr: SocketAddr) -> SocketAddr {
    match addr.ip().to_canonical() {
        IpAddr::V4(ip) => SocketAddr::from((ip, addr.port())),
        IpAddr::V6(_) => addr,
    }
}

fn addresses(primary: SocketAddr, backups: &str) -> Result<Vec<SocketAddr>> {
    let mut hubs = vec![dial_address(primary)];
    if primary.port() == 0 {
        return Err("missing primary port".into());
    }
    if !backups.trim().is_empty() {
        for raw in backups.split(',').map(str::trim) {
            let addr = match raw.parse::<std::net::IpAddr>() {
                Ok(ip) => SocketAddr::new(ip, primary.port()),
                Err(_) => raw.parse::<SocketAddr>()?,
            };
            let addr = dial_address(addr);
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
    fn backend_defaults_scale_and_respect_overrides() {
        let mut f: File =
            toml::from_str("role='client'\nhub='127.0.0.1:8080'\ntoken_file='token'").unwrap();
        assert_eq!(
            backend_limits(f.backend_rate, f.backend_parallel, 1),
            (2048, 64)
        );
        assert_eq!(
            backend_limits(f.backend_rate, f.backend_parallel, 8),
            (8192, 256)
        );
        f.backend_rate = Some(0);
        f.backend_parallel = Some(10);
        assert_eq!(
            backend_limits(f.backend_rate, f.backend_parallel, 8),
            (0, 10)
        );
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn linux_listener_check_matches_wildcard_bind_behavior() {
        let Ok(listener) = std::net::TcpListener::bind("[::]:0") else {
            // Some test hosts disable IPv6 entirely.
            return;
        };
        let addr = listener.local_addr().unwrap();
        let other = SocketAddr::from(([0, 0, 0, 0], addr.port()));
        let overlap = listeners_overlap(addr, other, dual_stack_default());
        match std::net::TcpListener::bind(other) {
            Ok(_) => assert!(!overlap),
            Err(err) => {
                assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
                assert!(overlap);
            }
        }
    }

    #[test]
    fn cross_family_listener_conflicts_follow_the_socket_mode() {
        let any6 = "[::]:8443".parse().unwrap();
        let any4 = "0.0.0.0:8443".parse().unwrap();
        let local = "127.0.0.1:8443".parse().unwrap();
        let mapped = "[::ffff:127.0.0.1]:8443".parse().unwrap();
        for (a, b) in [(any6, any4), (local, any6), (mapped, local), (any4, mapped)] {
            assert!(listeners_overlap(a, b, true));
            assert!(listeners_overlap(b, a, true));
            assert!(!listeners_overlap(a, b, false));
        }
        assert!(!listeners_overlap(
            "[::1]:8443".parse().unwrap(),
            any4,
            true
        ));
        assert!(!listeners_overlap(
            any6,
            "127.0.0.1:8444".parse().unwrap(),
            true
        ));
        assert!(!listeners_overlap(
            mapped,
            "127.0.0.2:8443".parse().unwrap(),
            true
        ));
        assert!(listeners_overlap(
            any6,
            "[::1]:8443".parse().unwrap(),
            false
        ));
    }

    #[test]
    fn mapped_wildcard_and_scoped_listener_conflicts() {
        let overlaps = |a: &str, b: &str| {
            let a = a.parse().unwrap();
            let b = b.parse().unwrap();
            let result = listeners_overlap(a, b, true);
            assert_eq!(result, listeners_overlap(b, a, true));
            result
        };
        let mapped = "[::ffff:0.0.0.0]:8443";
        assert!(overlaps(mapped, "127.0.0.1:8443"));
        assert!(overlaps(mapped, "[::ffff:127.0.0.1]:8443"));
        assert!(!overlaps(mapped, "[::1]:8443"));
        assert!(overlaps("[::1%1]:8443", "[::1%2]:8443"));
        assert!(!overlaps("[fe80::1%1]:8443", "[fe80::1%2]:8443"));
    }

    #[test]
    fn carrier_congestion_policy() {
        use wssmux_transport::CarrierCongestion::*;
        assert_eq!(carrier_congestion(None).unwrap(), Auto);
        assert_eq!(carrier_congestion(Some("auto")).unwrap(), Auto);
        assert_eq!(carrier_congestion(Some("system")).unwrap(), System);
        assert!(carrier_congestion(Some("bbr2")).is_err());
        #[cfg(not(target_os = "linux"))]
        for name in ["bbr", "cubic"] {
            assert!(carrier_congestion(Some(name)).is_err());
        }
    }
    #[cfg(unix)]
    #[test]
    fn certificate_stamp_detects_atomic_replacement_and_permission_repair() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("wssmux-cert-stamp-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let cert = dir.join("cert");
        let key = dir.join("key");
        fs::write(&cert, b"cert").unwrap();
        fs::write(&key, b"key").unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
        let mut file: File =
            toml::from_str("role='server'\nhub='127.0.0.1:8443'\ntoken_file='token'").unwrap();
        file.cert = Some(cert.to_str().unwrap().to_owned());
        file.key = Some(key.to_str().unwrap().to_owned());
        let before = file.certificate_stamp().unwrap().unwrap();
        let replacement = dir.join("replacement");
        fs::write(&replacement, b"cert").unwrap();
        fs::rename(&replacement, &cert).unwrap();
        let replaced = file.certificate_stamp().unwrap().unwrap();
        assert_ne!(before, replaced);
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
        let mut repaired = file.certificate_stamp().unwrap().unwrap();
        assert_eq!(repaired[1].mode & 0o777, 0o600);
        // Reproduce filesystems where both chmod calls land on one tick.
        repaired[1].changed = replaced[1].changed;
        assert_ne!(replaced, repaired);
        fs::remove_file(&key).unwrap();
        assert_eq!(file.certificate_stamp(), Some(Err(ReloadFailure::KeyRead)));
        fs::remove_file(&cert).unwrap();
        assert_eq!(
            file.certificate_stamp(),
            Some(Err(ReloadFailure::CertificateMetadata))
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn private_key_read_errors_have_safe_categories() {
        let missing = read_private_key("").unwrap_err();
        assert!(matches!(
            missing.downcast_ref::<KeyFailure>(),
            Some(KeyFailure::Read)
        ));
        let path = std::env::temp_dir().join(format!("wssmux-key-reason-{}", std::process::id()));
        fs::write(&path, b"invalid key").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            let error = read_private_key(path.to_str().unwrap()).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<KeyFailure>(),
                Some(KeyFailure::Permissions)
            ));
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let error = read_private_key(path.to_str().unwrap()).unwrap_err();
        fs::remove_file(path).unwrap();
        assert!(matches!(
            error.downcast_ref::<KeyFailure>(),
            Some(KeyFailure::Invalid)
        ));
    }

    #[test]
    fn reload_reports_a_read_failure_as_a_fixed_category() {
        let file: File =
            toml::from_str("role='client'\nhub='127.0.0.1:8080'\ntoken_file='token'").unwrap();
        let error = file.reload(Path::new("")).err().unwrap();
        assert_eq!(error, ReloadFailure::Read);
        assert_eq!(error.reason(), "config_read_failed");
    }

    #[test]
    fn wan_profile_respects_explicit_limits() {
        let parse = |role: &str, opts: &str| -> Result<File> {
            let mut f: File = toml::from_str(&format!(
                "role='{role}'\nhub='127.0.0.1:8443'\ntoken_file='token'\nmanual_tuning=true\nlossy_wan=true\n{opts}"
            ))?;
            f.apply_wan()?;
            Ok(f)
        };
        assert_eq!(parse("client", "").unwrap().pool, Some(8));
        assert_eq!(parse("client", "pool=3").unwrap().pool, Some(3));
        let client = parse("client", "sessions=2").unwrap();
        assert_eq!(client.pool, Some(2));
        assert_eq!(client.version.as_deref(), Some("2"));
        assert_eq!(client.stripe, Some(true));
        let server = parse("server", "version='auto'").unwrap();
        assert_eq!(server.load_aware, Some(true));
        assert_eq!(server.stripe_adaptive, Some(true));
        assert_eq!(server.stripe_first, Some(true));
        assert_eq!(
            parse("server", "stripe_first=true").unwrap().stripe_first,
            Some(true)
        );
        assert_eq!(
            parse("server", "stripe_first=false").unwrap().stripe_first,
            Some(false)
        );
        assert_eq!(
            parse("server", "stripe=false").unwrap().stripe_adaptive,
            Some(false)
        );
        assert_eq!(
            parse("server", "stripe_adaptive=false")
                .unwrap()
                .stripe_first,
            None
        );
        assert!(parse("client", "version='1'").is_err());
        assert_eq!(parse("server", "").unwrap().wan_cold_burst, Some(true));
        assert_eq!(
            parse("server", "wan_cold_burst=false")
                .unwrap()
                .wan_cold_burst,
            Some(false)
        );
        assert!(parse("client", "wan_cold_burst=true").is_err());
    }
    #[test]
    fn workers_support_auto_and_explicit_counts() {
        let parse = |value: &str| -> Result<usize> {
            let config =
                format!("role='client'\nhub='127.0.0.1:8443'\ntoken_file='token'\n{value}");
            let file: File = toml::from_str(&config)?;
            tuning::Settings {
                workers: file.workers,
                ..Default::default()
            }
            .detect()
            .map(|plan| plan.workers)
        };
        assert_eq!(parse("").unwrap(), parse("workers='auto'").unwrap());
        for n in [1, 2, 4, 6, 8, 128] {
            assert_eq!(parse(&format!("workers={n}")).unwrap(), n);
        }
        assert!(parse("workers='auto'").is_ok());
        for v in ["0", "129", "-1", "'4'", "'other'", "true", "1.5"] {
            assert!(parse(&format!("workers={v}")).is_err());
        }
    }

    #[test]
    fn regression_pin_requires_only_hex_digits() {
        assert_eq!(parse_pin(&"aF".repeat(32)).unwrap(), [0xaf; 32]);
        assert!(parse_pin(&"+a".repeat(32)).is_err());
        assert!(parse_pin(&format!("{}+1", "00".repeat(31))).is_err());
    }

    #[test]
    fn reject_invalid_inputs() {
        assert_eq!(parse_pin(&"aa".repeat(32)).unwrap(), [170; 32]);
        assert!(parse_pin(&"zz".repeat(32)).is_err());
        assert!(valid_target("8080"));
        assert!(!valid_target("example.org:0"));
        assert!(!valid_target("udp://127.0.0.1:53"));
        assert!(!valid_target("localhost:80|"));
        assert!(valid_target("localhost:80|[::1]:80"));
    }

    #[test]
    fn local_aliases_preserve_exact_keys_without_dns_wire_limits() {
        for host in ["my_app.local.".to_owned(), "x".repeat(64), "a.".repeat(128)] {
            let target = format!("80|{host}:443");
            assert_eq!(normalize_target(&target).unwrap(), target);
        }
        for bad in [":80", "abc def:80", "host/name:443", "bad:0"] {
            assert!(normalize_target(bad).is_err());
        }
    }

    #[test]
    fn backend_ports_require_unsigned_decimal_digits() {
        for target in [
            "+80",
            "localhost:+80",
            "127.0.0.1:+80",
            "[::1]:+80",
            "loopback4(+80)",
            "80|localhost:+443",
            "loopback4(0)",
            "65536",
        ] {
            assert!(normalize_target(target).is_err(), "{target}");
        }
        for target in ["1", "00080", "localhost:65535", "[::1]:443|127.0.0.1:80"] {
            assert_eq!(normalize_target(target).unwrap(), target);
        }
        assert_eq!(
            normalize_target("loopback4(080)").unwrap(),
            "127.0.0.1:80|127.0.0.2:80|127.0.0.3:80|127.0.0.4:80"
        );
    }
    #[test]
    fn mapped_routes_share_ipv4_slots_but_preserve_ports_and_ipv6_scopes() {
        let primary: SocketAddr = "192.0.2.1:443".parse().unwrap();
        let alias = "[::ffff:192.0.2.1]:443".parse().unwrap();
        let expected = [
            "192.0.2.1:443",
            "192.0.2.1:444",
            "[fe80::1%1]:443",
            "[fe80::1%2]:443",
        ]
        .map(|s| s.parse::<SocketAddr>().unwrap());
        for hub in [primary, alias] {
            let peers = addresses(hub,
                "::ffff:192.0.2.1, 192.0.2.1, [::ffff:192.0.2.1]:444, 192.0.2.1:444, [fe80::1%1]:443, [fe80::1%2]:443"
            ).unwrap();
            assert_eq!(peers, expected);
        }
        let mut backups = (2..=32).map(|i| format!("192.0.2.{i}")).collect::<Vec<_>>();
        backups.push("::ffff:192.0.2.1".into());
        assert_eq!(addresses(primary, &backups.join(",")).unwrap().len(), 32);
        backups.push("192.0.2.33".into());
        assert!(addresses(primary, &backups.join(",")).is_err());
    }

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

    #[test]
    fn validity_uses_the_leaf_and_handles_both_time_boundaries() {
        let expired = include_bytes!("../../fixtures/pki/expired.der");
        let valid = include_bytes!("../../fixtures/pki/valid.der");
        let now = 1_800_000_000;
        let chain = [
            CertificateDer::from(valid.as_slice()),
            CertificateDer::from(expired.as_slice()),
        ];
        let end = leaf_expiry(&chain, now).unwrap();
        assert_eq!(leaf_expiry(&chain, end).unwrap(), end);
        assert_eq!(
            leaf_expiry(&chain, end + 1).unwrap_err().to_string(),
            "server certificate has expired"
        );
        assert_eq!(
            leaf_expiry(&chain, 1).unwrap_err().to_string(),
            "server certificate is not yet valid"
        );
        assert!(leaf_expiry(&[chain[1].clone(), chain[0].clone()], now).is_err());
        assert!(leaf_expiry(&[], now).is_err());
        assert!(leaf_expiry(&[CertificateDer::from(&[0u8; 3][..])], now).is_err());
    }

    #[test]
    fn pem_comments_and_key_attributes_preserve_der_material() {
        let cert = include_bytes!("../../fixtures/pki/root.pem");
        let cert_der = include_bytes!("../../fixtures/pki/root.der");
        let prefixed = [b"# certificate with a preamble\r\n".as_slice(), cert].concat();
        assert_eq!(certs(prefixed).unwrap()[0].as_ref(), cert_der);

        let key = include_bytes!("../../fixtures/pki/valid.key");
        let der = include_bytes!("../../fixtures/pki/valid-key.der");
        let prefixed = [
            b"Bag Attributes\r\nfriendlyName: server\r\n".as_slice(),
            key,
        ]
        .concat();
        assert_eq!(private_key(prefixed).unwrap().secret_der(), der);
        assert_eq!(private_key(der.to_vec()).unwrap().secret_der(), der);
    }

    #[test]
    fn ca_bundle_keeps_usable_entries_and_rejects_empty_trust() {
        let root = include_bytes!("../../fixtures/pki/root.pem");
        let root_der = include_bytes!("../../fixtures/pki/root.der");
        let malformed = b"-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n";
        let invalid = b"-----BEGIN CERTIFICATE-----\nMAMCAQA=\n-----END CERTIFICATE-----\n";
        let bundle = [
            b"# comments are allowed\n".as_slice(),
            malformed,
            invalid,
            root,
        ]
        .concat();
        assert_eq!(root_store(bundle.clone()).unwrap().len(), 1);
        assert!(certs(bundle).is_err());
        assert_eq!(root_store(root_der.to_vec()).unwrap().len(), 1);
        assert!(root_store(invalid.to_vec()).is_err());
        assert!(root_store(Vec::new()).is_err());
    }
}

#[test]
fn wan9_replaces_old_tuning_on_both_roles() {
    for role in ["server", "client"] {
        for options in [
            "",
            "version='1'\nlossy_wan=false\nwan_fast=false\nstripe=false\nstripe_upload=false",
            "workers=1\nsessions=2\npool=1\nadaptive_pacing=false\nresume_read_timeout=19",
        ] {
            let mut f: File = toml::from_str(&format!(
                "role='{role}'\nhub='127.0.0.1:1234'\ntoken_file='token'\nlimit=123\n{options}"
            ))
            .unwrap();
            f.apply_wan().unwrap();
            assert_eq!(f.limit, Some(123));
            assert_eq!(f.version.as_deref(), Some("2"));
            assert_eq!(f.sessions, Some(26));
            assert_eq!(f.pool, (role == "client").then_some(24));
            assert_eq!(f.wan_fast, Some(true));
            assert_eq!(f.adaptive_pacing, Some(true));
            assert_eq!(f.adaptive_scheduler, Some(true));
            assert_eq!(f.stripe_upload, Some(true));
            assert_eq!(f.resume_read_timeout, Some(7));
            assert!(matches!(f.workers, Some(tuning::Setting::Auto)));
            if role == "server" {
                assert_eq!(f.wan_cold_burst, Some(false));
                assert_eq!(f.stripe_adaptive, Some(true));
            }
        }
    }
}

#[test]
fn wsmux_fleet_profile_overrides_legacy_counts_unless_manual() {
    for role in ["client", "server"] {
        for manual in [false, true] {
            let mut file: File = toml::from_str(&format!(
                "role='{role}'\nprotocol='wsmux'\nhub='127.0.0.1:1234'\ntoken_file='token'\nsessions=4\nmanual_tuning={manual}"
            )).unwrap();
            let client = role == "client";
            file.pool = client.then_some(2);
            file.apply_wan().unwrap();
            assert_eq!(file.sessions, Some(if manual { 4 } else { 26 }));
            assert_eq!(file.pool, client.then_some(if manual { 2 } else { 24 }));
            assert_ne!(file.control_resume, Some(true));
        }
    }
}

#[test]
fn manual_tuning_allows_legacy_peers() {
    let mut f: File = toml::from_str(
        "role='client'\nhub='127.0.0.1:1234'\ntoken_file='token'\nmanual_tuning=true\nversion='1'\npool=1",
    )
    .unwrap();
    f.apply_wan().unwrap();
    assert_eq!(f.version.as_deref(), Some("1"));
    assert_eq!(f.pool, Some(1));
    assert_eq!(f.wan_fast, None);
}
