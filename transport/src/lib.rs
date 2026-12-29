#![forbid(unsafe_code)]
//! Ordered TCP and verified TLS. No background driver or application queue.
pub mod tls;
use std::{future::Future, io, net::SocketAddr};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::{TcpListener, TcpStream, tcp},
    runtime::{Builder, Runtime},
};
use tokio_rustls::TlsStream;
pub use wssmux_engine::{
    config::RuntimeConfig,
    runtime::{Deadline, Stop, Supervisor},
};

/// Stage 3's timer-only runtime stays useful for offline consumers.
pub fn runtime(cfg: RuntimeConfig) -> io::Result<Runtime> {
    // With one worker drive IO on the service thread. No cross-thread
    // notification is required for a round trip on a lightly loaded hub.
    let mut builder = if cfg.workers() == 1 {
        Builder::new_current_thread()
    } else {
        let mut builder = Builder::new_multi_thread();
        builder.worker_threads(cfg.workers());
        // The MSVC linker setting in app/build.rs covers the main thread.
        // Debug workers also poll nested TLS and relay futures on their own stacks.
        #[cfg(all(target_env = "msvc", debug_assertions))]
        builder.thread_stack_size(8 * 1024 * 1024);
        // Check for new socket readiness between shorter runs of already
        // runnable relay tasks when multiple carriers are busy.
        if cfg.workers() >= 4 {
            builder.event_interval(16);
        }
        builder
    };
    builder
        .thread_name("wssmux-net")
        .enable_io()
        .enable_time()
        .build()
}

/// A single operation budget can cover connect, handshake and multiple I/O steps.
/// Stop wins a tie. A completed step always reports its progress to the caller.
pub struct Scope {
    stop: Stop,
    limit: Deadline,
}
impl Scope {
    pub fn new(stop: Stop, limit: Deadline) -> Self {
        Self { stop, limit }
    }
    async fn run<T>(&mut self, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        if self.stop.requested() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if self.limit.remaining().is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.stop
            .until(self.limit.run(work))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::Interrupted))?
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }
}

pub struct Listener(TcpListener);
impl Listener {
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        // Mio defaults to 128. A burst can otherwise cause SYN retransmits
        // before application-level admission gets a chance to run.
        let socket = if addr.is_ipv4() {
            tokio::net::TcpSocket::new_v4()?
        } else {
            tokio::net::TcpSocket::new_v6()?
        };
        #[cfg(unix)]
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        socket.listen(4096).map(Self)
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
    /// Read IPV6_V6ONLY from a bound IPv6 listener.
    pub fn only_v6(&self) -> io::Result<bool> {
        socket2::SockRef::from(&self.0).only_v6()
    }
    pub async fn accept(&self, ctx: &mut Scope) -> io::Result<Tcp> {
        Tcp::adopt(ctx.run(self.0.accept()).await?.0)
    }
}

/// A connected socket is consumed once, either as clear TCP or by a TLS handshake.
pub struct Tcp(TcpStream);
impl Tcp {
    pub async fn connect(addr: SocketAddr, ctx: &mut Scope) -> io::Result<Self> {
        Self::adopt(ctx.run(TcpStream::connect(addr)).await?)
    }
    pub fn adopt(socket: TcpStream) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        Ok(Self(socket))
    }
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
    /// Plain application sockets stay inside their relay task. Borrowing
    /// both halves avoids a per-connection Arc and an implicit shutdown
    /// syscall when abandoning a failed carrier. Normal EOF still seals TX.
    pub fn relay_halves(&mut self) -> (tcp::ReadHalf<'_>, tcp::WriteHalf<'_>) {
        self.0.split()
    }
    pub fn split(self) -> (Rx, Tx) {
        let (r, w) = self.0.into_split();
        (Rx(Input::Plain(r)), Tx::new(Output::Plain(w)))
    }
}

/// One operation touches at most one plaintext record's worth of caller storage.
pub const STEP: usize = 16 * 1024;
type Secure = TlsStream<TcpStream>;
fn split_secure(stream: Secure) -> (Rx, Tx) {
    let (r, w) = tokio::io::split(stream);
    (Rx(Input::Tls(r)), Tx::new(Output::Tls(w)))
}
enum Input {
    Plain(tcp::OwnedReadHalf),
    Tls(ReadHalf<Secure>),
}
enum Output {
    Plain(tcp::OwnedWriteHalf),
    Tls(WriteHalf<Secure>),
}

#[cfg(target_os = "linux")]
fn bbr_available(mut read: impl FnMut(&str) -> io::Result<String>) -> bool {
    [
        "/proc/sys/net/ipv4/tcp_allowed_congestion_control",
        "/proc/sys/net/ipv4/tcp_available_congestion_control",
    ]
    .iter()
    .all(|path| read(path).is_ok_and(|list| list.split_whitespace().any(|name| name == "bbr")))
}

#[cfg(target_os = "linux")]
fn is_cubic(name: &[u8]) -> bool {
    // Linux may return a NUL-padded TCP_CA_NAME_MAX buffer.
    name.split(|b| *b == 0).next() == Some(b"cubic")
}

/// Local policy for authenticated, framed data connections only.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CarrierCongestion {
    #[default]
    Auto,
    System,
    Bbr,
    Cubic,
}

// Linux accounts for packet metadata by doubling SO_SNDBUF. Never
// replace a larger autotuning ceiling or an already larger socket.
#[cfg(target_os = "linux")]
fn bbr_send_request(autotune: usize, maximum: usize, current: usize) -> Option<usize> {
    let request = maximum.min(4 << 20);
    (autotune > 0 && request * 2 > autotune.max(current)).then_some(request)
}

#[cfg(target_os = "linux")]
fn raise_bbr_send_budget(socket: &socket2::Socket) -> Option<()> {
    let tcp = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_wmem").ok()?;
    let max = std::fs::read_to_string("/proc/sys/net/core/wmem_max").ok()?;
    let request = bbr_send_request(
        tcp.split_whitespace().nth(2)?.parse().ok()?,
        max.trim().parse().ok()?,
        socket.send_buffer_size().ok()?,
    )?;
    socket.set_send_buffer_size(request).ok()
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn send_budget_respects_larger_host_windows_and_small_caps() {
    assert_eq!(bbr_send_request(4 << 20, 4 << 20, 16384), Some(4 << 20));
    assert_eq!(bbr_send_request(8 << 20, 8 << 20, 16384), None);
    assert_eq!(bbr_send_request(4 << 20, 212992, 16384), None);
    assert_eq!(bbr_send_request(4 << 20, 4 << 20, 8 << 20), None);
}

impl CarrierCongestion {
    fn explicit(self) -> Option<&'static [u8]> {
        match self {
            Self::Auto | Self::System => None,
            Self::Bbr => Some(b"bbr"),
            Self::Cubic => Some(b"cubic"),
        }
    }

    /// Check explicit requests during config validation, without touching host defaults.
    pub fn check(self) -> io::Result<()> {
        let Some(name) = self.explicit() else {
            return Ok(());
        };
        #[cfg(target_os = "linux")]
        {
            use socket2::{Domain, Socket, Type};
            Socket::new(Domain::IPV4, Type::STREAM, None)?.set_tcp_congestion(name)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = name;
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "explicit TCP congestion control requires Linux",
            ))
        }
    }

    #[cfg(target_os = "linux")]
    fn apply(self, socket: &socket2::Socket) -> io::Result<()> {
        if let Some(name) = self.explicit() {
            return socket.set_tcp_congestion(name);
        }
        if self == Self::Auto && socket.tcp_congestion().is_ok_and(|name| is_cubic(&name)) {
            // Keep the historical best-effort behavior for automatic selection.
            let _ = socket.set_tcp_congestion(b"bbr");
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn configure(self, socket: &socket2::Socket, limit: u32) -> io::Result<Option<String>> {
        // Do not override a tighter host-wide limit. Zero inherits the sysctl.
        let inherited = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_notsent_lowat")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok());
        if inherited.is_some_and(|n| n > limit) {
            let _ = socket.set_tcp_notsent_lowat(limit);
        }
        self.apply(socket)?;
        if self == Self::Bbr && limit == 64 * 1024 {
            let _ = raise_bbr_send_budget(socket);
        }
        Ok(socket.tcp_congestion().ok().and_then(|name| {
            let bytes = name.split(|b| *b == 0).next()?;
            Some(std::str::from_utf8(bytes).ok()?.to_owned())
        }))
    }

    /// Reunite matching TLS halves to borrow the original TCP socket, never a duplicate.
    #[cfg(target_os = "linux")]
    pub fn tune(self, rx: Rx, tx: Tx) -> io::Result<(Rx, Tx, Option<String>)> {
        self.tune_with_lowat(rx, tx, 128 * 1024)
    }

    /// A tighter unsent queue still leaves the TCP congestion window in flight.
    #[cfg(target_os = "linux")]
    pub fn tune_with_lowat(
        self,
        rx: Rx,
        tx: Tx,
        limit: u32,
    ) -> io::Result<(Rx, Tx, Option<String>)> {
        use socket2::SockRef;
        let policy = if self == Self::Auto && !bbr_available(|path| std::fs::read_to_string(path)) {
            Self::System
        } else {
            self
        };
        match (rx, tx) {
            (Rx(Input::Plain(r)), tx) => {
                let name = policy.configure(&SockRef::from(r.as_ref()), limit)?;
                Ok((Rx(Input::Plain(r)), tx, name))
            }
            (
                Rx(Input::Tls(r)),
                Tx {
                    inner: Output::Tls(w),
                    state: State::Open,
                },
            ) if r.is_pair_of(&w) => {
                let tls = r.unsplit(w);
                let name = policy.configure(&SockRef::from(tls.get_ref().0), limit)?;
                let (rx, tx) = split_secure(tls);
                Ok((rx, tx, name))
            }
            (rx, tx) if self.explicit().is_none() => Ok((rx, tx, None)),
            _ => Err(io::ErrorKind::InvalidInput.into()),
        }
    }
}

pub struct Rx(Input);
impl Rx {
    /// Larger plain application socket receives for the TCP forwarding path.
    /// The secure carrier retains its record-sized I/O discipline.
    pub async fn read_relay(&mut self, buf: &mut [u8], ctx: &mut Scope) -> io::Result<usize> {
        if buf.is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        match &mut self.0 {
            Input::Plain(r) => ctx.run(r.read(buf)).await,
            Input::Tls(_) => self.read(buf, ctx).await,
        }
    }
    /// Returns zero only at EOF. TLS truncation is propagated as an error.
    pub async fn read(&mut self, buf: &mut [u8], ctx: &mut Scope) -> io::Result<usize> {
        if buf.is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let n = buf.len().min(STEP);
        let buf = &mut buf[..n];
        match &mut self.0 {
            Input::Plain(r) => ctx.run(r.read(buf)).await,
            Input::Tls(r) => ctx.run(r.read(buf)).await,
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    Closing,
    Closed,
    Failed,
}
pub struct Tx {
    inner: Output,
    state: State,
}
impl Tx {
    pub fn is_plain(&self) -> bool {
        matches!(self.inner, Output::Plain(_))
    }

    /// Keep a borrowed replay ring intact until the last byte is accepted.
    pub async fn write_plain_slices(
        &mut self,
        parts: &mut [io::IoSlice<'_>],
        ctx: &mut Scope,
    ) -> io::Result<()> {
        self.ensure_open()?;
        let Output::Plain(w) = &mut self.inner else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let mut left = parts;
        io::IoSlice::advance_slices(&mut left, 0);
        while !left.is_empty() {
            let n = match ctx.run(w.write_vectored(left)).await {
                Ok(0) => return self.checked(Err(io::ErrorKind::WriteZero.into())),
                Ok(n) => n,
                Err(e) => return self.checked(Err(e)),
            };
            io::IoSlice::advance_slices(&mut left, n);
        }
        Ok(())
    }

    pub async fn write_relay(&mut self, buf: &[u8], ctx: &mut Scope) -> io::Result<usize> {
        self.ensure_open()?;
        if buf.is_empty() {
            return Ok(0);
        }
        let Output::Plain(w) = &mut self.inner else {
            return self.write(buf, ctx).await;
        };
        let result = ctx.run(w.write(buf)).await;
        self.checked(match result {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            x => x,
        })
    }
    /// One offer can cover multiple TLS records. The TLS output budget
    /// still applies. The caller must retry the exact unwritten suffix.
    pub async fn write_frame(&mut self, buf: &[u8], ctx: &mut Scope) -> io::Result<usize> {
        self.write_bounded(buf, ctx, 131072).await
    }
    fn new(inner: Output) -> Self {
        Self {
            inner,
            state: State::Open,
        }
    }
    fn ensure_open(&self) -> io::Result<()> {
        if self.state != State::Open {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }
    fn checked<T>(&mut self, r: io::Result<T>) -> io::Result<T> {
        if let Err(e) = &r
            && !matches!(
                e.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::TimedOut
            )
        {
            self.state = State::Failed;
        }
        r
    }
    /// Advance the caller's slice by the reported count. Flush at a message boundary.
    /// On fatal error discard this connection. The peer may have received a prefix.
    pub async fn write(&mut self, buf: &[u8], ctx: &mut Scope) -> io::Result<usize> {
        self.write_bounded(buf, ctx, STEP).await
    }
    async fn write_bounded(
        &mut self,
        buf: &[u8],
        ctx: &mut Scope,
        cap: usize,
    ) -> io::Result<usize> {
        self.ensure_open()?;
        if buf.is_empty() {
            return Ok(0);
        }
        let buf = &buf[..buf.len().min(cap)];
        let r = match &mut self.inner {
            Output::Plain(w) => ctx.run(w.write(buf)).await,
            Output::Tls(w) => ctx.run(w.write(buf)).await,
        };
        self.checked(match r {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            v => v,
        })
    }
    pub async fn flush(&mut self, ctx: &mut Scope) -> io::Result<()> {
        self.ensure_open()?;
        let r = match &mut self.inner {
            Output::Plain(w) => ctx.run(w.flush()).await,
            Output::Tls(w) => ctx.run(w.flush()).await,
        };
        self.checked(r)
    }
    /// Seal admission before polling. A timed-out shutdown can be continued, never reopened.
    pub async fn finish(&mut self, ctx: &mut Scope) -> io::Result<()> {
        match self.state {
            State::Closed => return Ok(()),
            State::Failed => return Err(io::ErrorKind::BrokenPipe.into()),
            _ => self.state = State::Closing,
        }
        let r = match &mut self.inner {
            Output::Plain(w) => ctx.run(w.shutdown()).await,
            Output::Tls(w) => ctx.run(w.shutdown()).await,
        };
        self.checked(r)?;
        self.state = State::Closed;
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod congestion_tests {
    use super::*;

    #[test]
    fn bbr_requires_both_permission_and_availability() {
        for (allowed, available, expected) in [
            ("reno cubic bbr\n", "reno bbr cubic", true),
            ("reno cubic", "reno cubic bbr", false),
            ("bbr", "reno cubic", false),
            ("bbr2", "bbr", false),
        ] {
            let mut lists = [allowed, available].into_iter();
            assert_eq!(
                bbr_available(|_| Ok(lists.next().unwrap().into())),
                expected
            );
        }
        assert!(!bbr_available(|_| Err(
            io::ErrorKind::PermissionDenied.into()
        )));
    }

    #[test]
    fn explicit_congestion_is_per_socket() {
        use socket2::{Domain, Socket, Type};
        let tcp = || Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        let other = tcp();
        let inherited = other.tcp_congestion().unwrap();
        let target = tcp();
        let name = CarrierCongestion::System
            .configure(&target, 128 * 1024)
            .unwrap()
            .unwrap();
        assert_eq!(Some(name.as_bytes()), inherited.split(|b| *b == 0).next());
        for policy in [CarrierCongestion::Cubic, CarrierCongestion::Bbr] {
            let result = policy.apply(&target);
            if policy.check().is_err() {
                assert!(result.is_err());
                continue;
            }
            result.unwrap();
            let current = target.tcp_congestion().unwrap();
            assert_eq!(current.split(|b| *b == 0).next(), policy.explicit());
            CarrierCongestion::System.apply(&target).unwrap();
            assert_eq!(target.tcp_congestion().unwrap(), current);
            assert_eq!(other.tcp_congestion().unwrap(), inherited);
        }
    }

    #[test]
    fn lowat_is_local_to_the_carrier() {
        use socket2::{Domain, Socket, Type};
        let tcp = || Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        let target = tcp();
        let other = tcp();
        let before = other.tcp_notsent_lowat().unwrap();
        CarrierCongestion::System
            .configure(&target, 32 * 1024)
            .unwrap();
        let inherited = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_notsent_lowat")
            .unwrap()
            .trim()
            .parse::<u32>()
            .unwrap();
        if inherited > 32 * 1024 {
            assert_eq!(target.tcp_notsent_lowat().unwrap(), 32 * 1024);
        }
        assert_eq!(other.tcp_notsent_lowat().unwrap(), before);
    }

    #[test]
    fn preserve_non_cubic_socket_policy() {
        assert!(is_cubic(b"cubic"));
        assert!(is_cubic(b"cubic\0\0"));
        for name in [b"reno".as_slice(), b"bbr", b"cubic2", b""] {
            assert!(!is_cubic(name));
        }
    }
}
