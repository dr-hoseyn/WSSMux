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
    let port = stream.get_ref().0.local_addr().map_or(0, |a| a.port());
    let (r, w) = tokio::io::split(stream);
    let mut tx = Tx::new(Output::Tls(w));
    tx.port = port;
    (Rx(Input::Tls(r)), tx)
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

/// Prefer an already available BBR for authenticated Rust data carriers.
/// Reunite the matching TLS halves briefly to borrow the original socket.
/// This keeps pending handshakes and established links at one fd each.
#[cfg(target_os = "linux")]
pub fn tune_data_carrier(rx: Rx, tx: Tx) -> (Rx, Tx) {
    use socket2::SockRef;
    let bbr = bbr_available(|path| std::fs::read_to_string(path));
    let adaptive = std::env::var_os("LAB_GUARD").is_some();
    if !bbr && !adaptive {
        return (rx, tx);
    }
    match (rx, tx) {
        (
            Rx(Input::Tls(r)),
            Tx {
                inner: Output::Tls(w),
                state: State::Open,
                ..
            },
        ) if r.is_pair_of(&w) => {
            let tls = r.unsplit(w);
            let socket = SockRef::from(tls.get_ref().0);
            if bbr && socket.tcp_congestion().is_ok_and(|name| is_cubic(&name)) {
                // A denied or unsupported option must not fail the tunnel.
                let _ = socket.set_tcp_congestion(b"bbr");
            }
            let tuning = if adaptive {
                socket.try_clone().ok()
            } else {
                None
            };
            let (rx, mut tx) = split_secure(tls);
            tx.tuning = tuning;
            (rx, tx)
        }
        pair => pair,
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
    pub port: u16,
    #[cfg(target_os = "linux")]
    tuning: Option<socket2::Socket>,
    inner: Output,
    state: State,
}
impl Tx {
    pub fn backlog(&self, bytes: u32) {
        #[cfg(target_os = "linux")]
        if let Some(socket) = &self.tuning {
            let ok = socket.set_tcp_notsent_lowat(bytes).is_ok();
            eprintln!("LIMIT {} {} {}", self.port, bytes, ok);
        }
        let _ = bytes;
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
            port: 0,
            #[cfg(target_os = "linux")]
            tuning: None,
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
            Output::Tls(w) => {
                let t = std::time::Instant::now();
                let result = ctx.run(w.write(buf)).await;
                let ns = t.elapsed().as_nanos();
                if ns >= 10000000 {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default();
                    eprintln!("TLS {} {} {} w", now.as_micros(), self.port, ns);
                }
                result
            }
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
            Output::Tls(w) => {
                let t = std::time::Instant::now();
                let result = ctx.run(w.flush()).await;
                let ns = t.elapsed().as_nanos();
                if ns >= 10000000 {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default();
                    eprintln!("TLS {} {} {} f", now.as_micros(), self.port, ns);
                }
                result
            }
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
    fn preserve_non_cubic_socket_policy() {
        assert!(is_cubic(b"cubic"));
        assert!(is_cubic(b"cubic\0\0"));
        for name in [b"reno".as_slice(), b"bbr", b"cubic2", b""] {
            assert!(!is_cubic(name));
        }
    }
}
