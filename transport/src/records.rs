use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

// Keep the hint on the existing socket, without duplicating descriptors.
pub(super) struct RecordIo {
    pub socket: TcpStream,
    #[cfg(target_os = "linux")]
    pub managed: bool,
}

impl From<TcpStream> for RecordIo {
    fn from(socket: TcpStream) -> Self {
        Self {
            socket,
            #[cfg(target_os = "linux")]
            managed: false,
        }
    }
}

impl AsyncRead for RecordIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        #[cfg(target_os = "linux")]
        let start = buf.filled().len();
        let result = Pin::new(&mut self.socket).poll_read(cx, buf);
        #[cfg(target_os = "linux")]
        if self.managed && matches!(result, Poll::Ready(Ok(()))) {
            // A small flight can stall behind a delayed ACK before a full
            // TLS record is available. Avoid a syscall on full bulk reads.
            if (1..=4096).contains(&(buf.filled().len() - start)) {
                let _ = socket2::SockRef::from(&self.socket).set_tcp_quickack(true);
            }
        }
        result
    }
}

impl AsyncWrite for RecordIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, bytes)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
