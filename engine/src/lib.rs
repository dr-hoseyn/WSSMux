//! Runtime and ownership primitives. This library has no network entry point.
#![forbid(unsafe_code)]
pub mod buffer;
pub mod channel;
pub mod config;
#[cfg(feature = "diagnostics")]
pub mod diagnostics;
pub mod io;
pub mod runtime;
pub mod session;

pub use tokio::io::{AsyncRead, AsyncWrite};
pub use wssmux_protocol as protocol;
