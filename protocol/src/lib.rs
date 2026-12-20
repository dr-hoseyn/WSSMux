//! Allocation-free protocol primitives for the integrated Go WSSMux dialect.
#![no_std]
#![forbid(unsafe_code)]
mod flow;
mod frame;
mod negotiation;
pub use flow::*;
pub use frame::*;
pub use negotiation::*;
