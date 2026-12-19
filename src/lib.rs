//! A passive IP endpoint for transparent relays.
//!
//! The host owns the interface, a monotonic clock and the event loop. Give
//! each interface a [`Stack`]. Feed complete IP frames into [`Stack::input`],
//! drain [`Output::packets`] before reusing the output, and service ready
//! streams and timers with [`Stack::poll`]. See `examples/echo.rs`.
//!
//! No device, route, DNS, socket or runtime is created by the stack.
//! The default `tokio` feature adds async stream I/O and [`Stack`]'s async
//! wait method. Nonblocking I/O and explicit time work with either build.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod fragments;
mod icmp;
mod ip;
mod offload;
mod stack;
mod tcp;
mod udp;

pub use icmp::icmp_quote;
pub use ip::control_peer;
pub use ipnet::IpNet;
pub use offload::{Checksum, RxOffload, TcpGso};
pub use stack::{Incoming, Stack};
pub use tcp::{Chunk, Limits, Link, Output, Packet, Relay, SegmentWriter, Stream, UploadMode};
pub use udp::{Datagram, UdpSender, udp_inner_mtu};

#[cfg(test)]
mod tests;
