//! HTTP/3 and WebTransport transport for [`agoraeus_axum`].
//!
//! Colyseus' h3 transport serves the matchmaking API over HTTPS and room
//! traffic over WebTransport on the same port. This crate mirrors that layout
//! and speaks the official `@colyseus/h3-transport` wire protocol.

#![forbid(unsafe_code)]

mod transport;

pub use transport::{H3Error, H3Server};
