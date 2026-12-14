//! Colyseus-compatible Rust server stack.
//!
//! The transport layer is replaceable:
//!
//! - [`core`] — rooms, matchmaking, seat reservations and Redis presence
//! - [`schema`] — `#[derive(Schema)]`, collections and binary encoding
//! - [`protocol`] — Colyseus wire protocol and msgpack codec
//! - [`client`] — native Rust client
//! - `axum` — HTTP/WebSocket transport, enabled by default
//! - `h3` — HTTPS + WebTransport transport (optional)
//!
//! Disable default features to use the runtime without an HTTP integration:
//!
//! ```toml
//! agoraeus = { version = "0.1.1", default-features = false }
//! ```
//!
//! Then enable the transport that fits the application:
//!
//! ```toml
//! agoraeus = { version = "0.1.1", features = ["h3"] }
//! ```
#![forbid(unsafe_code)]

/// Room runtime, matchmaking, seat reservations and Redis presence.
pub mod core {
    pub use agoraeus_core::*;
}

/// Colyseus Schema v5-compatible schema and encoding.
pub mod schema {
    pub use agoraeus_schema::*;
}

/// Colyseus wire protocol and msgpack codec.
pub mod protocol {
    pub use agoraeus_protocol::*;
}

/// Native Rust client.
pub mod client {
    pub use agoraeus_client::*;
}

/// axum HTTP and WebSocket transport.
#[cfg(feature = "axum")]
pub mod axum {
    pub use agoraeus_axum::*;
}

/// HTTP/3 and WebTransport transport.
#[cfg(feature = "h3")]
pub mod h3 {
    pub use agoraeus_h3_axum::*;
}

/// Common traits and types for application code.
pub mod prelude {
    pub use crate::core::{
        Client, ClientInfo, JoinError, MessageType, RequestError, RequestOutcome, Room,
        RoomContext, RoomControl, Value, async_trait,
    };
    pub use crate::schema::{Schema, SchemaType};

    #[cfg(feature = "axum")]
    pub use crate::axum::Server;
    #[cfg(feature = "h3")]
    pub use crate::h3::H3Server;
}

#[cfg(test)]
mod tests {
    #[test]
    fn facade_reexports_compile() {
        let _ = crate::core::MessageType::String("chat".into());
        let _ = crate::protocol::ROOM_STATE;
        let _ = crate::schema::SchemaType::of::<TestSchema>();
        #[cfg(feature = "axum")]
        let _ = crate::axum::Server::new();
    }

    #[derive(crate::schema::Schema)]
    struct TestSchema {
        value: u32,
    }
}
