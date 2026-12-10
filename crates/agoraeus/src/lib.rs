//! Facade crate for the `agoraeus` Colyseus-compatible server stack.
//!
//! The facade keeps the transport layer replaceable:
//!
//! - [`core`] — rooms, matchmaking, seat reservations and Redis presence
//! - [`schema`] — `#[derive(Schema)]`, collections and binary encoding
//! - [`protocol`] — Colyseus wire protocol and msgpack codec
//! - [`client`] — native Rust client
//! - `axum` — HTTP/WebSocket transport, enabled by default
//!
//! Disable default features to use the runtime without an HTTP integration:
//!
//! ```toml
//! agoraeus = { version = "0.1.0", default-features = false }
//! ```
//!
//! Then enable the transport that fits the application. The `axum` feature is
//! currently the only shipped transport; additional integrations can be added
//! without changing the `core`, `schema`, `protocol` or `client` modules.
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

/// Common traits and types for application code.
pub mod prelude {
    pub use crate::core::{
        Client, ClientInfo, JoinError, MessageType, RequestError, RequestOutcome, Room,
        RoomContext, RoomControl, Value,
    };
    pub use crate::schema::{Schema, SchemaType};

    #[cfg(feature = "axum")]
    pub use crate::axum::Server;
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
