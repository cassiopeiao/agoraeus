//! Runtime, room actor, matchmaking and Redis presence for `agoraeus`.
//!
//! Each room runs in its own Tokio task and owns its state; commands arrive
//! through an mpsc queue, so room state is mutated without locks. The
//! [`Room`] trait exposes lifecycle hooks, message/request handlers and typed
//! input handling. [`MatchMaker`] reserves seats and can use a
//! [`RedisBackend`] for multi-process matchmaking.

#![forbid(unsafe_code)]

pub mod client;
pub mod input;
mod matchmaker;
#[cfg(feature = "redis")]
pub mod redis;
pub mod room;

pub use agoraeus_protocol::MessageType;
pub use agoraeus_protocol::msgpack::Value;
pub use async_trait::async_trait;
pub use client::{Client, Outbound};
pub use input::{InputBuffer, InputDecoder, InputFrame, InputOptions, InputValue};
pub use matchmaker::{
    MatchMakeError, MatchMaker, Reservation, RoomFactory, RoomFilter, RoomListing, Seat,
};
#[cfg(feature = "redis")]
pub use redis::{RedisBackend, RedisError};
pub use room::{
    ClientInfo, JoinError, RequestError, RequestOutcome, Room, RoomContext, RoomControl,
    RoomHandle, spawn_room,
};
