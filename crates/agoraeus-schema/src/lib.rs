//! Colyseus Schema v5-compatible schema, collections and binary encoding.
//!
//! This crate provides the `#[derive(Schema)]` macro, reflection metadata,
//! `ArraySchema`/`MapSchema`/`SetSchema`/`CollectionSchema` containers, and the
//! full-state, delta-patch and reflection encoders used by `agoraeus-core`.
//!
//! Existing Colyseus clients can decode state produced by this crate; the
//! wire format follows `@colyseus/schema` 5.x, including stable reference ids
//! across patch frames.

#![forbid(unsafe_code)]

pub mod collections;
pub mod decode;
mod encoder;
pub mod meta;
pub mod patch;
pub mod reflection;
pub mod value;

pub use agoraeus_derive::Schema;
pub use collections::{ArraySchema, CollectionSchema, MapSchema, SetSchema};
pub use decode::decode_schema_message;
pub use encoder::{encode_full, encode_full_with_ref, encode_reflection};
pub use meta::{
    Collection, CollectionDef, CollectionKind, FieldMeta, FieldType, FieldValue, PrimitiveType,
    Schema, SchemaType, StateValue, ValueType, snapshot_types,
};
pub use patch::{
    CollectionSnapshot, PrimitiveSnapshot, SchemaSnapshot, Snapshot, SnapshotEntry, SnapshotValue,
    capture, encode_patch, encode_snapshot_full,
};
pub use reflection::{build_handshake, build_handshake_for};

/// Re-exported so generated code can refer to a single crate.
pub mod prelude {
    pub use crate::collections::{ArraySchema, CollectionSchema, MapSchema, SetSchema};
    pub use crate::meta::{
        CollectionDef, FieldMeta, FieldType, FieldValue, Schema, SchemaType, StateValue,
    };
    pub use agoraeus_derive::Schema;
}
