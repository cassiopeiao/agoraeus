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

// So `#[derive(Schema)]` also works inside this crate's own tests.
extern crate self as agoraeus_schema;

pub mod collections;
pub mod decode;
mod encoder;
pub mod meta;
pub mod patch;
pub mod reflection;
pub mod value;

pub use agoraeus_derive::Schema;
pub use collections::{
    ArraySchema, CollectionSchema, MapSchema, SchemaArray, SchemaMap, SetSchema,
};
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
    pub use crate::collections::{
        ArraySchema, CollectionSchema, MapSchema, SchemaArray, SchemaMap, SetSchema,
    };
    pub use crate::meta::{
        CollectionDef, FieldMeta, FieldType, FieldValue, Schema, SchemaType, StateValue,
    };
    pub use agoraeus_derive::Schema;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Schema, Clone, Debug)]
    struct Person {
        name: String,
        ping: u32,
    }

    #[derive(Schema, Clone, Debug)]
    #[agoraeus(extends = Person)]
    struct Player {
        #[agoraeus(parent)]
        person: Person,
        score: u32,
    }

    #[derive(Schema)]
    struct Cast {
        members: SchemaMap<Person>,
    }

    #[derive(Schema, Clone, Debug)]
    struct Renamed {
        #[agoraeus(name = "wireName")]
        rust_name: String,
    }

    #[test]
    fn field_name_override_is_used_on_the_wire() {
        assert_eq!(Renamed::field_meta(0).name, "wireName");
        let renamed = Renamed {
            rust_name: "value".to_owned(),
        };
        let bytes = encode_full(&renamed);
        let value = decode_schema_message(SchemaType::of::<Renamed>(), &bytes).unwrap();
        assert_eq!(value["wireName"], "value");
    }

    #[test]
    fn inherited_schema_uses_parent_fields_and_reflection() {
        let player = Player {
            person: Person {
                name: "ada".to_owned(),
                ping: 12,
            },
            score: 99,
        };

        assert_eq!(Player::field_count(), 3);
        assert_eq!(Player::field_meta(0).name, "name");
        assert_eq!(Player::field_meta(1).name, "ping");
        assert_eq!(Player::field_meta(2).name, "score");
        assert_eq!(player.name, "ada");

        let ty = SchemaType::of::<Player>();
        assert_eq!(ty.parent().unwrap().name, "Person");
        assert_eq!(ty.own_field_start(), 2);
        assert_eq!(ty.own_field_count(), 1);

        let bytes = encode_full(&player);
        let value = decode_schema_message(ty, &bytes).unwrap();
        assert_eq!(value["name"], "ada");
        assert_eq!(value["ping"], 12);
        assert_eq!(value["score"], 99);
    }

    #[test]
    fn heterogeneous_map_encodes_actual_subtypes() {
        let mut cast = Cast {
            members: SchemaMap::new(),
        };
        cast.members.set(
            "ada",
            Person {
                name: "ada".to_owned(),
                ping: 12,
            },
        );
        cast.members.set(
            "grace",
            Player {
                person: Person {
                    name: "grace".to_owned(),
                    ping: 7,
                },
                score: 99,
            },
        );

        let ty = SchemaType::of::<Cast>();
        let value = decode_schema_message(ty, &encode_full(&cast)).unwrap();
        assert_eq!(value["members"]["ada"]["name"], "ada");
        assert_eq!(value["members"]["grace"]["name"], "grace");
        assert_eq!(value["members"]["grace"]["score"], 99);
    }
}
