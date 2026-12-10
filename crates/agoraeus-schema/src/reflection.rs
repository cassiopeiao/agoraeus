use std::collections::HashSet;

use crate::encoder::encode_reflection;
use crate::meta::{FieldType, Schema, SchemaType, ValueType};

/// Builds the reflection handshake for a schema root.
pub fn build_handshake(root: SchemaType) -> Vec<u8> {
    let mut seen = HashSet::new();
    let mut types = Vec::new();
    discover(root, &mut seen, &mut types);
    // Subclasses that only appear as values inside a heterogeneous collection
    // are not reachable through field metadata. Advertise every registered
    // type so the client can instantiate them when their TYPE_ID appears.
    for ty in SchemaType::all() {
        discover(ty, &mut seen, &mut types);
    }
    encode_reflection(&types, root.id)
}

pub fn build_handshake_for<T: Schema>() -> Vec<u8> {
    build_handshake(SchemaType::of::<T>())
}

fn discover(ty: SchemaType, seen: &mut HashSet<u32>, out: &mut Vec<SchemaType>) {
    if seen.contains(&ty.id) {
        return;
    }

    // Parent types must be registered before their children.
    if let Some(parent) = ty.parent() {
        discover(parent, seen, out);
    }

    if !seen.insert(ty.id) {
        return;
    }
    out.push(ty);

    for index in 0..(ty.field_count)() {
        let meta = (ty.field_meta)(index);
        match meta.field_type {
            FieldType::Primitive(_) => {}
            FieldType::Ref(child) => discover(child, seen, out),
            FieldType::Array(child)
            | FieldType::Map(child)
            | FieldType::Set(child)
            | FieldType::Collection(child) => {
                if let ValueType::Ref(child) = child {
                    discover(child, seen, out);
                }
            }
        }
    }
}
