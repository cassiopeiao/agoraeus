use std::collections::VecDeque;

use crate::meta::{
    Collection, CollectionKind, FieldType, FieldValue, PrimitiveType, Schema, ValueType,
};

const SWITCH_TO_STRUCTURE: u8 = 255;
const TYPE_ID: u8 = 213;
const ADD: u8 = 128;
const DELETE: u8 = 64;
const CLEAR: u8 = 10;

#[derive(Clone, Debug, PartialEq)]
pub enum PrimitiveSnapshot {
    String(String),
    Number(f64),
    Boolean(bool),
    Int8(i8),
    Uint8(u8),
    Int16(i16),
    Uint16(u16),
    Int32(i32),
    Uint32(u32),
    Int64(i64),
    Uint64(u64),
    Float32(f32),
    Float64(f64),
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub root: SchemaSnapshot,
}

impl PartialEq for Snapshot {
    fn eq(&self, other: &Self) -> bool {
        self.root == other.root
    }
}

#[derive(Clone, Debug)]
pub struct SchemaSnapshot {
    pub ref_id: u64,
    pub type_id: u32,
    pub fields: Vec<Option<SnapshotValue>>,
    pub field_types: Vec<FieldType>,
}

#[derive(Clone, Debug)]
pub struct CollectionSnapshot {
    pub ref_id: u64,
    pub kind: CollectionKind,
    pub declared: ValueType,
    pub entries: Vec<SnapshotEntry>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotEntry {
    pub index: usize,
    pub key: Option<String>,
    pub value: SnapshotValue,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SnapshotValue {
    Primitive(PrimitiveSnapshot),
    Schema(SchemaSnapshot),
    Collection(CollectionSnapshot),
}

impl PartialEq for SchemaSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.ref_id == other.ref_id && self.type_id == other.type_id && self.fields == other.fields
    }
}

impl PartialEq for CollectionSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.ref_id == other.ref_id && self.kind == other.kind && self.entries == other.entries
    }
}

struct Alloc {
    next_ref: u64,
}

impl Alloc {
    fn allocate(&mut self) -> u64 {
        self.next_ref += 1;
        self.next_ref
    }
}

/// Captures the live room state into an owned snapshot. Existing nodes are
/// matched by their position in the previous snapshot so their ref ids stay
/// stable between frames.
pub fn capture(root: &dyn Schema, next_ref: u64, previous: Option<&Snapshot>) -> (Snapshot, u64) {
    let mut alloc = Alloc { next_ref };
    let root_snapshot = capture_schema(root, previous.map(|value| &value.root), &mut alloc);
    (
        Snapshot {
            root: root_snapshot,
        },
        alloc.next_ref,
    )
}

fn capture_schema(
    node: &dyn Schema,
    previous: Option<&SchemaSnapshot>,
    alloc: &mut Alloc,
) -> SchemaSnapshot {
    let schema_type = node.schema_type();
    let ref_id = match previous {
        Some(previous) if previous.type_id == schema_type.id => previous.ref_id,
        _ => alloc.allocate(),
    };
    let mut fields = Vec::with_capacity((schema_type.field_count)());
    let mut field_types = Vec::with_capacity((schema_type.field_count)());
    for index in 0..(schema_type.field_count)() {
        let meta = (schema_type.field_meta)(index);
        field_types.push(meta.field_type);
        let previous_field = previous
            .and_then(|value| value.fields.get(index))
            .and_then(|value| value.as_ref());
        fields.push(capture_value(
            node.get_field(index),
            Some(meta.field_type),
            previous_field,
            alloc,
        ));
    }
    SchemaSnapshot {
        ref_id,
        type_id: schema_type.id,
        fields,
        field_types,
    }
}

fn capture_value(
    value: FieldValue<'_>,
    declared: Option<FieldType>,
    previous: Option<&SnapshotValue>,
    alloc: &mut Alloc,
) -> Option<SnapshotValue> {
    match value {
        FieldValue::Empty => None,
        FieldValue::String(value) => Some(SnapshotValue::Primitive(PrimitiveSnapshot::String(
            value.to_owned(),
        ))),
        FieldValue::Number(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Number(value)))
        }
        FieldValue::Boolean(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Boolean(value)))
        }
        FieldValue::Int8(value) => Some(SnapshotValue::Primitive(PrimitiveSnapshot::Int8(value))),
        FieldValue::Uint8(value) => Some(SnapshotValue::Primitive(PrimitiveSnapshot::Uint8(value))),
        FieldValue::Int16(value) => Some(SnapshotValue::Primitive(PrimitiveSnapshot::Int16(value))),
        FieldValue::Uint16(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Uint16(value)))
        }
        FieldValue::Int32(value) => Some(SnapshotValue::Primitive(PrimitiveSnapshot::Int32(value))),
        FieldValue::Uint32(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Uint32(value)))
        }
        FieldValue::Int64(value) => Some(SnapshotValue::Primitive(PrimitiveSnapshot::Int64(value))),
        FieldValue::Uint64(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Uint64(value)))
        }
        FieldValue::Float32(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Float32(value)))
        }
        FieldValue::Float64(value) => {
            Some(SnapshotValue::Primitive(PrimitiveSnapshot::Float64(value)))
        }
        FieldValue::Ref(child) => {
            let previous = match previous {
                Some(SnapshotValue::Schema(value)) => Some(value),
                _ => None,
            };
            Some(SnapshotValue::Schema(capture_schema(
                child, previous, alloc,
            )))
        }
        FieldValue::Collection(collection) => {
            let previous = match previous {
                Some(SnapshotValue::Collection(value)) => Some(value),
                _ => None,
            };
            let declared = declared
                .and_then(FieldType::child)
                .unwrap_or(ValueType::Primitive(PrimitiveType::String));
            Some(SnapshotValue::Collection(capture_collection(
                collection, declared, previous, alloc,
            )))
        }
    }
}

fn capture_collection(
    collection: &dyn Collection,
    declared: ValueType,
    previous: Option<&CollectionSnapshot>,
    alloc: &mut Alloc,
) -> CollectionSnapshot {
    let kind = collection.kind();
    let ref_id = match previous {
        Some(previous) if previous.kind == kind => previous.ref_id,
        _ => alloc.allocate(),
    };
    let mut entries = Vec::with_capacity(collection.len());
    collection.for_each(&mut |index, key, value| {
        let previous_value = previous.and_then(|previous| match kind {
            CollectionKind::Map => previous
                .entries
                .iter()
                .find(|entry| entry.key.as_deref() == key)
                .map(|entry| &entry.value),
            _ => previous.entries.get(index).map(|entry| &entry.value),
        });
        if let Some(value) =
            capture_value(value, Some(declared.as_field_type()), previous_value, alloc)
        {
            entries.push(SnapshotEntry {
                index,
                key: key.map(str::to_owned),
                value,
            });
        }
    });
    CollectionSnapshot {
        ref_id,
        kind,
        declared,
        entries,
    }
}

/// Encodes a full `ROOM_STATE` body from a snapshot, using the snapshot's
/// already-stable ref ids.
pub fn encode_snapshot_full(snapshot: &Snapshot) -> Vec<u8> {
    let mut out = Vec::new();
    let mut queue = VecDeque::new();
    encode_schema_full_fields(&snapshot.root, &mut out, &mut queue);
    flush_full(&mut out, &mut queue);
    out
}

enum FullTask<'a> {
    Schema(&'a SchemaSnapshot),
    Collection(&'a CollectionSnapshot),
}

fn flush_full<'a>(out: &mut Vec<u8>, queue: &mut VecDeque<FullTask<'a>>) {
    while let Some(task) = queue.pop_front() {
        match task {
            FullTask::Schema(schema) => {
                if schema.fields.iter().all(Option::is_none) {
                    continue;
                }
                out.push(SWITCH_TO_STRUCTURE);
                write_number(out, schema.ref_id as f64);
                encode_schema_full_fields(schema, out, queue);
            }
            FullTask::Collection(collection) => {
                if collection.entries.is_empty() {
                    continue;
                }
                out.push(SWITCH_TO_STRUCTURE);
                write_number(out, collection.ref_id as f64);
                for entry in &collection.entries {
                    write_entry(out, collection, entry, queue);
                }
            }
        }
    }
}

fn encode_schema_full_fields<'a>(
    schema: &'a SchemaSnapshot,
    out: &mut Vec<u8>,
    queue: &mut VecDeque<FullTask<'a>>,
) {
    for (index, field) in schema.fields.iter().enumerate() {
        let Some(value) = field else { continue };
        out.push(ADD | index as u8);
        write_value(out, value, schema.field_types[index], queue);
    }
}

fn write_entry<'a>(
    out: &mut Vec<u8>,
    collection: &'a CollectionSnapshot,
    entry: &'a SnapshotEntry,
    queue: &mut VecDeque<FullTask<'a>>,
) {
    out.push(ADD);
    write_number(out, entry.index as f64);
    if collection.kind == CollectionKind::Map {
        write_string(out, entry.key.as_deref().unwrap_or_default());
    }
    write_value(
        out,
        &entry.value,
        collection.declared.as_field_type(),
        queue,
    );
}

fn write_value<'a>(
    out: &mut Vec<u8>,
    value: &'a SnapshotValue,
    declared: FieldType,
    queue: &mut VecDeque<FullTask<'a>>,
) {
    match value {
        SnapshotValue::Primitive(value) => write_primitive(out, value),
        SnapshotValue::Schema(schema) => {
            write_number(out, schema.ref_id as f64);
            if let FieldType::Ref(declared) = declared {
                if declared.id != schema.type_id {
                    out.push(TYPE_ID);
                    write_number(out, schema.type_id as f64);
                }
            }
            queue.push_back(FullTask::Schema(schema));
        }
        SnapshotValue::Collection(collection) => {
            write_number(out, collection.ref_id as f64);
            queue.push_back(FullTask::Collection(collection));
        }
    }
}

/// Encodes a `ROOM_STATE_PATCH` body between two snapshots. The root schema's
/// refs are stable, so the client can apply the operations to its live state.
pub fn encode_patch(old: &Snapshot, new: &Snapshot) -> Vec<u8> {
    let mut out = Vec::new();
    let mut queue = VecDeque::new();
    diff_schema(&old.root, &new.root, &mut out, &mut queue);
    flush_patch(&mut out, &mut queue);
    out
}

enum PatchTask<'a> {
    SchemaFull(&'a SchemaSnapshot),
    SchemaDiff(&'a SchemaSnapshot, &'a SchemaSnapshot),
    CollectionFull(&'a CollectionSnapshot),
    CollectionDiff(&'a CollectionSnapshot, &'a CollectionSnapshot),
}

fn flush_patch<'a>(out: &mut Vec<u8>, queue: &mut VecDeque<PatchTask<'a>>) {
    while let Some(task) = queue.pop_front() {
        match task {
            PatchTask::SchemaFull(schema) => {
                if schema.fields.iter().all(Option::is_none) {
                    continue;
                }
                out.push(SWITCH_TO_STRUCTURE);
                write_number(out, schema.ref_id as f64);
                for (index, field) in schema.fields.iter().enumerate() {
                    let Some(value) = field else { continue };
                    out.push(ADD | index as u8);
                    write_patch_value(out, value, schema.field_types[index], queue);
                }
            }
            PatchTask::SchemaDiff(old, new) => {
                out.push(SWITCH_TO_STRUCTURE);
                write_number(out, new.ref_id as f64);
                diff_schema(old, new, out, queue);
            }
            PatchTask::CollectionFull(collection) => {
                if collection.entries.is_empty() {
                    continue;
                }
                out.push(SWITCH_TO_STRUCTURE);
                write_number(out, collection.ref_id as f64);
                for entry in &collection.entries {
                    write_entry_patch(out, collection, entry, queue);
                }
            }
            PatchTask::CollectionDiff(old, new) => {
                out.push(SWITCH_TO_STRUCTURE);
                write_number(out, new.ref_id as f64);
                diff_collection(old, new, out, queue);
            }
        }
    }
}

fn diff_schema<'a>(
    old: &'a SchemaSnapshot,
    new: &'a SchemaSnapshot,
    out: &mut Vec<u8>,
    queue: &mut VecDeque<PatchTask<'a>>,
) {
    for index in 0..new.fields.len() {
        let old_field = old.fields.get(index).and_then(|value| value.as_ref());
        let new_field = new.fields.get(index).and_then(|value| value.as_ref());
        if old_field == new_field {
            continue;
        }
        match (old_field, new_field) {
            (None, None) => {}
            (None, Some(value)) => {
                out.push(ADD | index as u8);
                write_patch_value(out, value, new.field_types[index], queue);
            }
            (Some(_), None) => out.push(DELETE | index as u8),
            (Some(SnapshotValue::Primitive(_)), Some(SnapshotValue::Primitive(value))) => {
                out.push(index as u8);
                write_primitive(out, value);
            }
            (Some(SnapshotValue::Schema(old_schema)), Some(SnapshotValue::Schema(new_schema)))
                if old_schema.ref_id == new_schema.ref_id
                    && old_schema.type_id == new_schema.type_id =>
            {
                queue.push_back(PatchTask::SchemaDiff(old_schema, new_schema));
            }
            (
                Some(SnapshotValue::Collection(old_collection)),
                Some(SnapshotValue::Collection(new_collection)),
            ) if old_collection.ref_id == new_collection.ref_id
                && old_collection.kind == new_collection.kind =>
            {
                queue.push_back(PatchTask::CollectionDiff(old_collection, new_collection));
            }
            (_, Some(value)) => {
                out.push(ADD | index as u8);
                write_patch_value(out, value, new.field_types[index], queue);
            }
        }
    }
}

fn write_patch_value<'a>(
    out: &mut Vec<u8>,
    value: &'a SnapshotValue,
    declared: FieldType,
    queue: &mut VecDeque<PatchTask<'a>>,
) {
    match value {
        SnapshotValue::Primitive(value) => write_primitive(out, value),
        SnapshotValue::Schema(schema) => {
            write_number(out, schema.ref_id as f64);
            if let FieldType::Ref(declared) = declared {
                if declared.id != schema.type_id {
                    out.push(TYPE_ID);
                    write_number(out, schema.type_id as f64);
                }
            }
            queue.push_back(PatchTask::SchemaFull(schema));
        }
        SnapshotValue::Collection(collection) => {
            write_number(out, collection.ref_id as f64);
            queue.push_back(PatchTask::CollectionFull(collection));
        }
    }
}

fn diff_collection<'a>(
    old: &'a CollectionSnapshot,
    new: &'a CollectionSnapshot,
    out: &mut Vec<u8>,
    queue: &mut VecDeque<PatchTask<'a>>,
) {
    match new.kind {
        CollectionKind::Array => {
            let prefix = old
                .entries
                .iter()
                .zip(new.entries.iter())
                .take_while(|(a, b)| a.value == b.value)
                .count();
            if prefix == old.entries.len() && new.entries.len() >= old.entries.len() {
                for entry in &new.entries[old.entries.len()..] {
                    write_entry_patch(out, new, entry, queue);
                }
            } else {
                clear_and_full(out, new, queue);
            }
        }
        CollectionKind::Map => {
            let can_update = old.entries.iter().all(|old_entry| {
                new.entries
                    .iter()
                    .position(|new_entry| new_entry.key == old_entry.key)
                    .map(|position| position == old_entry.index)
                    .unwrap_or(false)
            });
            if can_update {
                for entry in &new.entries {
                    let previous = old
                        .entries
                        .iter()
                        .find(|old_entry| old_entry.key == entry.key);
                    if previous.map(|value| &value.value) != Some(&entry.value) {
                        write_entry_patch(out, new, entry, queue);
                    }
                }
            } else {
                clear_and_full(out, new, queue);
            }
        }
        CollectionKind::Set | CollectionKind::Collection => {
            let prefix = old
                .entries
                .iter()
                .zip(new.entries.iter())
                .take_while(|(a, b)| a.value == b.value)
                .count();
            if prefix == old.entries.len() && new.entries.len() >= old.entries.len() {
                for entry in &new.entries[old.entries.len()..] {
                    write_entry_patch(out, new, entry, queue);
                }
            } else {
                clear_and_full(out, new, queue);
            }
        }
    }
}

fn clear_and_full<'a>(
    out: &mut Vec<u8>,
    collection: &'a CollectionSnapshot,
    queue: &mut VecDeque<PatchTask<'a>>,
) {
    out.push(CLEAR);
    for entry in &collection.entries {
        write_entry_patch(out, collection, entry, queue);
    }
}

fn write_entry_patch<'a>(
    out: &mut Vec<u8>,
    collection: &'a CollectionSnapshot,
    entry: &'a SnapshotEntry,
    queue: &mut VecDeque<PatchTask<'a>>,
) {
    out.push(ADD);
    write_number(out, entry.index as f64);
    if collection.kind == CollectionKind::Map {
        write_string(out, entry.key.as_deref().unwrap_or_default());
    }
    write_patch_value(
        out,
        &entry.value,
        collection.declared.as_field_type(),
        queue,
    );
}

fn write_primitive(out: &mut Vec<u8>, value: &PrimitiveSnapshot) {
    match value {
        PrimitiveSnapshot::String(value) => write_string(out, value),
        PrimitiveSnapshot::Number(value) => write_number(out, *value),
        PrimitiveSnapshot::Boolean(value) => out.push(u8::from(*value)),
        PrimitiveSnapshot::Int8(value) => out.push(*value as u8),
        PrimitiveSnapshot::Uint8(value) => out.push(*value),
        PrimitiveSnapshot::Int16(value) => out.extend_from_slice(&value.to_le_bytes()),
        PrimitiveSnapshot::Uint16(value) => out.extend_from_slice(&value.to_le_bytes()),
        PrimitiveSnapshot::Int32(value) => out.extend_from_slice(&value.to_le_bytes()),
        PrimitiveSnapshot::Uint32(value) => out.extend_from_slice(&value.to_le_bytes()),
        PrimitiveSnapshot::Int64(value) => out.extend_from_slice(&value.to_le_bytes()),
        PrimitiveSnapshot::Uint64(value) => out.extend_from_slice(&value.to_le_bytes()),
        PrimitiveSnapshot::Float32(value) => {
            out.extend_from_slice(&value.to_le_bytes());
        }
        PrimitiveSnapshot::Float64(value) => {
            out.extend_from_slice(&value.to_le_bytes());
        }
    }
}

fn write_number(out: &mut Vec<u8>, value: f64) {
    if value.is_nan() {
        write_number(out, 0.0);
        return;
    }
    if !value.is_finite() {
        let max = 9_007_199_254_740_991f64;
        write_number(out, if value > 0.0 { max } else { -max });
        return;
    }
    let int32 = value as i32 as f64;
    if value != int32 {
        if value.abs() <= 3.4028235e38 {
            let narrowed = value as f32;
            if (narrowed as f64 - value).abs() < 1e-4 {
                out.push(0xca);
                out.extend_from_slice(&narrowed.to_le_bytes());
                return;
            }
        }
        out.push(0xcb);
        out.extend_from_slice(&value.to_le_bytes());
        return;
    }
    if value >= 0.0 {
        let value = value as u64;
        if value < 0x80 {
            out.push(value as u8);
        } else if value < 0x100 {
            out.push(0xcc);
            out.push(value as u8);
        } else if value < 0x10000 {
            out.push(0xcd);
            out.extend_from_slice(&(value as u16).to_le_bytes());
        } else if value < 0x100000000 {
            out.push(0xce);
            out.extend_from_slice(&(value as u32).to_le_bytes());
        } else {
            out.push(0xcf);
            out.extend_from_slice(&value.to_le_bytes());
        }
    } else {
        let value = value as i64;
        if value >= -0x20 {
            out.push(0xe0 | ((value + 0x20) as u8 & 0x1f));
        } else if value >= -0x80 {
            out.push(0xd0);
            out.push(value as i8 as u8);
        } else if value >= -0x8000 {
            out.push(0xd1);
            out.extend_from_slice(&(value as i16).to_le_bytes());
        } else if value >= -0x80000000 {
            out.push(0xd2);
            out.extend_from_slice(&(value as i32).to_le_bytes());
        } else {
            out.push(0xd3);
            out.extend_from_slice(&value.to_le_bytes());
        }
    }
}

fn write_string(out: &mut Vec<u8>, value: &str) {
    let len = value.len();
    if len < 0x20 {
        out.push(0xa0 | len as u8);
    } else if len < 0x100 {
        out.push(0xd9);
        out.push(len as u8);
    } else if len < 0x10000 {
        out.push(0xda);
        out.extend_from_slice(&(len as u16).to_le_bytes());
    } else {
        out.push(0xdb);
        out.extend_from_slice(&(len as u32).to_le_bytes());
    }
    out.extend_from_slice(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::write_string;

    #[test]
    fn long_patch_strings_use_little_endian_lengths() {
        let value = "x".repeat(300);
        let mut out = Vec::new();
        write_string(&mut out, &value);
        assert_eq!(&out[..3], &[0xda, 0x2c, 0x01]);
        assert_eq!(&out[3..], value.as_bytes());
    }
}
