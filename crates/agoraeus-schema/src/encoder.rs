use std::collections::VecDeque;

use crate::meta::{Collection, FieldType, FieldValue, Schema, ValueType};

pub const SWITCH_TO_STRUCTURE: u8 = 255;
pub const TYPE_ID: u8 = 213;
pub const OPERATION_ADD: u8 = 128;

/// Encodes a full schema snapshot (the body of a `ROOM_STATE` frame, without
/// the protocol byte). Ref ids are assigned for this snapshot only.
pub fn encode_full(root: &dyn Schema) -> Vec<u8> {
    encode_full_with_ref(root, 0).0
}

/// Encodes a full snapshot starting at `next_ref`. Colyseus clients keep a
/// ref-id map across `ROOM_STATE` frames, so every snapshot sent to a live
/// client must use fresh ref ids instead of restarting at 1.
pub fn encode_full_with_ref(root: &dyn Schema, next_ref: u64) -> (Vec<u8>, u64) {
    let mut encoder = Encoder::new(next_ref);
    encoder.encode_fields(root);
    encoder.flush_queue();
    (encoder.out, encoder.next_ref)
}

struct Encoder<'a> {
    out: Vec<u8>,
    next_ref: u64,
    queue: VecDeque<Task<'a>>,
}

enum Task<'a> {
    Schema {
        id: u64,
        node: &'a dyn Schema,
    },
    Collection {
        id: u64,
        collection: &'a dyn Collection,
        declared: ValueType,
    },
}

impl<'a> Encoder<'a> {
    fn new(next_ref: u64) -> Self {
        Self {
            out: Vec::with_capacity(256),
            next_ref,
            queue: VecDeque::new(),
        }
    }

    fn alloc_ref(&mut self) -> u64 {
        self.next_ref += 1;
        self.next_ref
    }

    fn flush_queue(&mut self) {
        while let Some(task) = self.queue.pop_front() {
            match task {
                Task::Schema { id, node } => {
                    if (node.schema_type().field_count)() == 0 {
                        continue;
                    }
                    self.out.push(SWITCH_TO_STRUCTURE);
                    self.write_number(id as f64);
                    self.encode_fields(node);
                }
                Task::Collection {
                    id,
                    collection,
                    declared,
                } => {
                    if collection.is_empty() {
                        continue;
                    }
                    self.out.push(SWITCH_TO_STRUCTURE);
                    self.write_number(id as f64);
                    self.encode_collection(collection, declared);
                }
            }
        }
    }

    fn encode_fields(&mut self, node: &'a dyn Schema) {
        let schema_type = node.schema_type();
        for index in 0..(schema_type.field_count)() {
            let meta = (schema_type.field_meta)(index);
            let value = node.get_field(index);
            match value {
                FieldValue::Empty => continue,
                FieldValue::Ref(child) => {
                    let child_id = self.alloc_ref();
                    self.push_operation(index);
                    self.write_number(child_id as f64);

                    if let FieldType::Ref(declared) = meta.field_type {
                        let actual = child.type_id();
                        if declared.id != actual {
                            self.out.push(TYPE_ID);
                            self.write_number(actual as f64);
                        }
                    }

                    self.queue.push_back(Task::Schema {
                        id: child_id,
                        node: child,
                    });
                }
                FieldValue::Collection(collection) => {
                    let collection_id = self.alloc_ref();
                    self.push_operation(index);
                    self.write_number(collection_id as f64);

                    let declared = meta
                        .field_type
                        .child()
                        .unwrap_or(ValueType::Primitive(crate::meta::PrimitiveType::String));
                    self.queue.push_back(Task::Collection {
                        id: collection_id,
                        collection,
                        declared,
                    });
                }
                primitive => {
                    self.push_operation(index);
                    self.write_primitive(primitive);
                }
            }
        }
    }

    fn encode_collection(&mut self, collection: &'a dyn Collection, declared: ValueType) {
        let mut entries = Vec::with_capacity(collection.len());
        collection.for_each(&mut |index, key, value| {
            entries.push((index, key, value));
        });

        for (index, key, value) in entries {
            self.out.push(OPERATION_ADD);
            self.write_number(index as f64);

            if collection.kind() == crate::meta::CollectionKind::Map {
                self.write_string(key.unwrap_or_default());
            }

            match value {
                FieldValue::Ref(child) => {
                    let child_id = self.alloc_ref();
                    self.write_number(child_id as f64);

                    if let ValueType::Ref(declared) = declared {
                        let actual = child.type_id();
                        if declared.id != actual {
                            self.out.push(TYPE_ID);
                            self.write_number(actual as f64);
                        }
                    }

                    self.queue.push_back(Task::Schema {
                        id: child_id,
                        node: child,
                    });
                }
                primitive => self.write_primitive(primitive),
            }
        }
    }

    fn push_operation(&mut self, index: usize) {
        self.out.push(OPERATION_ADD | index as u8);
    }

    fn write_primitive(&mut self, value: FieldValue<'_>) {
        match value {
            FieldValue::String(value) => self.write_string(value),
            FieldValue::Number(value) => self.write_number(value),
            FieldValue::Boolean(value) => self.out.push(u8::from(value)),
            FieldValue::Int8(value) => self.out.push(value as u8),
            FieldValue::Uint8(value) => self.out.push(value),
            FieldValue::Int16(value) => self.out.extend_from_slice(&value.to_le_bytes()),
            FieldValue::Uint16(value) => self.out.extend_from_slice(&value.to_le_bytes()),
            FieldValue::Int32(value) => self.out.extend_from_slice(&value.to_le_bytes()),
            FieldValue::Uint32(value) => self.out.extend_from_slice(&value.to_le_bytes()),
            FieldValue::Int64(value) => self.out.extend_from_slice(&value.to_le_bytes()),
            FieldValue::Uint64(value) => self.out.extend_from_slice(&value.to_le_bytes()),
            FieldValue::Float32(value) => {
                self.out.extend_from_slice(&value.to_le_bytes());
            }
            FieldValue::Float64(value) => {
                self.out.extend_from_slice(&value.to_le_bytes());
            }
            FieldValue::Ref(_) | FieldValue::Collection(_) | FieldValue::Empty => {}
        }
    }

    pub fn write_number(&mut self, value: f64) {
        if value.is_nan() {
            self.write_number(0.0);
            return;
        }
        if !value.is_finite() {
            let max = 9_007_199_254_740_991f64;
            self.write_number(if value > 0.0 { max } else { -max });
            return;
        }

        let int32 = value as i32 as f64;
        if value != int32 {
            if value.abs() <= 3.4028235e38 {
                let narrowed = value as f32;
                if (narrowed as f64 - value).abs() < 1e-4 {
                    self.out.push(0xca);
                    self.out.extend_from_slice(&narrowed.to_le_bytes());
                    return;
                }
            }
            self.out.push(0xcb);
            self.out.extend_from_slice(&value.to_le_bytes());
            return;
        }

        if value >= 0.0 {
            let value = value as u64;
            if value < 0x80 {
                self.out.push(value as u8);
            } else if value < 0x100 {
                self.out.push(0xcc);
                self.out.push(value as u8);
            } else if value < 0x10000 {
                self.out.push(0xcd);
                self.out.extend_from_slice(&(value as u16).to_le_bytes());
            } else if value < 0x100000000 {
                self.out.push(0xce);
                self.out.extend_from_slice(&(value as u32).to_le_bytes());
            } else {
                self.out.push(0xcf);
                self.out.extend_from_slice(&value.to_le_bytes());
            }
        } else {
            let value = value as i64;
            if value >= -0x20 {
                self.out.push(0xe0 | ((value + 0x20) as u8 & 0x1f));
            } else if value >= -0x80 {
                self.out.push(0xd0);
                self.out.push(value as i8 as u8);
            } else if value >= -0x8000 {
                self.out.push(0xd1);
                self.out.extend_from_slice(&(value as i16).to_le_bytes());
            } else if value >= -0x80000000 {
                self.out.push(0xd2);
                self.out.extend_from_slice(&(value as i32).to_le_bytes());
            } else {
                self.out.push(0xd3);
                self.out.extend_from_slice(&value.to_le_bytes());
            }
        }
    }

    pub fn write_string(&mut self, value: &str) {
        let len = value.len();
        if len < 0x20 {
            self.out.push(0xa0 | len as u8);
        } else if len < 0x100 {
            self.out.push(0xd9);
            self.out.push(len as u8);
        } else if len < 0x10000 {
            self.out.push(0xda);
            self.out.extend_from_slice(&(len as u16).to_le_bytes());
        } else {
            self.out.push(0xdb);
            self.out.extend_from_slice(&(len as u32).to_le_bytes());
        }
        self.out.extend_from_slice(value.as_bytes());
    }
}

/// Encodes the reflection handshake payload (without a length prefix).
///
/// This mirrors `Reflection.encode()` from `@colyseus/schema`:
/// `Reflection { types: ArraySchema<ReflectionType>, rootType: number }`,
/// `ReflectionType { id, extendsId, fields }`,
/// `ReflectionField { name, type, referencedType, childPrimitive, quantized }`.
pub fn encode_reflection(types: &[crate::meta::SchemaType], root_id: u32) -> Vec<u8> {
    use crate::meta::{FieldType, ValueType};

    let mut encoder = Encoder::new(0);
    let count = types.len();

    let types_array_id = 1u64;
    let type_object_ids: Vec<u64> = (0..count).map(|i| 2 + i as u64).collect();
    let fields_array_ids: Vec<u64> = (0..count).map(|i| 2 + count as u64 + i as u64).collect();

    let mut own_counts = Vec::with_capacity(count);
    let mut own_starts = Vec::with_capacity(count);
    for ty in types {
        let start = ty.own_field_start();
        own_starts.push(start);
        own_counts.push((ty.field_count)() - start);
    }

    let mut next_field_object = 2 + (count as u64 * 2);
    let mut field_object_ids: Vec<Vec<u64>> = Vec::with_capacity(count);
    for own_count in &own_counts {
        let mut ids = Vec::new();
        for _ in 0..*own_count {
            ids.push(next_field_object);
            next_field_object += 1;
        }
        field_object_ids.push(ids);
    }

    // Root fields.
    encoder.out.push(OPERATION_ADD);
    encoder.write_number(types_array_id as f64);
    if root_id > 0 {
        encoder.out.push(OPERATION_ADD | 1);
        encoder.write_number(root_id as f64);
    }

    // types array
    encoder.out.push(SWITCH_TO_STRUCTURE);
    encoder.write_number(types_array_id as f64);
    for (index, type_id) in type_object_ids.iter().enumerate() {
        encoder.out.push(OPERATION_ADD);
        encoder.write_number(index as f64);
        encoder.write_number(*type_id as f64);
    }

    // ReflectionType objects
    for (index, ty) in types.iter().enumerate() {
        encoder.out.push(SWITCH_TO_STRUCTURE);
        encoder.write_number(type_object_ids[index] as f64);

        encoder.out.push(OPERATION_ADD);
        encoder.write_number(ty.id as f64);

        if let Some(parent) = ty.parent() {
            encoder.out.push(OPERATION_ADD | 1);
            encoder.write_number(parent.id as f64);
        }

        encoder.out.push(OPERATION_ADD | 2);
        encoder.write_number(fields_array_ids[index] as f64);
    }

    // fields arrays + ReflectionField objects
    for (index, _ty) in types.iter().enumerate() {
        let field_count = own_counts[index];
        if field_count == 0 {
            continue;
        }

        encoder.out.push(SWITCH_TO_STRUCTURE);
        encoder.write_number(fields_array_ids[index] as f64);

        for (field_index, object_id) in field_object_ids[index].iter().enumerate() {
            encoder.out.push(OPERATION_ADD);
            encoder.write_number(field_index as f64);
            encoder.write_number(*object_id as f64);
        }
    }

    for (index, ty) in types.iter().enumerate() {
        let start = own_starts[index];
        for (own_index, object_id) in field_object_ids[index].iter().enumerate() {
            let meta = (ty.field_meta)(start + own_index);
            encoder.out.push(SWITCH_TO_STRUCTURE);
            encoder.write_number(*object_id as f64);

            // name
            encoder.out.push(OPERATION_ADD);
            encoder.write_string(meta.name);

            // type
            encoder.out.push(OPERATION_ADD | 1);
            encoder.write_string(meta.field_type.type_name());

            match meta.field_type {
                FieldType::Primitive(_) => {}
                FieldType::Ref(child) => {
                    encoder.out.push(OPERATION_ADD | 2);
                    encoder.write_number(child.id as f64);
                }
                FieldType::Array(child)
                | FieldType::Map(child)
                | FieldType::Set(child)
                | FieldType::Collection(child) => match child {
                    ValueType::Ref(child) => {
                        encoder.out.push(OPERATION_ADD | 2);
                        encoder.write_number(child.id as f64);
                    }
                    ValueType::Primitive(primitive) => {
                        encoder.out.push(OPERATION_ADD | 2);
                        encoder.write_number(-1.0);
                        encoder.out.push(OPERATION_ADD | 3);
                        encoder.write_string(primitive.as_str());
                    }
                },
            }
        }
    }

    encoder.out
}
