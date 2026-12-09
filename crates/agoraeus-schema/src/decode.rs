//! Decoder for a full schema snapshot (used by legacy `ROOM_DATA_SCHEMA`).
//!
//! Message schemas are supplied by the room at runtime, so this decodes into
//! plain JSON-like values instead of reconstructing typed Rust instances.

use crate::meta::{CollectionKind, FieldType, PrimitiveType, SchemaType, ValueType};
use serde_json::{Map, Number, Value};
use std::collections::{BTreeMap, HashMap};

const SWITCH_TO_STRUCTURE: u8 = 255;
const TYPE_ID: u8 = 213;
const OPERATION_ADD: u8 = 0x80;
const OPERATION_DELETE: u8 = 0x40;

/// Decode a full schema snapshot into a JSON value.
pub fn decode_schema_message(schema: SchemaType, bytes: &[u8]) -> Result<Value, String> {
    let mut decoder = Decoder { bytes, position: 0 };
    let mut pending: HashMap<u64, Body> = HashMap::new();
    let mut bodies: HashMap<u64, Node> = HashMap::new();
    let root = decoder.read_fields(schema, &mut pending)?;
    decoder.read_bodies(&mut pending, &mut bodies)?;
    Ok(resolve(root, &bodies, 0))
}

#[derive(Clone, Copy, Debug)]
enum Body {
    Schema(u32),
    Collection(CollectionKind, ValueType),
}

#[derive(Clone, Debug)]
enum Node {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    String(String),
    Array(Vec<Node>),
    Map(BTreeMap<String, Node>),
    /// A reference to a structure/collection body encoded later in the stream.
    Ref(u64),
}

fn resolve(node: Node, bodies: &HashMap<u64, Node>, depth: usize) -> Value {
    if depth > 64 {
        return Value::Null;
    }
    match node {
        Node::Null => Value::Null,
        Node::Bool(value) => Value::Bool(value),
        Node::Int(value) => Value::Number(Number::from(value)),
        Node::UInt(value) => Value::Number(Number::from(value)),
        Node::Float(value) => Number::from_f64(value).map_or(Value::Null, Value::Number),
        Node::String(value) => Value::String(value),
        Node::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|value| resolve(value, bodies, depth + 1))
                .collect(),
        ),
        Node::Map(values) => {
            let mut map = Map::new();
            for (key, value) in values {
                map.insert(key, resolve(value, bodies, depth + 1));
            }
            Value::Object(map)
        }
        Node::Ref(id) => bodies
            .get(&id)
            .cloned()
            .map(|body| resolve(body, bodies, depth + 1))
            .unwrap_or(Value::Null),
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Decoder<'a> {
    fn read_fields(
        &mut self,
        schema: SchemaType,
        pending: &mut HashMap<u64, Body>,
    ) -> Result<Node, String> {
        let count = (schema.field_count)();
        let mut fields = BTreeMap::new();
        for _ in 0..count {
            let byte = self.read_u8()?;
            let operation = byte & 0xc0;
            let index = (byte & 0x3f) as usize;
            let meta = (schema.field_meta)(index);
            let value = match operation {
                OPERATION_ADD | 0 => self.read_value(meta.field_type, pending)?,
                OPERATION_DELETE => Node::Null,
                _ => return Err(format!("unsupported field operation {operation:#x}")),
            };
            fields.insert(meta.name.to_string(), value);
        }
        Ok(Node::Map(fields))
    }

    fn read_bodies(
        &mut self,
        pending: &mut HashMap<u64, Body>,
        bodies: &mut HashMap<u64, Node>,
    ) -> Result<(), String> {
        while self.position < self.bytes.len() {
            let marker = self.read_u8()?;
            if marker != SWITCH_TO_STRUCTURE {
                return Err(format!(
                    "expected structure switch at offset {}, got {marker:#x}",
                    self.position - 1
                ));
            }
            let id = self.read_ref_id()?;
            let body = pending
                .remove(&id)
                .ok_or_else(|| format!("missing body for ref {id}"))?;
            let decoded = match body {
                Body::Schema(schema_id) => {
                    let schema = SchemaType::by_id(schema_id)
                        .ok_or_else(|| format!("unknown schema type {schema_id}"))?;
                    self.read_fields(schema, pending)?
                }
                Body::Collection(kind, child) => self.read_collection(kind, child, pending)?,
            };
            bodies.insert(id, decoded);
        }
        Ok(())
    }

    fn read_value(
        &mut self,
        field_type: FieldType,
        pending: &mut HashMap<u64, Body>,
    ) -> Result<Node, String> {
        match field_type {
            FieldType::Primitive(primitive) => self.read_primitive(primitive),
            FieldType::Ref(declared) => self.read_schema_ref(declared, pending),
            FieldType::Array(child) => {
                self.read_collection_field(CollectionKind::Array, child, pending)
            }
            FieldType::Set(child) => {
                self.read_collection_field(CollectionKind::Set, child, pending)
            }
            FieldType::Collection(child) => {
                self.read_collection_field(CollectionKind::Collection, child, pending)
            }
            FieldType::Map(child) => {
                self.read_collection_field(CollectionKind::Map, child, pending)
            }
        }
    }

    fn read_collection_field(
        &mut self,
        kind: CollectionKind,
        child: ValueType,
        pending: &mut HashMap<u64, Body>,
    ) -> Result<Node, String> {
        let id = self.read_ref_id()?;
        pending.insert(id, Body::Collection(kind, child));
        Ok(Node::Ref(id))
    }

    fn read_schema_ref(
        &mut self,
        declared: SchemaType,
        pending: &mut HashMap<u64, Body>,
    ) -> Result<Node, String> {
        let id = self.read_ref_id()?;
        let mut actual = declared;
        if self.peek() == Some(TYPE_ID) {
            self.position += 1;
            let type_id = self.read_ref_id()?;
            actual = SchemaType::by_id(type_id as u32)
                .ok_or_else(|| format!("unknown schema type {type_id}"))?;
        }
        pending.insert(id, Body::Schema(actual.id));
        Ok(Node::Ref(id))
    }

    fn read_collection(
        &mut self,
        kind: CollectionKind,
        child: ValueType,
        pending: &mut HashMap<u64, Body>,
    ) -> Result<Node, String> {
        match kind {
            CollectionKind::Map => {
                let mut entries = BTreeMap::new();
                while self.peek().is_some_and(|byte| byte != SWITCH_TO_STRUCTURE) {
                    let operation = self.read_u8()?;
                    if operation & 0xc0 != OPERATION_ADD {
                        return Err(format!("unsupported map operation {operation:#x}"));
                    }
                    let _index = self.read_ref_id()?;
                    let key = self.read_string()?;
                    let value = self.read_value(child.as_field_type(), pending)?;
                    entries.insert(key, value);
                }
                Ok(Node::Map(entries))
            }
            CollectionKind::Array | CollectionKind::Set | CollectionKind::Collection => {
                let mut entries: Vec<Node> = Vec::new();
                while self.peek().is_some_and(|byte| byte != SWITCH_TO_STRUCTURE) {
                    let operation = self.read_u8()?;
                    if operation & 0xc0 != OPERATION_ADD {
                        return Err(format!("unsupported array operation {operation:#x}"));
                    }
                    let index = self.read_ref_id()? as usize;
                    let value = self.read_value(child.as_field_type(), pending)?;
                    if entries.len() <= index {
                        entries.resize(index + 1, Node::Null);
                    }
                    entries[index] = value;
                }
                Ok(Node::Array(entries))
            }
        }
    }

    fn read_primitive(&mut self, primitive: PrimitiveType) -> Result<Node, String> {
        Ok(match primitive {
            PrimitiveType::String => Node::String(self.read_string()?),
            PrimitiveType::Number => Node::Float(self.read_number()?),
            PrimitiveType::Boolean => Node::Bool(self.read_u8()? != 0),
            PrimitiveType::Int8 => Node::Int(self.read_u8()? as i8 as i64),
            PrimitiveType::Uint8 => Node::UInt(self.read_u8()? as u64),
            PrimitiveType::Int16 => {
                Node::Int(i16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()) as i64)
            }
            PrimitiveType::Uint16 => {
                Node::UInt(u16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()) as u64)
            }
            PrimitiveType::Int32 => {
                Node::Int(i32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()) as i64)
            }
            PrimitiveType::Uint32 => {
                Node::UInt(u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()) as u64)
            }
            PrimitiveType::Int64 => {
                Node::Int(i64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
            }
            PrimitiveType::Uint64 => {
                Node::UInt(u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
            }
            PrimitiveType::Float32 => {
                Node::Float(f32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()) as f64)
            }
            PrimitiveType::Float64 => {
                Node::Float(f64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
            }
        })
    }

    fn read_ref_id(&mut self) -> Result<u64, String> {
        let value = self.read_number()?;
        if !value.is_finite() || value < 0.0 {
            return Err("invalid ref id".into());
        }
        Ok(value as u64)
    }

    fn read_number(&mut self) -> Result<f64, String> {
        let prefix = self.read_u8()?;
        Ok(match prefix {
            0x00..=0x7f => prefix as f64,
            0xe0..=0xff => (prefix as i8) as f64,
            0xcc => self.read_u8()? as f64,
            0xcd => u16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()) as f64,
            0xce => u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()) as f64,
            0xcf => u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()) as f64,
            0xd0 => self.read_u8()? as i8 as f64,
            0xd1 => i16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()) as f64,
            0xd2 => i32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()) as f64,
            0xd3 => i64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()) as f64,
            other => return Err(format!("invalid number prefix {other:#x}")),
        })
    }

    fn read_string(&mut self) -> Result<String, String> {
        let prefix = self.read_u8()?;
        let len = match prefix {
            0xa0..=0xbf => (prefix & 0x1f) as usize,
            0xd9 => self.read_u8()? as usize,
            0xda => u16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()) as usize,
            0xdb => u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()) as usize,
            other => return Err(format!("invalid string prefix {other:#x}")),
        };
        let bytes = self.read_bytes(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|error| error.to_string())
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        let value = *self
            .bytes
            .get(self.position)
            .ok_or_else(|| "unexpected end of schema message".to_string())?;
        self.position += 1;
        Ok(value)
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .position
            .checked_add(len)
            .ok_or_else(|| "schema message length overflow".to_string())?;
        let bytes = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| "unexpected end of schema message".to_string())?;
        self.position = end;
        Ok(bytes)
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.position).copied()
    }
}
