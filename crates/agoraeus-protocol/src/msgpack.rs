use std::fmt;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Nil,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(String),
    Bin(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::UInt(value) => i64::try_from(*value).ok(),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(value) => Some(*value as f64),
            Self::UInt(value) => Some(*value as f64),
            Self::Float(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(values) => Some(values),
            _ => None,
        }
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Self::Map(entries) => entries.iter().find_map(|(k, v)| {
                if k.as_str() == Some(key) {
                    Some(v)
                } else {
                    None
                }
            }),
            _ => None,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

pub fn encode(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    encode_into(value, &mut out);
    out
}

pub fn encode_into(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Nil => out.push(0xc0),
        Value::Bool(false) => out.push(0xc2),
        Value::Bool(true) => out.push(0xc3),
        Value::Int(value) => encode_i64(*value, out),
        Value::UInt(value) => encode_u64(*value, out),
        Value::Float(value) => {
            out.push(0xcb);
            out.extend_from_slice(&value.to_le_bytes());
        }
        Value::Str(value) => encode_str(value, out),
        Value::Bin(value) => {
            let len = value.len();
            if len < 0x100 {
                out.push(0xc4);
                out.push(len as u8);
            } else if len < 0x10000 {
                out.push(0xc5);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            } else {
                out.push(0xc6);
                out.extend_from_slice(&(len as u32).to_be_bytes());
            }
            out.extend_from_slice(value);
        }
        Value::Array(items) => {
            let len = items.len();
            if len < 16 {
                out.push(0x90 | len as u8);
            } else if len < 0x10000 {
                out.push(0xdc);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            } else {
                out.push(0xdd);
                out.extend_from_slice(&(len as u32).to_be_bytes());
            }
            for item in items {
                encode_into(item, out);
            }
        }
        Value::Map(entries) => {
            let len = entries.len();
            if len < 16 {
                out.push(0x80 | len as u8);
            } else if len < 0x10000 {
                out.push(0xde);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            } else {
                out.push(0xdf);
                out.extend_from_slice(&(len as u32).to_be_bytes());
            }
            for (key, value) in entries {
                encode_into(key, out);
                encode_into(value, out);
            }
        }
    }
}

fn encode_i64(value: i64, out: &mut Vec<u8>) {
    if value >= 0 {
        encode_u64(value as u64, out);
    } else if value >= -32 {
        out.push(0xe0 | ((value + 32) as u8 & 0x1f));
    } else if value >= -128 {
        out.push(0xd0);
        out.push(value as i8 as u8);
    } else if value >= -32768 {
        out.push(0xd1);
        out.extend_from_slice(&(value as i16).to_be_bytes());
    } else if value >= -2147483648 {
        out.push(0xd2);
        out.extend_from_slice(&(value as i32).to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&value.to_be_bytes());
    }
}

fn encode_u64(value: u64, out: &mut Vec<u8>) {
    if value < 0x80 {
        out.push(value as u8);
    } else if value < 0x100 {
        out.push(0xcc);
        out.push(value as u8);
    } else if value < 0x10000 {
        out.push(0xcd);
        out.extend_from_slice(&(value as u16).to_be_bytes());
    } else if value < 0x100000000 {
        out.push(0xce);
        out.extend_from_slice(&(value as u32).to_be_bytes());
    } else {
        out.push(0xcf);
        out.extend_from_slice(&value.to_be_bytes());
    }
}

fn encode_str(value: &str, out: &mut Vec<u8>) {
    let len = value.len();
    if len < 0x20 {
        out.push(0xa0 | len as u8);
    } else if len < 0x100 {
        out.push(0xd9);
        out.push(len as u8);
    } else if len < 0x10000 {
        out.push(0xda);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0xdb);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
    out.extend_from_slice(value.as_bytes());
}

pub fn decode(bytes: &[u8]) -> Result<(Value, usize), String> {
    Decoder::new().decode(bytes)
}

pub fn decode_at(bytes: &[u8], offset: usize) -> Result<(Value, usize), String> {
    Decoder::new().decode_at(bytes, offset)
}

/// A stateful msgpack decoder. Colyseus clients use `msgpackr` records: a
/// record definition (`d4 72 <id> [keys...]`) is sent once, then objects are
/// encoded as a record-id byte followed by their values. The definition table
/// therefore has to live for the whole connection.
#[derive(Default)]
pub struct Decoder {
    structures: Vec<Option<Vec<String>>>,
}

impl Decoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn decode(&mut self, bytes: &[u8]) -> Result<(Value, usize), String> {
        self.decode_at(bytes, 0)
    }

    pub fn decode_at(&mut self, bytes: &[u8], offset: usize) -> Result<(Value, usize), String> {
        let mut cursor = offset;
        let value = self.read(bytes, &mut cursor)?;
        Ok((value, cursor))
    }

    fn read(&mut self, bytes: &[u8], cursor: &mut usize) -> Result<Value, String> {
        let prefix = *bytes
            .get(*cursor)
            .ok_or_else(|| "msgpack: unexpected end".to_string())?;
        *cursor += 1;

        let value = match prefix {
            0xc0 => Value::Nil,
            0xc2 => Value::Bool(false),
            0xc3 => Value::Bool(true),
            0x00..=0x3f => Value::Int(prefix as i64),
            0xe0..=0xff => Value::Int(prefix as i8 as i64),
            // msgpackr record reference. If no definition exists this is a
            // normal positive fixint (64..127).
            0x40..=0x7f => {
                let id = (prefix & 0x3f) as usize;
                match self.structures.get(id).and_then(|entry| entry.clone()) {
                    Some(keys) => self.read_record_object(bytes, cursor, &keys)?,
                    None => Value::Int(prefix as i64),
                }
            }
            0xcc => Value::UInt(take(bytes, cursor, 1)?[0] as u64),
            0xcd => {
                Value::UInt(u16::from_be_bytes(take(bytes, cursor, 2)?.try_into().unwrap()) as u64)
            }
            0xce => {
                Value::UInt(u32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as u64)
            }
            0xcf => Value::UInt(u64::from_be_bytes(
                take(bytes, cursor, 8)?.try_into().unwrap(),
            )),
            0xd0 => Value::Int(take(bytes, cursor, 1)?[0] as i8 as i64),
            0xd1 => {
                Value::Int(i16::from_be_bytes(take(bytes, cursor, 2)?.try_into().unwrap()) as i64)
            }
            0xd2 => {
                Value::Int(i32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as i64)
            }
            0xd3 => Value::Int(i64::from_be_bytes(
                take(bytes, cursor, 8)?.try_into().unwrap(),
            )),
            0xca => {
                Value::Float(f32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as f64)
            }
            0xcb => Value::Float(f64::from_be_bytes(
                take(bytes, cursor, 8)?.try_into().unwrap(),
            )),
            0xa0..=0xbf => {
                let len = (prefix & 0x1f) as usize;
                Value::Str(String::from_utf8_lossy(take(bytes, cursor, len)?).into_owned())
            }
            0xd9 => {
                let len = take(bytes, cursor, 1)?[0] as usize;
                Value::Str(String::from_utf8_lossy(take(bytes, cursor, len)?).into_owned())
            }
            0xda => {
                let len = u16::from_be_bytes(take(bytes, cursor, 2)?.try_into().unwrap()) as usize;
                Value::Str(String::from_utf8_lossy(take(bytes, cursor, len)?).into_owned())
            }
            0xdb => {
                let len = u32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as usize;
                Value::Str(String::from_utf8_lossy(take(bytes, cursor, len)?).into_owned())
            }
            0xc4 => {
                let len = take(bytes, cursor, 1)?[0] as usize;
                Value::Bin(take(bytes, cursor, len)?.to_vec())
            }
            0xc5 => {
                let len = u16::from_be_bytes(take(bytes, cursor, 2)?.try_into().unwrap()) as usize;
                Value::Bin(take(bytes, cursor, len)?.to_vec())
            }
            0xc6 => {
                let len = u32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as usize;
                Value::Bin(take(bytes, cursor, len)?.to_vec())
            }
            0x90..=0x9f => {
                let len = (prefix & 0x0f) as usize;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(self.read(bytes, cursor)?);
                }
                Value::Array(items)
            }
            0xdc => {
                let len = u16::from_be_bytes(take(bytes, cursor, 2)?.try_into().unwrap()) as usize;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(self.read(bytes, cursor)?);
                }
                Value::Array(items)
            }
            0xdd => {
                let len = u32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as usize;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(self.read(bytes, cursor)?);
                }
                Value::Array(items)
            }
            0x80..=0x8f => {
                let len = (prefix & 0x0f) as usize;
                self.read_map(bytes, cursor, len)?
            }
            0xde => {
                let len = u16::from_be_bytes(take(bytes, cursor, 2)?.try_into().unwrap()) as usize;
                self.read_map(bytes, cursor, len)?
            }
            0xdf => {
                let len = u32::from_be_bytes(take(bytes, cursor, 4)?.try_into().unwrap()) as usize;
                self.read_map(bytes, cursor, len)?
            }
            0xd4 | 0xd5 => {
                let type_id = take(bytes, cursor, 1)?[0];
                let len = if prefix == 0xd4 { 1 } else { 2 };
                if type_id == 0x72 {
                    let id = if len == 1 {
                        (take(bytes, cursor, 1)?[0] & 0x3f) as usize
                    } else {
                        let low = take(bytes, cursor, 1)?[0] as usize;
                        let high = take(bytes, cursor, 1)?[0] as usize;
                        ((high << 5) | (low & 0x1f)) & 0x3f
                    };
                    return self.read_record_definition(bytes, cursor, id);
                }
                Value::Bin(take(bytes, cursor, len)?.to_vec())
            }
            0xd6..=0xd8 => {
                let len = match prefix {
                    0xd6 => 4,
                    0xd7 => 8,
                    _ => 16,
                };
                Value::Bin(take(bytes, cursor, len)?.to_vec())
            }
            other => return Err(format!("msgpack: unsupported prefix 0x{other:02x}")),
        };

        Ok(value)
    }

    fn read_record_definition(
        &mut self,
        bytes: &[u8],
        cursor: &mut usize,
        id: usize,
    ) -> Result<Value, String> {
        let keys = match self.read(bytes, cursor)? {
            Value::Array(items) => items
                .into_iter()
                .map(|item| match item {
                    Value::Str(key) => Ok(key),
                    other => Err(format!("msgpack record key is not a string: {other:?}")),
                })
                .collect::<Result<Vec<_>, _>>()?,
            other => return Err(format!("msgpack record keys are not an array: {other:?}")),
        };

        if self.structures.len() <= id {
            self.structures.resize(id + 1, None);
        }
        self.structures[id] = Some(keys.clone());
        self.read_record_object(bytes, cursor, &keys)
    }

    fn read_record_object(
        &mut self,
        bytes: &[u8],
        cursor: &mut usize,
        keys: &[String],
    ) -> Result<Value, String> {
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            let value = self.read(bytes, cursor)?;
            entries.push((Value::Str(key.clone()), value));
        }
        Ok(Value::Map(entries))
    }

    fn read_map(&mut self, bytes: &[u8], cursor: &mut usize, len: usize) -> Result<Value, String> {
        let mut entries = Vec::with_capacity(len);
        for _ in 0..len {
            let key = self.read(bytes, cursor)?;
            let value = self.read(bytes, cursor)?;
            entries.push((key, value));
        }
        Ok(Value::Map(entries))
    }
}

fn take<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8], String> {
    let end = *cursor + len;
    if end > bytes.len() {
        return Err("msgpack: unexpected end".to_string());
    }
    let slice = &bytes[*cursor..end];
    *cursor = end;
    Ok(slice)
}

impl From<serde_json::Value> for Value {
    fn from(value: serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Nil,
            serde_json::Value::Bool(value) => Self::Bool(value),
            serde_json::Value::Number(value) => {
                if let Some(value) = value.as_i64() {
                    Self::Int(value)
                } else if let Some(value) = value.as_u64() {
                    Self::UInt(value)
                } else {
                    Self::Float(value.as_f64().unwrap_or(0.0))
                }
            }
            serde_json::Value::String(value) => Self::Str(value),
            serde_json::Value::Array(values) => {
                Self::Array(values.into_iter().map(Into::into).collect())
            }
            serde_json::Value::Object(entries) => Self::Map(
                entries
                    .into_iter()
                    .map(|(key, value)| (Self::Str(key), value.into()))
                    .collect(),
            ),
        }
    }
}

impl From<Value> for serde_json::Value {
    fn from(value: Value) -> Self {
        match value {
            Value::Nil => Self::Null,
            Value::Bool(value) => Self::Bool(value),
            Value::Int(value) => Self::Number(value.into()),
            Value::UInt(value) => Self::Number(value.into()),
            Value::Float(value) => serde_json::Number::from_f64(value)
                .map(Self::Number)
                .unwrap_or(Self::Null),
            Value::Str(value) => Self::String(value),
            Value::Bin(value) => Self::Array(
                value
                    .into_iter()
                    .map(|byte| Self::Number(byte.into()))
                    .collect(),
            ),
            Value::Array(values) => Self::Array(values.into_iter().map(Into::into).collect()),
            Value::Map(entries) => Self::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| {
                        let key = match key {
                            Value::Str(value) => value,
                            other => format!("{other:?}"),
                        };
                        (key, value.into())
                    })
                    .collect(),
            ),
        }
    }
}
