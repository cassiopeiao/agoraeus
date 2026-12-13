//! Colyseus wire protocol and msgpack codec.
//!
//! Contains protocol opcodes, close/error codes, frame parsers and encoders,
//! plus a dependency-free msgpack implementation that also understands the
//! msgpackr record extensions used by the official JavaScript SDK.
//!
//! Numeric fields in the Colyseus handshake use the schema `number` encoding
//! (little-endian), not plain msgpack integers.

#![forbid(unsafe_code)]

pub mod msgpack;

pub mod protocol {
    pub const JOIN_ROOM: u8 = 10;
    pub const ERROR: u8 = 11;
    pub const LEAVE_ROOM: u8 = 12;
    pub const ROOM_DATA: u8 = 13;
    pub const ROOM_STATE: u8 = 14;
    pub const ROOM_STATE_PATCH: u8 = 15;
    pub const ROOM_DATA_SCHEMA: u8 = 16;
    pub const ROOM_DATA_BYTES: u8 = 17;
    pub const PING: u8 = 18;
    pub const ROOM_INPUT_RELIABLE: u8 = 19;
    pub const ROOM_INPUT_UNRELIABLE: u8 = 20;
    pub const ROOM_REQUEST: u8 = 21;
    pub const ROOM_RESPONSE: u8 = 22;

    pub const CODE_MASK: u8 = 0x1f;
    pub const MODIFIER_MASK: u8 = 0xe0;
    pub const UNRELIABLE: u8 = 0x40;
    pub const TIMED: u8 = 0x80;

    pub mod close_code {
        pub const NORMAL_CLOSURE: u16 = 1000;
        pub const GOING_AWAY: u16 = 1001;
        pub const CONSENTED: u16 = 4000;
        pub const SERVER_SHUTDOWN: u16 = 4001;
        pub const WITH_ERROR: u16 = 4002;
        pub const FAILED_TO_RECONNECT: u16 = 4003;
        pub const MAY_TRY_RECONNECT: u16 = 4010;
    }

    pub mod error_code {
        pub const MATCHMAKE_NO_HANDLER: u32 = 520;
        pub const MATCHMAKE_INVALID_CRITERIA: u32 = 521;
        pub const MATCHMAKE_INVALID_ROOM_ID: u32 = 522;
        pub const MATCHMAKE_UNHANDLED: u32 = 523;
        pub const MATCHMAKE_EXPIRED: u32 = 524;
        pub const AUTH_FAILED: u32 = 525;
        pub const APPLICATION_ERROR: u32 = 526;
        pub const INVALID_PAYLOAD: u32 = 4217;
    }

    pub mod response_status {
        pub const OK: u8 = 0;
        pub const REJECTED: u8 = 1;
        pub const ERROR: u8 = 2;
    }

    pub mod handshake_section {
        pub const INPUT_REFLECTION: u8 = 1;
        pub const INPUT_OPTIONS: u8 = 2;
    }
}

pub use protocol::*;

use msgpack::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageType {
    String(String),
    Number(i64),
}

impl From<&str> for MessageType {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<String> for MessageType {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<i64> for MessageType {
    fn from(value: i64) -> Self {
        Self::Number(value)
    }
}

#[derive(Clone, Debug)]
pub enum ClientFrame {
    JoinAck,
    Leave,
    Ping,
    RoomData {
        message_type: MessageType,
        data: Value,
    },
    RoomDataBytes {
        message_type: String,
        payload: Vec<u8>,
    },
    RoomDataSchema {
        message_type: MessageType,
        payload: Vec<u8>,
    },
    Input {
        reliable: bool,
        timed: bool,
        payload: Vec<u8>,
    },
    Request {
        request_id: u64,
        message_type: MessageType,
        data: Value,
    },
    Unknown {
        code: u8,
    },
}

/// Encodes a schema-style number (the same representation used by
/// `@colyseus/schema` for indexes, ids and lengths).
/// Schema-style number encoding (`@colyseus/schema` `encode.number`).
/// Protocol lengths, error codes and request ids use this format, not
/// canonical msgpack integers: the 16/32/64-bit payloads are little-endian.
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
        } else if value < 0x1_0000_0000 {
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
        } else if value >= -0x8000_0000 {
            out.push(0xd2);
            out.extend_from_slice(&(value as i32).to_le_bytes());
        } else {
            out.push(0xd3);
            out.extend_from_slice(&value.to_le_bytes());
        }
    }
}

fn write_uint(out: &mut Vec<u8>, value: u64) {
    write_number(out, value as f64);
}

fn write_int(out: &mut Vec<u8>, value: i64) {
    write_number(out, value as f64);
}

/// Encode a signed integer using the schema `number` wire format. Used by
/// protocol-level numeric fields such as input-options metadata.
pub fn encode_number_into(out: &mut Vec<u8>, value: i64) {
    write_number(out, value as f64);
}

pub fn read_number(bytes: &[u8], offset: usize) -> Result<(i64, usize), String> {
    let prefix = *bytes
        .get(offset)
        .ok_or_else(|| "missing number".to_string())?;
    let mut cursor = offset + 1;
    let value = if prefix < 0x80 {
        prefix as i64
    } else if prefix == 0xca {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated float32".to_string())?;
        cursor += 4;
        f32::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xcb {
        let raw = bytes
            .get(cursor..cursor + 8)
            .ok_or_else(|| "truncated float64".to_string())?;
        cursor += 8;
        f64::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xcc {
        let v = *bytes
            .get(cursor)
            .ok_or_else(|| "truncated uint8".to_string())?;
        cursor += 1;
        v as i64
    } else if prefix == 0xcd {
        let raw = bytes
            .get(cursor..cursor + 2)
            .ok_or_else(|| "truncated uint16".to_string())?;
        cursor += 2;
        u16::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xce {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated uint32".to_string())?;
        cursor += 4;
        u32::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xcf {
        let raw = bytes
            .get(cursor..cursor + 8)
            .ok_or_else(|| "truncated uint64".to_string())?;
        cursor += 8;
        u64::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xd0 {
        let v = *bytes
            .get(cursor)
            .ok_or_else(|| "truncated int8".to_string())?;
        cursor += 1;
        v as i8 as i64
    } else if prefix == 0xd1 {
        let raw = bytes
            .get(cursor..cursor + 2)
            .ok_or_else(|| "truncated int16".to_string())?;
        cursor += 2;
        i16::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xd2 {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated int32".to_string())?;
        cursor += 4;
        i32::from_le_bytes(raw.try_into().unwrap()) as i64
    } else if prefix == 0xd3 {
        let raw = bytes
            .get(cursor..cursor + 8)
            .ok_or_else(|| "truncated int64".to_string())?;
        cursor += 8;
        i64::from_le_bytes(raw.try_into().unwrap())
    } else if prefix >= 0xe0 {
        (prefix as i8) as i64
    } else {
        return Err(format!("expected number, got prefix 0x{prefix:02x}"));
    };
    Ok((value, cursor))
}

pub fn read_number_f64(bytes: &[u8], offset: usize) -> Result<(f64, usize), String> {
    let prefix = *bytes
        .get(offset)
        .ok_or_else(|| "missing number".to_string())?;
    let mut cursor = offset + 1;
    let value = if prefix < 0x80 {
        prefix as f64
    } else if prefix == 0xca {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated float32".to_string())?;
        cursor += 4;
        f32::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix == 0xcb {
        let raw = bytes
            .get(cursor..cursor + 8)
            .ok_or_else(|| "truncated float64".to_string())?;
        cursor += 8;
        f64::from_le_bytes(raw.try_into().unwrap())
    } else if prefix == 0xcc {
        let v = *bytes
            .get(cursor)
            .ok_or_else(|| "truncated uint8".to_string())?;
        cursor += 1;
        v as f64
    } else if prefix == 0xcd {
        let raw = bytes
            .get(cursor..cursor + 2)
            .ok_or_else(|| "truncated uint16".to_string())?;
        cursor += 2;
        u16::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix == 0xce {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated uint32".to_string())?;
        cursor += 4;
        u32::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix == 0xcf {
        let raw = bytes
            .get(cursor..cursor + 8)
            .ok_or_else(|| "truncated uint64".to_string())?;
        cursor += 8;
        u64::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix == 0xd0 {
        let v = *bytes
            .get(cursor)
            .ok_or_else(|| "truncated int8".to_string())?;
        cursor += 1;
        v as i8 as f64
    } else if prefix == 0xd1 {
        let raw = bytes
            .get(cursor..cursor + 2)
            .ok_or_else(|| "truncated int16".to_string())?;
        cursor += 2;
        i16::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix == 0xd2 {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated int32".to_string())?;
        cursor += 4;
        i32::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix == 0xd3 {
        let raw = bytes
            .get(cursor..cursor + 8)
            .ok_or_else(|| "truncated int64".to_string())?;
        cursor += 8;
        i64::from_le_bytes(raw.try_into().unwrap()) as f64
    } else if prefix >= 0xe0 {
        (prefix as i8) as f64
    } else {
        return Err(format!("expected number, got prefix 0x{prefix:02x}"));
    };
    Ok((value, cursor))
}

pub fn read_string(bytes: &[u8], offset: usize) -> Result<(String, usize), String> {
    let prefix = *bytes
        .get(offset)
        .ok_or_else(|| "missing string".to_string())?;
    let mut cursor = offset + 1;
    let len = if (0xa0..=0xbf).contains(&prefix) {
        (prefix & 0x1f) as usize
    } else if prefix == 0xd9 {
        let v = *bytes
            .get(cursor)
            .ok_or_else(|| "truncated str8".to_string())?;
        cursor += 1;
        v as usize
    } else if prefix == 0xda {
        let raw = bytes
            .get(cursor..cursor + 2)
            .ok_or_else(|| "truncated str16".to_string())?;
        cursor += 2;
        u16::from_le_bytes(raw.try_into().unwrap()) as usize
    } else if prefix == 0xdb {
        let raw = bytes
            .get(cursor..cursor + 4)
            .ok_or_else(|| "truncated str32".to_string())?;
        cursor += 4;
        u32::from_le_bytes(raw.try_into().unwrap()) as usize
    } else {
        return Err(format!("expected string, got prefix 0x{prefix:02x}"));
    };
    let raw = bytes
        .get(cursor..cursor + len)
        .ok_or_else(|| "truncated string body".to_string())?;
    let value = std::str::from_utf8(raw)
        .map_err(|error| error.to_string())?
        .to_string();
    Ok((value, cursor + len))
}

/// Writes a schema `number` length prefix (little-endian), as used by
/// WebTransport frame reassembly.
pub fn write_len(out: &mut Vec<u8>, value: u64) {
    write_uint(out, value);
}

pub fn write_string(out: &mut Vec<u8>, value: &str) {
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

pub fn encode_join(
    reconnection_token: &str,
    serializer_id: &str,
    handshake: &[u8],
    sections: &[(u8, Vec<u8>)],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + handshake.len());
    out.push(protocol::JOIN_ROOM);
    out.push(reconnection_token.len() as u8);
    out.extend_from_slice(reconnection_token.as_bytes());
    out.push(serializer_id.len() as u8);
    out.extend_from_slice(serializer_id.as_bytes());
    write_uint(&mut out, handshake.len() as u64);
    out.extend_from_slice(handshake);
    for (tag, payload) in sections {
        out.push(*tag);
        write_uint(&mut out, payload.len() as u64);
        out.extend_from_slice(payload);
    }
    out
}

pub fn encode_error(code: u32, message: &str) -> Vec<u8> {
    let mut out = vec![protocol::ERROR];
    write_uint(&mut out, code as u64);
    write_string(&mut out, message);
    out
}

pub fn encode_room_data(message_type: &str, data: &Value) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_DATA];
    write_string(&mut out, message_type);
    msgpack::encode_into(data, &mut out);
    out
}

pub fn encode_room_data_empty(message_type: &MessageType) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_DATA];
    match message_type {
        MessageType::String(value) => write_string(&mut out, value),
        MessageType::Number(value) => write_int(&mut out, *value),
    }
    out
}

pub fn encode_room_data_number(message_type: i64, data: &Value) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_DATA];
    write_int(&mut out, message_type);
    msgpack::encode_into(data, &mut out);
    out
}

pub fn encode_room_data_type(message_type: &MessageType, data: &Value) -> Vec<u8> {
    match message_type {
        MessageType::String(value) => encode_room_data(value, data),
        MessageType::Number(value) => encode_room_data_number(*value, data),
    }
}

pub fn encode_room_data_bytes(message_type: &str, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_DATA_BYTES];
    write_string(&mut out, message_type);
    out.extend_from_slice(payload);
    out
}

pub fn encode_room_data_schema(message_type: &MessageType, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_DATA_SCHEMA];
    match message_type {
        MessageType::String(value) => write_string(&mut out, value),
        MessageType::Number(value) => write_int(&mut out, *value),
    }
    out.extend_from_slice(payload);
    out
}

pub fn encode_request(request_id: u64, message_type: &MessageType, data: &Value) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_REQUEST];
    write_uint(&mut out, request_id);
    match message_type {
        MessageType::String(value) => write_string(&mut out, value),
        MessageType::Number(value) => write_int(&mut out, *value),
    }
    msgpack::encode_into(data, &mut out);
    out
}

pub fn encode_response(request_id: u64, status: u8, payload: Option<&Value>) -> Vec<u8> {
    let mut out = vec![protocol::ROOM_RESPONSE];
    write_uint(&mut out, request_id);
    out.push(status);
    if let Some(payload) = payload {
        msgpack::encode_into(payload, &mut out);
    }
    out
}

pub fn encode_state(full_state: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(full_state.len() + 1);
    out.push(protocol::ROOM_STATE);
    out.extend_from_slice(full_state);
    out
}

pub fn encode_state_patch(patch: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(patch.len() + 1);
    out.push(protocol::ROOM_STATE_PATCH);
    out.extend_from_slice(patch);
    out
}

pub fn parse_client_frame(bytes: &[u8]) -> Result<ClientFrame, String> {
    let mut decoder = msgpack::Decoder::new();
    parse_client_frame_with(bytes, &mut decoder)
}

pub fn parse_client_frame_with(
    bytes: &[u8],
    decoder: &mut msgpack::Decoder,
) -> Result<ClientFrame, String> {
    let raw = *bytes.first().ok_or_else(|| "empty frame".to_string())?;
    let code = raw & protocol::CODE_MASK;

    match code {
        protocol::JOIN_ROOM => Ok(ClientFrame::JoinAck),
        protocol::LEAVE_ROOM => Ok(ClientFrame::Leave),
        protocol::PING => Ok(ClientFrame::Ping),
        protocol::ROOM_DATA => {
            let (message_type, offset) = read_message_type_with(bytes, 1, decoder)?;
            let data = if offset < bytes.len() {
                decoder.decode_at(bytes, offset)?.0
            } else {
                Value::Nil
            };
            Ok(ClientFrame::RoomData { message_type, data })
        }
        protocol::ROOM_DATA_BYTES => {
            let offset = 1;
            let (message_type, offset) = read_string_at(bytes, offset)?;
            Ok(ClientFrame::RoomDataBytes {
                message_type,
                payload: bytes[offset..].to_vec(),
            })
        }
        protocol::ROOM_DATA_SCHEMA => {
            let (message_type, offset) = read_message_type_at(bytes, 1)?;
            Ok(ClientFrame::RoomDataSchema {
                message_type,
                payload: bytes[offset..].to_vec(),
            })
        }
        protocol::ROOM_INPUT_RELIABLE | protocol::ROOM_INPUT_UNRELIABLE => Ok(ClientFrame::Input {
            reliable: code == protocol::ROOM_INPUT_RELIABLE,
            timed: raw & protocol::TIMED != 0,
            payload: bytes[1..].to_vec(),
        }),
        protocol::ROOM_REQUEST => {
            let (request_id, offset) = read_number_at(bytes, 1)?;
            let (message_type, offset) = read_message_type_with(bytes, offset, decoder)?;
            let (data, _) = decoder.decode_at(bytes, offset)?;
            Ok(ClientFrame::Request {
                request_id: request_id.max(0) as u64,
                message_type,
                data,
            })
        }
        other => Ok(ClientFrame::Unknown { code: other }),
    }
}

fn is_string_prefix(prefix: u8) -> bool {
    (0xa1..=0xbf).contains(&prefix) || matches!(prefix, 0xd9..=0xdb)
}

fn read_message_type_with(
    bytes: &[u8],
    offset: usize,
    _decoder: &mut msgpack::Decoder,
) -> Result<(MessageType, usize), String> {
    read_message_type_at(bytes, offset)
}

fn read_message_type_at(bytes: &[u8], offset: usize) -> Result<(MessageType, usize), String> {
    let prefix = *bytes
        .get(offset)
        .ok_or_else(|| "missing message type".to_string())?;
    if is_string_prefix(prefix) {
        let (value, next) = read_string(bytes, offset)?;
        Ok((MessageType::String(value), next))
    } else {
        let (value, next) = read_number(bytes, offset)?;
        Ok((MessageType::Number(value), next))
    }
}

fn read_string_at(bytes: &[u8], offset: usize) -> Result<(String, usize), String> {
    read_string(bytes, offset)
}

fn read_number_at(bytes: &[u8], offset: usize) -> Result<(i64, usize), String> {
    read_number(bytes, offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_room_data_encodes_string_and_numeric_types() {
        let text = encode_room_data_type(
            &MessageType::String("chat".into()),
            &Value::Str("hi".into()),
        );
        match parse_client_frame(&text).unwrap() {
            ClientFrame::RoomData { message_type, data } => {
                assert_eq!(message_type, MessageType::String("chat".into()));
                assert_eq!(data.as_str(), Some("hi"));
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        let numeric = encode_room_data_type(&MessageType::Number(7), &Value::UInt(3));
        match parse_client_frame(&numeric).unwrap() {
            ClientFrame::RoomData { message_type, data } => {
                assert_eq!(message_type, MessageType::Number(7));
                assert_eq!(data.as_i64(), Some(3));
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn error_code_uses_schema_number_encoding() {
        let frame = encode_error(525, "missing token");
        assert_eq!(frame[0], protocol::ERROR);
        // 525 is a uint16 in schema's little-endian number format.
        assert_eq!(&frame[1..4], &[0xcd, 0x0d, 0x02]);
        let (code, offset) = read_number(&frame, 1).unwrap();
        assert_eq!(code, 525);
        let (message, _) = read_string(&frame, offset).unwrap();
        assert_eq!(message, "missing token");
    }

    #[test]
    fn empty_room_data_decodes_as_nil() {
        let frame = encode_room_data_empty(&MessageType::String("gone".into()));
        let mut decoder = msgpack::Decoder::default();
        match parse_client_frame_with(&frame, &mut decoder).unwrap() {
            ClientFrame::RoomData { message_type, data } => {
                assert_eq!(message_type, MessageType::String("gone".into()));
                assert_eq!(data, Value::Nil);
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn request_ids_and_numeric_types_survive_varint_sized_values() {
        let data = Value::Map(vec![(Value::Str("n".into()), Value::UInt(7))]);
        let frame = encode_request(1000, &MessageType::Number(300), &data);
        assert_eq!(&frame[1..4], &[0xcd, 0xe8, 0x03]);
        let (request_id, offset) = read_number(&frame, 1).unwrap();
        assert_eq!(request_id, 1000);
        let (message_type, offset) = read_number(&frame, offset).unwrap();
        assert_eq!(message_type, 300);
        let (decoded, _) = msgpack::decode_at(&frame, offset).unwrap();
        assert_eq!(decoded.get("n").and_then(Value::as_i64), Some(7));
    }

    #[test]
    fn input_frames_keep_modifiers_and_raw_body() {
        let reliable = parse_client_frame(&[protocol::ROOM_INPUT_RELIABLE, 1, 2, 3]).unwrap();
        match reliable {
            ClientFrame::Input {
                reliable,
                timed,
                payload,
            } => {
                assert!(reliable);
                assert!(!timed);
                assert_eq!(payload, vec![1, 2, 3]);
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        let unreliable =
            parse_client_frame(&[protocol::ROOM_INPUT_UNRELIABLE | protocol::TIMED, 9]).unwrap();
        match unreliable {
            ClientFrame::Input {
                reliable,
                timed,
                payload,
            } => {
                assert!(!reliable);
                assert!(timed);
                assert_eq!(payload, vec![9]);
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn room_data_schema_carries_type_and_payload() {
        let frame = [
            protocol::ROOM_DATA_SCHEMA,
            0xa4,
            b't',
            b'e',
            b's',
            b't',
            1,
            2,
        ];
        match parse_client_frame(&frame).unwrap() {
            ClientFrame::RoomDataSchema {
                message_type,
                payload,
            } => {
                assert_eq!(message_type, MessageType::String("test".into()));
                assert_eq!(payload, vec![1, 2]);
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn room_data_schema_accepts_numeric_type_id() {
        let frame = [protocol::ROOM_DATA_SCHEMA, 5, 1, 2];
        match parse_client_frame(&frame).unwrap() {
            ClientFrame::RoomDataSchema {
                message_type,
                payload,
            } => {
                assert_eq!(message_type, MessageType::Number(5));
                assert_eq!(payload, vec![1, 2]);
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn long_strings_use_little_endian_lengths() {
        let message = "x".repeat(300);
        let frame = encode_error(1, &message);
        assert_eq!(frame[0], protocol::ERROR);
        // code 1 is a positive fixint, then str16 length little-endian.
        assert_eq!(&frame[2..5], &[0xda, 0x2c, 0x01]);
        let (code, offset) = read_number(&frame, 1).unwrap();
        assert_eq!(code, 1);
        let (decoded, _) = read_string(&frame, offset).unwrap();
        assert_eq!(decoded, message);
    }

    #[test]
    fn join_handshake_length_is_not_truncated() {
        let handshake = vec![0xabu8; 300];
        let frame = encode_join("token", "schema", &handshake, &[(1, vec![1, 2, 3])]);
        let payload_len = frame[1] as usize;
        let serializer_len = frame[2 + payload_len] as usize;
        let offset = 3 + payload_len + serializer_len;
        assert_eq!(&frame[offset..offset + 3], &[0xcd, 0x2c, 0x01]);
        let (length, next) = read_number(&frame, offset).unwrap();
        assert_eq!(length, 300);
        assert_eq!(&frame[next..next + 300], &handshake[..]);
        let section_offset = next + 300;
        assert_eq!(frame[section_offset], 1);
        let (section_len, section_start) = read_number(&frame, section_offset + 1).unwrap();
        assert_eq!(section_len, 3);
        assert_eq!(&frame[section_start..section_start + 3], &[1, 2, 3]);
    }
}
