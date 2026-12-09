//! Decoder for typed player input packets.
//!
//! Colyseus input packets use the schema wire format but are restricted to flat
//! primitive fields. The first packet from a client is a full snapshot; later
//! packets are deltas. Unreliable packets wrap the last N deltas in a redundancy
//! ring: `[baseSeq][len][slot]...`.

use agoraeus_protocol::{encode_number_into, read_number_f64, read_string};
use agoraeus_schema::{FieldType, PrimitiveType, SchemaType};
use std::collections::VecDeque;

/// A decoded input value.
#[derive(Clone, Debug, PartialEq)]
pub enum InputValue {
    Bool(bool),
    Int(i64),
    UInt(u64),
    F32(f32),
    F64(f64),
    Number(f64),
    String(String),
}

impl InputValue {
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::UInt(value) => i64::try_from(*value).ok(),
            Self::F32(value) => Some(*value as i64),
            Self::F64(value) | Self::Number(value) => Some(*value as i64),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Int(value) => u64::try_from(*value).ok(),
            Self::UInt(value) => Some(*value),
            Self::F32(value) => Some(*value as u64),
            Self::F64(value) | Self::Number(value) => Some(*value as u64),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(value) => Some(*value as f64),
            Self::UInt(value) => Some(*value as f64),
            Self::F32(value) => Some(*value as f64),
            Self::F64(value) | Self::Number(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    /// Linear interpolation for numeric values; non-numeric values snap to the
    /// nearest frame. Used by [`InputBuffer::interpolate`].
    pub fn lerp(&self, other: &Self, t: f64) -> Self {
        let t = t.clamp(0.0, 1.0);
        match (self, other) {
            (Self::F32(a), Self::F32(b)) => Self::F32(*a + (*b - *a) * t as f32),
            (Self::F64(a), Self::F64(b)) => Self::F64(*a + (*b - *a) * t),
            (Self::Number(a), Self::Number(b)) => Self::Number(*a + (*b - *a) * t),
            (Self::Int(a), Self::Int(b)) => Self::Int(*a + ((*b - *a) as f64 * t) as i64),
            (Self::UInt(a), Self::UInt(b)) => {
                let value = *a as f64 + (*b as f64 - *a as f64) * t;
                Self::UInt(value.max(0.0) as u64)
            }
            (Self::Bool(a), Self::Bool(b)) => Self::Bool(if t < 0.5 { *a } else { *b }),
            (Self::String(a), Self::String(b)) => {
                if t < 0.5 {
                    Self::String(a.clone())
                } else {
                    Self::String(b.clone())
                }
            }
            _ => {
                if t < 0.5 {
                    self.clone()
                } else {
                    other.clone()
                }
            }
        }
    }
}

/// Server-advertised input metadata, encoded as the `INPUT_OPTIONS`
/// handshake section.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InputOptions {
    pub stamp_render: bool,
    pub stamp_reckon: bool,
    pub fixed_timestep: Option<u32>,
    pub patch_rate: Option<u32>,
    pub sub_steps: Option<u32>,
}

impl InputOptions {
    pub const fn reckon() -> Self {
        Self {
            stamp_render: false,
            stamp_reckon: true,
            fixed_timestep: None,
            patch_rate: None,
            sub_steps: None,
        }
    }

    pub const fn render() -> Self {
        Self {
            stamp_render: true,
            stamp_reckon: false,
            fixed_timestep: None,
            patch_rate: None,
            sub_steps: None,
        }
    }

    pub const fn both() -> Self {
        Self {
            stamp_render: true,
            stamp_reckon: true,
            fixed_timestep: None,
            patch_rate: None,
            sub_steps: None,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut flags = 0u8;
        if self.stamp_render {
            flags |= 1;
        }
        if self.fixed_timestep.is_some() {
            flags |= 2;
        }
        if self.patch_rate.is_some() {
            flags |= 4;
        }
        if self.sub_steps.is_some() {
            flags |= 8;
        }
        if self.stamp_reckon {
            flags |= 16;
        }
        let mut out = vec![flags];
        if let Some(value) = self.fixed_timestep {
            encode_number_into(&mut out, value as i64);
        }
        if let Some(value) = self.patch_rate {
            encode_number_into(&mut out, value as i64);
        }
        if let Some(value) = self.sub_steps {
            encode_number_into(&mut out, value as i64);
        }
        out
    }
}

/// One decoded input frame.
#[derive(Clone, Debug)]
pub struct InputFrame {
    schema: SchemaType,
    values: Vec<InputValue>,
    seq: u64,
    render_time: u32,
    reckon_time: u32,
}

impl InputFrame {
    pub fn schema(&self) -> SchemaType {
        self.schema
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn get(&self, index: usize) -> Option<&InputValue> {
        self.values.get(index)
    }

    pub fn values(&self) -> &[InputValue] {
        &self.values
    }

    pub fn field_name(&self, index: usize) -> Option<&'static str> {
        if index >= (self.schema.field_count)() {
            return None;
        }
        Some(((self.schema.field_meta)(index)).name)
    }

    pub fn get_by_name(&self, name: &str) -> Option<&InputValue> {
        for index in 0..self.values.len() {
            if self.field_name(index) == Some(name) {
                return self.values.get(index);
            }
        }
        None
    }

    /// Framework input sequence. Reliable inputs are counted by the server;
    /// unreliable inputs use the packet's base sequence plus the slot offset.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Client render timestamp carried by a TIMED packet, in milliseconds.
    pub fn render_time(&self) -> u32 {
        self.render_time
    }

    /// Client reckon timestamp carried by a TIMED packet, in milliseconds.
    pub fn reckon_time(&self) -> u32 {
        self.reckon_time
    }
}

/// Small bounded replay buffer for decoded input frames.
///
/// The room actor keeps one per client for deduplication; applications can
/// also use it in [`crate::Room::on_input_typed`] to retain recent frames for
/// server-side reconciliation or replay.
#[derive(Clone, Debug)]
pub struct InputBuffer {
    capacity: usize,
    frames: VecDeque<InputFrame>,
    last_seq: Option<u64>,
}

impl InputBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            frames: VecDeque::with_capacity(capacity.max(1)),
            last_seq: None,
        }
    }

    /// Push a frame. Returns false for an already-seen or older sequence.
    pub fn push(&mut self, frame: InputFrame) -> bool {
        if let Some(last) = self.last_seq {
            if frame.seq <= last {
                return false;
            }
        }
        self.last_seq = Some(frame.seq);
        self.frames.push_back(frame);
        while self.frames.len() > self.capacity {
            self.frames.pop_front();
        }
        true
    }

    pub fn latest(&self) -> Option<&InputFrame> {
        self.frames.back()
    }

    pub fn len(&self) -> usize {
        self.frames.len()
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    pub fn clear(&mut self) {
        self.frames.clear();
        self.last_seq = None;
    }

    /// Iterate buffered frames oldest to newest.
    pub fn replay(&self) -> impl Iterator<Item = &InputFrame> {
        self.frames.iter()
    }

    /// Iterate frames with `seq >= from`, oldest to newest.
    pub fn replay_from(&self, from: u64) -> impl Iterator<Item = &InputFrame> {
        self.frames.iter().filter(move |frame| frame.seq >= from)
    }

    /// Iterate frames whose render time is at or before `render_time`.
    pub fn replay_at(&self, render_time: u32) -> impl Iterator<Item = &InputFrame> {
        self.frames
            .iter()
            .filter(move |frame| frame.render_time <= render_time)
    }

    /// Interpolate the input state at `render_time` between the two buffered
    /// frames that bracket it. Numeric fields are linearly interpolated; other
    /// fields snap to the nearest frame.
    pub fn interpolate(&self, render_time: u32) -> Option<InputFrame> {
        let first = self.frames.front()?;
        if render_time <= first.render_time {
            return Some(first.clone());
        }
        let last = self.frames.back()?;
        if render_time >= last.render_time {
            return Some(last.clone());
        }
        let pair = self
            .frames
            .iter()
            .zip(self.frames.iter().skip(1))
            .find(|(a, b)| a.render_time <= render_time && render_time <= b.render_time)?;
        let (a, b) = pair;
        let span = b.render_time.saturating_sub(a.render_time) as f64;
        let t = if span > 0.0 {
            (render_time.saturating_sub(a.render_time) as f64 / span).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let values = a
            .values
            .iter()
            .zip(b.values.iter())
            .map(|(left, right)| left.lerp(right, t))
            .collect();
        Some(InputFrame {
            schema: a.schema,
            values,
            seq: b.seq,
            render_time,
            reckon_time: a.reckon_time,
        })
    }
}

/// Per-client input state. Keep one instance for the lifetime of a seat so
/// delta packets can be applied in order.
#[derive(Clone, Debug)]
pub struct InputDecoder {
    schema: SchemaType,
    values: Vec<InputValue>,
    options: InputOptions,
    reckon_baseline: f64,
    reliable_seq: u64,
    last_unreliable_seq: Option<u64>,
}

impl InputDecoder {
    pub fn new(schema: SchemaType, options: InputOptions) -> Self {
        let mut values = Vec::with_capacity((schema.field_count)());
        for index in 0..(schema.field_count)() {
            let meta = (schema.field_meta)(index);
            let value = match meta.field_type {
                FieldType::Primitive(primitive) => default_value(primitive),
                _ => InputValue::Number(0.0),
            };
            values.push(value);
        }
        Self {
            schema,
            values,
            options,
            reckon_baseline: 0.0,
            reliable_seq: 0,
            last_unreliable_seq: None,
        }
    }

    pub fn options(&self) -> InputOptions {
        self.options
    }

    /// Decodes a reliable input body or an unreliable redundancy packet.
    pub fn decode_packet(
        &mut self,
        reliable: bool,
        timed: bool,
        payload: &[u8],
    ) -> Result<Vec<InputFrame>, String> {
        if reliable {
            let (offset, render_time, reckon_time) = if timed {
                self.decode_reliable_stamp(payload)?
            } else {
                (0, 0, 0)
            };
            self.reliable_seq += 1;
            let frame = self.apply_with(
                &payload[offset..],
                self.reliable_seq,
                render_time,
                reckon_time,
            )?;
            return Ok(vec![frame]);
        }

        let (offset, stamps, render_deltas) = if timed {
            self.decode_unreliable_stamps(payload)?
        } else {
            (0, Vec::new(), Vec::new())
        };
        let mut cursor = offset;
        let base_seq = read_wire_uint(payload, &mut cursor)?;
        let mut frames = Vec::new();
        let mut slot = 0usize;
        while cursor < payload.len() {
            let len = read_wire_uint(payload, &mut cursor)? as usize;
            let end = cursor
                .checked_add(len)
                .ok_or_else(|| "input slot length overflow".to_string())?;
            if end > payload.len() {
                return Err("truncated unreliable input slot".to_string());
            }
            let seq = base_seq + slot as u64;
            let (render_time, reckon_time) = if stamps.len() > slot {
                let stamp = stamps[slot];
                if self.options.stamp_reckon && self.options.stamp_render {
                    let render_delta = render_deltas.get(slot).copied().unwrap_or(0);
                    (stamp.saturating_sub(render_delta), stamp)
                } else if self.options.stamp_reckon {
                    (0, stamp)
                } else {
                    (stamp, 0)
                }
            } else {
                (0, 0)
            };
            if self.last_unreliable_seq.is_none_or(|last| seq > last) {
                let frame =
                    self.apply_with(&payload[cursor..end], seq, render_time, reckon_time)?;
                self.last_unreliable_seq = Some(seq);
                frames.push(frame);
            }
            cursor = end;
            slot += 1;
        }
        Ok(frames)
    }

    /// Parse `[signed delta][uint16 renderDelta?]`, updating the reliable
    /// baseline. Returns the body slice and the resolved timestamps.
    fn decode_reliable_stamp(&mut self, payload: &[u8]) -> Result<(usize, u32, u32), String> {
        let (delta, mut offset) = read_number_f64(payload, 0)?;
        self.reckon_baseline += delta;
        let mut render_time = 0u32;
        let mut reckon_time = 0u32;
        if self.options.stamp_reckon {
            reckon_time = clamp_u32(self.reckon_baseline);
        }
        if self.options.stamp_render {
            if self.options.stamp_reckon {
                let (render_delta, next) = read_raw_u16(payload, offset)?;
                offset = next;
                render_time = reckon_time.saturating_sub(render_delta as u32);
            } else {
                render_time = clamp_u32(self.reckon_baseline);
            }
        }
        if !self.options.stamp_reckon && !self.options.stamp_render {
            reckon_time = clamp_u32(self.reckon_baseline);
        }
        Ok((offset, render_time, reckon_time))
    }

    /// Parse the unreliable TIMED stamp block and return the ring offset plus
    /// per-slot stamps (oldest to newest) and render deltas.
    fn decode_unreliable_stamps(
        &mut self,
        payload: &[u8],
    ) -> Result<(usize, Vec<u32>, Vec<u32>), String> {
        let mut offset = 0usize;
        let count = read_wire_uint(payload, &mut offset)? as usize;
        if count == 0 {
            return Ok((offset, Vec::new(), Vec::new()));
        }
        let (newest, next) = read_raw_u32(payload, offset)?;
        offset = next;
        let mut deltas = Vec::with_capacity(count.saturating_sub(1));
        for _ in 1..count {
            let (delta, next) = read_number_f64(payload, offset)?;
            offset = next;
            deltas.push(delta);
        }
        let mut stamps = vec![0u32; count];
        stamps[count - 1] = newest;
        let mut current = newest as f64;
        for (index, delta) in deltas.iter().enumerate() {
            current -= *delta;
            stamps[count - 2 - index] = clamp_u32(current);
        }

        let mut render_deltas = Vec::new();
        if self.options.stamp_reckon && self.options.stamp_render {
            let (newest_render, next) = read_raw_u16(payload, offset)?;
            offset = next;
            let mut render_series = Vec::with_capacity(count.saturating_sub(1));
            for _ in 1..count {
                let (delta, next) = read_number_f64(payload, offset)?;
                offset = next;
                render_series.push(delta);
            }
            render_deltas = vec![0u32; count];
            render_deltas[count - 1] = newest_render as u32;
            let mut current = newest_render as f64;
            for (index, delta) in render_series.iter().enumerate() {
                current -= *delta;
                render_deltas[count - 2 - index] = clamp_u32(current);
            }
        }
        Ok((offset, stamps, render_deltas))
    }

    /// Applies one schema-style input delta and returns the resulting frame.
    pub fn apply(&mut self, bytes: &[u8]) -> Result<InputFrame, String> {
        self.apply_with(bytes, 0, 0, 0)
    }

    fn apply_with(
        &mut self,
        bytes: &[u8],
        seq: u64,
        render_time: u32,
        reckon_time: u32,
    ) -> Result<InputFrame, String> {
        let mut offset = 0;
        while offset < bytes.len() {
            let first = bytes[offset];
            offset += 1;
            let operation = first & 0xc0;
            let index = (first & 0x3f) as usize;
            if index >= self.values.len() {
                return Err(format!("input field index {index} out of range"));
            }
            match operation {
                0x00 | 0x80 => {
                    let meta = (self.schema.field_meta)(index);
                    let primitive = match meta.field_type {
                        FieldType::Primitive(primitive) => primitive,
                        _ => return Err(format!("input field '{}' is not a primitive", meta.name)),
                    };
                    let (value, next) = read_primitive(primitive, bytes, offset)?;
                    self.values[index] = value;
                    offset = next;
                }
                // DELETE has no payload. Input fields are never removed in
                // practice, but resetting to the zero value is the closest
                // schema-compatible behavior.
                0x40 => {
                    let meta = (self.schema.field_meta)(index);
                    if let FieldType::Primitive(primitive) = meta.field_type {
                        self.values[index] = default_value(primitive);
                    }
                }
                _ => return Err(format!("unsupported input operation 0x{operation:02x}")),
            }
        }

        Ok(InputFrame {
            schema: self.schema,
            values: self.values.clone(),
            seq,
            render_time,
            reckon_time,
        })
    }
}

fn clamp_u32(value: f64) -> u32 {
    if !value.is_finite() || value <= 0.0 {
        0
    } else {
        value.min(u32::MAX as f64) as u32
    }
}

fn read_raw_u16(bytes: &[u8], offset: usize) -> Result<(u16, usize), String> {
    let raw = read_array::<2>(bytes, offset, "uint16")?;
    Ok((u16::from_le_bytes(raw), offset + 2))
}

fn read_raw_u32(bytes: &[u8], offset: usize) -> Result<(u32, usize), String> {
    let raw = read_array::<4>(bytes, offset, "uint32")?;
    Ok((u32::from_le_bytes(raw), offset + 4))
}

fn default_value(primitive: PrimitiveType) -> InputValue {
    match primitive {
        PrimitiveType::Boolean => InputValue::Bool(false),
        PrimitiveType::String => InputValue::String(String::new()),
        PrimitiveType::Number => InputValue::Number(0.0),
        PrimitiveType::Int8 | PrimitiveType::Int16 | PrimitiveType::Int32 => InputValue::Int(0),
        PrimitiveType::Int64 => InputValue::Int(0),
        PrimitiveType::Uint8 | PrimitiveType::Uint16 | PrimitiveType::Uint32 => InputValue::UInt(0),
        PrimitiveType::Uint64 => InputValue::UInt(0),
        PrimitiveType::Float32 => InputValue::F32(0.0),
        PrimitiveType::Float64 => InputValue::F64(0.0),
    }
}

fn read_wire_uint(bytes: &[u8], offset: &mut usize) -> Result<u64, String> {
    let (value, next) = agoraeus_protocol::read_number(bytes, *offset)?;
    *offset = next;
    if value < 0 {
        return Err(format!("expected uint input length, got {value}"));
    }
    Ok(value as u64)
}

fn read_primitive(
    primitive: PrimitiveType,
    bytes: &[u8],
    offset: usize,
) -> Result<(InputValue, usize), String> {
    match primitive {
        PrimitiveType::Boolean => {
            let value = *bytes.get(offset).ok_or("truncated bool")?;
            Ok((InputValue::Bool(value != 0), offset + 1))
        }
        PrimitiveType::Int8 => {
            let value = *bytes.get(offset).ok_or("truncated int8")? as i8;
            Ok((InputValue::Int(value as i64), offset + 1))
        }
        PrimitiveType::Uint8 => {
            let value = *bytes.get(offset).ok_or("truncated uint8")?;
            Ok((InputValue::UInt(value as u64), offset + 1))
        }
        PrimitiveType::Int16 => {
            let raw = read_array::<2>(bytes, offset, "int16")?;
            Ok((InputValue::Int(i16::from_le_bytes(raw) as i64), offset + 2))
        }
        PrimitiveType::Uint16 => {
            let raw = read_array::<2>(bytes, offset, "uint16")?;
            Ok((InputValue::UInt(u16::from_le_bytes(raw) as u64), offset + 2))
        }
        PrimitiveType::Int32 => {
            let raw = read_array::<4>(bytes, offset, "int32")?;
            Ok((InputValue::Int(i32::from_le_bytes(raw) as i64), offset + 4))
        }
        PrimitiveType::Uint32 => {
            let raw = read_array::<4>(bytes, offset, "uint32")?;
            Ok((InputValue::UInt(u32::from_le_bytes(raw) as u64), offset + 4))
        }
        PrimitiveType::Int64 => {
            let raw = read_array::<8>(bytes, offset, "int64")?;
            Ok((InputValue::Int(i64::from_le_bytes(raw)), offset + 8))
        }
        PrimitiveType::Uint64 => {
            let raw = read_array::<8>(bytes, offset, "uint64")?;
            Ok((InputValue::UInt(u64::from_le_bytes(raw)), offset + 8))
        }
        PrimitiveType::Float32 => {
            // Schema primitive float fields are raw little-endian; the
            // 0xca/0xcb prefixes belong to the generic `number` encoding.
            let raw = read_array::<4>(bytes, offset, "float32")?;
            Ok((InputValue::F32(f32::from_le_bytes(raw)), offset + 4))
        }
        PrimitiveType::Float64 => {
            let raw = read_array::<8>(bytes, offset, "float64")?;
            Ok((InputValue::F64(f64::from_le_bytes(raw)), offset + 8))
        }
        PrimitiveType::String => {
            let (value, next) = read_string(bytes, offset)?;
            Ok((InputValue::String(value), next))
        }
        PrimitiveType::Number => {
            let (value, next) = read_number_f64(bytes, offset)?;
            Ok((InputValue::Number(value), next))
        }
    }
}

fn read_array<const N: usize>(bytes: &[u8], offset: usize, label: &str) -> Result<[u8; N], String> {
    let end = offset + N;
    let slice = bytes
        .get(offset..end)
        .ok_or_else(|| format!("truncated {label}"))?;
    let mut out = [0u8; N];
    out.copy_from_slice(slice);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agoraeus_schema::Schema;

    #[derive(Schema)]
    struct TestInput {
        x: f32,
    }

    fn frame(seq: u64, render_time: u32, x: f32) -> InputFrame {
        InputFrame {
            schema: SchemaType::of::<TestInput>(),
            values: vec![InputValue::F32(x)],
            seq,
            render_time,
            reckon_time: render_time,
        }
    }

    #[test]
    fn interpolates_numeric_fields_at_render_time() {
        let mut buffer = InputBuffer::new(8);
        buffer.push(frame(1, 100, 0.0));
        buffer.push(frame(2, 200, 10.0));

        assert_eq!(
            buffer.interpolate(150).unwrap().get(0),
            Some(&InputValue::F32(5.0))
        );
        assert_eq!(
            buffer.interpolate(50).unwrap().get(0),
            Some(&InputValue::F32(0.0))
        );
        assert_eq!(
            buffer.interpolate(250).unwrap().get(0),
            Some(&InputValue::F32(10.0))
        );
    }
}
