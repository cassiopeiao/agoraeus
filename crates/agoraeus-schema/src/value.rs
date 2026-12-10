use crate::meta::{FieldValue, PrimitiveType, StateValue, ValueType};

macro_rules! primitive_value {
    ($ty:ty, $variant:ident, $primitive:ident) => {
        impl StateValue for $ty {
            fn value_type() -> ValueType {
                ValueType::Primitive(PrimitiveType::$primitive)
            }

            fn to_field_value(&self) -> FieldValue<'_> {
                FieldValue::$variant(*self)
            }
        }
    };
}

primitive_value!(i8, Int8, Int8);
primitive_value!(u8, Uint8, Uint8);
primitive_value!(i16, Int16, Int16);
primitive_value!(u16, Uint16, Uint16);
primitive_value!(i32, Int32, Int32);
primitive_value!(u32, Uint32, Uint32);
primitive_value!(i64, Int64, Int64);
primitive_value!(u64, Uint64, Uint64);
primitive_value!(f32, Float32, Float32);
primitive_value!(bool, Boolean, Boolean);

impl StateValue for String {
    fn value_type() -> ValueType {
        ValueType::Primitive(PrimitiveType::String)
    }

    fn to_field_value(&self) -> FieldValue<'_> {
        FieldValue::String(self)
    }
}

impl StateValue for f64 {
    fn value_type() -> ValueType {
        ValueType::Primitive(PrimitiveType::Number)
    }

    fn to_field_value(&self) -> FieldValue<'_> {
        FieldValue::Number(*self)
    }
}

impl StateValue for Option<String> {
    fn value_type() -> ValueType {
        ValueType::Primitive(PrimitiveType::String)
    }

    fn to_field_value(&self) -> FieldValue<'_> {
        FieldValue::String(self.as_deref().unwrap_or(""))
    }
}
