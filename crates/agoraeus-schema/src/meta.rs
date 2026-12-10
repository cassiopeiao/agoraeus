use std::any::TypeId;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

/// Primitive wire types understood by the `@colyseus/schema` codec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrimitiveType {
    String,
    Number,
    Boolean,
    Int8,
    Uint8,
    Int16,
    Uint16,
    Int32,
    Uint32,
    Int64,
    Uint64,
    Float32,
    Float64,
}

impl PrimitiveType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Number => "number",
            Self::Boolean => "boolean",
            Self::Int8 => "int8",
            Self::Uint8 => "uint8",
            Self::Int16 => "int16",
            Self::Uint16 => "uint16",
            Self::Int32 => "int32",
            Self::Uint32 => "uint32",
            Self::Int64 => "int64",
            Self::Uint64 => "uint64",
            Self::Float32 => "float32",
            Self::Float64 => "float64",
        }
    }
}

/// The declared type of a value inside a collection.
#[derive(Clone, Copy, Debug)]
pub enum ValueType {
    Primitive(PrimitiveType),
    Ref(SchemaType),
}

impl ValueType {
    pub fn as_field_type(self) -> FieldType {
        match self {
            Self::Primitive(p) => FieldType::Primitive(p),
            Self::Ref(s) => FieldType::Ref(s),
        }
    }
}

/// A field of a schema class.
#[derive(Clone, Copy, Debug)]
pub enum FieldType {
    Primitive(PrimitiveType),
    Ref(SchemaType),
    Array(ValueType),
    Map(ValueType),
    Set(ValueType),
    Collection(ValueType),
}

impl FieldType {
    pub fn type_name(self) -> &'static str {
        match self {
            Self::Primitive(p) => p.as_str(),
            Self::Ref(_) => "ref",
            Self::Array(_) => "array",
            Self::Map(_) => "map",
            Self::Set(_) => "set",
            Self::Collection(_) => "collection",
        }
    }

    pub fn child(self) -> Option<ValueType> {
        match self {
            Self::Array(v) | Self::Map(v) | Self::Set(v) | Self::Collection(v) => Some(v),
            _ => None,
        }
    }
}

/// Static description of a schema class.
#[derive(Clone, Copy, Debug)]
pub struct SchemaType {
    pub id: u32,
    /// `NO_PARENT` for a root schema; otherwise the registered parent type id.
    pub parent_id: u32,
    pub name: &'static str,
    pub field_count: fn() -> usize,
    pub field_meta: fn(usize) -> FieldMeta,
}

pub const NO_PARENT: u32 = u32::MAX;

impl SchemaType {
    pub fn of<T: Schema>() -> Self {
        registry::register::<T>()
    }

    pub fn by_id(id: u32) -> Option<Self> {
        registry::lookup(id)
    }

    /// Returns every schema type registered in this process. Reflection uses
    /// this to advertise subclasses that only appear inside heterogeneous
    /// collections (`SchemaMap<Base>` / `SchemaArray<Base>`).
    pub fn all() -> Vec<Self> {
        registry::all()
    }

    pub fn parent(self) -> Option<Self> {
        if self.parent_id == NO_PARENT {
            None
        } else {
            registry::lookup(self.parent_id)
        }
    }

    /// Number of fields this class adds on top of its parent.
    pub fn own_field_count(self) -> usize {
        let inherited = self.parent().map(|p| (p.field_count)()).unwrap_or(0);
        (self.field_count)() - inherited
    }

    /// First field index belonging to this class.
    pub fn own_field_start(self) -> usize {
        self.parent().map(|p| (p.field_count)()).unwrap_or(0)
    }

    pub fn field_metas(self) -> Vec<FieldMeta> {
        (0..(self.field_count)())
            .map(|i| (self.field_meta)(i))
            .collect()
    }
}

/// Metadata for one field, in wire-index order.
#[derive(Clone, Copy, Debug)]
pub struct FieldMeta {
    pub name: &'static str,
    pub field_type: FieldType,
}

impl FieldMeta {
    pub const fn new(name: &'static str, field_type: FieldType) -> Self {
        Self { name, field_type }
    }
}

/// A value borrowed from a live schema object.
pub enum FieldValue<'a> {
    Empty,
    String(&'a str),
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
    Ref(&'a dyn Schema),
    Collection(&'a dyn Collection),
}

/// A Rust value that can be stored in a schema field.
pub trait StateValue: Send + Sync + 'static {
    fn value_type() -> ValueType;
    fn to_field_value(&self) -> FieldValue<'_>;
}

/// A schema class. Implemented by `#[derive(Schema)]`.
pub trait Schema: Send + Sync + 'static {
    fn schema_name() -> &'static str
    where
        Self: Sized;

    fn schema_type(&self) -> SchemaType;

    /// Parent schema for inheritance. Derived classes override this.
    fn parent_type() -> Option<SchemaType>
    where
        Self: Sized,
    {
        None
    }

    fn type_id(&self) -> u32 {
        self.schema_type().id
    }

    fn field_count() -> usize
    where
        Self: Sized;

    fn field_meta(index: usize) -> FieldMeta
    where
        Self: Sized;

    fn get_field(&self, index: usize) -> FieldValue<'_>;
}

/// Collection kinds matching the schema wire protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollectionKind {
    Array,
    Map,
    Set,
    Collection,
}

/// A schema collection, erased for the encoder.
pub trait Collection: Send + Sync {
    fn kind(&self) -> CollectionKind;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn for_each<'a>(&'a self, f: &mut dyn FnMut(usize, Option<&'a str>, FieldValue<'a>));
}

/// Metadata for a collection field. Implemented for the collection wrappers.
pub trait CollectionDef {
    fn field_type() -> FieldType;
}

mod registry {
    use super::*;

    struct Registry {
        ids: HashMap<TypeId, u32>,
        types: Vec<SchemaType>,
    }

    impl Registry {
        fn new() -> Self {
            Self {
                ids: HashMap::new(),
                types: Vec::new(),
            }
        }
    }

    fn registry() -> &'static Mutex<Registry> {
        static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
        REGISTRY.get_or_init(|| Mutex::new(Registry::new()))
    }

    pub fn register<T: Schema>() -> SchemaType {
        let type_id = TypeId::of::<T>();
        {
            let guard = registry().lock().expect("schema registry poisoned");
            if let Some(id) = guard.ids.get(&type_id) {
                return guard.types[*id as usize];
            }
        }

        // Register the parent first. `parent_type()` may call `SchemaType::of`
        // for the parent, so it must not run while the registry mutex is held.
        let parent = T::parent_type();
        let mut guard = registry().lock().expect("schema registry poisoned");
        if let Some(id) = guard.ids.get(&type_id) {
            return guard.types[*id as usize];
        }

        let id = guard.types.len() as u32;
        let parent_id = parent.map(|p| p.id).unwrap_or(NO_PARENT);
        let ty = SchemaType {
            id,
            parent_id,
            name: T::schema_name(),
            field_count: T::field_count,
            field_meta: T::field_meta,
        };
        guard.ids.insert(type_id, id);
        guard.types.push(ty);
        ty
    }

    pub fn lookup(id: u32) -> Option<SchemaType> {
        registry()
            .lock()
            .expect("schema registry poisoned")
            .types
            .get(id as usize)
            .copied()
    }

    pub fn all() -> Vec<SchemaType> {
        let guard = registry().lock().expect("schema registry poisoned");
        guard.types.clone()
    }

    pub fn snapshot() -> Vec<SchemaType> {
        registry()
            .lock()
            .expect("schema registry poisoned")
            .types
            .clone()
    }
}

pub use registry::snapshot as snapshot_types;
