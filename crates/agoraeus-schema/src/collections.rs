use crate::meta::{
    Collection, CollectionDef, CollectionKind, FieldType, FieldValue, StateValue, ValueType,
};

#[derive(Clone, Debug, Default)]
pub struct ArraySchema<T> {
    items: Vec<T>,
}

impl<T: StateValue> ArraySchema<T> {
    pub fn new() -> Self {
        Self { items: Vec::new() }
    }

    pub fn push(&mut self, value: T) {
        self.items.push(value);
    }

    pub fn get(&self, index: usize) -> Option<&T> {
        self.items.get(index)
    }

    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        self.items.get_mut(index)
    }

    pub fn remove(&mut self, index: usize) -> T {
        self.items.remove(index)
    }

    pub fn clear(&mut self) {
        self.items.clear();
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct MapSchema<T> {
    entries: Vec<(String, T)>,
}

impl<T: StateValue> MapSchema<T> {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn set(&mut self, key: impl Into<String>, value: T) -> Option<T> {
        let key = key.into();
        if let Some((_, existing)) = self.entries.iter_mut().find(|(k, _)| *k == key) {
            return Some(std::mem::replace(existing, value));
        }
        self.entries.push((key, value));
        None
    }

    pub fn get(&self, key: &str) -> Option<&T> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut T> {
        self.entries
            .iter_mut()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    pub fn delete(&mut self, key: &str) -> Option<T> {
        if let Some(index) = self.entries.iter().position(|(k, _)| k == key) {
            return Some(self.entries.remove(index).1);
        }
        None
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &T)> {
        self.entries.iter().map(|(k, v)| (k.as_str(), v))
    }
}

#[derive(Clone, Debug, Default)]
pub struct SetSchema<T> {
    items: Vec<T>,
}

impl<T: StateValue> SetSchema<T> {
    pub fn new() -> Self {
        Self { items: Vec::new() }
    }

    pub fn insert(&mut self, value: T) {
        self.items.push(value);
    }

    pub fn remove(&mut self, index: usize) -> T {
        self.items.remove(index)
    }

    pub fn clear(&mut self) {
        self.items.clear();
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct CollectionSchema<T> {
    items: Vec<T>,
}

impl<T: StateValue> CollectionSchema<T> {
    pub fn new() -> Self {
        Self { items: Vec::new() }
    }

    pub fn push(&mut self, value: T) {
        self.items.push(value);
    }

    pub fn get(&self, index: usize) -> Option<&T> {
        self.items.get(index)
    }

    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        self.items.get_mut(index)
    }

    pub fn remove(&mut self, index: usize) -> T {
        self.items.remove(index)
    }

    pub fn clear(&mut self) {
        self.items.clear();
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

impl<T: StateValue> Collection for ArraySchema<T> {
    fn kind(&self) -> CollectionKind {
        CollectionKind::Array
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn for_each<'a>(&'a self, f: &mut dyn FnMut(usize, Option<&'a str>, FieldValue<'a>)) {
        for (index, item) in self.items.iter().enumerate() {
            f(index, None, item.to_field_value());
        }
    }
}

impl<T: StateValue> Collection for MapSchema<T> {
    fn kind(&self) -> CollectionKind {
        CollectionKind::Map
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn for_each<'a>(&'a self, f: &mut dyn FnMut(usize, Option<&'a str>, FieldValue<'a>)) {
        for (index, (key, item)) in self.entries.iter().enumerate() {
            f(index, Some(key.as_str()), item.to_field_value());
        }
    }
}

impl<T: StateValue> Collection for SetSchema<T> {
    fn kind(&self) -> CollectionKind {
        CollectionKind::Set
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn for_each<'a>(&'a self, f: &mut dyn FnMut(usize, Option<&'a str>, FieldValue<'a>)) {
        for (index, item) in self.items.iter().enumerate() {
            f(index, None, item.to_field_value());
        }
    }
}

impl<T: StateValue> Collection for CollectionSchema<T> {
    fn kind(&self) -> CollectionKind {
        CollectionKind::Collection
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn for_each<'a>(&'a self, f: &mut dyn FnMut(usize, Option<&'a str>, FieldValue<'a>)) {
        for (index, item) in self.items.iter().enumerate() {
            f(index, None, item.to_field_value());
        }
    }
}

macro_rules! collection_impls {
    ($name:ident, $kind:ident) => {
        impl<T: StateValue> CollectionDef for $name<T> {
            fn field_type() -> FieldType {
                FieldType::$kind(T::value_type())
            }
        }

        impl<T: StateValue> StateValue for $name<T> {
            fn value_type() -> ValueType {
                unreachable!("collection fields must be declared through CollectionDef")
            }

            fn to_field_value(&self) -> FieldValue<'_> {
                FieldValue::Collection(self)
            }
        }
    };
}

collection_impls!(ArraySchema, Array);
collection_impls!(MapSchema, Map);
collection_impls!(SetSchema, Set);
collection_impls!(CollectionSchema, Collection);

impl<T: StateValue> Collection for Vec<T> {
    fn kind(&self) -> CollectionKind {
        CollectionKind::Array
    }

    fn len(&self) -> usize {
        Vec::len(self)
    }

    fn for_each<'a>(&'a self, f: &mut dyn FnMut(usize, Option<&'a str>, FieldValue<'a>)) {
        for (index, item) in self.iter().enumerate() {
            f(index, None, item.to_field_value());
        }
    }
}

impl<T: StateValue> CollectionDef for Vec<T> {
    fn field_type() -> FieldType {
        FieldType::Array(T::value_type())
    }
}

impl<T: StateValue> StateValue for Vec<T> {
    fn value_type() -> ValueType {
        unreachable!("Vec fields must be declared through CollectionDef")
    }

    fn to_field_value(&self) -> FieldValue<'_> {
        FieldValue::Collection(self)
    }
}
