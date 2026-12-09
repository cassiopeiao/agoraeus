//! Derive macros for `agoraeus_schema`.
//!
//! The `#[derive(Schema)]` macro generates the metadata and field accessors
//! required by the `agoraeus-schema` encoder. Supported field attributes are
//! `#[agoraeus(skip)]`, `#[agoraeus(type = "number")]` and
//! `#[agoraeus(name = "...")]`.

#![forbid(unsafe_code)]

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{Data, DeriveInput, Fields, LitStr, parse_macro_input};

#[proc_macro_derive(Schema, attributes(agoraeus))]
pub fn derive_schema(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(input).unwrap_or_else(|err| err.to_compile_error().into())
}

fn expand(input: DeriveInput) -> syn::Result<TokenStream> {
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            input.generics,
            "agoraeus Schema does not support generic structs",
        ));
    }

    let ident = input.ident;
    let schema_name = struct_name(&input.attrs).unwrap_or_else(|| ident.to_string());

    let fields = match input.data {
        Data::Struct(data) => match data.fields {
            Fields::Named(fields) => fields.named,
            _ => {
                return Err(syn::Error::new_spanned(
                    ident,
                    "agoraeus Schema requires a struct with named fields",
                ));
            }
        },
        _ => {
            return Err(syn::Error::new_spanned(
                ident,
                "agoraeus Schema can only be derived for structs",
            ));
        }
    };

    let mut meta_arms = Vec::new();
    let mut getter_arms = Vec::new();
    let mut index = 0usize;

    for field in fields {
        let field_ident = field.ident.expect("named field");
        let mut skip = false;
        let mut type_override: Option<String> = None;

        for attr in &field.attrs {
            if !attr.path().is_ident("agoraeus") {
                continue;
            }
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("skip") {
                    skip = true;
                    return Ok(());
                }
                if meta.path.is_ident("type") {
                    let value: LitStr = meta.value()?.parse()?;
                    type_override = Some(value.value());
                    return Ok(());
                }
                Err(meta.error("unknown agoraeus field attribute"))
            })?;
        }

        if skip {
            continue;
        }

        let ty = &field.ty;
        let is_collection = collection_kind(ty).is_some();

        let field_type = if let Some(override_name) = type_override {
            let primitive = primitive_variant(&override_name).ok_or_else(|| {
                syn::Error::new_spanned(
                    ty,
                    format!("unknown agoraeus primitive type `{override_name}`"),
                )
            })?;
            quote!(::agoraeus_schema::FieldType::Primitive(::agoraeus_schema::PrimitiveType::#primitive))
        } else if is_collection {
            quote!(<#ty as ::agoraeus_schema::CollectionDef>::field_type())
        } else {
            quote!(<#ty as ::agoraeus_schema::StateValue>::value_type().as_field_type())
        };

        let field_name = field_ident.to_string();
        meta_arms.push(quote! {
            #index => ::agoraeus_schema::FieldMeta::new(#field_name, #field_type)
        });
        getter_arms.push(quote! {
            #index => ::agoraeus_schema::StateValue::to_field_value(&self.#field_ident)
        });

        index += 1;
    }

    let field_count = index;

    let expanded = quote! {
        impl ::agoraeus_schema::Schema for #ident {
            fn schema_name() -> &'static str {
                #schema_name
            }

            fn schema_type(&self) -> ::agoraeus_schema::SchemaType {
                ::agoraeus_schema::SchemaType::of::<Self>()
            }

            fn field_count() -> usize {
                #field_count
            }

            fn field_meta(index: usize) -> ::agoraeus_schema::FieldMeta {
                match index {
                    #(#meta_arms,)*
                    _ => panic!("field index out of range for {}", #schema_name),
                }
            }

            fn get_field(&self, index: usize) -> ::agoraeus_schema::FieldValue<'_> {
                match index {
                    #(#getter_arms,)*
                    _ => ::agoraeus_schema::FieldValue::Empty,
                }
            }
        }

        impl ::agoraeus_schema::StateValue for #ident {
            fn value_type() -> ::agoraeus_schema::ValueType {
                ::agoraeus_schema::ValueType::Ref(::agoraeus_schema::SchemaType::of::<Self>())
            }

            fn to_field_value(&self) -> ::agoraeus_schema::FieldValue<'_> {
                ::agoraeus_schema::FieldValue::Ref(self)
            }
        }
    };

    Ok(expanded.into())
}

fn struct_name(attrs: &[syn::Attribute]) -> Option<String> {
    for attr in attrs {
        if !attr.path().is_ident("agoraeus") {
            continue;
        }
        let mut name = None;
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                let value: LitStr = meta.value()?.parse()?;
                name = Some(value.value());
                return Ok(());
            }
            Err(meta.error("unknown agoraeus attribute"))
        });
        if name.is_some() {
            return name;
        }
    }
    None
}

fn collection_kind(ty: &syn::Type) -> Option<&'static str> {
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    match segment.ident.to_string().as_str() {
        "ArraySchema" | "Vec" => Some("array"),
        "MapSchema" => Some("map"),
        "SetSchema" => Some("set"),
        "CollectionSchema" => Some("collection"),
        _ => None,
    }
}

fn primitive_variant(name: &str) -> Option<proc_macro2::Ident> {
    let ident = match name {
        "string" => "String",
        "number" => "Number",
        "boolean" => "Boolean",
        "int8" => "Int8",
        "uint8" => "Uint8",
        "int16" => "Int16",
        "uint16" => "Uint16",
        "int32" => "Int32",
        "uint32" => "Uint32",
        "int64" => "Int64",
        "uint64" => "Uint64",
        "float32" => "Float32",
        "float64" => "Float64",
        _ => return None,
    };
    Some(format_ident!("{}", ident))
}
