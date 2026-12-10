//! Derive macros for `agoraeus_schema`.
//!
//! The `#[derive(Schema)]` macro generates the metadata and field accessors
//! required by the `agoraeus-schema` encoder. Supported struct attributes are
//! `#[agoraeus(name = "...")]` and `#[agoraeus(extends = Parent)]`. Supported
//! field attributes are `#[agoraeus(skip)]`, `#[agoraeus(type = "number")]`,
//! `#[agoraeus(name = "...")]` and `#[agoraeus(parent)]`.

#![forbid(unsafe_code)]

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{Data, DeriveInput, Fields, LitStr, parse_macro_input};

#[proc_macro_derive(Schema, attributes(agoraeus))]
pub fn derive_schema(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(input).unwrap_or_else(|err| err.to_compile_error().into())
}

struct StructAttrs {
    name: Option<String>,
    extends: Option<syn::Path>,
}

fn expand(input: DeriveInput) -> syn::Result<TokenStream> {
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            input.generics,
            "agoraeus Schema does not support generic structs",
        ));
    }

    let ident = input.ident;
    let attrs = struct_attrs(&input.attrs)?;
    let schema_name = attrs.name.unwrap_or_else(|| ident.to_string());
    let parent_ty = attrs.extends;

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
    let mut parent_field = None;

    for field in fields {
        let field_ident = field.ident.expect("named field");
        let mut skip = false;
        let mut is_parent = false;
        let mut type_override: Option<String> = None;
        let mut field_name_override: Option<String> = None;

        for attr in &field.attrs {
            if !attr.path().is_ident("agoraeus") {
                continue;
            }
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("skip") {
                    skip = true;
                    return Ok(());
                }
                if meta.path.is_ident("parent") {
                    is_parent = true;
                    return Ok(());
                }
                if meta.path.is_ident("type") {
                    let value: LitStr = meta.value()?.parse()?;
                    type_override = Some(value.value());
                    return Ok(());
                }
                if meta.path.is_ident("name") {
                    let value: LitStr = meta.value()?.parse()?;
                    field_name_override = Some(value.value());
                    return Ok(());
                }
                Err(meta.error("unknown agoraeus field attribute"))
            })?;
        }

        if is_parent {
            if skip {
                return Err(syn::Error::new_spanned(
                    field_ident,
                    "an agoraeus parent field cannot also be skipped",
                ));
            }
            if parent_field.is_some() {
                return Err(syn::Error::new_spanned(
                    field_ident,
                    "only one agoraeus parent field is allowed",
                ));
            }
            parent_field = Some(field_ident);
            continue;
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

        let field_name = field_name_override.unwrap_or_else(|| field_ident.to_string());
        meta_arms.push(quote! {
            #index => ::agoraeus_schema::FieldMeta::new(#field_name, #field_type)
        });
        getter_arms.push(quote! {
            #index => ::agoraeus_schema::StateValue::to_field_value(&self.#field_ident)
        });

        index += 1;
    }

    if parent_ty.is_some() && parent_field.is_none() {
        return Err(syn::Error::new_spanned(
            ident,
            "`#[agoraeus(extends = ...)]` requires one `#[agoraeus(parent)]` field",
        ));
    }
    if parent_ty.is_none() && parent_field.is_some() {
        return Err(syn::Error::new_spanned(
            ident,
            "`#[agoraeus(parent)]` requires `#[agoraeus(extends = ...)]` on the struct",
        ));
    }

    let field_count = index;
    let inherited = if let Some(parent) = &parent_ty {
        quote!(<#parent as ::agoraeus_schema::Schema>::field_count())
    } else {
        quote!(0usize)
    };
    let (count_expr, parent_type_impl, parent_meta, parent_get, deref_impl) = if let Some(parent) =
        &parent_ty
    {
        let parent_field = parent_field.as_ref().expect("checked above");
        (
            quote!(#inherited + #field_count),
            quote! {
                fn parent_type() -> Option<::agoraeus_schema::SchemaType> {
                    Some(::agoraeus_schema::SchemaType::of::<#parent>())
                }
            },
            quote! {
                let base = #inherited;
                if index < base {
                    return <#parent as ::agoraeus_schema::Schema>::field_meta(index);
                }
                let index = index - base;
            },
            quote! {
                let base = #inherited;
                if index < base {
                    return <#parent as ::agoraeus_schema::Schema>::get_field(&self.#parent_field, index);
                }
                let index = index - base;
            },
            quote! {
                impl ::std::ops::Deref for #ident {
                    type Target = #parent;
                    fn deref(&self) -> &Self::Target {
                        &self.#parent_field
                    }
                }
                impl ::std::ops::DerefMut for #ident {
                    fn deref_mut(&mut self) -> &mut Self::Target {
                        &mut self.#parent_field
                    }
                }
            },
        )
    } else {
        (
            quote!(#field_count),
            quote! {},
            quote! {},
            quote! {},
            quote! {},
        )
    };

    let expanded = quote! {
        impl ::agoraeus_schema::Schema for #ident {
            fn schema_name() -> &'static str {
                #schema_name
            }

            #parent_type_impl

            fn schema_type(&self) -> ::agoraeus_schema::SchemaType {
                ::agoraeus_schema::SchemaType::of::<Self>()
            }

            fn field_count() -> usize {
                #count_expr
            }

            fn field_meta(index: usize) -> ::agoraeus_schema::FieldMeta {
                #parent_meta
                match index {
                    #(#meta_arms,)*
                    _ => panic!("field index out of range for {}", #schema_name),
                }
            }

            fn get_field(&self, index: usize) -> ::agoraeus_schema::FieldValue<'_> {
                #parent_get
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

        #deref_impl
    };

    Ok(expanded.into())
}

fn struct_attrs(attrs: &[syn::Attribute]) -> syn::Result<StructAttrs> {
    let mut out = StructAttrs {
        name: None,
        extends: None,
    };
    for attr in attrs {
        if !attr.path().is_ident("agoraeus") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                let value: LitStr = meta.value()?.parse()?;
                out.name = Some(value.value());
                return Ok(());
            }
            if meta.path.is_ident("extends") {
                let value: syn::Path = meta.value()?.parse()?;
                out.extends = Some(value);
                return Ok(());
            }
            Err(meta.error("unknown agoraeus struct attribute"))
        })?;
    }
    Ok(out)
}

fn collection_kind(ty: &syn::Type) -> Option<&'static str> {
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    match segment.ident.to_string().as_str() {
        "ArraySchema" | "Vec" | "SchemaArray" => Some("array"),
        "MapSchema" | "SchemaMap" => Some("map"),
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
