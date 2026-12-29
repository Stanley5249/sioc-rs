use darling::usage::{GenericsExt, Purpose, UsesTypeParams};
use darling::{FromDeriveInput, FromField, FromMeta, FromVariant};
use proc_macro2::{Span, TokenStream};
use quote::quote;

#[derive(FromDeriveInput)]
#[darling(attributes(sioc))]
pub struct SiocInput {
    pub ident: syn::Ident,
    pub generics: syn::Generics,
    pub strict: darling::util::Flag,
    /// The whole struct is one argument, through its own serde derive.
    pub object: darling::util::Flag,
    #[darling(default)]
    pub event: EventMeta,
    #[darling(default)]
    pub ack: AckMeta,
    pub data: darling::ast::Data<SiocVariant, SiocField>,
}

#[derive(FromVariant)]
#[darling(attributes(sioc))]
pub struct SiocVariant {
    pub ident: syn::Ident,
    pub fields: darling::ast::Fields<SiocField>,
}

#[derive(FromField)]
#[darling(attributes(sioc))]
pub struct SiocField {
    pub ident: Option<syn::Ident>,
    pub ty: syn::Type,
    /// Collect remaining sequence elements into this field via
    /// `#[sioc(flatten)]`.
    ///
    /// Must be the last field because it consumes the remaining sequence.
    pub flatten: darling::util::Flag,
    /// Fall back to `Default` when the array ends before this field.
    pub default: darling::util::Flag,
}

impl SiocField {
    /// Points an error about the field's type at the type.
    pub fn span(&self) -> Span {
        syn::spanned::Spanned::span(&self.ty).resolved_at(Span::call_site())
    }
}

#[derive(Default, FromMeta)]
#[darling(default)]
pub struct EventMeta {
    pub name: Option<syn::LitStr>,
    pub ack: Option<syn::Type>,
    pub binary: darling::util::Flag,
}

#[derive(Default, FromMeta)]
#[darling(default)]
pub struct AckMeta {
    pub binary: darling::util::Flag,
}

/// Returns the fields of a struct after checking where their options may be.
pub fn payload_fields(input: &SiocInput) -> darling::Result<&darling::ast::Fields<SiocField>> {
    let darling::ast::Data::Struct(fields) = &input.data else {
        return Err(
            darling::Error::unsupported_shape_with_expected("enum", &"struct")
                .with_span(&input.ident),
        );
    };
    let mut optional = false;
    for (index, field) in fields.iter().enumerate() {
        let (flatten, default) = (field.flatten.is_present(), field.default.is_present());
        let mistake = if input.object.is_present() && (flatten || default) {
            "an object takes serde attributes on its fields"
        } else if flatten && index + 1 != fields.len() {
            "flatten must be the last field"
        } else if flatten && default {
            "flatten already accepts no elements"
        } else if optional && !flatten && !default {
            "a field after a default field needs a default too"
        } else {
            optional = default;
            continue;
        };
        return Err(darling::Error::custom(mistake).with_span(&field.ty));
    }
    Ok(fields)
}

/// The name of a field, or its position in a tuple struct.
pub fn member(position: usize, field: &SiocField) -> syn::Member {
    match &field.ident {
        Some(name) => name.clone().into(),
        None => position.into(),
    }
}

/// Adds what `bound` asks of each field whose type depends on a type
/// parameter, so a generic struct needs no bounds of its own. An object is
/// its own only field.
pub fn bounded(
    input: &SiocInput,
    fields: &darling::ast::Fields<SiocField>,
    object: TokenStream,
    bound: impl Fn(&SiocField) -> TokenStream,
) -> syn::Generics {
    let params = input.generics.declared_type_params();
    let mut generics = input.generics.clone();
    let mut add = |predicate: TokenStream| {
        let predicate = syn::parse_quote!(#predicate);
        generics.make_where_clause().predicates.push(predicate);
    };
    if input.object.is_present() {
        if !params.is_empty() {
            add(quote!(Self: #object));
        }
        return generics;
    }
    for field in fields.iter() {
        let used = field
            .ty
            .uses_type_params(&Purpose::BoundImpl.into(), &params);
        if !used.is_empty() {
            add(bound(field));
        }
    }
    generics
}

/// The marker type of a binary policy.
pub fn binary_marker(binary: darling::util::Flag) -> proc_macro2::TokenStream {
    if binary.is_present() {
        quote::quote!(::sioc::prelude::HasBinary)
    } else {
        quote::quote!(::sioc::prelude::NoBinary)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn payload_derives_reject_misplaced_field_options() {
        for source in [
            "struct Input { #[sioc(flatten)] rest: Vec<u32>, tail: u32 }",
            "struct Input(#[sioc(flatten)] Vec<u32>, u32);",
            "struct Input { #[sioc(flatten)] a: Vec<u32>, #[sioc(flatten)] b: Vec<u32> }",
            "struct Input(#[sioc(flatten, default)] Vec<u32>);",
            "struct Input(#[sioc(default)] u32, u32);",
            "#[sioc(object)] struct Input { #[sioc(default)] a: u32 }",
        ] {
            let input: syn::DeriveInput = syn::parse_str(source).unwrap();
            assert!(
                crate::serialize_payload::expand(&input).is_err(),
                "{source}"
            );
            assert!(
                crate::deserialize_payload::expand(&input).is_err(),
                "{source}"
            );
        }
    }

    #[test]
    fn all_derives_reject_invalid_attributes() {
        for source in [
            "#[sioc(unknown)] struct Input;",
            "#[sioc(event(unknown))] struct Input;",
            "#[sioc(event(name = 7))] struct Input;",
            "#[sioc(event(ack = 7))] struct Input;",
            "#[sioc(ack(unknown))] struct Input;",
            "struct Input { #[sioc(unknown)] value: u32 }",
        ] {
            let input: syn::DeriveInput = syn::parse_str(source).unwrap();
            assert!(crate::event_type::expand(&input).is_err(), "{source}");
            assert!(crate::ack_type::expand(&input).is_err(), "{source}");
            assert!(
                crate::serialize_payload::expand(&input).is_err(),
                "{source}"
            );
            assert!(
                crate::deserialize_payload::expand(&input).is_err(),
                "{source}"
            );
            assert!(crate::event_router::expand(&input).is_err(), "{source}");
        }
    }
}
