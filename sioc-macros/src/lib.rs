#![doc = include_str!("../README.md")]

mod ack_type;
mod attrs;
mod deserialize_payload;
mod event_router;
mod event_type;
mod serialize_payload;

use proc_macro::TokenStream;
use syn::parse_macro_input;

/// Derives the [`EventType`](https://docs.rs/sioc/latest/sioc/marker/trait.EventType.html) trait,
/// which declares the event name, ack type and binary policy.
///
/// See the [crate documentation](self) for the full attribute reference.
#[proc_macro_derive(EventType, attributes(sioc))]
pub fn derive_event_type(input: TokenStream) -> TokenStream {
    event_type::expand(&parse_macro_input!(input))
        .unwrap_or_else(darling::Error::write_errors)
        .into()
}

/// Derives the [`AckType`](https://docs.rs/sioc/latest/sioc/marker/trait.AckType.html) trait,
/// which declares whether an ack carries attachments.
///
/// See the [crate documentation](self) for the full attribute reference.
#[proc_macro_derive(AckType, attributes(sioc))]
pub fn derive_ack_type(input: TokenStream) -> TokenStream {
    ack_type::expand(&parse_macro_input!(input))
        .unwrap_or_else(darling::Error::write_errors)
        .into()
}

/// Derives the [`SerializePayload`](https://docs.rs/sioc/latest/sioc/payload/trait.SerializePayload.html) trait.
///
/// Writes the fields as consecutive elements of a JSON array.
/// See the [attribute reference](self).
#[proc_macro_derive(SerializePayload, attributes(sioc))]
pub fn derive_serialize_payload(input: TokenStream) -> TokenStream {
    serialize_payload::expand(&parse_macro_input!(input))
        .unwrap_or_else(darling::Error::write_errors)
        .into()
}

/// Derives the [`DeserializePayload`](https://docs.rs/sioc/latest/sioc/payload/trait.DeserializePayload.html) trait.
///
/// Reads the fields from consecutive elements of a JSON array.
/// See the [attribute reference](self).
#[proc_macro_derive(DeserializePayload, attributes(sioc))]
pub fn derive_deserialize_payload(input: TokenStream) -> TokenStream {
    deserialize_payload::expand(&parse_macro_input!(input))
        .unwrap_or_else(darling::Error::write_errors)
        .into()
}

/// Derives [`EventRouter`](https://docs.rs/sioc/latest/sioc/event/trait.EventRouter.html)
/// and `TryFrom<DynEvent>` for an enum. Each variant wraps one event
/// handler, usually `Event<E>`.
#[proc_macro_derive(EventRouter, attributes(sioc))]
pub fn derive_from_event(input: TokenStream) -> TokenStream {
    event_router::expand(&parse_macro_input!(input))
        .unwrap_or_else(darling::Error::write_errors)
        .into()
}
