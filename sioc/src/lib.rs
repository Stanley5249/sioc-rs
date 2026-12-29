#![doc = include_str!("../README.md")]
#![cfg_attr(
    verus_only,
    feature(allocator_ext, proc_macro_hygiene, sized_hierarchy)
)]

/// Proof steps inside functions, which an ordinary build skips.
#[cfg(not(verus_only))]
macro_rules! proof {
    ($($tokens:tt)*) => {};
}
#[cfg(not(verus_only))]
macro_rules! proof_decl {
    ($($tokens:tt)*) => {};
}

/// A closure with a contract, which an ordinary build skips. Stable Rust takes
/// no attribute on a closure.
macro_rules! contract {
    ([$($contract:tt)*] |$($arg:ident: $ty:ty),+| -> $out:ty $body:block) => {{
        #[cfg(verus_only)]
        let closure = #[vstd::prelude::verus_spec($($contract)*)] |$($arg: $ty),+| -> $out { $body };
        #[cfg(not(verus_only))]
        let closure = |$($arg: $ty),+| -> $out { $body };
        closure
    }};
}

pub mod ack;
pub mod binary;
pub mod client;
pub mod error;
pub mod event;
pub mod marker;
pub mod packet;
pub mod payload;

mod engine;
mod manager;
mod parser;
#[cfg(verus_only)]
mod spec;
mod text;

/// The Socket.IO protocol revision this crate speaks, over Engine.IO
/// revision 4.
pub const SOCKET_IO_VERSION: &str = "5";

/// Paths for the derive macros, so their output needs no `serde`
/// dependency in the user's crate.
#[doc(hidden)]
pub mod __private {
    pub use serde;

    pub use crate::parser::contains;
}

/// The common imports.
pub mod prelude {
    pub use sioc_macros::{AckType, DeserializePayload, EventRouter, EventType, SerializePayload};

    pub use crate::ack::{Ack, AckHandle, Acknowledge};
    pub use crate::binary::{AttachmentsBuilder, MAX_ATTACHMENTS, Placeholder};
    pub use crate::client::{
        ChannelConfig, Client, ClientBuilder, ReconnectionConfig, SocketBuilder, SocketReceiver,
        SocketSender, Transport, WebSocketStream,
    };
    pub use crate::event::{Emit, Event, EventHandler, EventRouter};
    pub use crate::marker::{
        AckId, AckMarker, AckType, BinaryMarker, EventType, HasAck, HasBinary, NoAck, NoBinary,
    };
    pub use crate::packet::{Connect, ConnectError, DynAck, DynAckId, DynEvent, ServerPacket};
    pub use crate::payload::{
        DeserializePayload, SerializePayload, ack_from_json, ack_to_json, event_from_json,
        event_to_json,
    };
}
