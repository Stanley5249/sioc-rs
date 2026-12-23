//! Typed events. On the wire an event is a JSON array of its name and
//! arguments, like `["chat", "alice", "hello"]`, and [`EventType`] maps a
//! struct to it.
//!
//! [`SocketSender::emit`](crate::client::SocketSender::emit) takes an event.
//! For one with attachments,
//! [`emit_binary`](crate::client::SocketSender::emit_binary) takes a closure
//! that builds it. Received events convert from [`DynEvent`] into
//! [`Event`] or an `EventRouter` enum.

use bytes::Bytes;

use crate::error::EventError;
use crate::marker::{AckMarker, BinaryMarker, EventType};
use crate::packet::{DynAckId, DynEvent};
use crate::payload::{DeserializePayload, event_from_json};

/// A received event of type `E`, with the ack id and attachments its
/// policies call for.
pub struct Event<E: EventType> {
    /// The arguments.
    pub payload: E,
    /// An [`AckId`](crate::marker::AckId) with [`HasAck`](crate::marker::HasAck), else `()`.
    pub id: <E::Ack as AckMarker>::Id,
    /// A `Vec<Bytes>` with [`HasBinary`](crate::marker::HasBinary), else `()`.
    pub attachments: <E::Binary as BinaryMarker>::Attachments,
}

impl<E: EventType + std::fmt::Debug> std::fmt::Debug for Event<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Event")
            .field("payload", &self.payload)
            .field("id", &self.id)
            .field("attachments", &self.attachments)
            .finish()
    }
}

impl<E: EventType + DeserializePayload> TryFrom<DynEvent> for Event<E> {
    type Error = EventError;

    fn try_from(event: DynEvent) -> Result<Self, EventError> {
        Self::from_event(event)
    }
}

/// Builds a router variant from its parsed arguments. The `EventRouter`
/// derive uses it, so a variant may hold an [`Event`] or a custom type.
pub trait EventHandler: Sized {
    /// The event type the variant receives.
    type Payload: EventType;

    /// Checks the ack id and attachments and builds `Self`.
    ///
    /// # Errors
    ///
    /// Returns an error if they do not match the payload's policies.
    fn handle(
        payload: Self::Payload,
        id: Option<DynAckId>,
        attachments: Vec<Bytes>,
    ) -> Result<Self, EventError>;

    /// Deserializes the payload of `event` and builds `Self`.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to deserialize or does not
    /// match the policies.
    fn from_event(event: DynEvent) -> Result<Self, EventError>
    where
        Self::Payload: DeserializePayload,
    {
        let payload = event_from_json(&event.payload)?;
        Self::handle(payload, event.id, event.attachments)
    }
}

impl<E: EventType> EventHandler for Event<E> {
    type Payload = E;

    fn handle(
        payload: E,
        id: Option<DynAckId>,
        attachments: Vec<Bytes>,
    ) -> Result<Self, EventError> {
        Ok(Self {
            payload,
            id: E::Ack::parse(id)?,
            attachments: E::Binary::parse(attachments)?,
        })
    }
}

/// An enum of events that `#[derive(EventRouter)]` dispatches by name. Each
/// variant holds one [`EventHandler`], such as an [`Event`].
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
pub trait EventRouter: TryFrom<DynEvent, Error = EventError> {
    /// The event name of the variant.
    fn name(&self) -> &'static str;
}
