//! Typed events. On the wire an event is a JSON array of its name and
//! arguments, like `["chat", "alice", "hello"]`, and [`EventType`] maps a
//! struct to it.
//!
//! [`SocketSender::emit`](crate::client::SocketSender::emit) takes an event,
//! or for one with attachments, a closure that builds it. Received events
//! convert from [`DynEvent`] into [`Event`] or an `EventRouter` enum.

use bytes::Bytes;

use crate::binary::{self, AttachmentsBuilder};
use crate::error::{EventError, SocketError};
use crate::marker::{AckMarker, BinaryMarker, EventType, HasBinary, NoBinary};
use crate::packet::{ClientPacket, DynAckId, DynEvent};
use crate::parser;
use crate::payload::{DeserializePayload, SerializePayload, event_from_json, event_to_json};

/// Builds the packet of an emit from an event, or from a closure that builds
/// one with attachments. `A` and `B` are the policies of the event, which keep
/// the two implementations apart.
///
/// A function that wraps `emit` can name them in its bound.
///
/// ```rust
/// use sioc::error::Result;
/// use sioc::marker::{HasAck, NoBinary};
/// use sioc::prelude::*;
///
/// async fn request<E, A>(tx: &SocketSender, event: E) -> Result<A>
/// where
///     E: Emit<HasAck<A>, NoBinary, Output = AckHandle<A>>,
///     A: AckType + DeserializePayload,
/// {
///     Ok(tx.emit(event).await?.await?.payload)
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`emit` cannot send `{Self}`",
    label = "expected an event, or a closure for an event with attachments",
    note = "derive `EventType` and `SerializePayload` for an event",
    note = "wrap an event with attachments in `|files: &mut AttachmentsBuilder| ...`"
)]
pub trait Emit<A: AckMarker, B: BinaryMarker> {
    /// What [`emit`](crate::client::SocketSender::emit) returns: `()`, or an
    /// [`AckHandle`](crate::ack::AckHandle) when the event expects an ack.
    type Output;

    /// Serializes the event.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to serialize or a closure adds no
    /// attachment.
    fn prepare(self) -> Result<(ClientPacket, Self::Output), SocketError>;
}

impl<E, A> Emit<A, NoBinary> for E
where
    E: EventType<Ack = A, Binary = NoBinary> + SerializePayload,
    A: AckMarker,
{
    type Output = A::Handle;

    fn prepare(self) -> Result<(ClientPacket, A::Handle), SocketError> {
        packet(&self, Vec::new())
    }
}

impl<F, E, A> Emit<A, HasBinary> for F
where
    F: FnOnce(&mut AttachmentsBuilder) -> E,
    E: EventType<Ack = A, Binary = HasBinary> + SerializePayload,
    A: AckMarker,
{
    type Output = A::Handle;

    fn prepare(self) -> Result<(ClientPacket, A::Handle), SocketError> {
        let (event, attachments) = binary::attach(self)?;
        packet(&event, attachments)
    }
}

fn packet<E: EventType + SerializePayload>(
    event: &E,
    attachments: Vec<Bytes>,
) -> Result<(ClientPacket, <E::Ack as AckMarker>::Handle), SocketError> {
    const {
        assert!(
            !parser::is_reserved(E::NAME),
            "Socket.IO reserves this event name"
        )
    };
    let payload = event_to_json(event)?.into();
    let (ack_tx, handle) = E::Ack::request();
    let packet = ClientPacket::Event {
        payload,
        ack_tx,
        attachments,
    };
    Ok((packet, handle))
}

/// A received event of type `E`, with the ack id and attachments its
/// policies call for.
pub struct Event<E: EventType> {
    /// The arguments.
    pub payload: E,
    /// An [`AckId`](crate::marker::AckId) with [`HasAck`](crate::marker::HasAck), else `()`.
    pub id: <E::Ack as AckMarker>::Id,
    /// A `Vec<Bytes>` with [`HasBinary`], else `()`.
    pub attachments: <E::Binary as BinaryMarker>::Attachments,
}

/// An event with an ack has no copy, because its id answers only once.
impl<E: EventType + Clone> Clone for Event<E>
where
    <E::Ack as AckMarker>::Id: Clone,
    <E::Binary as BinaryMarker>::Attachments: Clone,
{
    fn clone(&self) -> Self {
        Self {
            payload: self.payload.clone(),
            id: self.id.clone(),
            attachments: self.attachments.clone(),
        }
    }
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
#[diagnostic::on_unimplemented(
    message = "a router variant cannot hold `{Self}`",
    note = "wrap an event type in `Event`, such as `Event<{Self}>`"
)]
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
            id: E::Ack::parse(E::NAME, id)?,
            attachments: E::Binary::parse(attachments).map_err(|error| {
                EventError::Attachments {
                    event: E::NAME,
                    error,
                }
            })?,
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
