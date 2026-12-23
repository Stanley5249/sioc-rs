//! Typed events. On the wire an event is a JSON array of its name and
//! arguments, like `["chat", "alice", "hello"]`, and [`EventType`] maps a
//! struct to it.
//!
//! [`SocketSender::emit`](crate::client::SocketSender::emit) takes an event,
//! or for one with attachments, a closure that builds it from an
//! [`AttachmentsBuilder`]. Received events convert from [`DynEvent`] into
//! [`Event`] or an `EventRouter` enum.

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::ack::AckHandle;
use crate::binary::AttachmentsBuilder;
use crate::error::{EventError, PayloadError};
use crate::marker::{
    AckMarker, AckType, BinaryMarker, EventType, HasAck, HasBinary, NoAck, NoBinary,
};
use crate::packet::{ClientPacket, DynAckId, DynEvent};
use crate::payload::{DeserializePayload, SerializePayload, event_from_json, event_to_json};

/// Builds the packet of an emit. `Output` is `()`, or an [`AckHandle`] when
/// the event expects an ack. The markers only keep the blanket impls apart.
///
/// Socket.IO reserves `connect`, `connect_error`, `disconnect`,
/// `disconnecting`, `newListener` and `removeListener`. The JavaScript server
/// closes the whole connection if it receives one, so an event with such a
/// name does not build.
///
/// ```rust,compile_fail
/// # use sioc::prelude::*;
/// #[derive(EventType, SerializePayload)]
/// struct Disconnect;
///
/// let packet = Disconnect.prepare();
/// ```
pub trait Emit<A: AckMarker, B: BinaryMarker> {
    /// What [`emit`](crate::client::SocketSender::emit) returns.
    type Output;

    /// Serializes the event.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to serialize.
    fn prepare(self) -> Result<(ClientPacket, Self::Output), PayloadError>;
}

impl<E> Emit<NoAck, NoBinary> for E
where
    E: EventType<Ack = NoAck, Binary = NoBinary> + SerializePayload,
{
    type Output = ();

    fn prepare(self) -> Result<(ClientPacket, ()), PayloadError> {
        Ok((packet(&self, None, None)?, ()))
    }
}

impl<E, A> Emit<HasAck<A>, NoBinary> for E
where
    E: EventType<Ack = HasAck<A>, Binary = NoBinary> + SerializePayload,
    A: AckType,
{
    type Output = AckHandle<A>;

    fn prepare(self) -> Result<(ClientPacket, AckHandle<A>), PayloadError> {
        let (tx, rx) = oneshot::channel();
        Ok((packet(&self, Some(tx), None)?, AckHandle::new(rx)))
    }
}

impl<F, E> Emit<NoAck, HasBinary> for F
where
    F: FnOnce(&mut AttachmentsBuilder) -> E,
    E: EventType<Ack = NoAck, Binary = HasBinary> + SerializePayload,
{
    type Output = ();

    fn prepare(self) -> Result<(ClientPacket, ()), PayloadError> {
        let mut builder = AttachmentsBuilder::new();
        let event = self(&mut builder);
        Ok((packet(&event, None, Some(builder.finish()))?, ()))
    }
}

impl<F, E, A> Emit<HasAck<A>, HasBinary> for F
where
    F: FnOnce(&mut AttachmentsBuilder) -> E,
    E: EventType<Ack = HasAck<A>, Binary = HasBinary> + SerializePayload,
    A: AckType,
{
    type Output = AckHandle<A>;

    fn prepare(self) -> Result<(ClientPacket, AckHandle<A>), PayloadError> {
        let (tx, rx) = oneshot::channel();
        let mut builder = AttachmentsBuilder::new();
        let event = self(&mut builder);
        let packet = packet(&event, Some(tx), Some(builder.finish()))?;
        Ok((packet, AckHandle::new(rx)))
    }
}

const fn is_reserved(name: &str) -> bool {
    matches!(
        name.as_bytes(),
        b"connect"
            | b"connect_error"
            | b"disconnect"
            | b"disconnecting"
            | b"newListener"
            | b"removeListener"
    )
}

fn packet<E: EventType + SerializePayload>(
    event: &E,
    ack_tx: Option<oneshot::Sender<crate::packet::DynAck>>,
    attachments: Option<Vec<Bytes>>,
) -> Result<ClientPacket, PayloadError> {
    const { assert!(!is_reserved(E::NAME), "Socket.IO reserves this event name") };
    Ok(ClientPacket::Event {
        payload: event_to_json(event)?.into(),
        ack_tx,
        attachments,
    })
}

/// A received event of type `E`, with the ack id and attachments its
/// policies call for.
pub struct Event<E: EventType> {
    /// The arguments.
    pub payload: E,
    /// An [`AckId`](crate::marker::AckId) with [`HasAck`], else `()`.
    pub id: <E::Ack as AckMarker>::Id,
    /// A `Vec<Bytes>` with [`HasBinary`], else `()`.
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
        attachments: Option<Vec<Bytes>>,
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
        attachments: Option<Vec<Bytes>>,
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
