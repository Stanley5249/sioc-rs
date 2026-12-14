//! Typed acknowledgements. On the wire an ack is a JSON array of arguments
//! with no name, and [`AckType`] maps a struct to it.
//!
//! [`AckHandle`] waits for the server's reply to an emit, and
//! [`SocketSender::acknowledge`](crate::client::SocketSender::acknowledge)
//! replies to a server's event.

use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::binary::AttachmentsBuilder;
use crate::error::{AckError, PayloadError};
use crate::marker::{AckId, AckType, BinaryMarker, HasBinary, NoBinary};
use crate::packet::{ClientPacket, DynAck};
use crate::payload::{DeserializePayload, SerializePayload, ack_from_json, ack_to_json};

/// Builds the packet of a reply: an ack, or for one with attachments, a
/// closure that builds it from an [`AttachmentsBuilder`]. The marker only
/// keeps the blanket impls apart.
pub trait Acknowledge<A: AckType, B: BinaryMarker> {
    /// Serializes the reply to the event `id`.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to serialize.
    fn into_client_packet(self, id: AckId<A>) -> Result<ClientPacket, PayloadError>;
}

impl<A> Acknowledge<A, NoBinary> for A
where
    A: AckType<Binary = NoBinary> + SerializePayload,
{
    fn into_client_packet(self, id: AckId<A>) -> Result<ClientPacket, PayloadError> {
        Ok(ClientPacket::Ack {
            payload: ack_to_json(&self)?.into(),
            id: id.into_dyn(),
            attachments: None,
        })
    }
}

impl<F, A> Acknowledge<A, HasBinary> for F
where
    F: FnOnce(&mut AttachmentsBuilder) -> A,
    A: AckType<Binary = HasBinary> + SerializePayload,
{
    fn into_client_packet(self, id: AckId<A>) -> Result<ClientPacket, PayloadError> {
        let mut builder = AttachmentsBuilder::new();
        let payload = ack_to_json(&self(&mut builder))?.into();
        Ok(ClientPacket::Ack {
            payload,
            id: id.into_dyn(),
            attachments: Some(builder.finish()),
        })
    }
}

/// A received acknowledgement of type `A`.
pub struct Ack<A: AckType> {
    /// The arguments.
    pub payload: A,
    /// A `Vec<Bytes>` with [`HasBinary`], else `()`.
    pub attachments: <A::Binary as BinaryMarker>::Attachments,
}

impl<A: AckType + std::fmt::Debug> std::fmt::Debug for Ack<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ack")
            .field("payload", &self.payload)
            .field("attachments", &self.attachments)
            .finish()
    }
}

impl<A: AckType + DeserializePayload> TryFrom<DynAck> for Ack<A> {
    type Error = AckError;

    fn try_from(ack: DynAck) -> Result<Self, AckError> {
        Ok(Self {
            payload: ack_from_json(&ack.payload)?,
            attachments: A::Binary::parse(ack.attachments)?,
        })
    }
}

/// Resolves to the server's reply. Closing the namespace fails all its
/// requests. On engine loss, only requests already submitted to that
/// engine fail, like socket.io-client's `_clearAcks`.
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
#[must_use = "await the handle to receive the ack"]
#[derive(Debug)]
pub struct AckHandle<A> {
    rx: oneshot::Receiver<DynAck>,
    marker: PhantomData<fn() -> A>,
}

impl<A> AckHandle<A> {
    /// Wraps the receiver whose sender a custom [`Emit`](crate::event::Emit)
    /// puts into its packet.
    pub fn new(rx: oneshot::Receiver<DynAck>) -> Self {
        Self {
            rx,
            marker: PhantomData,
        }
    }
}

impl<A: AckType + DeserializePayload> AckHandle<A> {
    /// Waits at most `duration` for the reply. Timing out or dropping the
    /// handle does not cancel delivery. Retrying may repeat the operation.
    ///
    /// # Errors
    ///
    /// Returns [`AckError::Timeout`] when `duration` passes, or any error
    /// of the handle.
    pub async fn timeout(self, duration: Duration) -> Result<Ack<A>, AckError> {
        tokio::time::timeout(duration, self).await?
    }
}

impl<A: AckType + DeserializePayload> Future for AckHandle<A> {
    type Output = Result<Ack<A>, AckError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.rx).poll(cx)?.map(Ack::try_from)
    }
}
