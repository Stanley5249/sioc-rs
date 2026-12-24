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

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::binary::{self, AttachmentsBuilder};
use crate::error::{AckError, SocketError};
use crate::marker::{AckId, AckType, BinaryMarker, HasBinary, NoBinary};
use crate::packet::{ClientPacket, DynAck};
use crate::payload::{DeserializePayload, SerializePayload, ack_from_json, ack_to_json};

/// Resolves one request with the server's ack, or with
/// [`AckError::NotSent`] or [`AckError::Lost`].
pub type AckSender = oneshot::Sender<Result<DynAck, AckError>>;

/// Builds the packet of a reply from an ack of type `A`, or from a closure that
/// builds one with attachments. `B` is the binary policy of the ack, which
/// keeps the two implementations apart.
#[diagnostic::on_unimplemented(
    message = "`acknowledge` cannot reply to this event with `{Self}`",
    label = "expected `{A}`, or a closure for an ack with attachments",
    note = "wrap an ack with attachments in `|files: &mut AttachmentsBuilder| ...`"
)]
pub trait Acknowledge<A: AckType, B: BinaryMarker> {
    /// Serializes the reply to the event `id`.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to serialize or a closure adds no
    /// attachment.
    fn into_client_packet(self, id: AckId<A>) -> Result<ClientPacket, SocketError>;
}

impl<A> Acknowledge<A, NoBinary> for A
where
    A: AckType<Binary = NoBinary> + SerializePayload,
{
    fn into_client_packet(self, id: AckId<A>) -> Result<ClientPacket, SocketError> {
        packet(&self, id, Vec::new())
    }
}

impl<F, A> Acknowledge<A, HasBinary> for F
where
    F: FnOnce(&mut AttachmentsBuilder) -> A,
    A: AckType<Binary = HasBinary> + SerializePayload,
{
    fn into_client_packet(self, id: AckId<A>) -> Result<ClientPacket, SocketError> {
        let (ack, attachments) = binary::attach(self)?;
        packet(&ack, id, attachments)
    }
}

fn packet<A: AckType + SerializePayload>(
    ack: &A,
    id: AckId<A>,
    attachments: Vec<Bytes>,
) -> Result<ClientPacket, SocketError> {
    Ok(ClientPacket::Ack {
        payload: ack_to_json(ack)?.into(),
        id: id.into_dyn(),
        attachments,
    })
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

/// Resolves to the server's reply. When the connection drops, only requests
/// that already left fail, like in socket.io-client's `_clearAcks`. The
/// others go out on the next connection. The end of the namespace fails all.
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
#[must_use = "await the handle to receive the ack"]
#[derive(Debug)]
pub struct AckHandle<A> {
    rx: oneshot::Receiver<Result<DynAck, AckError>>,
    marker: PhantomData<fn() -> A>,
}

impl<A> AckHandle<A> {
    /// Types the ack of a [`ClientPacket::Event`](crate::packet::ClientPacket)
    /// that holds the other end of the channel.
    pub fn new(rx: oneshot::Receiver<Result<DynAck, AckError>>) -> Self {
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
        Pin::new(&mut self.rx)
            .poll(cx)
            .map(|ack| ack?.and_then(Ack::try_from))
    }
}
