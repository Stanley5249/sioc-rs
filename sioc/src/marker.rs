//! Type-level policies for whether a packet expects an acknowledgement and
//! whether it carries binary attachments.
//!
//! | Axis        | Yes            | No           | Policy trait     |
//! |-------------|----------------|--------------|------------------|
//! | Ack         | [`HasAck<A>`]  | [`NoAck`]    | [`AckMarker`]    |
//! | Attachments | [`HasBinary`]  | [`NoBinary`] | [`BinaryMarker`] |
//!
//! [`EventType`] and [`AckType`] pick the policies of each payload type, so
//! the compiler rejects, for example, replying to an event that expects no
//! ack.

use std::fmt::Debug;
use std::marker::PhantomData;

use bytes::Bytes;

use crate::ack::{AckHandle, AckSender};
use crate::error::{AttachmentsError, EventError};
use crate::packet::DynAckId;

/// Whether an event expects an acknowledgement.
pub trait AckMarker {
    /// What an emit returns, an [`AckHandle`] when an ack is expected and
    /// `()` when not.
    type Handle;

    /// Creates the handle and the sender that resolves it.
    fn request() -> (Option<AckSender>, Self::Handle);

    /// [`AckId`] when an ack is expected, `()` when not.
    type Id: Debug;

    /// Checks the ack id of a received `event` against the policy.
    ///
    /// # Errors
    ///
    /// Returns an error if the id's presence does not match the policy.
    fn parse(event: &'static str, id: Option<DynAckId>) -> Result<Self::Id, EventError>;
}

/// The packet expects no acknowledgement.
#[derive(Debug)]
pub struct NoAck;

impl AckMarker for NoAck {
    type Handle = ();
    type Id = ();

    fn request() -> (Option<AckSender>, ()) {
        (None, ())
    }

    fn parse(event: &'static str, id: Option<DynAckId>) -> Result<(), EventError> {
        match id {
            Some(_) => Err(EventError::UnexpectedAckId(event)),
            None => Ok(()),
        }
    }
}

/// The packet expects an acknowledgement of type `A`.
#[derive(Debug)]
pub struct HasAck<A>(PhantomData<A>);

impl<A: AckType> AckMarker for HasAck<A> {
    type Handle = AckHandle<A>;
    type Id = AckId<A>;

    fn request() -> (Option<AckSender>, AckHandle<A>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (Some(tx), AckHandle::new(rx))
    }

    fn parse(event: &'static str, id: Option<DynAckId>) -> Result<AckId<A>, EventError> {
        let id = id.ok_or(EventError::MissingAckId(event))?;
        Ok(AckId {
            id,
            marker: PhantomData,
        })
    }
}

/// The ack id of a received event, typed with the reply `A` that the event
/// expects. A reply goes only to the namespace connection that delivered the
/// event.
#[must_use = "acknowledge the event with this id"]
pub struct AckId<A> {
    id: DynAckId,
    marker: PhantomData<fn() -> A>,
}

impl<A> Debug for AckId<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("AckId").field(&self.id.get()).finish()
    }
}

impl<A> AckId<A> {
    /// Returns the id on the wire.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.id.get()
    }

    pub(crate) fn into_dyn(self) -> DynAckId {
        self.id
    }
}

/// Whether a packet carries binary attachments.
pub trait BinaryMarker {
    /// `Vec<Bytes>` with attachments, `()` without.
    type Attachments: Debug;

    /// Checks the attachments of a received packet against the policy.
    ///
    /// # Errors
    ///
    /// Returns an error if their presence does not match the policy.
    fn parse(attachments: Vec<Bytes>) -> Result<Self::Attachments, AttachmentsError>;
}

/// The packet carries binary attachments.
#[derive(Debug)]
pub struct HasBinary;

impl BinaryMarker for HasBinary {
    type Attachments = Vec<Bytes>;

    fn parse(attachments: Vec<Bytes>) -> Result<Vec<Bytes>, AttachmentsError> {
        if attachments.is_empty() {
            return Err(AttachmentsError::Missing);
        }
        Ok(attachments)
    }
}

/// The packet carries no binary attachments.
#[derive(Debug)]
pub struct NoBinary;

impl BinaryMarker for NoBinary {
    type Attachments = ();

    fn parse(attachments: Vec<Bytes>) -> Result<(), AttachmentsError> {
        if attachments.is_empty() {
            return Ok(());
        }
        Err(AttachmentsError::Unexpected)
    }
}

/// An event's name and policies. Derive it with `#[derive(EventType)]`, and
/// add `SerializePayload` to emit it or `DeserializePayload` to receive it.
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an event",
    note = "derive `EventType`, and `SerializePayload` or `DeserializePayload` for its direction"
)]
pub trait EventType: Sized {
    /// The event name, the first element of the JSON array on the wire.
    const NAME: &'static str;
    /// [`NoAck`] or [`HasAck<A>`].
    type Ack: AckMarker;
    /// [`NoBinary`] or [`HasBinary`].
    type Binary: BinaryMarker;
}

/// An acknowledgement's policy. Derive it with `#[derive(AckType)]`. Unlike
/// an event, an ack array has no name, so the fields start at index 0.
///
/// ```rust
/// use sioc::prelude::*;
///
/// #[derive(AckType, SerializePayload)]
/// struct SaveAck { ok: bool, id: u64 }
///
/// assert_eq!(ack_to_json(&()).unwrap(), "[]");
/// assert_eq!(ack_to_json(&SaveAck { ok: true, id: 7 }).unwrap(), "[true,7]");
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an ack",
    note = "derive `AckType`, and `SerializePayload` or `DeserializePayload` for its direction"
)]
pub trait AckType: Sized {
    /// [`NoBinary`] or [`HasBinary`].
    type Binary: BinaryMarker;
}

impl AckType for () {
    type Binary = NoBinary;
}
