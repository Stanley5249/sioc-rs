//! What the proofs assume about code that Verus does not read: the standard
//! library where `vstd` says nothing, and other crates.

use bytestring::ByteString;
use vstd::prelude::*;
use vstd::std_specs::cmp::PartialEqSpec;

use crate::error::{CloseReason, SocketError, TerminalError};
use crate::packet::{Connect, ConnectError, DynAck, DynEvent, ServerPacket};
use crate::parser::Decoded;

verus! {

#[verifier::external_trait_specification]
pub trait ExAsRef<T: core::marker::PointeeSized>: core::marker::PointeeSized {
    type ExternalTraitSpecificationFor: core::convert::AsRef<T>;

    fn as_ref(&self) -> &T;
}

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExByteString(ByteString);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBytes(bytes::Bytes);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExConnect(Connect);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExConnectError(ConnectError);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExPayloadError(crate::error::PayloadError);

#[verifier::external_type_specification]
pub struct ExTerminalError(TerminalError);

#[verifier::external_type_specification]
pub struct ExCloseReason(CloseReason);

#[verifier::external_type_specification]
pub struct ExSocketError(SocketError);

#[verifier::external_type_specification]
pub struct ExDynAck(DynAck);

#[verifier::external_type_specification]
pub struct ExDynEvent(DynEvent);

#[verifier::external_type_specification]
pub struct ExServerPacket(ServerPacket);

#[verifier::external_type_specification]
pub(crate) struct ExDecoded(Decoded);

/// The text of a `ByteString`.
pub uninterp spec fn ns_text(text: ByteString) -> Seq<char>;

pub assume_specification[ ByteString::as_str ](text: &ByteString) -> (out: &str)
    ensures
        out@ == ns_text(*text),
;

pub assume_specification[ <ByteString as Clone>::clone ](text: &ByteString) -> (out: ByteString)
    ensures
        out == *text,
;

pub assume_specification[ <CloseReason as Clone>::clone ](reason: &CloseReason) -> CloseReason;

pub assume_specification<T>[ core::mem::replace::<T> ](dest: &mut T, src: T) -> (old_value: T)
    ensures
        old_value == *old(dest),
        *final(dest) == src,
;

pub assume_specification<T, A: core::alloc::Allocator>[ std::collections::VecDeque::<T, A>::is_empty ](
    queue: &std::collections::VecDeque<T, A>,
) -> (out: bool)
    ensures
        out == (queue@.len() == 0),
;

} // verus!
