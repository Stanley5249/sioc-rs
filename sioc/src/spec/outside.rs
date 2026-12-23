//! What the proofs assume about code that Verus does not read: the standard
//! library where `vstd` says nothing, and other crates.

use bytestring::ByteString;
use vstd::prelude::*;
use vstd::std_specs::cmp::PartialEqSpec;
use vstd::string::StringSliceAdditionalSpecFns;

use crate::engine::ServerMessage;
use crate::error::{CloseReason, SessionError, SocketError, TerminalError};
use crate::packet::{Connect, ConnectError, DynAck, DynEvent, ServerPacket};
use crate::parser::Decoded;
use crate::spec::wire;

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
pub struct ExAttachmentsError(crate::error::AttachmentsError);

#[verifier::external_type_specification]
pub struct ExReconnectionConfig(crate::client::ReconnectionConfig);

pub assume_specification[ std::process::abort ]() -> !
    ensures
        false,
;

pub uninterp spec fn nanos(duration: core::time::Duration) -> nat;

pub assume_specification[ core::time::Duration::as_nanos ](duration: &core::time::Duration) -> (out: u128)
    ensures
        out == nanos(*duration),
;

pub assume_specification[ core::time::Duration::saturating_mul ](duration: core::time::Duration, by: u32) -> core::time::Duration;

pub assume_specification[ core::time::Duration::checked_div ](duration: core::time::Duration, by: u32) -> Option<core::time::Duration>;

pub assume_specification[ core::time::Duration::from_millis ](millis: u64) -> core::time::Duration;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRng(fastrand::Rng);

#[verifier::external_type_specification]
pub struct ExCloseReason(CloseReason);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExElapsed(tokio::time::error::Elapsed);

#[verifier::external_type_specification]
pub struct ExAckError(crate::error::AckError);

#[verifier::external_type_specification]
pub struct ExSocketError(SocketError);

#[verifier::external_type_specification]
pub(crate) struct ExSessionError(SessionError);

#[verifier::external_type_specification]
pub(crate) struct ExServerMessage(ServerMessage);

#[verifier::external_type_specification]
pub(crate) struct ExClientMessage(crate::engine::ClientMessage);

#[verifier::external_type_specification]
pub struct ExDynAck(DynAck);

#[verifier::external_type_specification]
pub struct ExDynEvent(DynEvent);

#[verifier::external_type_specification]
pub struct ExServerPacket(ServerPacket);

#[verifier::external_type_specification]
pub(crate) struct ExDecoded(Decoded);

#[verifier::external_trait_specification]
pub trait ExDeserialize<'de>: Sized {
    type ExternalTraitSpecificationFor: serde::Deserialize<'de>;
}

#[verifier::external_trait_specification]
pub trait ExDeserializeOwned: for<'de> serde::Deserialize<'de> {
    type ExternalTraitSpecificationFor: serde::de::DeserializeOwned;
}

/// The text of a `ByteString`.
pub uninterp spec fn ns_text(text: ByteString) -> Seq<char>;

pub assume_specification[ bytes::Bytes::len ](bytes: &bytes::Bytes) -> usize;

/// How polling writes bytes as text.
pub uninterp spec fn base64(bytes: bytes::Bytes) -> Seq<char>;

pub assume_specification[ ByteString::as_str ](text: &ByteString) -> (out: &str)
    ensures
        out@ == ns_text(*text),
;

/// The `ByteString` made from this text.
pub uninterp spec fn packed(text: Seq<char>) -> ByteString;

pub assume_specification[ <ByteString as From<String>>::from ](text: String) -> (out: ByteString)
    ensures
        out == packed(text@),
        ns_text(out) == text@,
;

/// The part shares the buffer, and must lie in it.
pub assume_specification[ ByteString::slice_ref ](text: &ByteString, part: &str) -> (out: ByteString)
    ensures
        ns_text(out) == part@,
;

pub assume_specification<'a>[ core::str::Chars::<'a>::as_str ](chars: &core::str::Chars<'a>) -> (out: &'a str)
    ensures
        out@ == vstd::std_specs::iter::IteratorSpec::remaining(chars),
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExParseIntError(core::num::ParseIntError);

/// What `parse` reads.
pub uninterp spec fn parsed<F>(text: Seq<char>) -> Option<F>;

#[verifier::external_trait_specification]
pub trait ExFromStr: Sized {
    type ExternalTraitSpecificationFor: core::str::FromStr;

    type Err;
}

pub assume_specification<F: core::str::FromStr>[ str::parse::<F> ](text: &str) -> (out: Result<F, F::Err>)
    ensures
        parsed::<F>(text@) == match out { Ok(value) => Some(value), Err(_) => None },
;

pub broadcast axiom fn parsed_number(text: Seq<char>)
    requires
        wire::all_digits(text),
    ensures
        #[trigger] parsed::<u64>(text) == wire::id(text),
;

pub broadcast axiom fn shown_number(number: u64, text: String)
    requires
        #[trigger] vstd::string::to_string_from_display_ensures::<u64>(&number, text),
    ensures
        text@ == wire::digits(number as nat),
;

/// Rust allocates at most `isize::MAX` bytes.
pub broadcast axiom fn text_size(text: &str)
    ensures
        #[trigger] text.spec_bytes().len() <= isize::MAX,
;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExJsonError(serde_json::Error);

pub assume_specification<'a, T: serde::Deserialize<'a>>[ serde_json::from_str::<T> ](text: &'a str) -> Result<T, serde_json::Error>;

pub assume_specification[ <SessionError as From<serde_json::Error>>::from ](error: serde_json::Error) -> SessionError;

pub assume_specification[ ByteString::from_static ](text: &'static str) -> (out: ByteString)
    ensures
        ns_text(out) == text@,
;

pub assume_specification[ String::with_capacity ](capacity: usize) -> (out: String)
    ensures
        out@.len() == 0,
;

pub assume_specification[ <ByteString as Clone>::clone ](text: &ByteString) -> (out: ByteString)
    ensures
        out == *text,
;

pub assume_specification[ <CloseReason as Clone>::clone ](reason: &CloseReason) -> CloseReason;

pub assume_specification<T: Default>[ core::mem::take::<T> ](dest: &mut T) -> (out: T)
    ensures
        out == *old(dest),
    opens_invariants none
    no_unwind
;

pub assume_specification<T>[ core::mem::replace::<T> ](dest: &mut T, src: T) -> (old_value: T)
    ensures
        old_value == *old(dest),
        *final(dest) == src,
;

pub assume_specification<T, A: core::alloc::Allocator>[ std::collections::VecDeque::<T, A>::front ](
    queue: &std::collections::VecDeque<T, A>,
) -> (out: Option<&T>)
    ensures
        out == if queue@.len() > 0 { Some(&queue@[0]) } else { None },
;

pub assume_specification<T, A: core::alloc::Allocator>[ std::collections::VecDeque::<T, A>::is_empty ](
    queue: &std::collections::VecDeque<T, A>,
) -> (out: bool)
    ensures
        out == (queue@.len() == 0),
;

} // verus!
