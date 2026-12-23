//! Binary attachments. An event or ack sends its binary data as separate
//! frames after the JSON, which refers to each by a placeholder
//! `{"_placeholder":true,"num":<slot>}`.

use bytes::Bytes;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::error::{AttachmentsError, SocketError};

/// The most attachments in one packet. The protocol sets no limit, but
/// socket.io-parser's `maxAttachments` defaults to 10, so a JavaScript server
/// refuses a larger packet. The limit also bounds reassembly.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_ATTACHMENTS: usize = 10;

/// A field that stands for an attachment, from [`AttachmentsBuilder::attach`]
/// or a received payload.
#[derive(Debug)]
#[cfg_attr(verus_only, verus_verify)]
pub struct Placeholder {
    slot: usize,
}

#[cfg_attr(verus_only, verus_verify)]
impl Placeholder {
    /// Returns the zero-based attachment index.
    #[cfg_attr(verus_only, verus_spec(out => ensures out == self.index()))]
    #[must_use]
    pub fn slot(self) -> usize {
        self.slot
    }

    /// Returns the attachment this placeholder stands for.
    ///
    /// # Errors
    ///
    /// Returns an error if the slot is outside `attachments`.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok <==> self.index() < attachments@.len(),
        out is Ok ==> *out->Ok_0 == attachments@[self.index()],
    ))]
    pub fn get(self, attachments: &[Bytes]) -> Result<&Bytes, AttachmentsError> {
        let (slot, count) = (self.slot, attachments.len());
        if slot < count {
            Ok(&attachments[slot])
        } else {
            Err(AttachmentsError::InvalidSlot { slot, count })
        }
    }
}

impl Serialize for Placeholder {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut s = serializer.serialize_struct("Placeholder", 2)?;
        s.serialize_field("_placeholder", &true)?;
        s.serialize_field("num", &self.slot)?;
        s.end()
    }
}

impl<'de> Deserialize<'de> for Placeholder {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(rename = "_placeholder")]
            placeholder: bool,
            num: usize,
        }
        match Raw::deserialize(deserializer)? {
            Raw {
                placeholder: true,
                num,
            } => Ok(Self { slot: num }),
            Raw { .. } => Err(serde::de::Error::custom("`_placeholder` must be true")),
        }
    }
}

#[cfg(verus_only)]
verus! {

impl Placeholder {
    /// The slot.
    pub closed spec fn index(self) -> int {
        self.slot as int
    }
}

impl View for AttachmentsBuilder {
    type V = Seq<Bytes>;

    closed spec fn view(&self) -> Seq<Bytes> {
        self.attachments@
    }
}

} // verus!

/// Collects attachments in an emit or ack closure.
#[derive(Debug, Default)]
#[cfg_attr(verus_only, verus_verify)]
pub struct AttachmentsBuilder {
    attachments: Vec<Bytes>,
}

#[cfg_attr(verus_only, verus_verify)]
impl AttachmentsBuilder {
    /// Creates an empty builder.
    #[must_use]
    #[cfg_attr(verus_only, verus_spec(out => ensures out@.len() == 0))]
    pub fn new() -> Self {
        Self {
            attachments: Vec::new(),
        }
    }

    /// Adds `data` as the next attachment and returns its placeholder.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        final(self)@ == old(self)@.push(data),
        final(self)@[out.index()] == data,
    ))]
    pub fn attach(&mut self, data: Bytes) -> Placeholder {
        self.attachments.push(data);
        Placeholder {
            slot: self.attachments.len() - 1,
        }
    }

    /// Returns the attachments in the order they were added.
    #[cfg_attr(verus_only, verus_spec(out => ensures out@ == self@))]
    #[must_use]
    pub fn finish(self) -> Vec<Bytes> {
        self.attachments
    }
}

/// Runs the closure of an emit or ack with attachments.
pub(crate) fn attach<T>(
    build: impl FnOnce(&mut AttachmentsBuilder) -> T,
) -> Result<(T, Vec<Bytes>), SocketError> {
    let mut builder = AttachmentsBuilder::new();
    let payload = build(&mut builder);
    match builder.finish() {
        empty if empty.is_empty() => Err(SocketError::AttachmentCount { count: 0 }),
        attachments => Ok((payload, attachments)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders_round_trip_and_check_their_slot() {
        let mut builder = AttachmentsBuilder::new();
        let placeholder = builder.attach(Bytes::from_static(b"a"));
        let json = serde_json::to_string(&placeholder).unwrap();
        assert_eq!(json, r#"{"_placeholder":true,"num":0}"#);
        let attachments = builder.finish();
        let decoded: Placeholder = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.get(&attachments).unwrap(), "a");
        let outside: Placeholder =
            serde_json::from_str(r#"{"_placeholder":true,"num":1}"#).unwrap();
        assert!(matches!(
            outside.get(&attachments),
            Err(AttachmentsError::InvalidSlot { slot: 1, count: 1 })
        ));
        assert!(serde_json::from_str::<Placeholder>(r#"{"_placeholder":false,"num":0}"#).is_err());
    }
}
