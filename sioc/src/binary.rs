//! Binary attachments. An event or ack sends its binary data as separate
//! frames after the JSON, which refers to each by a placeholder
//! `{"_placeholder":true,"num":<slot>}`.

use bytes::Bytes;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{AttachmentsError, SocketError};

/// The most attachments in one packet. The protocol sets no limit, but
/// socket.io-parser's `maxAttachments` defaults to 10, so a JavaScript server
/// refuses a larger packet. The limit also bounds reassembly.
pub const MAX_ATTACHMENTS: usize = 10;

/// A field that stands for an attachment, from [`AttachmentsBuilder::attach`]
/// or a received payload.
#[derive(Debug)]
pub struct Placeholder {
    slot: usize,
}

impl Placeholder {
    /// Returns the zero-based attachment index.
    #[must_use]
    pub fn slot(self) -> usize {
        self.slot
    }

    /// Returns the attachment this placeholder stands for.
    ///
    /// # Errors
    ///
    /// Returns an error if the slot is outside `attachments`.
    pub fn get(self, attachments: &[Bytes]) -> Result<&Bytes, AttachmentsError> {
        attachments
            .get(self.slot)
            .ok_or(AttachmentsError::InvalidSlot {
                slot: self.slot,
                count: attachments.len(),
            })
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

/// Collects attachments in an emit or ack closure.
#[derive(Debug, Default)]
pub struct AttachmentsBuilder {
    attachments: Vec<Bytes>,
}

impl AttachmentsBuilder {
    /// Creates an empty builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `data` as the next attachment and returns its placeholder.
    pub fn attach(&mut self, data: Bytes) -> Placeholder {
        self.attachments.push(data);
        Placeholder {
            slot: self.attachments.len() - 1,
        }
    }

    /// Returns the attachments in the order they were added.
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
