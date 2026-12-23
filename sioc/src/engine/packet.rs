//! Engine.IO packets and the polling payload that batches them.

use std::collections::VecDeque;

use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use bytestring::ByteString;
use serde::Deserialize;

use crate::error::SessionError;

/// The payload of the server's Open packet.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Handshake {
    pub sid: ByteString,
    pub upgrades: Vec<ByteString>,
    pub ping_interval: u64,
    pub ping_timeout: u64,
    /// Socket.IO servers before 4.5 announce no limit.
    pub max_payload: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Packet {
    Open(Handshake),
    Close,
    Ping(ByteString),
    Pong(ByteString),
    Message(ByteString),
    Binary(Bytes),
    Upgrade,
    Noop,
}

/// Python-engineio refuses a POST with more packets.
pub(crate) const MAX_BATCH: usize = 16;
const SEPARATOR: char = '\x1e';

impl Packet {
    /// Decodes a text frame. Like engine.io-parser, a packet type that takes no
    /// data ignores any.
    pub fn decode(text: &ByteString) -> Result<Self, SessionError> {
        let mut chars = text.chars();
        let kind = chars.next();
        let data = text.slice_ref(chars.as_str());
        Ok(match kind {
            Some('0') => Self::Open(serde_json::from_str(&data)?),
            Some('1') => Self::Close,
            Some('2') => Self::Ping(data),
            Some('3') => Self::Pong(data),
            Some('4') => Self::Message(data),
            Some('5') => Self::Upgrade,
            Some('6') => Self::Noop,
            _ => return Err(SessionError::Protocol("unknown Engine.IO packet type")),
        })
    }

    /// Appends the text encoding, with binary as `b` and base64 like polling.
    pub fn write(&self, out: &mut String) {
        let (kind, data) = match self {
            Self::Close => ('1', ""),
            Self::Ping(data) => ('2', &**data),
            Self::Pong(data) => ('3', &**data),
            Self::Message(data) => ('4', &**data),
            Self::Upgrade => ('5', ""),
            Self::Binary(bytes) => {
                out.push('b');
                BASE64_STANDARD.encode_string(bytes, out);
                return;
            }
            Self::Open(_) | Self::Noop => unreachable!("only servers send {self:?}"),
        };
        out.push(kind);
        out.push_str(data);
    }

    /// The type and length for logs, which never show application data.
    pub fn describe(&self) -> (&'static str, usize) {
        match self {
            Self::Open(_) => ("open", 0),
            Self::Close => ("close", 0),
            Self::Ping(data) => ("ping", data.len()),
            Self::Pong(data) => ("pong", data.len()),
            Self::Message(data) => ("message", data.len()),
            Self::Binary(bytes) => ("binary", bytes.len()),
            Self::Upgrade => ("upgrade", 0),
            Self::Noop => ("noop", 0),
        }
    }
}

pub(crate) fn decode_payload(body: &ByteString) -> Result<Vec<Packet>, SessionError> {
    body.split(SEPARATOR)
        .map(|text| match text.strip_prefix('b') {
            Some(base64) => BASE64_STANDARD
                .decode(base64)
                .map(|bytes| Packet::Binary(bytes.into()))
                .map_err(|_| SessionError::Protocol("invalid base64 in a polling payload")),
            None => Packet::decode(&body.slice_ref(text)),
        })
        .collect()
}

/// Takes packets from the front of `queue` into one POST body that fits
/// `max_payload` bytes, except a first packet that is larger on its own, as
/// engine.io-client batches.
pub(crate) fn encode_payload(queue: &mut VecDeque<Packet>, max_payload: u64) -> String {
    let mut body = String::new();
    let mut count = 0;
    while count < MAX_BATCH
        && let Some(packet) = queue.front()
    {
        let start = body.len();
        if count > 0 {
            body.push(SEPARATOR);
        }
        packet.write(&mut body);
        if count > 0 && body.len() as u64 > max_payload {
            body.truncate(start);
            break;
        }
        queue.pop_front();
        count += 1;
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_round_trip_text_and_binary() {
        let body = ByteString::from_static("4hello\x1ebAQI=\x1e2probe\x1e6");
        let packets = decode_payload(&body).unwrap();
        assert_eq!(
            packets,
            [
                Packet::Message("hello".into()),
                Packet::Binary(Bytes::from_static(&[1, 2])),
                Packet::Ping("probe".into()),
                Packet::Noop,
            ]
        );
        let mut queue: VecDeque<_> = packets.into_iter().take(3).collect();
        assert_eq!(
            encode_payload(&mut queue, u64::MAX),
            "4hello\x1ebAQI=\x1e2probe"
        );
        assert!(decode_payload(&ByteString::from_static("9")).is_err());
        assert!(decode_payload(&ByteString::from_static("b!")).is_err());
    }

    #[test]
    fn batches_respect_the_byte_and_packet_limits() {
        let message = || Packet::Message("a".into());
        // "4a" is 2 bytes, and each separator adds 1.
        let mut queue = VecDeque::from([message(), message(), message()]);
        assert_eq!(encode_payload(&mut queue, 5), "4a\x1e4a");
        assert_eq!(queue.len(), 1);

        let mut queue = VecDeque::from([Packet::Message("oversized".into()), message()]);
        assert_eq!(encode_payload(&mut queue, 1), "4oversized");

        let mut queue: VecDeque<_> = (0..20).map(|_| message()).collect();
        encode_payload(&mut queue, u64::MAX);
        assert_eq!(queue.len(), 20 - MAX_BATCH);
    }

    #[test]
    fn handshake_needs_every_field_but_the_payload_limit() {
        for (limit, expected) in [(r#","maxPayload":3"#, Some(3)), ("", None)] {
            let open = format!(
                r#"0{{"sid":"s","upgrades":["websocket"],"pingInterval":1,"pingTimeout":2{limit}}}"#
            );
            let Ok(Packet::Open(handshake)) = Packet::decode(&open.into()) else {
                panic!("expected an Open packet");
            };
            assert_eq!(
                (handshake.ping_timeout, handshake.max_payload),
                (2, expected)
            );
        }
        assert!(Packet::decode(&r#"0{"sid":"s"}"#.into()).is_err());
    }
}
