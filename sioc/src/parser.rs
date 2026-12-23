//! Socket.IO packet framing, like socket.io-parser's `Encoder` and `Decoder`.
//!
//! A packet is `<type>[<attachments>-][<ns>,][<id>][<json>]`, where the
//! namespace is omitted for `/`. Binary packets are followed by their
//! attachments as separate messages. The decoder checks the JSON of control
//! packets and placeholders, and leaves event and ack payloads to the typed
//! conversion.

use bytestring::ByteString;

use crate::binary::MAX_ATTACHMENTS;
use crate::engine::ServerMessage;
use crate::error::SessionError;
use crate::packet::{DynAck, DynEvent, ServerPacket};

pub(crate) const CONNECT: char = '0';
pub(crate) const DISCONNECT: char = '1';
pub(crate) const EVENT: char = '2';
pub(crate) const ACK: char = '3';

/// Encodes a packet. `attachments > 0` turns an event or ack into its binary
/// type.
pub(crate) fn encode(
    kind: char,
    ns: &str,
    attachments: usize,
    id: Option<u64>,
    data: &str,
) -> String {
    use std::fmt::Write;

    let mut text = String::with_capacity(ns.len() + data.len() + 24);
    if attachments > 0 {
        // EVENT and ACK become BINARY_EVENT and BINARY_ACK.
        text.push(if kind == EVENT { '5' } else { '6' });
        let _ = write!(text, "{attachments}-");
    } else {
        text.push(kind);
    }
    if ns != "/" {
        text.push_str(ns);
        text.push(',');
    }
    if let Some(id) = id {
        let _ = write!(text, "{id}");
    }
    text.push_str(data);
    text
}

/// A decoded packet for one namespace.
#[derive(Debug)]
pub(crate) enum Decoded {
    /// A packet for the namespace's receiver.
    Packet(ServerPacket),
    /// The server's answer to the event with this id.
    Ack(u64, DynAck),
}

/// Decodes messages into packets and reassembles binary packets, like
/// socket.io-parser's `Decoder` and its `BinaryReconstructor`.
#[derive(Debug, Default)]
pub(crate) struct Decoder {
    pending: Option<Pending>,
}

#[derive(Debug)]
struct Pending {
    /// `None` once its namespace closed. The remaining attachments are still
    /// consumed, so the next message decodes as a packet.
    packet: Option<(ByteString, Decoded)>,
    remaining: usize,
}

impl Decoder {
    /// Returns a packet once it is complete.
    pub fn add(
        &mut self,
        message: ServerMessage,
    ) -> Result<Option<(ByteString, Decoded)>, SessionError> {
        match message {
            ServerMessage::Text(text) => {
                if self.pending.is_some() {
                    return Err(protocol("text while reassembling a binary packet"));
                }
                let (ns, decoded, attachments) = decode(&text)?;
                if attachments == 0 {
                    return Ok(Some((ns, decoded)));
                }
                self.pending = Some(Pending {
                    packet: Some((ns, decoded)),
                    remaining: attachments,
                });
                Ok(None)
            }
            ServerMessage::Binary(bytes) => {
                let pending = self
                    .pending
                    .as_mut()
                    .ok_or(protocol("binary without a binary packet"))?;
                pending.remaining -= 1;
                if let Some((_, packet)) = &mut pending.packet {
                    let attachments = match packet {
                        Decoded::Packet(ServerPacket::Event(event)) => &mut event.attachments,
                        Decoded::Ack(_, ack) => &mut ack.attachments,
                        Decoded::Packet(_) => {
                            unreachable!("only events and acks have attachments")
                        }
                    };
                    attachments
                        .get_or_insert_with(|| Vec::with_capacity(pending.remaining + 1))
                        .push(bytes);
                }
                if pending.remaining > 0 {
                    return Ok(None);
                }
                Ok(self.pending.take().and_then(|pending| pending.packet))
            }
        }
    }

    /// Drops the pending packet of `ns`, which closed.
    pub fn discard(&mut self, ns: &str) {
        if let Some(pending) = &mut self.pending
            && pending.packet.as_ref().is_some_and(|(name, _)| name == ns)
        {
            pending.packet = None;
        }
    }

    /// Forgets the pending packet, whose attachments went with the engine.
    pub fn reset(&mut self) {
        self.pending = None;
    }
}

/// Decodes one text packet and returns its attachment count, like
/// `Decoder.decodeString`.
fn decode(text: &ByteString) -> Result<(ByteString, Decoded, usize), SessionError> {
    let mut chars = text.chars();
    let kind = chars.next().ok_or(protocol("empty packet"))?;
    let mut rest = chars.as_str();

    let mut attachments = 0;
    if matches!(kind, '5' | '6') {
        let (count, tail) = rest
            .split_once('-')
            .ok_or(protocol("binary packet without an attachment count"))?;
        attachments = count
            .parse()
            .ok()
            .filter(|count| (1..=MAX_ATTACHMENTS).contains(count))
            .ok_or(protocol("invalid attachment count"))?;
        rest = tail;
    }

    let mut ns = ByteString::from_static("/");
    if rest.starts_with('/') {
        let (name, tail) = rest.split_once(',').unwrap_or((rest, ""));
        ns = text.slice_ref(name);
        rest = tail;
    }

    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let id = match digits {
        0 => None,
        _ => Some(
            rest[..digits]
                .parse()
                .map_err(|_| protocol("invalid packet id"))?,
        ),
    };
    let data = text.slice_ref(&rest[digits..]);
    if attachments > 0 {
        check_binary(&data, attachments, kind == '5')?;
    }

    let decoded = match kind {
        '0' => Decoded::Packet(ServerPacket::Connect(serde_json::from_str(&data)?)),
        '1' if data.is_empty() && id.is_none() => Decoded::Packet(ServerPacket::Disconnect),
        '1' => return Err(protocol("unexpected data on DISCONNECT")),
        '2' | '5' => Decoded::Packet(ServerPacket::Event(DynEvent {
            payload: data,
            id: id.map(|id| crate::packet::DynAckId {
                id,
                connection: None,
            }),
            attachments: None,
        })),
        '3' | '6' => Decoded::Ack(
            id.ok_or(protocol("ack without an id"))?,
            DynAck {
                payload: data,
                attachments: None,
            },
        ),
        '4' => Decoded::Packet(ServerPacket::ConnectError(serde_json::from_str(&data)?)),
        _ => return Err(protocol("unknown Socket.IO packet type")),
    };
    Ok((ns, decoded, attachments))
}

/// Validate the header before either peer waits for attachments.
pub(crate) fn check_binary(data: &str, count: usize, event: bool) -> Result<(), SessionError> {
    use serde_json::Value;

    let payload: Value = serde_json::from_str(data)?;
    let Value::Array(fields) = &payload else {
        return Err(protocol("expected a binary payload array"));
    };
    if event && !matches!(fields.first(), Some(Value::String(_) | Value::Number(_))) {
        return Err(protocol("missing binary event name"));
    }
    check_placeholders(&payload, count)
}

/// Checks every placeholder before any attachment is held, like the index
/// check of `reconstructPacket`, which JS runs only at the end.
fn check_placeholders(value: &serde_json::Value, count: usize) -> Result<(), SessionError> {
    use serde_json::Value;

    match value {
        Value::Array(values) => values
            .iter()
            .try_for_each(|value| check_placeholders(value, count)),
        Value::Object(map) if map.get("_placeholder") == Some(&Value::Bool(true)) => {
            match map.get("num").and_then(Value::as_u64) {
                Some(slot) if slot < count as u64 => Ok(()),
                _ => Err(protocol("invalid placeholder")),
            }
        }
        Value::Object(map) => map
            .values()
            .try_for_each(|value| check_placeholders(value, count)),
        _ => Ok(()),
    }
}

fn protocol(reason: &'static str) -> SessionError {
    SessionError::Protocol(reason)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn text(text: &'static str) -> ServerMessage {
        ServerMessage::Text(ByteString::from_static(text))
    }

    fn binary(bytes: &'static [u8]) -> ServerMessage {
        ServerMessage::Binary(Bytes::from_static(bytes))
    }

    #[test]
    fn encodes_like_socket_io_parser() {
        assert_eq!(encode(CONNECT, "/", 0, None, ""), "0");
        assert_eq!(encode(CONNECT, "/a", 0, None, "{}"), "0/a,{}");
        assert_eq!(encode(DISCONNECT, "/a", 0, None, ""), "1/a,");
        assert_eq!(encode(EVENT, "/", 0, Some(7), "[]"), "27[]");
        assert_eq!(encode(EVENT, "/a", 2, None, "[]"), "52-/a,[]");
        assert_eq!(encode(ACK, "/", 1, Some(3), "[]"), "61-3[]");
    }

    #[test]
    fn decodes_namespaces_ids_and_payloads() {
        let mut decoder = Decoder::default();
        let mut add = |message| decoder.add(message).unwrap().unwrap();

        let (ns, Decoded::Packet(ServerPacket::Event(event))) = add(text(r#"2/a-b,12["e"]"#))
        else {
            panic!("expected an event");
        };
        assert_eq!(
            (&*ns, event.id.unwrap().get(), &*event.payload),
            ("/a-b", 12, r#"["e"]"#)
        );

        // Like JS, the trailing comma of a namespace is optional.
        let (ns, Decoded::Packet(ServerPacket::Disconnect)) = add(text("1/a")) else {
            panic!("expected a disconnect");
        };
        assert_eq!(&*ns, "/a");

        let (ns, Decoded::Ack(3, ack)) = add(text("33[1]")) else {
            panic!("expected an ack");
        };
        assert_eq!((&*ns, &*ack.payload), ("/", "[1]"));

        for (packet, message, data) in [
            (r#"4{"message":"no","data":1}"#, "no", Some(1)),
            (r#"4{"data":1}"#, "", Some(1)),
            (r#"4"no""#, "no", None),
        ] {
            let (_, Decoded::Packet(ServerPacket::ConnectError(error))) = add(text(packet)) else {
                panic!("expected a connect error");
            };
            assert_eq!(error.message, message);
            assert_eq!(error.extra.get("data"), data.map(Into::into).as_ref());
        }
    }

    #[test]
    fn rejects_broken_packets() {
        for packet in [
            "",
            "9",
            "é",
            "🦀[]",
            "0not json",
            "4[]",
            "3[]",
            "1/a,{}",
            "51-[]",
            "51-[null]",
            "61-7{}",
            "61-7null",
            "5-[]",
            "511-[]",
            "50-[]",
            r#"51-["e",{"_placeholder":true,"num":1}]"#,
            r#"51-["e",{"_placeholder":true}]"#,
        ] {
            assert!(Decoder::default().add(text(packet)).is_err(), "{packet:?}");
        }
        assert!(Decoder::default().add(binary(b"x")).is_err());
    }

    #[test]
    fn reassembles_binary_packets() {
        let mut decoder = Decoder::default();
        let header = r#"62-/a,4[{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]"#;
        assert!(decoder.add(text(header)).unwrap().is_none());
        assert!(decoder.add(text("2[]")).is_err(), "text while reassembling");

        let mut decoder = Decoder::default();
        decoder.add(text(header)).unwrap();
        assert!(decoder.add(binary(b"x")).unwrap().is_none());
        let Some((_, Decoded::Ack(4, ack))) = decoder.add(binary(b"y")).unwrap() else {
            panic!("expected an ack");
        };
        assert_eq!(ack.attachments.unwrap(), [&b"x"[..], b"y"]);
    }

    #[test]
    fn discard_keeps_frame_alignment_and_reset_forgets() {
        let header = r#"52-/old,["e",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]"#;
        let mut decoder = Decoder::default();
        decoder.add(text(header)).unwrap();
        decoder.add(binary(b"x")).unwrap();
        decoder.discard("/other");
        decoder.discard("/old");
        assert!(decoder.add(binary(b"y")).unwrap().is_none());
        assert!(decoder.add(text(r#"2["next"]"#)).unwrap().is_some());

        decoder.add(text(header)).unwrap();
        decoder.reset();
        assert!(decoder.add(binary(b"x")).is_err());
    }
}
