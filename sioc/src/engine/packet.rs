//! Engine.IO packets and the polling payload that batches them.

use std::collections::VecDeque;

use bytes::Bytes;
use bytestring::ByteString;
use serde::Deserialize;
#[cfg(verus_only)]
use {
    crate::spec::engine::holds,
    crate::spec::outside::{base64, ns_text},
    crate::spec::protocol::engineio::{server_answers_probe, server_opens},
    crate::spec::wire,
    vstd::prelude::*,
    vstd::utf8::encode_utf8,
};

use super::io;
use crate::error::SessionError;
use crate::text;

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

#[cfg_attr(verus_only, verus_verify)]
impl Handshake {
    #[cfg_attr(verus_only, verus_verify)]
    pub(crate) fn offers_websocket(&self) -> bool {
        self.upgrades
            .iter()
            .any(|name| name.as_str() == "websocket")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(verus_only, verus_verify)]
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

/// A9 also bounds the queue of decoded packets in one GET.
#[cfg_attr(verus_only, verus_verify)]
const MAX_INCOMING: usize = 65_536;

/// Python-engineio refuses a POST with more packets.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const MAX_BATCH: usize = 16;
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const SEPARATOR: char = '\x1e';

#[cfg(verus_only)]
verus! {

#[verifier::external_type_specification]
pub(crate) struct ExHandshake(Handshake);

impl Packet {
    /// Whether clients send it too.
    pub(crate) open spec fn is_sent(self) -> bool {
        !(self is Open || self is Noop)
    }

    pub(crate) open spec fn text(self) -> Seq<char> {
        match self {
            Packet::Open(_) => seq!['0'],
            Packet::Close => seq!['1'],
            Packet::Ping(data) => seq!['2'] + ns_text(data),
            Packet::Pong(data) => seq!['3'] + ns_text(data),
            Packet::Message(data) => seq!['4'] + ns_text(data),
            Packet::Upgrade => seq!['5'],
            Packet::Noop => seq!['6'],
            Packet::Binary(bytes) => seq!['b'] + base64(bytes),
        }
    }

    /// Whether the text says so. A type without data ignores any.
    pub(crate) open spec fn is_read(self, text: Seq<char>) -> bool {
        &&& text.len() > 0 && text[0] == self.text()[0]
        &&& match self {
            Packet::Ping(data) | Packet::Pong(data) | Packet::Message(data) => text.drop_first() == ns_text(data),
            Packet::Binary(bytes) => text.drop_first() == base64(bytes),
            _ => true,
        }
    }
}

pub(crate) open spec fn all_sent(packets: Seq<Packet>) -> bool {
    forall|i| 0 <= i < packets.len() ==> (#[trigger] packets[i]).is_sent()
}

/// The body that carries the packets.
pub(crate) open spec fn batch(packets: Seq<Packet>) -> Seq<char>
    decreases packets.len(),
{
    if packets.len() <= 1 {
        if packets.len() == 0 { Seq::empty() } else { packets[0].text() }
    } else {
        batch(packets.drop_last()).push(SEPARATOR) + packets.last().text()
    }
}

/// The parts of a body.
pub(crate) open spec fn parts(body: Seq<char>) -> Seq<Seq<char>>
    decreases body.len(),
{
    match wire::cut(body, SEPARATOR) {
        Some((first, rest)) if rest.len() < body.len() => seq![first] + parts(rest),
        _ => seq![body],
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl Packet {
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok <==> server_opens(self),
        out is Ok ==> self == Packet::Open(out->Ok_0),
    ))]
    pub(super) fn into_handshake(self) -> Result<Handshake, SessionError> {
        let Self::Open(h) = self else {
            return Err(SessionError::Protocol("expected an Open packet"));
        };
        if text::pop(h.sid.as_str()).is_none()
            || (h.ping_interval == 0 && h.ping_timeout == 0)
            || matches!(h.max_payload, Some(0))
        {
            return Err(SessionError::Protocol("invalid Open parameters"));
        }
        Ok(h)
    }

    #[cfg_attr(verus_only, verus_spec(out => ensures out == server_answers_probe(*self)))]
    pub(super) fn answers_probe(&self) -> bool {
        proof! {
            reveal_strlit("probe");
            assert("probe"@ =~= seq!['p','r','o','b','e']);
        }
        match self {
            Self::Pong(data) => data.as_str() == "probe",
            _ => false,
        }
    }

    /// Decodes a text frame. Like engine.io-parser, a packet type that takes no
    /// data ignores any.
    #[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> out->Ok_0.is_read(ns_text(*text))))]
    pub(crate) fn decode(text: &ByteString) -> Result<Self, SessionError> {
        Self::decode_part(text, text.as_str())
    }

    /// Decodes a part of `body` without a copy.
    #[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> out->Ok_0.is_read(part@)))]
    fn decode_part(body: &ByteString, part: &str) -> Result<Self, SessionError> {
        let Some((kind, data)) = text::pop(part) else {
            return Err(SessionError::Protocol("empty Engine.IO packet"));
        };
        Ok(match kind {
            '0' => Self::Open(serde_json::from_str(data)?),
            '1' => Self::Close,
            '2' => Self::Ping(body.slice_ref(data)),
            '3' => Self::Pong(body.slice_ref(data)),
            '4' => Self::Message(body.slice_ref(data)),
            '5' => Self::Upgrade,
            '6' => Self::Noop,
            _ => return Err(SessionError::Protocol("unknown Engine.IO packet type")),
        })
    }

    /// Appends the text encoding, with binary as `b` and base64 like polling.
    #[cfg_attr(verus_only, verus_spec(
        requires self.is_sent(),
        ensures final(out)@ == old(out)@ + self.text(),
    ))]
    pub(crate) fn write(&self, out: &mut String) {
        let (kind, data) = match self {
            Self::Close => ('1', ""),
            Self::Ping(data) => ('2', data.as_str()),
            Self::Pong(data) => ('3', data.as_str()),
            Self::Message(data) => ('4', data.as_str()),
            Self::Upgrade => ('5', ""),
            Self::Binary(bytes) => {
                out.push('b');
                text::push_base64(out, bytes);
                proof! { assert(out@ =~= old(out)@ + self.text()); }
                return;
            }
            Self::Open(_) | Self::Noop => unreachable!("only servers send it"),
        };
        out.push(kind);
        out.push_str(data);
        proof! {
            reveal_strlit("");
            assert(out@ =~= old(out)@ + self.text());
        }
    }

    /// The type and length for logs, which never show application data.
    #[cfg_attr(verus_only, verus_verify)]
    pub(crate) fn describe(&self) -> (&'static str, usize) {
        match self {
            Self::Open(_) => ("open", 0),
            Self::Close => ("close", 0),
            Self::Ping(data) => ("ping", text::size(data.as_str())),
            Self::Pong(data) => ("pong", text::size(data.as_str())),
            Self::Message(data) => ("message", text::size(data.as_str())),
            Self::Binary(bytes) => ("binary", bytes.len()),
            Self::Upgrade => ("upgrade", 0),
            Self::Noop => ("noop", 0),
        }
    }
}

#[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> {
    let (packets, parts) = (out->Ok_0@, parts(ns_text(*body)));
    &&& packets.len() <= MAX_INCOMING
    &&& packets.len() == parts.len()
    &&& forall|i| 0 <= i < packets.len() ==> (#[trigger] packets[i]).is_read(parts[i])
}))]
fn decode_payload(body: &ByteString) -> Result<VecDeque<Packet>, SessionError> {
    let mut packets = VecDeque::new();
    let mut rest = Some(body.as_str());
    #[cfg_attr(verus_only, verus_spec(
        invariant
            packets@.len() <= MAX_INCOMING,
            packets@.len() <= parts(ns_text(*body)).len(),
            parts(ns_text(*body)).skip(packets@.len() as int) =~= match rest {
                Some(rest) => parts(rest@),
                None => Seq::empty(),
            },
            forall|i| 0 <= i < packets@.len() ==> (#[trigger] packets@[i]).is_read(parts(ns_text(*body))[i]),
        ensures rest is None,
        decreases match rest { Some(rest) => rest@.len() + 1, None => 0 },
    ))]
    while let Some(text) = rest {
        if packets.len() >= MAX_INCOMING {
            return Err(SessionError::Protocol("too many polling packets"));
        }
        proof_decl! { let ghost left = parts(ns_text(*body)).skip(packets@.len() as int); }
        let (part, more) = match text::cut(text, SEPARATOR) {
            Some((part, more)) => (part, Some(more)),
            None => (text, None),
        };
        let packet = match text::pop(part) {
            Some(('b', base64)) => match text::from_base64(base64) {
                Some(bytes) => Packet::Binary(bytes),
                None => {
                    let reason = "invalid base64 in a polling payload";
                    return Err(SessionError::Protocol(reason));
                }
            },
            _ => Packet::decode_part(body, part)?,
        };
        io::trace("received packet", &packet);
        packets.push_back(packet);
        rest = more;
        proof! {
            assert(left[0] == part@);
            assert(left.skip(1) =~= parts(ns_text(*body)).skip(packets@.len() as int));
        }
    }
    Ok(packets)
}

/// Decodes the body of a polling response.
#[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> holds(body, out->Ok_0@)))]
pub(crate) fn unpack(body: Bytes) -> Result<VecDeque<Packet>, SessionError> {
    let Ok(text) = ByteString::try_from(body) else {
        return Err(SessionError::Protocol("invalid UTF-8 in a polling payload"));
    };
    decode_payload(&text)
}

/// Takes packets from the front of `queue` into one POST body that fits
/// `max_payload` bytes, except a first packet that is larger on its own, as
/// engine.io-client batches.
#[cfg_attr(verus_only, verus_spec(out =>
    requires all_sent(old(queue)@),
    ensures ({
        let taken = old(queue)@.len() - final(queue)@.len();
        &&& 0 <= taken <= MAX_BATCH && (old(queue)@.len() > 0 ==> taken > 0)
        &&& final(queue)@ == old(queue)@.skip(taken)
        &&& out@ == batch(old(queue)@.take(taken))
        &&& taken > 1 ==> encode_utf8(out@).len() <= max_payload
        // It stops only at a limit.
        &&& taken < old(queue)@.len() && taken < MAX_BATCH
            ==> encode_utf8(batch(old(queue)@.take(taken + 1))).len() > max_payload
    }),
))]
pub(crate) fn encode_payload(queue: &mut VecDeque<Packet>, max_payload: u64) -> String {
    let mut body = String::new();
    let mut count = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            all_sent(old(queue)@),
            count <= MAX_BATCH,
            count <= old(queue)@.len(),
            queue@ == old(queue)@.skip(count as int),
            body@ == batch(old(queue)@.take(count as int)),
            count > 1 ==> encode_utf8(body@).len() <= max_payload,
        ensures
            old(queue)@.len() > 0 ==> count > 0,
            count < old(queue)@.len() && count < MAX_BATCH
                ==> encode_utf8(batch(old(queue)@.take(count + 1))).len() > max_payload,
        decreases MAX_BATCH - count,
    ))]
    while count < MAX_BATCH {
        let Some(packet) = queue.front() else {
            break;
        };
        let mut next = String::new();
        if count > 0 {
            next.push(SEPARATOR);
        }
        packet.write(&mut next);
        proof! {
            let taken = old(queue)@.take(count + 1);
            vstd::utf8::encode_utf8_concat(batch(old(queue)@.take(count as int)), next@);
            assert(taken.drop_last() =~= old(queue)@.take(count as int));
            assert(taken.last() == *packet);
            assert(body@ + next@ =~= batch(taken));
        }
        if count > 0
            && text::size(&body) as u128 + text::size(&next) as u128 > u128::from(max_payload)
        {
            break;
        }
        io::trace("sent packet", packet);
        body.push_str(&next);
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
    fn polling_limits_decoded_packets_independently_of_bytes() {
        let mut body = "6\x1e".repeat(MAX_INCOMING - 1);
        body.push('6');
        assert_eq!(
            decode_payload(&body.clone().into()).unwrap().len(),
            MAX_INCOMING
        );
        body.push_str("\x1e6");
        assert!(matches!(
            decode_payload(&body.into()),
            Err(SessionError::Protocol(_))
        ));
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
            assert!(Packet::Open(handshake.clone()).into_handshake().is_ok());
            assert_eq!(
                (handshake.ping_timeout, handshake.max_payload),
                (2, expected)
            );
        }
        for invalid in [
            "0",
            "0{",
            r#"0{"sid":"","upgrades":[],"pingInterval":1,"pingTimeout":2}"#,
            r#"0{"sid":"s","upgrades":[],"pingInterval":0,"pingTimeout":0}"#,
            r#"0{"sid":"s","upgrades":[],"pingInterval":1,"pingTimeout":2,"maxPayload":0}"#,
            r#"0{"sid":"s"}"#,
            r#"0{"sid":"s","upgrades":[],"pingInterval":"1","pingTimeout":2}"#,
        ] {
            assert!(
                Packet::decode(&ByteString::from_static(invalid))
                    .and_then(Packet::into_handshake)
                    .is_err()
            );
        }
    }
}
