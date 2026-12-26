//! Socket.IO packet framing, like socket.io-parser's `Encoder` and `Decoder`.
//!
//! A packet is `<type>[<attachments>-][<ns>,][<id>][<json>]`, where the
//! namespace is omitted for `/`. Binary packets are followed by their
//! attachments as separate messages. The decoder checks that events and
//! acks are arrays, and leaves their elements to the typed conversion.

use std::borrow::Cow;

use bytestring::ByteString;
use serde::de::IgnoredAny;
use serde_json::Value;
#[cfg(verus_only)]
use {
    crate::spec::outside::ns_text,
    crate::spec::wire::{self, Frame},
    vstd::prelude::*,
};

use crate::binary::MAX_ATTACHMENTS;
use crate::engine::{ClientMessage, ServerMessage};
use crate::error::{SessionError, SocketError};
use crate::packet::{Connect, ConnectError, DynAck, DynAckId, DynEvent};
use crate::text;

#[cfg_attr(verus_only, verus_verify)]
pub(crate) const CONNECT: char = '0';
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const DISCONNECT: char = '1';
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const EVENT: char = '2';
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const ACK: char = '3';

/// Encodes a packet. `attachments > 0` turns an event or ack into its binary
/// type.
#[cfg_attr(verus_only, verus_spec(out => ensures out@ == (Frame {
    kind,
    attachments: attachments as nat,
    ns: ns@,
    id,
    data: data@,
}).text()))]
pub(crate) fn encode(
    kind: char,
    ns: &str,
    attachments: usize,
    id: Option<u64>,
    data: &str,
) -> String {
    let mut text = String::with_capacity(ns.len().saturating_add(data.len()).saturating_add(24));
    if attachments > 0 {
        // EVENT and ACK become BINARY_EVENT and BINARY_ACK.
        text.push(if kind == EVENT { '5' } else { '6' });
        text::push_number(&mut text, attachments as u64);
        text.push('-');
    } else {
        text.push(kind);
    }
    if ns != "/" {
        text.push_str(ns);
        text.push(',');
    }
    if let Some(id) = id {
        text::push_number(&mut text, id);
    }
    text.push_str(data);
    proof! {
        reveal_strlit("/");
        let attachments = attachments as nat;
        let frame = Frame { kind, attachments, ns: ns@, id, data: data@ };
        assert("/"@ =~= seq!['/']);
        assert(text@ =~= frame.text());
    }
    text
}

/// Whether the name reaches the server as it is. A comma ends it, and U+001E
/// separates polling packets.
#[cfg_attr(verus_only, verus_spec(out => ensures out == wire::is_namespace(ns@)))]
pub(crate) fn is_namespace(ns: &str) -> bool {
    proof! {
        wire::cut_none(ns@, ',');
        wire::cut_none(ns@, '\x1e');
    }
    matches!(text::pop(ns), Some(('/', _)))
        && text::cut(ns, ',').is_none()
        && text::cut(ns, '\x1e').is_none()
}

/// A packet from the server for one namespace.
#[derive(Debug, Clone)]
pub(crate) enum Decoded {
    Connect(Connect),
    ConnectError(ConnectError),
    Disconnect,
    Event(DynEvent),
    /// The server's answer to the event with this id.
    Ack(u64, DynAck),
}

/// Decodes messages into packets and reassembles binary packets, like
/// socket.io-parser's `Decoder` and its `BinaryReconstructor`.
#[derive(Debug)]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Decoder {
    pending: Option<Pending>,
}

#[derive(Debug)]
#[cfg_attr(verus_only, verus_verify)]
struct Pending {
    ns: ByteString,
    packet: Decoded,
    remaining: usize,
}

#[cfg(verus_only)]
verus! {

/// The attachments of a packet so far, or `None` if it takes none.
pub(crate) open spec fn attached(packet: Decoded) -> Option<Seq<bytes::Bytes>> {
    match packet {
        Decoded::Event(event) => Some(event.attachments@),
        Decoded::Ack(_, ack) => Some(ack.attachments@),
        _ => None,
    }
}

/// The same packet with one more attachment.
pub(crate) open spec fn grew(old: Decoded, new: Decoded, bytes: bytes::Bytes) -> bool {
    match (old, new) {
        (Decoded::Event(old), Decoded::Event(new)) => new == (DynEvent { attachments: new.attachments, ..old })
            && new.attachments@ == old.attachments@.push(bytes),
        (Decoded::Ack(id, old), Decoded::Ack(new_id, new)) => id == new_id
            && new == (DynAck { attachments: new.attachments, ..old })
            && new.attachments@ == old.attachments@.push(bytes),
        _ => false,
    }
}

impl Decoder {
    /// The packet that waits for attachments, and for how many.
    pub(crate) closed spec fn waits(self) -> Option<(ByteString, Decoded, nat)> {
        match self.pending {
            Some(pending) => Some((pending.ns, pending.packet, pending.remaining as nat)),
            None => None,
        }
    }

    pub(crate) closed spec fn wf(self) -> bool {
        self.pending is Some ==> {
            let pending = self.pending->0;
            attached(pending.packet) is Some && 0 < pending.remaining <= MAX_ATTACHMENTS
        }
    }
}

/// What a packet says, apart from its attachments and JSON, and that it is
/// what the protocol lets a server send.
spec fn reads(out: Pending, frame: Frame) -> bool {
    &&& ns_text(out.ns) == frame.ns
    &&& out.remaining == frame.attachments
    &&& match attached(out.packet) { Some(attachments) => attachments.len() == 0, None => out.remaining == 0 }
    &&& match out.packet {
        Decoded::Connect(_) => frame.kind == '0',
        Decoded::Disconnect => frame.kind == '1' && frame.id is None && frame.data.len() == 0,
        Decoded::Event(event) => frame.kind == '2' && ns_text(event.payload) == frame.data
            && frame.id == match event.id { Some(id) => Some(id.wire()), None => None }
            && wire::well_formed(frame.data, frame.attachments, true) && !wire::names_reserved(frame.data),
        Decoded::Ack(id, ack) => frame.kind == '3' && ns_text(ack.payload) == frame.data && frame.id == Some(id)
            && wire::well_formed(frame.data, frame.attachments, false),
        Decoded::ConnectError(_) => frame.kind == '4',
    }
}

}

#[cfg_attr(verus_only, verus_verify)]
impl Decoder {
    #[cfg_attr(verus_only, verus_spec(out => ensures out.wf(), out.waits() is None))]
    pub(crate) const fn new() -> Self {
        Self { pending: None }
    }

    /// Returns a packet once it is complete.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires old(self).wf(),
        ensures
            out is Ok ==> final(self).wf(),
            // P4: attachments directly follow their packet, and complete it.
            out is Ok ==> match (old(self).waits(), message) {
                (None, ServerMessage::Text(_)) => final(self).waits() is Some <==> out->Ok_0 is None,
                (Some((ns, packet, count)), ServerMessage::Binary(bytes)) => match out->Ok_0 {
                    Some((of, whole)) => count == 1 && final(self).waits() is None && of == ns
                        && grew(packet, whole, bytes),
                    None => count > 1 && final(self).waits() is Some && {
                        let (of, more, left) = final(self).waits()->0;
                        of == ns && left == count - 1 && grew(packet, more, bytes)
                    },
                },
                _ => false,
            },
            // Complete: only a packet out of the rules is refused.
            out is Err ==> match (old(self).waits(), message) {
                (None, ServerMessage::Text(text)) => !wire::accepts(ns_text(text), MAX_ATTACHMENTS as nat),
                (Some(_), ServerMessage::Binary(_)) => false,
                _ => true,
            },
    ))]
    pub(crate) fn add(
        &mut self,
        message: ServerMessage,
    ) -> Result<Option<(ByteString, Decoded)>, SessionError> {
        let pending = match (message, self.pending.take()) {
            (ServerMessage::Text(text), None) => decode(&text)?,
            (ServerMessage::Binary(bytes), Some(mut pending)) => {
                match &mut pending.packet {
                    Decoded::Event(event) => event.attachments.push(bytes),
                    Decoded::Ack(_, ack) => ack.attachments.push(bytes),
                    _ => unreachable!("only events and acks have attachments"),
                }
                pending.remaining -= 1;
                pending
            }
            (ServerMessage::Text(_), Some(_)) => {
                return Err(protocol("text while reassembling a binary packet"));
            }
            (ServerMessage::Binary(_), None) => {
                return Err(protocol("binary without a binary packet"));
            }
        };
        if pending.remaining == 0 {
            return Ok(Some((pending.ns, pending.packet)));
        }
        self.pending = Some(pending);
        Ok(None)
    }
}

/// Decodes one text packet and returns its attachment count, like
/// `Decoder.decodeString`.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok ==> out->Ok_0.remaining <= MAX_ATTACHMENTS,
    out is Ok ==> wire::parse(ns_text(*text)) is Some && reads(out->Ok_0, wire::parse(ns_text(*text))->0),
    // Complete: every packet that a server may send is read.
    out is Ok <==> wire::accepts(ns_text(*text), MAX_ATTACHMENTS as nat),
))]
fn decode(text: &ByteString) -> Result<Pending, SessionError> {
    let Some((kind, mut rest)) = text::pop(text.as_str()) else {
        return Err(protocol("empty packet"));
    };
    let mut attachments = 0;
    if matches!(kind, '5' | '6') {
        let Some((count, tail)) = text::cut(rest, '-') else {
            return Err(protocol("binary packet without an attachment count"));
        };
        let (digits, more) = text::digits(count);
        let count = text::number(digits).unwrap_or(0);
        if !more.is_empty() || count == 0 || count > MAX_ATTACHMENTS as u64 {
            return Err(protocol("invalid attachment count"));
        }
        attachments = count as usize;
        rest = tail;
    }

    proof! {
        reveal_strlit("/");
        reveal_strlit("");
        assert("/"@ =~= seq!['/']);
        assert(""@ =~= Seq::empty());
    }
    let mut ns = ByteString::from_static("/");
    if let Some(('/', _)) = text::pop(rest) {
        let (name, tail) = text::cut(rest, ',').unwrap_or((rest, ""));
        ns = text.slice_ref(name);
        rest = tail;
    }

    let (digits, data) = text::digits(rest);
    let id = text::number(digits);
    if id.is_none() && !digits.is_empty() {
        return Err(protocol("invalid packet id"));
    }
    let data = text.slice_ref(data);
    if matches!(kind, '2' | '3' | '5' | '6') {
        check_payload(data.as_str(), attachments, matches!(kind, '2' | '5'))?;
    }
    // socket.io-parser refuses a reserved name from either peer.
    if matches!(kind, '2' | '5') && names_reserved(data.as_str()) {
        return Err(protocol("reserved event name"));
    }

    let packet = match kind {
        '0' => Decoded::Connect(connect(data.as_str())?),
        '1' if data.as_str().is_empty() && id.is_none() => Decoded::Disconnect,
        '1' => return Err(protocol("unexpected data on DISCONNECT")),
        '2' | '5' => Decoded::Event(DynEvent {
            payload: data,
            id: id.map(DynAckId::new),
            attachments: Vec::new(),
        }),
        '3' | '6' => {
            let Some(id) = id else {
                return Err(protocol("ack without an id"));
            };
            let ack = DynAck {
                payload: data,
                attachments: Vec::new(),
            };
            Decoded::Ack(id, ack)
        }
        '4' => Decoded::ConnectError(refusal(data.as_str())?),
        _ => return Err(protocol("unknown Socket.IO packet type")),
    };
    Ok(Pending {
        ns,
        packet,
        remaining: attachments,
    })
}

/// An event or ack that no server answers by closing the connection (C4).
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Payload<'a> {
    json: &'a str,
    attachments: Vec<bytes::Bytes>,
    event: bool,
}

#[cfg(verus_only)]
verus! {

impl<'a> Payload<'a> {
    #[verifier::type_invariant]
    pub(crate) closed spec fn accepted(self) -> bool {
        &&& self.attachments@.len() <= MAX_ATTACHMENTS
        &&& wire::well_formed(self.json@, self.attachments@.len(), self.event)
        &&& self.event ==> !wire::names_reserved(self.json@)
        // JSON never starts like an id or a namespace (SIO-F2).
        &&& self.json@.len() > 0 ==> !wire::is_digit(self.json@[0]) && self.json@[0] != '/'
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl<'a> Payload<'a> {
    #[cfg_attr(verus_only, verus_verify)]
    pub(crate) fn new(
        json: &'a str,
        attachments: Vec<bytes::Bytes>,
        event: bool,
    ) -> Result<Self, SocketError> {
        let count = attachments.len();
        if count > MAX_ATTACHMENTS {
            return Err(SocketError::AttachmentCount { count });
        }
        if check_payload(json, count, event).is_err()
            || event && names_reserved(json)
            || starts_like_a_head(json)
        {
            return Err(SocketError::InvalidPayload);
        }
        Ok(Self {
            json,
            attachments,
            event,
        })
    }

    /// P4 and C4: the attachments travel with their packet, and the server
    /// accepts both. SIO-F2: in a namespace, the server reads back the frame.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out.receipt is None,
        out.attachments@.len() <= MAX_ATTACHMENTS,
        exists|frame: Frame| #![trigger frame.text()] {
            &&& out.text@ == frame.text()
            &&& frame.ns == ns@ && frame.id == id && frame.attachments == out.attachments@.len()
            &&& frame.kind == EVENT || frame.kind == ACK
            &&& wire::well_formed(frame.data, frame.attachments, frame.kind == EVENT)
            &&& frame.kind == EVENT ==> !wire::names_reserved(frame.data)
            &&& wire::is_namespace(ns@) ==> wire::parse(out.text@) == Some(frame)
        },
    ))]
    pub(crate) fn into_message(self, ns: &str, id: Option<u64>) -> ClientMessage {
        proof! { use_type_invariant(&self); }
        proof! {
            let frame = Frame {
                kind: if self.event { EVENT } else { ACK },
                attachments: self.attachments@.len() as nat,
                ns: ns@,
                id,
                data: self.json@,
            };
            if wire::is_namespace(ns@) {
                wire::round_trip(frame);
            }
        }
        let kind = if self.event { EVENT } else { ACK };
        ClientMessage {
            text: encode(kind, ns, self.attachments.len(), id, self.json),
            attachments: self.attachments,
            receipt: None,
        }
    }
}

#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures out is Ok <==> wire::is_connect(data@)))]
fn connect(data: &str) -> Result<Connect, serde_json::Error> {
    serde_json::from_str(data)
}

#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures out is Ok <==> wire::is_refusal(data@)))]
fn refusal(data: &str) -> Result<ConnectError, serde_json::Error> {
    serde_json::from_str(data)
}

#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures
    out == wire::names_reserved(json@),
))]
fn names_reserved(json: &str) -> bool {
    /// Allocates only for a name with escapes.
    #[derive(serde::Deserialize)]
    struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

    let mut values = serde_json::Deserializer::from_str(elements(json)).into_iter::<Name>();
    matches!(values.next(), Some(Ok(name)) if is_reserved(&name.0))
}

/// The names that Socket.IO keeps for itself.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const RESERVED: [&str; 6] = [
    "connect",
    "connect_error",
    "disconnect",
    "disconnecting",
    "newListener",
    "removeListener",
];

/// Whether the JavaScript server closes the connection over an event with this
/// name.
#[cfg_attr(verus_only, verus_spec(out => ensures out <==> exists|i| 0 <= i < 6 && #[trigger] RESERVED@[i]@ == name@))]
pub(crate) const fn is_reserved(name: &str) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant at <= 6, forall|i| 0 <= i < at ==> #[trigger] RESERVED@[i]@ != name@,
        decreases 6 - at,
    ))]
    while at < RESERVED.len() {
        if same(RESERVED[at].as_bytes(), name.as_bytes()) {
            proof! {
                vstd::utf8::encode_utf8_decode_utf8(RESERVED@[at as int]@);
                vstd::utf8::encode_utf8_decode_utf8(name@);
            }
            return true;
        }
        at += 1;
    }
    false
}

#[cfg_attr(verus_only, verus_spec(out => ensures out == (a@ == b@)))]
const fn same(a: &[u8], b: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant at <= a@.len(), at <= b@.len(), forall|i| 0 <= i < at ==> a@[i] == b@[i],
        decreases a@.len() - at,
    ))]
    while at < a.len() && at < b.len() {
        if a[at] != b[at] {
            return false;
        }
        at += 1;
    }
    proof! { assert(a@.len() == b@.len() ==> a@ =~= b@); }
    a.len() == b.len()
}

/// Checks what the protocol asks of an event or ack before either peer waits
/// for attachments. An ack is any array.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok <==> wire::well_formed(data@, attachments as nat, event),
))]
fn check_payload(data: &str, attachments: usize, event: bool) -> Result<(), SessionError> {
    if !is_array(data) {
        Err(protocol("expected a JSON array"))
    } else if event && !is_named(data) {
        Err(protocol("missing event name"))
    } else if attachments > 0 && !fits(data, attachments) {
        Err(protocol("invalid placeholder"))
    } else {
        Ok(())
    }
}

/// Whether the text starts like an id or a namespace, which JSON never does.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out == (json@.len() > 0 && (wire::is_digit(json@[0]) || json@[0] == '/')),
))]
fn starts_like_a_head(json: &str) -> bool {
    matches!(text::pop(json), Some(('0'..='9' | '/', _)))
}

#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures out == wire::is_array(data@)))]
fn is_array(data: &str) -> bool {
    serde_json::from_str::<Vec<IgnoredAny>>(data).is_ok()
}

/// The inside of an array, up to the end of the text.
#[cfg_attr(verus_only, verus_spec(out => ensures out@ == wire::elements(json@)))]
fn elements(json: &str) -> &str {
    proof! { reveal_strlit(""); }
    match text::pop(text::trim(json)) {
        Some(('[', rest)) => text::trim(rest),
        _ => "",
    }
}

/// Whether the array starts with a name, for which JavaScript also allows a
/// number.
#[cfg_attr(verus_only, verus_spec(out => ensures out == wire::is_named(data@)))]
fn is_named(data: &str) -> bool {
    matches!(text::pop(elements(data)), Some(('"' | '-' | '0'..='9', _)))
}

/// Checks every placeholder before any attachment is held, like the index
/// check of `reconstructPacket`, which JS runs only at the end.
#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures out == wire::fits(data@, count as nat)))]
fn fits(data: &str, count: usize) -> bool {
    serde_json::from_str(data).is_ok_and(|value| slots_fit(&value, count))
}

fn slots_fit(value: &Value, count: usize) -> bool {
    let fits = |value| slots_fit(value, count);
    match value {
        Value::Array(values) => values.iter().all(fits),
        Value::Object(map) if map.get("_placeholder") == Some(&Value::Bool(true)) => {
            let slot = map.get("num").and_then(Value::as_u64);
            slot.is_some_and(|slot| slot < count as u64)
        }
        Value::Object(map) => map.values().all(fits),
        _ => true,
    }
}

#[cfg_attr(verus_only, verus_verify)]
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

    fn text_of(text: String) -> ServerMessage {
        ServerMessage::Text(text.into())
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

    /// The Node server closes the whole connection over a reserved name (C4),
    /// and socket.io-parser refuses one from the server.
    #[test]
    fn an_event_must_not_have_a_reserved_name() {
        for (json, is_reserved) in [
            (r#"["connect"]"#, true),
            (r#"["disconnect","x"]"#, true),
            (r#" [ "\u0063onnect_error" ]"#, true),
            (r#"["newListener"]"#, true),
            (r#"["connected"]"#, false),
            (r#"["message","connect"]"#, false),
        ] {
            let new = |event| Payload::new(json, Vec::new(), event);
            assert_eq!(new(true).is_err(), is_reserved, "{json}");
            assert!(new(false).is_ok(), "an ack has no name: {json}");
            let received = |head| Decoder::new().add(text_of(format!("{head}{json}")));
            assert_eq!(received("2").is_err(), is_reserved, "{json}");
            assert!(received("31").is_ok(), "an ack has no name: {json}");
        }
    }

    /// Every request pays for each allocation here.
    #[test]
    fn a_request_allocates_only_its_text() {
        let info = allocation_counter::measure(|| {
            let payload = Payload::new(r#"["name",1]"#, Vec::new(), true).unwrap();
            assert!(!payload.into_message("/a", Some(u64::MAX)).text.is_empty());
        });
        assert_eq!(info.count_total, 1);
    }

    #[test]
    fn decodes_every_form_of_a_refusal() {
        for (packet, message, data) in [
            (r#"4{"message":"no","data":1}"#, "no", Some(1)),
            (r#"4{"data":1}"#, "", Some(1)),
            (r#"4"no""#, "no", None),
        ] {
            let Ok(Some((_, Decoded::ConnectError(error)))) = Decoder::new().add(text(packet))
            else {
                panic!("expected a connect error");
            };
            assert_eq!(error.message, message);
            assert_eq!(error.extra.get("data"), data.map(Into::into).as_ref());
        }
    }

    #[test]
    fn a_packet_has_at_most_the_allowed_attachments() {
        for (count, fits) in [(MAX_ATTACHMENTS, true), (MAX_ATTACHMENTS + 1, false)] {
            let packet = format!(r#"5{count}-["e"]"#);
            let received = Decoder::new().add(ServerMessage::Text(packet.into()));
            assert_eq!(received.is_ok(), fits, "{count}");
            let sent = Payload::new(r#"["e"]"#, vec![Bytes::new(); count], true);
            assert_eq!(sent.is_ok(), fits, "{count}");
        }
    }

    #[test]
    fn rejects_broken_packets() {
        for packet in [
            "🦀[]",
            "0not json",
            "0{}",
            r#"0{"sid":1}"#,
            "4[]",
            r#"4{"message":1}"#,
            "3[]",
            "1/a,{}",
            "2",
            "2{}",
            "2[]",
            "2[[1]]",
            "2[null]",
            r#"2["e""#,
            "30",
            "30{}",
            "51-[]",
            "51-[null]",
            "61-7{}",
            "61-7null",
            r#"51-["e",{"_placeholder":true,"num":1}]"#,
            r#"51-["e",{"_placeholder":true}]"#,
            r#"51-["e",{"a":1,"b":{"_placeholder":true,"num":1}}]"#,
        ] {
            assert!(Decoder::new().add(text(packet)).is_err(), "{packet:?}");
        }
        assert!(Decoder::new().add(binary(b"x")).is_err());
    }
}

#[cfg(test)]
mod differential;
