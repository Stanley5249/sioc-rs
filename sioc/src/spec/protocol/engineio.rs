//! The Engine.IO rules for one session. The client owes the rules on its
//! requests (EIO-C3, EIO-C4, EIO-C5 and EIO-C9), and the contracts of `Http`
//! demand them, so every call that the engine makes keeps them. The packets
//! round-trip through their text and a polling body (EIO-F1 and EIO-F2).
//!
//! What the server owes on this layer, the client checks instead of assuming:
//! the handshake must be Open (EIO-S1), a POST must be answered `ok` (EIO-S2)
//! and the probe must be answered with its Pong (EIO-S4), or the session
//! fails. The only assumption left is EIO-T1, that a transport keeps the order
//! of each direction, which the contracts of the transports state.

use vstd::prelude::*;

use crate::engine::packet::{Packet, SEPARATOR, batch, parts};
use crate::spec::outside::{base64, ns_text};
use crate::spec::wire::{cut_at, cut_none};

verus! {

/// What the client has asked the server of a polling session.
pub(crate) struct Requests {
    pub(crate) getting: bool,
    pub(crate) posting: bool,
    /// How many WebSockets the session opened on the side.
    pub(crate) probes: nat,
    /// The probe was answered, so polling pauses for the upgrade.
    pub(crate) probed: bool,
}

pub(crate) enum Request {
    Get,
    Post,
    Probe,
}

pub(crate) enum Answer {
    Got,
    Posted,
    /// The WebSocket answered the probe, or failed.
    Probed(bool),
}

impl Requests {
    pub(crate) open spec fn new() -> Self {
        Requests { getting: false, posting: false, probes: 0, probed: false }
    }

    /// EIO-C4 and EIO-C9: one GET at a time, and none once the probe answered.
    pub(crate) open spec fn may_get(self) -> bool {
        !self.getting && !self.probed
    }

    /// EIO-C3: one POST at a time.
    pub(crate) open spec fn may_post(self) -> bool {
        !self.posting
    }

    /// EIO-C5: one WebSocket for the session.
    pub(crate) open spec fn may_probe(self) -> bool {
        self.probes == 0
    }

    /// EIO-C9 and EIO-C10: the WebSocket takes over once the probe answered
    /// and no request is left.
    pub(crate) open spec fn may_upgrade(self) -> bool {
        self.probed && !self.getting && !self.posting
    }

    pub(crate) open spec fn may(self, request: Request) -> bool {
        match request {
            Request::Get => self.may_get(),
            Request::Post => self.may_post(),
            Request::Probe => self.may_probe(),
        }
    }

    pub(crate) open spec fn sent(self, request: Request) -> Self {
        match request {
            Request::Get => Requests { getting: true, ..self },
            Request::Post => Requests { posting: true, ..self },
            Request::Probe => Requests { probes: self.probes + 1, ..self },
        }
    }

    pub(crate) open spec fn heard(self, answer: Answer) -> Self {
        match answer {
            Answer::Got => Requests { getting: false, ..self },
            Answer::Posted => Requests { posting: false, ..self },
            Answer::Probed(ok) => Requests { probed: self.probed || ok, ..self },
        }
    }
}

/// The rules leave a session room: a GET, a POST and the probe can all be on
/// their way, and once they are answered, the upgrade can go ahead.
pub(crate) proof fn rules_allow_polling()
    ensures
        Requests::new().may(Request::Get),
        Requests::new().sent(Request::Get).may(Request::Post),
        Requests::new().sent(Request::Get).sent(Request::Post).may(Request::Probe),
        ({
            let asked = Requests::new().sent(Request::Get).sent(Request::Post).sent(Request::Probe);
            let answered = asked.heard(Answer::Probed(true)).heard(Answer::Got).heard(Answer::Posted);
            &&& !asked.may(Request::Probe) && !asked.may(Request::Get) && !asked.may(Request::Post)
            &&& answered.may_upgrade() && !answered.may(Request::Get) && answered.may(Request::Post)
        }),
{
}

/// The server's side. The client checks each, so none is a premise.
/// EIO-S1: the first packet of a session.
pub(crate) open spec fn server_opens(first: Packet) -> bool {
    first matches Packet::Open(h) && {
        &&& ns_text(h.sid).len() > 0
        &&& h.ping_interval > 0 || h.ping_timeout > 0
        &&& h.max_payload != Some(0u64)
    }
}

/// EIO-S2: the answer to a successful POST. python-engineio writes it in
/// capitals, which `docs/profiles/python-socketio.md` records.
pub(crate) open spec fn server_answers_post(body: Seq<char>) -> bool {
    body == seq!['o', 'k']
}

/// Python also uses uppercase OK.
pub(crate) open spec fn accepted_post(body: Seq<char>) -> bool {
    server_answers_post(body) || body == seq!['O', 'K']
}

/// EIO-S4: the answer to the probe.
pub(crate) open spec fn server_answers_probe(packet: Packet) -> bool {
    packet matches Packet::Pong(data) && ns_text(data) == seq!['p', 'r', 'o', 'b', 'e']
}

/// EIO-F1: the modeled packet reads back. Open models its type, not its handshake JSON.
pub(crate) proof fn packet_round_trip(packet: Packet)
    ensures
        packet.is_read(packet.text()),
{
    match packet {
        Packet::Ping(data) | Packet::Pong(data) | Packet::Message(data) => {
            assert(packet.text().drop_first() =~= ns_text(data));
        },
        Packet::Binary(bytes) => {
            assert(packet.text().drop_first() =~= base64(bytes));
        },
        _ => {},
    }
}

/// The text of each packet, in order.
pub(crate) open spec fn texts(packets: Seq<Packet>) -> Seq<Seq<char>> {
    packets.map_values(|packet: Packet| packet.text())
}

proof fn batch_front(packets: Seq<Packet>)
    requires
        packets.len() >= 2,
    ensures
        batch(packets) == packets[0].text().push(SEPARATOR) + batch(packets.drop_first()),
    decreases packets.len(),
{
    let (init, rest) = (packets.drop_last(), packets.drop_first());
    if packets.len() == 2 {
        assert(batch(init) == packets[0].text());
        assert(batch(rest) == packets[1].text());
    } else {
        batch_front(init);
        assert(init.drop_first() =~= rest.drop_last());
        assert(rest.last() == packets.last());
        assert(batch(rest) == batch(rest.drop_last()).push(SEPARATOR) + rest.last().text());
        assert(batch(packets) =~= packets[0].text().push(SEPARATOR) + batch(rest));
    }
}

/// EIO-F2: a polling body splits back into the packets of its batch, as long
/// as no packet holds the separator.
pub(crate) proof fn batch_round_trip(packets: Seq<Packet>)
    requires
        packets.len() > 0,
        forall|i| 0 <= i < packets.len() ==> !(#[trigger] packets[i]).text().contains(SEPARATOR),
    ensures
        parts(batch(packets)) == texts(packets),
    decreases packets.len(),
{
    if packets.len() == 1 {
        let text = packets[0].text();
        cut_none(text, SEPARATOR);
        assert(batch(packets) == text);
        assert(parts(text) == seq![text]);
        assert(texts(packets) =~= seq![text]);
    } else {
        let rest = packets.drop_first();
        assert forall|i| 0 <= i < rest.len() implies !(#[trigger] rest[i]).text().contains(SEPARATOR) by {
            assert(rest[i] == packets[i + 1]);
        }
        batch_round_trip(rest);
        batch_front(packets);
        let first = packets[0].text();
        cut_at(first, batch(rest), SEPARATOR);
        assert(batch(rest).len() < batch(packets).len());
        assert(parts(batch(packets)) == seq![first] + parts(batch(rest)));
        assert(texts(packets) =~= seq![first] + texts(rest));
    }
}

} // verus!
