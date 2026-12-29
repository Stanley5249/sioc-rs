//! The decisions of a session. [`Session`] keeps what is on its way in either
//! direction and says what to wait for. It performs no I/O, so every step is a
//! plain function, and the loop of each transport only does what it says.

use std::collections::VecDeque;
use std::time::Duration;

use bytestring::ByteString;
use tokio::time::Instant;
#[cfg(verus_only)]
use {
    super::packet::{MAX_BATCH, all_sent, batch},
    crate::binary::MAX_ATTACHMENTS,
    crate::spec::engine::*,
    crate::spec::outside::nanos,
    vstd::prelude::*,
};

use super::io::{Answer, Ports};
use super::packet::{Handshake, Packet, encode_payload};
use super::{ClientMessage, ServerMessage, io};
use crate::error::SessionError;

/// The longest heartbeat window in milliseconds, 30 years. A server may
/// announce more than an `Instant` can hold.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) const MAX_WINDOW: u64 = 30 * 365 * 86_400_000;

/// What both transports carry between the manager and the server.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Session {
    window: Duration,
    /// When the session ends without another ping, like `_pingTimeoutTimer`.
    deadline: Instant,
    /// Read, and waiting for room at the manager. Nothing more is read until
    /// then.
    inbox: Option<ServerMessage>,
    /// Taken from the manager, and not yet with the transport.
    outbox: VecDeque<Packet>,
    /// Asked for by the message in the outbox.
    receipt: Option<u64>,
    /// The server needs one pong per window, so this keeps the first (P5).
    pong: Option<ByteString>,
    phase: Phase,
    #[cfg(verus_only)]
    log: Ghost<Log>,
}

#[cfg_attr(verus_only, verus_verify)]
enum Phase {
    Open,
    /// The manager is gone, and Close follows what it sent.
    HungUp,
    /// Close is the last packet.
    Closed,
}

/// What to wait for besides the server.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Wants {
    /// Room at the manager for the inbox.
    pub room: bool,
    /// The next message of the manager.
    pub take: bool,
    /// The transport can send, if it takes more now.
    pub send: bool,
    /// The end of the session, unless the client already said Close.
    pub until: Option<Instant>,
}

/// What came from the manager, or did not come from the server in time.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Signal {
    Room,
    Message(ClientMessage),
    HungUp,
    Timeout,
}

/// What goes to the server.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Out {
    Packet(Packet),
    /// A request for a receipt of everything before it.
    Receipt(u64),
}

#[cfg(verus_only)]
verus! {

impl Session {
    pub(crate) closed spec fn waits(self) -> Option<ServerMessage> {
        self.inbox
    }

    pub(crate) closed spec fn log(self) -> Log {
        self.log@
    }

    pub(crate) closed spec fn is_open(self) -> bool {
        self.phase is Open
    }

    /// Whether Close is the last thing it said or will say.
    pub(crate) closed spec fn closed(self) -> bool {
        self.phase is Closed
    }

    /// When it ends.
    pub(crate) closed spec fn ends(self) -> (Instant, Duration) {
        (self.deadline, self.window)
    }

    /// The pong that the server waits for (P5).
    pub(crate) closed spec fn owes(self) -> Option<ByteString> {
        self.pong
    }

    /// What was taken from the manager and is not with the transport.
    pub(crate) closed spec fn unsent(self) -> Seq<Out> {
        outs(self.outbox@) + asked(self.receipt)
    }

    /// How often [`Session::next`] has something, if nothing more comes.
    pub(crate) closed spec fn left(self) -> nat {
        self.unsent().len() + if self.pong is Some { 1nat } else { 0 } + if self.phase is HungUp { 1nat } else { 0 }
    }

    /// Everything that it had to say is said or on its way, in order (P4).
    pub(crate) closed spec fn wf(self) -> bool {
        &&& self.log().out + self.unsent() == wire(self.log().work)
        &&& all_sent(self.outbox@)
        &&& self.closed() ==> self.pong is None && self.receipt is None
    }

    /// At a transport wait, the last message can add a pong, header,
    /// attachments and receipt to a batch with one free slot.
    pub(crate) open spec fn bounded(self) -> bool {
        self.unsent().len() <= MAX_BATCH - 1 + MAX_ATTACHMENTS + 3
    }

    /// Whether a packet comes before the receipt.
    pub(crate) closed spec fn packs(self) -> bool {
        self.receipt is Some ==> self.outbox@.len() > 0
    }

    /// Whether the outbox takes more behind what it has.
    pub(crate) closed spec fn unreceipted(self) -> bool {
        self.receipt is None
    }

    /// What it has to say once a pong or Close joined.
    pub(crate) closed spec fn settled(self) -> Seq<Work> {
        let work = self.log().work;
        if self.receipt is Some {
            work
        } else if self.pong is Some {
            work.push(Work::Pong(self.pong->0))
        } else if self.outbox@.len() == 0 && self.phase is HungUp {
            work.push(Work::Close)
        } else {
            work
        }
    }

    pub(crate) open spec fn says(self) -> bool {
        self.unsent().len() > 0 || self.owes() is Some || !self.is_open() && !self.closed()
    }


    /// Reading goes on as if nothing had been sent.
    pub(crate) open spec fn reads_like(self, old: Self) -> bool {
        self.waits() == old.waits() && self.log().read == old.log().read && self.ends() == old.ends()
    }

    /// Sending goes on as if nothing had been read, but for a pong.
    pub(crate) open spec fn sends_like(self, old: Self) -> bool {
        &&& self.log().work == old.log().work && self.log().out == old.log().out
        &&& self.unsent() == old.unsent() && self.unreceipted() == old.unreceipted() && self.packs() == old.packs()
        &&& self.is_open() == old.is_open() && self.closed() == old.closed()
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl Session {
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out.wf(), out.is_open(), !out.closed(), out.packs(), out.waits() is None, out.owes() is None, out.unsent() =~= seq![],
        out.log() == (Log { read: seq![], work: seq![], out: seq![] }),
        // P5
        renewed(out.ends().0, out.ends().1),
        nanos(out.ends().1) == 1_000_000 * vstd::math::min(
            handshake.ping_interval + handshake.ping_timeout, MAX_WINDOW as int,
        ),
    ))]
    pub(crate) fn new(handshake: &Handshake) -> Self {
        let millis = handshake
            .ping_interval
            .saturating_add(handshake.ping_timeout);
        let window = Duration::from_millis(millis.min(MAX_WINDOW));
        Self {
            window,
            deadline: io::after(window),
            inbox: None,
            outbox: VecDeque::new(),
            receipt: None,
            pong: None,
            phase: Phase::Open,
            #[cfg(verus_only)]
            log: new_log(),
        }
    }

    #[cfg_attr(verus_only, verus_spec(out => ensures out == self.waits() is None))]
    pub(crate) fn is_read(&self) -> bool {
        self.inbox.is_none()
    }

    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), linked(*old(self), *old(ports)),
        ensures
            final(self).wf(), linked(*final(self), *final(ports)),
            reported(final(ports).receipts_tx) == reported(old(ports).receipts_tx),
            final(self).sends_like(*old(self)),
            final(self).log() == old(self).log() && final(self).ends() == old(self).ends(),
            final(self).owes() == old(self).owes(),
            old(self).waits() is None ==> final(self).waits() is None,
    ))]
    pub(crate) fn deliver(&mut self, ports: &mut Ports) {
        ports.deliver(&mut self.inbox);
    }

    /// Hands over what was read before the connection ended (A7), unless the
    /// manager hung up. The `rest` follows what the session has.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), linked(*old(self), *old(ports)),
        ensures old(self).is_open() ==> gone(final(ports).server_tx)
            || sent(final(ports).server_tx) == given(old(self).log().read + rest@),
    ))]
    pub(super) async fn finish(&mut self, rest: VecDeque<Packet>, ports: &mut Ports) {
        if !matches!(self.phase, Phase::Open) {
            return;
        }
        let mut unread = rest;
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), linked(*self, *ports), self.log@.read + unread@ =~= old(self).log@.read + rest@,
            decreases unread@.len(),
        ))]
        loop {
            if let Some(message) = self.inbox.take() {
                ports.finish(message).await;
            }
            proof! {
                assert(sent(ports.server_tx) + waiting(self.inbox) =~= sent(ports.server_tx));
                assert(unread@.len() == 0 ==> self.log@.read + unread@ =~= self.log@.read);
            }
            let Some(packet) = unread.pop_front() else {
                return;
            };
            // Even Close changes nothing now.
            let _ = self.on_packet(packet);
        }
    }

    #[cfg_attr(verus_only, verus_spec(out => ensures out == self.closed()))]
    pub(crate) fn is_closed(&self) -> bool {
        matches!(self.phase, Phase::Closed)
    }

    /// Handles one server packet, like `Socket._onPacket`. Packets out of place
    /// are ignored, like the JS client does.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires old(self).wf(), old(self).waits() is None,
        ensures
            final(self).wf(),
            out is Err <==> packet is Close || packet is Invalid,
            final(self).sends_like(*old(self)),
            final(self).log().read == old(self).log().read.push(packet),
            given(final(self).log().read) == given(old(self).log().read) + waiting(final(self).waits()),
            // P5: each ping gets a pong, and nothing else moves the deadline.
            packet is Ping ==> renewed(final(self).ends().0, final(self).ends().1)
                && (final(self).owes() is Some || final(self).closed()),
            final(self).ends().1 == old(self).ends().1,
            !(packet is Ping) ==> final(self).ends() == old(self).ends(),
            old(self).owes() is Some ==> final(self).owes() == old(self).owes(),
    ))]
    pub(crate) fn on_packet(&mut self, packet: Packet) -> Result<(), SessionError> {
        proof! {
            let read = old(self).log@.read;
            assert(read.push(packet).drop_last() =~= read);
            self.log@ = Log { read: read.push(packet), ..self.log@ };
            assert(given(read) + seq![] =~= given(read));
        }
        match packet {
            Packet::Message(text) => self.inbox = Some(ServerMessage::Text(text)),
            Packet::Binary(bytes) => self.inbox = Some(ServerMessage::Binary(bytes)),
            Packet::Ping(data) => {
                self.deadline = io::after(self.window);
                // Nothing follows Close.
                if self.pong.is_none() && !self.is_closed() {
                    self.pong = Some(data);
                }
            }
            Packet::Close => return Err(SessionError::PeerClosed),
            Packet::Invalid(_, error) => return Err(error),
            Packet::Noop => {}
            Packet::Open(_) | Packet::Pong(_) | Packet::Upgrade => io::ignored(&packet),
        }
        Ok(())
    }

    #[cfg_attr(verus_only, verus_spec(out =>
        requires
            old(self).wf(),
            signal is Message || signal is HungUp ==> old(self).is_open(),
            signal is Message ==> old(self).unreceipted(),
        ensures
            final(self).wf(),
            final(self).reads_like(*old(self)),
            final(self).log().out == old(self).log().out,
            // The session ends when no ping came in time.
            out is Err <==> signal is Timeout,
            messages(final(self).log().work) == messages(old(self).log().work) + match signal {
                Signal::Message(message) => seq![message],
                _ => seq![],
            },
            signal is HungUp ==> !final(self).is_open() && !final(self).closed(),
            !(signal is HungUp) ==> final(self).is_open() == old(self).is_open(),
            final(self).closed() == old(self).closed(),
            old(self).packs() ==> final(self).packs(),
            signal is Message ==> final(self).unsent().len() > 0,
            old(self).unsent().len() < MAX_BATCH ==> final(self).bounded(),
            !(signal is Message) ==> final(self).unsent() == old(self).unsent() && final(self).owes() == old(self).owes(),
    ))]
    pub(crate) fn on_signal(&mut self, signal: Signal) -> Result<(), SessionError> {
        proof! { assert(messages(self.log@.work) + seq![] =~= messages(self.log@.work)); }
        match signal {
            Signal::Room => {}
            Signal::Message(message) => self.take(message),
            Signal::HungUp => self.phase = Phase::HungUp,
            Signal::Timeout => return Err(SessionError::HeartbeatTimeout),
        }
        Ok(())
    }

    /// Puts a message and its attachments behind each other (P4).
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), old(self).is_open(), old(self).unreceipted(),
        ensures
            final(self).wf(), final(self).is_open(), final(self).reads_like(*old(self)),
            final(self).log().out == old(self).log().out,
            final(self).log().work == old(self).settled().push(Work::Message(message)),
            messages(final(self).log().work) == messages(old(self).log().work).push(message),
            final(self).unsent().len() > 0, final(self).packs(),
            old(self).unsent().len() < MAX_BATCH ==> final(self).bounded(),
    ))]
    fn take(&mut self, message: ClientMessage) {
        proof! {
            use_type_invariant(&message);
            one_more(self.log@.work, Work::Pong(self.pong->0));
            one_more(self.log@.work, Work::Close);
            assert(messages(self.log@.work) + seq![] =~= messages(self.log@.work));
        }
        self.settle();
        proof_decl! {
            let ghost before = self.outbox@;
            let ghost work = self.log@.work;
            let ghost whole = message;
        }
        self.outbox
            .push_back(Packet::Message(ByteString::from(message.text)));
        proof_decl! { let ghost start = self.outbox@; }
        #[cfg_attr(verus_only, verus_spec(attachments => invariant
            self.outbox@ =~= start + attachments.seq().take(attachments.index()).map_values(
                |bytes: bytes::Bytes| Packet::Binary(bytes),
            ),
            self.log@ == old(self).log@ || self.log@.work == work && self.log@.out == old(self).log@.out && self.log@.read == old(self).log@.read,
        ))]
        for bytes in message.attachments {
            self.outbox.push_back(Packet::Binary(bytes));
        }
        self.receipt = message.receipt;
        proof! {
            one_more(work, Work::Message(whole));
            self.log@ = Log { work: work.push(Work::Message(whole)), ..self.log@ };
            assert(self.outbox@ =~= before + packets(Work::Message(whole)));
            assert(outs(self.outbox@) =~= outs(before) + outs(packets(Work::Message(whole))));
            assert(self.log@.out + self.unsent() =~= wire(self.log@.work));
        }
    }

    /// The session goes on over WebSocket.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(), old(self).unsent().len() == 0, !old(self).closed(),
        ensures
            final(self).wf(), final(self).reads_like(*old(self)), !final(self).closed(),
            final(self).is_open() == old(self).is_open(),
            final(self).log().out == old(self).log().out,
            messages(final(self).log().work) == messages(old(self).log().work),
            final(self).unsent().len() == 1,
            // Nothing is left behind.
            old(self).log().out == wire(old(self).log().work),
    ))]
    pub(crate) fn upgrade(&mut self) {
        self.outbox.push_back(Packet::Upgrade);
        proof! {
            assert(old(self).log@.out + old(self).unsent() =~= old(self).log@.out);
            one_more(self.log@.work, Work::Upgrade);
            self.log@ = Log { work: self.log@.work.push(Work::Upgrade), ..self.log@ };
            assert(self.unsent() =~= seq![Out::Packet(Packet::Upgrade)]);
            assert(self.log@.out + self.unsent() =~= wire(self.log@.work));
            assert(messages(self.log@.work) =~= messages(old(self).log@.work));
        }
    }

    /// Queues what goes between two messages, a pong first and Close last.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).reads_like(*old(self)),
            final(self).log() == (Log { work: old(self).settled(), ..old(self).log() }),
            messages(final(self).log().work) == messages(old(self).log().work),
            final(self).receipt == old(self).receipt,
            final(self).is_open() == old(self).is_open(),
            old(self).receipt is None ==> final(self).pong is None,
            old(self).says() ==> final(self).unsent().len() > 0,
            final(self).left() == old(self).left(),
            final(self).unsent().len() <= old(self).unsent().len() + 1,
            old(self).unsent().len() == 0 && old(self).owes() is Some
                ==> final(self).outbox@ =~= seq![Packet::Pong(old(self).owes()->0)],
            old(self).unsent().len() > 0 ==> final(self).outbox@.len() >= old(self).outbox@.len() && final(self).phase == old(self).phase,
            old(self).closed() ==> *final(self) == *old(self),
            final(self).closed() ==> old(self).closed() || final(self).outbox@ =~= seq![Packet::Close],
    ))]
    fn settle(&mut self) {
        proof! {
            one_more(self.log@.work, Work::Pong(self.pong->0));
            one_more(self.log@.work, Work::Close);
            assert(messages(self.log@.work) + seq![] =~= messages(self.log@.work));
        }
        if self.receipt.is_some() {
            return;
        }
        if let Some(pong) = self.pong.take() {
            proof! { self.log@ = Log { work: self.log@.work.push(Work::Pong(pong)), ..self.log@ }; }
            self.outbox.push_back(Packet::Pong(pong));
        } else if self.outbox.is_empty() && matches!(self.phase, Phase::HungUp) {
            self.phase = Phase::Closed;
            proof! { self.log@ = Log { work: self.log@.work.push(Work::Close), ..self.log@ }; }
            self.outbox.push_back(Packet::Close);
        }
        proof! {
            if self.outbox@.len() > old(self).outbox@.len() {
                let next = self.outbox@.last();
                assert(self.outbox@ =~= old(self).outbox@.push(next));
                assert(self.log@.out + self.unsent() =~= old(self).log@.out + old(self).unsent() + outs(seq![next]));
            }
        }
    }

    /// Whether the transport has all that was taken from the manager.
    #[cfg_attr(verus_only, verus_spec(out => ensures out == (self.unsent().len() == 0)))]
    pub(crate) fn is_sent(&self) -> bool {
        self.outbox.is_empty() && self.receipt.is_none()
    }

    /// Whether something waits for the transport.
    #[cfg_attr(verus_only, verus_spec(out => ensures out == self.says()))]
    pub(crate) fn has_out(&self) -> bool {
        !self.is_sent() || self.pong.is_some() || matches!(self.phase, Phase::HungUp)
    }

    /// Whether another message may join `max` packets in the outbox.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        // Few packets wait here, and the rest in the bounded queue (A9).
        out ==> self.is_open() && self.unreceipted() && self.unsent().len() < max,
        self.is_open() && self.unsent().len() == 0 && max > 0 ==> out,
    ))]
    pub(crate) fn has_room(&self, max: usize) -> bool {
        matches!(self.phase, Phase::Open) && self.receipt.is_none() && self.outbox.len() < max
    }

    /// Takes the next thing to send. A pong goes behind what was already taken
    /// from the manager, and before everything else.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).reads_like(*old(self)),
            final(self).unsent().len() <= old(self).unsent().len(),
            out is Some <==> old(self).says(),
            out is Some ==> is_said(out->0) && final(self).left() < old(self).left(),
            final(self).log().out == old(self).log().out + match out { Some(out) => seq![out], None => seq![] },
            messages(final(self).log().work) == messages(old(self).log().work),
            final(self).is_open() == old(self).is_open(),
            // A pong passes what is still with the manager.
            old(self).unsent().len() == 0 && old(self).owes() is Some ==> out == Some(Out::Packet(Packet::Pong(old(self).owes()->0))),
            // Nothing follows Close.
            final(self).closed() && !old(self).closed() ==> out == Some(Out::Packet(Packet::Close)) && !final(self).says(),
    ))]
    pub(crate) fn next(&mut self) -> Option<Out> {
        self.settle();
        let out = match self.outbox.pop_front() {
            Some(packet) => Out::Packet(packet),
            None => Out::Receipt(self.receipt.take()?),
        };
        proof! {
            let next = self.log@.out.push(out);
            assert(next + self.unsent() =~= wire(self.log@.work));
            self.log@ = Log { out: next, ..self.log@ };
        }
        Some(out)
    }

    /// The body of the next POST.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires old(self).wf(), old(self).says(), old(self).unsent().len() > 0 ==> old(self).packs(),
        ensures
            final(self).wf(), final(self).reads_like(*old(self)),
            final(self).unsent().len() <= old(self).unsent().len(),
            exists|packets: Seq<Packet>| #![trigger outs(packets)] {
                &&& packets.len() > 0 && out@ == batch(packets)
                &&& final(self).log().out == old(self).log().out + outs(packets)
            },
            messages(final(self).log().work) == messages(old(self).log().work),
            final(self).is_open() == old(self).is_open(),
            final(self).closed() ==> old(self).closed() || final(self).unsent().len() == 0,
            old(self).unreceipted() ==> final(self).owes() is None,
    ))]
    pub(crate) fn body(&mut self, max_payload: u64) -> String {
        self.settle();
        proof_decl! { let ghost all = self.outbox@; }
        let body = encode_payload(&mut self.outbox, max_payload);
        proof! {
            let taken = all.take(all.len() - self.outbox@.len());
            assert(taken + self.outbox@ =~= all);
            assert(outs(all) =~= outs(taken) + outs(self.outbox@));
            let next = self.log@.out + outs(taken);
            assert(next + self.unsent() =~= self.log@.out + (outs(all) + asked(self.receipt)));
            self.log@ = Log { out: next, ..self.log@ };
        }
        body
    }

    /// The receipt that the server gave by taking the last of the outbox, or an
    /// error if the answer does not show that it did.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).reads_like(*old(self)),
            out is Ok ==> answer.takes(),
            out is Err ==> *final(self) == *old(self),
            out is Ok ==> final(self).packs(),
            final(self).unsent().len() <= old(self).unsent().len(),
            out matches Ok(Some(_)) ==> final(self).unsent().len() == 0,
            out matches Ok(receipt) ==> final(self).log() == (Log { out: old(self).log().out + asked(receipt), ..old(self).log() }),
            final(self).is_open() == old(self).is_open() && final(self).closed() == old(self).closed(),
            old(self).unsent().len() == 0 ==> final(self).unsent().len() == 0,
    ))]
    pub(crate) fn posted(&mut self, answer: Answer) -> Result<Option<u64>, SessionError> {
        answer.accept()?;
        let receipt = match self.outbox.is_empty() {
            true => self.receipt.take(),
            false => None,
        };
        proof! {
            let next = self.log@.out + asked(receipt);
            assert(next + self.unsent() =~= wire(self.log@.work));
            self.log@ = Log { out: next, ..self.log@ };
        }
        Ok(receipt)
    }

    /// Waits for room, for the ping deadline, and as the caller allows.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out.room == self.waits() is Some, out.take == take, out.send == send,
        // No wait lasts longer than the deadline, unless Close is out.
        out.until == if self.closed() { None } else { Some(self.ends().0) },
    ))]
    pub(crate) fn wants(&self, take: bool, send: bool) -> Wants {
        Wants {
            room: self.inbox.is_some(),
            take,
            send,
            until: match self.phase {
                Phase::Closed => None,
                _ => Some(self.deadline),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{handshake, message};
    use super::*;

    /// What the session sends until it has nothing left.
    fn sent(session: &mut Session) -> Vec<String> {
        let mut sent = Vec::new();
        while session.has_out() {
            let mut text = String::new();
            match session.next().unwrap() {
                Out::Packet(packet) => packet.write(&mut text),
                Out::Receipt(receipt) => text = format!("receipt {receipt}"),
            }
            sent.push(text);
        }
        sent
    }

    #[test]
    fn a_huge_heartbeat_window_does_not_overflow() {
        let session = Session::new(&handshake(u64::MAX, u64::MAX));
        assert_eq!(session.window, Duration::from_millis(MAX_WINDOW));
    }

    #[test]
    fn a_pong_never_parts_a_message_and_nothing_follows_close() {
        let mut session = Session::new(&handshake(1, 1));
        let mut last = message("x", vec!["a".into()]);
        last.receipt = Some(7);
        session.on_signal(Signal::Message(last)).unwrap();
        for data in ["first", "second"] {
            session.on_packet(Packet::Ping(data.into())).unwrap();
        }
        session.on_signal(Signal::HungUp).unwrap();
        let all = ["4x", "bYQ==", "receipt 7", "3first", "1"];
        assert_eq!(sent(&mut session), all);

        session.on_packet(Packet::Ping("late".into())).unwrap();
        assert_eq!(sent(&mut session), [""; 0]);
    }
}
