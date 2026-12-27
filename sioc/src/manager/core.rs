//! Every decision of the manager, as state without I/O. `docs/spec.md` lists
//! the rules. Verus proves that each function here changes a name exactly as
//! `spec/client.rs` says.
//!
//! Each [`Name`] decides from its own fields alone, so namespaces only meet
//! in the order of submission, the held packet and the engine they share.

use std::collections::{BTreeMap, VecDeque};
#[cfg(not(verus_only))]
use std::marker::{Sized as HandleModel, Sized as WaiterModel};

use bytestring::ByteString;
#[cfg(verus_only)]
use {
    super::proof::*,
    crate::spec::client::{self as spec, Client},
    crate::spec::outside::*,
    crate::spec::protocol::socketio::{asked, ids_all_filtered, ids_all_written},
    crate::spec::wire,
    vstd::prelude::*,
    vstd::std_specs::btree::btree_map_wf,
};

use crate::error::{CloseReason, SocketError, TerminalError};
use crate::packet::{DynAck, ServerPacket};
use crate::parser::Decoded;

#[cfg(verus_only)]
verus! { broadcast use group_core; }

/// The manager's end of a `SocketSender` and `SocketReceiver` pair. The core
/// never looks inside, so tests can use plain values.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) trait Handle: HandleModel {
    /// The payload of each CONNECT, empty for none.
    #[cfg_attr(verus_only, verus_spec(auth => ensures auth == auth_of(*self)))]
    fn auth(&self) -> ByteString;
    /// Returns the packet if the receiver is full.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        reach(*final(self)) == reach(*old(self)),
        out is Ok ==> inbox(*final(self)) == inbox(*old(self)).push(packet),
        out is Err ==> out->Err_0 == packet && inbox(*final(self)) == inbox(*old(self)),
    ))]
    fn offer(&mut self, packet: ServerPacket) -> Result<(), ServerPacket>;
    /// Tells waiting replies which connection they can still reach. No
    /// connection has the number 0.
    #[cfg_attr(verus_only, verus_spec(requires connection != Some(0u64), ensures
        reach(*final(self)) == connection,
        inbox(*final(self)) == inbox(*old(self)),
    ))]
    fn connection(&mut self, connection: Option<u64>);
    #[cfg_attr(verus_only, verus_spec(ensures ended(self)))]
    fn end(self, reason: CloseReason);
}

/// Resolves one request.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) trait Waiter: WaiterModel {
    /// From now on the server may see the request, whatever happens next.
    #[cfg_attr(verus_only, verus_spec(ensures left(*final(self)), request(*final(self)) == request(*old(self))))]
    fn submitted(&mut self);
    #[cfg_attr(verus_only, verus_spec(requires left(self), ensures gave_up(self) || answer(self) == ack))]
    fn resolve(self, ack: DynAck);
    /// Whether nobody waits for the ack anymore.
    #[cfg_attr(verus_only, verus_spec(out => ensures out ==> gave_up(*self)))]
    fn abandoned(&self) -> bool;
}

/// `M` is an encoded packet that keeps its send slot until it is dropped.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Core<H, M, W> {
    /// The names in use. A name moves to the end when it submits, so the
    /// others get their turn first.
    pub(crate) names: Vec<Name<H, M, W>>,
    /// A packet for a full receiver, which holds back every later one.
    pub(crate) held: Option<(ByteString, ServerPacket)>,
    /// Numbers sockets, requests and receipts, and never repeats.
    pub(crate) next_id: u64,
    pub(crate) engine: Engine,
    /// A `Client` can still connect to another namespace.
    pub(crate) client: bool,
    /// The driver ended, so nothing opens anymore.
    pub(crate) shut_down: bool,
}

/// What one namespace has with the application and with the server.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Name<H, M, W> {
    pub(crate) ns: ByteString,
    pub(crate) socket: Option<Socket<H, M, W>>,
    pub(crate) wire: Wire<M, W>,
}

#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Socket<H, M, W> {
    pub(crate) id: u64,
    pub(crate) handle: H,
    /// Accepted packets that the engine does not have yet.
    pub(crate) unsent: VecDeque<(M, Kind<W>)>,
}

#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Kind<W> {
    Event,
    Request(u64, W),
    /// Belongs to the current connection, unlike events.
    Reply,
}

/// What the server was told about the name in this session. `Connecting` and
/// `Connected` belong to the socket. The later states belong to a socket that
/// left, and its successor waits until they return to `Idle`.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Wire<M, W> {
    Idle,
    /// CONNECT is out and the server has not answered.
    Connecting,
    Connected {
        connection: u64,
        acks: BTreeMap<u64, W>,
        /// How many waiters make the next look for abandoned ones due.
        crowd: usize,
    },
    /// The socket left while `Connecting`. A confirmation needs DISCONNECT.
    Abandoned,
    /// The rest of what the socket sent, and then DISCONNECT.
    Flushing(VecDeque<M>),
    /// DISCONNECT is out and the engine will report this receipt.
    Disconnecting(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Engine {
    Idle,
    /// An attempt is running, or the delay before it.
    Opening,
    Open,
}

/// What the driver does before it waits again.
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Step {
    /// Opens an engine with a fresh retry budget.
    Open,
    /// Drops the attempt or the delay.
    Cancel,
    Close,
    /// Ends after the engines that are still closing.
    Finish,
    Wait,
}

#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Write<M> {
    /// The namespace and its auth payload, empty for none.
    Connect(ByteString, ByteString),
    Message(M),
    Disconnect(ByteString, u64),
}

#[cfg_attr(verus_only, verus_verify)]
impl<H: Handle, M, W: Waiter> Name<H, M, W> {
    #[cfg_attr(verus_only, verus_spec(ready => ensures ready == self@.ready()))]
    pub(crate) fn ready(&self) -> bool {
        match (&self.wire, &self.socket) {
            (Wire::Idle, socket) => socket.is_some(),
            (Wire::Connected { .. }, Some(socket)) => !socket.unsent.is_empty(),
            (Wire::Flushing(_), _) => true,
            _ => false,
        }
    }

    #[cfg_attr(verus_only, verus_spec(over => ensures over == self@.is_over()))]
    fn is_over(&self) -> bool {
        self.socket.is_none() && matches!(self.wire, Wire::Idle)
    }

    #[cfg_attr(verus_only, verus_spec(needed => ensures needed == self@.needs_engine()))]
    fn needs_engine(&self) -> bool {
        self.socket.is_some() || matches!(self.wire, Wire::Flushing(_))
    }

    /// The application ends the socket. What it sent on a confirmed connection
    /// still goes out.
    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures final(self).step(*old(self), old(self)@.leave())))]
    fn leave(&mut self) {
        proof! { lemma_valid(old(self)@); }
        let Some(socket) = self.socket.take() else {
            return;
        };
        self.wire = match std::mem::replace(&mut self.wire, Wire::Idle) {
            Wire::Connecting => Wire::Abandoned,
            Wire::Connected { .. } => Wire::Flushing(flush(socket.unsent)),
            wire => wire,
        };
        socket.handle.end(CloseReason::Local);
    }

    /// The server ended the connection, after which it accepts only CONNECT.
    #[cfg_attr(verus_only, verus_spec(ensures final(self).step(*old(self), old(self)@.end())))]
    fn end(&mut self, reason: CloseReason) {
        self.wire = Wire::Idle;
        if let Some(socket) = self.socket.take() {
            socket.handle.end(reason);
        }
    }

    /// The session ended. Events that never left go out on the next one.
    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures final(self).step(*old(self), old(self)@.lose())))]
    fn lose(&mut self) {
        proof! {
            lemma_valid(old(self)@);
            ids_all_filtered(old(self)@.unsent, spec::stays(), old(self).acks().dom(), Set::empty());
        }
        self.wire = Wire::Idle;
        if let Some(socket) = &mut self.socket {
            drop_replies(&mut socket.unsent);
            socket.handle.connection(None);
        }
    }

    #[cfg_attr(verus_only, verus_spec(out => requires old(self).wf(), old(self)@.ready(),
        ensures ({
            let (after, message) = old(self)@.write(*final(next_id));
            &&& final(self).step(*old(self), after)
            &&& final(self).waits(*old(self))
            &&& out is Some && out->0.shows(message, *old(self))
            &&& *final(next_id) >= *old(next_id)
        })))]
    fn write(&mut self, next_id: &mut u64) -> Option<Write<M>> {
        proof! { lemma_valid(old(self)@); }
        match (&mut self.wire, &mut self.socket) {
            (wire @ Wire::Idle, Some(socket)) => {
                *wire = Wire::Connecting;
                Some(Write::Connect(self.ns.clone(), socket.handle.auth()))
            }
            (Wire::Connected { acks, crowd, .. }, Some(socket)) => {
                let (message, kind) = socket.unsent.pop_front()?;
                proof_decl! { let ghost before = acks@; }
                if let Kind::Request(id, waiter) = kind {
                    // SIO-B5: the id is new, so no waiter gets replaced.
                    proof! { assert(asked(old(self)@.unsent[0]) == Some(id) && !before.dom().contains(id)); }
                    register(acks, crowd, id, waiter);
                    proof! {
                        assert forall|other: u64| #[trigger] acks@.dom().contains(other) implies before.dom().insert(id).contains(other) by {
                            if other != id {
                                assert(acks@.remove(id).dom().contains(other));
                            }
                        }
                    }
                }
                proof! { ids_all_written(old(self)@.unsent, before.dom(), acks@.dom()); }
                Some(Write::Message(message))
            }
            (Wire::Flushing(messages), _) => {
                if let Some(message) = messages.pop_front() {
                    return Some(Write::Message(message));
                }
                let receipt = fresh(next_id);
                self.wire = Wire::Disconnecting(receipt);
                Some(Write::Disconnect(self.ns.clone(), receipt))
            }
            _ => None,
        }
    }
}
#[cfg_attr(verus_only, verus_verify)]
impl<H: Handle, M, W: Waiter> Name<H, M, W> {
    /// Returns a packet for the receiver. Anything out of place is ignored,
    /// because it can cross what this client sent.
    #[cfg_attr(verus_only, verus_spec(out => requires old(self).wf(), connection > 0,
        ensures
            final(self).step(*old(self), old(self)@.receive(kind_of(packet), connection)),
            final(self).acks() == match packet {
                Decoded::Ack(id, _) => old(self).acks().remove(id),
                _ if final(self)@.wire is Connected => old(self).acks(),
                _ => Map::empty(),
            },
            old(self).resolves(packet),
            out is Some <==> old(self)@.passes(kind_of(packet)),
            out is Some ==> shown(packet, final(self)@.wire->Connected_0, out->0),
    ))]
    fn receive(&mut self, packet: Decoded, connection: u64) -> Option<ServerPacket> {
        proof! { lemma_valid(old(self)@); }
        match (packet, &mut self.wire) {
            (Decoded::Connect(connect), wire @ Wire::Connecting) => {
                if let Some(socket) = &mut self.socket {
                    socket.handle.connection(Some(connection));
                }
                *wire = Wire::Connected {
                    connection,
                    acks: BTreeMap::new(),
                    crowd: CROWD,
                };
                Some(ServerPacket::Connect(connect))
            }
            (Decoded::Connect(_), wire @ Wire::Abandoned) => {
                *wire = Wire::Flushing(VecDeque::new());
                None
            }
            (Decoded::ConnectError(error), Wire::Connecting | Wire::Connected { .. }) => {
                self.end(CloseReason::Refused(error));
                None
            }
            (Decoded::ConnectError(_), wire @ Wire::Abandoned)
            | (Decoded::Disconnect, wire @ Wire::Flushing(_)) => {
                *wire = Wire::Idle;
                None
            }
            // Before confirmation, DISCONNECT belongs to an earlier socket.
            (Decoded::Disconnect, Wire::Connected { .. }) => {
                self.end(CloseReason::Server);
                None
            }
            (Decoded::Event(mut event), Wire::Connected { connection, .. }) => {
                if let Some(id) = &mut event.id {
                    id.received_on(*connection);
                }
                Some(ServerPacket::Event(event))
            }
            (Decoded::Ack(id, ack), Wire::Connected { acks, .. }) => {
                if let Some(waiter) = acks.remove(&id) {
                    waiter.resolve(ack);
                }
                None
            }
            _ => {
                super::io::ignored();
                None
            }
        }
    }
}

/// Takes the messages of a socket that leaves. The server may see its
/// requests from now on.
#[cfg_attr(verus_only, verus_spec(out => ensures out@ == view(unsent@).map_values(|item: (M, spec::Kind)| item.0)))]
fn flush<M, W: Waiter>(mut unsent: VecDeque<(M, Kind<W>)>) -> VecDeque<M> {
    let mut messages = VecDeque::new();
    proof_decl! { let ghost all = unsent@; }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            messages@.len() + unsent@.len() == all.len(),
            unsent@ == all.skip(messages@.len() as int),
            forall|i| 0 <= i < messages@.len() ==> messages@[i] == all[i].0,
        ensures unsent@.len() == 0,
        decreases unsent@.len(),
    ))]
    while let Some((message, kind)) = unsent.pop_front() {
        if let Kind::Request(_, mut waiter) = kind {
            waiter.submitted();
        }
        messages.push_back(message);
    }
    proof! { assert(messages@ =~= view(all).map_values(|item: (M, spec::Kind)| item.0)); }
    messages
}

/// Replies end with their connection, and events stay.
#[cfg_attr(verus_only, verus_spec(ensures view(final(unsent)@) == view(old(unsent)@).filter(spec::stays())))]
fn drop_replies<M, W>(unsent: &mut VecDeque<(M, Kind<W>)>) {
    let mut kept = VecDeque::new();
    proof_decl! { let ghost all = unsent@; }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            unsent@.len() <= all.len(),
            unsent@ == all.skip(all.len() - unsent@.len()),
            view(kept@) == view(all.take(all.len() - unsent@.len())).filter(spec::stays()),
        ensures unsent@.len() == 0,
        decreases unsent@.len(),
    ))]
    while let Some(item) = unsent.pop_front() {
        proof! { lemma_filter_next(all, all.len() - unsent@.len() - 1); }
        if !matches!(item.1, Kind::Reply) {
            kept.push_back(item);
        }
    }
    proof! { assert(all.take(all.len() as int) =~= all); }
    *unsent = kept;
}

/// Lets `waiter` wait for the ack with `id`, unless nobody asks for it
/// anymore.
#[cfg_attr(verus_only, verus_spec(
    requires all_left(*old(acks)),
    ensures all_left(*final(acks)), registered(old(acks)@, id, waiter, final(acks)@),
))]
fn register<W: Waiter>(acks: &mut BTreeMap<u64, W>, crowd: &mut usize, id: u64, mut waiter: W) {
    if waiter.abandoned() {
        return;
    }
    waiter.submitted();
    // Scanning on every request makes a burst quadratic.
    if acks.len() >= *crowd {
        prune(acks);
        *crowd = CROWD.max(acks.len().saturating_mul(2));
    }
    acks.insert(id, waiter);
}

/// Forgets the waiters that gave up.
#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(ensures pruned(old(acks)@, final(acks)@), btree_map_wf(final(acks))))]
fn prune<W: Waiter>(acks: &mut BTreeMap<u64, W>) {
    acks.retain(|_, waiter| !waiter.abandoned());
}

/// The fewest waiters worth a look for abandoned ones.
#[cfg_attr(verus_only, verus_verify)]
const CROWD: usize = 32;

/// Nobody counts to 2^64, so the numbers never run out.
#[cfg_attr(verus_only, verus_spec(id => ensures id == *final(next_id), id > *old(next_id)))]
fn fresh(next_id: &mut u64) -> u64 {
    let Some(id) = next_id.checked_add(1) else {
        std::process::abort();
    };
    *next_id = id;
    id
}

#[cfg_attr(verus_only, verus_verify)]
impl<H: Handle, M, W: Waiter> Core<H, M, W> {
    #[cfg_attr(verus_only, verus_spec(core => ensures core.wf(), core.client, !core.shut_down, forall|ns| core.at(ns) == Client::<M>::new()))]
    pub(crate) fn new() -> Self {
        Self {
            names: Vec::new(),
            held: None,
            next_id: 0,
            engine: Engine::Idle,
            client: true,
            shut_down: false,
        }
    }

    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Some ==> is_at(self.names@, ns@, out->0 as int),
        out is None ==> forall|i| !is_at(self.names@, ns@, i),
    ))]
    fn find(&self, ns: &str) -> Option<usize> {
        let mut at = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant at <= self.names@.len(), forall|i| 0 <= i < at ==> !is_at(self.names@, ns@, i),
            decreases self.names@.len() - at,
        ))]
        while at < self.names.len() {
            if self.names[at].ns.as_str() == ns {
                return Some(at);
            }
            at += 1;
        }
        None
    }

    /// Finds a name that still belongs to the socket `id`.
    #[cfg_attr(verus_only, verus_spec(out => requires self.wf(), ensures
        out is Some ==> is_at(self.names@, ns@, out->0 as int),
        out is Some <==> self.at(ns@).socket == Some(id),
    ))]
    fn owned(&self, ns: &str, id: u64) -> Option<usize> {
        let at = self.find(ns)?;
        match &self.names[at].socket {
            Some(socket) if socket.id == id => Some(at),
            _ => None,
        }
    }

    /// Drops a packet held for a socket that ended, and forgets a name once
    /// nothing is left of it.
    #[cfg_attr(verus_only, verus_spec(forgotten => requires old(self).changed(at as int), ensures
        final(self).wf(),
        final(self).same_but_names(*old(self)),
        final(self).held == old(self).held_after(at as int),
        forgotten == old(self).names@[at as int]@.is_over(),
        final(self).names@ == if forgotten { old(self).names@.remove(at as int) } else { old(self).names@ },
        in_order(final(self).names@, old(self).names@),
        forall|ns| final(self).at(ns) == old(self).at(ns),
        forall|ns| final(self).arrivals(ns) == old(self).arrivals(ns),
    ))]
    fn tidy(&mut self, at: usize) -> bool {
        let name = &self.names[at];
        match (&name.socket, &self.held) {
            (None, Some((ns, _))) if ns.as_str() == name.ns.as_str() => self.held = None,
            _ => {}
        }
        let over = self.names[at].is_over();
        if over {
            self.names.remove(at);
        }
        proof! { tidied(*self, *old(self), at as int); }
        over
    }

    /// Returns the id of the new socket.
    #[cfg_attr(verus_only, verus_spec(out =>
        requires
            old(self).wf(),
            wire::is_namespace(ns_text(ns)),
            reach(handle) is None,
            inbox(handle).len() == 0,
        ensures
            final(self).wf(),
            final(self).same_but(*old(self), ns_text(ns)),
            final(self).held == old(self).held,
            out is Ok <==> !old(self).shut_down && old(self).at(ns_text(ns)).socket is None,
            out is Ok ==> old(self).next_id < out->Ok_0 <= final(self).next_id,
            final(self).at(ns_text(ns)) == if out is Ok { old(self).at(ns_text(ns)).connect(out->Ok_0) } else { old(self).at(ns_text(ns)) },
    ))]
    pub(crate) fn connect(&mut self, ns: ByteString, handle: H) -> Result<u64, SocketError> {
        if self.shut_down {
            return Err(SocketError::Closed);
        }
        let at = match self.find(ns.as_str()) {
            Some(at) if self.names[at].socket.is_some() => {
                return Err(SocketError::NamespaceConflict { ns });
            }
            Some(at) => at,
            None => {
                let wire = Wire::Idle;
                let socket = None;
                self.names.push(Name { ns, socket, wire });
                proof! { pushed(self.names@, old(self).names@, self.names@.last()); }
                self.names.len() - 1
            }
        };
        proof_decl! { let ghost before = *self; }
        proof! { assert(before.changed(at as int)) by { if holds(old(self).names@, self.held) && self.held is Some {
            let ns = ns_text((self.held->0).0);
            let i = choose|i| #[trigger] is_at(old(self).names@, ns, i) && old(self).names@[i].socket is Some;
            assert(is_at(self.names@, ns, i));
        } } }
        let id = fresh(&mut self.next_id);
        let unsent = VecDeque::new();
        self.names[at].socket = Some(Socket { id, handle, unsent });
        proof! {
            assert(self.names@[at as int]@.unsent =~= Seq::empty());
            changed_one(*self, before, at as int);
        }
        Ok(id)
    }

    /// Accepts an event. `encode` gets the ack id of a request, assigned now
    /// like `Socket.emit` does.
    #[cfg_attr(verus_only, verus_spec(out => requires
            old(self).wf(),
            forall|id| call_requires(encode, (id,)),
            waiter is Some ==> !left(waiter->0),
        ensures
            final(self).wf(),
            final(self).same_but(*old(self), ns@),
            final(self).held == old(self).held,
            out is Ok <==> old(self).at(ns@).socket == Some(socket),
            out is Err ==> final(self).at(ns@) == old(self).at(ns@),
            out is Ok ==> exists|id: Option<u64>, message: M| {
                &&& #[trigger] call_ensures(encode, (id,), message)
                &&& id is Some <==> waiter is Some
                &&& id is Some ==> id->0 > old(self).next_id
                &&& final(self).at(ns@) == old(self).at(ns@).accept(message, asks(id))
            },
    ))]
    pub(crate) fn emit(
        &mut self,
        ns: &str,
        socket: u64,
        waiter: Option<W>,
        encode: impl FnOnce(Option<u64>) -> M,
    ) -> Result<(), SocketError> {
        let at = self.owned(ns, socket).ok_or(SocketError::Closed)?;
        let accepted = match waiter {
            Some(waiter) => {
                let id = fresh(&mut self.next_id);
                (encode(Some(id)), Kind::Request(id, waiter))
            }
            None => (encode(None), Kind::Event),
        };
        if let Some(socket) = &mut self.names[at].socket {
            socket.unsent.push_back(accepted);
        }
        proof! { changed_one(*self, *old(self), at as int); }
        Ok(())
    }

    /// Accepts a reply to an event of the current connection.
    #[cfg_attr(verus_only, verus_spec(out => requires old(self).wf(), ensures
        final(self).wf(),
        final(self).same_but(*old(self), ns@),
        final(self).held == old(self).held,
        out is Ok <==> old(self).at(ns@).socket == Some(socket) && old(self).at(ns@).wire == spec::Wire::<M>::Connected(to),
        final(self).at(ns@) == if out is Ok { old(self).at(ns@).accept(message, spec::Kind::Reply) } else { old(self).at(ns@) },
    ))]
    pub(crate) fn reply(
        &mut self,
        ns: &str,
        socket: u64,
        to: u64,
        message: M,
    ) -> Result<(), SocketError> {
        let at = self.owned(ns, socket).ok_or(SocketError::Closed)?;
        if !matches!(self.names[at].wire, Wire::Connected { connection, .. } if connection == to) {
            return Err(SocketError::Closed);
        }
        if let Some(socket) = &mut self.names[at].socket {
            socket.unsent.push_back((message, Kind::Reply));
        }
        proof! { changed_one(*self, *old(self), at as int); }
        Ok(())
    }

    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures
        final(self).wf(),
        final(self).same_but(*old(self), ns@),
        old(self).held is None ==> final(self).held is None,
        final(self).at(ns@) == if old(self).at(ns@).socket == Some(socket) { old(self).at(ns@).leave() } else { old(self).at(ns@) },
    ))]
    pub(crate) fn disconnect(&mut self, ns: &str, socket: u64) {
        if let Some(at) = self.owned(ns, socket) {
            self.names[at].leave();
            proof! { lemma_valid(old(self).names@[at as int]@); changed_one(*self, *old(self), at as int); }
            self.tidy(at);
        }
    }

    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures
        final(self).wf(), *final(self) == (Self { client: false, ..*old(self) }),
    ))]
    pub(crate) fn drop_client(&mut self) {
        self.client = false;
    }

    /// Ends every namespace at once.
    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).wf(),
        final(self).names@.len() == 0,
        forall|ns| final(self).at(ns) == Client::<M>::new(),
        *final(self) == (Self { names: final(self).names, held: None, engine: Engine::Idle, ..*old(self) }),
        all_ended(old(self).names@, 0),
    ))]
    fn end_all(&mut self, reason: &CloseReason) {
        self.engine = Engine::Idle;
        self.held = None;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                *self == (Self { names: self.names, held: None, engine: Engine::Idle, ..*old(self) }),
                self.names@ == old(self).names@.take(self.names@.len() as int),
                self.names@.len() <= old(self).names@.len(),
                all_ended(old(self).names@, self.names@.len() as int),
            ensures self.names@.len() == 0,
            decreases self.names@.len(),
        ))]
        while let Some(mut name) = self.names.pop() {
            name.end(reason.clone());
        }
    }

    /// The driver stops, so no handle may wait for it.
    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).wf(), final(self).ended(*old(self)), all_ended(old(self).names@, 0),
    ))]
    pub(crate) fn shut_down(&mut self) {
        self.shut_down = true;
        self.end_all(&CloseReason::Local);
    }

    /// Decides whether an engine is due. The driver asks before each wait.
    #[cfg_attr(verus_only, verus_spec(step => requires old(self).wf(), ensures
        final(self).wf(),
        final(self).stepped(*old(self), step),
    ))]
    pub(crate) fn step(&mut self) -> Step {
        let wanted = self.wanted();
        match self.engine {
            Engine::Idle if wanted => {
                self.engine = Engine::Opening;
                Step::Open
            }
            Engine::Idle if !self.client => Step::Finish,
            Engine::Opening if !wanted => {
                self.engine = Engine::Idle;
                Step::Cancel
            }
            Engine::Open if !wanted => {
                self.lost();
                self.engine = Engine::Idle;
                Step::Close
            }
            _ => Step::Wait,
        }
    }

    #[cfg_attr(verus_only, verus_spec(wanted => ensures wanted == self.needs_engine()))]
    fn wanted(&self) -> bool {
        self.names.iter().any(Name::needs_engine)
    }

    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures
        final(self).wf(), *final(self) == (Self { engine: Engine::Open, ..*old(self) }),
    ))]
    pub(crate) fn opened(&mut self) {
        self.engine = Engine::Open;
    }

    /// The session or the attempt failed. Without another attempt, every
    /// namespace ends. A held packet comes first, so there is none.
    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), old(self).held is None, ensures
        final(self).wf(),
        final(self).held is None,
        final(self).next_id >= old(self).next_id,
        final(self).engine == if retry { Engine::Opening } else { Engine::Idle },
        in_order(final(self).names@, old(self).names@),
        forall|ns| final(self).at(ns) == if retry { old(self).at(ns).lose() } else { Client::<M>::new() },
        !retry ==> final(self).names@.len() == 0 && all_ended(old(self).names@, 0),
    ))]
    pub(crate) fn failed(&mut self, error: TerminalError, retry: bool) {
        if retry {
            self.lost();
            self.engine = Engine::Opening;
        } else {
            self.end_all(&CloseReason::Connection(error));
        }
    }

    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures
        final(self).wf(),
        final(self).names@.len() == 0 || old(self).needs_engine(),
        at_rest(final(self).names@),
        old(self).held is None ==> final(self).held is None,
        final(self).same_but_names(*old(self)),
        in_order(final(self).names@, old(self).names@),
        forall|ns| final(self).at(ns) == old(self).at(ns).lose(),
    ))]
    fn lost(&mut self) {
        let mut at = 0;
        proof! { lemma_valid(Client::<M>::new()); }
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), self.sweeps(*old(self), at as int, |name: Client<M>| name.lose()),
            decreases self.names@.len() - at,
        ))]
        while at < self.names.len() {
            proof_decl! { let ghost (head, start) = (*self, at as int); }
            self.names[at].lose();
            proof_decl! { let ghost mid = *self; }
            proof! { changed_one(mid, head, at as int); }
            if !self.tidy(at) {
                at += 1;
            }
            proof! { swept(*self, mid, head, *old(self), start, |name: Client<M>| name.lose()); }
        }
        proof! { all_lost(*self, *old(self)); }
    }

    /// The first name with a message, if the engine is open.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Some ==> self.first_ready(out->0 as int),
        out is None ==> !self.has_ready(),
    ))]
    fn next_ready(&self) -> Option<usize> {
        match self.engine {
            Engine::Open => self.names.iter().position(Name::ready),
            _ => None,
        }
    }

    #[cfg_attr(verus_only, verus_spec(ready => ensures ready == self.has_ready()))]
    pub(crate) fn has_message(&self) -> bool {
        self.next_ready().is_some()
    }

    /// Takes the next message from the names in turn.
    #[cfg_attr(verus_only, verus_spec(out => requires old(self).wf(), ensures
        final(self).wf(),
        final(self).held == old(self).held,
        final(self).same_but_names(*old(self)),
        out is Some <==> old(self).has_ready(),
        out is None ==> final(self).names == old(self).names,
        out is Some ==> exists|at| #[trigger] old(self).first_ready(at) && final(self).took_turn(*old(self), at, out->0),
    ))]
    pub(crate) fn next_message(&mut self) -> Option<Write<M>> {
        let at = self.next_ready()?;
        let name = self.names.remove(at);
        self.names.push(name);
        let last = self.names.len() - 1;
        proof_decl! { let ghost before = *self; }
        proof! { rotated(before, *old(self), at as int); }
        let write = self.names[last].write(&mut self.next_id);
        proof! {
            changed_one(*self, before, last as int);
            assert(self.names@ =~= old(self).names@.remove(at as int).push(self.names@.last()));
        }
        write
    }

    /// R1 lets the client treat each DISCONNECT through `receipt` as complete.
    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures
        final(self).wf(),
        final(self).held == old(self).held,
        final(self).same_but_names(*old(self)),
        in_order(final(self).names@, old(self).names@),
        forall|ns| final(self).at(ns) == old(self).at(ns).processed(receipt),
    ))]
    pub(crate) fn processed(&mut self, receipt: u64) {
        let mut at = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), self.sweeps(*old(self), at as int, |name: Client<M>| name.processed(receipt)),
            decreases self.names@.len() - at,
        ))]
        while at < self.names.len() {
            proof_decl! { let ghost (head, start) = (*self, at as int); }
            let name = &mut self.names[at];
            if matches!(name.wire, Wire::Disconnecting(id) if id <= receipt) {
                name.wire = Wire::Idle;
            }
            proof_decl! { let ghost mid = *self; }
            proof! { changed_one(mid, head, at as int); }
            if !self.tidy(at) {
                at += 1;
            }
            proof! { swept(*self, mid, head, *old(self), start, |name: Client<M>| name.processed(receipt)); }
        }
    }

    /// Routes a packet from the server. The caller waits while one is held.
    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), old(self).held is None, connection > 0, ensures
        final(self).wf(),
        final(self).same_but(*old(self), ns@),
        final(self).at(ns@) == old(self).at(ns@).receive(kind_of(packet), connection),
        old(self).resolves(ns@, packet),
        old(self).at(ns@).passes(kind_of(packet)) ==> exists|shows: ServerPacket| {
            &&& #[trigger] shown(packet, final(self).at(ns@).wire->Connected_0, shows)
            &&& final(self).arrivals(ns@) == old(self).arrivals(ns@).push(shows)
        },
    ))]
    pub(crate) fn receive(&mut self, ns: &str, packet: Decoded, connection: u64) {
        let Some(at) = self.find(ns) else {
            super::io::ignored();
            return;
        };
        match self.names[at].receive(packet, connection) {
            Some(packet) => {
                proof! { changed_one(*self, *old(self), at as int); }
                self.deliver(at, packet);
            }
            None => {
                proof! { changed_one(*self, *old(self), at as int); }
                self.tidy(at);
            }
        }
    }

    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), old(self).held is None, at < old(self).names@.len(), ensures
        final(self).wf(),
        final(self).same_but_names(*old(self)),
        in_order(final(self).names@, old(self).names@),
        forall|ns| final(self).at(ns) == old(self).at(ns),
        forall|ns| final(self).arrivals(ns) == if ns == ns_text(old(self).names@[at as int].ns) && old(self).at(ns).socket is Some {
            old(self).arrivals(ns).push(packet)
        } else {
            old(self).arrivals(ns)
        },
    ))]
    fn deliver(&mut self, at: usize, packet: ServerPacket) {
        let name = &mut self.names[at];
        let refused = match &mut name.socket {
            Some(socket) => socket.handle.offer(packet).err(),
            None => None,
        };
        if let Some(packet) = refused {
            self.held = Some((name.ns.clone(), packet));
        }
        proof! { delivered(*self, *old(self), at as int); }
    }

    /// The handle whose receiver has no room for the held packet.
    #[cfg_attr(verus_only, verus_spec(out => requires self.wf(), ensures out is Some <==> self.held is Some))]
    pub(crate) fn held(&self) -> Option<&H> {
        let (ns, _) = self.held.as_ref()?;
        let at = self.find(ns.as_str())?;
        Some(&self.names[at].socket.as_ref()?.handle)
    }

    /// Offers the held packet again.
    #[cfg_attr(verus_only, verus_spec(requires old(self).wf(), ensures
        final(self).wf(),
        final(self).same_but_names(*old(self)),
        in_order(final(self).names@, old(self).names@),
        forall|ns| final(self).at(ns) == old(self).at(ns),
        forall|ns| final(self).arrivals(ns) == old(self).arrivals(ns),
    ))]
    pub(crate) fn retry_held(&mut self) {
        let Some((ns, packet)) = self.held.take() else {
            return;
        };
        if let Some(at) = self.find(ns.as_str()) {
            self.deliver(at, packet);
        }
    }
}
