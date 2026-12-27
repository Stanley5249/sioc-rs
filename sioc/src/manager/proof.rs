//! How the core's state reads in the terms of `spec/client.rs`.

use std::collections::BTreeMap;

use bytestring::ByteString;
use vstd::prelude::*;
use vstd::std_specs::btree::btree_map_wf;

use super::core::{Core, Engine, Kind, Name, Step, Wire, Write};
use crate::packet::{DynAck, ServerPacket};
use crate::parser::Decoded;
use crate::spec::client::{self as spec, Client, In, Out, stays};
use crate::spec::outside::ns_text;
use crate::spec::protocol::socketio::{ids_below, ids_fresh};
use crate::spec::shared::before;
use crate::spec::wire;

verus! {

pub(crate) trait HandleModel: Sized {
    spec fn inbox(self) -> Seq<ServerPacket>;
    spec fn reach(self) -> Option<u64>;
    spec fn ended(self) -> bool;
    spec fn auth_of(self) -> ByteString;
}

pub(crate) trait WaiterModel: Sized {
    spec fn request(self) -> int;
    spec fn left(self) -> bool;
    spec fn gave_up(self) -> bool;
    spec fn answer(self) -> DynAck;
}

/// Every packet that the receiver of a handle ever took.
pub(crate) open spec fn inbox<H: HandleModel>(handle: H) -> Seq<ServerPacket> { handle.inbox() }

/// The connection that a handle's waiting replies can reach.
pub(crate) open spec fn reach<H: HandleModel>(handle: H) -> Option<u64> { handle.reach() }

/// A6: the application learns that the socket ended, and nobody waits for it.
pub(crate) open spec fn ended<H: HandleModel>(handle: H) -> bool { handle.ended() }

/// The payload of the CONNECT that a handle asks for.
pub(crate) open spec fn auth_of<H: HandleModel>(handle: H) -> ByteString { handle.auth_of() }

/// Which request a waiter belongs to.
pub(crate) open spec fn request<W: WaiterModel>(waiter: W) -> int { waiter.request() }

/// Whether the server may have seen the waiter's request.
pub(crate) open spec fn left<W: WaiterModel>(waiter: W) -> bool { waiter.left() }

pub(crate) open spec fn gave_up<W: WaiterModel>(waiter: W) -> bool { waiter.gave_up() }

/// The ack that a waiter got.
pub(crate) open spec fn answer<W: WaiterModel>(waiter: W) -> DynAck { waiter.answer() }

pub(crate) open spec fn asks(id: Option<u64>) -> spec::Kind {
    match id {
        Some(id) => spec::Kind::Request(id),
        None => spec::Kind::Event,
    }
}

pub(crate) open spec fn item<M, W>(item: (M, Kind<W>)) -> (M, spec::Kind) {
    (item.0, match item.1 {
        Kind::Event => spec::Kind::Event,
        Kind::Request(id, _) => spec::Kind::Request(id),
        Kind::Reply => spec::Kind::Reply,
    })
}

pub(crate) open spec fn view<M, W>(items: Seq<(M, Kind<W>)>) -> Seq<(M, spec::Kind)> {
    items.map_values(|i: (M, Kind<W>)| item(i))
}

pub(crate) open spec fn kind_of(packet: Decoded) -> In {
    match packet {
        Decoded::Connect(_) => In::Connect,
        Decoded::ConnectError(_) => In::Refuse,
        Decoded::Disconnect => In::Disconnect,
        Decoded::Event(_) => In::Event,
        Decoded::Ack(..) => In::Ack,
    }
}

/// What the application sees of a packet. A question remembers who asked (C2).
pub(crate) open spec fn shown(packet: Decoded, connection: u64, out: ServerPacket) -> bool {
    match (packet, out) {
        (Decoded::Connect(connect), ServerPacket::Connect(shown)) => shown == connect,
        (Decoded::Event(event), ServerPacket::Event(shown)) => {
            &&& shown.payload == event.payload && shown.attachments == event.attachments
            &&& event.id is Some <==> shown.id is Some
            &&& event.id is Some ==> shown.id->0.wire() == event.id->0.wire()
                && shown.id->0.asker() == connection
        },
        _ => false,
    }
}

/// The server may have seen every request that waits for an ack.
pub(crate) open spec fn all_left<W: WaiterModel>(acks: BTreeMap<u64, W>) -> bool {
    btree_map_wf(&acks) && forall|id| #[trigger] acks@.dom().contains(id) ==> left(acks@[id])
}

/// Only waiters that gave up are gone.
pub(crate) open spec fn pruned<W: WaiterModel>(old: Map<u64, W>, new: Map<u64, W>) -> bool {
    &&& new.dom().subset_of(old.dom())
    &&& forall|id| #[trigger] old.dom().contains(id) ==> if new.dom().contains(id) {
        new[id] == old[id]
    } else {
        gave_up(old[id])
    }
}

/// P3: an id keeps its own waiter.
pub(crate) open spec fn registered<W: WaiterModel>(old: Map<u64, W>, id: u64, waiter: W, new: Map<u64, W>) -> bool {
    &&& gave_up(waiter) || new.dom().contains(id) && request(new[id]) == request(waiter)
    &&& pruned(old.remove(id), new.remove(id))
}

impl<M> Write<M> {
    pub(crate) open spec fn shows<H: HandleModel, W: WaiterModel>(self, out: Out<M>, name: Name<H, M, W>) -> bool {
        match self {
            Write::Connect(ns, auth) => out is Connect && ns == name.ns && auth == auth_of(name.socket->0.handle),
            Write::Message(message) => out == Out::Message(message),
            Write::Disconnect(ns, receipt) => out == Out::<M>::Disconnect(receipt) && ns == name.ns,
        }
    }
}

impl<H: HandleModel, M, W: WaiterModel> View for Name<H, M, W> {
    type V = Client<M>;

    open(crate) spec fn view(&self) -> Client<M> {
        Client {
            socket: match self.socket {
                Some(socket) => Some(socket.id),
                None => None,
            },
            unsent: match self.socket {
                Some(socket) => view(socket.unsent@),
                None => Seq::empty(),
            },
            wire: match self.wire {
                Wire::Idle => spec::Wire::Idle,
                Wire::Connecting => spec::Wire::Connecting,
                Wire::Connected { connection, .. } => spec::Wire::Connected(connection),
                Wire::Abandoned => spec::Wire::Abandoned,
                Wire::Flushing(messages) => spec::Wire::Flushing(messages@),
                Wire::Disconnecting(receipt) => spec::Wire::Disconnecting(receipt),
            },
        }
    }
}

impl<H: HandleModel, M, W: WaiterModel> Name<H, M, W> {
    pub(crate) open spec fn acks(self) -> Map<u64, W> {
        match self.wire {
            Wire::Connected { acks, .. } => acks@,
            _ => Map::empty(),
        }
    }

    /// P3: an ack reaches the waiter with its id.
    pub(crate) open spec fn resolves(self, packet: Decoded) -> bool {
        match packet {
            Decoded::Ack(id, ack) if self.acks().dom().contains(id) => {
                gave_up(self.acks()[id]) || answer(self.acks()[id]) == ack
            },
            _ => true,
        }
    }

    /// P3 and A5: a request that went out left its waiter behind, unless that
    /// gave up. Nothing else that goes out touches the waiters.
    pub(crate) open spec fn waits(self, old: Self) -> bool {
        match (old.wire, old.socket) {
            (Wire::Connected { .. }, Some(socket)) => match socket.unsent@[0].1 {
                Kind::Request(id, waiter) => registered(old.acks(), id, waiter, self.acks()),
                _ => self.acks() == old.acks(),
            },
            _ => self.acks() == old.acks(),
        }
    }

    /// Holds between any two steps of the name.
    pub(crate) open spec fn wf(self) -> bool {
        &&& self@.valid()
        &&& wire::is_namespace(ns_text(self.ns))
        &&& match self.wire {
            Wire::Connected { acks, .. } => all_left(acks),
            _ => true,
        }
        &&& ids_fresh(self@.unsent, self.acks().dom())
        &&& self.socket is Some ==> reach(self.socket->0.handle) == match self@.wire {
            spec::Wire::Connected(connection) => Some(connection),
            _ => None,
        }
    }

    /// The name became `after`, and its receiver took nothing.
    pub(crate) open spec fn step(self, old: Self, after: Client<M>) -> bool {
        &&& self@ == after
        &&& self.ns == old.ns
        &&& old.wf() ==> self.wf()
        // No id of a request comes from a step of the name alone.
        &&& forall|n: u64| ids_below(old@.unsent, old.acks().dom(), n)
            ==> #[trigger] ids_below(self@.unsent, self.acks().dom(), n)
        &&& self.socket is Some ==> old.socket is Some
            && inbox(self.socket->0.handle) == inbox(old.socket->0.handle)
        &&& self.socket is None && old.socket is Some ==> ended(old.socket->0.handle)
    }
}

pub(crate) type Names<H, M, W> = Seq<Name<H, M, W>>;

/// No name asks with an id past the counter.
pub(crate) open spec fn ids_all_below<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, next_id: u64) -> bool {
    forall|i| 0 <= i < names.len() ==> {
        let name = #[trigger] names[i];
        ids_below(name@.unsent, name.acks().dom(), next_id)
    }
}

pub(crate) type Held = Option<(ByteString, ServerPacket)>;

/// A6: no socket from `start` on is left without an answer.
pub(crate) open spec fn all_ended<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, start: int) -> bool {
    forall|i| start <= i < names.len() && (#[trigger] names[i]).socket is Some ==> ended(names[i].socket->0.handle)
}

pub(crate) open spec fn is_at<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, ns: Seq<char>, at: int) -> bool {
    0 <= at < names.len() && ns_text(names[at].ns) == ns
}

pub(crate) open spec fn distinct<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>) -> bool {
    forall|i, j| 0 <= i < j < names.len() ==> ns_text(#[trigger] names[i].ns) != ns_text(#[trigger] names[j].ns)
}

/// The names in the order of their turns.
pub(crate) open spec fn order<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>) -> Seq<Seq<char>> {
    names.map_values(|name: Name<H, M, W>| ns_text(name.ns))
}

/// A1: no name got ahead of another one.
pub(crate) open spec fn in_order<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>) -> bool {
    forall|a, b| #[trigger] before(order(new), a, b) ==> before(order(old), a, b)
}

/// A1: no name got ahead of one that was there, so new ones start last.
pub(crate) open spec fn keeps_turns<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>) -> bool {
    forall|a, b| #[trigger] before(order(new), a, b) && order(old).contains(b) ==> before(order(old), a, b)
}

/// The state of a name, whether or not the core stores it.
pub(crate) closed spec fn state<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, ns: Seq<char>) -> Client<M> {
    if exists|at| is_at(names, ns, at) {
        names[choose|at| is_at(names, ns, at)]@
    } else {
        Client::new()
    }
}

/// Every packet that the receiver of a name took, and the one held for it.
pub(crate) closed spec fn arrived<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, held: Held, ns: Seq<char>) -> Seq<ServerPacket> {
    if exists|at| is_at(names, ns, at) {
        came(names[choose|at| is_at(names, ns, at)], held)
    } else {
        Seq::empty()
    }
}

pub(crate) open spec fn came<H: HandleModel, M, W: WaiterModel>(name: Name<H, M, W>, held: Held) -> Seq<ServerPacket> {
    match (name.socket, held) {
        (None, _) => Seq::empty(),
        (Some(socket), Some((ns, packet))) if ns_text(ns) == ns_text(name.ns) => inbox(socket.handle).push(packet),
        (Some(socket), _) => inbox(socket.handle),
    }
}

pub(crate) open spec fn at_rest<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>) -> bool {
    forall|i| 0 <= i < names.len() ==> (#[trigger] names[i])@.wire is Idle
}

/// The held packet belongs to a socket.
pub(crate) open spec fn holds<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, held: Held) -> bool {
    held is Some ==> exists|i| #[trigger] is_at(names, ns_text((held->0).0), i) && names[i].socket is Some
}

impl<H: HandleModel, M, W: WaiterModel> Core<H, M, W> {
    #[verifier::inline]
    pub(crate) open spec fn at(self, ns: Seq<char>) -> Client<M> {
        state(self.names@, ns)
    }

    #[verifier::inline]
    pub(crate) open spec fn arrivals(self, ns: Seq<char>) -> Seq<ServerPacket> {
        arrived(self.names@, self.held, ns)
    }

    /// Holds whenever the lock is free.
    pub(crate) open spec fn wf(self) -> bool {
        &&& distinct(self.names@)
        &&& forall|i| 0 <= i < self.names@.len() ==> {
            let name = #[trigger] self.names@[i];
            name.wf() && !name@.is_over()
        }
        &&& ids_all_below(self.names@, self.next_id)
        &&& self.engine is Open || at_rest(self.names@)
        &&& holds(self.names@, self.held)
        &&& self.shut_down ==> self.names@.len() == 0
    }

    pub(crate) open spec fn needs_engine(self) -> bool {
        exists|i| 0 <= i < self.names@.len() && (#[trigger] self.names@[i])@.needs_engine()
    }

    pub(crate) open spec fn has_ready(self) -> bool {
        self.engine is Open && exists|i|
            0 <= i < self.names@.len() && (#[trigger] self.names@[i])@.ready()
    }

    pub(crate) open spec fn first_ready(self, at: int) -> bool {
        &&& self.engine is Open
        &&& 0 <= at < self.names@.len()
        &&& self.names@[at]@.ready()
        &&& forall|i| 0 <= i < at ==> !(#[trigger] self.names@[i])@.ready()
    }

    /// Like `wf`, right after the name `at` changed.
    pub(crate) open spec fn changed(self, at: int) -> bool {
        &&& 0 <= at < self.names@.len()
        &&& !self.shut_down
        &&& distinct(self.names@)
        &&& forall|i| 0 <= i < self.names@.len() ==> {
            let name = #[trigger] self.names@[i];
            name.wf() && (i == at || !name@.is_over())
        }
        &&& ids_all_below(self.names@, self.next_id)
        &&& self.engine is Open || at_rest(self.names@)
        &&& holds(self.names@, self.held) || is_at(self.names@, ns_text((self.held->0).0), at)
    }

    pub(crate) open spec fn held_after(self, at: int) -> Held {
        match self.held {
            Some((ns, _)) if is_at(self.names@, ns_text(ns), at) && self.names@[at].socket is None => None,
            held => held,
        }
    }

    /// The names before `at` went through `change`, and the rest still wait.
    pub(crate) open(crate) spec fn sweeps(self, old: Self, at: int, change: spec_fn(Client<M>) -> Client<M>) -> bool {
        &&& self.same_but_names(old)
        &&& 0 <= at <= self.names@.len()
        &&& self.held == old.held
        &&& in_order(self.names@, old.names@)
        &&& forall|ns| #[trigger] self.at(ns) == if exists|i| at <= i && is_at(self.names@, ns, i) {
            old.at(ns)
        } else {
            change(old.at(ns))
        }
    }

    /// A8: an engine runs exactly while a name needs it.
    pub(crate) open spec fn stepped(self, old: Self, step: Step) -> bool {
        match step {
            Step::Open => old.engine is Idle && old.needs_engine()
                && self == (Self { engine: Engine::Opening, ..old }),
            Step::Cancel => old.engine is Opening && !old.needs_engine()
                && self == (Self { engine: Engine::Idle, ..old }),
            Step::Close => old.engine is Open && !old.needs_engine()
                && self.engine is Idle && self.names@.len() == 0 && self.next_id >= old.next_id,
            Step::Finish => old.engine is Idle && !old.needs_engine() && !old.client && self == old,
            Step::Wait => (old.engine is Idle <==> !old.needs_engine()) && self == old,
        }
    }

    pub(crate) open spec fn ended(self, old: Self) -> bool {
        &&& self.names@.len() == 0
        &&& self == (Self { names: self.names, held: None, engine: Engine::Idle, shut_down: true, ..old })
    }

    /// A1: the name `at` submitted and moved behind the others.
    pub(crate) open spec fn took_turn(self, old: Self, at: int, out: Write<M>) -> bool {
        let (after, message) = old.names@[at]@.write(self.next_id);
        &&& self.names@ == old.names@.remove(at).push(self.names@.last())
        &&& self.names@.last().step(old.names@[at], after)
        &&& self.names@.last().waits(old.names@[at])
        &&& out.shows(message, old.names@[at])
    }

    /// P3: an ack reaches the waiter with its id.
    pub(crate) open spec fn resolves(self, ns: Seq<char>, packet: Decoded) -> bool {
        forall|at| #[trigger] is_at(self.names@, ns, at) ==> self.names@[at].resolves(packet)
    }

    pub(crate) open spec fn same_but_names(self, old: Self) -> bool {
        &&& self.engine == old.engine
        &&& self.client == old.client
        &&& self.shut_down == old.shut_down
        &&& self.next_id >= old.next_id
    }

    pub(crate) open spec fn same_but(self, old: Self, ns: Seq<char>) -> bool {
        &&& self.same_but_names(old)
        &&& keeps_turns(self.names@, old.names@)
        &&& forall|other| other != ns ==> self.at(other) == old.at(other)
        &&& forall|other| other != ns ==> self.arrivals(other) == old.arrivals(other)
    }
}

pub(crate) broadcast proof fn view_push<M, W>(items: Seq<(M, Kind<W>)>, next: (M, Kind<W>))
    ensures
        #[trigger] view(items.push(next)) == view(items).push(item(next)),
{
    assert(view(items.push(next)) =~= view(items).push(item(next)));
}

pub(crate) broadcast proof fn view_pop<M, W>(items: Seq<(M, Kind<W>)>)
    requires
        items.len() > 0,
    ensures
        #[trigger] view(items.subrange(1, items.len() as int)) == view(items).drop_first(),
{
    assert(view(items.subrange(1, items.len() as int)) =~= view(items).drop_first());
}

/// How one more item changes what a lost connection leaves.
pub(crate) proof fn lemma_filter_next<M, W>(all: Seq<(M, Kind<W>)>, n: int)
    requires
        0 <= n < all.len(),
    ensures
        view(all.take(n + 1)).filter(stays()) == if all[n].1 is Reply {
            view(all.take(n)).filter(stays())
        } else {
            view(all.take(n)).filter(stays()).push(item(all[n]))
        },
{
    reveal(Seq::filter);
    assert(view(all.take(n + 1)).drop_last() =~= view(all.take(n)));
}

/// A name that is over equals one that nobody uses.
pub(crate) broadcast proof fn over_is_new<M>(client: Client<M>)
    requires
        client.valid(),
        #[trigger] client.is_over(),
    ensures
        client == Client::<M>::new(),
{
    assert(client.unsent =~= Seq::empty());
}

/// Every step keeps the state valid.
pub(crate) proof fn lemma_valid<M>(client: Client<M>)
    requires
        client.valid(),
    ensures
        client.leave().valid(),
        client.lose().valid(),
        forall|receipt| client.ready() ==> (#[trigger] client.write(receipt)).0.valid(),
        forall|packet, connection| (#[trigger] client.receive(packet, connection)).valid(),
        forall|receipt| (#[trigger] client.processed(receipt)).valid(),
        client.socket is None ==> client.lose() == (Client { wire: spec::Wire::Idle, ..client }),
{
    broadcast use {Seq::lemma_filter_pred, Seq::lemma_filter_len};

    if client.socket is None {
        assert(client.unsent.filter(stays()) =~= client.unsent);
    }
}

pub(crate) broadcast proof fn found<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, held: Held, ns: Seq<char>, at: int)
    requires
        distinct(names),
        #[trigger] is_at(names, ns, at),
    ensures
        state(names, ns) == names[at]@,
        #[trigger] arrived(names, held, ns) == came(names[at], held),
{
    let other = choose|at| is_at(names, ns, at);
    if other < at {
        assert(ns_text(names[other].ns) != ns_text(names[at].ns));
    } else if at < other {
        assert(ns_text(names[at].ns) != ns_text(names[other].ns));
    }
}

pub(crate) broadcast proof fn state_found<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, ns: Seq<char>, at: int)
    requires
        distinct(names),
        #[trigger] is_at(names, ns, at),
    ensures
        #[trigger] state(names, ns) == names[at]@,
{
    found(names, None, ns, at);
}

pub(crate) broadcast proof fn missing<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, ns: Seq<char>)
    requires
        forall|at| !is_at(names, ns, at),
    ensures
        #[trigger] state(names, ns) == Client::<M>::new(),
        forall|held| arrived(names, held, ns) == Seq::<ServerPacket>::empty(),
{
}

/// Whether two lists tell the same about every name but `ns`.
pub(crate) open spec fn same_but<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>, ns: Seq<char>) -> bool {
    &&& forall|other| other != ns ==> #[trigger] state(new, other) == state(old, other)
    &&& forall|held, other| other != ns ==> #[trigger] arrived(new, held, other) == arrived(old, held, other)
}

/// `same_but` follows if each list has the other's names.
proof fn matched<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>, ns: Seq<char>, to: spec_fn(int) -> int, back: spec_fn(int) -> int)
    requires
        distinct(new),
        distinct(old),
        forall|other, i| other != ns && #[trigger] is_at(old, other, i) ==> is_at(new, other, to(i)) && new[to(i)] == old[i],
        forall|other, i| other != ns && #[trigger] is_at(new, other, i) ==> is_at(old, other, back(i)),
    ensures
        same_but(new, old, ns),
{
    assert forall|other, held| other != ns implies state(new, other) == state(old, other)
        && #[trigger] arrived(new, held, other) == arrived(old, held, other) by {
        if exists|i| is_at(old, other, i) {
            let i = choose|i| is_at(old, other, i);
            found(old, held, other, i);
            found(new, held, other, to(i));
        }
    }
    assert forall|other| other != ns implies #[trigger] state(new, other) == state(old, other) by {
        assert(arrived(new, None, other) == arrived(old, None, other));
    }
}

/// Only the name `at` changed.
pub(crate) proof fn replaced<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>, at: int)
    requires
        distinct(old),
        0 <= at < old.len(),
        new == old.update(at, new[at]),
        new[at].ns == old[at].ns,
    ensures
        distinct(new),
        in_order(new, old),
        forall|ns, i| #[trigger] is_at(new, ns, i) <==> is_at(old, ns, i),
        same_but(new, old, ns_text(old[at].ns)),
        is_at(new, ns_text(old[at].ns), at),
        is_at(old, ns_text(old[at].ns), at),
{
    assert forall|i| 0 <= i < new.len() implies #[trigger] new[i].ns == old[i].ns by {}
    assert(order(new) =~= order(old));
    matched(new, old, ns_text(old[at].ns), |i| i, |i| i);
}

pub(crate) proof fn removed<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>, at: int)
    requires
        distinct(old),
        0 <= at < old.len(),
        new == old.remove(at),
    ensures
        distinct(new),
        in_order(new, old),
        same_but(new, old, ns_text(old[at].ns)),
        forall|i| !is_at(new, ns_text(old[at].ns), i),
        forall|ns, i| i != at && #[trigger] is_at(old, ns, i) ==> is_at(new, ns, if i < at { i } else { i - 1 }),
{
    let back = |i: int| if i < at { i } else { i + 1 };
    assert forall|i| 0 <= i < new.len() implies #[trigger] new[i] == old[back(i)] by {}
    assert forall|a, b| #[trigger] before(order(new), a, b) implies before(order(old), a, b) by {
        let (i, j) = choose|i: int, j: int|
            0 <= i < j < order(new).len() && #[trigger] order(new)[i] == a && #[trigger] order(new)[j] == b;
        assert(order(old)[back(i)] == a && order(old)[back(j)] == b);
    }
    assert forall|i, j| 0 <= i < j < new.len() implies ns_text(#[trigger] new[i].ns) != ns_text(#[trigger] new[j].ns) by {
        assert(ns_text(old[back(i)].ns) != ns_text(old[back(j)].ns));
    }
    assert forall|i| !is_at(new, ns_text(old[at].ns), i) by {
        if is_at(new, ns_text(old[at].ns), i) {
            let j = back(i);
            assert(ns_text(old[if j < at { j } else { at }].ns) != ns_text(old[if j < at { at } else { j }].ns));
        }
    }
    matched(new, old, ns_text(old[at].ns), |i: int| if i < at { i } else { i - 1 }, back);
}

pub(crate) proof fn pushed<H: HandleModel, M, W: WaiterModel>(new: Names<H, M, W>, old: Names<H, M, W>, name: Name<H, M, W>)
    requires
        distinct(old),
        forall|i| !is_at(old, ns_text(name.ns), i),
        new == old.push(name),
    ensures
        distinct(new),
        keeps_turns(new, old),
        same_but(new, old, ns_text(name.ns)),
        is_at(new, ns_text(name.ns), old.len() as int),
        forall|ns, i| #[trigger] is_at(old, ns, i) ==> is_at(new, ns, i),
{
    assert forall|i, j| 0 <= i < j < new.len() implies ns_text(#[trigger] new[i].ns) != ns_text(#[trigger] new[j].ns) by {
        assert(new[i] == old[i]);
        if j == old.len() {
            assert(!is_at(old, ns_text(name.ns), i));
        } else {
            assert(new[j] == old[j]);
        }
    }
    assert forall|a, b| #[trigger] before(order(new), a, b) && order(old).contains(b) implies before(order(old), a, b) by {
        let (i, j) = choose|i: int, j: int|
            0 <= i < j < order(new).len() && #[trigger] order(new)[i] == a && #[trigger] order(new)[j] == b;
        let k = order(old).index_of(b);
        assert(is_at(old, b, k));
        assert(order(old)[i] == a && (j < old.len() ==> order(old)[j] == b));
    }
    matched(new, old, ns_text(name.ns), |i| i, |i| i);
}

/// A packet held for one name does not show at another.
pub(crate) proof fn held_elsewhere<H: HandleModel, M, W: WaiterModel>(names: Names<H, M, W>, held: Held, ns: Seq<char>)
    requires
        distinct(names),
        held is Some ==> ns_text((held->0).0) != ns,
    ensures
        arrived(names, held, ns) == arrived(names, None, ns),
{
    if exists|i| is_at(names, ns, i) {
        let i = choose|i| is_at(names, ns, i);
        found(names, held, ns, i);
        found(names, None, ns, i);
    }
}

/// What a step of the name `at` leaves to show.
pub(crate) proof fn changed_one<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>, at: int)
    requires
        old.changed(at),
        new.names@ == old.names@.update(at, new.names@[at]),
        new.names@[at].ns == old.names@[at].ns,
        new.names@[at].wf(),
        ids_below(new.names@[at]@.unsent, new.names@[at].acks().dom(), new.next_id),
        new.next_id >= old.next_id,
        new.held == old.held,
        new.shut_down == old.shut_down,
        new.engine == old.engine,
        new.engine is Open || new.names@[at]@.wire is Idle,
    ensures
        new.changed(at),
        in_order(new.names@, old.names@),
        same_but(new.names@, old.names@, ns_text(old.names@[at].ns)),
        is_at(new.names@, ns_text(old.names@[at].ns), at),
        is_at(old.names@, ns_text(old.names@[at].ns), at),
        old.wf() && old.names@[at].socket is Some == new.names@[at].socket is Some ==> new.held_after(at) == new.held,
        !new.names@[at]@.is_over() && (new.names@[at].socket is Some || old.held is None
            || old.wf() && old.names@[at].socket is None) ==> new.wf(),
{
    replaced(new.names@, old.names@, at);
    assert forall|i| 0 <= i < new.names@.len() && i != at implies #[trigger] new.names@[i] == old.names@[i] by {}
    if old.held is Some {
        let ns = ns_text((old.held->0).0);
        if holds(old.names@, old.held) {
            let i = choose|i| #[trigger] is_at(old.names@, ns, i) && old.names@[i].socket is Some;
            assert(is_at(new.names@, ns, i));
            if is_at(old.names@, ns, at) {
                found(old.names@, None, ns, i);
                found(old.names@, None, ns, at);
                assert(old.names@[i]@ == old.names@[at]@);
            }
        }
    }
}

/// The name `at` moved to the end.
pub(crate) proof fn rotated<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>, at: int)
    requires
        old.wf(),
        0 <= at < old.names@.len(),
        new == (Core { names: new.names, ..old }),
        new.names@ == old.names@.remove(at).push(old.names@[at]),
    ensures
        new.wf(),
        forall|ns| new.at(ns) == old.at(ns),
        forall|ns| new.arrivals(ns) == old.arrivals(ns),
{
    let rest = old.names@.remove(at);
    let name = ns_text(old.names@[at].ns);
    let last = rest.len() as int;
    removed(rest, old.names@, at);
    pushed(new.names@, rest, old.names@[at]);
    assert(is_at(old.names@, name, at));
    found(new.names@, new.held, name, last);
    found(old.names@, old.held, name, at);
    assert forall|i| 0 <= i < last implies #[trigger] new.names@[i] == old.names@[if i < at { i } else { i + 1 }] by {}
    if old.held is Some {
        let ns = ns_text((old.held->0).0);
        let i = choose|i| #[trigger] is_at(old.names@, ns, i) && old.names@[i].socket is Some;
        if i != at {
            assert(is_at(rest, ns, if i < at { i } else { i - 1 }));
        } else {
            assert(is_at(new.names@, ns, last));
        }
    }
    assert forall|ns| #![trigger new.at(ns)] #![trigger new.arrivals(ns)]
        new.at(ns) == old.at(ns) && new.arrivals(ns) == old.arrivals(ns) by {
        if ns != name {
            assert(state(rest, ns) == state(old.names@, ns));
            assert(arrived(rest, old.held, ns) == arrived(old.names@, old.held, ns));
        }
    }
}

/// One round of a loop that changes every name: `mid` took the change, and
/// `new` is tidy again.
pub(crate) proof fn swept<H: HandleModel, M, W: WaiterModel>(
    new: Core<H, M, W>,
    mid: Core<H, M, W>,
    head: Core<H, M, W>,
    old: Core<H, M, W>,
    at: int,
    change: spec_fn(Client<M>) -> Client<M>,
)
    requires
        head.sweeps(old, at, change),
        distinct(head.names@),
        at < head.names@.len(),
        distinct(mid.names@),
        mid.held_after(at) == head.held,
        same_but(mid.names@, head.names@, ns_text(head.names@[at].ns)),
        is_at(mid.names@, ns_text(head.names@[at].ns), at),
        mid.names@ == head.names@.update(at, mid.names@[at]),
        mid.names@[at]@ == change(head.names@[at]@),
        new.same_but_names(old),
        new.held == mid.held_after(at),
        new.names@ == if mid.names@[at]@.is_over() { mid.names@.remove(at) } else { mid.names@ },
        in_order(new.names@, mid.names@),
        in_order(mid.names@, head.names@),
        forall|ns| new.at(ns) == mid.at(ns),
    ensures
        new.sweeps(old, if mid.names@[at]@.is_over() { at } else { at + 1 }, change),
{
    let over = mid.names@[at]@.is_over();
    let next = if over { at } else { at + 1 };
    let name = ns_text(head.names@[at].ns);
    assert(is_at(head.names@, name, at));
    state_found(head.names@, name, at);
    state_found(mid.names@, name, at);
    assert forall|ns| #[trigger] new.at(ns) == if exists|i| next <= i && is_at(new.names@, ns, i) {
        old.at(ns)
    } else {
        change(old.at(ns))
    } by {
        let back = |i: int| if over { i + 1 } else { i };
        if exists|i| next <= i && is_at(new.names@, ns, i) {
            let i = choose|i| next <= i && is_at(new.names@, ns, i);
            assert(is_at(head.names@, ns, back(i)));
            if ns == name {
                assert(ns_text(head.names@[at].ns) != ns_text(head.names@[back(i)].ns));
            }
            assert(new.at(ns) == head.at(ns));
        } else if ns != name {
            assert forall|i| at <= i implies !is_at(head.names@, ns, i) by {
                if is_at(head.names@, ns, i) {
                    let j = if over { i - 1 } else { i };
                    assert(new.names@[j] == head.names@[i]);
                    assert(is_at(new.names@, ns, j));
                }
            }
            assert(new.at(ns) == head.at(ns));
        }
    }
}

/// Removing a name leaves the ids of the others alone.
proof fn tidied_ids<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>, at: int)
    requires
        old.changed(at),
        new.next_id >= old.next_id,
        new.names@ == if old.names@[at]@.is_over() { old.names@.remove(at) } else { old.names@ },
    ensures
        ids_all_below(new.names@, new.next_id),
{
    assert forall|i| 0 <= i < new.names@.len() implies {
        let name = #[trigger] new.names@[i];
        ids_below(name@.unsent, name.acks().dom(), new.next_id)
    } by {
        let j = if old.names@[at]@.is_over() && i >= at { i + 1 } else { i };
        assert(new.names@[i] == old.names@[j]);
        let name = old.names@[j];
        assert(ids_below(name@.unsent, name.acks().dom(), old.next_id));
    }
}

/// `tidy` changes nothing that a name shows.
/// What `tidy` leaves of the names.
proof fn tidied_wf<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>, at: int)
    requires
        old.changed(at),
        new.same_but_names(old),
        new.held == old.held_after(at),
        new.names@ == if old.names@[at]@.is_over() { old.names@.remove(at) } else { old.names@ },
    ensures
        new.wf(),
        in_order(new.names@, old.names@),
        old.names@[at]@.is_over() ==> forall|ns, i| i != at && #[trigger] is_at(old.names@, ns, i)
            ==> is_at(new.names@, ns, if i < at { i } else { i - 1 }),
{
    hide(in_order);
    broadcast use {found, state_found, missing, over_is_new};

    let name = ns_text(old.names@[at].ns);
    assert(is_at(old.names@, name, at));
    tidied_ids(new, old, at);
    if old.names@[at]@.is_over() {
        removed(new.names@, old.names@, at);
    } else {
        assert(in_order(new.names@, old.names@)) by { reveal(in_order); }
    }
}

/// `tidy` changes nothing that a name shows.
pub(crate) proof fn tidied<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>, at: int)
    requires
        old.changed(at),
        new.same_but_names(old),
        new.held == old.held_after(at),
        new.names@ == if old.names@[at]@.is_over() { old.names@.remove(at) } else { old.names@ },
    ensures
        new.wf(),
        in_order(new.names@, old.names@),
        forall|ns| new.at(ns) == old.at(ns),
        forall|ns| new.arrivals(ns) == old.arrivals(ns),
        old.names@[at]@.is_over() ==> forall|ns, i| i != at && #[trigger] is_at(old.names@, ns, i)
            ==> is_at(new.names@, ns, if i < at { i } else { i - 1 }),
{
    hide(in_order);
    hide(Core::wf);
    hide(Name::wf);
    hide(ids_fresh);
    hide(ids_all_below);
    tidied_wf(new, old, at);
    let name = ns_text(old.names@[at].ns);
    found(old.names@, old.held, name, at);
    if old.names@[at]@.is_over() {
        removed(new.names@, old.names@, at);
        missing(new.names@, name);
        over_is_new(old.names@[at]@);
    }
    assert forall|ns| #![trigger new.at(ns)] #![trigger new.arrivals(ns)]
        new.at(ns) == old.at(ns) && new.arrivals(ns) == old.arrivals(ns) by {
        assert(ns != name ==> arrived(new.names@, new.held, ns) == arrived(old.names@, new.held, ns));
        if exists|i| is_at(old.names@, ns, i) {
            let i = choose|i| is_at(old.names@, ns, i);
            found(old.names@, old.held, ns, i);
            found(old.names@, new.held, ns, i);
        } else {
            missing(old.names@, ns);
        }
    }
}

pub(crate) proof fn all_lost<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>)
    requires
        new.wf(),
        new.same_but_names(old),
        forall|ns| new.at(ns) == old.at(ns).lose(),
    ensures
        at_rest(new.names@),
        new.names@.len() == 0 || old.needs_engine(),
{
    broadcast use {state_found, missing};

    assert forall|i| 0 <= i < new.names@.len() implies (#[trigger] new.names@[i])@.wire is Idle && old.needs_engine() by {
        let ns = ns_text(new.names@[i].ns);
        assert(is_at(new.names@, ns, i));
        assert(new.at(ns) == old.at(ns).lose());
        if exists|j| is_at(old.names@, ns, j) {
            let j = choose|j| is_at(old.names@, ns, j);
            assert(old.names@[j]@.needs_engine());
        }
    }
    if new.names@.len() > 0 {
        assert(new.names@[0]@.wire is Idle);
    }
}

/// The name `at` got a packet, or it is held.
pub(crate) proof fn delivered<H: HandleModel, M, W: WaiterModel>(new: Core<H, M, W>, old: Core<H, M, W>, at: int)
    requires
        old.wf(),
        old.held is None,
        0 <= at < old.names@.len(),
        new.same_but_names(old),
        new.names@ == old.names@.update(at, new.names@[at]),
        new.names@[at].ns == old.names@[at].ns,
        new.names@[at].wf(),
        new.names@[at]@ == old.names@[at]@,
        forall|n: u64| ids_below(old.names@[at]@.unsent, old.names@[at].acks().dom(), n)
            ==> #[trigger] ids_below(new.names@[at]@.unsent, new.names@[at].acks().dom(), n),
        new.held is Some ==> ns_text((new.held->0).0) == ns_text(old.names@[at].ns) && old.names@[at].socket is Some,
    ensures
        new.wf(),
        in_order(new.names@, old.names@),
        forall|ns| new.at(ns) == old.at(ns),
        forall|ns| new.arrivals(ns) == if ns == ns_text(old.names@[at].ns) {
            came(new.names@[at], new.held)
        } else {
            old.arrivals(ns)
        },
        old.at(ns_text(old.names@[at].ns)) == old.names@[at]@,
        old.arrivals(ns_text(old.names@[at].ns)) == came(old.names@[at], None),
{
    broadcast use {found, state_found};

    assert(ids_below(new.names@[at]@.unsent, new.names@[at].acks().dom(), old.next_id));
    changed_one(Core { held: None, ..new }, old, at);
    assert forall|ns| ns != ns_text(old.names@[at].ns) implies #[trigger] new.arrivals(ns) == old.arrivals(ns) by {
        held_elsewhere(new.names@, new.held, ns);
    }
}

pub(crate) broadcast group group_core {
    view_push,
    view_pop,
    over_is_new,
    found,
    state_found,
    missing,
    vstd::std_specs::btree::group_btree_axioms,
    vstd::laws_cmp::group_laws_cmp,
}

} // verus!
