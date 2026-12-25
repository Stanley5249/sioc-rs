//! The Socket.IO rules for one namespace on one connection. Both sides hold the
//! namespace in a [`View`] and owe the same kind of rules: the client opens a
//! namespace, the server answers, and either sends data or DISCONNECT only
//! while it holds the namespace as joined (SIO-C1, SIO-S1, SIO-B2, SIO-B7).
//!
//! The client keeps its side whatever it hears, so its guarantee needs no
//! assumption about the server. The server's side is the environment of the
//! proofs, and the server of [`crate::spec::session`] keeps it and can take
//! every step that it allows. ACK is the one packet of the server that the
//! model leaves out, because only the waiters see it, and `Core::receive`
//! states P3 for any ack.

use vstd::prelude::*;

use crate::spec::client::{Client, In, Kind, Out, Wire};
use crate::spec::rules::{reachable, reaches, run, server_gets_what_fits};
use crate::spec::session::{Down, Label, Member, State, Up};
use crate::spec::shared::{Act, Ns, World};

verus! {

/// How a side holds a namespace.
pub enum View {
    Idle,
    /// The client sent CONNECT, or the server read it, and no answer is out.
    Asked,
    Joined,
}

/// A packet for one namespace, as far as the rules tell them apart. A binary
/// packet counts as its plain type.
pub enum Packet {
    Connect,
    ConnectError,
    Event,
    Ack,
    Disconnect,
}

/// SIO-C1 and SIO-B2.
pub open spec fn client_may_send(view: View, packet: Packet) -> bool {
    match packet {
        Packet::Connect => view is Idle,
        Packet::ConnectError => false,
        _ => view is Joined,
    }
}

pub open spec fn client_sent(view: View, packet: Packet) -> View {
    match packet {
        Packet::Connect => View::Asked,
        Packet::Disconnect => View::Idle,
        _ => view,
    }
}

pub open spec fn client_heard(view: View, packet: Packet) -> View {
    match (view, packet) {
        (View::Asked, Packet::Connect) => View::Joined,
        (View::Asked, Packet::ConnectError) | (View::Joined, Packet::Disconnect) => View::Idle,
        _ => view,
    }
}

/// SIO-S1, SIO-B2 and SIO-B7.
pub open spec fn server_may_send(view: View, packet: Packet) -> bool {
    match packet {
        Packet::Connect | Packet::ConnectError => view is Asked,
        _ => view is Joined,
    }
}

pub open spec fn server_sent(view: View, packet: Packet) -> View {
    match packet {
        Packet::Connect => View::Joined,
        Packet::ConnectError | Packet::Disconnect => View::Idle,
        _ => view,
    }
}

pub open spec fn server_heard(view: View, packet: Packet) -> View {
    match (view, packet) {
        (View::Idle, Packet::Connect) => View::Asked,
        (View::Joined, Packet::Disconnect) => View::Idle,
        _ => view,
    }
}

// The client.

/// How the client of `manager/core.rs` holds the namespace.
pub open spec fn client_view<M>(client: Client<M>) -> View {
    match client.wire {
        Wire::Idle | Wire::Disconnecting(_) => View::Idle,
        Wire::Connecting | Wire::Abandoned => View::Asked,
        Wire::Connected(_) | Wire::Flushing(_) => View::Joined,
    }
}

/// A message stands for an EVENT or an ACK, which the rules treat alike.
pub open spec fn written<M>(out: Out<M>) -> Packet {
    match out {
        Out::Connect => Packet::Connect,
        Out::Message(_) => Packet::Event,
        Out::Disconnect(_) => Packet::Disconnect,
    }
}

pub open spec fn heard(packet: In) -> Packet {
    match packet {
        In::Connect => Packet::Connect,
        In::Refuse => Packet::ConnectError,
        In::Disconnect => Packet::Disconnect,
        In::Event => Packet::Event,
        In::Ack => Packet::Ack,
    }
}

/// SIO-C1 and SIO-B2 hold for every packet that the client writes. Nothing
/// here depends on the server, so the guarantee holds against any server.
pub proof fn client_keeps_its_side<M>(client: Client<M>, receipt: u64)
    requires
        client.ready(),
    ensures
        client_may_send(client_view(client), written(client.write(receipt).1)),
        client_view(client.write(receipt).0) == client_sent(client_view(client), written(client.write(receipt).1)),
{
}

/// Whatever arrives, the view moves as the rules say, or falls back to Idle,
/// which only allows CONNECT. Even a server that breaks the rules cannot make
/// the client send data for a namespace that it does not hold as joined.
pub proof fn client_hears_anything<M>(client: Client<M>, packet: In, connection: u64)
    ensures
        ({
            let (was, is) = (client_view(client), client_view(client.receive(packet, connection)));
            is == client_heard(was, heard(packet)) || is is Idle
        }),
{
}

/// The other steps of the client keep its view, and a lost connection starts
/// from Idle, as a new connection does.
pub proof fn client_acts_alone<M>(client: Client<M>, id: u64, message: M, kind: Kind, receipt: u64)
    ensures
        client_view(client.connect(id)) == client_view(client),
        client_view(client.accept(message, kind)) == client_view(client),
        client_view(client.leave()) == client_view(client),
        client_view(client.processed(receipt)) == client_view(client),
        client_view(client.lose()) is Idle,
{
}

// The ids of acks.

/// Whether an item asks for an ack, and with which id.
pub open spec fn asked<M>(item: (M, Kind)) -> Option<u64> {
    match item.1 {
        Kind::Request(id) => Some(id),
        _ => None,
    }
}

/// SIO-B4 and SIO-B5 on one connection: the client asks with ids that grow.
/// The requests that wait to go have higher ids than the ones that wait for
/// an ack, so no two requests share an id, and an ACK names at most one.
pub open spec fn ids_fresh<M>(unsent: Seq<(M, Kind)>, waiting: Set<u64>) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < unsent.len() && asked(#[trigger] unsent[i]) is Some
        && asked(#[trigger] unsent[j]) is Some ==> asked(unsent[i])->0 < asked(unsent[j])->0
    &&& forall|i: int, id: u64| 0 <= i < unsent.len() && asked(#[trigger] unsent[i]) is Some
        && #[trigger] waiting.contains(id) ==> id < asked(unsent[i])->0
}

/// So two requests never share an id, and none asks with an id that still
/// waits for an ack.
pub proof fn ids_never_shared<M>(unsent: Seq<(M, Kind)>, waiting: Set<u64>)
    requires
        ids_fresh(unsent, waiting),
    ensures
        forall|i: int, j: int| 0 <= i < j < unsent.len() && asked(#[trigger] unsent[i]) is Some
            && asked(#[trigger] unsent[j]) is Some ==> asked(unsent[i]) != asked(unsent[j]),
        forall|i: int| 0 <= i < unsent.len() && asked(#[trigger] unsent[i]) is Some
            ==> !waiting.contains(asked(unsent[i])->0),
{
    assert forall|i: int| 0 <= i < unsent.len() && asked(#[trigger] unsent[i]) is Some
        implies !waiting.contains(asked(unsent[i])->0) by {
        if waiting.contains(asked(unsent[i])->0) {
            assert(asked(unsent[i])->0 < asked(unsent[i])->0);
        }
    }
}

/// No id of a request is past the counter that numbers the next one.
pub open spec fn ids_below<M>(unsent: Seq<(M, Kind)>, waiting: Set<u64>, next_id: u64) -> bool {
    &&& forall|i: int| 0 <= i < unsent.len() && asked(#[trigger] unsent[i]) is Some ==> asked(unsent[i])->0 <= next_id
    &&& forall|id: u64| #[trigger] waiting.contains(id) ==> id <= next_id
}

/// Dropping items keeps the ids in order, and a request that goes keeps no
/// other.
pub proof fn ids_filtered<M>(unsent: Seq<(M, Kind)>, keep: spec_fn((M, Kind)) -> bool, waiting: Set<u64>, kept: Set<u64>, next_id: u64)
    requires
        kept.subset_of(waiting),
    ensures
        ids_fresh(unsent, waiting) ==> ids_fresh(unsent.filter(keep), kept),
        ids_below(unsent, waiting, next_id) ==> ids_below(unsent.filter(keep), kept, next_id),
    decreases unsent.len(),
{
    if unsent.len() > 0 {
        let rest = unsent.drop_last();
        ids_filtered(rest, keep, waiting, kept, next_id);
        if ids_fresh(unsent, waiting) {
            assert forall|i: int, j: int| 0 <= i < j < rest.len() && asked(#[trigger] rest[i]) is Some
                && asked(#[trigger] rest[j]) is Some implies asked(rest[i])->0 < asked(rest[j])->0 by {
                assert(rest[i] == unsent[i] && rest[j] == unsent[j]);
            }
            assert forall|i: int, id: u64| 0 <= i < rest.len() && asked(#[trigger] rest[i]) is Some
                && #[trigger] waiting.contains(id) implies id < asked(rest[i])->0 by {
                assert(rest[i] == unsent[i]);
            }
        }
        if ids_below(unsent, waiting, next_id) {
            assert forall|i: int| 0 <= i < rest.len() && asked(#[trigger] rest[i]) is Some
                implies asked(rest[i])->0 <= next_id by {
                assert(rest[i] == unsent[i]);
            }
        }
        let sub = rest.filter(keep);
        broadcast use vstd::seq_lib::group_filter_ensures;
        rest.lemma_filter_push(unsent.last(), keep);
        assert(rest.push(unsent.last()) =~= unsent);
        assert(unsent.filter(keep) == if keep(unsent.last()) { sub.push(unsent.last()) } else { sub });
        if keep(unsent.last()) {
            let out = sub.push(unsent.last());
            if ids_fresh(unsent, waiting) {
                assert forall|i: int, j: int| 0 <= i < j < out.len() && asked(#[trigger] out[i]) is Some
                    && asked(#[trigger] out[j]) is Some implies asked(out[i])->0 < asked(out[j])->0 by {
                    if j == out.len() - 1 {
                        assert(sub.contains(sub[i]));
                        rest.lemma_filter_contains_rev(keep, sub[i]);
                        let k = choose|k: int| 0 <= k < rest.len() && rest[k] == sub[i];
                        assert(unsent[k] == sub[i] && unsent[unsent.len() - 1] == out[j]);
                    } else {
                        assert(out[i] == sub[i] && out[j] == sub[j]);
                    }
                }
                assert forall|i: int, id: u64| 0 <= i < out.len() && asked(#[trigger] out[i]) is Some
                    && #[trigger] kept.contains(id) implies id < asked(out[i])->0 by {
                    if i == out.len() - 1 {
                        assert(unsent[unsent.len() - 1] == out[i]);
                    } else {
                        assert(out[i] == sub[i]);
                    }
                }
            }
            if ids_below(unsent, waiting, next_id) {
                assert forall|i: int| 0 <= i < out.len() && asked(#[trigger] out[i]) is Some
                    implies asked(out[i])->0 <= next_id by {
                    if i == out.len() - 1 {
                        assert(unsent[unsent.len() - 1] == out[i]);
                    } else {
                        assert(out[i] == sub[i]);
                    }
                }
            }
        }
    }
}

/// `ids_filtered` for every counter.
pub proof fn ids_all_filtered<M>(unsent: Seq<(M, Kind)>, keep: spec_fn((M, Kind)) -> bool, waiting: Set<u64>, kept: Set<u64>)
    requires
        kept.subset_of(waiting),
    ensures
        ids_fresh(unsent, waiting) ==> ids_fresh(unsent.filter(keep), kept),
        forall|n: u64| ids_below(unsent, waiting, n) ==> #[trigger] ids_below(unsent.filter(keep), kept, n),
{
    ids_filtered(unsent, keep, waiting, kept, 0);
    assert forall|n: u64| ids_below(unsent, waiting, n) implies #[trigger] ids_below(unsent.filter(keep), kept, n) by {
        ids_filtered(unsent, keep, waiting, kept, n);
    }
}

/// `ids_written` for every counter.
pub proof fn ids_all_written<M>(unsent: Seq<(M, Kind)>, waiting: Set<u64>, kept: Set<u64>)
    requires
        unsent.len() > 0,
        kept.subset_of(match asked(unsent[0]) {
            Some(id) => waiting.insert(id),
            None => waiting,
        }),
    ensures
        ids_fresh(unsent, waiting) ==> ids_fresh(unsent.drop_first(), kept),
        forall|n: u64| ids_below(unsent, waiting, n) ==> #[trigger] ids_below(unsent.drop_first(), kept, n),
{
    ids_written(unsent, waiting, kept, 0);
    assert forall|n: u64| ids_below(unsent, waiting, n) implies #[trigger] ids_below(unsent.drop_first(), kept, n) by {
        ids_written(unsent, waiting, kept, n);
    }
}

/// The first item goes out, and its id, if it asks, waits for an ack from now
/// on. `kept` is what waits after that.
pub proof fn ids_written<M>(unsent: Seq<(M, Kind)>, waiting: Set<u64>, kept: Set<u64>, next_id: u64)
    requires
        unsent.len() > 0,
        kept.subset_of(match asked(unsent[0]) {
            Some(id) => waiting.insert(id),
            None => waiting,
        }),
    ensures
        ids_fresh(unsent, waiting) ==> ids_fresh(unsent.drop_first(), kept),
        ids_below(unsent, waiting, next_id) ==> ids_below(unsent.drop_first(), kept, next_id),
{
    let rest = unsent.drop_first();
    assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] == unsent[i + 1] by {}
    if ids_fresh(unsent, waiting) {
        assert forall|i: int, j: int| 0 <= i < j < rest.len() && asked(#[trigger] rest[i]) is Some
            && asked(#[trigger] rest[j]) is Some implies asked(rest[i])->0 < asked(rest[j])->0 by {
            assert(rest[i] == unsent[i + 1] && rest[j] == unsent[j + 1]);
        }
        assert forall|i: int, id: u64| 0 <= i < rest.len() && asked(#[trigger] rest[i]) is Some
            && #[trigger] kept.contains(id) implies id < asked(rest[i])->0 by {
            assert(rest[i] == unsent[i + 1]);
            if asked(unsent[0]) is Some && id == asked(unsent[0])->0 {
                assert(asked(unsent[0]) is Some && asked(unsent[i + 1]) is Some);
            }
        }
    }
    if ids_below(unsent, waiting, next_id) {
        assert forall|i: int| 0 <= i < rest.len() && asked(#[trigger] rest[i]) is Some
            implies asked(rest[i])->0 <= next_id by {
            assert(rest[i] == unsent[i + 1]);
        }
        assert forall|id: u64| #[trigger] kept.contains(id) implies id <= next_id by {
            if asked(unsent[0]) is Some && id == asked(unsent[0])->0 {
                assert(asked(unsent[0]) is Some);
            }
        }
    }
}

/// A new request asks with an id past every other.
pub proof fn ids_accepted<M>(unsent: Seq<(M, Kind)>, waiting: Set<u64>, next_id: u64, item: (M, Kind), new_id: u64)
    requires
        ids_below(unsent, waiting, next_id),
        new_id >= next_id,
        asked(item) is Some ==> next_id < asked(item)->0 <= new_id,
    ensures
        ids_fresh(unsent, waiting) ==> ids_fresh(unsent.push(item), waiting),
        ids_below(unsent.push(item), waiting, new_id),
{
    let out = unsent.push(item);
    assert forall|i: int| 0 <= i < unsent.len() implies #[trigger] out[i] == unsent[i] by {}
    assert(out[unsent.len() as int] == item);
}

// The server.

/// How the server of the model holds the namespace. It answers CONNECT in a
/// step after the one that reads it, as any server may.
pub open spec fn server_view(member: Member) -> View {
    match member {
        Member::Joined(_) => View::Joined,
        Member::Asking(_) => View::Asked,
        _ => View::Idle,
    }
}

pub open spec fn sent_down(down: Down) -> Packet {
    match down {
        Down::Connect(_) => Packet::Connect,
        Down::Refuse(_) => Packet::ConnectError,
        Down::Disconnect(_) => Packet::Disconnect,
        Down::Event(_) => Packet::Event,
    }
}

pub open spec fn sent_up(up: Up) -> Packet {
    match up {
        Up::Connect(_) => Packet::Connect,
        Up::Msg(msg) => if msg.to is Some { Packet::Ack } else { Packet::Event },
        Up::Disconnect => Packet::Disconnect,
    }
}

/// What the server holds once it read `count` more packets of the namespace.
pub open spec fn read_on(view: View, up: Seq<Up>, count: nat) -> View
    decreases count,
{
    if count == 0 || up.len() == 0 {
        view
    } else {
        read_on(server_heard(view, sent_up(up.first())), up.drop_first(), (count - 1) as nat)
    }
}

/// E, which the theorems take of every server: a packet for the namespace is
/// one that the server rules allow once the server read on, in order, as far
/// as it may have read (SIO-S1, SIO-B2 and SIO-B7 over EIO-T1). ACK is not
/// covered, because the model leaves it out.
pub open spec fn assumed_server_sends(s: State, packet: Packet) -> bool {
    exists|count: nat| count <= s.up.len() && #[trigger] server_may_send(read_on(server_view(s.member), s.up, count), packet)
}

/// What the server holds after it reads the next packet, if it reads one.
pub open spec fn reading(s: State, label: Label) -> View {
    if label is Serve {
        server_heard(server_view(s.member), sent_up(s.up.first()))
    } else {
        server_view(s.member)
    }
}

/// Every step of the model's server keeps SIO-S1, SIO-B2 and SIO-B7: what it
/// sends is allowed by its view once it read the packet of the step, and its
/// view moves as the rules say.
pub proof fn model_server_keeps_its_side(s: State, label: Label)
    requires
        reachable(s),
        s.enabled(label),
        label is Serve || label is Answer || label is Kick || label is Push || label is Forget,
    ensures
        ({
            let next = s.next(label);
            let view = reading(s, label);
            if next.down.len() > s.down.len() {
                &&& next.down == s.down.push(next.down.last())
                &&& server_may_send(view, sent_down(next.down.last()))
                &&& server_view(next.member) == server_sent(view, sent_down(next.down.last()))
            } else {
                &&& next.down == s.down
                &&& server_view(next.member) == view
            }
        }),
{
    if label is Serve {
        server_gets_what_fits(s);
    }
}

/// Whatever the server's rules allow, the model's server can do: read the next
/// packet at any time, answer CONNECT either way while it holds the namespace
/// as asked, and send an event or DISCONNECT while it holds it as joined. The
/// model leaves out only ACK.
pub proof fn protocol_server_is_modeled(s: State)
    requires
        reachable(s),
    ensures
        s.up.len() > 0 ==> s.enabled(Label::Serve),
        server_may_send(server_view(s.member), Packet::Connect) ==> {
            &&& s.enabled(Label::Answer { accept: true }) && s.enabled(Label::Answer { accept: false })
            &&& sent_down(s.next(Label::Answer { accept: true }).down.last()) == Packet::Connect
            &&& sent_down(s.next(Label::Answer { accept: false }).down.last()) == Packet::ConnectError
        },
        server_may_send(server_view(s.member), Packet::Event) ==> {
            &&& s.enabled(Label::Push)
            &&& sent_down(s.next(Label::Push).down.last()) == Packet::Event
        },
        server_may_send(server_view(s.member), Packet::Disconnect) ==> {
            &&& s.enabled(Label::Kick)
            &&& sent_down(s.next(Label::Kick).down.last()) == Packet::Disconnect
        },
{
}

/// The same for many names on one connection: the server can act on any name
/// that its rules let it act on, and reads the packets in the order they came.
pub proof fn world_server_is_modeled(w: World, ns: Ns, accept: bool)
    requires
        w.inv(),
    ensures
        (w.names)(ns).member is Joined ==> w.enabled(Act::One(ns, Label::Push)) && w.enabled(Act::One(ns, Label::Kick)),
        (w.names)(ns).member is Asking ==> w.enabled(Act::One(ns, Label::Answer { accept })),
        w.up.len() > 0 ==> w.enabled(Act::Serve),
{
    if (w.names)(ns).member is Joined {
        assert forall|other: Ns| match #[trigger] Act::One(ns, Label::Push).label(w, other) {
            Some(label) => (w.names)(other).enabled(label),
            None => true,
        } by {}
        assert forall|other: Ns| match #[trigger] Act::One(ns, Label::Kick).label(w, other) {
            Some(label) => (w.names)(other).enabled(label),
            None => true,
        } by {}
    }
    if (w.names)(ns).member is Asking {
        assert forall|other: Ns| match #[trigger] Act::One(ns, Label::Answer { accept }).label(w, other) {
            Some(label) => (w.names)(other).enabled(label),
            None => true,
        } by {}
    }
    if w.up.len() > 0 {
        let first = w.up.first();
        assert(w.up[0] == first);
        assert(w.up.contains(first));
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        assert((w.names)(first).up.len() > 0);
        assert forall|other: Ns| match #[trigger] Act::Serve.label(w, other) {
            Some(label) => (w.names)(other).enabled(label),
            None => true,
        } by {}
    }
}

/// The rules can be kept with data on the wire: the client connects, the
/// server accepts, the client hears it and sends an event, which the server
/// reads, and the server sends an event that the client has yet to hear. E
/// allows the server more there, so E is no empty premise.
pub proof fn rules_allow_an_exchange()
    ensures
        exists|s: State| #[trigger] reachable(s) && {
            &&& s.client.wire is Connected
            &&& s.served == 1
            &&& s.down.len() == 1
            &&& assumed_server_sends(s, Packet::Event) && assumed_server_sends(s, Packet::Disconnect)
        },
{
    let s0 = State::new();
    assert(run(Seq::<Label>::empty()) == Some(s0));
    assert(reachable(s0));
    let s1 = s0.next(Label::Connect(1));
    reaches(s0, Label::Connect(1));
    let s2 = s1.next(Label::Write(0));
    reaches(s1, Label::Write(0));
    let s3 = s2.next(Label::Serve);
    reaches(s2, Label::Serve);
    let s4 = s3.next(Label::Answer { accept: true });
    reaches(s3, Label::Answer { accept: true });
    let s5 = s4.next(Label::Deliver(1));
    reaches(s4, Label::Deliver(1));
    let s6 = s5.next(Label::Emit(Kind::Event));
    reaches(s5, Label::Emit(Kind::Event));
    let s7 = s6.next(Label::Write(0));
    reaches(s6, Label::Write(0));
    let s8 = s7.next(Label::Serve);
    reaches(s7, Label::Serve);
    let s9 = s8.next(Label::Push);
    reaches(s8, Label::Push);
    assert(s9.client.wire is Connected && s9.served == 1 && s9.down.len() == 1);
    assert(server_may_send(read_on(server_view(s9.member), s9.up, 0), Packet::Event));
    assert(server_may_send(read_on(server_view(s9.member), s9.up, 0), Packet::Disconnect));
}

} // verus!
