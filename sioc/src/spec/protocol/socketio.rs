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

// The server.

/// The server answers CONNECT in the step that reads it, so between steps it
/// holds a namespace as Idle or Joined.
pub open spec fn server_view(member: Member) -> View {
    if member is Joined {
        View::Joined
    } else {
        View::Idle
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
        label is Serve || label is Kick || label is Push || label is Forget,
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
    if label is Serve && s.up.first() is Connect {
        server_gets_what_fits(s);
    }
}

/// Whatever the server's rules allow, the model's server can do: read the next
/// packet at any time, answer CONNECT either way, and send an event or
/// DISCONNECT while it holds the namespace as joined. The model leaves out
/// only ACK.
pub proof fn protocol_server_is_modeled(s: State)
    requires
        reachable(s),
    ensures
        s.up.len() > 0 ==> s.enabled(Label::Serve { accept: true }) && s.enabled(Label::Serve { accept: false }),
        s.up.len() > 0 && s.up.first() is Connect ==> {
            &&& sent_down(s.next(Label::Serve { accept: true }).down.last()) == Packet::Connect
            &&& sent_down(s.next(Label::Serve { accept: false }).down.last()) == Packet::ConnectError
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
        w.up.len() > 0 ==> w.enabled(Act::Serve(accept)),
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
    if w.up.len() > 0 {
        let first = w.up.first();
        assert(w.up[0] == first);
        assert(w.up.contains(first));
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        assert((w.names)(first).up.len() > 0);
        assert forall|other: Ns| match #[trigger] Act::Serve(accept).label(w, other) {
            Some(label) => (w.names)(other).enabled(label),
            None => true,
        } by {}
    }
}

/// The rules can be kept with data on the wire: the client connects, the
/// server accepts, the client hears it and sends an event, which the server
/// reads, and the server sends an event that the client has yet to hear.
pub proof fn rules_allow_an_exchange()
    ensures
        exists|s: State| #[trigger] reachable(s) && {
            &&& s.client.wire is Connected
            &&& s.served == 1
            &&& s.down.len() == 1
        },
{
    let s0 = State::new();
    assert(run(Seq::<Label>::empty()) == Some(s0));
    assert(reachable(s0));
    let s1 = s0.next(Label::Connect(1));
    reaches(s0, Label::Connect(1));
    let s2 = s1.next(Label::Write(0));
    reaches(s1, Label::Write(0));
    let s3 = s2.next(Label::Serve { accept: true });
    reaches(s2, Label::Serve { accept: true });
    let s4 = s3.next(Label::Deliver(1));
    reaches(s3, Label::Deliver(1));
    let s5 = s4.next(Label::Emit(Kind::Event));
    reaches(s4, Label::Emit(Kind::Event));
    let s6 = s5.next(Label::Write(0));
    reaches(s5, Label::Write(0));
    let s7 = s6.next(Label::Serve { accept: true });
    reaches(s6, Label::Serve { accept: true });
    let s8 = s7.next(Label::Push);
    reaches(s7, Label::Push);
    assert(s8.client.wire is Connected && s8.served == 1 && s8.down.len() == 1);
}

} // verus!
