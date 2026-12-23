//! The packets behind the numbers of the model. Each change of a client gives
//! the same with a [`Msg`] as with the packet that it stands for.

use vstd::prelude::*;

use super::client::{Client, In, Kind, Out, Wire, stays};
use super::rules::{inv, reachable};
use super::session::{Msg, State};

verus! {

pub(crate) open spec fn packet<M>(log: Seq<M>) -> spec_fn(Msg) -> M {
    |msg: Msg| log[msg.number as int]
}

pub(crate) open spec fn entry<M>(log: Seq<M>) -> spec_fn((Msg, Kind)) -> (M, Kind) {
    |item: (Msg, Kind)| (log[item.0.number as int], item.1)
}

/// The client of the model with its real packets.
pub(crate) open spec fn filled<M>(client: Client<Msg>, log: Seq<M>) -> Client<M> {
    Client {
        socket: client.socket,
        unsent: client.unsent.map_values(entry(log)),
        wire: match client.wire {
            Wire::Idle => Wire::Idle,
            Wire::Connecting => Wire::Connecting,
            Wire::Connected(connection) => Wire::Connected(connection),
            Wire::Abandoned => Wire::Abandoned,
            Wire::Flushing(rest) => Wire::Flushing(rest.map_values(packet(log))),
            Wire::Disconnecting(receipt) => Wire::Disconnecting(receipt),
        },
    }
}

pub(crate) broadcast proof fn new_filled<M>(log: Seq<M>)
    ensures
        #[trigger] filled(Client::new(), log) == Client::<M>::new(),
{
    assert(filled(Client::new(), log).unsent =~= Seq::empty());
}

pub(crate) proof fn new_from_filled<M>(client: Client<Msg>, log: Seq<M>)
    requires
        filled(client, log) == Client::<M>::new(),
    ensures
        client == Client::<Msg>::new(),
{
    assert(filled(client, log).unsent.len() == 0);
    assert(client.unsent =~= Seq::empty());
}

pub(crate) proof fn kept_filled<M>(items: Seq<(Msg, Kind)>, log: Seq<M>)
    ensures
        items.filter(stays()).map_values(entry(log)) == items.map_values(entry(log)).filter(stays()),
    decreases items.len(),
{
    reveal(Seq::filter);
    if items.len() > 0 {
        kept_filled(items.drop_last(), log);
        assert(items.map_values(entry(log)).drop_last() =~= items.drop_last().map_values(entry(log)));
    }
    assert(items.filter(stays()).map_values(entry(log)) =~= items.map_values(entry(log)).filter(stays()));
}

pub(crate) broadcast proof fn lose_filled<M>(client: Client<Msg>, log: Seq<M>)
    ensures
        #[trigger] filled(client.lose(), log) == filled(client, log).lose(),
{
    kept_filled(client.unsent, log);
}

pub(crate) broadcast proof fn leave_filled<M>(client: Client<Msg>, log: Seq<M>)
    ensures
        #[trigger] filled(client.leave(), log) == filled(client, log).leave(),
{
    let first = |item: (Msg, Kind)| item.0;
    let firsts = |item: (M, Kind)| item.0;
    assert(client.unsent.map_values(first).map_values(packet(log))
        =~= client.unsent.map_values(entry(log)).map_values(firsts));
    assert(filled(client.leave(), log).unsent =~= filled(client, log).leave().unsent);
}

pub(crate) broadcast proof fn connect_filled<M>(client: Client<Msg>, log: Seq<M>, id: u64)
    ensures
        #[trigger] filled(client.connect(id), log) == filled(client, log).connect(id),
{
    assert(filled(client.connect(id), log).unsent =~= Seq::empty());
}

pub(crate) broadcast proof fn receive_filled<M>(client: Client<Msg>, log: Seq<M>, packet: In, connection: u64)
    ensures
        #[trigger] filled(client.receive(packet, connection), log) == filled(client, log).receive(packet, connection),
{
    new_filled(log);
    assert(filled(Client { wire: Wire::Flushing(Seq::empty()), ..client }, log).wire->Flushing_0 =~= Seq::<M>::empty());
}

pub(crate) proof fn accept_filled<M>(client: Client<Msg>, log: Seq<M>, msg: Msg, message: M, kind: Kind)
    requires
        msg.number == log.len(),
        forall|i| 0 <= i < client.unsent.len() ==> (#[trigger] client.unsent[i]).0.number < log.len(),
        client.wire is Flushing ==> forall|i| 0 <= i < client.wire->Flushing_0.len()
            ==> (#[trigger] client.wire->Flushing_0[i]).number < log.len(),
    ensures
        filled(client.accept(msg, kind), log.push(message)) == filled(client, log).accept(message, kind),
{
    let (new, old) = (filled(client.accept(msg, kind), log.push(message)), filled(client, log).accept(message, kind));
    assert(new.unsent =~= old.unsent);
    if client.wire is Flushing {
        assert(new.wire->Flushing_0 =~= old.wire->Flushing_0);
    }
}

pub(crate) proof fn write_filled<M>(client: Client<Msg>, log: Seq<M>, receipt: u64)
    requires
        client.ready(),
    ensures
        filled(client.write(receipt).0, log) == filled(client, log).write(receipt).0,
        filled(client, log).write(receipt).1 == match client.write(receipt).1 {
            Out::Connect => Out::Connect,
            Out::Message(msg) => Out::Message(log[msg.number as int]),
            Out::Disconnect(receipt) => Out::Disconnect(receipt),
        },
{
    assert(filled(client.write(receipt).0, log).unsent =~= filled(client, log).write(receipt).0.unsent);
    if client.wire is Flushing && client.wire->Flushing_0.len() > 0 {
        assert(filled(client.write(receipt).0, log).wire->Flushing_0
            =~= filled(client, log).write(receipt).0.wire->Flushing_0);
    }
}

/// The client only holds packets that it accepted.
pub(crate) proof fn numbered(s: State)
    requires
        reachable(s),
    ensures
        forall|i| 0 <= i < s.client.unsent.len() ==> (#[trigger] s.client.unsent[i]).0.number < s.accepted,
        s.client.wire is Flushing ==> forall|i| 0 <= i < s.client.wire->Flushing_0.len()
            ==> (#[trigger] s.client.wire->Flushing_0[i]).number < s.accepted,
{
    inv(s);
    assert(s.rest() == match s.client.wire {
        Wire::Flushing(rest) => rest,
        _ => Seq::empty(),
    });
}

} // verus!
