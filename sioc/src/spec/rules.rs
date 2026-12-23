//! The rules of `docs/spec.md` as theorems about [`State`].

use vstd::prelude::*;

use super::client::{Kind, Wire, stays};
use super::invariant::{inv_init, inv_next, kept};
use super::session::{Down, Label, Member, Msg, State, Up};

verus! {

/// The state after a run, or `None` if the run is impossible.
pub open spec fn run(labels: Seq<Label>) -> Option<State>
    decreases labels.len(),
{
    if labels.len() == 0 {
        Some(State::new())
    } else {
        match run(labels.drop_last()) {
            Some(s) if s.enabled(labels.last()) => Some(s.next(labels.last())),
            _ => None,
        }
    }
}

pub open spec fn reachable(s: State) -> bool {
    exists|labels| run(labels) == Some(s)
}

proof fn holds(labels: Seq<Label>)
    ensures
        run(labels) is Some ==> run(labels)->0.inv(),
    decreases labels.len(),
{
    if labels.len() == 0 {
        inv_init();
    } else {
        holds(labels.drop_last());
        let before = run(labels.drop_last());
        if before is Some && before->0.enabled(labels.last()) {
            inv_next(before->0, labels.last());
        }
    }
}

proof fn inv(s: State)
    requires
        reachable(s),
    ensures
        s.inv(),
{
    holds(choose|labels| run(labels) == Some(s));
}

/// P1, P2, C1, C2 and C3: what the server may rely on. It either ended the name
/// a moment ago, or everything it gets fits the socket it knows.
pub proof fn server_gets_what_fits(s: State)
    requires
        reachable(s),
        s.up.len() > 0,
    ensures
        match s.up.first() {
            Up::Connect(_) => s.member is Absent || s.member is Ended,
            Up::Msg(msg) => s.member is Ended || {
                &&& s.member == Member::Joined(msg.socket)
                &&& msg.to is Some ==> msg.to == Some(s.connection)
            },
            Up::Disconnect => s.member is Ended || s.member is Joined,
        },
{
    inv(s);
}

/// P2 and A6: a socket only gets, and is only ended by, what the server meant
/// for it, even if the name had other sockets before.
pub proof fn socket_gets_its_own(s: State, connection: u64)
    requires
        reachable(s),
        s.enabled(Label::Deliver(connection)),
        s.client.passes(s.down.first().kind())
            || s.next(Label::Deliver(connection)).client.socket != s.client.socket,
    ensures
        s.client.socket == Some(s.down.first().socket()),
{
    inv(s);
}

/// A2: whatever the server gets next was accepted after all that it got before,
/// so it sees the order of `emit` and nothing twice.
pub proof fn in_order_at_most_once(s: State, label: Label)
    requires
        reachable(s),
        s.enabled(label),
    ensures
        s.next(label).served >= s.served,
        label is Serve && s.up.first() is Msg ==> {
            let number = s.up.first()->Msg_0.number;
            s.served <= number < s.next(label).served && number < s.accepted
        },
{
    inv(s);
}

/// Where a packet can be between the application and the server.
pub open spec fn pending(s: State, number: nat) -> bool {
    ||| exists|i| 0 <= i < s.client.unsent.len() && (#[trigger] s.client.unsent[i]).0.number == number
    ||| s.client.wire is Flushing && exists|i|
        0 <= i < s.client.wire->Flushing_0.len() && (#[trigger] s.client.wire->Flushing_0[i]).number == number
    ||| exists|i| 0 <= i < s.up.len() && #[trigger] s.up[i] is Msg && s.up[i]->Msg_0.number == number
}

/// A4: without a failure, a server that ends the name or an early `disconnect`,
/// the server gets every packet, and gets it while the socket is joined.
pub proof fn nothing_lost(s: State)
    requires
        reachable(s),
        s.calm,
    ensures
        forall|number| s.served <= number < s.accepted ==> pending(s, number),
        s.up.len() > 0 && s.up.first() is Msg ==> s.up.first()->Msg_0.number == s.served && s.member is Joined,
{
    inv(s);
    let way = s.served + s.under_way();
    assert forall|number| s.served <= number < s.accepted implies pending(s, number) by {
        if number < way {
            assert(s.up[number - s.served] is Msg);
        } else if number < way + s.rest().len() {
            assert(s.rest()[number - way].number == number);
        } else {
            assert(s.client.unsent[number - way - s.rest().len()].0.number == number);
        }
    }
}

/// A3: a lost connection keeps the events that never left, in order, and drops
/// the replies.
pub proof fn events_survive(s: State)
    requires
        reachable(s),
    ensures
        ({
            let (old, new) = (s.client.unsent, s.next(Label::Lose).client.unsent);
            &&& s.next(Label::Lose).client.socket == s.client.socket
            &&& forall|item| #[trigger] new.contains(item) <==> old.contains(item) && !(item.1 is Reply)
            &&& forall|i, j| 0 <= i < j < new.len()
                ==> (#[trigger] new[i]).0.number < (#[trigger] new[j]).0.number
        }),
{
    inv(s);
    kept(s.client.unsent);
    let (old, new) = (s.client.unsent, s.next(Label::Lose).client.unsent);
    assert forall|item| old.contains(item) && !(item.1 is Reply) implies #[trigger] new.contains(item) by {
        s.client.unsent.lemma_filter_contains(stays(), old.index_of(item));
    }
}

/// Steps that follow without anyone asking for more.
pub open spec fn progress(s: State, label: Label) -> bool {
    s.enabled(label) && match label {
        Label::Write(_) | Label::Deliver(_) | Label::Serve { .. } | Label::Forget => true,
        Label::Receipt(receipt) => s.acknowledges(receipt),
        _ => false,
    }
}

pub open spec fn work(s: State) -> int {
    let waits = s.client.socket is Some && !(s.client.wire is Connecting || s.client.wire is Connected);
    4 * s.client.unsent.len() + 3 * s.up.len() + s.down.len() + (match s.client.wire {
        Wire::Abandoned => 4,
        Wire::Flushing(rest) => 4 + 4 * rest.len(),
        _ => 0,
    }) + (if waits { 4int } else { 0 }) + (match s.member {
        Member::Leaving(_) => 2int,
        Member::Done => 1,
        _ => 0,
    })
}

/// A8: progress runs out, in any order and for any queue.
pub proof fn progress_ends(s: State, label: Label)
    requires
        reachable(s),
        progress(s, label),
    ensures
        0 <= work(s.next(label)) < work(s),
{
    inv(s);
}

/// P1, A8: once no progress is left, everything accepted has arrived, and both
/// sides agree on who is connected.
pub proof fn settled(s: State)
    requires
        reachable(s),
        s.connection < u64::MAX,
        forall|label| !progress(s, label),
    ensures
        s.up.len() == 0 && s.down.len() == 0 && s.client.unsent.len() == 0,
        s.calm ==> s.served == s.accepted,
        match s.client.socket {
            Some(socket) => s.client.wire is Connected && s.member == Member::Joined(socket),
            None => s.client.wire is Idle && (s.member is Absent || s.member is Ended),
        },
{
    inv(s);
    assert(!progress(s, Label::Write(0)));
    assert(!progress(s, Label::Deliver(u64::MAX)));
    assert(!progress(s, Label::Serve { accept: true }));
    assert(!progress(s, Label::Forget));
    if s.client.wire is Disconnecting {
        assert(!progress(s, Label::Receipt(s.client.wire->Disconnecting_0)));
    }
}

/// Every name of a client goes through a run of its own, because a step of the
/// client changes each name as one of its own steps would, or not at all.
pub open spec fn together(old: spec_fn(Seq<char>) -> State, new: spec_fn(Seq<char>) -> State) -> bool {
    forall|ns| #[trigger] new(ns) == old(ns)
        || exists|label| #[trigger] old(ns).enabled(label) && new(ns) == old(ns).next(label)
}

pub proof fn each_name(old: spec_fn(Seq<char>) -> State, new: spec_fn(Seq<char>) -> State, ns: Seq<char>)
    requires
        reachable(old(ns)),
        together(old, new),
    ensures
        reachable(new(ns)),
{
    if new(ns) != old(ns) {
        let label = choose|label| #[trigger] old(ns).enabled(label) && new(ns) == old(ns).next(label);
        let labels = choose|labels| run(labels) == Some(old(ns));
        assert(labels.push(label).drop_last() =~= labels);
        assert(run(labels.push(label)) == Some(new(ns)));
    }
}

} // verus!
