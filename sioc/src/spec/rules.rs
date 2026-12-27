//! The rules of `docs/spec.md` as theorems about [`State`].

use vstd::prelude::*;

use super::client::{Kind, Out, Wire, stays};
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

pub proof fn inv(s: State)
    requires
        reachable(s),
    ensures
        s.inv(),
{
    holds(choose|labels| run(labels) == Some(s));
}

pub proof fn reaches(s: State, label: Label)
    requires
        reachable(s),
        s.enabled(label),
    ensures
        reachable(s.next(label)),
{
    let labels = choose|labels| run(labels) == Some(s);
    assert(labels.push(label).drop_last() =~= labels);
    assert(run(labels.push(label)) == Some(s.next(label)));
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

/// The premise of `early_receipt` occurs in a legal run. The first socket
/// leaves, the server reads DISCONNECT and a second socket asks to connect.
pub proof fn reuse_can_wait() -> (waiting: State)
    ensures
        reachable(waiting),
        waiting.member is Leaving,
        waiting.acknowledges(1),
        waiting.client.socket == Some(2u64),
{
    let start = State::new();
    assert(run(Seq::empty()) == Some(start));
    assert(reachable(start));
    reaches(start, Label::Connect(1));
    let first = start.next(Label::Connect(1));
    reaches(first, Label::Write(0));
    let sent = first.next(Label::Write(0));
    reaches(sent, Label::Serve);
    let asking = sent.next(Label::Serve);
    let answer = Label::Answer { accept: true };
    reaches(asking, answer);
    let joined = asking.next(answer);
    reaches(joined, Label::Deliver(1));
    let connected = joined.next(Label::Deliver(1));
    reaches(connected, Label::Leave);
    let closing = connected.next(Label::Leave);
    reaches(closing, Label::Write(1));
    let sent = closing.next(Label::Write(1));
    reaches(sent, Label::Serve);
    let leaving = sent.next(Label::Serve);
    reaches(leaving, Label::Connect(2));
    leaving.next(Label::Connect(2))
}

/// Forget changes only the server. No predicate on the local state and
/// transport receipt can decide whether R1 permits that receipt.
pub proof fn receipt_cannot_decide(decide: spec_fn(super::client::Client<Msg>, u64) -> bool)
    ensures
        exists|s: State| reachable(s) && s.acknowledges(1)
            && #[trigger] decide(s.client, 1) != s.enabled(Label::Receipt(1)),
{
    let waiting = reuse_can_wait();
    reaches(waiting, Label::Forget);
    let done = waiting.next(Label::Forget);
    assert(done.client == waiting.client && done.up == waiting.up && done.down == waiting.down);
    let witness = if decide(waiting.client, 1) { waiting } else { done };
    assert(reachable(witness) && witness.acknowledges(1)
        && decide(witness.client, 1) != witness.enabled(Label::Receipt(1)));
}

/// C1: a transport receipt can release CONNECT while the server still
/// holds the name. Compare the two orders when the server finishes before
/// it handles the next CONNECT. Keep the real server state on the early path.
pub proof fn early_receipt(s: State, receipt: u64, next: u64)
    requires
        reachable(s),
        s.member is Leaving,
        s.acknowledges(receipt),
        s.client.socket is Some,
    ensures
        !s.enabled(Label::Receipt(receipt)),
        !s.client.ready(),
        ({
            let early = State { client: s.client.processed(receipt), ..s };
            let written = early.next(Label::Write(next));
            let ordered = s.next(Label::Forget).next(Label::Receipt(receipt)).next(Label::Write(next));
            &&& early.enabled(Label::Write(next))
            &&& written.member is Leaving
            &&& written.up == seq![Up::Connect(s.client.socket->0)]
            &&& !reachable(written)
            &&& reachable(ordered)
            &&& ordered == State { member: Member::Absent, ..written }
        }),
{
    inv(s);
    let early = State { client: s.client.processed(receipt), ..s };
    let written = early.next(Label::Write(next));
    assert(s.up.len() == 0);
    assert(written.up =~= seq![Up::Connect(s.client.socket->0)]);
    if reachable(written) {
        server_gets_what_fits(written);
    }
    reaches(s, Label::Forget);
    let done = s.next(Label::Forget);
    reaches(done, Label::Receipt(receipt));
    reaches(done.next(Label::Receipt(receipt)), Label::Write(next));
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

/// A2: whatever leaves next was accepted after all that left before, on any
/// connection, and so was what the server gets next.
pub proof fn in_order_at_most_once(s: State, label: Label)
    requires
        reachable(s),
        s.enabled(label),
    ensures
        s.next(label).sent >= s.sent,
        s.next(label).served >= s.served,
        label is Write ==> match s.client.write(label->Write_0).1 {
            Out::Message(msg) => s.sent <= msg.number < s.next(label).sent,
            _ => true,
        },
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
        Label::Write(_) | Label::Deliver(_) | Label::Serve | Label::Answer { .. } | Label::Forget => true,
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
        Member::Asking(_) => 2int,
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
    assert(!progress(s, Label::Serve));
    assert(!progress(s, Label::Answer { accept: true }));
    assert(!progress(s, Label::Forget));
    if s.client.wire is Disconnecting {
        assert(!progress(s, Label::Receipt(s.client.wire->Disconnecting_0)));
    }
}

} // verus!
