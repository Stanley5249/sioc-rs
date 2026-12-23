//! What every reachable state of a [`State`] satisfies, for the proofs of
//! `rules.rs`.

use vstd::prelude::*;

use super::client::{Kind, Wire, stays};
use super::session::{Down, Label, Member, Msg, State, Up};

verus! {

impl State {
    /// No socket at or above this one is on its way as a leftover.
    pub open spec fn limit(self) -> int {
        match self.client.socket {
            Some(s) => s as int,
            None => self.last + 1,
        }
    }

    pub open spec fn msgs_of(self, s: u64, end: int) -> bool {
        forall|i| 0 <= i < end ==> (#[trigger] self.up[i]) is Msg && self.up[i]->Msg_0.socket == s
    }

    /// Left over from earlier sockets, which the current one ignores.
    pub open spec fn stale(self, limit: int, end: int) -> bool {
        forall|i| 0 <= i < end ==> {
            let packet = #[trigger] self.down[i];
            packet.socket() < limit && (packet is Event || packet is Disconnect)
        }
    }

    /// The server has nothing of the name but messages to ignore.
    pub open spec fn free(self, end: int) -> bool {
        ||| self.member is Absent && end == 0
        ||| self.member is Ended && forall|i| 0 <= i < end ==> (#[trigger] self.up[i]) is Msg
    }

    /// The rest of a confirmed connection, from `start`.
    pub open spec fn live(self, start: int) -> bool {
        let end = self.down.len() as int;
        ||| {
            &&& self.member == Member::Joined(self.owner)
            &&& forall|i| start <= i < end ==> #[trigger] self.down[i] == Down::Event(self.owner)
        }
        ||| {
            &&& self.member is Ended
            &&& start < end && self.down[end - 1] == Down::Disconnect(self.owner)
            &&& forall|i| start <= i < end - 1 ==> #[trigger] self.down[i] == Down::Event(self.owner)
        }
    }

    /// CONNECT, its refusal or its confirmation is on the way.
    pub open spec fn asking(self) -> bool {
        let (up, down) = (self.up.len() as int, self.down.len() as int);
        ||| {
            &&& up > 0 && self.up[up - 1] == Up::Connect(self.owner)
            &&& self.free(up - 1)
            &&& self.stale(self.owner as int, down)
        }
        ||| {
            &&& up == 0 && self.member is Absent
            &&& down > 0 && self.down[down - 1] == Down::Refuse(self.owner)
            &&& self.stale(self.owner as int, down - 1)
        }
        ||| up == 0 && exists|k| self.confirms(k)
    }

    pub open spec fn confirms(self, k: int) -> bool {
        &&& 0 <= k < self.down.len() && self.down[k] == Down::Connect(self.owner)
        &&& self.stale(self.owner as int, k)
        &&& self.live(k + 1)
    }

    /// DISCONNECT is on its way or with the server.
    pub open spec fn leaving(self) -> bool {
        let up = self.up.len() as int;
        ||| up == 0 && (self.member is Done || self.member is Leaving)
        ||| {
            &&& up > 0 && self.up[up - 1] is Disconnect
            &&& match self.member {
                Member::Ended => forall|i| 0 <= i < up - 1 ==> (#[trigger] self.up[i]) is Msg,
                Member::Joined(s) => s < self.limit() && self.msgs_of(s, up - 1),
                _ => false,
            }
        }
    }

    /// What the wire state means for the queues and the server.
    pub open spec fn phase(self) -> bool {
        let (up, down) = (self.up.len() as int, self.down.len() as int);
        match self.client.wire {
            Wire::Idle => self.free(up) && self.stale(self.limit(), down),
            Wire::Connecting => self.client.socket == Some(self.owner) && self.asking(),
            Wire::Abandoned => self.owner < self.limit() && self.asking(),
            Wire::Connected(connection) => {
                &&& self.client.socket == Some(self.owner) && connection == self.connection
                &&& self.msgs_of(self.owner, up) && self.live(0)
            },
            Wire::Flushing(rest) => {
                &&& self.owner < self.limit()
                &&& self.msgs_of(self.owner, up) && self.live(0)
                &&& forall|i| 0 <= i < rest.len() ==> (#[trigger] rest[i]).socket == self.owner
            },
            Wire::Disconnecting(_) => self.leaving() && self.stale(self.limit(), down),
        }
    }

    pub open spec fn rest(self) -> Seq<Msg> {
        match self.client.wire {
            Wire::Flushing(rest) => rest,
            _ => Seq::empty(),
        }
    }

    /// Accepted packets keep their order on the way.
    pub open spec fn ordered(self) -> bool {
        let (up, rest, unsent) = (self.up, self.rest(), self.client.unsent);
        &&& self.served <= self.accepted
        &&& forall|i| 0 <= i < up.len() && #[trigger] up[i] is Msg
            ==> self.served <= up[i]->Msg_0.number < self.accepted
        &&& forall|i| 0 <= i < rest.len() ==> self.served <= (#[trigger] rest[i]).number < self.accepted
        &&& forall|i| 0 <= i < unsent.len() ==> self.served <= (#[trigger] unsent[i]).0.number < self.accepted
        &&& forall|i, j| 0 <= i < j < up.len() && #[trigger] up[i] is Msg && #[trigger] up[j] is Msg
            ==> up[i]->Msg_0.number < up[j]->Msg_0.number
        &&& forall|i, j| 0 <= i < j < rest.len() ==> (#[trigger] rest[i]).number < (#[trigger] rest[j]).number
        &&& forall|i, j| 0 <= i < j < unsent.len()
            ==> (#[trigger] unsent[i]).0.number < (#[trigger] unsent[j]).0.number
        &&& forall|i, j| 0 <= i < up.len() && 0 <= j < rest.len() && #[trigger] up[i] is Msg
            ==> up[i]->Msg_0.number < (#[trigger] rest[j]).number
        &&& forall|i, j| 0 <= i < up.len() && 0 <= j < unsent.len() && #[trigger] up[i] is Msg
            ==> up[i]->Msg_0.number < (#[trigger] unsent[j]).0.number
        &&& forall|i, j| 0 <= i < rest.len() && 0 <= j < unsent.len()
            ==> (#[trigger] rest[i]).number < (#[trigger] unsent[j]).0.number
    }

    /// Replies are for the current connection, and events for any.
    pub open spec fn answers(self) -> bool {
        let (up, rest, unsent) = (self.up, self.rest(), self.client.unsent);
        &&& forall|i| 0 <= i < unsent.len() ==> {
            let (msg, kind) = #[trigger] unsent[i];
            &&& self.client.socket == Some(msg.socket)
            &&& msg.to == if kind is Reply { Some(self.connection) } else { None }
        }
        &&& forall|i| 0 <= i < rest.len() ==> (#[trigger] rest[i]).to is Some ==> rest[i].to == Some(self.connection)
        &&& self.member is Joined ==> forall|i| 0 <= i < up.len() && #[trigger] up[i] is Msg
            ==> up[i]->Msg_0.to is Some ==> up[i]->Msg_0.to == Some(self.connection)
    }

    /// How many packets are on their way to the server, if nothing went wrong.
    pub open spec fn under_way(self) -> int {
        if self.up.len() > 0 && !(self.up.last() is Msg) { self.up.len() - 1 } else { self.up.len() as int }
    }

    /// Without trouble, exactly the packets from `served` on are still here.
    pub open spec fn complete(self) -> bool {
        let (up, rest, unsent) = (self.up, self.rest(), self.client.unsent);
        let way = self.served + self.under_way();
        &&& !(self.member is Ended)
        &&& forall|i| 0 <= i < self.down.len() ==> !(#[trigger] self.down[i] is Refuse || self.down[i] is Disconnect)
        &&& forall|i| 0 <= i < up.len() && #[trigger] up[i] is Msg ==> up[i]->Msg_0.number == self.served + i
        &&& forall|i| 0 <= i < rest.len() ==> (#[trigger] rest[i]).number == way + i
        &&& forall|i| 0 <= i < unsent.len() ==> (#[trigger] unsent[i]).0.number == way + rest.len() + i
        &&& self.accepted == way + rest.len() + unsent.len()
    }

    pub open spec fn inv(self) -> bool {
        &&& self.client.valid()
        &&& self.client.socket is Some ==> self.client.socket->0 <= self.last
        &&& self.owner <= self.last
        &&& self.phase()
        &&& self.ordered()
        &&& self.answers()
        &&& self.calm ==> self.complete()
    }
}

pub proof fn inv_init()
    ensures
        State::new().inv(),
{
}

/// Dropping replies keeps the rest in order.
pub proof fn kept(unsent: Seq<(Msg, Kind)>)
    requires
        forall|i, j| 0 <= i < j < unsent.len()
            ==> (#[trigger] unsent[i]).0.number < (#[trigger] unsent[j]).0.number,
    ensures
        ({
            let left = unsent.filter(stays());
            &&& forall|i| 0 <= i < left.len() ==> unsent.contains(#[trigger] left[i]) && !(left[i].1 is Reply)
            &&& forall|i, j| 0 <= i < j < left.len()
                ==> (#[trigger] left[i]).0.number < (#[trigger] left[j]).0.number
        }),
    decreases unsent.len(),
{
    reveal(Seq::filter);
    if unsent.len() > 0 {
        let before = unsent.drop_last();
        kept(before);
        assert forall|item| before.contains(item) implies unsent.contains(item) && item.0.number < unsent.last().0.number by {
            let i = choose|i| 0 <= i < before.len() && before[i] == item;
            assert(unsent[i] == item);
        }
    }
}

proof fn step_connect(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Connect,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    if exists|k| s.confirms(k) {
        assert(next.confirms(choose|k| s.confirms(k)));
    }
}

proof fn step_emit(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Emit,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    if exists|k| s.confirms(k) {
        assert(next.confirms(choose|k| s.confirms(k)));
    }
}

proof fn step_leave(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Leave,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    if exists|k| s.confirms(k) {
        assert(next.confirms(choose|k| s.confirms(k)));
    }
}

proof fn step_write(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Write,
    ensures
        s.next(label).inv(),
{
    hide(State::phase);
    hide(State::ordered);
    hide(State::answers);
    hide(State::complete);
    let next = s.next(label);
    assert(next.phase()) by { reveal(State::phase); reveal(State::answers); }
    assert(next.ordered()) by { reveal(State::ordered); }
    assert(next.answers()) by { reveal(State::phase); reveal(State::answers); }
    assert(next.calm ==> next.complete()) by { reveal(State::phase); reveal(State::complete); }
}

proof fn step_deliver(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Deliver,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    if exists|k| s.confirms(k) {
        let k = choose|k| s.confirms(k);
        assert(k > 0 ==> next.confirms(k - 1));
    }
}

proof fn step_receipt(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Receipt,
    ensures
        s.next(label).inv(),
{
}

proof fn step_lose(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Lose,
    ensures
        s.next(label).inv(),
{
    kept(s.client.unsent);
}

proof fn step_serve(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Serve,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    assert(next.down.len() > 0 ==> next.confirms(next.down.len() - 1) || !(s.up.first() is Connect) || !label->accept);
}

proof fn step_forget(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Forget,
    ensures
        s.next(label).inv(),
{
}

proof fn step_kick(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Kick,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    if exists|k| s.confirms(k) {
        assert(next.confirms(choose|k| s.confirms(k)));
    }
}

proof fn step_push(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        label is Push,
    ensures
        s.next(label).inv(),
{
    let next = s.next(label);
    if exists|k| s.confirms(k) {
        assert(next.confirms(choose|k| s.confirms(k)));
    }
}

pub proof fn inv_next(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
    ensures
        s.next(label).inv(),
{
    match label {
        Label::Connect(_) => step_connect(s, label),
        Label::Emit(_) => step_emit(s, label),
        Label::Leave => step_leave(s, label),
        Label::Write(_) => step_write(s, label),
        Label::Deliver(_) => step_deliver(s, label),
        Label::Receipt(_) => step_receipt(s, label),
        Label::Lose => step_lose(s, label),
        Label::Serve { .. } => step_serve(s, label),
        Label::Forget => step_forget(s, label),
        Label::Kick => step_kick(s, label),
        Label::Push => step_push(s, label),
    }
}

} // verus!
