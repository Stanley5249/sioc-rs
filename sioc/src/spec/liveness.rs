//! What must happen in the end, however busy the application and the server
//! are. For each goal, one [`Duty`] always brings it closer and nothing but a
//! lost connection moves it away.

use vstd::prelude::*;

use super::client::Wire;
use super::invariant::{inv_init, inv_next};
use super::rules::pending;
use super::session::{Down, Label, Member, State, Up};

verus! {

/// Work that the client, the network or the server owes.
pub enum Duty {
    /// The engine opens, the name gets its turn and the queue has room.
    Write,
    /// The application reads or drops the receivers that are full.
    Deliver,
    /// The server reads on, however much it sends.
    Serve,
    /// The server answers CONNECT.
    Answer,
    Forget,
    Receipt,
}

impl Duty {
    pub open spec fn is_owed(self, s: State) -> bool {
        match self {
            Duty::Write => s.client.ready(),
            Duty::Deliver => s.down.len() > 0,
            Duty::Serve => s.up.len() > 0,
            Duty::Answer => s.member is Asking,
            Duty::Forget => s.member is Leaving,
            Duty::Receipt => s.client.wire is Disconnecting && s.member is Done,
        }
    }

    pub open spec fn is_done(self, s: State, label: Label) -> bool {
        match self {
            Duty::Write => label is Write,
            Duty::Deliver => label is Deliver,
            Duty::Serve => label is Serve,
            Duty::Answer => label is Answer,
            Duty::Forget => label is Forget,
            Duty::Receipt => label is Receipt && s.acknowledges(label->Receipt_0),
        }
    }
}

/// An endless run. A step without a label belongs to another name.
pub struct Execution {
    pub states: spec_fn(nat) -> State,
    pub labels: spec_fn(nat) -> Option<Label>,
}

impl Execution {
    pub open spec fn legal(self) -> bool {
        &&& (self.states)(0) == State::new()
        &&& forall|i| match #[trigger] (self.labels)(i) {
            Some(label) => (self.states)(i).enabled(label)
                && (self.states)(i + 1) == (self.states)(i).next(label),
            None => (self.states)(i + 1) == (self.states)(i),
        }
    }

    /// Weak fairness: nobody owes the same work forever.
    pub open spec fn fair(self) -> bool {
        forall|duty: Duty, i: nat| #[trigger] self.will_answer(duty, i)
    }

    pub open spec fn will_answer(self, duty: Duty, i: nat) -> bool {
        exists|j| i <= j && #[trigger] self.answers(duty, j)
    }

    pub open spec fn loses(self, i: nat) -> bool {
        (self.labels)(i) == Some(Label::Lose)
    }

    pub open spec fn answers(self, duty: Duty, i: nat) -> bool {
        ||| !duty.is_owed((self.states)(i))
        ||| (self.labels)(i) is Some && duty.is_done((self.states)(i), (self.labels)(i)->0)
    }
}

pub enum Goal {
    /// The accepted packet with this number reaches the server, or is lost
    /// with its socket.
    Arrives(nat),
    /// The socket connects or ends.
    Connects,
    /// The name is free for the next socket.
    Released,
}

impl Goal {
    pub open spec fn reached(self, s: State) -> bool {
        match self {
            Goal::Arrives(number) => !pending(s, number),
            Goal::Connects => s.client.socket is None || s.client.wire is Connected,
            Goal::Released => s.client.wire is Idle || s.client.wire is Connecting || s.client.wire is Connected,
        }
    }
}

/// A legal run can owe the same CONNECT answer forever.
pub proof fn silent_server() -> (e: Execution)
    ensures
        e.legal(),
        !e.fair(),
        forall|i: nat| !#[trigger] e.loses(i),
        forall|i: nat| i >= 1 ==> !Goal::Connects.reached(#[trigger] (e.states)(i)),
        forall|i: nat| i >= 3 ==> Duty::Answer.is_owed(#[trigger] (e.states)(i)),
{
    let start = State::new();
    let requested = start.next(Label::Connect(1));
    let sent = requested.next(Label::Write(0));
    let waiting = sent.next(Label::Serve);
    let e = Execution {
        states: |i: nat| if i == 0 { start } else if i == 1 { requested }
            else if i == 2 { sent } else { waiting },
        labels: |i: nat| if i == 0 { Some(Label::Connect(1)) }
            else if i == 1 { Some(Label::Write(0)) }
            else if i == 2 { Some(Label::Serve) } else { None },
    };
    assert(e.legal());
    assert(!e.will_answer(Duty::Answer, 3));
    e
}

/// An infinite stream of incoming events can starve a continuously ready
/// write if the scheduler always chooses the read.
pub proof fn starved_write() -> (e: Execution)
    ensures
        e.legal(),
        !e.fair(),
        forall|i: nat| !#[trigger] e.loses(i),
        forall|i: nat| i >= 6 ==> Duty::Write.is_owed(#[trigger] (e.states)(i))
            && !Goal::Arrives(0).reached((e.states)(i)),
        forall|i: nat| i >= 6 ==> #[trigger] (e.labels)(i) ==
            Some(if i % 2 == 0 { Label::Push } else { Label::Deliver(1) }),
{
    let start = State::new();
    let requested = start.next(Label::Connect(1));
    let sent = requested.next(Label::Write(0));
    let asking = sent.next(Label::Serve);
    let joined = asking.next(Label::Answer { accept: true });
    let connected = joined.next(Label::Deliver(1));
    let emit = Label::Emit(super::client::Kind::Event);
    let queued = connected.next(emit);
    let incoming = queued.next(Label::Push);
    assert(queued.client.unsent[0].0.number == 0);
    assert(pending(queued, 0));
    assert(incoming.next(Label::Deliver(1)).down =~= queued.down);
    assert(incoming.next(Label::Deliver(1)) == queued);
    let e = Execution {
        states: |i: nat| if i == 0 { start } else if i == 1 { requested }
            else if i == 2 { sent } else if i == 3 { asking } else if i == 4 { joined }
            else if i == 5 { connected } else if i % 2 == 0 { queued } else { incoming },
        labels: |i: nat| Some(if i == 0 { Label::Connect(1) } else if i == 1 { Label::Write(0) }
            else if i == 2 { Label::Serve } else if i == 3 { Label::Answer { accept: true } }
            else if i == 4 { Label::Deliver(1) } else if i == 5 { emit }
            else if i % 2 == 0 { Label::Push } else { Label::Deliver(1) }),
    };
    assert(e.legal());
    assert(!e.will_answer(Duty::Write, 6));
    e
}

pub open spec fn answer_at(s: State, k: int) -> bool {
    0 <= k < s.down.len() && (s.down[k] is Connect || s.down[k] is Refuse)
}

pub open spec fn in_up(s: State, number: nat, k: int) -> bool {
    0 <= k < s.up.len() && s.up[k] is Msg && s.up[k]->Msg_0.number == number
}

pub open spec fn in_rest(s: State, number: nat, k: int) -> bool {
    0 <= k < s.rest().len() && s.rest()[k].number == number
}

pub open spec fn in_unsent(s: State, number: nat, k: int) -> bool {
    0 <= k < s.client.unsent.len() && s.client.unsent[k].0.number == number
}

/// How far the name is from a confirmed connection.
pub open spec fn distance(s: State) -> (nat, int) {
    let (up, down) = (s.up.len() as int, s.down.len() as int);
    let answer = if up > 0 {
        2 * up + down + 1
    } else if s.member is Asking {
        down + 2
    } else {
        1 + choose|k| answer_at(s, k)
    };
    match s.client.wire {
        Wire::Abandoned => (5, answer),
        Wire::Flushing(rest) => (4, rest.len() as int),
        Wire::Disconnecting(_) => (3, 3 * up + match s.member {
            Member::Leaving(_) => 2int,
            Member::Done => 1,
            _ => 0,
        }),
        Wire::Idle => (2, 0),
        Wire::Connecting => (1, answer),
        Wire::Connected(_) => (0, 0),
    }
}

/// Who brings the name closer to a confirmed connection.
pub open spec fn approach(s: State) -> Duty {
    if s.client.wire is Idle || s.client.wire is Flushing {
        Duty::Write
    } else if s.up.len() > 0 {
        Duty::Serve
    } else if s.member is Asking {
        Duty::Answer
    } else if !(s.client.wire is Disconnecting) {
        Duty::Deliver
    } else if s.member is Leaving {
        Duty::Forget
    } else {
        Duty::Receipt
    }
}

/// How many steps a packet waits for those before it, unless it waits for a
/// connection.
pub open spec fn place(s: State, number: nat) -> Option<int> {
    let up = s.up.len();
    if exists|k| in_up(s, number, k) {
        Some(1 + choose|k| in_up(s, number, k))
    } else if exists|k| in_rest(s, number, k) {
        Some(up + 2 + 2 * choose|k| in_rest(s, number, k))
    } else if s.client.wire is Connected {
        Some(up + 2 + 2 * choose|k| in_unsent(s, number, k))
    } else {
        None
    }
}

pub open spec fn plan(s: State, goal: Goal) -> ((nat, int), Duty) {
    match goal {
        Goal::Arrives(n) if place(s, n) is Some =>
            ((0, place(s, n)->0), if exists|k| in_up(s, n, k) { Duty::Serve } else { Duty::Write }),
        _ => (distance(s), approach(s)),
    }
}

pub open spec fn closer(new: (nat, int), old: (nat, int)) -> bool {
    new.0 < old.0 || new.0 == old.0 && new.1 < old.1
}

/// Where the answer is while the name waits for it.
proof fn answered(s: State)
    requires
        s.inv(),
        s.client.wire is Connecting || s.client.wire is Abandoned,
        s.up.len() == 0,
        !(s.member is Asking),
    ensures
        exists|k| answer_at(s, k),
        forall|j, k| answer_at(s, j) && answer_at(s, k) ==> j == k,
{
    if exists|k| s.confirms(k) {
        let k = choose|k| s.confirms(k);
        assert(answer_at(s, k));
    } else {
        assert(answer_at(s, s.down.len() - 1));
    }
}

proof fn approaches(s: State, label: Label)
    requires
        s.inv(),
        s.enabled(label),
        !(label is Lose),
        s.client.socket is Some || !(s.client.wire is Idle),
        !(s.client.wire is Connected),
    ensures
        ({
            let next = s.next(label);
            ||| closer(distance(next), distance(s))
            ||| distance(next) == distance(s) && approach(next) == approach(s) && !approach(s).is_done(s, label)
            ||| next.client.is_over()
            ||| label is Leave && s.client.wire is Connecting
        }),
{
    let next = s.next(label);
    inv_next(s, label);
    let waits = |s: State| (s.client.wire is Connecting || s.client.wire is Abandoned) && s.up.len() == 0
        && !(s.member is Asking);
    if waits(s) {
        answered(s);
        let k = choose|k| answer_at(s, k);
        assert(answer_at(next, k) || answer_at(next, k - 1) || !waits(next));
    }
    if waits(next) {
        answered(next);
    }
}

/// A packet is in one place.
proof fn placed(s: State, n: nat)
    requires
        s.inv(),
    ensures
        forall|j, k| in_up(s, n, j) && in_up(s, n, k) ==> j == k,
        forall|j, k| in_rest(s, n, j) && in_rest(s, n, k) ==> j == k,
        forall|j, k| in_unsent(s, n, j) && in_unsent(s, n, k) ==> j == k,
        forall|j, k| !(in_up(s, n, j) && in_rest(s, n, k)),
        forall|j, k| !(in_up(s, n, j) && in_unsent(s, n, k)),
        forall|j, k| !(in_rest(s, n, j) && in_unsent(s, n, k)),
        pending(s, n) ==> exists|k| in_up(s, n, k) || in_rest(s, n, k) || in_unsent(s, n, k),
        forall|k| in_up(s, n, k) || in_rest(s, n, k) || in_unsent(s, n, k) ==> pending(s, n),
        pending(s, n) ==> s.served <= n < s.accepted,
{
    if pending(s, n) {
        if exists|i| 0 <= i < s.client.unsent.len() && (#[trigger] s.client.unsent[i]).0.number == n {
            let i = choose|i| 0 <= i < s.client.unsent.len() && (#[trigger] s.client.unsent[i]).0.number == n;
            assert(in_unsent(s, n, i));
        } else if exists|i| 0 <= i < s.up.len() && #[trigger] s.up[i] is Msg && s.up[i]->Msg_0.number == n {
            let i = choose|i| 0 <= i < s.up.len() && #[trigger] s.up[i] is Msg && s.up[i]->Msg_0.number == n;
            assert(in_up(s, n, i));
        } else {
            let i = choose|i| 0 <= i < s.rest().len() && (#[trigger] s.rest()[i]).number == n;
            assert(in_rest(s, n, i));
        }
    }
}

proof fn moves(s: State, label: Label, n: nat)
    requires
        s.inv(),
        s.enabled(label),
        !(label is Lose),
        pending(s, n),
        place(s, n) is Some,
    ensures
        ({
            let (next, goal) = (s.next(label), Goal::Arrives(n));
            ||| !pending(next, n)
            ||| place(next, n) is Some && closer(plan(next, goal).0, plan(s, goal).0)
            ||| plan(next, goal) == plan(s, goal) && !plan(s, goal).1.is_done(s, label)
        }),
{
    hide(State::phase);
    hide(State::ordered);
    hide(State::answers);
    hide(State::complete);
    let next = s.next(label);
    inv_next(s, label);
    placed(s, n);
    placed(next, n);
    let up = s.up.len() as int;
    assert(!(label is Write) ==> forall|j| in_up(next, n, j) ==> in_up(s, n, j) || in_up(s, n, j + 1));
    if exists|k| in_up(s, n, k) {
        let k = choose|k| in_up(s, n, k);
        if label is Serve {
            assert(if k == 0 { next.served > n } else { in_up(next, n, k - 1) });
        } else {
            assert(in_up(next, n, k));
        }
    } else if exists|k| in_rest(s, n, k) {
        let k = choose|k| in_rest(s, n, k);
        if label is Write {
            assert(if k == 0 { in_up(next, n, up) } else { in_rest(next, n, k - 1) });
        } else if next.client.wire is Flushing {
            assert(in_rest(next, n, k));
        } else {
            assert(forall|j| in_unsent(next, n, j) ==> in_unsent(s, n, j));
        }
    } else {
        let k = choose|k| in_unsent(s, n, k);
        if label is Write {
            assert(if k == 0 { in_up(next, n, up) } else { in_unsent(next, n, k - 1) });
        } else if next.client.wire is Flushing {
            assert(in_rest(next, n, k));
        } else if next.client.wire is Connected {
            assert(in_unsent(next, n, k));
        }
    }
}

proof fn owes(s: State, goal: Goal)
    requires
        s.inv(),
        !goal.reached(s),
    ensures
        plan(s, goal).0.1 >= 0,
        plan(s, goal).1.is_owed(s),
{
    if (s.client.wire is Connecting || s.client.wire is Abandoned) && s.up.len() == 0 && !(s.member is Asking) {
        answered(s);
    }
    if goal is Arrives {
        placed(s, goal->Arrives_0);
    }
}

/// Takes the run from `i` to `j`, or to where the goal is closer.
proof fn walks(e: Execution, i: nat, j: nat, goal: Goal) -> (k: nat)
    requires
        e.legal(),
        i <= j,
        !goal.reached((e.states)(i)),
        forall|k: nat| i <= k ==> !#[trigger] e.loses(k),
    ensures
        i <= k,
        ({
            let (s, t) = ((e.states)(i), (e.states)(k));
            ||| goal.reached(t)
            ||| closer(plan(t, goal).0, plan(s, goal).0)
            ||| k == j && plan(t, goal) == plan(s, goal)
        }),
    decreases j - i,
{
    if i == j {
        return j;
    }
    let before = walks(e, i, (j - 1) as nat, goal);
    let s = (e.states)(before);
    if before == j - 1 && !goal.reached(s) && plan(s, goal) == plan((e.states)(i), goal) {
        steps(e, before, goal);
        j
    } else {
        before
    }
}

proof fn steps(e: Execution, i: nat, goal: Goal)
    requires
        e.legal(),
        !goal.reached((e.states)(i)),
        !e.loses(i),
    ensures
        ({
            let (s, next, label) = ((e.states)(i), (e.states)(i + 1), (e.labels)(i));
            &&& plan(s, goal).0.1 >= 0
            &&& plan(s, goal).1.is_owed(s)
            &&& {
                ||| goal.reached(next)
                ||| closer(plan(next, goal).0, plan(s, goal).0)
                ||| plan(next, goal) == plan(s, goal) && !(label is Some && plan(s, goal).1.is_done(s, label->0))
            }
        }),
{
    always(e, i);
    let s = (e.states)(i);
    owes(s, goal);
    match ((e.labels)(i), goal) {
        (Some(label), Goal::Arrives(n)) if place(s, n) is Some => moves(s, label, n),
        (Some(label), Goal::Arrives(n)) => {
            approaches(s, label);
            placed(s, n);
            inv_next(s, label);
            placed(s.next(label), n);
        },
        (Some(label), _) => approaches(s, label),
        _ => {},
    }
}

proof fn always(e: Execution, i: nat)
    requires
        e.legal(),
    ensures
        (e.states)(i).inv(),
    decreases i,
{
    if i == 0 {
        inv_init();
    } else {
        let before = (i - 1) as nat;
        always(e, before);
        if let Some(label) = (e.labels)(before) {
            inv_next((e.states)(before), label);
        }
    }
}

/// A1, A3, A4, A7 and A8: in a fair run every goal comes, unless the connection
/// is lost first.
pub proof fn comes(e: Execution, i: nat, goal: Goal)
    requires
        e.legal(),
        e.fair(),
    ensures
        exists|j| i <= j && (goal.reached(#[trigger] (e.states)(j)) || e.loses(j)),
    decreases plan((e.states)(i), goal).0.0, plan((e.states)(i), goal).0.1,
{
    let s = (e.states)(i);
    let done = |j: nat| goal.reached((e.states)(j)) || e.loses(j);
    if exists|j| i <= j && #[trigger] done(j) {
        let j = choose|j| i <= j && #[trigger] done(j);
        assert((e.states)(j) == (e.states)(j));
    } else {
        assert(!done(i));
        let duty = plan(s, goal).1;
        assert(e.will_answer(duty, i));
        let j = choose|j| i <= j && #[trigger] e.answers(duty, j);
        assert forall|k| i <= k implies !#[trigger] e.loses(k) by {
            assert(!done(k));
        }
        let k = walks(e, i, j, goal);
        assert(!done(k));
        steps(e, i, goal);
        if closer(plan((e.states)(k), goal).0, plan(s, goal).0) {
            steps(e, k, goal);
            comes(e, k, goal);
        } else {
            steps(e, j, goal);
            assert(!done(j + 1));
            steps(e, j + 1, goal);
            comes(e, j + 1, goal);
        }
    }
}

} // verus!
