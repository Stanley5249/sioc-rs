//! Several namespaces on one connection. They share two queues that keep their
//! order, and they take turns to submit.

use vstd::prelude::*;

use super::client::Wire;
use super::liveness::{Duty, Execution, Goal, comes};
use super::rules::{inv, reachable, reaches, run};
use super::session::{Label, State};

verus! {

pub type Ns = Seq<char>;

/// `up` and `down` say whose packet comes next. The packets are in the states
/// of the names, in the same order.
pub struct World {
    pub names: spec_fn(Ns) -> State,
    pub up: Seq<Ns>,
    pub down: Seq<Ns>,
    /// The names in the order of their turns.
    pub turns: Seq<Ns>,
}

pub enum Act {
    /// The application or the server acts on one name.
    One(Ns, Label),
    /// The name takes its turn.
    Write(Ns, u64),
    Deliver(u64),
    Serve,
    Receipt(u64),
    Lose,
}

pub open spec fn before(turns: Seq<Ns>, a: Ns, b: Ns) -> bool {
    exists|i: int, j: int| 0 <= i < j < turns.len() && #[trigger] turns[i] == a && #[trigger] turns[j] == b
}

impl Act {
    /// What it means for one name.
    pub open spec fn label(self, w: World, ns: Ns) -> Option<Label> {
        match self {
            Act::One(name, label) if name == ns => Some(label),
            Act::Write(name, receipt) if name == ns => Some(Label::Write(receipt)),
            Act::Deliver(connection) if w.down.first() == ns => Some(Label::Deliver(connection)),
            Act::Serve if w.up.first() == ns => Some(Label::Serve),
            Act::Receipt(receipt) => Some(Label::Receipt(receipt)),
            Act::Lose => Some(Label::Lose),
            _ => None,
        }
    }
}

impl World {
    pub open spec fn new() -> Self {
        World { names: |ns: Ns| State::new(), up: seq![], down: seq![], turns: seq![] }
    }

    pub open spec fn ready(self, ns: Ns) -> bool {
        (self.names)(ns).client.ready()
    }

    pub open spec fn enabled(self, act: Act) -> bool {
        &&& forall|ns: Ns| match #[trigger] act.label(self, ns) {
            Some(label) => (self.names)(ns).enabled(label),
            None => true,
        }
        &&& match act {
            Act::One(_, label) => label is Connect || label is Emit || label is Leave || label is Forget
                || label is Answer || label is Kick || label is Push,
            // A1: the first name with a message goes first.
            Act::Write(name, _) => self.ready(name) && forall|other: Ns| #[trigger] before(self.turns, other, name)
                ==> !self.ready(other),
            Act::Deliver(_) => self.down.len() > 0,
            Act::Serve => self.up.len() > 0,
            _ => true,
        }
    }

    pub open spec fn next(self, new: Self, act: Act) -> bool {
        let after = self.after(act, new.turns);
        &&& self.enabled(act)
        &&& forall|ns: Ns| #[trigger] (new.names)(ns) == (after.names)(ns)
        &&& new.up == after.up
        &&& new.down == after.down
        &&& new.takes_turns(self, act)
    }

    pub open spec fn after(self, act: Act, turns: Seq<Ns>) -> Self {
        World {
            names: |ns: Ns| match act.label(self, ns) {
                Some(label) => (self.names)(ns).next(label),
                None => (self.names)(ns),
            },
            up: match act {
                Act::Write(ns, _) => self.up.push(ns),
                Act::Serve => self.up.drop_first(),
                Act::Lose => seq![],
                _ => self.up,
            },
            down: match act {
                Act::One(ns, Label::Answer { .. } | Label::Kick | Label::Push) => self.down.push(ns),
                Act::Deliver(_) => self.down.drop_first(),
                Act::Lose => seq![],
                _ => self.down,
            },
            turns,
        }
    }

    /// Whoever submits goes behind all that wait, and nobody else overtakes
    /// them.
    pub open spec fn takes_turns(self, old: Self, act: Act) -> bool {
        &&& self.turns.no_duplicates()
        &&& forall|ns: Ns| (self.names)(ns).client.ready() ==> #[trigger] self.turns.contains(ns)
        &&& forall|a: Ns, b: Ns| old.ready(b) && !(act is Write && act->Write_0 == b)
            && #[trigger] before(self.turns, a, b) ==> before(old.turns, a, b) && !(act is Write && act->Write_0 == a)
    }

    /// Each name goes through a run of its own, so every theorem of
    /// `rules.rs` holds for it.
    pub open spec fn inv(self) -> bool {
        &&& self.turns.no_duplicates()
        &&& forall|ns: Ns| self.ready(ns) ==> #[trigger] self.turns.contains(ns)
        &&& forall|ns: Ns| reachable(#[trigger] (self.names)(ns))
        &&& forall|ns: Ns| self.up.to_multiset().count(ns) == (#[trigger] (self.names)(ns)).up.len()
        &&& forall|ns: Ns| self.down.to_multiset().count(ns) == (#[trigger] (self.names)(ns)).down.len()
    }
}

pub proof fn world_init()
    ensures
        World::new().inv(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;
    assert(run(Seq::empty()) == Some(State::new()));
}

pub proof fn world_next(old: World, new: World, act: Act)
    requires
        old.inv(),
        old.next(new, act),
    ensures
        new.inv(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;
    assert forall|ns: Ns| reachable(#[trigger] (new.names)(ns)) by {
        if let Some(label) = act.label(old, ns) {
            reaches((old.names)(ns), label);
        }
    }
    if old.up.len() > 0 {
        assert(old.up.drop_first() =~= old.up.remove(0));
    }
    if old.down.len() > 0 {
        assert(old.down.drop_first() =~= old.down.remove(0));
    }
    assert forall|ns: Ns| new.up.to_multiset().count(ns) == (#[trigger] (new.names)(ns)).up.len() by {
        inv((old.names)(ns));
        let label = act.label(old, ns);
    }
    assert forall|ns: Ns| new.down.to_multiset().count(ns) == (#[trigger] (new.names)(ns)).down.len() by {
        inv((old.names)(ns));
        let label = act.label(old, ns);
    }
}

/// An endless run of the whole client.
pub struct Run {
    pub worlds: spec_fn(nat) -> World,
    pub acts: spec_fn(nat) -> Act,
}

/// Work on what the names share.
pub enum Chore {
    /// The engine takes a message while a name has one.
    Write,
    /// The application reads or drops the receiver of the next packet.
    Deliver,
    /// The server reads the next message.
    Serve,
    Answer(Ns),
    Forget(Ns),
    Receipt(Ns),
}

impl Chore {
    pub open spec fn is_owed(self, w: World) -> bool {
        match self {
            Chore::Write => exists|ns: Ns| #[trigger] w.ready(ns),
            Chore::Deliver => w.down.len() > 0,
            Chore::Serve => w.up.len() > 0,
            Chore::Answer(ns) => Duty::Answer.is_owed((w.names)(ns)),
            Chore::Forget(ns) => Duty::Forget.is_owed((w.names)(ns)),
            Chore::Receipt(ns) => Duty::Receipt.is_owed((w.names)(ns)),
        }
    }

    pub open spec fn is_done(self, w: World, act: Act) -> bool {
        match self {
            Chore::Write => act is Write,
            Chore::Deliver => act is Deliver,
            Chore::Serve => act is Serve,
            Chore::Answer(ns) => act is One && act->One_0 == ns && act->One_1 is Answer,
            Chore::Forget(ns) => act == Act::One(ns, Label::Forget),
            Chore::Receipt(ns) => act is Receipt && (w.names)(ns).acknowledges(act->Receipt_0),
        }
    }
}

impl Run {
    pub open spec fn legal(self) -> bool {
        &&& (self.worlds)(0) == World::new()
        &&& forall|i: nat| #[trigger] self.steps(i)
    }

    pub open spec fn steps(self, i: nat) -> bool {
        (self.worlds)(i).next((self.worlds)(i + 1), (self.acts)(i))
    }

    pub open spec fn answers(self, chore: Chore, i: nat) -> bool {
        ||| !chore.is_owed((self.worlds)(i))
        ||| chore.is_done((self.worlds)(i), (self.acts)(i))
    }

    pub open spec fn will_answer(self, chore: Chore, i: nat) -> bool {
        exists|j: nat| i <= j && #[trigger] self.answers(chore, j)
    }

    /// Nobody owes the same chore forever.
    pub open spec fn fair(self) -> bool {
        forall|chore: Chore, i: nat| #[trigger] self.will_answer(chore, i)
    }

    /// What one name sees.
    pub open spec fn of(self, ns: Ns) -> Execution {
        Execution {
            states: |i: nat| ((self.worlds)(i).names)(ns),
            labels: |i: nat| (self.acts)(i).label((self.worlds)(i), ns),
        }
    }
}

proof fn always(run: Run, i: nat)
    requires
        run.legal(),
    ensures
        (run.worlds)(i).inv(),
    decreases i,
{
    hide(State::inv);
    if i == 0 {
        world_init();
    } else {
        always(run, (i - 1) as nat);
        assert(run.steps((i - 1) as nat));
        world_next((run.worlds)((i - 1) as nat), (run.worlds)(i), (run.acts)((i - 1) as nat));
    }
}

/// How many wait before `ns` in a queue.
pub open spec fn first(queue: Seq<Ns>, ns: Ns) -> int
    decreases queue.len(),
{
    if queue.len() == 0 || queue.first() == ns { 0 } else { 1 + first(queue.drop_first(), ns) }
}

proof fn first_push(queue: Seq<Ns>, ns: Ns, other: Ns)
    requires
        queue.contains(ns),
    ensures
        first(queue.push(other), ns) == first(queue, ns),
    decreases queue.len(),
{
    if queue.first() != ns {
        assert(queue.push(other).drop_first() =~= queue.drop_first().push(other));
        let i = choose|i| 0 <= i < queue.len() && queue[i] == ns;
        assert(queue.drop_first()[i - 1] == ns);
        first_push(queue.drop_first(), ns, other);
    }
}

proof fn first_low(queue: Seq<Ns>, ns: Ns)
    ensures
        first(queue, ns) >= 0,
    decreases queue.len(),
{
    if queue.len() > 0 {
        first_low(queue.drop_first(), ns);
    }
}

/// Whose turn comes before that of `ns`.
pub open spec fn ahead(turns: Seq<Ns>, ns: Ns) -> Set<Ns> {
    turns.to_set().filter(|other: Ns| before(turns, other, ns))
}

pub open spec fn later(helps: spec_fn(nat) -> bool, k: nat) -> bool {
    exists|j: nat| k <= j && #[trigger] helps(j)
}

/// If each answer to a chore brings a goal closer, the goal comes.
proof fn runs_out(rank: spec_fn(nat) -> int, done: spec_fn(nat) -> bool, helps: spec_fn(nat) -> bool, i: nat) -> (j: nat)
    requires
        forall|k: nat| i <= k ==> #[trigger] rank(k) >= 0,
        forall|k: nat| i <= k && !#[trigger] done(k) ==> done(k + 1) || rank(k + 1) <= rank(k),
        forall|k: nat| i <= k && !#[trigger] done(k) && helps(k) ==> done(k + 1) || rank(k + 1) < rank(k),
        forall|k: nat| i <= k ==> #[trigger] later(helps, k),
    ensures
        i <= j && done(j),
    decreases rank(i),
{
    if done(i) {
        return i;
    }
    assert(rank(i) >= 0);
    assert(later(helps, i));
    let j = choose|j: nat| i <= j && #[trigger] helps(j);
    let k = stays_near(rank, done, i, j);
    if done(k) {
        return k;
    }
    assert(!done(j));
    if done(j + 1) {
        return j + 1;
    }
    runs_out(rank, done, helps, j + 1)
}

proof fn stays_near(rank: spec_fn(nat) -> int, done: spec_fn(nat) -> bool, i: nat, j: nat) -> (k: nat)
    requires
        i <= j,
        forall|k: nat| i <= k && !#[trigger] done(k) ==> done(k + 1) || rank(k + 1) <= rank(k),
    ensures
        i <= k <= j,
        done(k) || k == j && rank(j) <= rank(i),
    decreases j - i,
{
    if i == j || done(i) {
        return i;
    }
    if done(i + 1) {
        return i + 1;
    }
    stays_near(rank, done, i + 1, j)
}

proof fn serves(run: Run, ns: Ns, i: nat)
    requires
        run.legal(),
        run.fair(),
    ensures
        run.of(ns).will_answer(Duty::Serve, i),
{
    hide(State::inv);
    broadcast use vstd::seq_lib::group_to_multiset_ensures;
    let e = run.of(ns);
    let up = |k: nat| (run.worlds)(k).up;
    let rank = |k: nat| first(up(k), ns);
    let done = |k: nat| e.answers(Duty::Serve, k);
    let helps = |k: nat| run.answers(Chore::Serve, k);
    assert forall|k: nat| i <= k implies #[trigger] rank(k) >= 0 by { first_low(up(k), ns); }
    assert forall|k: nat| i <= k implies #[trigger] later(helps, k) by {
        assert(run.will_answer(Chore::Serve, k));
        let j = choose|j: nat| k <= j && #[trigger] run.answers(Chore::Serve, j);
        assert(helps(j));
    }
    assert forall|k: nat| i <= k && !#[trigger] done(k) implies done(k + 1) || rank(k + 1) <= rank(k)
        && (helps(k) ==> rank(k + 1) < rank(k)) by {
        let (w, next, act) = ((run.worlds)(k), (run.worlds)(k + 1), (run.acts)(k));
        always(run, k);
        always(run, k + 1);
        assert(run.steps(k));
        assert(w.next(next, act));
        assert((w.names)(ns).up.len() > 0);
        assert(w.up.contains(ns));
        match act {
            Act::Write(other, _) => first_push(w.up, ns, other),
            Act::Lose => assert((next.names)(ns).up.len() == 0),
            _ => {},
        }
    }
    let j = runs_out(rank, done, helps, i);
    assert(e.answers(Duty::Serve, j));
}

proof fn delivers(run: Run, ns: Ns, i: nat)
    requires
        run.legal(),
        run.fair(),
    ensures
        run.of(ns).will_answer(Duty::Deliver, i),
{
    hide(State::inv);
    broadcast use vstd::seq_lib::group_to_multiset_ensures;
    let e = run.of(ns);
    let down = |k: nat| (run.worlds)(k).down;
    let rank = |k: nat| first(down(k), ns);
    let done = |k: nat| e.answers(Duty::Deliver, k);
    let helps = |k: nat| run.answers(Chore::Deliver, k);
    assert forall|k: nat| i <= k implies #[trigger] rank(k) >= 0 by { first_low(down(k), ns); }
    assert forall|k: nat| i <= k implies #[trigger] later(helps, k) by {
        assert(run.will_answer(Chore::Deliver, k));
        let j = choose|j: nat| k <= j && #[trigger] run.answers(Chore::Deliver, j);
        assert(helps(j));
    }
    assert forall|k: nat| i <= k && !#[trigger] done(k) implies done(k + 1) || rank(k + 1) <= rank(k)
        && (helps(k) ==> rank(k + 1) < rank(k)) by {
        let (w, next, act) = ((run.worlds)(k), (run.worlds)(k + 1), (run.acts)(k));
        always(run, k);
        always(run, k + 1);
        assert(run.steps(k));
        assert(w.next(next, act));
        assert((w.names)(ns).down.len() > 0);
        assert(w.down.contains(ns));
        match act {
            Act::One(other, Label::Answer { .. } | Label::Kick | Label::Push) => first_push(w.down, ns, other),
            Act::Lose => assert((next.names)(ns).down.len() == 0),
            _ => {},
        }
    }
    let j = runs_out(rank, done, helps, i);
    assert(e.answers(Duty::Deliver, j));
}

/// A1: a name that waits to submit gets its turn.
proof fn writes(run: Run, ns: Ns, i: nat)
    requires
        run.legal(),
        run.fair(),
    ensures
        run.of(ns).will_answer(Duty::Write, i),
{
    hide(State::inv);
    let e = run.of(ns);
    let set = |k: nat| ahead((run.worlds)(k).turns, ns);
    let rank = |k: nat| set(k).len() as int;
    let done = |k: nat| e.answers(Duty::Write, k);
    let helps = |k: nat| run.answers(Chore::Write, k);
    assert forall|k: nat| i <= k implies #[trigger] later(helps, k) by {
        assert(run.will_answer(Chore::Write, k));
        let j = choose|j: nat| k <= j && #[trigger] run.answers(Chore::Write, j);
        assert(helps(j));
    }
    assert forall|k: nat| i <= k && !#[trigger] done(k) implies done(k + 1) || rank(k + 1) <= rank(k)
        && (helps(k) ==> rank(k + 1) < rank(k)) by {
        let (w, next, act) = ((run.worlds)(k), (run.worlds)(k + 1), (run.acts)(k));
        always(run, k);
        always(run, k + 1);
        assert(run.steps(k));
        assert(w.next(next, act));
        assert(w.ready(ns));
        assert(w.turns.contains(ns));
        if !done(k + 1) {
            assert(next.ready(ns));
            assert(next.turns.contains(ns));
            assert(set(k + 1).subset_of(set(k)));
            vstd::set_lib::lemma_len_subset(set(k + 1), set(k));
            if helps(k) {
                assert(act is Write);
                let other = act->Write_0;
                assert(other != ns);
                let (a, b) = (w.turns.index_of(other), w.turns.index_of(ns));
                assert(w.turns.contains(other));
                assert(!before(w.turns, ns, other));
                assert(w.turns[a] == other && w.turns[b] == ns);
                assert(before(w.turns, other, ns));
                assert(set(k).contains(other));
                assert(!set(k + 1).contains(other));
                assert(set(k + 1).subset_of(set(k).remove(other)));
                vstd::set_lib::lemma_len_subset(set(k + 1), set(k).remove(other));
            }
        }
    }
    let j = runs_out(rank, done, helps, i);
    assert(e.answers(Duty::Write, j));
}

/// Every name goes through a fair run of its own, so all theorems about one
/// name hold for each of them.
pub proof fn each_is_fair(run: Run, ns: Ns)
    requires
        run.legal(),
        run.fair(),
    ensures
        run.of(ns).legal(),
        run.of(ns).fair(),
{
    hide(State::inv);
    let e = run.of(ns);
    assert forall|i: nat| match #[trigger] (e.labels)(i) {
        Some(label) => (e.states)(i).enabled(label) && (e.states)(i + 1) == (e.states)(i).next(label),
        None => (e.states)(i + 1) == (e.states)(i),
    } by {
        assert(run.steps(i));
        let _ = ((run.worlds)(i + 1).names)(ns);
    }
    assert forall|duty: Duty, i: nat| #[trigger] e.will_answer(duty, i) by {
        match duty {
            Duty::Write => writes(run, ns, i),
            Duty::Deliver => delivers(run, ns, i),
            Duty::Serve => serves(run, ns, i),
            Duty::Answer => {
                assert(run.will_answer(Chore::Answer(ns), i));
                let j = choose|j: nat| i <= j && #[trigger] run.answers(Chore::Answer(ns), j);
                assert(e.answers(duty, j));
            },
            Duty::Forget => {
                assert(run.will_answer(Chore::Forget(ns), i));
                let j = choose|j: nat| i <= j && #[trigger] run.answers(Chore::Forget(ns), j);
                assert(e.answers(duty, j));
            },
            Duty::Receipt => {
                assert(run.will_answer(Chore::Receipt(ns), i));
                let j = choose|j: nat| i <= j && #[trigger] run.answers(Chore::Receipt(ns), j);
                assert(e.answers(duty, j));
            },
        }
    }
}

/// A1, A3, A4, A7 and A8 for any number of names on one connection.
pub proof fn all_come(run: Run, ns: Ns, i: nat, goal: Goal)
    requires
        run.legal(),
        run.fair(),
    ensures
        exists|j: nat| i <= j && (goal.reached(#[trigger] ((run.worlds)(j).names)(ns)) || (run.acts)(j) is Lose),
{
    hide(State::inv);
    each_is_fair(run, ns);
    let e = run.of(ns);
    comes(e, i, goal);
    let j = choose|j: nat| i <= j && (goal.reached(#[trigger] (e.states)(j)) || e.loses(j));
    assert(run.steps(j));
    assert(((run.worlds)(j).names)(ns) == (e.states)(j));
}

} // verus!
