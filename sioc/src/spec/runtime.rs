//! Runtime steps between protocol actions. A branch can be ready without
//! winning a select. A wakeup only makes the driver runnable.

use vstd::prelude::*;

use super::client::Wire;
use super::link::{Change, Log, Path, asks_for_room, follows, models, writes};
use super::liveness::Goal;
use super::outside::ns_text;
use super::session::{Label, State};
use super::shared::{Act, Chore, Ns, Run, World, all_come, later, runs_out};
use crate::manager::Core;
use crate::manager::core::Step;
use crate::manager::driver::Event;
use crate::manager::proof::{kind_of, order, state, state_found};

verus! {

/// A poll of the driver under the lock. The path is the one in `follows`.
struct Dispatch {
    core: Core,
    log: Log,
    connection: u64,
    event: Event,
    retry: bool,
    new: Core,
    id: u64,
    path: Path,
}

impl Dispatch {
    spec fn effect(self) -> Act {
        if self.path.acts.len() == 0 { Act::Stutter } else { self.path.acts.first() }
    }

    spec fn valid(self, w: World) -> bool {
        let change = Change::Told(self.event, self.retry);
        &&& self.core.wf() && self.new.wf() && self.id > self.connection
        &&& change.made(self.new, self.core, self.id) && change.honest(w)
        &&& models(self.path.worlds.last(), self.log, self.new, self.id)
        &&& models(w, self.log, self.core, self.connection)
        &&& self.path.legal() && self.path.worlds.first() == w
        &&& writes(self.core, self.event, self.path, self.log)
    }
}

proof fn dispatch(w: World, log: Log, old: Core, from: u64, event: Event, retry: bool,
    new: Core, connection: u64) -> (d: Dispatch)
    requires
        models(w, log, old, from), old.wf(), new.wf(),
        Change::Told(event, retry).made(new, old, connection),
        Change::Told(event, retry).honest(w), connection > from,
    ensures
        d.core == old, d.event == event,
        d.valid(w), d.new == new,
        models(d.path.worlds.last(), log, new, connection),
{
    let (path, _) = follows(w, log, old, from, Change::Told(event, retry), new, connection);
    Dispatch { core: old, log, connection: from, event, retry, new, id: connection, path }
}

/// Each source can be polled independently. The receiver blocks only reads.
enum Source {
    Notify,
    Timer,
    Handshake,
    EngineTake,
    Writable,
    Receiver,
    Transport,
    Packet,
    ServerRead,
    ServerLeave(Ns),
    Report(Ns),
    Receipt,
    Other,
}

struct Poll {
    notified: bool,
    retrying: bool,
    opening: bool,
    full: bool,
    held: bool,
    packet: bool,
    reported: u64,
    selected: Source,
    driver: Option<Dispatch>,
}

impl Poll {
    /// A pending notification here means that the driver has not observed
    /// the work yet. More sends do not undo an earlier observation.
    spec fn next(self, p: Poll, w: World, a: Act, after: World) -> bool {
        &&& self.driver matches Some(d) ==> {
            &&& d.valid(w) && d.effect() == a
            &&& d.path.acts.len() <= 1 ==> d.path.worlds.last() == after
            &&& match d.event {
                Event::Retry | Event::Opened => d.core.engine is Opening,
                Event::Failed(_) => true,
                _ => d.core.engine is Open,
            }
        }
        &&& match self.selected {
            Source::Timer => self.driver is Some && self.driver->0.event is Retry,
            Source::Handshake => self.driver is Some && self.driver->0.event is Opened,
            Source::Receiver => self.driver is Some && self.driver->0.event is Room,
            Source::Writable => self.driver is Some && self.driver->0.event is Writable,
            Source::Packet => self.driver is Some && (self.driver->0.event matches Event::Packet(_, packet)
                && !(kind_of(packet) is Ack)),
            Source::Receipt => self.driver is Some && self.driver->0.event == Event::Receipt(self.reported),
            Source::ServerRead => a is Serve,
            Source::ServerLeave(ns) => a == Act::One(ns, Label::Forget),
            _ => true,
        }
        &&& !(a is Lose) ==> {
            &&& w.down.len() > 0 && !(a is Deliver) ==> {
                &&& p.held ==> self.held && !(self.selected is Receiver)
                &&& !self.held && (self.packet || self.selected is Transport) ==> p.packet
            }
            &&& p.reported >= self.reported
            &&& self.selected matches Source::Report(ns) ==> (w.names)(ns).acknowledges(p.reported)
            &&& Chore::Write.is_owed(w) && !(a is Write) ==> {
                &&& p.notified ==> self.notified && !(self.selected is Notify)
                &&& !self.notified ==> {
                    &&& p.retrying ==> self.retrying && !(self.selected is Timer)
                    &&& !self.retrying ==> {
                        &&& p.opening ==> self.opening && !(self.selected is Handshake)
                        &&& !self.opening && p.full ==> self.full && !(self.selected is EngineTake)
                    }
                }
            }
        }
    }
}

struct Trace {
    run: Run,
    polls: spec_fn(nat) -> Poll,
}

impl Trace {
    spec fn step(self, i: nat) -> bool {
        (self.polls)(i).next((self.polls)(i + 1), (self.run.worlds)(i), (self.run.acts)(i),
            (self.run.worlds)(i + 1))
    }

    /// The next dependency, with a strictly smaller number after it fires.
    spec fn need(self, i: nat, c: Chore) -> (Source, nat) {
        let (p, w) = ((self.polls)(i), (self.run.worlds)(i));
        match c {
            Chore::Write =>
                if p.notified { (Source::Notify, 4) }
                else if p.retrying { (Source::Timer, 3) }
                else if p.opening { (Source::Handshake, 2) }
                else if p.full { (Source::EngineTake, 1) }
                else { (Source::Writable, 0) },
            Chore::Deliver =>
                if p.held { (Source::Receiver, 2) }
                else if !p.packet { (Source::Transport, 1) }
                else { (Source::Packet, 0) },
            Chore::Serve => (Source::ServerRead, 0),
            Chore::Forget(ns) => (Source::ServerLeave(ns), 0),
            Chore::Receipt(ns) =>
                if (w.names)(ns).acknowledges(p.reported) { (Source::Receipt, 0) }
                else { (Source::Report(ns), 1) },
        }
    }

    spec fn waits(self, i: nat, s: Source) -> bool {
        let w = (self.run.worlds)(i);
        exists|c: Chore| #[trigger] c.is_owed(w) && self.need(i, c).0 == s
    }

    /// The environment eventually supplies a continuously requested input,
    /// and a continuously ready branch eventually gets polled.
    spec fn scheduled(self, s: Source, i: nat) -> bool {
        exists|j: nat| i <= j && #[trigger] self.fired(j, s)
    }

    spec fn fired(self, j: nat, s: Source) -> bool {
        !self.waits(j, s) || (self.polls)(j).selected == s
    }

    spec fn valid(self) -> bool {
        &&& self.run.legal()
        &&& forall|i: nat| #[trigger] self.step(i)
        &&& forall|s: Source, i: nat| #[trigger] self.scheduled(s, i)
    }

    spec fn stable(self, i: nat) -> bool {
        forall|j: nat| i <= j ==> !(#[trigger] (self.run.acts)(j) is Lose)
    }
}

/// If a source stays requested, either it fires or another step changes
/// which source is needed. The latter can only shorten the wait.
proof fn answer(t: Trace, c: Chore, i: nat)
    requires t.valid(), t.stable(i),
    ensures t.run.will_answer(c, i),
    decreases t.need(i, c).1,
{
    if t.run.will_answer(c, i) { return; }

    let s = t.need(i, c).0;
    assert(t.scheduled(s, i));
    let j = choose|j: nat| i <= j && #[trigger] t.fired(j, s);
    assert(i <= j);
    assert(!t.run.answers(c, j));
    assert(t.waits(j, s) || t.need(j, c).0 != s);
    let k = first_change(t, c, i, j);
    assert(!t.run.answers(c, k));
    let (p, w, a) = ((t.polls)(k), (t.run.worlds)(k), (t.run.acts)(k));
    assert(t.step(k));
    assert(t.run.steps(k));
    assert(!(a is Lose));
    if t.need(k, c).1 == 0 {
        if c is Write {
            let d = p.driver->0;
            asks_for_room(w, d.log, d.core, d.connection);
        }
        assert(c.is_done(w, a));
    } else {
        assert(t.need(k + 1, c).1 < t.need(i, c).1);
        assert(t.stable(k + 1));
        answer(t, c, k + 1);
        let n = choose|n: nat| k + 1 <= n && #[trigger] t.run.answers(c, n);
    }
}

proof fn first_change(t: Trace, c: Chore, i: nat, j: nat) -> (k: nat)
    requires
        t.valid(), t.stable(i), i <= j, !t.run.will_answer(c, i),
        t.need(j, c).0 != t.need(i, c).0 || (t.polls)(j).selected == t.need(i, c).0,
    ensures
        i <= k <= j,
        t.need(k, c) == t.need(i, c),
        (t.polls)(k).selected == t.need(i, c).0 || t.need(k + 1, c).1 < t.need(i, c).1,
    decreases j - i,
{
    let (p, a) = ((t.polls)(i), (t.run.acts)(i));
    if p.selected == t.need(i, c).0 { return i; }
    assert(!t.run.answers(c, i));
    assert(t.step(i));
    assert(t.run.steps(i));
    assert(!(a is Lose));
    let next = t.need(i + 1, c);
    if next.1 < t.need(i, c).1 { return i; }
    assert(next == t.need(i, c));
    assert(!t.run.will_answer(c, i + 1)) by {
        if t.run.will_answer(c, i + 1) {
            let k = choose|k: nat| i + 1 <= k && #[trigger] t.run.answers(c, k);
        }
    }
    assert(t.stable(i + 1));
    first_change(t, c, i + 1, j)
}

proof fn fair(t: Trace, stable: nat)
    requires t.valid(), t.stable(stable),
    ensures t.run.fair(),
{
    assert forall|c: Chore, i: nat| #[trigger] t.run.will_answer(c, i) by {
        let k = if i < stable { stable } else { i };
        assert(t.stable(k));
        answer(t, c, k);
        let j = choose|j: nat| k <= j && #[trigger] t.run.answers(c, j);
    }
}

proof fn progress(t: Trace, stable: nat, ns: Ns, i: nat, goal: Goal) -> (j: nat)
    requires t.valid(), t.stable(stable), stable <= i,
    ensures i <= j, goal.reached(((t.run.worlds)(j).names)(ns)),
{
    fair(t, stable);
    all_come(t.run, ns, i, goal);
    let j = choose|j: nat| i <= j && (goal.reached(#[trigger] ((t.run.worlds)(j).names)(ns))
        || (t.run.acts)(j) is Lose);
    j
}

/// A surviving socket reconnects after the last loss. A refusal or local
/// disconnect ends that attempt, even if a new socket reuses the name.
proof fn reconnect(t: Trace, ns: Ns, socket: u64, i: nat) -> (j: nat)
    requires t.valid(), t.stable(i),
        ((t.run.worlds)(i).names)(ns).client.socket == Some(socket),
    ensures i <= j, ((t.run.worlds)(j).names)(ns).client.socket != Some(socket)
        || ((t.run.worlds)(j).names)(ns).client.wire is Connected,
{
    progress(t, i, ns, i, Goal::Connects)
}

/// One live socket and at most one predecessor flushing accepted packets.
/// A permit belongs to the socket that accepted the packet, even on retry.
spec fn bounded(s: State, capacity: nat) -> bool {
    &&& s.client.unsent.len() <= capacity
    &&& s.client.wire matches Wire::Flushing(q) ==> q.len() <= capacity
}

/// The semaphore admits one send only if the old queue has a free slot.
spec fn admitted(r: Run, ns: Ns, capacity: nat) -> bool {
    forall|i: nat| (#[trigger] (r.acts)(i)) matches Act::One(name, Label::Emit(_)) && name == ns
        ==> ((r.worlds)(i).names)(ns).client.unsent.len() < capacity
}

proof fn buffers(r: Run, ns: Ns, capacity: nat, i: nat)
    requires r.legal(), admitted(r, ns, capacity),
    ensures bounded(((r.worlds)(i).names)(ns), capacity),
    decreases i,
{
    if i == 0 { return; }
    let k = (i - 1) as nat;
    buffers(r, ns, capacity, k);
    assert(r.steps(k));
    let (w, a) = ((r.worlds)(k), (r.acts)(k));
    let s = (w.names)(ns);
    let next = ((r.worlds)(i).names)(ns);
    if let Some(label) = a.label(w, ns) {
        assert(next == s.next(label));
        match label {
            Label::Emit(_) => assert(s.client.unsent.len() < capacity),
            Label::Lose => {
                s.client.unsent.lemma_filter_len(super::client::stays());
            },
            _ => {},
        }
    } else {
        assert(next == s);
    }
}

/// A pending send owns a place in the semaphore's FIFO. A dropped waiter
/// cannot add work ahead. A sender that gets a slot runs or drops the slot.
struct Ticket {
    ahead: nat,
    ready: bool,
    polled: bool,
    complete: bool,
}

impl Ticket {
    spec fn moves(self, earlier: Ticket) -> bool {
        self.ready || self.ahead < earlier.ahead
    }
}

/// As long as this request is pending, a free slot goes to the head.
/// If the socket closes, Tokio wakes every waiter with an error.
spec fn queued(r: Run, ns: Ns, socket: u64, capacity: nat, q: spec_fn(nat) -> Ticket, i: nat) -> bool {
    let s = (r.worlds)(i).names;
    let active = s(ns).client.socket == Some(socket);
    let room = s(ns).client.unsent.len() < capacity;
    &&& q(i).complete ==> q(i + 1).complete
    &&& !q(i + 1).complete ==> q(i + 1).ahead <= q(i).ahead
    &&& q(i).ready && q(i).polled ==> q(i + 1).complete
    &&& q(i).ready && !q(i).polled ==> q(i + 1).ready
    &&& q(i).ready ==> exists|j: nat| i <= j && #[trigger] q(j).polled
    &&& !q(i).complete && !active ==> exists|j: nat| i <= j && #[trigger] q(j).ready
    &&& !q(i).complete && active && room ==> exists|j: nat| i <= j && #[trigger] q(j).moves(q(i))
}

/// A ticket can only move forward. Once ready, it stays ready until a poll
/// completes the send. Completion is permanent.
proof fn ticket(r: Run, ns: Ns, socket: u64, cap: nat, q: spec_fn(nat) -> Ticket, i: nat, j: nat)
    requires i <= j,
        forall|k: nat| i <= k ==> #[trigger] queued(r, ns, socket, cap, q, k),
    ensures
        q(i).complete ==> q(j).complete,
        !q(j).complete ==> q(j).ahead <= q(i).ahead,
        q(i).ready ==> q(j).ready || q(j).complete,
        q(i).ready && q(j).polled ==> q(j + 1).complete,
    decreases j - i,
{
    if i < j {
        let k = (j - 1) as nat;
        ticket(r, ns, socket, cap, q, i, k);
        assert(queued(r, ns, socket, cap, q, k));
    }
    assert(queued(r, ns, socket, cap, q, j));
}

/// emit: a full buffer cannot hold a waiter forever. With no room the
/// current head must leave before another application send can enter.
proof fn emit(t: Trace, ns: Ns, socket: u64, capacity: nat, q: spec_fn(nat) -> Ticket, i: nat)
    requires
        t.valid(), t.stable(i), capacity > 0, admitted(t.run, ns, capacity),
        forall|k: nat| i <= k ==> #[trigger] queued(t.run, ns, socket, capacity, q, k),
    ensures exists|j: nat| i <= j && #[trigger] q(j).complete,
    decreases q(i).ahead,
{
    if exists|j: nat| i <= j && #[trigger] q(j).complete { return; }
    let k = room(t, ns, socket, capacity, i);
    assert(queued(t.run, ns, socket, capacity, q, k));
    assert(!q(k).complete);
    assert(exists|j: nat| k <= j && #[trigger] q(j).moves(q(k))) by {
        if ((t.run.worlds)(k).names)(ns).client.socket != Some(socket) {
            let j = choose|j: nat| k <= j && #[trigger] q(j).ready;
            assert(q(j).moves(q(k)));
        }
    }
    let j = choose|j: nat| k <= j && #[trigger] q(j).moves(q(k));
    assert(k <= j && q(j).moves(q(k)));
    if q(j).ready {
        assert(queued(t.run, ns, socket, capacity, q, j));
        let n = choose|n: nat| j <= n && #[trigger] q(n).polled;
        ticket(t.run, ns, socket, capacity, q, j, n);
        assert(false);
    }
    ticket(t.run, ns, socket, capacity, q, i, k);
    assert(q(j).ahead < q(i).ahead);
    assert(t.stable(j));
    emit(t, ns, socket, capacity, q, j);
    let n = choose|n: nat| j <= n && #[trigger] q(n).complete;
}

spec fn blocked(r: Run, ns: Ns, socket: u64, cap: nat, i: nat) -> bool {
    let c = ((r.worlds)(i).names)(ns).client;
    c.socket == Some(socket) && c.unsent.len() >= cap
}

proof fn room(t: Trace, ns: Ns, socket: u64, cap: nat, i: nat) -> (k: nat)
    requires t.valid(), t.stable(i), cap > 0, admitted(t.run, ns, cap),
    ensures i <= k, !blocked(t.run, ns, socket, cap, k),
{
    let r = t.run;
    if !blocked(r, ns, socket, cap, i) { return i; }
    let number = ((r.worlds)(i).names)(ns).client.unsent[0].0.number;
    let j = progress(t, i, ns, i, Goal::Arrives(number));
    if !(exists|k: nat| i <= k <= j && !#[trigger] blocked(r, ns, socket, cap, k)) {
        full_head(r, ns, socket, cap, i, j);
        assert(super::rules::pending(((r.worlds)(j).names)(ns), number));
        assert(false);
    }
    choose|k: nat| i <= k <= j && !#[trigger] blocked(r, ns, socket, cap, k)
}

proof fn full_head(r: Run, ns: Ns, socket: u64, cap: nat, i: nat, j: nat)
    requires r.legal(), admitted(r, ns, cap), cap > 0, i <= j,
        forall|k: nat| i <= k <= j ==> #[trigger] blocked(r, ns, socket, cap, k),
        forall|k: nat| i <= k ==> !(#[trigger] (r.acts)(k) is Lose),
    ensures ((r.worlds)(i).names)(ns).client.unsent == ((r.worlds)(j).names)(ns).client.unsent,
    decreases j - i,
{
    if j > i {
        let k = (j - 1) as nat;
        full_head(r, ns, socket, cap, i, k);
        buffers(r, ns, cap, k);
        assert(r.steps(k));
        assert(blocked(r, ns, socket, cap, k));
        assert(blocked(r, ns, socket, cap, j));
        let (w, a) = ((r.worlds)(k), (r.acts)(k));
        let (s, n) = ((w.names)(ns), ((r.worlds)(j).names)(ns));
        assert(!(a is Lose));
        match a.label(w, ns) {
            Some(l) => {
                assert(s.enabled(l));
                assert(n == s.next(l));
                assert(!(l is Emit) && !(l is Lose));
            },
            None => assert(n == s),
        }
    }
}

/// A name which has been released stays free until another connect.
spec fn vacant(r: Run, ns: Ns, i: nat) -> bool {
    ((r.worlds)(i).names)(ns).client.is_over()
}

spec fn left(r: Run, ns: Ns, i: nat) -> bool {
    forall|j: nat| i <= j ==> (#[trigger] ((r.worlds)(j).names)(ns)).client.socket is None
}

proof fn stays_free(r: Run, ns: Ns, i: nat, j: nat)
    requires r.legal(), vacant(r, ns, i), i <= j, left(r, ns, i),
    ensures vacant(r, ns, j),
    decreases j - i,
{
    if i == j { return; }
    let k = (j - 1) as nat;
    stays_free(r, ns, i, k);
    assert(r.steps(k));
    let (w, a) = ((r.worlds)(k), (r.acts)(k));
    let (s, n) = ((w.names)(ns), ((r.worlds)(j).names)(ns));
    assert(n.client.socket is None);
    match a.label(w, ns) {
        Some(l) => {
            assert(s.enabled(l));
            assert(n == s.next(l));
        },
        None => assert(n == s),
    }
}

/// A finite set of names can be released in any order. The maximum of
/// their release times is a single point at which none still needs I/O.
proof fn disconnect(t: Trace, names: Seq<Ns>, i: nat) -> (j: nat)
    requires t.valid(), t.stable(i),
        forall|ns: Ns| #[trigger] names.contains(ns) ==> left(t.run, ns, i),
    ensures i <= j, forall|ns: Ns| #[trigger] names.contains(ns) ==> vacant(t.run, ns, j),
    decreases names.len(),
{
    if names.len() == 0 { return i; }
    let ns = names.last();
    assert(names.contains(ns));
    assert forall|n: Ns| #[trigger] names.drop_last().contains(n) implies names.contains(n) by {
        let k = names.drop_last().index_of(n);
        assert(names[k] == n);
    }
    let k = disconnect(t, names.drop_last(), i);
    let j = progress(t, i, ns, k, Goal::Released);
    let s = ((t.run.worlds)(j).names)(ns);
    super::shared::always(t.run, j);
    super::rules::inv(s);
    assert(s.client.socket is None);
    assert(vacant(t.run, ns, j));
    assert forall|n: Ns| #[trigger] names.contains(n) implies vacant(t.run, n, j) by {
        if n != ns {
            let at = names.index_of(n);
            assert(names.drop_last()[at] == n);
            assert(names.drop_last().contains(n));
            assert(left(t.run, n, k));
            stays_free(t.run, n, k, j);
        }
    }
    j
}

/// No server or timer assumption is needed once no socket needs an engine.
/// The driver inspects the lock immediately after Cancel and Close.
proof fn shutdown(old: Core, new: Core, step: Step)
    requires old.wf(), !old.client, !old.needs_engine(), new.stepped(old, step),
    ensures
        step is Finish || step is Cancel || step is Close,
        !new.client, !new.needs_engine(), new.engine is Idle,
        old.engine is Idle ==> step is Finish,
{
}

/// After the last handle leaves, the driver may still need a wakeup, an
/// inline close, a background close, and a poll of the join handle.
enum Phase {
    Wake,
    Look,
    Inline,
    Reap,
    Return,
    Joined,
}

struct Exit {
    core: Core,
    phase: Phase,
    closing: bool,
}

impl Exit {
    spec fn rank(self) -> int {
        match self.phase {
            Phase::Wake => 6,
            Phase::Look => if self.core.engine is Idle { 3 } else { 5 },
            Phase::Inline => 4,
            Phase::Reap => 2,
            Phase::Return => 1,
            Phase::Joined => 0,
        }
    }

    spec fn advance(self, next: Exit) -> bool {
        match self.phase {
            Phase::Look => exists|step: Step| #[trigger] next.core.stepped(self.core, step)
                && next.phase == match step {
                    Step::Close if self.closing => Phase::Inline,
                    Step::Finish => if self.closing { Phase::Reap } else { Phase::Return },
                    _ => Phase::Look,
                } && next.closing == (self.closing || step is Close),
            _ => next.core == self.core && next.phase == match self.phase {
                Phase::Wake | Phase::Inline => Phase::Look,
                Phase::Reap => Phase::Return,
                _ => Phase::Joined,
            } && next.closing == (self.closing && !(self.phase is Reap)),
        }
    }
}

/// Every snapshot represents the names still in the core. After join
/// consumes the client, the set of possible names can only shrink.
spec fn snapshot(w: World, names: Seq<Ns>, x: Exit) -> bool {
    &&& x.core.wf() && !x.core.client
    &&& exists|l: Log, id: u64| #[trigger] models(w, l, x.core, id)
    &&& forall|n: Ns| #[trigger] order(x.core.names@).contains(n) ==> names.contains(n)
    &&& x.phase is Inline ==> x.core.engine is Idle
    &&& x.phase is Return || x.phase is Joined ==> !x.closing
}

proof fn drained(r: Run, names: Seq<Ns>, k: nat, x: Exit)
    requires snapshot((r.worlds)(k), names, x),
        forall|ns: Ns| #[trigger] names.contains(ns) ==> vacant(r, ns, k),
    ensures !x.core.needs_engine(),
{
    let c = x.core;
    if c.needs_engine() {
        let at = choose|a| 0 <= a < c.names@.len() && (#[trigger] c.names@[a])@.needs_engine();
        let ns = ns_text(c.names@[at].ns);
        assert(order(c.names@)[at] == ns);
        assert(order(c.names@).contains(ns));
        state_found(c.names@, ns, at);
        assert(state(c.names@, ns).needs_engine());
        assert(vacant(r, ns, k));
        assert(false);
    }
}

proof fn join(t: Trace, names: Seq<Ns>, i: nat, stable: nat, x: spec_fn(nat) -> Exit,
    polled: spec_fn(nat) -> bool) -> (j: nat)
    requires
        t.valid(), t.stable(stable),
        forall|ns: Ns| #[trigger] names.contains(ns) ==> left(t.run, ns, i),
        forall|k: nat| i <= k ==> #[trigger] snapshot((t.run.worlds)(k), names, x(k)),
        forall|k: nat| i <= k && !#[trigger] x(k).core.needs_engine() ==> (
            if polled(k) { x(k).advance(x(k + 1)) } else { x(k + 1) == x(k) }),
        forall|k: nat| i <= k ==> #[trigger] later(polled, k),
    ensures i <= j, x(j).phase is Joined, !x(j).closing,
{
    let from = if i < stable { stable } else { i };
    assert(t.stable(from));
    assert forall|ns: Ns| #[trigger] names.contains(ns) implies left(t.run, ns, from) by {
        assert(left(t.run, ns, i));
    }
    let start = disconnect(t, names, from);
    let rank = |k: nat| x(k).rank();
    let done = |k: nat| x(k).phase is Joined;
    assert forall|k: nat| start <= k && !#[trigger] done(k) implies
        rank(k + 1) <= rank(k) && (polled(k) ==> rank(k + 1) < rank(k)) by {
        assert(snapshot((t.run.worlds)(k), names, x(k)));
        assert forall|n: Ns| #[trigger] names.contains(n) implies vacant(t.run, n, k) by {
            assert(left(t.run, n, start));
            stays_free(t.run, n, start, k);
        }
        drained(t.run, names, k, x(k));
        if polled(k) {
            assert(x(k).advance(x(k + 1)));
            if x(k).phase is Look {
                let step = choose|s: Step| #[trigger] x(k + 1).core.stepped(x(k).core, s);
                shutdown(x(k).core, x(k + 1).core, step);
            }
        } else {
            assert(x(k + 1) == x(k));
        }
    }
    let j = runs_out(rank, done, polled, start);
    assert(snapshot((t.run.worlds)(j), names, x(j)));
    j
}

} // verus!
