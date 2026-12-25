//! Every change of the core is a run of the model in `shared.rs`, so its
//! theorems hold for the code.

use vstd::prelude::*;

use super::client::{Client, In};
use super::driver::{acted, asked, carries, control, encoded, learned, may_tell};
use super::outside::ns_text;
use super::packets::*;
use super::rules::inv;
use super::protocol::socketio::{
    Packet, assumed_server_sends, heard, model_server_keeps_its_side, protocol_server_is_modeled, read_on,
    sent_down, server_may_send, server_view, world_server_is_modeled,
};
use super::session::{Label, Msg, State, Up};
use super::shared::{Act, Chore, Ns, World, before, world_init, world_next};
use crate::engine::ClientMessage;
use crate::manager::core::{Step, Write};
use crate::manager::driver::Event;
use crate::manager::proof::*;
use crate::manager::{Core, Handle, Message, Waiter};
use crate::parser;

verus! {

/// What each name accepted so far. A [`Msg`] of the model stands for the
/// packet with its number.
pub(crate) type Log = spec_fn(Ns) -> Seq<Message>;

/// The core is in the state that the model says. `connection` is the last
/// number that the driver got.
pub(crate) open spec fn models(w: World, log: Log, core: Core, connection: u64) -> bool {
    &&& w.inv()
    &&& forall|ns: Ns| #[trigger] state(core.names@, ns) == filled((w.names)(ns).client, log(ns))
    &&& forall|ns: Ns| fits((#[trigger] (w.names)(ns)), log(ns), core.next_id, connection)
    &&& forall|a: Ns, b: Ns| w.ready(b) && #[trigger] before(order(core.names@), a, b) ==> before(w.turns, a, b)
}

pub(crate) open spec fn fits(s: State, log: Seq<Message>, next_id: u64, connection: u64) -> bool {
    s.accepted == log.len() && s.last <= next_id && s.connection <= connection
}

/// Who changed the core under the lock.
pub(crate) enum Change {
    /// A handle, as `Shared::with` demands.
    Asked,
    /// The driver, as `Lock::with` demands.
    Stepped(Step),
    Told(Event, bool),
    /// `ShutdownGuard`.
    Ended,
}

impl Change {
    pub(crate) open spec fn made(self, new: Core, old: Core, connection: u64) -> bool {
        match self {
            Change::Asked => asked(new, old),
            Change::Stepped(step) => new.stepped(old, step),
            Change::Told(event, retry) => may_tell(old, event) && learned(new, old, event, retry, connection),
            Change::Ended => new.ended(old),
        }
    }

    /// E, what the theorems take of the environment: a packet is one that the
    /// server rules allow (`assumed_server_sends`), and a receipt keeps R1
    /// (`State::assumed_receipt`). The model has no acks, because they change
    /// nothing but the waiters, and `Core::receive` keeps P3 for any ack.
    pub(crate) open spec fn environment(self, w: World) -> bool {
        match self {
            Change::Told(Event::Packet(ns, packet), _) => kind_of(packet) is Ack
                || assumed_server_sends((w.names)(ns_text(ns)), heard(kind_of(packet))),
            Change::Told(Event::Receipt(receipt), _) => forall|ns: Ns| #[trigger] (w.names)(ns).assumed_receipt(receipt),
            _ => true,
        }
    }
}

/// Some steps of the model, one after the other.
pub(crate) struct Path {
    pub worlds: Seq<World>,
    pub acts: Seq<Act>,
}

impl Path {
    pub(crate) open spec fn legal(self) -> bool {
        &&& self.worlds.len() == self.acts.len() + 1
        &&& forall|i: int| 0 <= i < self.acts.len() ==> #[trigger] self.steps(i)
    }

    pub(crate) open spec fn steps(self, i: int) -> bool {
        self.worlds[i].next(self.worlds[i + 1], self.acts[i])
    }

    pub(crate) open spec fn at(w: World) -> Self {
        Path { worlds: seq![w], acts: seq![] }
    }

    pub(crate) open spec fn then(self, act: Act, w: World) -> Self {
        Path { worlds: self.worlds.push(w), acts: self.acts.push(act) }
    }
}

/// One path after the other.
proof fn joined(first: Path, then: Path) -> (out: Path)
    requires
        first.legal(),
        then.legal(),
        first.worlds.last() == then.worlds.first(),
    ensures
        out.legal(),
        out.worlds.first() == first.worlds.first(),
        out.worlds.last() == then.worlds.last(),
    decreases then.acts.len(),
{
    if then.acts.len() == 0 {
        first
    } else {
        let w = then.worlds[1];
        let act = then.acts[0];
        assert(then.steps(0));
        longer(first, act, w);
        let rest = Path { worlds: then.worlds.drop_first(), acts: then.acts.drop_first() };
        assert forall|i: int| 0 <= i < rest.acts.len() implies #[trigger] rest.steps(i) by {
            assert(then.steps(i + 1));
        }
        joined(first.then(act, w), rest)
    }
}

proof fn longer(path: Path, act: Act, w: World)
    requires
        path.legal(),
        path.worlds.last().next(w, act),
    ensures
        path.then(act, w).legal(),
        path.then(act, w).worlds.last() == w,
        path.then(act, w).worlds.first() == path.worlds.first(),
{
    let next = path.then(act, w);
    assert forall|i: int| 0 <= i < next.acts.len() implies #[trigger] next.steps(i) by {
        if i < path.acts.len() {
            assert(path.steps(i));
        }
    }
}

/// The names of a core that use their turns or not.
proof fn in_use(core: Core, ns: Ns)
    requires
        core.wf(),
    ensures
        order(core.names@).no_duplicates(),
        core.at(ns) != Client::<Message>::new() ==> order(core.names@).contains(ns),
        order(core.names@).contains(ns) ==> exists|at| is_at(core.names@, ns, at),
{
    let (names, turns) = (core.names@, order(core.names@));
    assert forall|i: int, j: int| 0 <= i < j < turns.len() implies turns[i] != turns[j] by {
        assert(ns_text(names[i].ns) != ns_text(names[j].ns));
    }
    if exists|at| is_at(names, ns, at) {
        let at = choose|at| is_at(names, ns, at);
        assert(turns[at] == ns);
    } else {
        missing(names, ns);
        if turns.contains(ns) {
            assert(is_at(names, ns, turns.index_of(ns)));
        }
    }
}

/// One act that leaves the names of the core in the order of `new`.
proof fn acts(w: World, log: Log, old: Core, from: u64, act: Act, to: Log, new: Core, connection: u64) -> (path: Path)
    requires
        models(w, log, old, from),
        old.wf(),
        new.wf(),
        w.enabled(act),
        forall|ns: Ns| #[trigger] state(new.names@, ns)
            == filled((w.after(act, order(new.names@)).names)(ns).client, to(ns)),
        forall|ns: Ns| fits(#[trigger] (w.after(act, order(new.names@)).names)(ns), to(ns), new.next_id, connection),
        forall|a: Ns, b: Ns| #[trigger] before(order(new.names@), a, b) && order(old.names@).contains(b)
            && !(act is Write && act->Write_0 == b)
            ==> before(order(old.names@), a, b) && !(act is Write && act->Write_0 == a),
    ensures
        path.legal(),
        path.worlds.first() == w,
        path.worlds.last() == w.after(act, order(new.names@)),
        path.acts == seq![act],
        models(path.worlds.last(), to, new, connection),
{
    let next = w.after(act, order(new.names@));
    assert(next.takes_turns(w, act)) by {
        in_use(new, seq![]);
        assert forall|ns: Ns| (next.names)(ns).client.ready() implies #[trigger] next.turns.contains(ns) by {
            in_use(new, ns);
            assert(state(new.names@, ns) == filled((next.names)(ns).client, to(ns)));
        }
        assert forall|a: Ns, b: Ns| w.ready(b) && !(act is Write && act->Write_0 == b)
            && #[trigger] before(next.turns, a, b) implies before(w.turns, a, b)
            && !(act is Write && act->Write_0 == a) by {
            in_use(old, b);
            assert(state(old.names@, b) == filled((w.names)(b).client, log(b)));
        }
    }
    world_next(w, next, act);
    longer(Path::at(w), act, next);
    let path = Path::at(w).then(act, next);
    assert(path.acts =~= seq![act]);
    path
}

proof fn idle(w: World, log: Log, old: Core, from: u64, new: Core, connection: u64) -> (path: Path)
    requires
        models(w, log, old, from),
        old.wf(),
        forall|ns: Ns| #[trigger] state(new.names@, ns) == state(old.names@, ns),
        keeps_turns(new.names@, old.names@),
        new.next_id >= old.next_id,
        connection >= from,
    ensures
        path == Path::at(w),
        path.legal(),
        models(w, log, new, connection),
{
    assert forall|a: Ns, b: Ns| w.ready(b) && #[trigger] before(order(new.names@), a, b) implies before(w.turns, a, b) by {
        in_use(old, b);
        assert(state(old.names@, b) == filled((w.names)(b).client, log(b)));
    }
    Path::at(w)
}

proof fn asks_for(w: World, log: Log, old: Core, from: u64, new: Core, connection: u64) -> (out: (Path, Log))
    requires
        models(w, log, old, from),
        old.wf(),
        new.wf(),
        asked(new, old),
        connection >= from,
    ensures
        out.0.legal(),
        out.0.worlds.first() == w,
        models(out.0.worlds.last(), out.1, new, connection),
        out.0.worlds.last().down == w.down,
{
    hide(State::inv);
    if new.names == old.names {
        return (idle(w, log, old, from, new, connection), log);
    }
    let ns = choose|ns: Ns| #[trigger] new.same_but(old, ns) && acted(new, old, ns);
    let (is, was) = (state(new.names@, ns), state(old.names@, ns));
    let s = (w.names)(ns);
    assert(was == filled(s.client, log(ns)));
    assert forall|other: Ns| other != ns implies #[trigger] state(new.names@, other) == state(old.names@, other) by {
        assert(new.at(other) == old.at(other));
    }
    if is == was {
        (idle(w, log, old, from, new, connection), log)
    } else if is == was.leave() && was.socket is Some {
        leave_filled(s.client, log(ns));
        (acts(w, log, old, from, Act::One(ns, Label::Leave), log, new, connection), log)
    } else if was.socket is None {
        let id = choose|id| old.next_id < id <= new.next_id && is == #[trigger] was.connect(id);
        connect_filled(s.client, log(ns), id);
        (acts(w, log, old, from, Act::One(ns, Label::Connect(id)), log, new, connection), log)
    } else {
        let (message, kind) = choose|message, kind| is == #[trigger] was.accept(message, kind)
            && (kind is Reply ==> was.wire is Connected);
        let act = Act::One(ns, Label::Emit(kind));
        let to = |other: Ns| if other == ns { log(other).push(message) } else { log(other) };
        assert forall|i| 0 <= i < s.client.unsent.len() implies (#[trigger] s.client.unsent[i]).0.number < log(ns).len() by {
            numbered(s);
        }
        numbered(s);
        let msg = s.next(Label::Emit(kind)).client.unsent.last().0;
        accept_filled(s.client, log(ns), msg, message, kind);
        (acts(w, log, old, from, act, to, new, connection), to)
    }
}

/// What the engine gets with a turn is what the model sends.
pub(crate) open spec fn carried(up: Up, log: Seq<Message>, ns: Ns, out: ClientMessage) -> bool {
    match up {
        Up::Connect(_) => exists|auth: Seq<char>| #[trigger] control(out, parser::CONNECT, ns, auth, None),
        Up::Msg(msg) => out == log[msg.number as int].packet,
        Up::Disconnect => exists|receipt: u64| #[trigger] control(out, parser::DISCONNECT, ns, seq![], Some(receipt)),
    }
}

/// If a name is ready, a permit takes its turn.
pub(crate) open spec fn writes(old: Core, event: Event, path: Path, log: Log) -> bool {
    match event {
        Event::Writable(permit) if old.has_ready() => {
            let ns = path.acts.last()->Write_0;
            &&& path.acts.len() == 1 && path.acts.last() is Write
            &&& carried((path.worlds.last().names)(ns).up.last(), log(ns), ns, carries(permit))
        },
        _ => true,
    }
}

proof fn takes_turn(
    w: World,
    log: Log,
    old: Core,
    from: u64,
    new: Core,
    connection: u64,
    at: int,
    write: Write<Message>,
    out: ClientMessage,
) -> (path: Path)
    requires
        models(w, log, old, from),
        old.wf(),
        new.wf(),
        old.first_ready(at),
        new.took_turn(old, at, write),
        new.same_but_names(old),
        encoded(write, out),
        connection >= from,
    ensures
        path.legal(),
        path.worlds.first() == w,
        path.acts == seq![Act::Write(ns_text(old.names@[at].ns), new.next_id)],
        models(path.worlds.last(), log, new, connection),
        path.worlds.last().down == w.down,
        ({
            let ns = ns_text(old.names@[at].ns);
            carried((path.worlds.last().names)(ns).up.last(), log(ns), ns, out)
        }),
{
    hide(State::inv);
    broadcast use {found, state_found};

    let (names, name) = (old.names@, old.names@[at]);
    let ns = ns_text(name.ns);
    let act = Act::Write(ns, new.next_id);
    let s = (w.names)(ns);
    let rest = names.remove(at);
    assert(is_at(names, ns, at));
    assert(state(names, ns) == name@);
    removed(rest, names, at);
    pushed(new.names@, rest, new.names@.last());
    assert(is_at(new.names@, ns, rest.len() as int));
    assert forall|other: Ns| other != ns implies #[trigger] state(new.names@, other) == state(names, other) by {
        assert(state(rest, other) == state(names, other));
    }
    write_filled(s.client, log(ns), new.next_id);

    in_use(old, ns);
    assert forall|other: Ns| #[trigger] before(w.turns, other, ns) implies !w.ready(other) by {
        if w.ready(other) {
            in_use(old, other);
            assert(state(names, other) == filled((w.names)(other).client, log(other)));
            let k = choose|k| is_at(names, other, k);
            assert(names[k]@.ready());
            assert(at < k || k == at);
            if at < k {
                assert(order(names)[at] == ns && order(names)[k] == other);
                assert(before(order(names), ns, other));
                assert(before(w.turns, ns, other));
            }
        }
    }
    assert(w.enabled(act));
    let turns = order(new.names@);
    assert forall|a: Ns, b: Ns| #[trigger] before(turns, a, b) && order(names).contains(b) && b != ns
        implies before(order(names), a, b) && a != ns by {
        let (i, j) = choose|i: int, j: int| 0 <= i < j < turns.len() && #[trigger] turns[i] == a && #[trigger] turns[j] == b;
        assert(turns[rest.len() as int] == ns);
        assert(j < rest.len());
        assert(order(rest)[i] == a && order(rest)[j] == b);
        assert(before(order(rest), a, b));
        if a == ns {
            assert(is_at(rest, ns, i));
        }
    }
    let path = acts(w, log, old, from, act, log, new, connection);
    let up = s.next(Label::Write(new.next_id)).up.last();
    match write {
        Write::Connect(_, auth) => assert(control(out, parser::CONNECT, ns, ns_text(auth), None)),
        Write::Disconnect(_, receipt) => assert(control(out, parser::DISCONNECT, ns, seq![], Some(receipt))),
        Write::Message(_) => {},
    }
    path
}

/// The connection is lost and every socket ends.
proof fn ends(w: World, log: Log, old: Core, from: u64, new: Core, connection: u64) -> (path: Path)
    requires
        models(w, log, old, from),
        old.wf(),
        new.names@.len() == 0,
        new.next_id >= old.next_id,
        connection >= from,
    ensures
        path.legal(),
        path.worlds.first() == w,
        models(path.worlds.last(), log, new, connection),
        path.worlds.last().down.len() == 0,
{
    hide(State::inv);
    broadcast use new_filled;

    let turns = order(old.names@);
    let next = w.after(Act::Lose, turns);
    assert(next.takes_turns(w, Act::Lose)) by {
        in_use(old, seq![]);
        assert forall|ns: Ns| (next.names)(ns).client.ready() implies #[trigger] turns.contains(ns) by {
            in_use(old, ns);
            assert(state(old.names@, ns) == filled((w.names)(ns).client, log(ns)));
        }
        assert forall|a: Ns, b: Ns| w.ready(b) && #[trigger] before(turns, a, b) implies before(w.turns, a, b) by {}
    }
    world_next(w, next, Act::Lose);
    longer(Path::at(w), Act::Lose, next);
    let path = leaves(Path::at(w).then(Act::Lose, next), old.names@, 0);
    let last = path.worlds.last();
    assert forall|ns: Ns| #[trigger] (last.names)(ns).client == Client::<Msg>::new() by {
        assert(same_client((last.names)(ns), (next.names)(ns)));
        if exists|i| is_at(old.names@, ns, i) {
            let i = choose|i| is_at(old.names@, ns, i);
            assert(is_at(old.names@, ns, i));
        } else {
            missing(old.names@, ns);
            assert(state(old.names@, ns) == filled((w.names)(ns).client, log(ns)));
            new_from_filled((w.names)(ns).client, log(ns));
            assert(Client::<Msg>::new().lose().unsent =~= Seq::empty());
        }
    }
    assert forall|ns: Ns| #[trigger] state(new.names@, ns) == filled((last.names)(ns).client, log(ns)) by {
        missing(new.names@, ns);
    }
    assert forall|ns: Ns| fits(#[trigger] (last.names)(ns), log(ns), new.next_id, connection) by {
        assert(same_client((last.names)(ns), (next.names)(ns)));
        assert(fits((w.names)(ns), log(ns), old.next_id, from));
    }
    path
}

/// The sockets from `at` on leave, after the connection was lost.
proof fn leaves(path: Path, names: Names<Handle, Message, Waiter>, at: int) -> (out: Path)
    requires
        path.legal(),
        path.worlds.last().inv(),
        0 <= at <= names.len(),
        forall|ns: Ns| (#[trigger] (path.worlds.last().names)(ns)).client.wire is Idle,
        forall|ns: Ns, i: int| i < at && #[trigger] is_at(names, ns, i)
            ==> (path.worlds.last().names)(ns).client == Client::<Msg>::new(),
    ensures
        out.legal(),
        out.worlds.first() == path.worlds.first(),
        out.worlds.last().inv(),
        out.worlds.last().down == path.worlds.last().down,
        forall|ns: Ns| #[trigger] same_client((out.worlds.last().names)(ns), (path.worlds.last().names)(ns)),
        forall|ns: Ns, i: int| #[trigger] is_at(names, ns, i)
            ==> (out.worlds.last().names)(ns).client == Client::<Msg>::new(),
    decreases names.len() - at,
{
    hide(State::inv);
    let w = path.worlds.last();
    if at == names.len() {
        return path;
    }
    let ns = ns_text(names[at].ns);
    let s = (w.names)(ns);
    if s.client.socket is None {
        inv(s);
        assert(s.client.valid()) by { reveal(State::inv); }
        assert(s.client.unsent =~= Seq::empty());
        return leaves(path, names, at + 1);
    }
    let act = Act::One(ns, Label::Leave);
    let next = w.after(act, w.turns);
    assert(w.enabled(act));
    assert(next.takes_turns(w, act));
    world_next(w, next, act);
    longer(path, act, next);
    let out = leaves(path.then(act, next), names, at + 1);
    assert forall|other: Ns| #[trigger] same_client((out.worlds.last().names)(other), (w.names)(other)) by {
        assert(same_client((out.worlds.last().names)(other), (next.names)(other)));
    }
    out
}

/// Leaving changes nothing but the client, which gets no new socket.
pub(crate) open spec fn same_client(new: State, old: State) -> bool {
    &&& new.accepted == old.accepted && new.last == old.last && new.connection == old.connection
    &&& new.client == old.client || new.client == Client::<Msg>::new()
}

proof fn begins(core: Core, log: Log)
    requires
        core.names@.len() == 0,
        forall|ns: Ns| #[trigger] log(ns).len() == 0,
    ensures
        models(World::new(), log, core, 0),
{
    broadcast use new_filled;

    world_init();
    assert forall|ns: Ns| #[trigger] state(core.names@, ns) == filled((World::new().names)(ns).client, log(ns)) by {
        missing(core.names@, ns);
    }
    assert forall|ns: Ns| fits(#[trigger] (World::new().names)(ns), log(ns), core.next_id, 0) by {
        assert(log(ns).len() == 0);
    }
}

/// Whatever the server does, the core is still in the state of the model.
proof fn server_acts(w: World, log: Log, core: Core, connection: u64, act: Act, next: World)
    requires
        models(w, log, core, connection),
        act is Serve || act is One && (act->One_1 is Forget || act->One_1 is Answer || act->One_1 is Kick || act->One_1 is Push),
        w.next(next, act),
        next.turns == w.turns,
    ensures
        models(next, log, core, connection),
{
    hide(State::inv);
    world_next(w, next, act);
    assert forall|ns: Ns| (#[trigger] (next.names)(ns)).client == (w.names)(ns).client
        && fits((next.names)(ns), log(ns), core.next_id, connection) by {
        assert(fits((w.names)(ns), log(ns), core.next_id, connection));
    }
}

/// Every change under the lock is a run of the model. It starts in the state
/// that the model gave the core before, and ends in the one after.
pub(crate) proof fn follows(w: World, log: Log, old: Core, from: u64, change: Change, new: Core, connection: u64) -> (out: (
    Path,
    Log,
))
    requires
        models(w, log, old, from),
        old.wf(),
        new.wf(),
        change.made(new, old, connection),
        change.environment(w),
        w.down.len() == 0,
        connection > from,
    ensures
        out.0.legal(),
        out.0.worlds.first() == w,
        models(out.0.worlds.last(), out.1, new, connection),
        // The server's packets go straight through, so none waits between
        // changes.
        out.0.worlds.last().down.len() == 0,
        change matches Change::Told(event, _) ==> writes(old, event, out.0, log),
{
    match change {
        Change::Asked => asks_for(w, log, old, from, new, connection),
        Change::Stepped(Step::Close) | Change::Ended => (ends(w, log, old, from, new, connection), log),
        Change::Stepped(_) => (idle(w, log, old, from, new, connection), log),
        Change::Told(event, retry) => (hears(w, log, old, from, event, retry, new, connection), log),
    }
}

/// The server reads on until it read `count` more packets of `ns`. That
/// changes nothing that the core shows.
proof fn reads(path: Path, log: Log, core: Core, from: u64, ns: Ns, count: nat) -> (out: Path)
    requires
        path.legal(),
        models(path.worlds.last(), log, core, from),
        count <= (path.worlds.last().names)(ns).up.len(),
    ensures
        out.legal(),
        out.worlds.first() == path.worlds.first(),
        models(out.worlds.last(), log, core, from),
        out.worlds.last().down == path.worlds.last().down,
        out.worlds.last().turns == path.worlds.last().turns,
        forall|other: Ns| (#[trigger] (out.worlds.last().names)(other)).client == (path.worlds.last().names)(other).client,
        forall|other: Ns| (#[trigger] (out.worlds.last().names)(other)).down == (path.worlds.last().names)(other).down,
        ({
            let (s, t) = ((path.worlds.last().names)(ns), (out.worlds.last().names)(ns));
            server_view(t.member) == read_on(server_view(s.member), s.up, count)
        }),
    decreases path.worlds.last().up.len(),
{
    hide(State::inv);
    let w = path.worlds.last();
    let s = (w.names)(ns);
    if count == 0 {
        return path;
    }
    assert(w.up.len() > 0) by {
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        assert(w.up.to_multiset().count(ns) > 0);
    }
    let first = w.up.first();
    let next = w.after(Act::Serve, w.turns);
    world_server_is_modeled(w, ns, true);
    assert(next.takes_turns(w, Act::Serve));
    assert(w.next(next, Act::Serve));
    world_next(w, next, Act::Serve);
    server_acts(w, log, core, from, Act::Serve, next);
    longer(path, Act::Serve, next);
    let longer_path = path.then(Act::Serve, next);
    if first == ns {
        assert(w.up[0] == ns);
        model_server_keeps_its_side(s, Label::Serve);
        assert((next.names)(ns).up == s.up.drop_first());
        reads(longer_path, log, core, from, ns, (count - 1) as nat)
    } else {
        reads(longer_path, log, core, from, ns, count)
    }
}

/// E lets the server send the next packet of `ns`, so the model's server can:
/// it reads on as far as the rules need, then sends it as the only packet on
/// the way.
proof fn sends(w: World, log: Log, core: Core, from: u64, ns: Ns, kind: In) -> (out: Path)
    requires
        models(w, log, core, from),
        w.down.len() == 0,
        !(kind is Ack),
        assumed_server_sends((w.names)(ns), heard(kind)),
    ensures
        out.legal(),
        out.worlds.first() == w,
        models(out.worlds.last(), log, core, from),
        out.worlds.last().down == seq![ns],
        (out.worlds.last().names)(ns).down.len() == 1,
        (out.worlds.last().names)(ns).down.first().kind() == kind,
        forall|other: Ns| (#[trigger] (out.worlds.last().names)(other)).client == (w.names)(other).client,
        forall|other: Ns| #[trigger] fits((out.worlds.last().names)(other), log(other), core.next_id, from),
{
    hide(State::inv);
    broadcast use vstd::seq_lib::group_to_multiset_ensures;
    let s = (w.names)(ns);
    let packet = heard(kind);
    let count = choose|count: nat| count <= s.up.len() && #[trigger] server_may_send(read_on(server_view(s.member), s.up, count), packet);
    let read = reads(Path::at(w), log, core, from, ns, count);
    let w1 = read.worlds.last();
    let s1 = (w1.names)(ns);
    assert(server_may_send(server_view(s1.member), packet));
    assert(s1.down.len() == 0) by { assert(w1.down.len() == 0); }
    let label = match packet {
        Packet::Connect => Label::Answer { accept: true },
        Packet::ConnectError => Label::Answer { accept: false },
        Packet::Event => Label::Push,
        _ => Label::Kick,
    };
    let act = Act::One(ns, label);
    protocol_server_is_modeled(s1);
    world_server_is_modeled(w1, ns, packet is Connect);
    let w2 = w1.after(act, w1.turns);
    assert(w2.takes_turns(w1, act));
    assert(w1.next(w2, act));
    world_next(w1, w2, act);
    longer(read, act, w2);
    let out = read.then(act, w2);
    assert(w2.down =~= seq![ns]);
    assert(sent_down(s1.next(label).down.last()) == packet);
    assert((w2.names)(ns).down == seq![s1.next(label).down.last()]);
    assert forall|other: Ns| #[trigger] fits((w2.names)(other), log(other), core.next_id, from) by {
        assert(fits((w.names)(other), log(other), core.next_id, from));
    }
    assert(models(w2, log, core, from)) by {
        assert forall|other: Ns| #[trigger] state(core.names@, other) == filled((w2.names)(other).client, log(other)) by {
            assert(state(core.names@, other) == filled((w.names)(other).client, log(other)));
        }
    }
    out
}

proof fn hears(w: World, log: Log, old: Core, from: u64, event: Event, retry: bool, new: Core, connection: u64) -> (path: Path)
    requires
        models(w, log, old, from),
        old.wf(),
        new.wf(),
        learned(new, old, event, retry, connection),
        Change::Told(event, retry).environment(w),
        w.down.len() == 0,
        connection > from,
    ensures
        path.legal(),
        path.worlds.first() == w,
        models(path.worlds.last(), log, new, connection),
        path.worlds.last().down.len() == 0,
        writes(old, event, path, log),
{
    hide(State::inv);
    broadcast use {lose_filled, receive_filled};

    match event {
        Event::Retry | Event::Opened | Event::Room => {
            assert forall|ns: Ns| #[trigger] state(new.names@, ns) == state(old.names@, ns) by {
                assert(new.at(ns) == old.at(ns));
            }
            idle(w, log, old, from, new, connection)
        },
        Event::Packet(name, packet) => {
            let ns = ns_text(name);
            assert forall|other: Ns| other != ns implies #[trigger] state(new.names@, other) == state(old.names@, other) by {
                assert(new.at(other) == old.at(other));
            }
            assert(state(old.names@, ns) == filled((w.names)(ns).client, log(ns)));
            if kind_of(packet) is Ack {
                idle(w, log, old, from, new, connection)
            } else {
                assert(fits((w.names)(ns), log(ns), old.next_id, from));
                let sent = sends(w, log, old, from, ns, kind_of(packet));
                let w2 = sent.worlds.last();
                assert(fits((w2.names)(ns), log(ns), old.next_id, from));
                let delivered = acts(w2, log, old, from, Act::Deliver(connection), log, new, connection);
                joined(sent, delivered)
            }
        },
        Event::Receipt(receipt) => {
            assert forall|ns: Ns| #[trigger] state(new.names@, ns)
                == filled((w.names)(ns).client.processed(receipt), log(ns)) by {
                assert(new.at(ns) == old.at(ns).processed(receipt));
            }
            acts(w, log, old, from, Act::Receipt(receipt), log, new, connection)
        },
        Event::Writable(permit) => {
            if old.has_ready() {
                let (at, write) = choose|at: int, write: Write<Message>| {
                    &&& #[trigger] old.first_ready(at)
                    &&& #[trigger] new.took_turn(old, at, write)
                    &&& encoded(write, carries(permit))
                };
                takes_turn(w, log, old, from, new, connection, at, write, carries(permit))
            } else {
                idle(w, log, old, from, new, connection)
            }
        },
        Event::Failed(_) => {
            if retry {
                assert forall|ns: Ns| #[trigger] state(new.names@, ns) == filled((w.names)(ns).client.lose(), log(ns)) by {
                    assert(new.at(ns) == old.at(ns).lose());
                }
                acts(w, log, old, from, Act::Lose, log, new, connection)
            } else {
                ends(w, log, old, from, new, connection)
            }
        },
    }
}

/// A1: the driver asks an open engine for room exactly while the model has a
/// message to write.
proof fn asks_for_room(w: World, log: Log, core: Core, connection: u64)
    requires
        models(w, log, core, connection),
        core.wf(),
        core.engine is Open,
    ensures
        core.has_ready() <==> Chore::Write.is_owed(w),
{
    broadcast use {state_found, missing};

    let names = core.names@;
    if core.has_ready() {
        let at = choose|at: int| 0 <= at < names.len() && (#[trigger] names[at])@.ready();
        let ns = ns_text(names[at].ns);
        assert(is_at(names, ns, at));
        assert(state(names, ns) == filled((w.names)(ns).client, log(ns)));
        assert(w.ready(ns));
    }
    if Chore::Write.is_owed(w) {
        let ns = choose|ns: Ns| #[trigger] w.ready(ns);
        assert(state(names, ns) == filled((w.names)(ns).client, log(ns)));
        in_use(core, ns);
        let at = choose|at| is_at(names, ns, at);
        assert(names[at]@.ready());
    }
}

} // verus!
