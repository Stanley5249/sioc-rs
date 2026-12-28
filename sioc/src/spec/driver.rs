//! What the driver may assume of its lock and its waits, and what it promises
//! the core.

use tokio::sync::mpsc::{self, OwnedPermit};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SetOnce, SetOnceError, oneshot};
use tokio::task::{AbortHandle, JoinError, JoinSet};
use tokio::time::Sleep;
use vstd::prelude::*;

use crate::ack::AckSender;
use crate::engine::ClientMessage;
use crate::error::{SessionError, TerminalError};
use crate::manager::core::{self, Write};
use crate::manager::driver::{Event, Io};
use crate::manager::io::{Lock, Ready};
use crate::manager::proof::*;
use crate::manager::{Core, Handle, Message, Waiter};
use crate::packet::ServerPacket;
use crate::parser;
use crate::spec::client::Client;
use crate::spec::engine::{max_capacity, sent, shared_value};
use crate::spec::outside::*;
use crate::spec::wire::Frame;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExOwnedPermit<T>(OwnedPermit<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExJoinSet<T>(JoinSet<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExAbortHandle(AbortHandle);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSleep(Sleep);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSemaphore(Semaphore);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSlot(OwnedSemaphorePermit);

/// Whoever waits for a slot gets an error instead.
pub uninterp spec fn shut(slots: Semaphore) -> bool;

pub assume_specification[ Semaphore::new ](slots: usize) -> Semaphore
    requires
        slots <= max_capacity(),
;

pub assume_specification[ Semaphore::close ](slots: &Semaphore)
    ensures
        shut(*slots),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSetOnce<T>(SetOnce<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSetOnceError<T>(SetOnceError<T>);

/// Whoever waits for the value gets one.
pub uninterp spec fn known<T>(cell: SetOnce<T>) -> bool;

pub assume_specification<T>[ SetOnce::<T>::new ]() -> SetOnce<T>;

pub assume_specification<T>[ SetOnce::<T>::set ](cell: &SetOnce<T>, value: T) -> Result<(), SetOnceError<T>>
    ensures
        known(*cell),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExJoinHandle<T>(tokio::task::JoinHandle<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExOneshot<T>(oneshot::Sender<T>);

pub assume_specification<T>[ oneshot::Sender::<T>::send ](tx: oneshot::Sender<T>, value: T) -> Result<(), T>
    ensures
        delivered(tx) == value,
    opens_invariants none
    no_unwind
;

/// What the other end got.
pub uninterp spec fn delivered<T>(tx: oneshot::Sender<T>) -> T;

/// Whether the other end is gone.
pub uninterp spec fn closed<T>(tx: oneshot::Sender<T>) -> bool;

pub assume_specification<T>[ oneshot::Sender::<T>::is_closed ](tx: &oneshot::Sender<T>) -> (out: bool)
    ensures
        out ==> closed(*tx),
;

// What the core's words mean for the real handle and waiter.

pub(crate) broadcast axiom fn handle_auth(handle: Handle)
    ensures
        #[trigger] auth_of(handle) == handle.auth,
;

pub(crate) broadcast axiom fn handle_inbox(handle: Handle)
    ensures
        #[trigger] inbox(handle) == sent(handle.packet_tx),
;

pub(crate) broadcast axiom fn handle_reach(handle: Handle)
    ensures
        #[trigger] reach(handle) == if shared_value(handle.connection) == 0 {
            None
        } else {
            Some(shared_value(handle.connection))
        },
;

pub(crate) broadcast axiom fn handle_ended(handle: Handle)
    ensures
        #[trigger] ended(handle) == (known(*handle.reason) && shut(*handle.capacity)),
;

pub(crate) broadcast axiom fn waiter_left(waiter: Waiter)
    ensures
        #[trigger] left(waiter) == waiter.submitted,
;

pub(crate) uninterp spec fn asked_by(tx: Option<AckSender>) -> int;

pub(crate) broadcast axiom fn waiter_request(waiter: Waiter)
    ensures
        #[trigger] request(waiter) == asked_by(waiter.tx),
;

pub(crate) broadcast axiom fn waiter_gave_up(waiter: Waiter)
    ensures
        #[trigger] gave_up(waiter) == (waiter.tx is None || closed(waiter.tx->0)),
;

pub(crate) broadcast axiom fn waiter_answer(waiter: Waiter)
    ensures
        #[trigger] answer(waiter) == delivered(waiter.tx->0)->Ok_0,
;

pub assume_specification[ tokio::time::sleep ](delay: ::core::time::Duration) -> Sleep;

/// Includes completed tasks until the driver joins them.
pub uninterp spec fn outstanding<T>(set: JoinSet<T>) -> nat;

pub assume_specification<T>[ JoinSet::<T>::new ]() -> (set: JoinSet<T>)
    ensures outstanding(set) == 0,
;

pub assume_specification<T>[ JoinSet::<T>::is_empty ](set: &JoinSet<T>) -> (empty: bool)
    ensures empty == (outstanding(*set) == 0),
;

pub assume_specification<T: Send + 'static, F: Future<Output = T> + Send + 'static>[ JoinSet::<T>::spawn ](
    set: &mut JoinSet<T>,
    task: F,
) -> AbortHandle
    ensures outstanding(*final(set)) == outstanding(*old(set)) + 1,
;

pub assume_specification<T>[ <mpsc::Sender<T> as Clone>::clone ](tx: &mpsc::Sender<T>) -> mpsc::Sender<T>;

pub assume_specification[ SessionError::summary ](error: &SessionError) -> TerminalError;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExMutex<T: ?Sized>(std::sync::Mutex<T>);

pub assume_specification<T>[ std::sync::Mutex::<T>::new ](value: T) -> std::sync::Mutex<T>;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExNotify(tokio::sync::Notify);

pub assume_specification[ tokio::sync::Notify::new ]() -> tokio::sync::Notify;

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExLock<'a>(Lock<'a>);

#[verifier::external_type_specification]
pub(crate) struct ExReady(Ready);

// What the lock keeps for a core that Verus does not know, because Loom checks
// the lock with another one.

/// What holds whenever the lock is free.
pub uninterp spec fn sound<C>(core: C) -> bool;

/// What a handle may change.
pub uninterp spec fn changes<C>(new: C, old: C) -> bool;

pub(crate) broadcast axiom fn core_sound(core: Core)
    ensures
        #[trigger] sound(core) == core.wf(),
;

pub(crate) broadcast axiom fn core_changes(new: Core, old: Core)
    ensures
        #[trigger] changes(new, old) == asked(new, old),
;

/// A handle lets the client go or acts on one name.
pub(crate) open spec fn asked(new: Core, old: Core) -> bool {
    ||| new == (core::Core { client: false, ..old })
    ||| exists|ns: Seq<char>| #[trigger] new.same_but(old, ns) && acted(new, old, ns)
}

pub(crate) open spec fn acted(new: Core, old: Core, ns: Seq<char>) -> bool {
    let (is, was) = (new.at(ns), old.at(ns));
    &&& old.held is None ==> new.held is None
    &&& {
        // The call failed.
        ||| is == was
        ||| is == was.leave() && was.socket is Some
        ||| was.socket is None && exists|id| old.next_id < id <= new.next_id && is == #[trigger] was.connect(id)
        ||| was.socket is Some && exists|message, kind| is == #[trigger] was.accept(message, kind)
            && (kind is Reply ==> was.wire is Connected)
    }
}

/// The state of the engine that the driver left in the core.
pub(crate) uninterp spec fn engine(lock: Lock) -> core::Engine;

/// Whether the driver left a held packet.
pub(crate) uninterp spec fn holding(lock: Lock) -> bool;

/// The last number for a connection.
pub(crate) uninterp spec fn last(lock: Lock) -> u64;

/// What the driver finds when it takes the lock.
pub(crate) open spec fn seen(lock: Lock, core: Core) -> bool {
    &&& core.wf()
    &&& core.engine == engine(lock)
    &&& core.held is Some ==> holding(lock)
}

/// What a permit put into its queue.
pub uninterp spec fn carries<T>(permit: OwnedPermit<T>) -> T;

pub assume_specification<T>[ OwnedPermit::<T>::send ](permit: OwnedPermit<T>, value: T) -> mpsc::Sender<T>
    ensures
        carries(permit) == value,
;

impl<F> Io<F> {
    pub(crate) open spec fn kind(self) -> core::Engine {
        match self {
            Io::Idle => core::Engine::Idle,
            Io::Retrying(_) | Io::Opening(_) => core::Engine::Opening,
            Io::Open(_) => core::Engine::Open,
        }
    }

    pub(crate) open spec fn wf(self) -> bool {
        match self {
            Io::Open(session) => session.decoder.wf(),
            _ => true,
        }
    }
}

/// Which events can come out of a wait, and what they leave.
pub(crate) open spec fn happened<F>(new: Io<F>, old: Io<F>, held: bool, event: Option<Event>) -> bool {
    &&& new.wf() || event is Some && event->0 is Failed
    &&& new.kind() == if event == Some(Event::Opened) { core::Engine::Open } else { old.kind() }
        || event is Some && event->0 is Failed && new is Idle
    &&& match event {
        None => true,
        Some(Event::Retry) => old is Retrying,
        Some(Event::Opened) => old is Opening,
        Some(Event::Packet(..)) => old is Open && !held,
        Some(Event::Failed(_)) => old is Opening || old is Open && !held,
        Some(_) => old is Open,
    }
}

/// How the text of a control packet or a message reaches the engine.
pub(crate) open spec fn encoded(write: Write<Message>, out: ClientMessage) -> bool {
    match write {
        Write::Message(message) => out == message.packet,
        Write::Connect(ns, auth) => control(out, parser::CONNECT, ns_text(ns), ns_text(auth), None),
        Write::Disconnect(ns, receipt) => control(out, parser::DISCONNECT, ns_text(ns), seq![], Some(receipt)),
    }
}

pub(crate) open spec fn control(
    out: ClientMessage,
    kind: char,
    ns: Seq<char>,
    data: Seq<char>,
    receipt: Option<u64>,
) -> bool {
    &&& out.text@ == Frame { kind, attachments: 0, ns, id: None, data }.text()
    &&& out.attachments@.len() == 0
    &&& out.receipt == receipt
}

/// A7: nothing overtakes a held packet, not even the end of the session.
pub(crate) open spec fn may_tell(core: Core, event: Event) -> bool {
    event is Packet || event is Failed ==> core.held is None
}

/// All that the driver changes under the lock.
pub(crate) open spec fn driven(new: Core, old: Core, connection: u64) -> bool {
    ||| exists|step: core::Step| #[trigger] new.stepped(old, step)
    ||| exists|event: Event, retry: bool| may_tell(old, event) && #[trigger] learned(new, old, event, retry, connection)
}

/// The core learned exactly what the event says.
pub(crate) open spec fn learned(new: Core, old: Core, event: Event, retry: bool, connection: u64) -> bool {
    match event {
        Event::Retry => new == old,
        Event::Opened => new == (core::Core { engine: core::Engine::Open, ..old }),
        Event::Packet(ns, packet) => {
            let (is, was) = (new.at(ns_text(ns)), old.at(ns_text(ns)));
            &&& new.same_but(old, ns_text(ns))
            &&& old.resolves(ns_text(ns), packet)
            &&& is == was.receive(kind_of(packet), connection)
            &&& was.passes(kind_of(packet)) ==> exists|shows: ServerPacket| {
                &&& #[trigger] shown(packet, is.wire->Connected_0, shows)
                &&& new.arrivals(ns_text(ns)) == old.arrivals(ns_text(ns)).push(shows)
            }
        },
        Event::Receipt(receipt) => {
            &&& new.same_but_names(old)
            &&& in_order(new.names@, old.names@)
            &&& new.held == old.held
            &&& forall|ns| new.at(ns) == old.at(ns).processed(receipt)
        },
        Event::Writable(permit) => {
            &&& new.same_but_names(old)
            &&& new.held == old.held
            &&& !old.has_ready() ==> new.names == old.names
            &&& old.has_ready() ==> exists|at: int, write: Write<Message>| {
                &&& #[trigger] old.first_ready(at)
                &&& #[trigger] new.took_turn(old, at, write)
                &&& encoded(write, carries(permit))
            }
        },
        Event::Room => {
            &&& new.same_but_names(old)
            &&& in_order(new.names@, old.names@)
            &&& forall|ns| new.at(ns) == old.at(ns)
            &&& forall|ns| new.arrivals(ns) == old.arrivals(ns)
        },
        Event::Failed(_) => {
            &&& new.held is None
            &&& new.next_id >= old.next_id
            &&& new.engine == if retry { core::Engine::Opening } else { core::Engine::Idle }
            &&& in_order(new.names@, old.names@)
            &&& forall|ns| new.at(ns) == if retry { old.at(ns).lose() } else { Client::<Message>::new() }
            &&& !retry ==> new.names@.len() == 0 && all_ended(old.names@, 0)
        },
    }
}

} // verus!
