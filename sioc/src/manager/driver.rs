//! The task that runs an engine for the core.

use std::pin::Pin;

use bytestring::ByteString;
use tokio::sync::mpsc::{self, OwnedPermit};
use tokio::task::JoinSet;
use tokio::time::Sleep;
#[cfg(verus_only)]
use {super::proof::*, crate::spec::driver::*, vstd::prelude::*};

use super::core::{Step, Write};
use super::io::{self, Lock, Ready};
use super::{Backoff, Core, Message, ShutdownGuard};
use crate::engine::{self, ClientMessage, Engine};
use crate::error::{SessionError, TerminalError};
use crate::packet::ServerPacket;
use crate::parser::{self, Decoded, Decoder};

/// The I/O behind the core's engine state.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Io<F> {
    Idle,
    Retrying(Pin<Box<Sleep>>),
    Opening(Pin<Box<F>>),
    Open(Session),
}

#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Session {
    pub(crate) engine: Engine,
    pub(crate) decoder: Decoder,
}

#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Event {
    /// The delay before the next attempt is over.
    Retry,
    Opened,
    Packet(ByteString, Decoded),
    Receipt(u64),
    Writable(OwnedPermit<ClientMessage>),
    /// The receiver of the held packet took another one.
    Room,
    /// The attempt or the session ended.
    Failed(SessionError),
}

#[cfg_attr(verus_only, verus_verify)]
impl Session {
    /// Waits for the next event, or returns `None` once the engine ended.
    /// Cancel safe.
    #[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out =>
        requires old(self).decoder.wf(),
        ensures
            final(self).decoder.wf() || out is Some && out->0 is Failed,
            out is None ==> held is None,
            out is Some ==> match out->0 {
                Event::Packet(..) | Event::Failed(_) => held is None,
                Event::Receipt(_) | Event::Writable(_) | Event::Room => true,
                _ => false,
            },
    ))]
    async fn next(
        &mut self,
        held: Option<mpsc::Sender<ServerPacket>>,
        writable: bool,
    ) -> Option<Event> {
        #[cfg_attr(verus_only, verifier::loop_isolation(false), verus_spec(invariant self.decoder.wf()))]
        loop {
            let sending = io::Sending {
                client_tx: &self.engine.client_tx,
                receipts: &mut self.engine.receipts,
            };
            if let Some(held) = &held {
                return Some(io::room(held, sending, writable).await);
            }
            let message = match io::ready(&mut self.engine.server_rx, sending, writable).await {
                Ready::Message(message) => message?,
                Ready::Event(event) => return Some(event),
            };
            match self.decoder.add(message) {
                Ok(Some((ns, packet))) => return Some(Event::Packet(ns, packet)),
                Ok(None) => {}
                Err(error) => return Some(Event::Failed(error)),
            }
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl<F: Future<Output = Result<Engine, SessionError>>> Io<F> {
    /// Waits for the next event. Cancel safe.
    #[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(event =>
        requires old(self).wf(),
        ensures happened(*final(self), *old(self), held is Some, Some(event)),
    ))]
    pub(crate) async fn next(
        &mut self,
        held: Option<mpsc::Sender<ServerPacket>>,
        writable: bool,
    ) -> Event {
        let session = match self {
            Self::Idle => return std::future::pending().await,
            Self::Retrying(sleep) => {
                sleep.await;
                return Event::Retry;
            }
            Self::Opening(opening) => {
                let engine = match opening.await {
                    Ok(engine) => engine,
                    Err(error) => return Event::Failed(error),
                };
                let decoder = Decoder::new();
                *self = Self::Open(Session { engine, decoder });
                return Event::Opened;
            }
            Self::Open(session) => session,
        };
        if let Some(event) = session.next(held, writable).await {
            return event;
        }
        let result = (&mut session.engine.task).await;
        // The task is over and must not be awaited again, so `switch` finds
        // nothing to close.
        *self = Self::Idle;
        Event::Failed(match result {
            Ok(Ok(())) => SessionError::Failure(TerminalError::PeerClosed),
            Ok(Err(error)) => error,
            Err(error) => engine::io::stopped(error),
        })
    }

    /// Moves on, if there is a `next`, and closes the engine of the session
    /// that ends. Dropping an attempt may run a custom connector's destructor,
    /// which may use a handle, so the lock must be free.
    #[cfg_attr(verus_only, verus_spec(requires outstanding(*old(closing)) <= 1, ensures
        outstanding(*final(closing)) <= 1,
        *final(self) == match next { Some(next) => next, None => *old(self) },
    ))]
    async fn switch(&mut self, next: Option<Self>, closing: &mut JoinSet<()>) {
        let Some(next) = next else {
            return;
        };
        if let Self::Open(session) = std::mem::replace(self, next) {
            // A9: overlap one close with the next session, even under churn.
            if closing.is_empty() {
                closing.spawn(session.engine.close());
            } else {
                session.engine.close().await;
            }
        }
    }
}

/// Runs the manager until no namespace is open and the client is dropped.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(requires open.requires(())))]
pub(crate) async fn run<C, F>(guard: ShutdownGuard, open: C, mut backoff: Option<Backoff>)
where
    C: Fn() -> F,
    F: Future<Output = Result<Engine, SessionError>>,
{
    let shared = &guard.0;
    let mut lock = Lock::new(shared);
    let mut io = Io::Idle;
    let mut closing = JoinSet::new();
    #[cfg_attr(verus_only, verus_spec(invariant
        open.requires(()),
        io.wf(),
        io.kind() == engine(lock),
        outstanding(closing) <= 1,
        holding(lock) ==> engine(lock) is Open,
    ))]
    loop {
        let (step, held, writable) = lock.with(look);
        let next = match step {
            Step::Open => {
                reset(&mut backoff);
                Some(Io::Opening(Box::pin(open())))
            }
            Step::Cancel => {
                io = Io::Idle;
                continue;
            }
            Step::Close => {
                io.switch(Some(Io::Idle), &mut closing).await;
                continue;
            }
            Step::Finish => {
                io::finish(&mut closing).await;
                proof! { assert(outstanding(closing) == 0); }
                return;
            }
            Step::Wait => None,
        };
        io.switch(next, &mut closing).await;

        // A8: shutdown never waits for another notification.
        proof! { assert(step is Open || step is Wait); }
        let event = io::wait(shared, &mut closing, &mut io, held, writable).await;
        let Some(event) = event else {
            continue;
        };
        let next = match &event {
            Event::Retry => Some(Io::Opening(Box::pin(open()))),
            Event::Opened => {
                reset(&mut backoff);
                None
            }
            Event::Failed(error) => Some(retry(&mut backoff, error)),
            _ => None,
        };
        let retry = matches!(next, Some(Io::Retrying(_)));
        lock.with(contract!(
            [
                requires old(core).wf(), may_tell(*old(core), event), connection > 0,
                ensures final(core).wf(), learned(*final(core), *old(core), event, retry, connection),
            ]
            |core: &mut Core, connection: u64| -> () { tell(core, event, retry, connection) }
        ));
        io.switch(next, &mut closing).await;
    }
}

#[cfg_attr(verus_only, verus_verify)]
fn reset(backoff: &mut Option<Backoff>) {
    if let Some(backoff) = backoff {
        backoff.reset();
    }
}

/// Waits before the next attempt, unless none is left.
#[cfg_attr(verus_only, verus_spec(io => ensures io is Idle || io is Retrying))]
fn retry<F>(backoff: &mut Option<Backoff>, error: &SessionError) -> Io<F> {
    let delay = match backoff {
        Some(backoff) => backoff.next_delay(),
        None => None,
    };
    match delay {
        Some(delay) => {
            engine::io::warn("connection lost", error);
            Io::Retrying(Box::pin(tokio::time::sleep(delay)))
        }
        None => {
            engine::io::warn("connection lost for good", error);
            Io::Idle
        }
    }
}

/// Asks the core what to do, for whom it holds a packet, and whether it has a
/// message for the engine.
#[cfg_attr(verus_only, verus_spec(out => requires old(core).wf(), ensures
    final(core).wf(),
    final(core).stepped(*old(core), out.0),
    out.1 is Some <==> final(core).held is Some,
    out.2 == final(core).has_ready(),
))]
fn look(core: &mut Core, _connection: u64) -> (Step, Option<mpsc::Sender<ServerPacket>>, bool) {
    let step = core.step();
    let held = core.held().map(|handle| handle.packet_tx.clone());
    (step, held, core.has_message())
}

/// Tells the core what happened, and gives the engine the next message when it
/// has room.
#[cfg_attr(verus_only, verus_spec(
    requires old(core).wf(), may_tell(*old(core), event), connection > 0,
    ensures final(core).wf(), learned(*final(core), *old(core), event, retry, connection),
))]
fn tell(core: &mut Core, event: Event, retry: bool, connection: u64) {
    match event {
        Event::Retry => {}
        Event::Opened => core.opened(),
        Event::Packet(ns, packet) => core.receive(ns.as_str(), packet, connection),
        Event::Receipt(receipt) => core.processed(receipt),
        Event::Writable(permit) => {
            if let Some(write) = core.next_message() {
                let message = encode(write);
                parser::trace("sent packet", message.text.as_str());
                permit.send(message);
            }
        }
        Event::Room => core.retry_held(),
        Event::Failed(error) => core.failed(error.summary(), retry),
    }
}

#[cfg_attr(verus_only, verus_spec(out => ensures encoded(write, out)))]
fn encode(write: Write<Message>) -> ClientMessage {
    proof! { reveal_strlit(""); }
    let (kind, ns, data, receipt) = match write {
        Write::Connect(ns, auth) => (parser::CONNECT, ns, auth, None),
        Write::Disconnect(ns, receipt) => {
            let nothing = ByteString::from_static("");
            (parser::DISCONNECT, ns, nothing, Some(receipt))
        }
        Write::Message(message) => return message.packet,
    };
    ClientMessage {
        text: parser::encode(kind, ns.as_str(), 0, None, data.as_str()),
        attachments: Vec::new(),
        receipt,
    }
}
