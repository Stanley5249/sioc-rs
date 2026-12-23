//! The Socket.IO manager shares one engine across namespaces, like
//! socket.io-client's `Manager`. [`Core`] makes every decision under a lock.
//! Handles change it and wake the driver, which performs the I/O that the
//! core asks for and reports what happened.

mod backoff;
mod core;

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytestring::ByteString;
use tokio::sync::mpsc::OwnedPermit;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, SetOnce, mpsc, oneshot, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, Sleep};

pub(crate) use self::backoff::Backoff;
use self::core::{Step, Write};
use crate::ack::AckSender;
use crate::engine::{ClientMessage, Engine};
use crate::error::{AckError, CloseReason, SessionError, TerminalError};
use crate::packet::{DynAck, ServerPacket};
use crate::parser::{self, Decoded, Decoder};

/// The core with Tokio's channels.
type Core = self::core::Core<Handle, Message, Waiter>;

/// The manager's end of one `SocketSender` and `SocketReceiver` pair.
pub(crate) struct Handle {
    /// The encoded CONNECT payload, empty for none.
    pub auth: ByteString,
    /// Slots for accepted packets that have not reached the engine.
    pub capacity: Arc<Semaphore>,
    /// The connection that replies can still reach, or 0.
    pub connection: watch::Sender<u64>,
    pub reason: Arc<SetOnce<CloseReason>>,
    pub packet_tx: mpsc::Sender<ServerPacket>,
}

pub(crate) struct Message {
    pub packet: ClientMessage,
    pub _slot: OwnedSemaphorePermit,
}

/// Reports why no ack will come if it drops unanswered.
pub(crate) struct Waiter {
    tx: Option<AckSender>,
    submitted: bool,
}

impl From<AckSender> for Waiter {
    fn from(tx: AckSender) -> Self {
        Self {
            tx: Some(tx),
            submitted: false,
        }
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Err(match self.submitted {
                true => AckError::Lost,
                false => AckError::NotSent,
            }));
        }
    }
}

impl self::core::Handle for Handle {
    fn offer(&mut self, packet: ServerPacket) -> Result<(), ServerPacket> {
        match self.packet_tx.try_send(packet) {
            Err(mpsc::error::TrySendError::Full(packet)) => Err(packet),
            // A dropped receiver discards packets.
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => Ok(()),
        }
    }

    fn connection(&mut self, connection: Option<u64>) {
        self.connection.send_replace(connection.unwrap_or(0));
    }

    fn end(self, reason: CloseReason) {
        self.capacity.close();
        // The core gives up each handle once, before its receiver ends.
        let _ = self.reason.set(reason);
    }
}

impl self::core::Waiter for Waiter {
    fn submitted(&mut self) {
        self.submitted = true;
    }

    fn resolve(mut self, ack: DynAck) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Ok(ack));
        }
    }

    fn abandoned(&self) -> bool {
        self.tx.as_ref().is_none_or(oneshot::Sender::is_closed)
    }
}

pub(crate) struct Shared {
    core: Mutex<Core>,
    wake: Notify,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").finish_non_exhaustive()
    }
}

pub(crate) struct ShutdownGuard(pub Arc<Shared>);

impl Drop for ShutdownGuard {
    fn drop(&mut self) {
        self.0.lock().shut_down();
    }
}

impl Shared {
    pub fn new() -> Self {
        Self {
            core: Mutex::new(Core::new()),
            wake: Notify::new(),
        }
    }

    /// Runs `f` on the core and wakes the driver.
    pub fn with<R>(&self, f: impl FnOnce(&mut Core) -> R) -> R {
        let result = f(&mut self.lock());
        self.wake.notify_one();
        result
    }

    fn lock(&self) -> MutexGuard<'_, Core> {
        // A panic under the lock ends the driver, whose guard shuts the core
        // down. Handles must still reach it to see that.
        self.core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Unique in the process, so a reply cannot pass for one of another client.
fn new_connection() -> u64 {
    static CONNECTIONS: AtomicU64 = AtomicU64::new(1);
    CONNECTIONS.fetch_add(1, Ordering::Relaxed)
}

/// The I/O behind the core's engine state.
enum Io<F> {
    Idle,
    Retrying(Pin<Box<Sleep>>),
    Opening(Pin<Box<F>>),
    Open(Session),
}

struct Session {
    engine: Engine,
    decoder: Decoder,
    /// When a receiver that takes nothing holds back the others too long.
    deadline: Instant,
}

enum Event {
    Retry,
    Opened(Engine),
    Packet(ByteString, Decoded),
    Receipt(u64),
    Writable(OwnedPermit<ClientMessage>),
    /// The receiver of the held packet took another one.
    Room,
    Expired,
    /// The attempt or the session ended.
    Failed(SessionError),
}

impl<F: Future<Output = Result<Engine, SessionError>>> Io<F> {
    /// Waits for the next event. Cancel safe. A held packet pauses reads, and
    /// then the end of the session waits too, behind the packets before it.
    async fn next(&mut self, held: Option<mpsc::Sender<ServerPacket>>, writable: bool) -> Event {
        let session = match self {
            Self::Idle => return std::future::pending().await,
            Self::Retrying(sleep) => {
                sleep.await;
                return Event::Retry;
            }
            Self::Opening(opening) => {
                return opening.await.map_or_else(Event::Failed, Event::Opened);
            }
            Self::Open(session) => session,
        };
        let engine = &mut session.engine;
        let event = loop {
            let room = async {
                match &held {
                    Some(tx) => tokio::time::timeout_at(session.deadline, tx.reserve()).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                message = engine.server_rx.recv(), if held.is_none() => {
                    let Some(message) = message else {
                        break Event::Failed(ended((&mut engine.task).await));
                    };
                    match session.decoder.add(message) {
                        Ok(Some((ns, packet))) => break Event::Packet(ns, packet),
                        Ok(None) => {}
                        Err(error) => break Event::Failed(error),
                    }
                }
                Ok(()) = engine.receipts.changed() => {
                    return Event::Receipt(*engine.receipts.borrow_and_update());
                }
                Ok(permit) = engine.client_tx.clone().reserve_owned(), if writable => {
                    return Event::Writable(permit);
                }
                result = room => match result {
                    Ok(_) => break Event::Room,
                    Err(_) => return Event::Expired,
                },
            }
        };
        session.deadline = Instant::now() + engine.patience;
        event
    }
}

/// Runs the manager until no namespace is open and the client is dropped.
pub(crate) async fn run<C, F>(guard: ShutdownGuard, mut open: C, mut backoff: Option<Backoff>)
where
    C: FnMut() -> F,
    F: Future<Output = Result<Engine, SessionError>>,
{
    let shared = &guard.0;
    let mut io = Io::Idle;
    let mut closing = JoinSet::new();
    loop {
        let (step, held, writable) = {
            let mut core = shared.lock();
            let step = core.step();
            let held = core.held().map(|handle| handle.packet_tx.clone());
            (step, held, core.has_message())
        };
        // Dropping an attempt may run a custom connector's destructor, which
        // may use a handle, so no lock is held here.
        match step {
            Step::Open => {
                if let Some(backoff) = &mut backoff {
                    backoff.reset();
                }
                io = Io::Opening(Box::pin(open()));
            }
            Step::Cancel => io = Io::Idle,
            Step::Close => {
                if let Io::Open(session) = std::mem::replace(&mut io, Io::Idle) {
                    closing.spawn(session.engine.close());
                }
            }
            Step::Finish if closing.is_empty() => return,
            Step::Finish | Step::Wait => {}
        }

        let event = tokio::select! {
            () = shared.wake.notified() => continue,
            Some(_) = closing.join_next() => continue,
            event = io.next(held, writable) => event,
        };
        match event {
            Event::Retry => io = Io::Opening(Box::pin(open())),
            Event::Opened(engine) => {
                tracing::debug!("engine opened");
                if let Some(backoff) = &mut backoff {
                    backoff.reset();
                }
                shared.lock().opened();
                io = Io::Open(Session {
                    engine,
                    decoder: Decoder::default(),
                    deadline: Instant::now(),
                });
            }
            Event::Packet(ns, packet) => shared.lock().receive(&ns, packet, new_connection),
            Event::Receipt(receipt) => shared.lock().processed(receipt),
            Event::Writable(permit) => {
                if let Some(write) = shared.lock().next_message() {
                    permit.send(encode(write));
                }
            }
            Event::Room => shared.lock().retry_held(),
            Event::Expired => {
                tracing::warn!("a full receiver ended its namespace");
                shared.lock().expire_held();
            }
            Event::Failed(error) => {
                tracing::warn!(%error, "connection lost");
                let delay = backoff.as_mut().and_then(Backoff::next_delay);
                if delay.is_none() && backoff.is_some() {
                    tracing::warn!("reconnection gave up");
                }
                shared.lock().failed(error.summary(), delay.is_some());
                let next = delay.map_or(Io::Idle, |delay| {
                    Io::Retrying(Box::pin(tokio::time::sleep(delay)))
                });
                if let Io::Open(Session { engine, .. }) = std::mem::replace(&mut io, next)
                    && !engine.task.is_finished()
                {
                    closing.spawn(engine.close());
                }
            }
        }
    }
}

/// Why the engine's task ended.
fn ended(result: Result<Result<(), SessionError>, JoinError>) -> SessionError {
    match result {
        Ok(Ok(())) => TerminalError::PeerClosed.into(),
        Ok(Err(error)) => error,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => TerminalError::Transport.into(),
    }
}

fn encode(write: Write<'_, Handle, Message>) -> ClientMessage {
    let control = |kind, ns: &str, data: &str, receipt| ClientMessage {
        text: parser::encode(kind, ns, 0, None, data),
        attachments: Vec::new(),
        receipt,
    };
    match write {
        Write::Connect(ns, handle) => control(parser::CONNECT, &ns, &handle.auth, None),
        Write::Disconnect(ns, receipt) => control(parser::DISCONNECT, &ns, "", Some(receipt)),
        Write::Message(message) => message.packet,
    }
}

#[cfg(test)]
mod checker;
#[cfg(test)]
mod conformance;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wake;
