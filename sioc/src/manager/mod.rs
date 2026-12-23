//! The Socket.IO manager shares one engine across namespaces, like
//! socket.io-client's `Manager`. Handles update the [`Core`] under a lock
//! and wake the driver. The driver opens the engine on demand, retries
//! with backoff and closes it after the last namespace finishes flushing.
//!
//! A full receiver pauses reads while the driver continues to write.
//! When the engine ends, the driver drains its inbox without waiting for
//! receivers to make room.

mod backoff;
mod core;

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::Sleep;

pub(crate) use self::backoff::Backoff;
use self::core::Blocked;
pub(crate) use self::core::{Core, Handles};
use crate::engine::Engine;
use crate::error::{SessionError, TerminalError};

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

    /// Runs `f` on the core and wakes the driver, or returns `None` if the
    /// driver panicked.
    pub fn with<R>(&self, f: impl FnOnce(&mut Core) -> R) -> Option<R> {
        let result = f(&mut *self.core.lock().ok()?);
        self.wake.notify_one();
        Some(result)
    }

    fn lock(&self) -> MutexGuard<'_, Core> {
        // A panic under the lock ends the driver, which then only shuts
        // the core down.
        self.core
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

enum EngineState<F> {
    Idle,
    Waiting(Pin<Box<Sleep>>),
    Opening(Pin<Box<F>>),
    Open {
        engine: Engine,
        blocked: Option<Blocked>,
    },
}

/// Runs the manager until no namespace is open and the client is dropped.
pub(crate) async fn run<C, F>(guard: ShutdownGuard, mut open: C, mut backoff: Option<Backoff>)
where
    C: FnMut() -> F,
    F: Future<Output = Result<Engine, SessionError>>,
{
    let shared = &guard.0;

    let mut state = EngineState::Idle;
    let mut closing = JoinSet::new();
    loop {
        let writable = {
            let mut core = shared.lock();
            match (&state, core.wants_engine()) {
                (EngineState::Idle, true) => {
                    // Only a fresh activation starts a new retry budget.
                    if let Some(backoff) = &mut backoff {
                        backoff.reset();
                    }
                    state = EngineState::Opening(Box::pin(open()));
                }
                (EngineState::Waiting(_) | EngineState::Opening(_), false) => {
                    // A custom connector's destructor may call a handle.
                    drop(core);
                    state = EngineState::Idle;
                    continue;
                }
                (EngineState::Open { .. }, false) => {
                    core.closed();
                    if let EngineState::Open { engine, .. } =
                        std::mem::replace(&mut state, EngineState::Idle)
                    {
                        closing.spawn(engine.close());
                    }
                }
                _ => {}
            }
            if matches!(state, EngineState::Idle) && closing.is_empty() && core.finished() {
                return;
            }
            core.has_message()
        };

        let wake = shared.wake.notified();
        // Only failures leave the select with the lock held. Finish the
        // transition before a handle can submit work for the next session.
        let (mut core, error) = match &mut state {
            EngineState::Idle => tokio::select! {
                () = wake => continue,
                Some(_) = closing.join_next() => continue,
            },
            EngineState::Waiting(sleep) => tokio::select! {
                () = wake => continue,
                Some(_) = closing.join_next() => continue,
                () = sleep => {
                    state = EngineState::Opening(Box::pin(open()));
                    continue;
                }
            },
            EngineState::Opening(future) => tokio::select! {
                () = wake => continue,
                Some(_) = closing.join_next() => continue,
                result = future => match result {
                    Ok(engine) => {
                        tracing::debug!("engine opened");
                        if let Some(backoff) = &mut backoff {
                            backoff.reset();
                        }
                        shared.lock().opened();
                        state = EngineState::Open { engine, blocked: None };
                        continue;
                    }
                    Err(error) => (shared.lock(), error),
                },
            },
            EngineState::Open { engine, blocked } => tokio::select! {
                result = &mut engine.task => {
                    let mut core = shared.lock();
                    let mut failure = match result {
                        Ok(Ok(())) => TerminalError::PeerClosed.into(),
                        Ok(Err(error)) => error,
                        Err(error) if error.is_panic() => {
                            drop(core);
                            std::panic::resume_unwind(error.into_panic())
                        }
                        Err(_) => TerminalError::Transport.into(),
                    };
                    // Retry the held packet before later messages. A receiver
                    // may have made room as the engine ended.
                    if let Some(held) = blocked.take()
                        && !held.closed.is_cancelled()
                    {
                        let _ = held.tx.try_send(held.packet);
                    }
                    while let Ok(message) = engine.server_rx.try_recv() {
                        if let Err(error) = core.receive(message) {
                            failure = error;
                            break;
                        }
                    }
                    (core, failure)
                }
                () = wake => continue,
                Some(_) = closing.join_next() => continue,
                permit = deliver(blocked.as_ref()), if blocked.is_some() => {
                    let blocked = blocked.take().expect("checked by the branch condition");
                    if let Some(permit) = permit {
                        permit.send(blocked.packet);
                    }
                    continue;
                }
                Some(message) = engine.server_rx.recv(), if blocked.is_none() => {
                    let mut core = shared.lock();
                    match core.receive(message) {
                        Ok(next) => {
                            *blocked = next;
                            continue;
                        }
                        Err(error) => (core, error),
                    }
                }
                Ok(()) = engine.receipts.changed() => {
                    let receipt = *engine.receipts.borrow_and_update();
                    shared.lock().processed(receipt);
                    continue;
                }
                Ok(permit) = engine.client_tx.reserve(), if writable => {
                    if let Some(message) = shared.lock().next_message() {
                        permit.send(message);
                    }
                    continue;
                }
            },
        };

        tracing::warn!(%error, "connection lost");
        let next = if let Some(delay) = backoff.as_mut().and_then(Backoff::next_delay) {
            EngineState::Waiting(Box::pin(tokio::time::sleep(delay)))
        } else {
            if backoff.is_some() {
                tracing::warn!("reconnection gave up");
            }
            core.end_all(Some(error.summary()));
            EngineState::Idle
        };
        if let EngineState::Open { engine, .. } = std::mem::replace(&mut state, next) {
            core.closed();
            // An ended engine has nothing to close.
            if !engine.task.is_finished() {
                closing.spawn(engine.close());
            }
        }
    }
}

/// Waits for room in the receiver of a blocked packet, or `None` once its
/// namespace ended.
async fn deliver(
    blocked: Option<&Blocked>,
) -> Option<tokio::sync::mpsc::OwnedPermit<crate::packet::ServerPacket>> {
    let blocked = blocked?;
    tokio::select! {
        biased;
        () = blocked.closed.cancelled() => None,
        permit = blocked.tx.clone().reserve_owned() => permit.ok(),
    }
}

#[cfg(test)]
mod tests;
