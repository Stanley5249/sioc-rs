//! The Socket.IO manager shares one engine across namespaces, like
//! socket.io-client's `Manager`. [`Core`] makes every decision under a lock.
//! Handles change it and wake the driver, which performs the I/O that the
//! core asks for and reports what happened.

mod backoff;
pub(crate) mod core;
pub(crate) mod driver;
pub(crate) mod io;
#[cfg(verus_only)]
pub(crate) mod proof;
pub(crate) mod shared;

use std::sync::Arc;

use bytestring::ByteString;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SetOnce, mpsc, watch};
#[cfg(verus_only)]
use {self::proof::*, crate::spec::driver::*, vstd::prelude::*};

pub(crate) use self::backoff::Backoff;
pub(crate) use self::driver::run;
use crate::ack::AckSender;
use crate::engine::ClientMessage;
use crate::error::{AckError, CloseReason};
use crate::packet::{DynAck, ServerPacket};

/// The core with Tokio's channels.
pub(crate) type Core = self::core::Core<Handle, Message, Waiter>;

/// The manager's end of one `SocketSender` and `SocketReceiver` pair.
#[cfg_attr(verus_only, verus_verify)]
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

#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Message {
    pub packet: ClientMessage,
    pub _slot: OwnedSemaphorePermit,
}

/// A5: what happened to a request whose ack will not come.
#[cfg_attr(verus_only, verus_spec(out =>
    ensures out == if submitted { AckError::Lost } else { AckError::NotSent }
    opens_invariants none
    no_unwind
))]
fn fate(submitted: bool) -> AckError {
    if submitted {
        AckError::Lost
    } else {
        AckError::NotSent
    }
}

/// Reports why no ack will come if it drops unanswered.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Waiter {
    pub tx: Option<AckSender>,
    pub submitted: bool,
}

#[cfg_attr(verus_only, verus_verify)]
impl Waiter {
    #[cfg_attr(verus_only, verus_spec(out => ensures !left(out)))]
    pub(crate) fn new(tx: AckSender) -> Self {
        proof! { broadcast use waiter_left; }
        Self {
            tx: Some(tx),
            submitted: false,
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Drop for Waiter {
    #[cfg_attr(verus_only, verus_spec(opens_invariants none no_unwind))]
    fn drop(&mut self) {
        if let Some(tx) = std::mem::take(&mut self.tx) {
            let _ = tx.send(Err(fate(self.submitted)));
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl self::core::Handle for Handle {
    #[cfg_attr(verus_only, verus_verify)]
    fn auth(&self) -> ByteString {
        proof! { broadcast use handle_auth; }
        self.auth.clone()
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    fn offer(&mut self, packet: ServerPacket) -> Result<(), ServerPacket> {
        match self.packet_tx.try_send(packet) {
            Err(mpsc::error::TrySendError::Full(packet)) => Err(packet),
            // A dropped receiver discards packets.
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => Ok(()),
        }
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    fn connection(&mut self, connection: Option<u64>) {
        self.connection.send_replace(connection.unwrap_or(0));
    }

    #[cfg_attr(verus_only, verus_verify)]
    fn end(self, reason: CloseReason) {
        proof! { broadcast use handle_ended; }
        // The core gives up each handle once. The reason comes first, because
        // a sender that finds the buffer closed may ask for it.
        let _ = self.reason.set(reason);
        self.capacity.close();
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl self::core::Waiter for Waiter {
    #[cfg_attr(verus_only, verus_verify)]
    fn submitted(&mut self) {
        proof! { broadcast use {waiter_left, waiter_request}; }
        self.submitted = true;
    }

    #[cfg_attr(verus_only, verus_verify)]
    fn resolve(mut self, ack: DynAck) {
        proof! { broadcast use {waiter_gave_up, waiter_answer}; }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Ok(ack));
        }
    }

    #[cfg_attr(verus_only, verus_verify)]
    fn abandoned(&self) -> bool {
        proof! { broadcast use waiter_gave_up; }
        match &self.tx {
            Some(tx) => tx.is_closed(),
            None => true,
        }
    }
}

/// What the handles and the driver share.
pub(crate) type Shared = self::shared::Shared<Core>;

#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct ShutdownGuard(pub Arc<Shared>);

impl Drop for ShutdownGuard {
    fn drop(&mut self) {
        self.0.lock().shut_down();
    }
}

/// The lock and the wakeup that Loom replaces in `wake.rs`.
mod sync {
    pub use std::sync::{Mutex, MutexGuard};

    pub use tokio::sync::Notify;
}

#[cfg(test)]
mod conformance;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wake;
