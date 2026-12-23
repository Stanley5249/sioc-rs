//! The lock and the waits of the driver. Verus takes each function here as its
//! contract says, so decisions belong elsewhere.

use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinSet};
#[cfg(verus_only)]
use {super::core, super::proof::*, crate::spec::driver::*, vstd::prelude::*};

use super::driver::{Event, Io};
use super::{Core, Shared};
use crate::engine::{Engine, ServerMessage};
use crate::error::{SessionError, TerminalError};
use crate::packet::ServerPacket;

/// The driver's side of the lock. Handles never start or end the engine and
/// never hold a packet, so the core is as the driver left it in both.
pub(crate) struct Lock<'a>(&'a Shared);

#[cfg_attr(verus_only, verus_verify)]
impl<'a> Lock<'a> {
    /// The driver takes it once, and until then the core is idle.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures engine(out) is Idle, !holding(out)))]
    pub(crate) fn new(shared: &'a Shared) -> Self {
        Self(shared)
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out =>
        requires
            forall|core: &mut Core| seen(*old(self), *core) ==> #[trigger] f.requires((core, args)),
            forall|core: &mut Core, out: R| seen(*old(self), *core) && #[trigger] f.ensures((core, args), out) ==> final(core).wf(),
        ensures
            exists|core: &mut Core| seen(*old(self), *core) && #[trigger] f.ensures((core, args), out)
                && engine(*final(self)) == final(core).engine && holding(*final(self)) == final(core).held is Some,
    ))]
    pub(crate) fn with<A, R, F: FnOnce(&mut Core, A) -> R>(&mut self, f: F, args: A) -> R {
        f(&mut self.0.lock(), args)
    }
}

/// Waits for the next event, or returns `None` after a wakeup or once an old
/// engine closed. A panic of that engine goes on.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => requires old(io).wf(), ensures happened(*final(io), *old(io), held is Some, out)))]
pub(crate) async fn wait<F: Future<Output = Result<Engine, SessionError>>>(
    shared: &Shared,
    closing: &mut JoinSet<()>,
    io: &mut Io<F>,
    held: Option<mpsc::Sender<ServerPacket>>,
    writable: bool,
) -> Option<Event> {
    tokio::select! {
        () = shared.wake.notified() => None,
        Some(closed) = closing.join_next() => {
            if let Err(error) = closed {
                stopped(error);
            }
            None
        }
        event = io.next(held, writable) => Some(event),
    }
}

/// What an open engine has for the driver.
pub(crate) enum Ready {
    /// `None` once the engine ended.
    Message(Option<ServerMessage>),
    Event(Event),
}

/// Waits for the engine. Cancel safe. A held packet pauses reads, and then the
/// end of the session waits too, behind the packets before it.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures match out {
    Ready::Message(_) => held is None,
    Ready::Event(event) => event is Receipt || event is Writable || event is Room,
}))]
pub(crate) async fn ready(
    engine: &mut Engine,
    held: Option<&mpsc::Sender<ServerPacket>>,
    writable: bool,
) -> Ready {
    // A dropped receiver has room too, as it discards packets.
    let room = async { drop(held.expect("a branch checks it").reserve().await) };
    tokio::select! {
        message = engine.server_rx.recv(), if held.is_none() => Ready::Message(message),
        Ok(()) = engine.receipts.changed() => {
            Ready::Event(Event::Receipt(*engine.receipts.borrow_and_update()))
        }
        Ok(permit) = engine.client_tx.clone().reserve_owned(), if writable => {
            Ready::Event(Event::Writable(permit))
        }
        () = room, if held.is_some() => Ready::Event(Event::Room),
    }
}

/// The engine's task ended without a result. A panic goes on.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn stopped(error: JoinError) -> SessionError {
    match error.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(_) => TerminalError::Transport.into(),
    }
}

/// Logs the start of a packet as it is on the wire.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn trace(event: &'static str, text: &str) {
    tracing::trace!(header = header(text), "{event}");
}

/// The type, attachment count, namespace and ack id, such as `51-/admin,7`.
/// Stops before the payload and the query of a namespace, which may hold
/// credentials.
fn header(text: &str) -> &str {
    text.split(['?', '[', '{', '"']).next().unwrap_or_default()
}

/// The trace before it names the packet.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn ignored() {
    tracing::debug!("ignored a packet out of place");
}

/// Unique in the process, so a reply cannot pass for one of another client.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn new_connection() -> u64 {
    static CONNECTIONS: AtomicU64 = AtomicU64::new(1);
    CONNECTIONS.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_logged_header_stops_before_application_data() {
        for (text, header) in [
            (r#"2["secret"]"#, "2"),
            (r#"51-/admin,7["secret"]"#, "51-/admin,7"),
            (r#"0/admin,{"token":"secret"}"#, "0/admin,"),
            (r#"0/admin?token=secret,{}"#, "0/admin"),
            (r#"4/admin,"secret""#, "4/admin,"),
            ("1/admin,", "1/admin,"),
        ] {
            assert_eq!(super::header(text), header);
        }
    }
}
