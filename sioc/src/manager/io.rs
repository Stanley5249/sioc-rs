//! The lock and the waits of the driver. Verus takes each function here as its
//! contract says, so decisions belong elsewhere or need a test of their own.

use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
#[cfg(verus_only)]
use {super::core, super::proof::*, crate::spec::driver::*, vstd::prelude::*};

use super::driver::{Event, Io};
use super::{Core, Shared};
use crate::engine::{self, ClientMessage, Engine, ServerMessage};
use crate::error::SessionError;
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

    /// Runs `f` with a number for the connection that the server may confirm,
    /// above every number before.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out =>
        requires
            forall|core: &mut Core, connection: u64| seen(*old(self), *core) && connection > last(*old(self))
                ==> #[trigger] f.requires((core, connection)),
            forall|core: &mut Core, connection: u64, out: R| seen(*old(self), *core) && connection > last(*old(self))
                && #[trigger] f.ensures((core, connection), out)
                ==> final(core).wf() && driven(*final(core), *core, connection),
        ensures
            last(*final(self)) > last(*old(self)),
            exists|core: &mut Core| seen(*old(self), *core) && #[trigger] f.ensures((core, last(*final(self))), out)
                && engine(*final(self)) == final(core).engine && holding(*final(self)) == final(core).held is Some,
    ))]
    pub(crate) fn with<R, F: FnOnce(&mut Core, u64) -> R>(&mut self, f: F) -> R {
        f(&mut self.0.lock(), new_connection())
    }
}

/// Unique in the process, so a reply cannot pass for one of another client.
fn new_connection() -> u64 {
    static CONNECTIONS: AtomicU64 = AtomicU64::new(1);
    CONNECTIONS.fetch_add(1, Ordering::Relaxed)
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
                engine::io::stopped(error);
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

/// Waits for the engine. Cancel safe.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures match out {
    Ready::Message(_) => true,
    Ready::Event(event) => event is Receipt || event is Writable,
}))]
pub(crate) async fn ready(
    server_rx: &mut mpsc::Receiver<ServerMessage>,
    sending: Sending<'_>,
    writable: bool,
) -> Ready {
    tokio::select! {
        message = server_rx.recv() => Ready::Message(message),
        event = sending.next(writable) => Ready::Event(event),
    }
}

/// Waits until the receiver of a held packet has room, or for what goes on
/// meanwhile. It gets no hold of `server_rx`, so a held packet pauses reads
/// (A7). The end of the session waits too, behind the packets before it.
/// Cancel safe.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out is Receipt || out is Writable || out is Room))]
pub(crate) async fn room(
    held: &mpsc::Sender<ServerPacket>,
    sending: Sending<'_>,
    writable: bool,
) -> Event {
    tokio::select! {
        // A dropped receiver has room too, as it discards packets.
        _ = held.reserve() => Event::Room,
        event = sending.next(writable) => event,
    }
}

/// The parts of an engine that go on while a packet is held.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Sending<'a> {
    pub client_tx: &'a mpsc::Sender<ClientMessage>,
    pub receipts: &'a mut watch::Receiver<u64>,
}

impl Sending<'_> {
    /// Waits forever once the engine ended, which `server_rx` reports.
    async fn next(self, writable: bool) -> Event {
        tokio::select! {
            Ok(()) = self.receipts.changed() => {
                Event::Receipt(*self.receipts.borrow_and_update())
            }
            Ok(permit) = self.client_tx.clone().reserve_owned(), if writable => {
                Event::Writable(permit)
            }
            else => std::future::pending().await,
        }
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

    /// A write waits behind a few server messages at most, however many queue
    /// up. With a fixed order it would wait for the whole queue.
    #[tokio::test]
    async fn ready_lets_a_write_pass_queued_messages() {
        use tokio::sync::{mpsc, watch};

        use super::{Event, Ready, Sending, ready};
        use crate::engine::ServerMessage;

        const QUEUED: usize = 2000;
        let (server_tx, mut server_rx) = mpsc::channel(QUEUED);
        for _ in 0..QUEUED {
            let message = ServerMessage::Text(r#"2["item"]"#.into());
            server_tx.try_send(message).unwrap();
        }
        let (client_tx, _client_rx) = mpsc::channel(1);
        let (_receipts_tx, mut receipts) = watch::channel(0);
        let mut read = 0;
        loop {
            let sending = Sending {
                client_tx: &client_tx,
                receipts: &mut receipts,
            };
            match ready(&mut server_rx, sending, true).await {
                Ready::Message(Some(_)) => read += 1,
                Ready::Event(Event::Writable(_)) => break,
                _ => panic!("only messages and room are ready"),
            }
        }
        assert!(read < 32, "the write waited for {read} server messages");
    }
}
