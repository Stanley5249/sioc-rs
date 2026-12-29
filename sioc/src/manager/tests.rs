//! The manager's behavior through the public handles, over a fake engine.
//!
//! The test plays the server: it accepts or fails each connection attempt,
//! reads what the client sends straight from the engine's channel, which
//! holds one message, so leaving it unread stalls the transport, and ends a
//! session by dropping it. The clock is paused, so backoff and timeouts pass
//! at once when nothing else can run.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures_util::FutureExt;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;

use crate::client::{ChannelConfig, Client, ReconnectionConfig, SocketReceiver, SocketSender};
use crate::engine::{ClientMessage, Engine, ServerMessage};
use crate::error::{AckError, CloseReason, SessionError, SocketError, TryRecvError};
use crate::manager::Backoff;
use crate::manager::core::Wire;
use crate::packet::{ClientPacket, DynAck, DynAckId, DynEvent, ServerPacket};

pub type Ack = oneshot::Receiver<Result<DynAck, AckError>>;

type Attempt = oneshot::Sender<Result<Engine, SessionError>>;

pub struct Rig {
    pub client: Client,
    attempts: mpsc::UnboundedReceiver<Attempt>,
}

impl Rig {
    fn new() -> Self {
        Self::with(Some(ReconnectionConfig::default()), ChannelConfig::from(4))
    }

    pub fn with(reconnection: Option<ReconnectionConfig>, channels: ChannelConfig) -> Self {
        let (attempts_tx, attempts) = mpsc::unbounded_channel();
        let connect = move || {
            let (tx, rx) = oneshot::channel();
            let _ = attempts_tx.send(tx);
            async move {
                rx.await
                    .unwrap_or(Err(SessionError::Protocol("attempt dropped")))
            }
        };
        let backoff = reconnection.map(|config| Backoff::new(config, fastrand::Rng::with_seed(0)));
        let client = Client::start(connect, backoff, channels);
        Self { client, attempts }
    }

    async fn attempt(&mut self) -> Attempt {
        within(self.attempts.recv())
            .await
            .expect("the client tries to connect")
    }

    pub async fn accept(&mut self) -> Session {
        let (tx, client_rx) = mpsc::channel(1);
        let (server_tx, rx) = mpsc::channel(4);
        let (receipts_tx, receipts) = watch::channel(0);
        let (end, end_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            assert!(end_rx.await.is_err(), "a bug in the engine");
            Ok(())
        });
        let engine = Engine {
            client_tx: tx,
            server_rx: rx,
            receipts,
            task: AbortOnDropHandle::new(task),
        };
        assert!(self.attempt().await.send(Ok(engine)).is_ok());
        Session {
            client_rx,
            server_tx,
            receipts_tx,
            end,
        }
    }

    /// Opens `ns` on a new session and confirms it.
    async fn confirmed(&mut self, ns: &str) -> (SocketSender, SocketReceiver, Session) {
        let (tx, mut rx) = self.client.connect(ns.to_owned()).unwrap();
        let mut session = self.accept().await;
        let ns = if ns == "/" {
            String::new()
        } else {
            format!("{ns},")
        };
        session.expect(&format!("0{ns}")).await;
        session.send(&format!(r#"0{ns}{{"sid":"s"}}"#)).await;
        assert!(matches!(
            within(rx.recv()).await,
            Some(ServerPacket::Connect(_))
        ));
        (tx, rx, session)
    }
}

/// One engine session from the server's side, which ends when dropped.
pub struct Session {
    client_rx: mpsc::Receiver<ClientMessage>,
    pub server_tx: mpsc::Sender<ServerMessage>,
    receipts_tx: watch::Sender<u64>,
    /// Sending on it makes the engine panic.
    end: oneshot::Sender<()>,
}

impl Session {
    /// Reads the next message and processes it at once.
    pub async fn next(&mut self) -> Option<ClientMessage> {
        let message = within(self.client_rx.recv()).await;
        if let Some(receipt) = message.as_ref().and_then(|message| message.receipt) {
            let _ = self.receipts_tx.send(receipt);
        }
        message
    }

    async fn expect(&mut self, text: &str) {
        let message = self.next().await.expect("the client sends a packet");
        assert_eq!(message.text, text);
    }

    pub async fn send(&self, text: &str) {
        let message = ServerMessage::Text(ByteString::from(text));
        self.server_tx.send(message).await.unwrap();
    }

    /// Checks that the client closed the engine after what it sent, and
    /// lets the session finish instead of aborting it.
    async fn expect_closed(&mut self) {
        assert_eq!(self.next().await, None);
        settle().await;
        assert!(!self.end.is_closed(), "the client aborted the session");
    }

    async fn expect_quiet(&mut self) {
        settle().await;
        assert!(self.client_rx.try_recv().is_err());
    }
}

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(300), future)
        .await
        .expect("the client stalled")
}

/// Lets every task run until it waits.
pub async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

pub fn event(payload: &str) -> ClientPacket {
    ClientPacket::Event {
        payload: payload.to_owned().into(),
        ack_tx: None,
        attachments: Vec::new(),
    }
}

fn reply(id: Option<DynAckId>) -> ClientPacket {
    ClientPacket::Ack {
        payload: "[true]".into(),
        id: id.unwrap(),
        attachments: Vec::new(),
    }
}

pub fn event_with_ack(payload: &str) -> (ClientPacket, Ack) {
    let (tx, rx) = oneshot::channel();
    let packet = ClientPacket::Event {
        payload: payload.to_owned().into(),
        ack_tx: Some(tx),
        attachments: Vec::new(),
    };
    (packet, rx)
}

async fn acked(ack: Ack) -> Result<ByteString, AckError> {
    within(ack).await.unwrap().map(|ack| ack.payload)
}

/// The connection failure that ended the namespace.
fn failure(rx: &SocketReceiver) -> Option<SessionError> {
    match rx.close_reason() {
        Some(CloseReason::Connection(error)) => Some(*error),
        _ => None,
    }
}

async fn next_event(rx: &mut SocketReceiver) -> DynEvent {
    match within(rx.recv()).await {
        Some(ServerPacket::Event(event)) => event,
        other => panic!("expected an event, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn early_events_end_with_the_attempt() {
    for overflow in [false, true] {
        let mut rig = Rig::with(None, ChannelConfig::from(1));
        let (tx, mut rx) = rig.client.connect("/").unwrap();
        let mut session = rig.accept().await;
        session.expect("0").await;
        for _ in 0..64 {
            session.send(r#"2["early"]"#).await;
        }
        if overflow {
            session.send(r#"2["overflow"]"#).await;
            assert!(matches!(
                within(tx.closed()).await,
                CloseReason::Connection(SessionError::Protocol(_))
            ));
        } else {
            session.send(r#"4{"message":null}"#).await;
            assert!(matches!(within(tx.closed()).await, CloseReason::Refused(_)));
        }
        assert!(within(rx.recv()).await.is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn early_events_wait_for_their_own_confirmation() {
    let mut rig = Rig::new();
    let (tx, mut rx) = rig.client.connect("/a").unwrap();
    let mut session = rig.accept().await;
    session.expect("0/a,").await;
    session.send(r#"2/a,7["welcome"]"#).await;
    let (_other, mut other) = rig.client.connect("/b").unwrap();
    session.expect("0/b,").await;
    session.send(r#"0/b,{"sid":"b"}"#).await;
    assert!(matches!(
        within(other.recv()).await,
        Some(ServerPacket::Connect(_))
    ));
    assert!(rx.is_empty());
    session.send(r#"0/a,{"sid":"a"}"#).await;
    session.send(r#"2/a,["later"]"#).await;
    assert!(matches!(
        within(rx.recv()).await,
        Some(ServerPacket::Connect(_))
    ));
    tx.send(reply(next_event(&mut rx).await.id)).await.unwrap();
    session.expect("3/a,7[true]").await;
    assert_eq!(next_event(&mut rx).await.payload, r#"["later"]"#);
    tx.disconnect();
    let (_new, mut rx) = rig.client.connect("/a").unwrap();
    session.expect("1/a,").await;
    session.expect("0/a,").await;
    session.send(r#"2/a,7["stale"]"#).await;
    session.send(r#"0/a,{"sid":"new"}"#).await;
    assert!(matches!(
        within(rx.recv()).await,
        Some(ServerPacket::Connect(_))
    ));
    session.send(r#"1/b,{"message":"refused"}"#).await;
    assert!(within(other.recv()).await.is_none());
    assert!(matches!(other.close_reason(), Some(CloseReason::Server)));
    session.send(r#"2/a,["still here"]"#).await;
    assert_eq!(next_event(&mut rx).await.payload, r#"["still here"]"#);

    let (refused, _rx) = rig.client.connect("/c").unwrap();
    session.expect("0/c,").await;
    session.send(r#"2/c,["refused"]"#).await;
    session.send(r#"4/c,{"message":"no"}"#).await;
    within(refused.closed()).await;
    let (_tx, mut rx) = rig.client.connect("/c").unwrap();
    session.expect("0/c,").await;
    session.send(r#"2/c,["welcome"]"#).await;
    session.send(r#"0/c,{"sid":"c"}"#).await;
    assert!(matches!(
        within(rx.recv()).await,
        Some(ServerPacket::Connect(_))
    ));
    assert_eq!(next_event(&mut rx).await.payload, r#"["welcome"]"#);
}

#[tokio::test(start_paused = true)]
async fn a_confirmed_namespace_exchanges_events_and_acks() {
    let mut rig = Rig::new();
    settle().await;
    assert!(
        rig.attempts.try_recv().is_err(),
        "the engine opens with the first namespace"
    );

    let auth = json!({ "token": 1 });
    let (tx, mut rx) = rig
        .client
        .socket()
        .namespace("/a")
        .auth(&auth)
        .connect()
        .unwrap();
    let mut session = rig.accept().await;
    session.expect(r#"0/a,{"token":1}"#).await;
    session.send(r#"0/a,{"sid":"s","pid":"p"}"#).await;
    let Some(ServerPacket::Connect(connect)) = rx.recv().await else {
        panic!("expected a CONNECT");
    };
    assert_eq!((&*connect.sid, &connect.extra["pid"]), ("s", &json!("p")));

    let (packet, ack) = event_with_ack(r#"["ask"]"#);
    tx.send(packet).await.unwrap();
    session.expect(r#"2/a,2["ask"]"#).await;
    session.send("3/a,2[1]").await;
    assert_eq!(acked(ack).await.unwrap(), "[1]");

    session.send(r#"2/a,7["question"]"#).await;
    let question = next_event(&mut rx).await;
    tx.send(reply(question.id)).await.unwrap();
    session.expect("3/a,7[true]").await;

    for payload in [
        r#"["blob",{"_placeholder":true,"num":1}]"#,
        r#"["blob",{"_placeholder":true}]"#,
        "[]",
        r#" ["\u0064isconnect"]"#,
    ] {
        let invalid = ClientPacket::Event {
            payload: payload.into(),
            ack_tx: None,
            attachments: vec![Bytes::from_static(b"x")],
        };
        assert!(matches!(
            tx.send(invalid).await,
            Err(SocketError::InvalidPayload(_))
        ));
    }
    session.expect_quiet().await;
}

#[tokio::test(start_paused = true)]
async fn a_dropped_session_reconnects_and_keeps_unsent_events() {
    let mut rig = Rig::new();
    let (tx, mut rx, session) = rig.confirmed("/a").await;
    session.send(r#"2/a,3["question"]"#).await;
    let question = next_event(&mut rx).await;

    // The first event fills the engine's channel and the second waits.
    let (sent, sent_ack) = event_with_ack(r#"["sent"]"#);
    let (unsent, unsent_ack) = event_with_ack(r#"["unsent"]"#);
    tx.send(sent).await.unwrap();
    tx.send(unsent).await.unwrap();
    settle().await;
    drop(session);

    // The sent event's ack fails, like `_clearAcks`, and the reply to the
    // old connection's event has nowhere to go.
    assert!(matches!(acked(sent_ack).await, Err(AckError::Lost)));
    let late = tx.send(reply(question.id)).await;
    assert!(matches!(late, Err(SocketError::Closed)));

    let mut session = rig.accept().await;
    session.expect("0/a,").await;
    session.send(r#"0/a,{"sid":"t"}"#).await;
    session.expect(r#"2/a,3["unsent"]"#).await;
    session.send("3/a,3[2]").await;
    assert_eq!(acked(unsent_ack).await.unwrap(), "[2]");
    let Some(ServerPacket::Connect(connect)) = within(rx.recv()).await else {
        panic!("a reconnection shows up as another CONNECT");
    };
    assert_eq!(connect.sid, "t");

    // A request that never left says so.
    let (other, _) = rig.client.connect("/b").unwrap();
    let (packet, ack) = event_with_ack("[1]");
    other.send(packet).await.unwrap();
    other.disconnect();
    assert!(matches!(acked(ack).await, Err(AckError::NotSent)));
}

#[tokio::test(start_paused = true)]
async fn a_request_that_a_disconnect_flushes_may_have_been_handled() {
    let mut rig = Rig::new();
    let (tx, _rx, mut session) = rig.confirmed("/a").await;
    let (packet, ack) = event_with_ack(r#"["last"]"#);
    tx.send(packet).await.unwrap();
    // The driver has not run since, so the request is still unsent.
    tx.disconnect();
    assert!(matches!(acked(ack).await, Err(AckError::Lost)));
    session.expect(r#"2/a,2["last"]"#).await;
    session.expect("1/a,").await;
}

#[tokio::test(start_paused = true)]
async fn an_ended_session_delivers_everything_it_read_first() {
    let mut rig = Rig::with(None, ChannelConfig::from(1));
    let (tx, mut rx, session) = rig.confirmed("/").await;
    for text in ["2[1]", "2[2]", "2[3]", "9"] {
        session.send(text).await;
    }
    drop(session);
    settle().await;
    assert!(rx.close_reason().is_none());
    for payload in ["[1]", "[2]", "[3]"] {
        assert_eq!(next_event(&mut rx).await.payload, payload);
    }
    within(tx.closed()).await;
    assert!(rx.recv().await.is_none());
    assert_eq!(
        failure(&rx),
        Some(SessionError::Protocol("unknown Socket.IO packet type"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_receiver_holds_back_every_namespace_and_loses_nothing() {
    let mut rig = Rig::with(Some(ReconnectionConfig::default()), ChannelConfig::from(1));
    let (_a_tx, mut a_rx, mut session) = rig.confirmed("/a").await;
    let (b_tx, mut b_rx) = rig.client.connect("/b").unwrap();
    session.expect("0/b,").await;
    session.send(r#"0/b,{"sid":"s"}"#).await;
    within(b_rx.recv()).await;

    for text in ["2/a,[1]", "2/a,[2]", "2/a,[3]", "2/b,[4]", "2/a,[5]"] {
        session.send(text).await;
    }
    tokio::time::sleep(Duration::from_secs(3600)).await;
    assert!(a_rx.close_reason().is_none() && b_rx.is_empty());
    b_tx.send(event("[0]")).await.unwrap();
    session.expect("2/b,[0]").await;

    for payload in ["[1]", "[2]", "[3]"] {
        assert_eq!(next_event(&mut a_rx).await.payload, payload);
    }
    settle().await;
    assert!(!b_rx.is_empty());
    assert_eq!(next_event(&mut b_rx).await.payload, "[4]");
    // A dropped receiver holds back nothing.
    session.send("2/a,[6]").await;
    session.send("2/b,[7]").await;
    settle().await;
    assert!(b_rx.is_empty());
    drop(a_rx);
    assert_eq!(next_event(&mut b_rx).await.payload, "[7]");
}

#[tokio::test(start_paused = true)]
async fn namespaces_end_when_reconnection_is_off_or_gives_up() {
    let mut rig = Rig::with(None, ChannelConfig::default());
    let (tx, mut rx, session) = rig.confirmed("/").await;
    drop(session);
    assert!(within(rx.recv()).await.is_none());
    assert_eq!(failure(&rx), Some(SessionError::PeerClosed));
    within(tx.closed()).await;

    let reconnection = ReconnectionConfig {
        attempts: Some(2),
        ..ReconnectionConfig::default()
    };
    let mut rig = Rig::with(Some(reconnection), ChannelConfig::default());
    let (tx, mut rx) = rig.client.connect("/").unwrap();
    let fail = async |rig: &mut Rig| {
        let failure = Err(SessionError::HandshakeTimeout);
        assert!(rig.attempt().await.send(failure).is_ok());
    };
    // A handshake restores both attempts, and losing its session uses one.
    fail(&mut rig).await;
    fail(&mut rig).await;
    drop(rig.accept().await);
    fail(&mut rig).await;
    fail(&mut rig).await;
    assert!(within(rx.recv()).await.is_none());
    within(tx.closed()).await;

    assert_eq!(failure(&rx), Some(SessionError::HandshakeTimeout));

    // A new namespace starts over.
    let (_tx, _rx) = rig.client.connect("/").unwrap();
    rig.accept().await.expect("0").await;
}

#[tokio::test(start_paused = true)]
async fn a_socket_tells_what_ended_it() {
    type Matches = fn(&CloseReason) -> bool;
    let cases: [(Option<&str>, Matches); 3] = [
        (None, |reason| matches!(reason, CloseReason::Local)),
        (Some("1"), |reason| matches!(reason, CloseReason::Server)),
        (
            Some(r#"4{"message":"no"}"#),
            |reason| matches!(reason, CloseReason::Refused(error) if error.message == "no"),
        ),
    ];
    for (packet, expected) in cases {
        let mut rig = Rig::new();
        let (tx, mut rx, session) = rig.confirmed("/").await;
        match packet {
            Some(packet) => session.send(packet).await,
            None => tx.disconnect(),
        }
        let reason = within(tx.closed()).await;
        assert!(expected(&reason), "{reason:?} after {packet:?}");
        assert!(rx.recv().await.is_none());
        assert!(rx.close_reason().is_some_and(expected));
    }
}

#[tokio::test(start_paused = true)]
async fn a_closed_send_finds_the_reason() {
    /// Looks for the reason at the moment that the send wakes up.
    struct Look(SocketReceiver, AtomicBool);

    impl Wake for Look {
        fn wake(self: Arc<Self>) {
            self.1.store(self.0.close_reason().is_some(), Relaxed);
        }
    }

    let rig = Rig::new();
    let (tx, rx) = rig.client.connect("/").unwrap();
    let look = Arc::new(Look(rx, AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&look));
    let mut cx = Context::from_waker(&waker);
    for _ in 0..4 {
        tx.send(event("[\"x\"]")).await.unwrap();
    }
    let mut blocked = pin!(tx.send(event("[\"x\"]")));
    assert!(blocked.as_mut().poll(&mut cx).is_pending());
    tx.disconnect();
    assert!(look.1.load(Relaxed), "the send woke up without a reason");
}

#[tokio::test(start_paused = true)]
async fn a_protocol_error_closes_the_engine_and_reconnects() {
    use tracing_subscriber::fmt::writer::MakeWriterExt;
    use tracing_subscriber::util::SubscriberInitExt;

    for packet in ["9", "2secret", "3/admin,7secret", "0/secret,invalid"] {
        let mut rig = Rig::new();
        let (_tx, _rx, mut session) = rig.confirmed("/").await;
        let writer = || -> std::io::Sink { panic!("traced a malformed packet") };
        let guard = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(writer.with_min_level(tracing::Level::TRACE))
            .set_default();
        session.send(packet).await;
        session.expect_closed().await;
        drop(guard);
        rig.accept().await.expect("0").await;
    }
}

#[tokio::test(start_paused = true)]
async fn join_finishes_when_the_last_attempt_is_cancelled() {
    for retrying in [false, true] {
        let mut rig = Rig::new();
        let (tx, _rx) = rig.client.connect("/").unwrap();
        let attempt = rig.attempt().await;
        if retrying {
            assert!(attempt.send(Err(SessionError::HandshakeTimeout)).is_ok());
        }
        let join = tokio::spawn(rig.client.join());
        settle().await;
        assert!(!join.is_finished());
        drop(tx);
        within(join).await.unwrap();
        assert!(rig.attempts.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn only_one_close_runs_in_the_background() {
    let mut rig = Rig::new();
    let (tx, _, mut first) = rig.confirmed("/").await;
    drop(tx);
    first.expect("1").await;
    first.expect_closed().await;
    let (tx, _, mut second) = rig.confirmed("/").await;
    drop(tx);
    second.expect("1").await;
    second.expect_closed().await;
    let (tx, _) = rig.client.connect("/").unwrap();
    settle().await;
    assert!(rig.attempts.is_empty());
    drop(second);
    let mut third = rig.accept().await;
    third.expect("0").await;
    drop((tx, first, third));
    within(rig.client.join()).await;
}

#[tokio::test(start_paused = true)]
async fn the_client_ends_with_its_last_namespace() {
    let mut rig = Rig::new();
    let (tx, _rx, mut session) = rig.confirmed("/").await;
    let Rig { client, .. } = rig;
    let join = tokio::spawn(client.join());
    settle().await;
    assert!(!join.is_finished(), "a live namespace keeps the client");
    drop(tx);
    session.expect("1").await;
    session.expect_closed().await;
    assert!(!join.is_finished(), "a closing engine keeps the client");
    drop(session);
    within(join).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_panic_of_the_engine_reaches_join() {
    for closing in [false, true] {
        let mut rig = Rig::new();
        let (tx, rx, mut session) = rig.confirmed("/").await;
        if closing {
            tx.disconnect();
            session.expect("1").await;
            session.expect_closed().await;
        }
        let join = tokio::spawn(rig.client.join());
        settle().await;
        session.end.send(()).unwrap();
        // An open engine still delivers what it read, and then its queues end.
        drop((session.client_rx, session.server_tx));
        let join = within(join).await;
        assert!(join.unwrap_err().is_panic(), "closing: {closing}");
        assert!(rx.close_reason().is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn listen_skips_a_reconnection() {
    let mut rig = Rig::new();
    let (_tx, mut rx, session) = rig.confirmed("/").await;
    session.send("2[1]").await;
    drop(session);
    let mut session = rig.accept().await;
    session.expect("0").await;
    session.send(r#"0{"sid":"t"}"#).await;
    session.send("2[2]").await;
    for payload in ["[1]", "[2]"] {
        let event = within(rx.listen::<DynEvent>()).await.unwrap();
        assert_eq!(event.unwrap().payload, payload);
    }
}

#[test]
fn dropping_an_unpolled_driver_closes_its_handles() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let enter = runtime.enter();
    let rig = Rig::new();
    let (_tx, mut rx) = rig.client.connect("/").unwrap();
    drop(enter);
    drop(runtime);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    assert!(matches!(rig.client.connect("/"), Err(SocketError::Closed)));
}

/// A panic poisons the lock, and the handles must still find out what ended.
#[tokio::test(start_paused = true)]
async fn a_panic_under_the_lock_does_not_reach_the_handles() {
    let rig = Rig::new();
    let (tx, mut rx) = rig.client.connect("/").unwrap();
    let shared = &rig.client.shared.0;
    let bug = std::panic::AssertUnwindSafe(|| shared.with(|_| panic!("a bug in the core")));
    assert!(std::panic::catch_unwind(bug).is_err());
    tx.disconnect();
    assert!(within(rx.recv()).await.is_none());
    assert!(rx.close_reason().is_some());
}

#[tokio::test]
async fn debug_omits_auth_and_queued_payloads() {
    let rig = Rig::new();
    let (tx, _) = rig
        .client
        .socket()
        .namespace("/private")
        .auth(&json!({"token":"secret"}))
        .connect()
        .unwrap();
    tx.send(event(r#"["secret"]"#)).await.unwrap();
    let (other, _) = rig.client.connect("/other").unwrap();
    assert!(!format!("{tx:?} {other:?} {:?}", rig.client).contains("secret"));
}

#[tokio::test(start_paused = true)]
async fn a_reply_belongs_to_one_client_even_with_the_same_namespace() {
    let mut a = Rig::new();
    let mut b = Rig::new();
    let (_tx, mut rx, first) = a.confirmed("/").await;
    let (other, _, mut second) = b.confirmed("/").await;
    first.send(r#"27["ask"]"#).await;
    let reply = reply(next_event(&mut rx).await.id);
    assert!(matches!(other.send(reply).await, Err(SocketError::Closed)));
    second.expect_quiet().await;
}

#[tokio::test(start_paused = true)]
async fn a_waiting_reply_wakes_on_session_loss_even_if_the_buffer_stays_full() {
    let mut rig = Rig::with(Some(ReconnectionConfig::default()), ChannelConfig::from(1));
    let (tx, mut rx, session) = rig.confirmed("/").await;
    session.send(r#"27["ask"]"#).await;
    let id = next_event(&mut rx).await.id;
    tx.send(event("[1]")).await.unwrap();
    tx.send(event("[2]")).await.unwrap();
    let reply = tx.send(reply(id));
    tokio::pin!(reply);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut reply)
            .await
            .is_err()
    );
    drop(session);
    assert!(matches!(within(reply).await, Err(SocketError::Closed)));
}

#[tokio::test(start_paused = true)]
async fn a_waiting_event_fails_at_disconnect_even_if_the_transport_stalls() {
    let mut rig = Rig::with(Some(ReconnectionConfig::default()), ChannelConfig::from(1));
    let (tx, _rx, _session) = rig.confirmed("/").await;
    tx.send(event("[1]")).await.unwrap();
    tx.send(event("[2]")).await.unwrap();
    let mut waiting = Box::pin(tx.send(event("[3]")));
    assert!((&mut waiting).now_or_never().is_none());
    tx.disconnect();
    assert!(matches!(within(waiting).await, Err(SocketError::Closed)));
}

#[tokio::test(start_paused = true)]
async fn ack_timeout_stops_waiting_but_keeps_the_event() {
    let mut rig = Rig::new();
    let (tx, _) = rig.client.connect("/").unwrap();
    let mut session = rig.accept().await;
    session.expect("0").await;
    for id in 2..4 {
        let (packet, ack) = event_with_ack("[1]");
        tx.send(packet).await.unwrap();
        let handle = crate::ack::AckHandle::<()>::new(ack);
        assert!(matches!(
            handle.timeout(Duration::from_secs(1)).await,
            Err(crate::error::AckError::Timeout(_))
        ));
        if id == 2 {
            session.send(r#"0{"sid":"s"}"#).await;
        }
        session.expect(&format!("2{id}[1]")).await;
    }
}

/// An application may give up on acks for as long as the connection lasts.
#[tokio::test(start_paused = true)]
async fn abandoned_requests_do_not_pile_up() {
    let mut rig = Rig::new();
    let (tx, _rx, mut session) = rig.confirmed("/a").await;
    for _ in 0..200 {
        let (request, _ack) = event_with_ack("[1]");
        tx.send(request).await.unwrap();
        session.next().await.unwrap();
    }
    let core = rig.client.shared.0.lock();
    let Wire::Connected { acks, .. } = &core.names[0].wire else {
        panic!("the namespace is connected");
    };
    assert!((1..=64).contains(&acks.len()), "{} waiters", acks.len());
}

#[tokio::test]
async fn sustained_server_traffic_allows_writes() {
    let mut rig = Rig::new();
    let (tx, mut rx, mut session) = rig.confirmed("/").await;
    let flood = async {
        loop {
            session
                .server_tx
                .send(ServerMessage::Text(r#"2["item"]"#.into()))
                .await
                .unwrap();
        }
    };
    let send_event = async {
        tokio::task::yield_now().await;
        tx.send(event(r#"["out"]"#)).await.unwrap();
        let packet = tokio::time::timeout(Duration::from_secs(5), session.client_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(packet.text, r#"2["out"]"#);
    };
    tokio::select! {
        () = flood => unreachable!(),
        () = async { while rx.recv().await.is_some() {} } => panic!("receiver ended"),
        () = send_event => {}
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_backoff_or_a_retry_restores_the_next_sessions_budget() {
    for during_handshake in [false, true] {
        let config = ReconnectionConfig {
            attempts: Some(1),
            randomization_factor: 0.0,
            ..Default::default()
        };
        let mut rig = Rig::with(Some(config), ChannelConfig::default());
        let (a, _) = rig.client.connect("/a").unwrap();
        assert!(
            rig.attempt()
                .await
                .send(Err(SessionError::HandshakeTimeout))
                .is_ok()
        );
        settle().await;
        if during_handshake {
            let mut retry = rig.attempt().await;
            a.disconnect();
            within(retry.closed()).await;
        } else {
            a.disconnect();
            settle().await;
        }
        let (_b, mut rx) = rig.client.connect("/b").unwrap();
        assert!(
            rig.attempt()
                .await
                .send(Err(SessionError::HandshakeTimeout))
                .is_ok()
        );
        settle().await;
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        rig.accept().await.expect("0/b,").await;
    }
}

#[tokio::test]
async fn the_builder_configures_handshakes_and_failures_hide_the_url() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::client::{ClientBuilder, Transport};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/?token=private", listener.local_addr().unwrap());
    for (transport, status, custom, expected) in [
        (Transport::Polling, 401, true, SessionError::HttpStatus(401)),
        (Transport::Polling, 503, true, SessionError::HttpStatus(503)),
        (
            Transport::WebSocket,
            503,
            true,
            SessionError::HttpStatus(503),
        ),
        (Transport::Polling, 0, true, SessionError::HandshakeTimeout),
        // reqwest follows redirects by default, also back to the same URL.
        (Transport::Polling, 302, true, SessionError::HttpStatus(302)),
        (
            Transport::Polling,
            302,
            false,
            SessionError::HttpStatus(302),
        ),
    ] {
        let limit = Duration::from_millis(if status == 0 { 500 } else { 20_000 });
        let retry = reqwest::retry::for_host("127.0.0.1")
            .no_budget()
            .classify_fn(|response| {
                if response.status() == Some(reqwest::StatusCode::SERVICE_UNAVAILABLE) {
                    response.retryable()
                } else {
                    response.success()
                }
            });
        let http = reqwest::Client::builder()
            .no_proxy()
            .user_agent("custom")
            .retry(retry);
        let mut builder = ClientBuilder::new(url.parse().unwrap())
            .path("custom/")
            .transport(transport)
            .timeout(Some(limit))
            .reconnection(None);
        if custom {
            builder = builder.http_client(http).unwrap();
        }
        let client = builder.open().unwrap();
        let (_tx, mut rx) = client.connect("/").unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0; 2048];
        let len = stream.read(&mut buf).await.unwrap();
        let request = String::from_utf8_lossy(&buf[..len]);
        assert!(request.starts_with("GET /custom/?token=private&"));
        let agent = request.contains("user-agent: custom");
        assert_eq!(agent, custom && transport == Transport::Polling);
        if status != 0 {
            let response = format!(
                "HTTP/1.1 {status} Test\r\nLocation: \r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
        assert!(within(rx.recv()).await.is_none());
        assert_eq!(failure(&rx), Some(expected));
        client.join().await;
    }

    for path in [
        "//other.invalid/",
        "https://other.invalid/",
        r"\\other.invalid/",
    ] {
        let client = ClientBuilder::new(url.parse().unwrap())
            .path(path)
            .reconnection(None)
            .open()
            .unwrap();
        let (_tx, _rx) = client.connect("/").unwrap();
        let (stream, _) = within(listener.accept()).await.unwrap();
        drop(stream);
        client.join().await;
    }
    drop(listener);
    for transport in [Transport::Polling, Transport::WebSocket] {
        let builder = ClientBuilder::new(url.parse().unwrap()).transport(transport);
        let client = builder.reconnection(None).open().unwrap();
        let (tx, _rx) = client.connect("/").unwrap();
        let reason = within(tx.closed()).await.to_string();
        assert_eq!(
            reason,
            "connection failed: transport failure: connection refused"
        );
    }
}

#[tokio::test]
async fn what_a_server_would_close_over_never_reaches_the_shared_engine() {
    let rig = Rig::new();
    for auth in [json!(null), json!(1), json!("{}"), json!([{}])] {
        assert!(matches!(
            rig.client.socket().auth(&auth).connect(),
            Err(SocketError::Auth)
        ));
    }
    for ns in ["", "chat", "/one,two", "/chat?x=1", "/one\x1e41"] {
        assert!(matches!(
            rig.client.connect(ns),
            Err(SocketError::InvalidNamespace)
        ));
    }
    rig.client.join().await;
    assert!(rig.attempts.is_empty());
}

#[tokio::test]
async fn open_rejects_capacities_that_no_queue_can_hold() {
    use crate::client::ClientBuilder;

    let most = tokio::sync::Semaphore::MAX_PERMITS;
    for (capacity, fits) in [(0, false), (1, true), (most, true), (most + 1, false)] {
        let open = || {
            let url = "http://localhost".parse().unwrap();
            ClientBuilder::new(url).channels(capacity).open()
        };
        assert_eq!(std::panic::catch_unwind(open).is_ok(), fits, "{capacity}");
    }
}
