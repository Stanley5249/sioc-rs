//! The manager's behavior through the public handles, over a fake engine.
//!
//! The test plays the server: it accepts or fails each connection attempt,
//! reads what the client sends straight from the engine's channel, which
//! holds one message, so leaving it unread stalls the transport, and ends a
//! session by dropping it. The clock is paused, so backoff and timeouts pass
//! at once when nothing else can run.

use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures_util::FutureExt;
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;

use crate::client::{ChannelConfig, Client, ReconnectionConfig, SocketReceiver, SocketSender};
use crate::engine::{ClientMessage, Engine, ServerMessage};
use crate::error::{SessionError, SocketError, TerminalError, TryRecvError};
use crate::manager::Backoff;
use crate::packet::{ClientPacket, DynAck, ServerPacket};

type Attempt = oneshot::Sender<Result<Engine, SessionError>>;

struct Rig {
    client: Client,
    attempts: mpsc::UnboundedReceiver<Attempt>,
}

impl Rig {
    fn new() -> Self {
        Self::with(Some(ReconnectionConfig::default()), ChannelConfig::from(4))
    }

    fn with(reconnection: Option<ReconnectionConfig>, channels: ChannelConfig) -> Self {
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

    async fn accept(&mut self) -> Session {
        let (tx, client_rx) = mpsc::channel(1);
        let (server_tx, rx) = mpsc::channel(4);
        let (receipts_tx, receipts) = watch::channel(0);
        let (end, end_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = end_rx.await;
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
struct Session {
    client_rx: mpsc::Receiver<ClientMessage>,
    server_tx: mpsc::Sender<ServerMessage>,
    receipts_tx: watch::Sender<u64>,
    end: oneshot::Sender<()>,
}

impl Session {
    /// Reads the next message and processes it at once.
    async fn next(&mut self) -> Option<ClientMessage> {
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

    async fn send(&self, text: &str) {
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
async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

fn event(payload: &str) -> ClientPacket {
    ClientPacket::Event {
        payload: payload.to_owned().into(),
        ack_tx: None,
        attachments: None,
    }
}

fn event_with_ack(payload: &str) -> (ClientPacket, oneshot::Receiver<DynAck>) {
    let (tx, rx) = oneshot::channel();
    let packet = ClientPacket::Event {
        payload: payload.to_owned().into(),
        ack_tx: Some(tx),
        attachments: None,
    };
    (packet, rx)
}

async fn next_event(rx: &mut SocketReceiver) -> crate::packet::DynEvent {
    match within(rx.recv()).await {
        Some(ServerPacket::Event(event)) => event,
        other => panic!("expected an event, got {other:?}"),
    }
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
    session.expect(r#"2/a,0["ask"]"#).await;
    session.send("3/a,0[1]").await;
    assert_eq!(within(ack).await.unwrap().payload, "[1]");

    session.send(r#"2/a,7["question"]"#).await;
    let question = next_event(&mut rx).await;
    let reply = ClientPacket::Ack {
        payload: "[true]".into(),
        id: question.id.unwrap(),
        attachments: None,
    };
    tx.send(reply).await.unwrap();
    session.expect("3/a,7[true]").await;

    let binary = ClientPacket::Event {
        payload: r#"["blob",{"_placeholder":true,"num":0}]"#.into(),
        ack_tx: None,
        attachments: Some(vec![Bytes::from_static(b"x")]),
    };
    tx.send(binary).await.unwrap();
    let message = session.next().await.unwrap();
    assert_eq!(
        message.text,
        r#"51-/a,["blob",{"_placeholder":true,"num":0}]"#
    );
    assert_eq!(message.attachments, [Bytes::from_static(b"x")]);
    let invalid = ClientPacket::Event {
        payload: r#"["blob",{"_placeholder":true,"num":1}]"#.into(),
        ack_tx: None,
        attachments: Some(vec![Bytes::from_static(b"x")]),
    };
    assert!(matches!(
        tx.send(invalid).await,
        Err(SocketError::InvalidBinaryPayload)
    ));
    session.expect_quiet().await;
    let empty = ClientPacket::Event {
        payload: "[]".into(),
        ack_tx: None,
        attachments: Some(Vec::new()),
    };
    assert!(matches!(
        tx.send(empty).await,
        Err(SocketError::AttachmentCount { count: 0 })
    ));
}

#[tokio::test(start_paused = true)]
async fn events_wait_for_the_namespace_confirmation() {
    let mut rig = Rig::new();
    let (tx, mut rx) = rig.client.socket().connect().unwrap();
    // Before the engine opens, and before the server confirms.
    tx.send(event("[1]")).await.unwrap();
    let mut session = rig.accept().await;
    session.expect("0").await;
    tx.send(event("[2]")).await.unwrap();
    session.expect_quiet().await;

    session.send(r#"0{"sid":"s"}"#).await;
    session.expect("2[1]").await;
    session.expect("2[2]").await;
    assert!(matches!(
        within(rx.recv()).await,
        Some(ServerPacket::Connect(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn a_dropped_session_reconnects_and_keeps_unsent_events() {
    let mut rig = Rig::new();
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
    session.send(r#"0/a,{"sid":"s"}"#).await;
    session.send(r#"2/a,3["question"]"#).await;
    within(rx.recv()).await;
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
    assert!(within(sent_ack).await.is_err());
    let reply = ClientPacket::Ack {
        payload: "[]".into(),
        id: question.id.unwrap(),
        attachments: None,
    };
    assert!(matches!(tx.send(reply).await, Err(SocketError::Closed)));

    let mut session = rig.accept().await;
    session.expect(r#"0/a,{"token":1}"#).await;
    session.send(r#"0/a,{"sid":"t"}"#).await;
    session.expect(r#"2/a,1["unsent"]"#).await;
    session.send("3/a,1[2]").await;
    assert_eq!(within(unsent_ack).await.unwrap().payload, "[2]");
    let Some(ServerPacket::Connect(connect)) = within(rx.recv()).await else {
        panic!("a reconnection shows up as another CONNECT");
    };
    assert_eq!(connect.sid, "t");
}

#[tokio::test(start_paused = true)]
async fn the_server_ends_a_namespace_with_disconnect_or_connect_error() {
    let mut rig = Rig::new();
    let (tx, mut rx, mut session) = rig.confirmed("/a").await;
    tx.send(event(r#"["sent"]"#)).await.unwrap();
    tx.send(event(r#"["unsent"]"#)).await.unwrap();
    let (_b_tx, mut b_rx) = rig.client.connect("/b").unwrap();
    settle().await;
    session.send("1/a,").await;
    within(tx.closed()).await;
    // The final packet waits outside the bounded queue.
    assert!(rx.is_empty());
    assert!(matches!(rx.recv().await, Some(ServerPacket::Disconnect)));
    assert!(rx.recv().await.is_none());
    assert!(matches!(
        tx.send(event("[]")).await,
        Err(SocketError::Closed)
    ));

    // The queued event and a DISCONNECT must not follow the server's.
    session.expect(r#"2/a,["sent"]"#).await;
    session.expect("0/b,").await;
    session.send(r#"4/b,{"message":"no"}"#).await;
    let Some(ServerPacket::ConnectError(error)) = within(b_rx.recv()).await else {
        panic!("expected a CONNECT_ERROR");
    };
    assert_eq!(error.message, "no");
    assert!(b_rx.recv().await.is_none());
    assert_eq!(b_rx.terminal_error(), None);

    // With no namespace left, the engine closed, and a new one opens.
    session.expect_closed().await;
    let (_b_tx, _b_rx) = rig.client.connect("/b").unwrap();
    rig.accept().await.expect("0/b,").await;
}

#[tokio::test(start_paused = true)]
async fn a_client_disconnect_flushes_then_closes_the_engine() {
    let mut rig = Rig::new();
    let (tx, mut rx, mut session) = rig.confirmed("/a").await;
    tx.send(event("[1]")).await.unwrap();
    tx.send(event("[2]")).await.unwrap();
    tx.disconnect();
    assert!(within(rx.recv()).await.is_none());
    assert!(matches!(
        tx.send(event("[3]")).await,
        Err(SocketError::Closed)
    ));
    session.expect("2/a,[1]").await;
    session.expect("2/a,[2]").await;
    session.expect("1/a,").await;
    session.expect_closed().await;

    // The name is free again, and a new engine opens for it.
    let (_tx, _rx) = rig.client.connect("/a").unwrap();
    let mut session = rig.accept().await;
    session.expect("0/a,").await;
    session.expect_quiet().await;
}

#[tokio::test(start_paused = true)]
async fn a_replacement_never_replays_the_previous_sockets_flush() {
    let mut rig = Rig::new();
    let (old, _, session) = rig.confirmed("/").await;
    // Fill the engine channel so the request cannot leave before disconnect.
    old.send(event("[1]")).await.unwrap();
    settle().await;
    let (packet, ack) = event_with_ack("[2]");
    old.send(packet).await.unwrap();
    old.disconnect();
    let (new, _) = rig.client.connect("/").unwrap();
    drop(old);
    new.send(event("[3]")).await.unwrap();
    assert!(within(ack).await.is_err());
    drop(session);

    let mut session = rig.accept().await;
    session.expect("0").await;
    session.send(r#"0{"sid":"new"}"#).await;
    session.expect("2[3]").await;
    session.expect_quiet().await;
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_namespace_leaves_without_disconnect() {
    let mut rig = Rig::new();
    // Before the engine opens, the attempt is dropped.
    let (tx, _rx) = rig.client.connect("/a").unwrap();
    let mut attempt = rig.attempt().await;
    tx.disconnect();
    within(attempt.closed()).await;

    // After CONNECT went out, nothing follows it.
    let (tx, _rx) = rig.client.connect("/a").unwrap();
    let mut session = rig.accept().await;
    session.expect("0/a,").await;
    tx.disconnect();
    session.expect_closed().await;
}

#[tokio::test(start_paused = true)]
async fn a_full_receiver_holds_back_the_whole_connection() {
    let mut rig = Rig::with(Some(ReconnectionConfig::default()), ChannelConfig::from(1));
    let (a_tx, mut a_rx, mut session) = rig.confirmed("/a").await;
    let (_b_tx, mut b_rx) = rig.client.connect("/b").unwrap();
    session.expect("0/b,").await;
    session.send(r#"0/b,{"sid":"s"}"#).await;
    within(b_rx.recv()).await;

    for text in ["2/a,[1]", "2/a,[2]", "2/b,[3]"] {
        session.send(text).await;
    }
    settle().await;
    assert!(b_rx.try_recv().is_err());
    assert_eq!(next_event(&mut a_rx).await.payload, "[1]");
    assert_eq!(next_event(&mut a_rx).await.payload, "[2]");
    assert_eq!(next_event(&mut b_rx).await.payload, "[3]");

    // A namespace that closes releases the packet held for it.
    session.send("2/a,[4]").await;
    session.send("2/a,[5]").await;
    session.send("2/b,[6]").await;
    settle().await;
    a_tx.disconnect();
    assert_eq!(next_event(&mut b_rx).await.payload, "[6]");
}

#[tokio::test(start_paused = true)]
async fn an_ended_session_delivers_what_it_read() {
    let mut rig = Rig::new();
    let (_tx, mut rx, session) = rig.confirmed("/").await;
    session.send(r#"2["last"]"#).await;
    drop(session);
    assert_eq!(next_event(&mut rx).await.payload, r#"["last"]"#);
}

#[tokio::test(start_paused = true)]
async fn namespaces_end_when_reconnection_is_off_or_gives_up() {
    let mut rig = Rig::with(None, ChannelConfig::default());
    let (tx, mut rx, session) = rig.confirmed("/").await;
    drop(session);
    assert!(within(rx.recv()).await.is_none());
    assert_eq!(rx.terminal_error(), Some(TerminalError::PeerClosed));
    within(tx.closed()).await;

    let reconnection = ReconnectionConfig {
        attempts: Some(2),
        ..ReconnectionConfig::default()
    };
    let mut rig = Rig::with(Some(reconnection), ChannelConfig::default());
    let (tx, mut rx) = rig.client.connect("/").unwrap();
    let fail = async |rig: &mut Rig| {
        let failure = Err(TerminalError::HandshakeTimeout.into());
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

    assert_eq!(rx.terminal_error(), Some(TerminalError::HandshakeTimeout));

    // A new namespace starts over.
    let (_tx, _rx) = rig.client.connect("/").unwrap();
    rig.accept().await.expect("0").await;
}

#[tokio::test(start_paused = true)]
async fn a_protocol_error_closes_the_engine_and_reconnects() {
    let mut rig = Rig::new();
    let (_tx, _rx, mut session) = rig.confirmed("/").await;
    session.send("9").await;
    session.expect_closed().await;
    rig.accept().await.expect("0").await;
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
async fn acks_fail_when_the_namespace_closes() {
    let mut rig = Rig::new();
    let (tx, _rx, mut session) = rig.confirmed("/").await;
    let (packet, ack) = event_with_ack("[]");
    tx.send(packet).await.unwrap();
    session.expect("20[]").await;
    tx.disconnect();
    assert!(within(ack).await.is_err());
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
    let reply = ClientPacket::Ack {
        payload: "[]".into(),
        id: next_event(&mut rx).await.id.unwrap(),
        attachments: None,
    };
    assert!(matches!(other.send(reply).await, Err(SocketError::Closed)));
    second.expect_quiet().await;
}

#[tokio::test(start_paused = true)]
async fn a_waiting_reply_wakes_on_session_loss_even_if_the_buffer_stays_full() {
    let mut rig = Rig::with(Some(ReconnectionConfig::default()), ChannelConfig::from(1));
    let (tx, mut rx, session) = rig.confirmed("/").await;
    session.send(r#"27["ask"]"#).await;
    let id = next_event(&mut rx).await.id.unwrap();
    tx.send(event("[1]")).await.unwrap();
    tx.send(event("[2]")).await.unwrap();
    let reply = tx.send(ClientPacket::Ack {
        payload: "[]".into(),
        id,
        attachments: None,
    });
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
async fn a_held_packet_takes_room_made_as_the_session_ends() {
    // The driver picks at random which of the two it sees first.
    for _ in 0..16 {
        let mut rig = Rig::with(None, ChannelConfig::from(1));
        let (_tx, mut rx, session) = rig.confirmed("/").await;
        session.send("2[1]").await;
        session.send("2[2]").await;
        settle().await;
        // The session task ends, this one makes room, then the driver runs.
        drop(session);
        let read = tokio::spawn(async move { (rx.try_recv(), rx) });
        let (first, mut rx) = read.await.unwrap();
        assert!(matches!(first, Ok(ServerPacket::Event(e)) if e.payload == "[1]"));
        assert_eq!(next_event(&mut rx).await.payload, "[2]");
        assert!(rx.recv().await.is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn server_termination_cancels_a_local_flush_before_reuse() {
    let mut rig = Rig::new();
    let (tx, _, mut session) = rig.confirmed("/a").await;
    let (_b, _) = rig.client.connect("/b").unwrap();
    settle().await;
    tx.send(event("[1]")).await.unwrap();
    tx.disconnect();
    let (_new, mut rx) = rig.client.connect("/a").unwrap();
    session.send("1/a,").await;
    settle().await;
    session.expect("0/b,").await;
    session.expect("0/a,").await;
    session.send(r#"0/a,{"sid":"new"}"#).await;
    assert!(matches!(
        within(rx.recv()).await,
        Some(ServerPacket::Connect(_))
    ));
    session.expect_quiet().await;
}

#[tokio::test(start_paused = true)]
async fn a_replacement_connects_once_the_server_processed_disconnect() {
    let mut rig = Rig::new();
    let (root, _, mut session) = rig.confirmed("/").await;
    let (old, mut old_rx) = rig.client.connect("/a").unwrap();
    session.expect("0/a,").await;
    session.send(r#"0/a,{"sid":"old"}"#).await;
    within(old_rx.recv()).await;
    old.disconnect();
    let (_new, _) = rig.client.connect("/a").unwrap();

    // Reading DISCONNECT only shows that the transport took it.
    let disconnect = within(session.client_rx.recv()).await.unwrap();
    assert_eq!(disconnect.text, "1/a,");
    // A crossed termination changes nothing, and other namespaces go on.
    session.send("1/a,").await;
    session.expect_quiet().await;
    root.send(event("[1]")).await.unwrap();
    session.expect("2[1]").await;
    session.expect_quiet().await;
    session
        .receipts_tx
        .send(disconnect.receipt.unwrap())
        .unwrap();
    session.expect("0/a,").await;
}

#[tokio::test(start_paused = true)]
async fn replacement_auth_waits_for_the_previous_connect_to_settle() {
    for response in [
        Some(r#"0/x,{"sid":"old"}"#),
        Some(r#"4/x,{"message":"no"}"#),
        None,
    ] {
        let mut rig = Rig::new();
        let (_root, _, mut session) = rig.confirmed("/").await;
        let (old, _) = rig.client.connect("/x").unwrap();
        session.expect("0/x,").await;
        old.disconnect();
        let (_new, mut rx) = rig
            .client
            .socket()
            .namespace("/x")
            .auth(&json!({"user":2}))
            .connect()
            .unwrap();
        session.expect_quiet().await;
        if let Some(response) = response {
            session.send(response).await;
            if response.starts_with('0') {
                session.expect("1/x,").await;
            }
        } else {
            drop(session);
            session = rig.accept().await;
            session.expect("0").await;
        }
        session.expect(r#"0/x,{"user":2}"#).await;
        session.send(r#"0/x,{"sid":"new"}"#).await;
        assert!(
            matches!(within(rx.recv()).await, Some(ServerPacket::Connect(c)) if c.sid == "new")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn only_submitted_requests_accept_acks_across_namespace_reuse() {
    let mut rig = Rig::new();
    let (old, _, mut session) = rig.confirmed("/").await;
    let (packet, _ack) = event_with_ack("[1]");
    old.send(packet).await.unwrap();
    session.expect("20[1]").await;
    old.disconnect();
    let (new, _) = rig.client.connect("/").unwrap();
    let (packet, ack) = event_with_ack("[2]");
    new.send(packet).await.unwrap();
    session.send("30[1]").await;
    session.send("31[2]").await;
    session.expect("1").await;
    session.expect("0").await;
    session.send(r#"0{"sid":"new"}"#).await;
    session.expect("21[2]").await;
    session.send("30[3]").await;
    session.send("31[4]").await;
    assert_eq!(within(ack).await.unwrap().payload, "[4]");
}

#[tokio::test(start_paused = true)]
async fn ack_timeout_stops_waiting_but_keeps_the_event() {
    let mut rig = Rig::new();
    let (tx, _) = rig.client.connect("/").unwrap();
    let mut session = rig.accept().await;
    session.expect("0").await;
    for id in 0..2 {
        let (packet, ack) = event_with_ack("[]");
        tx.send(packet).await.unwrap();
        let handle = crate::ack::AckHandle::<()>::new(ack);
        assert!(matches!(
            handle.timeout(Duration::from_secs(1)).await,
            Err(crate::error::AckError::Timeout(_))
        ));
        if id == 0 {
            session.send(r#"0{"sid":"s"}"#).await;
        }
        session.expect(&format!("2{id}[]")).await;
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_requests_match_out_of_order_acks() {
    let mut rig = Rig::new();
    let (tx, _, mut session) = rig.confirmed("/").await;
    let mut requests = Vec::new();
    for id in 0..256 {
        let (packet, ack) = event_with_ack(r#"["ask"]"#);
        tx.send(packet).await.unwrap();
        session.expect(&format!(r#"2{id}["ask"]"#)).await;
        requests.push((id, ack));
    }
    fastrand::Rng::with_seed(42).shuffle(&mut requests);
    for (id, ack) in requests {
        let payload = format!("[{id}]");
        session.send(&format!("3{id}{payload}")).await;
        assert_eq!(within(ack).await.unwrap().payload, payload);
    }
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
                .send(Err(TerminalError::HandshakeTimeout.into()))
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
                .send(Err(TerminalError::HandshakeTimeout.into()))
                .is_ok()
        );
        settle().await;
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        rig.accept().await.expect("0/b,").await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_crossed_disconnect_cannot_end_the_replacement_before_confirmation() {
    let mut rig = Rig::new();
    let (old, _, mut session) = rig.confirmed("/a").await;
    assert!(matches!(
        rig.client.connect("/a"),
        Err(SocketError::NamespaceConflict { .. })
    ));
    let (_b, _) = rig.client.connect("/b").unwrap();
    session.expect("0/b,").await;
    old.disconnect();
    let (_new, mut rx) = rig.client.connect("/a").unwrap();
    session.expect("1/a,").await;
    session.expect("0/a,").await;
    session.send("1/a,").await;
    session.send(r#"0/a,{"sid":"new"}"#).await;
    assert!(matches!(within(rx.recv()).await, Some(ServerPacket::Connect(c)) if c.sid == "new"));
    session.send("1/a,").await;
    assert!(matches!(
        within(rx.recv()).await,
        Some(ServerPacket::Disconnect)
    ));
}

#[tokio::test(start_paused = true)]
async fn terminal_failure_follows_buffered_packets_on_every_receiver() {
    let mut rig = Rig::with(None, ChannelConfig::from(1));
    let (tx, mut a, mut session) = rig.confirmed("/a").await;
    let (_b, mut b) = rig.client.connect("/b").unwrap();
    session.expect("0/b,").await;
    session.send("2/a,[1]").await;
    session.send("9").await;
    within(tx.closed()).await;
    assert_eq!(a.terminal_error(), None);
    assert_eq!(a.len(), 1);
    assert_eq!(next_event(&mut a).await.payload, "[1]");
    assert!(a.is_empty());
    assert!(matches!(a.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(a.terminal_error(), Some(TerminalError::Protocol));
    assert!(b.recv().await.is_none());
    assert_eq!(b.terminal_error(), a.terminal_error());
    assert!(a.recv().await.is_none());
    assert_eq!(a.terminal_error(), Some(TerminalError::Protocol));
}

#[tokio::test]
async fn both_handshakes_report_http_status_without_the_url() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::client::{ClientBuilder, Transport};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/?token=private", listener.local_addr().unwrap());
    for (transport, status) in [(Transport::Polling, 401), (Transport::WebSocket, 503)] {
        let client = ClientBuilder::new(url.parse().unwrap())
            .transport(transport)
            .http_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .reconnection(None)
            .open()
            .unwrap();
        let (_tx, mut rx) = client.connect("/").unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0; 2048];
        assert!(stream.read(&mut buf).await.unwrap() > 0);
        let response =
            format!("HTTP/1.1 {status} Test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        stream.write_all(response.as_bytes()).await.unwrap();
        assert!(rx.recv().await.is_none());
        assert_eq!(rx.terminal_error(), Some(TerminalError::HttpStatus(status)));
        client.join().await;
    }
}

#[tokio::test(start_paused = true)]
async fn draining_reports_a_bad_packet_behind_a_full_receiver() {
    let mut rig = Rig::with(None, ChannelConfig::from(1));
    let (tx, mut rx, session) = rig.confirmed("/").await;
    session.send("2[1]").await;
    session.send("2[2]").await;
    session.send("9").await;
    settle().await;
    assert_eq!(
        session.server_tx.max_capacity() - session.server_tx.capacity(),
        1
    );
    drop(session);
    within(tx.closed()).await;
    assert_eq!(next_event(&mut rx).await.payload, "[1]");
    assert!(rx.recv().await.is_none());
    assert_eq!(rx.terminal_error(), Some(TerminalError::Protocol));
}

#[tokio::test]
async fn invalid_names_never_reach_the_shared_engine() {
    let rig = Rig::new();
    for ns in ["", "chat", "/one,two", "/one\x1e41"] {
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

    for capacity in [0, tokio::sync::Semaphore::MAX_PERMITS + 1] {
        let open = || {
            let url = "http://localhost".parse().unwrap();
            ClientBuilder::new(url).channels(capacity).open()
        };
        assert!(std::panic::catch_unwind(open).is_err());
    }
}
