//! End-to-end tests against a reference server, run through `just test-e2e`.
//! They need Bun and the packages from `bun install`, unless `SIOC_SERVER`
//! picks another server.
//!
//! Each test starts its own server and runs its scenario over every transport
//! and channel capacity. A failing or hung case names its transport and
//! capacity. To rerun one test with wire logs:
//!
//! ```text
//! RUST_LOG=sioc=trace cargo nextest run --workspace --all-targets --run-ignored only \
//!     --no-capture -E 'test(e2e::flood_and_count)'
//! ```

mod faults;
#[path = "../fixtures/mod.rs"]
mod fixtures;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use sioc::error::CloseReason;
use sioc::prelude::*;
use tracing::Level;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;

use self::fixtures::{Count, Server, Total};

const FLOOD: u32 = 2_000;
/// Every case takes well under a second, so this only turns a hang into a
/// failure that names the case.
const CASE_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, EventType, SerializePayload)]
struct Flood(u32);
#[derive(Debug, EventType, SerializePayload)]
struct Seen(u32);
#[derive(Debug, EventType, SerializePayload)]
struct Echo(u32);
#[derive(Debug, EventType, DeserializePayload)]
struct Item(u32);
#[derive(Debug, EventType, SerializePayload)]
struct Kick;
#[derive(Debug, AckType, SerializePayload, DeserializePayload)]
#[sioc(ack(binary))]
struct BinaryAck(Placeholder);
#[derive(Debug, EventType, SerializePayload, DeserializePayload)]
#[sioc(event(binary, ack = "BinaryAck"))]
struct Blob(Placeholder);
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(name = "blob", binary, ack = "BinaryAck"))]
struct IncomingBlob(Placeholder);
#[derive(Debug, EventType, SerializePayload)]
struct Ask(u32);
#[derive(Debug, AckType, SerializePayload)]
struct Answer(u32);
#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(ack = "Answer"))]
struct Question(u32);
#[derive(Debug, EventType, SerializePayload)]
struct CloseEngine;
#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(ack = "Total"))]
struct HangUp;
#[derive(Debug, EventType, DeserializePayload)]
struct Upgraded;
#[derive(Debug, EventRouter)]
enum Received {
    Item(Event<Item>),
    Blob(Event<IncomingBlob>),
    Question(Event<Question>),
    Upgraded(Event<Upgraded>),
}

/// Capacities that put every bounded queue under pressure.
const PRESSURE: [usize; 3] = [1, 4, 32];
/// One ordinary capacity, for scenarios about protocol behavior.
const ORDINARY: [usize; 1] = [4];

/// Runs `scenario` against its own server over every transport and capacity.
async fn run(capacities: &[usize], scenario: impl AsyncFn(&Server, Transport, usize)) {
    run_with(&[], capacities, scenario).await;
}

/// Like [`run`], with `args` for the server.
async fn run_with(
    args: &[&str],
    capacities: &[usize],
    scenario: impl AsyncFn(&Server, Transport, usize),
) {
    let server = Server::start(args).await;
    for &capacity in capacities {
        for transport in [Transport::WebSocket, Transport::Polling] {
            let case = format!("{transport:?} transport, capacity {capacity}");
            let guard = CaseGuard(&case);
            tokio::time::timeout(CASE_TIMEOUT, scenario(&server, transport, capacity))
                .await
                .unwrap_or_else(|_| panic!("{case}: hung for {CASE_TIMEOUT:?}"));
            std::mem::forget(guard);
        }
    }
    server.stop().await;
}

/// Names the case whose assertion is unwinding through it.
struct CaseGuard<'a>(&'a str);

impl Drop for CaseGuard<'_> {
    fn drop(&mut self) {
        eprintln!("failed case: {}", self.0);
    }
}

/// Returns the namespace's next item, which must be a CONNECT.
async fn next_connect(rx: &mut SocketReceiver) -> Connect {
    match rx.recv().await {
        Some(ServerPacket::Connect(connect)) => connect,
        other => panic!("expected a CONNECT, got {other:?}"),
    }
}

/// The server floods items while the client answers each with `seen`.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn flood_and_count() {
    run(&PRESSURE, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        tx.emit(Flood(FLOOD)).await.unwrap();
        for seq in 0..FLOOD {
            let Some(Received::Item(event)) = rx.listen::<Received>().await.unwrap() else {
                panic!("expected item {seq}");
            };
            assert_eq!(event.payload.0, seq);
            tx.emit(Seen(seq)).await.unwrap();
        }
        assert_eq!(
            tx.emit(Count).await.unwrap().await.unwrap().payload.0,
            FLOOD
        );
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// A separate task keeps sending while the receive direction fills up.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn echo_while_receiving_full() {
    run(&PRESSURE, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        let sending = tx.clone();
        let feeder = tokio::spawn(async move {
            for seq in 0..FLOOD {
                sending.emit(Echo(seq)).await.unwrap();
            }
        });
        for seq in 0..FLOOD {
            let Some(Received::Item(event)) = rx.listen::<Received>().await.unwrap() else {
                panic!("expected echo {seq}");
            };
            assert_eq!(event.payload.0, seq);
        }
        feeder.await.unwrap();
        assert_eq!(
            tx.emit(Count).await.unwrap().await.unwrap().payload.0,
            FLOOD
        );
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// Dropping the only sender mid-flood still ends the client.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn drop_sender_mid_flood() {
    run(&PRESSURE, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        tx.emit(Flood(FLOOD)).await.unwrap();
        assert!(matches!(rx.recv().await, Some(ServerPacket::Event(_))));
        drop(tx);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        client.join().await;
        drain.await.unwrap();
    })
    .await;
}

/// A binary event comes back both as an event and as its ack, and the event
/// gets a binary ack in return.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn binary_roundtrip() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        let data = Bytes::from_static(b"binary roundtrip");
        let expected = data.clone();
        let handle = tx
            .emit(|builder: &mut AttachmentsBuilder| Blob(builder.attach(data)))
            .await
            .unwrap();
        let Some(Received::Blob(event)) = rx.listen::<Received>().await.unwrap() else {
            panic!("expected blob");
        };
        assert_eq!(event.attachments[event.payload.0.slot()], expected);
        let answer = Bytes::from_static(b"answer");
        tx.acknowledge(event.id, |builder: &mut AttachmentsBuilder| {
            BinaryAck(builder.attach(answer))
        })
        .await
        .unwrap();
        let Some(Received::Item(event)) = rx.listen::<Received>().await.unwrap() else {
            panic!("expected the size of the answer");
        };
        assert_eq!(event.payload.0, 6);
        let ack = handle.await.unwrap();
        assert_eq!(ack.attachments[ack.payload.0.slot()], expected);
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// Leaving a namespace and connecting to it again at once keeps the session,
/// and the server sees every leave.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn reused_namespace_keeps_the_session() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (observer_tx, mut observer_rx) = fixtures::connected(&client, "/observe").await;
        for _ in 0..4 {
            let (tx, mut rx) = fixtures::connected(&client, "/").await;
            tx.disconnect();
            assert!(rx.recv().await.is_none());
        }
        for _ in 0..4 {
            // A lost session would show up as another CONNECT.
            assert!(matches!(
                observer_rx.recv().await,
                Some(ServerPacket::Event(_))
            ));
        }
        fixtures::finish(client, observer_tx, observer_rx).await;
    })
    .await;
}

/// A server-side disconnect closes the namespace and its senders.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn kick_closes_namespace() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        tx.emit(Kick).await.unwrap();
        assert!(rx.recv().await.is_none());
        assert!(matches!(rx.close_reason(), Some(CloseReason::Server)));
        assert!(matches!(
            tx.emit(Count).await,
            Err(sioc::error::SocketError::Closed)
        ));
        client.join().await;
    })
    .await;
}

/// A refused namespace closes, and the session lets the client try again.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn connect_error_closes_namespace() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        for _ in 0..2 {
            let (tx, mut rx) = client.connect("/denied").unwrap();
            assert!(rx.recv().await.is_none());
            assert!(matches!(tx.closed().await, CloseReason::Refused(_)));
            assert!(matches!(
                tx.emit(Count).await,
                Err(sioc::error::SocketError::Closed)
            ));
        }
        client.join().await;
    })
    .await;
}

/// The server asks the client back, and the client's ack reaches it.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn server_ack_reaches_server() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        tx.emit(Ask(7)).await.unwrap();
        let Some(Received::Question(Event {
            payload: Question(n),
            id,
            ..
        })) = rx.listen::<Received>().await.unwrap()
        else {
            panic!("expected question");
        };
        tx.acknowledge(id, Answer(n * 2)).await.unwrap();
        let Some(Received::Item(event)) = rx.listen::<Received>().await.unwrap() else {
            panic!("expected the answer back");
        };
        assert_eq!(event.payload.0, 14);
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// The server ends the Engine.IO session, and the namespace connects again.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn engine_close_reconnects() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = client.connect("/").unwrap();
        let first = next_connect(&mut rx).await;
        tx.emit(Count).await.unwrap().await.unwrap();

        tx.emit(CloseEngine).await.unwrap();
        let second = next_connect(&mut rx).await;
        assert_ne!(first.sid, second.sid);

        // The server sees a new socket, which has seen nothing yet.
        assert_eq!(tx.emit(Count).await.unwrap().await.unwrap().payload.0, 0);
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// The server refuses the CONNECT resent after a reconnection, which closes
/// only that namespace.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn refused_reconnection_closes_namespace() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        let auth = serde_json::json!({ "token": format!("{transport:?}-{capacity}") });
        let (once_tx, mut once_rx) = client
            .socket()
            .namespace("/once")
            .auth(&auth)
            .connect()
            .unwrap();
        next_connect(&mut once_rx).await;

        tx.emit(CloseEngine).await.unwrap();
        next_connect(&mut rx).await;
        assert!(once_rx.recv().await.is_none());
        assert!(matches!(
            once_rx.close_reason(),
            Some(CloseReason::Refused(error)) if error.message == "used"
        ));
        assert!(matches!(
            once_tx.emit(Count).await,
            Err(sioc::error::SocketError::Closed)
        ));
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// An ack the server never sent fails when the session drops.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn pending_ack_fails_on_drop() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let client = server.client(transport, capacity);
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        let handle = tx.emit(HangUp).await.unwrap();
        assert!(matches!(handle.await, Err(sioc::error::AckError::Lost)));
        next_connect(&mut rx).await;
        fixtures::finish(client, tx, rx).await;
    })
    .await;
}

/// A polling session upgrades to WebSocket when the server allows it, and
/// the namespace keeps working over the new transport.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn polling_upgrades_to_websocket() {
    run_with(
        &["--upgrades"],
        &ORDINARY,
        async |server: &Server, transport, capacity| {
            let client = server.client(transport, capacity);
            let (tx, mut rx) = fixtures::connected(&client, "/").await;
            let Some(Received::Upgraded(_)) = rx.listen::<Received>().await.unwrap() else {
                panic!("expected the server to report the WebSocket transport");
            };
            tx.emit(Echo(1)).await.unwrap();
            let Some(Received::Item(event)) = rx.listen::<Received>().await.unwrap() else {
                panic!("expected the echo over WebSocket");
            };
            assert_eq!(event.payload.0, 1);
            fixtures::finish(client, tx, rx).await;
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn failed_websocket_probe_keeps_polling() {
    let server = Server::start(&["--upgrades"]).await;
    let (tx_probe, mut probe) = tokio::sync::mpsc::unbounded_channel();
    let client = ClientBuilder::new(server.url.clone())
        .reconnection(None)
        .websocket_connector(move |url: url::Url| {
            tx_probe.send(url).unwrap();
            async { Err(std::io::Error::other("probe failed").into()) }
        })
        .open()
        .unwrap();
    tokio::time::timeout(CASE_TIMEOUT, async {
        let (tx, mut rx) = fixtures::connected(&client, "/").await;
        let url = probe.recv().await.unwrap();
        assert!(url.query_pairs().any(|(key, _)| key == "sid"));
        tx.emit(Echo(1)).await.unwrap();
        assert!(matches!(rx.listen::<Received>().await.unwrap(), Some(Received::Item(event)) if event.payload.0 == 1));
        fixtures::finish(client, tx, rx).await;
    }).await.unwrap();
    server.stop().await;
}

/// Collects the log of `sioc` in memory.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// At trace level, the log shows each packet in both directions, but nothing
/// that the application or the server keeps secret.
#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn traces_show_every_packet_without_its_content() {
    run(&ORDINARY, async |server: &Server, transport, capacity| {
        let log = Log::default();
        let writer = log.clone();
        let layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(move || writer.clone());
        let subscriber = tracing_subscriber::registry()
            .with(Targets::new().with_target("sioc", Level::TRACE))
            .with(layer);
        let guard = tracing::subscriber::set_default(subscriber);

        let client = server.client(transport, capacity);
        let auth = serde_json::json!({ "token": format!("secret-{transport:?}") });
        let socket = client.socket().namespace("/once").auth(&auth);
        let (tx, mut rx) = socket.connect().unwrap();
        let sid = next_connect(&mut rx).await.sid;
        let (root_tx, root_rx) = fixtures::connected(&client, "/").await;
        root_tx.emit(Count).await.unwrap().await.unwrap();
        root_tx.disconnect();
        drop(root_rx);
        fixtures::finish(client, tx, rx).await;
        drop(guard);

        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        for line in [
            "sent packet kind=0 bytes=",
            "received packet kind=0 bytes=",
            "sent packet kind=2 bytes=",
            "received packet kind=3 bytes=",
            "sent packet kind=1 bytes=",
            r#"sent packet kind="message""#,
            r#"received packet kind="message""#,
            r#"received packet kind="open""#,
        ] {
            assert!(log.contains(line), "missing trace metadata: {line}");
        }
        for secret in ["header=", "/once", "secret", "count", sid.as_ref()] {
            assert!(!log.contains(secret), "trace exposed packet content");
        }
    })
    .await;
}
