//! The engine over a local WebSocket server. Polling and the upgrade run in
//! the end-to-end tests against the reference server.

use futures_util::{FutureExt, SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::{self, Message as Frame};
use tokio_util::task::AbortOnDropHandle;

use super::*;
use crate::error::TerminalError;

type Server = tokio_tungstenite::WebSocketStream<TcpStream>;

fn handshake_packet(ping_interval: u64, ping_timeout: u64) -> String {
    format!(
        r#"0{{"sid":"s","upgrades":[],"pingInterval":{ping_interval},"pingTimeout":{ping_timeout},"maxPayload":1000}}"#
    )
}

pub(super) fn handshake(ping_interval: u64, ping_timeout: u64) -> Handshake {
    Handshake {
        sid: "s".into(),
        upgrades: Vec::new(),
        ping_interval,
        ping_timeout,
        max_payload: None,
    }
}

pub(super) fn message(text: impl Into<String>, attachments: Vec<Bytes>) -> ClientMessage {
    ClientMessage {
        text: text.into(),
        attachments,
        receipt: None,
    }
}

pub(super) fn config(url: &str) -> Arc<Config> {
    Arc::new(Config {
        url: Url::parse(url).unwrap(),
        http: reqwest::Client::builder().no_proxy().build().unwrap(),
        connector: Connector(Box::new(|url| connect(url).boxed())),
        transport: Transport::WebSocket,
        capacity: 4,
    })
}

/// Connects an engine to a server that answers the handshake with `first`.
async fn serve(first: String) -> (Result<Engine, SessionError>, Server) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/socket.io/", listener.local_addr().unwrap());
    let config = config(&url);
    let server = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut server = tokio_tungstenite::accept_async(tcp).await.unwrap();
        server.send(Frame::text(first)).await.unwrap();
        server
    };
    tokio::join!(open(config), server)
}

async fn next(
    server: &mut (impl Stream<Item = tungstenite::Result<Frame>> + Unpin),
) -> Result<Frame, Box<dyn std::error::Error>> {
    Ok(tokio::time::timeout(Duration::from_secs(5), server.next())
        .await?
        .ok_or("stream ended before the next frame")??)
}

/// Reads the close frame and answers it, because the client waits for that.
async fn expect_close(
    server: &mut (impl Stream<Item = tungstenite::Result<Frame>> + Unpin),
) -> Result<(), Box<dyn std::error::Error>> {
    if !matches!(next(server).await?, Frame::Close(_)) {
        return Err("expected a close frame".into());
    }
    if let Some(frame) = tokio::time::timeout(Duration::from_secs(5), server.next()).await? {
        frame?;
        return Err("received a frame after close".into());
    }
    Ok(())
}

#[tokio::test]
async fn messages_pings_and_close_cross_the_websocket() {
    let (engine, mut server) = serve(handshake_packet(60_000, 60_000)).await;
    let mut engine = engine.unwrap();

    server.send(Frame::text("4hello")).await.unwrap();
    server.send(Frame::binary(&b"\x01"[..])).await.unwrap();
    server.send(Frame::text("2")).await.unwrap();
    assert_eq!(
        engine.server_rx.recv().await,
        Some(ServerMessage::Text("hello".into()))
    );
    assert_eq!(
        engine.server_rx.recv().await,
        Some(ServerMessage::Binary(Bytes::from_static(b"\x01")))
    );
    assert_eq!(next(&mut server).await.unwrap(), Frame::text("3"));

    let message = ClientMessage {
        text: "x".into(),
        attachments: vec![Bytes::from_static(b"a")],
        receipt: Some(7),
    };
    engine.client_tx.send(message).await.unwrap();
    assert_eq!(next(&mut server).await.unwrap(), Frame::text("4x"));
    assert_eq!(next(&mut server).await.unwrap(), Frame::binary(&b"a"[..]));
    // The receipt is the Pong, which the server sends on its next read.
    assert!(matches!(next(&mut server).await.unwrap(), Frame::Ping(_)));
    assert_eq!(*engine.receipts.borrow(), 0);
    let (receipt, _) = tokio::join!(engine.receipts.wait_for(|id| *id > 0), server.flush());
    assert_eq!(*receipt.unwrap(), 7);

    let close = tokio::spawn(engine.close());
    assert_eq!(next(&mut server).await.unwrap(), Frame::text("1"));
    expect_close(&mut server).await.unwrap();
    close.await.unwrap();
}

#[tokio::test]
async fn the_server_ends_the_session_with_close_or_silence() {
    let (engine, mut server) = serve(handshake_packet(60_000, 60_000)).await;
    server.send(Frame::text("1")).await.unwrap();
    assert!(matches!(engine.unwrap().task.await, Ok(Ok(()))));

    let (engine, _server) = serve(handshake_packet(20, 20)).await;
    let ended = tokio::time::timeout(Duration::from_secs(5), engine.unwrap().task).await;
    assert!(matches!(
        ended,
        Ok(Ok(Err(SessionError::Failure(
            TerminalError::HeartbeatTimeout
        ))))
    ));
}

#[tokio::test]
async fn the_handshake_needs_an_open_packet() {
    let (engine, _server) = serve("4hello".into()).await;
    assert!(matches!(engine, Err(SessionError::Protocol(_))));
}

#[test]
fn a_huge_heartbeat_window_does_not_overflow() {
    let handshake = handshake(u64::MAX, u64::MAX);
    Heartbeat::new(&handshake).reset();
}

#[tokio::test(start_paused = true)]
async fn only_pings_extend_the_heartbeat() {
    let handshake = handshake(60, 40);
    let (server_tx, _server_rx) = mpsc::channel(1);
    let (_client_tx, client_rx) = mpsc::channel(1);
    let (mut reader, _writer) = channels(&handshake, server_tx, client_rx, watch::channel(0).0);
    let mut pass = async |packet| {
        tokio::time::advance(Duration::from_millis(60)).await;
        assert!(reader.on_packet(packet).await.unwrap());
        io::before(reader.heartbeat.deadline, tokio::task::yield_now()).await
    };
    for _ in 0..3 {
        assert!(pass(Packet::Ping("".into())).await.is_ok());
    }
    // The session also survives packets that only a server expects.
    assert!(pass(Packet::Pong("".into())).await.is_ok());
    assert!(pass(Packet::Upgrade).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn close_aborts_a_session_that_never_ends() {
    let (tx, _) = mpsc::channel(1);
    let (_, rx) = mpsc::channel(1);
    let (_, receipts) = watch::channel(0);
    let task = tokio::spawn(std::future::pending());
    let abort = task.abort_handle();
    let engine = Engine {
        client_tx: tx,
        server_rx: rx,
        receipts,
        task: AbortOnDropHandle::new(task),
    };
    let start = Instant::now();
    engine.close().await;
    assert_eq!(start.elapsed(), CLOSE_TIMEOUT);
    tokio::task::yield_now().await;
    assert!(abort.is_finished());
}

#[tokio::test]
async fn direct_websocket_preserves_security_port_path_and_query() {
    for (scheme, expected) in [
        ("ws", "ws"),
        ("wss", "wss"),
        ("http", "ws"),
        ("https", "wss"),
    ] {
        let (urls, mut requests) = mpsc::unbounded_channel();
        let url = format!("{scheme}://example.invalid:8443/base/?a=b");
        let client = crate::client::ClientBuilder::new(url.parse().unwrap())
            .transport(Transport::WebSocket)
            .websocket_connector(move |url: Url| {
                urls.send(url).unwrap();
                std::future::pending()
            })
            .open()
            .unwrap();
        let (_tx, _) = client.connect("/").unwrap();
        let request = requests.recv().await.unwrap();
        assert_eq!(
            request.as_str(),
            format!(
                "{expected}://example.invalid:8443/base/socket.io/?a=b&EIO=4&transport=websocket"
            )
        );
    }
}

#[tokio::test]
async fn websocket_batches_keep_binary_groups_in_order_and_flush_before_close() {
    let (engine, mut server) = serve(handshake_packet(60_000, 60_000)).await;
    let engine = engine.unwrap();
    let data = Bytes::from(vec![7; 128 * 1024]);
    let send = async {
        for i in 0..40 {
            let attachments = if i == 16 {
                vec![data.clone(), data.clone()]
            } else {
                vec![]
            };
            engine
                .client_tx
                .send(message(i.to_string(), attachments))
                .await
                .unwrap();
        }
        engine.close().await;
    };
    let receive = async {
        for i in 0..40 {
            assert_eq!(
                next(&mut server).await.unwrap(),
                Frame::text(format!("4{i}"))
            );
            if i == 16 {
                for _ in 0..2 {
                    assert_eq!(
                        next(&mut server).await.unwrap(),
                        Frame::binary(data.clone())
                    );
                }
            }
        }
        assert_eq!(next(&mut server).await.unwrap(), Frame::text("1"));
        expect_close(&mut server).await.unwrap();
    };
    tokio::join!(send, receive);
}

#[tokio::test]
async fn heartbeat_expires_even_if_the_peer_stops_reading_a_batch() {
    let (engine, _server) = serve(handshake_packet(250, 250)).await;
    let engine = engine.unwrap();
    let data = Bytes::from(vec![0; 256 * 1024]);
    let flood = async {
        while engine
            .client_tx
            .send(message("x", vec![data.clone()]))
            .await
            .is_ok()
        {}
    };
    let (_, result) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(flood, engine.task)
    })
    .await
    .unwrap();
    assert!(matches!(
        result,
        Ok(Err(SessionError::Failure(TerminalError::HeartbeatTimeout)))
    ));
}

#[test]
fn polling_and_upgrade_share_security_and_replace_protocol_parameters() {
    for (source, http, ws) in [("ws", "http", "ws"), ("wss", "https", "wss")] {
        let url = Url::parse(&format!(
            "{source}://host:8443/path/?a=1&sid=old&EIO=3&transport=x&a=2#local"
        ))
        .unwrap();
        assert_eq!(
            Transport::Polling.url(&url, None).unwrap().as_str(),
            format!("{http}://host:8443/path/?a=1&a=2&EIO=4&transport=polling")
        );
        assert_eq!(
            Transport::WebSocket
                .url(&url, Some("s+1"))
                .unwrap()
                .as_str(),
            format!("{ws}://host:8443/path/?a=1&a=2&EIO=4&transport=websocket&sid=s%2B1")
        );
    }
}

#[tokio::test]
async fn close_drains_unread_frames_so_the_server_gets_every_packet() {
    let (engine, server) = serve(handshake_packet(60_000, 60_000)).await;
    let engine = engine.unwrap();
    let (mut sink, mut stream) = server.split();
    // Never read by the client, so the reader stalls and frames pile up
    // unread in the socket.
    let flood = tokio::spawn(async move {
        let frame = Frame::text(format!("4{}", "y".repeat(16 * 1024)));
        loop {
            if let Err(error) = sink.send(frame.clone()).await {
                return error;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let message = message("x", Vec::new());
    engine.client_tx.send(message).await.unwrap();
    let close = tokio::spawn(engine.close());
    // Let a reset, if any, arrive before the server reads.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(next(&mut stream).await.unwrap(), Frame::text("4x"));
    assert_eq!(next(&mut stream).await.unwrap(), Frame::text("1"));
    expect_close(&mut stream).await.unwrap();
    let error = flood.await.unwrap();
    assert!(
        !matches!(error, tungstenite::Error::Io(_)),
        "the client should close without a reset: {error}"
    );
    close.await.unwrap();
}

#[tokio::test]
async fn a_session_that_ends_otherwise_still_sends_a_close_frame() {
    for close in [Frame::Close(None), Frame::text("1")] {
        let (engine, mut server) = serve(handshake_packet(60_000, 60_000)).await;
        server.send(close).await.unwrap();
        assert!(matches!(engine.unwrap().task.await, Ok(Ok(()))));
        assert!(matches!(next(&mut server).await.unwrap(), Frame::Close(_)));
    }

    let (engine, mut server) = serve(handshake_packet(20, 20)).await;
    assert!(matches!(
        engine.unwrap().task.await,
        Ok(Err(SessionError::Failure(TerminalError::HeartbeatTimeout)))
    ));
    assert!(matches!(next(&mut server).await.unwrap(), Frame::Close(_)));
}
