//! The engine over a local WebSocket server.

use futures_util::{FutureExt, SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{self, Message as Frame};
use tokio_util::task::AbortOnDropHandle;

use super::io::Streamed;
use super::packet::Handshake;
use super::session::Wants;
use super::*;
use crate::error::SessionError;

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

pub(super) fn config(url: &str, capacity: usize) -> Arc<Config> {
    Arc::new(Config {
        url: Url::parse(url).unwrap(),
        http: reqwest::Client::builder().no_proxy().build().unwrap(),
        connector: Connector(Box::new(|url| connect(url).boxed())),
        transport: Transport::WebSocket,
        capacity,
    })
}

/// Connects an engine to a server that answers the handshake with `first`.
async fn serve(first: String) -> (Result<Engine, SessionError>, Server) {
    serve_with(first, 4).await
}

async fn serve_with(first: String, capacity: usize) -> (Result<Engine, SessionError>, Server) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/socket.io/", listener.local_addr().unwrap());
    let config = config(&url, capacity);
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
    // Bypass tungstenite's pending automatic Pong. The following message
    // proves that the engine has read the unrelated Pong before we check.
    use tokio::io::AsyncWriteExt;
    server
        .get_mut()
        .write_all(b"\x8a\x0812345678\x81\x024x")
        .await
        .unwrap();
    assert_eq!(
        engine.server_rx.recv().await,
        Some(ServerMessage::Text("x".into()))
    );
    assert_eq!(*engine.receipts.borrow(), 0);
    let (receipt, _) = tokio::join!(engine.receipts.wait_for(|id| *id > 0), server.flush());
    assert_eq!(*receipt.unwrap(), 7);

    engine.receipts.borrow_and_update();
    server
        .send(Frame::Pong(7_u64.to_be_bytes().to_vec().into()))
        .await
        .unwrap();
    server.send(Frame::text("4y")).await.unwrap();
    assert_eq!(
        engine.server_rx.recv().await,
        Some(ServerMessage::Text("y".into()))
    );
    assert!(!engine.receipts.has_changed().unwrap());

    let close = tokio::spawn(engine.close());
    assert_eq!(next(&mut server).await.unwrap(), Frame::text("1"));
    expect_close(&mut server).await.unwrap();
    close.await.unwrap();
}

#[tokio::test]
async fn the_queues_hold_as_much_as_configured() {
    let (engine, _server) = serve_with(handshake_packet(60_000, 60_000), 3).await;
    let engine = engine.unwrap();
    assert_eq!(engine.client_tx.max_capacity(), 3);
    assert_eq!(engine.server_rx.max_capacity(), 3);
}

#[tokio::test]
async fn the_handshake_needs_an_open_packet() {
    let (engine, _server) = serve("4hello".into()).await;
    assert!(matches!(engine, Err(SessionError::Protocol(_))));
}

#[tokio::test]
async fn an_upgrade_needs_the_answer_to_its_probe() {
    for (answer, upgrades) in [("3probe", true), ("3", false), ("2probe", false)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut server = tokio_tungstenite::accept_async(tcp).await.unwrap();
            assert_eq!(next(&mut server).await.unwrap(), Frame::text("2probe"));
            server.send(Frame::text(answer)).await.unwrap();
        };
        let config = config(&url, 1);
        let (probe, ()) = tokio::join!(websocket::probe(&config, "s"), server);
        assert_eq!(probe.is_ok(), upgrades, "{answer}");
    }
}

/// The second message waits for room when the heartbeat ends the session.
#[tokio::test]
async fn a_failed_websocket_hands_over_all_it_read() {
    let (engine, mut server) = serve_with(handshake_packet(300, 0), 1).await;
    let mut engine = engine.unwrap();
    server.send(Frame::text("4first")).await.unwrap();
    server.send(Frame::text("4second")).await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), engine.client_tx.closed());
    ended.await.expect("the session goes on");
    for text in ["first", "second"] {
        let message = engine.server_rx.recv().await;
        assert_eq!(message, Some(ServerMessage::Text(text.into())));
    }
    assert_eq!(engine.server_rx.recv().await, None);
    assert!(matches!(
        engine.task.await,
        Ok(Err(SessionError::HeartbeatTimeout))
    ));
}

/// `ws` sends a message as one frame, whatever its size.
#[tokio::test]
async fn a_websocket_frame_may_be_as_large_as_a_message() {
    let (engine, mut server) = serve(handshake_packet(60_000, 60_000)).await;
    let mut engine = engine.unwrap();
    for (len, fits) in [(io::MAX_BODY, true), (io::MAX_BODY + 1, false)] {
        let data = Bytes::from(vec![0; len]);
        let send = server.send(Frame::Binary(data.clone()));
        // Sending fails once the client gives up.
        let (_, message) = tokio::join!(send, engine.server_rx.recv());
        assert!(message == fits.then_some(ServerMessage::Binary(data)));
    }
    let error = engine.task.await.unwrap().unwrap_err();
    assert_eq!(error, SessionError::Protocol("WebSocket message too large"));
}

/// The server may close the connection while the client still sends.
#[test]
fn sending_to_a_server_that_closed_is_no_protocol_error() {
    use tungstenite::Error;
    use tungstenite::error::ProtocolError;

    for (error, reason) in [
        (Error::ConnectionClosed, SessionError::PeerClosed),
        (Error::AlreadyClosed, SessionError::PeerClosed),
        (
            Error::Protocol(ProtocolError::SendAfterClosing),
            SessionError::PeerClosed,
        ),
        (
            Error::Protocol(ProtocolError::ReceivedAfterClosing),
            SessionError::Protocol("invalid WebSocket traffic"),
        ),
        (
            std::io::Error::from(std::io::ErrorKind::ConnectionReset).into(),
            SessionError::Transport(std::io::ErrorKind::ConnectionReset),
        ),
    ] {
        assert_eq!(SessionError::from(error), reason);
    }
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
    // The documentation of the client names this limit.
    assert_eq!(start.elapsed(), Duration::from_secs(30));
    tokio::task::yield_now().await;
    assert!(abort.is_finished());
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
    assert!(matches!(result, Ok(Err(SessionError::HeartbeatTimeout))));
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
    // Never read by the client, so reads stall and frames pile up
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
        assert!(matches!(
            engine.unwrap().task.await,
            Ok(Err(SessionError::PeerClosed))
        ));
        assert!(matches!(next(&mut server).await.unwrap(), Frame::Close(_)));
    }

    let (engine, mut server) = serve(handshake_packet(20, 20)).await;
    assert!(matches!(
        engine.unwrap().task.await,
        Ok(Err(SessionError::HeartbeatTimeout))
    ));
    assert!(matches!(next(&mut server).await.unwrap(), Frame::Close(_)));
}

/// A direction that is always ready must not hold up the other one.
#[tokio::test]
async fn the_directions_of_a_websocket_take_turns() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let config = config(&url, 1);
    let server = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut server = tokio_tungstenite::accept_async(tcp).await.unwrap();
        for _ in 0..8 {
            server.feed(Frame::text("4x")).await.unwrap();
        }
        server.flush().await.unwrap();
        server
    };
    let (socket, _server) = tokio::join!(io::open(&config.connector, config.url.clone()), server);
    let mut socket = socket.unwrap();
    // The other frames arrive with the first one, and a flush is always done.
    socket.ask().await.unwrap().unwrap();

    let (server_tx, _server_rx) = mpsc::channel(1);
    let (_client_tx, client_rx) = mpsc::channel(1);
    let mut ports = Ports {
        server_tx,
        client_rx,
        receipts_tx: watch::channel(0).0,
        timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
    };
    let wants = Wants {
        room: false,
        take: false,
        send: false,
        until: None,
    };
    let mut reads = Vec::new();
    for _ in 0..6 {
        let streamed = socket.next(&mut ports, &wants, true).await;
        reads.push(matches!(streamed, Streamed::Frame(_)));
    }
    assert!(reads.windows(2).all(|two| two[0] != two[1]), "{reads:?}");

    // Reads pause while a packet waits for room (A7).
    let wants = Wants {
        room: true,
        ..wants
    };
    let _full = ports.server_tx.clone().try_reserve_owned().unwrap();
    for _ in 0..4 {
        let streamed = socket.next(&mut ports, &wants, true).await;
        assert!(matches!(streamed, Streamed::Ready(Ok(()))));
    }
}

/// Reads that never wait use up Tokio's budget for the task each time, and the
/// other direction must still get its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_flood_from_the_server_does_not_hold_up_writes() {
    let (engine, server) = serve_with(handshake_packet(60_000, 60_000), 4096).await;
    let Engine {
        client_tx,
        mut server_rx,
        task: _task,
        ..
    } = engine.unwrap();
    let (mut sink, mut source) = server.split();
    let flood = async {
        while sink.feed(Frame::text("4x")).await.is_ok() {}
        panic!("the session ended");
    };
    let drain = async {
        while server_rx.recv().await.is_some() {}
        panic!("the session ended");
    };
    let write = async {
        for _ in 0..100 {
            client_tx.send(message("y", vec![])).await.unwrap();
            assert_eq!(next(&mut source).await.unwrap(), Frame::text("4y"));
        }
    };
    tokio::select! {
        () = flood => {}
        () = drain => {}
        done = tokio::time::timeout(Duration::from_secs(5), write) => done.unwrap(),
    }
}
