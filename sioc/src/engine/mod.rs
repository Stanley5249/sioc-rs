//! Engine.IO protocol revision 4, following engine.io-client's `Socket`.
//!
//! [`open`] completes the handshake and spawns one session task. Its reader
//! and writer run independently. The reader enforces the ping deadline even
//! while it waits for room in the manager channel. A ping behind an unread
//! message cannot reset the deadline.
//!
//! Either loop can end the session. The reader stops at Close or EOF. The
//! writer flushes accepted packets and sends Close when the manager drops
//! its sender. The manager observes task completion and drains the messages
//! the reader delivered.

mod packet;
mod polling;
mod websocket;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;
use url::Url;

use self::packet::{Handshake, Packet};
pub use self::websocket::{WebSocketConnector, WebSocketStream};
use crate::error::{ConnectionError, TerminalError};

/// How long a closing session may take to send Close before it is aborted,
/// like the `closeTimeout` of `ws`. A socket that accepts no writes, or a
/// polling server that never answers, would otherwise hold the close open.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// The transport a session starts with, like the `transports` option.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// HTTP long-polling, upgraded to WebSocket when the server offers it.
    #[default]
    Polling,
    /// WebSocket from the start.
    WebSocket,
}

impl Transport {
    /// Like `createTransport`, the transport chooses the scheme and owns
    /// the protocol query parameters. Only an upgrade starts with a sid.
    fn url(self, base: &Url, sid: Option<&str>) -> Result<Url, ConnectionError> {
        let secure = match base.scheme() {
            "http" | "ws" => false,
            "https" | "wss" => true,
            _ => return Err(ConnectionError::Protocol("unsupported server URL scheme")),
        };
        let (scheme, transport) = match self {
            Self::Polling => (if secure { "https" } else { "http" }, "polling"),
            Self::WebSocket => (if secure { "wss" } else { "ws" }, "websocket"),
        };
        let mut url = base.clone();
        url.set_scheme(scheme)
            .map_err(|()| ConnectionError::Protocol("invalid server URL"))?;
        url.set_fragment(None);
        let reserved = |key: &str| matches!(key, "EIO" | "transport" | "sid");
        if base.query_pairs().any(|(key, _)| reserved(&key)) {
            url.query_pairs_mut()
                .clear()
                .extend_pairs(base.query_pairs().filter(|(key, _)| !reserved(key)));
        }
        url.query_pairs_mut()
            .append_pair("EIO", "4")
            .append_pair("transport", transport);
        if let Some(sid) = sid {
            url.query_pairs_mut().append_pair("sid", sid);
        }
        Ok(url)
    }
}

/// A message from the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServerMessage {
    Text(ByteString),
    Binary(Bytes),
}

/// A Socket.IO header and its attachments share one queue slot so no other
/// Socket.IO packet can interrupt the sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClientMessage {
    pub text: String,
    pub attachments: Vec<Bytes>,
}

pub(crate) struct Config<C> {
    pub url: Url,
    pub http: reqwest::Client,
    pub connector: C,
    pub transport: Transport,
    /// Slots of each channel between the engine and the manager.
    pub capacity: usize,
}

/// One open session.
pub(crate) struct Engine {
    pub client_tx: mpsc::Sender<ClientMessage>,
    pub server_rx: mpsc::Receiver<ServerMessage>,
    pub task: AbortOnDropHandle<Result<(), ConnectionError>>,
}

impl Engine {
    /// Drops the channels, so the writer sends Close, and aborts the session
    /// if it has not ended after [`CLOSE_TIMEOUT`].
    pub fn close(self) -> impl Future<Output = ()> + Send + 'static {
        let Self { mut task, .. } = self;
        async move {
            if tokio::time::timeout(CLOSE_TIMEOUT, &mut task)
                .await
                .is_err()
            {
                tracing::warn!("engine close timed out");
            }
        }
    }
}

/// Opens a session, like the `Socket` constructor up to the `"open"` event.
pub(crate) async fn open<C: WebSocketConnector>(
    config: Arc<Config<C>>,
) -> Result<Engine, ConnectionError> {
    let (client_tx, client_rx) = mpsc::channel(config.capacity);
    let (server_tx, server_rx) = mpsc::channel(config.capacity);
    let span = tracing::debug_span!("engine", transport = ?config.transport);
    let task = match config.transport {
        Transport::Polling => {
            let (url, handshake, rest) = polling::handshake(&config).await?;
            let io = channels(&handshake, server_tx, client_rx);
            tokio::spawn(polling::run(config, url, handshake, rest, io).instrument(span))
        }
        Transport::WebSocket => {
            let (stream, handshake) = websocket::handshake(&config).await?;
            let (reader, writer) = channels(&handshake, server_tx, client_rx);
            let session = websocket::run(stream, false, reader, writer);
            tokio::spawn(session.instrument(span))
        }
    };
    Ok(Engine {
        client_tx,
        server_rx,
        task: AbortOnDropHandle::new(task),
    })
}

/// Both transports use the same channels and heartbeat across an upgrade.
fn channels(
    handshake: &Handshake,
    server_tx: mpsc::Sender<ServerMessage>,
    client_rx: mpsc::Receiver<ClientMessage>,
) -> (Reader, Writer) {
    // The server needs one pong per window. Keep the first unsent pong.
    let (pong_tx, pong_rx) = mpsc::channel(1);
    let reader = Reader {
        server_tx,
        pong_tx,
        heartbeat: Heartbeat::new(handshake),
    };
    let writer = Writer { client_rx, pong_rx };
    (reader, writer)
}

struct Reader {
    server_tx: mpsc::Sender<ServerMessage>,
    pong_tx: mpsc::Sender<ByteString>,
    heartbeat: Heartbeat,
}

impl Reader {
    /// Handles one server packet, like `Socket._onPacket`, and returns `false`
    /// at Close. Packets out of place are ignored, like the JS client does.
    async fn on_packet(&mut self, packet: Packet) -> Result<bool, ConnectionError> {
        let (kind, len) = packet.describe();
        tracing::trace!(kind, len, "received packet");
        let message = match packet {
            Packet::Message(text) => ServerMessage::Text(text),
            Packet::Binary(bytes) => ServerMessage::Binary(bytes),
            Packet::Ping(data) => {
                self.heartbeat.reset();
                let _ = self.pong_tx.try_send(data);
                return Ok(true);
            }
            Packet::Close => return Ok(false),
            Packet::Noop => return Ok(true),
            Packet::Open(_) | Packet::Pong(_) | Packet::Upgrade => {
                tracing::warn!(kind, "ignored out-of-place packet");
                return Ok(true);
            }
        };
        if self
            .heartbeat
            .limit(self.server_tx.send(message))
            .await?
            .is_err()
        {
            // The manager is gone, so the writer sends Close and ends the
            // session, which drops this future.
            std::future::pending::<()>().await;
        }
        Ok(true)
    }
}

struct Writer {
    client_rx: mpsc::Receiver<ClientMessage>,
    pong_rx: mpsc::Receiver<ByteString>,
}

impl Writer {
    /// Waits for the next packet to send and the attachments that follow it,
    /// pongs first, or `None` once the manager hung up. Cancel safe.
    async fn next(&mut self) -> Option<(Packet, Vec<Bytes>)> {
        tokio::select! {
            biased;
            Some(data) = self.pong_rx.recv() => Some((Packet::Pong(data), Vec::new())),
            message = self.client_rx.recv() => message.map(ClientMessage::split),
        }
    }

    /// Like [`next`](Self::next), without waiting.
    fn try_next(&mut self) -> Option<(Packet, Vec<Bytes>)> {
        match self.pong_rx.try_recv() {
            Ok(data) => Some((Packet::Pong(data), Vec::new())),
            Err(_) => self.client_rx.try_recv().ok().map(ClientMessage::split),
        }
    }
}

impl ClientMessage {
    fn split(self) -> (Packet, Vec<Bytes>) {
        (Packet::Message(self.text.into()), self.attachments)
    }
}

/// The ping deadline, like `_pingTimeoutTimer`.
struct Heartbeat {
    window: Duration,
    deadline: Instant,
}

impl Heartbeat {
    fn new(handshake: &Handshake) -> Self {
        let millis = handshake
            .ping_interval
            .saturating_add(handshake.ping_timeout);
        let mut heartbeat = Self {
            window: Duration::from_millis(millis),
            deadline: Instant::now(),
        };
        heartbeat.reset();
        heartbeat
    }

    fn reset(&mut self) {
        // A server may announce a window past what `Instant` can hold.
        const FAR: Duration = Duration::from_secs(86_400 * 365 * 30);
        let now = Instant::now();
        self.deadline = now.checked_add(self.window).unwrap_or(now + FAR);
    }

    async fn limit<F: Future>(&self, future: F) -> Result<F::Output, ConnectionError> {
        tokio::time::timeout_at(self.deadline, future)
            .await
            .map_err(|_| TerminalError::HeartbeatTimeout.into())
    }
}

#[cfg(test)]
mod tests;
