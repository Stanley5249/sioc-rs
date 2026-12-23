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

pub(crate) mod io;
pub(crate) mod packet;
mod polling;
mod websocket;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, vstd::prelude::*};

use self::io::{Queue, Task};
use self::packet::{Handshake, Packet};
pub use self::websocket::WebSocketStream;
pub(crate) use self::websocket::{Connector, connect};
use crate::error::SessionError;

/// How long a closing session may take to send Close before it is aborted,
/// like the `closeTimeout` of `ws`. A socket that accepts no writes, or a
/// polling server that never answers, would otherwise hold the close open.
#[cfg_attr(verus_only, verus_verify(external_body))]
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

#[cfg_attr(verus_only, verus_verify)]
impl Transport {
    /// The scheme and the name of this transport for a server URL.
    #[cfg_attr(verus_only, verus_spec(out => ensures match out {
        Some((scheme, name)) => {
            &&& name@ == if self is Polling { "polling"@ } else { "websocket"@ }
            &&& scheme@ == match (self is Polling, is_secure(base@)) {
                (true, false) => "http"@,
                (true, true) => "https"@,
                (false, false) => "ws"@,
                (false, true) => "wss"@,
            }
            &&& is_secure(base@) || base@ == "http"@ || base@ == "ws"@
        },
        None => !is_secure(base@) && base@ != "http"@ && base@ != "ws"@,
    }))]
    fn names(self, base: &str) -> Option<(&'static str, &'static str)> {
        let secure = base == "https" || base == "wss";
        if !secure && base != "http" && base != "ws" {
            return None;
        }
        Some(match (self, secure) {
            (Self::Polling, false) => ("http", "polling"),
            (Self::Polling, true) => ("https", "polling"),
            (Self::WebSocket, false) => ("ws", "websocket"),
            (Self::WebSocket, true) => ("wss", "websocket"),
        })
    }

    /// Like `createTransport`, the transport chooses the scheme and owns the
    /// protocol query parameters. Only a new session has no `sid`.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    fn url(self, base: &Url, sid: Option<&str>) -> Option<Url> {
        let (scheme, transport) = self.names(base.scheme())?;
        let own = |key: &str| matches!(key, "EIO" | "transport" | "sid");
        let mut url = base.clone();
        url.set_fragment(None);
        url.query_pairs_mut()
            .clear()
            .extend_pairs(base.query_pairs().filter(|(key, _)| !own(key)))
            .extend_pairs([("EIO", "4"), ("transport", transport)])
            .extend_pairs(sid.map(|sid| ("sid", sid)));
        url.set_scheme(scheme).is_ok().then_some(url)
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
    /// Asks the engine to report this id through [`Engine::receipts`] once
    /// the server has processed the message. Ids only increase.
    pub receipt: Option<u64>,
}

pub(crate) struct Config {
    pub url: Url,
    pub http: reqwest::Client,
    pub connector: Connector,
    pub transport: Transport,
    /// Slots of each channel between the engine and the manager.
    pub capacity: usize,
}

#[cfg_attr(verus_only, verus_verify)]
impl Config {
    /// Where `transport` opens a session or continues `sid`.
    #[cfg_attr(verus_only, verus_verify)]
    fn url(&self, transport: Transport, sid: Option<&str>) -> Result<Url, SessionError> {
        let url = transport.url(&self.url, sid);
        url.ok_or(SessionError::Protocol("unsupported server URL scheme"))
    }
}

/// One open session.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Engine {
    pub client_tx: mpsc::Sender<ClientMessage>,
    pub server_rx: mpsc::Receiver<ServerMessage>,
    /// The latest receipt, which also covers every earlier one.
    pub receipts: watch::Receiver<u64>,
    pub task: Task,
}

#[cfg_attr(verus_only, verus_verify)]
impl Engine {
    /// Drops the channels, so the writer sends Close.
    #[cfg_attr(verus_only, verus_spec(task => ensures task == self.task))]
    fn hang_up(self) -> Task {
        self.task
    }

    /// Hangs up, and aborts the session if it has not ended after
    /// [`CLOSE_TIMEOUT`]. A panic of the session goes on.
    #[cfg_attr(verus_only, verus_verify)]
    pub async fn close(self) {
        let mut task = self.hang_up();
        match io::before(io::after(CLOSE_TIMEOUT), &mut task).await {
            // Nobody waits for a session that is closing, so how it failed
            // changes nothing.
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                io::stopped(error);
            }
            Err(error) => io::warn("engine close timed out", &error),
        }
    }
}

/// Opens a session, like the `Socket` constructor up to the `"open"` event.
#[cfg_attr(verus_only, verus_spec(requires 0 < config.capacity <= max_capacity()))]
pub(crate) async fn open(config: Arc<Config>) -> Result<Engine, SessionError> {
    let (client_tx, client_rx) = mpsc::channel(config.capacity);
    let (server_tx, server_rx) = mpsc::channel(config.capacity);
    let (receipts_tx, receipts) = watch::channel(0);
    let transport = config.transport;
    let task = match transport {
        Transport::Polling => {
            let (gets, posts, handshake, rest) = polling::handshake(&config).await?;
            let (reader, writer) = channels(&handshake, server_tx, client_rx, receipts_tx);
            let session = polling::run(config, gets, posts, handshake, rest, reader, writer);
            io::spawn(transport, session)
        }
        Transport::WebSocket => {
            let (sink, source, handshake) = websocket::handshake(&config).await?;
            let (reader, writer) = channels(&handshake, server_tx, client_rx, receipts_tx);
            let session = websocket::run(sink, source, false, reader, writer);
            io::spawn(transport, session)
        }
    };
    Ok(Engine {
        client_tx,
        server_rx,
        receipts,
        task,
    })
}

/// Both transports use the same channels and heartbeat across an upgrade.
#[cfg_attr(verus_only, verus_verify)]
fn channels(
    handshake: &Handshake,
    server_tx: mpsc::Sender<ServerMessage>,
    client_rx: mpsc::Receiver<ClientMessage>,
    receipts_tx: watch::Sender<u64>,
) -> (Reader, Writer) {
    let (pong_tx, pong_rx) = mpsc::channel(1);
    let reader = Reader {
        server_tx,
        pong_tx,
        heartbeat: Heartbeat::new(handshake),
    };
    let writer = Writer {
        queue: Queue { client_rx, pong_rx },
        receipts_tx,
    };
    (reader, writer)
}

#[cfg_attr(verus_only, verus_verify)]
struct Reader {
    server_tx: mpsc::Sender<ServerMessage>,
    pong_tx: mpsc::Sender<ByteString>,
    heartbeat: Heartbeat,
}

#[cfg(verus_only)]
verus! {

impl Reader {
    /// P5 and P6: `self` handled `packets` after `old`. Each message went to
    /// the manager, each ping asked for its pong, and nothing else moved the
    /// deadline.
    spec fn handled(self, old: Self, packets: Seq<Packet>) -> bool {
        &&& sent(self.server_tx) == sent(old.server_tx) + given(packets)
        &&& sent(self.pong_tx) == sent(old.pong_tx) + pongs(packets)
        &&& self.heartbeat.window == old.heartbeat.window
        &&& if pongs(packets).len() == 0 {
            self.heartbeat.deadline == old.heartbeat.deadline
        } else {
            renewed(self.heartbeat.deadline, self.heartbeat.window)
        }
    }

    /// Nothing happened yet.
    proof fn handled_none(self)
        ensures
            self.handled(self, seq![]),
    {
        assert(sent(self.server_tx) + given(seq![]) =~= sent(self.server_tx));
        assert(sent(self.pong_tx) + pongs(seq![]) =~= sent(self.pong_tx));
    }

    proof fn handled_more(self, mid: Self, old: Self, packets: Seq<Packet>, packet: Packet)
        requires
            mid.handled(old, packets),
            self.handled(mid, seq![packet]),
        ensures
            self.handled(old, packets.push(packet)),
    {
        reveal_with_fuel(given, 2);
        reveal_with_fuel(pongs, 2);
        assert(packets.push(packet).drop_last() =~= packets);
        assert(seq![packet].drop_last() =~= Seq::empty());
        assert(given(packets.push(packet)) =~= given(packets) + given(seq![packet]));
        assert(pongs(packets.push(packet)) =~= pongs(packets) + pongs(seq![packet]));
        assert(sent(self.server_tx) =~= sent(old.server_tx) + given(packets.push(packet)));
        assert(sent(self.pong_tx) =~= sent(old.pong_tx) + pongs(packets.push(packet)));
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl Reader {
    /// Handles one server packet, like `Socket._onPacket`, and returns `false`
    /// at Close. Packets out of place are ignored, like the JS client does.
    #[cfg_attr(verus_only, verus_spec(out =>
        ensures out is Ok ==> final(self).handled(*old(self), seq![packet]) && out->Ok_0 == !(packet is Close),
    ))]
    async fn on_packet(&mut self, packet: Packet) -> Result<bool, SessionError> {
        proof! {
            let (messages, asked) = (sent(self.server_tx), sent(self.pong_tx));
            reveal_with_fuel(given, 2);
            reveal_with_fuel(pongs, 2);
            assert(seq![packet].drop_last() =~= Seq::empty());
            assert(messages + given(seq![packet]) =~= match packet {
                Packet::Message(text) => messages.push(ServerMessage::Text(text)),
                Packet::Binary(bytes) => messages.push(ServerMessage::Binary(bytes)),
                _ => messages,
            });
            assert(asked + pongs(seq![packet]) =~= match packet {
                Packet::Ping(data) => asked.push(data),
                _ => asked,
            });
        }
        let (kind, _) = packet.describe();
        let message = match packet {
            Packet::Message(text) => ServerMessage::Text(text),
            Packet::Binary(bytes) => ServerMessage::Binary(bytes),
            Packet::Ping(data) => {
                self.heartbeat.reset();
                io::offer(&mut self.pong_tx, data);
                return Ok(true);
            }
            Packet::Close => return Ok(false),
            Packet::Noop => return Ok(true),
            Packet::Open(_) | Packet::Pong(_) | Packet::Upgrade => {
                io::ignored(kind);
                return Ok(true);
            }
        };
        let delivery = io::deliver(&mut self.server_tx, message);
        if !io::before(self.heartbeat.deadline, delivery).await? {
            std::future::pending::<()>().await;
        }
        Ok(true)
    }
}

#[cfg_attr(verus_only, verus_verify)]
struct Writer {
    queue: Queue,
    receipts_tx: watch::Sender<u64>,
}

/// The longest heartbeat window in milliseconds, 30 years. A server may
/// announce more than an `Instant` can hold.
#[cfg_attr(verus_only, verus_verify)]
const MAX_WINDOW: u64 = 30 * 365 * 86_400_000;

/// The ping deadline, like `_pingTimeoutTimer`.
#[cfg_attr(verus_only, verus_verify)]
struct Heartbeat {
    window: Duration,
    deadline: Instant,
}

#[cfg_attr(verus_only, verus_verify)]
impl Heartbeat {
    #[cfg_attr(verus_only, verus_spec(out => ensures renewed(out.deadline, out.window)))]
    fn new(handshake: &Handshake) -> Self {
        let mut millis = handshake
            .ping_interval
            .saturating_add(handshake.ping_timeout);
        if millis > MAX_WINDOW {
            millis = MAX_WINDOW;
        }
        let window = Duration::from_millis(millis);
        Self {
            window,
            deadline: io::after(window),
        }
    }

    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).window == old(self).window,
        renewed(final(self).deadline, final(self).window),
    ))]
    fn reset(&mut self) {
        self.deadline = io::after(self.window);
    }
}

#[cfg(test)]
mod tests;
