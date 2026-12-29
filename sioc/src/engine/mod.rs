//! Engine.IO protocol revision 4, following engine.io-client's `Socket`.
//!
//! [`open`] completes the handshake and spawns one session task. Its loop asks
//! [`session::Session`] what to wait for. The ping deadline goes on while a
//! message waits for room at the manager, and a ping behind that message cannot
//! move it.
//!
//! The session ends when the server closes it, or once Close is out because the
//! manager dropped its sender. The manager sees the task end and drains the
//! messages that the engine delivered.

pub(crate) mod io;
pub(crate) mod packet;
mod polling;
pub(crate) mod session;
mod websocket;

use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use tokio::sync::{mpsc, watch};
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, vstd::prelude::*};

use self::io::{Http, Ports, Task};
use self::session::Session;
pub use self::websocket::WebSocketStream;
pub(crate) use self::websocket::{Connector, connect};
use crate::error::SessionError;

/// How long a session may take to close before it is aborted, like the
/// `closeTimeout` of `ws`. A socket that accepts no writes, or a
/// polling server that never answers, would otherwise hold the close open.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// The transport a session starts with, like the `transports` option.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// HTTP long-polling, upgraded to WebSocket when the server offers it.
    /// A GET response with more than 65,536 packets fails the handshake or
    /// ends the session. The client rejects the whole response.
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
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct ClientMessage {
    pub text: String,
    pub attachments: Vec<Bytes>,
    /// Asks the engine to report this id through [`Engine::receipts`] once
    /// the server has processed the message. Ids only increase.
    pub receipt: Option<u64>,
}

#[cfg(verus_only)]
verus! {

impl ClientMessage {
    #[verifier::type_invariant]
    pub(crate) open spec fn bounded(self) -> bool {
        self.attachments@.len() <= crate::binary::MAX_ATTACHMENTS
    }
}

} // verus!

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
    /// Drops the channels, so the session sends Close.
    #[cfg_attr(verus_only, verus_spec(task => ensures task == self.task))]
    fn hang_up(self) -> Task {
        self.task
    }

    /// Hangs up, and aborts the session if it has not ended after
    /// [`CLOSE_TIMEOUT`]. A panic of the session goes on.
    #[cfg_attr(verus_only, verus_verify)]
    pub async fn close(self) {
        let mut task = self.hang_up();
        match tokio::time::timeout(CLOSE_TIMEOUT, &mut task).await {
            // Nobody waits for a session that is closing, so how it failed
            // changes nothing.
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                io::stopped(error);
            }
            Err(_) => {
                let error = SessionError::Transport(ErrorKind::TimedOut);
                io::warn("engine close timed out", &error, None);
            }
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
    let ports = Ports {
        server_tx,
        client_rx,
        receipts_tx,
        timer: Box::pin(tokio::time::sleep(Duration::from_millis(0))),
    };
    let task = match transport {
        Transport::Polling => {
            let (handshake, unread) = polling::handshake(&config).await?;
            let http = Http::new(&config, &handshake.sid)?;
            let session = polling::run(config, http, handshake, unread, ports);
            io::spawn(transport, session)
        }
        Transport::WebSocket => {
            let (socket, handshake) = websocket::handshake(&config).await?;
            let session = Session::new(&handshake);
            io::spawn(transport, websocket::run(socket, session, ports))
        }
    };
    Ok(Engine {
        client_tx,
        server_rx,
        receipts,
        task,
    })
}

#[cfg(test)]
mod tests;
