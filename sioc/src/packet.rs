//! The packets that a namespace sends and receives, with binary attachments
//! already reassembled.

use bytes::Bytes;
use bytestring::ByteString;
use serde::Deserialize;
use serde_json::{Map, Value};
use thiserror::Error;
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::ack::AckSender;

/// The server's payload that confirms a namespace connection.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize)]
pub struct Connect {
    /// The socket id, new for each connection.
    pub sid: ByteString,
    /// Other fields of the payload.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The server's payload that refuses a namespace connection.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Error, Deserialize)]
#[error("{message}")]
#[serde(from = "Refusal")]
pub struct ConnectError {
    /// The reason, empty if the server sent none.
    pub message: ByteString,
    /// Other fields of the payload, like the `data` of a middleware error.
    pub extra: Map<String, Value>,
}

/// Like socket.io-parser, accepts a bare string, which python-socketio sends
/// for an unknown namespace. Failing here would end every namespace.
#[derive(Deserialize)]
#[serde(untagged)]
enum Refusal {
    Text(ByteString),
    Object {
        #[serde(default)]
        message: ByteString,
        #[serde(flatten)]
        extra: Map<String, Value>,
    },
}

impl From<Refusal> for ConnectError {
    fn from(refusal: Refusal) -> Self {
        let (message, extra) = match refusal {
            Refusal::Text(message) => (message, Map::new()),
            Refusal::Object { message, extra } => (message, extra),
        };
        Self { message, extra }
    }
}

/// A received event before its conversion into a typed event.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DynEvent {
    /// The JSON array of the event name and arguments.
    pub payload: ByteString,
    /// The ack id, if the server expects a reply.
    pub id: Option<DynAckId>,
    /// The binary attachments.
    pub attachments: Vec<Bytes>,
}

impl DynEvent {
    /// Creates an event without attachments, for tests. A reply to its ack id
    /// fails, because the id belongs to no connection.
    pub fn new(payload: impl Into<ByteString>, id: Option<u64>) -> Self {
        Self {
            payload: payload.into(),
            id: id.map(DynAckId::new),
            attachments: Vec::new(),
        }
    }
}

/// The ack id of a received event, before
/// [`AckMarker::parse`](crate::marker::AckMarker::parse) types it.
///
/// It remembers the namespace connection that delivered the event, because a
/// server may count ack ids per connection, so a reply on a later connection
/// could answer a different request.
#[derive(Clone, PartialEq, Eq, Hash)]
#[cfg_attr(verus_only, verus_verify)]
pub struct DynAckId {
    pub(crate) id: u64,
    /// The connection that delivered the event, 0 for an id from
    /// [`DynEvent::new`].
    pub(crate) connection: u64,
}

impl std::fmt::Debug for DynAckId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("DynAckId").field(&self.id).finish()
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl DynAckId {
    /// An id that belongs to no connection yet.
    #[cfg_attr(verus_only, verus_spec(out => ensures out.id == id && out.connection == 0))]
    pub(crate) fn new(id: u64) -> Self {
        Self { id, connection: 0 }
    }

    /// Returns the id on the wire.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.id
    }
}

/// A received acknowledgement before its conversion into a typed one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DynAck {
    /// The JSON array of the ack arguments.
    pub payload: ByteString,
    /// The binary attachments.
    pub attachments: Vec<Bytes>,
}

/// A packet from the server to one namespace.
///
/// A reconnection shows up as another [`Connect`](Self::Connect) with a new
/// `sid`. The end of the namespace is not a packet but a
/// [`CloseReason`](crate::error::CloseReason).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ServerPacket {
    /// The server confirmed the namespace.
    Connect(Connect),
    /// An event.
    Event(DynEvent),
}

/// A packet for [`SocketSender::send`](crate::client::SocketSender::send),
/// when the typed methods do not fit.
#[derive(Debug)]
pub enum ClientPacket {
    /// An event.
    Event {
        /// The JSON array of the event name and arguments.
        payload: ByteString,
        /// Receives the server's ack, if the event asks for one.
        ack_tx: Option<AckSender>,
        /// The binary attachments.
        attachments: Vec<Bytes>,
    },
    /// A reply to a received event.
    Ack {
        /// The JSON array of the ack arguments.
        payload: ByteString,
        /// The ack id of the event.
        id: DynAckId,
        /// The binary attachments.
        attachments: Vec<Bytes>,
    },
}
