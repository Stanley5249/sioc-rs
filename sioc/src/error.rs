//! Error types. Each fallible call returns its own type, and [`enum@Error`]
//! gathers them for applications that want one.
//!
//! The client logs connection attempts. A [`CloseReason`] tells why a
//! namespace ended.

use std::error::Error as _;
use std::io;

use bytestring::ByteString;
use thiserror::Error;
pub use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::oneshot;
use tokio::time::error::Elapsed;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::error::ProtocolError;

use crate::packet::ConnectError;

/// Shorthand result type defaulting to [`enum@Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Any error of the public API.
#[derive(Debug, Error)]
#[error(transparent)]
#[non_exhaustive]
pub enum Error {
    /// From [`ClientBuilder::open`](crate::client::ClientBuilder::open).
    Url(#[from] url::ParseError),
    /// From a [`SocketSender`](crate::client::SocketSender) or
    /// [`SocketBuilder`](crate::client::SocketBuilder).
    Socket(#[from] SocketError),
    /// From converting a [`DynEvent`](crate::packet::DynEvent).
    Event(#[from] EventError),
    /// From waiting for an acknowledgement.
    Ack(#[from] AckError),
    /// From a function of [`payload`](crate::payload).
    Payload(#[from] PayloadError),
    /// From [`Placeholder::get`](crate::binary::Placeholder::get).
    Attachments(#[from] AttachmentsError),
    /// From [`closed`](crate::client::SocketSender::closed), for an application
    /// that treats the end of a namespace as an error.
    Closed(#[from] CloseReason),
}

/// A payload that failed to serialize or deserialize, with the path to the
/// failing field. The message can quote the value there, so take care where
/// you log it.
#[derive(Debug, Error)]
#[error("invalid payload for `{type_name}`: {error}")]
pub struct PayloadError {
    event: Option<&'static str>,
    type_name: &'static str,
    error: serde_path_to_error::Error<serde_json::Error>,
}

impl PayloadError {
    pub(crate) fn new<T>(
        event: Option<&'static str>,
        error: serde_path_to_error::Error<serde_json::Error>,
    ) -> Self {
        Self {
            event,
            type_name: std::any::type_name::<T>(),
            error,
        }
    }
}

/// An error from opening or using a namespace.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SocketError {
    /// The namespace or the client has closed, or the connection that
    /// delivered the event an ack replies to has ended.
    #[error("socket closed")]
    Closed,
    /// The name violates the [namespace rules](crate::client::SocketBuilder::namespace).
    #[error("a namespace starts with `/` and has no `,`, `?` or U+001E")]
    InvalidNamespace,
    /// Live handles already hold this namespace.
    #[error("namespace `{ns}` is already open")]
    NamespaceConflict {
        /// The namespace.
        ns: ByteString,
    },
    /// The auth payload is not a JSON object, which the server would answer
    /// by closing the whole connection.
    #[error("auth payload is not a JSON object")]
    Auth,
    /// An event must be a JSON array that starts with a name which Socket.IO
    /// does not reserve, and an ack must be a JSON array, with a valid index
    /// in each placeholder if it has attachments. The server closes the whole
    /// connection on anything else. Holds the broken rule.
    #[error("invalid payload: {0}")]
    InvalidPayload(&'static str),
    /// A binary packet has no attachments or more than
    /// [`MAX_ATTACHMENTS`](crate::binary::MAX_ATTACHMENTS).
    #[error("{count} attachments, but a binary packet has 1 to {max}", max = crate::binary::MAX_ATTACHMENTS)]
    AttachmentCount {
        /// The number of attachments.
        count: usize,
    },
    /// A payload failed to serialize.
    #[error(transparent)]
    Payload(#[from] PayloadError),
}

/// An event that does not match the typed event it converts into.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EventError {
    /// The payload failed to deserialize.
    #[error(transparent)]
    Payload(#[from] PayloadError),
    /// No variant of a router takes an event of this name.
    #[error("unknown event `{0}`")]
    UnknownEvent(String),
    /// The type of this event expects an ack, but the server sent no ack id.
    #[error("event `{0}` has no ack id, but its type declares an ack")]
    MissingAckId(&'static str),
    /// The type of this event expects no ack, but the server sent an ack id.
    #[error("event `{0}` has an ack id, but its type declares no ack")]
    UnexpectedAckId(&'static str),
    /// The attachments do not match the type's binary policy.
    #[error("event `{event}`: {error}")]
    Attachments {
        /// The event name.
        event: &'static str,
        /// The mismatch.
        error: AttachmentsError,
    },
}

impl EventError {
    /// Returns the name of the event, or `None` if the payload has none.
    #[must_use]
    pub fn event(&self) -> Option<&str> {
        match self {
            Self::Payload(error) => error.event,
            Self::UnknownEvent(event) => Some(event),
            Self::MissingAckId(event)
            | Self::UnexpectedAckId(event)
            | Self::Attachments { event, .. } => Some(event),
        }
    }
}

/// An error from waiting for an acknowledgement.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AckError {
    /// The namespace ended before the event left, so emitting it again cannot
    /// repeat it.
    #[error("the event was not sent")]
    NotSent,
    /// The connection or the namespace ended before the server answered. The
    /// server may have handled the event.
    #[error("the connection ended before the ack arrived")]
    Lost,
    /// The deadline passed before the server answered. The event may still
    /// arrive.
    #[error("ack timed out")]
    Timeout(#[from] Elapsed),
    /// The payload failed to deserialize.
    #[error(transparent)]
    Payload(#[from] PayloadError),
    /// The attachments do not match the type's binary policy.
    #[error(transparent)]
    Attachments(#[from] AttachmentsError),
}

/// Attachments that do not match a type's binary policy.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AttachmentsError {
    /// The type expects attachments, but the packet has none.
    #[error("attachments are missing")]
    Missing,
    /// The type expects no attachments, but the packet has some.
    #[error("attachments are unexpected")]
    Unexpected,
    /// A placeholder points past the attachments.
    #[error("attachment slot {slot} is outside {count} attachments")]
    InvalidSlot {
        /// The zero-based slot.
        slot: usize,
        /// The number of attachments.
        count: usize,
    },
}

impl From<oneshot::error::RecvError> for AckError {
    fn from(_: oneshot::error::RecvError) -> Self {
        Self::Lost
    }
}

/// Why a namespace ended.
#[derive(Clone, Debug, Error)]
#[non_exhaustive]
pub enum CloseReason {
    /// This client disconnected, dropped every sender or stopped its runtime.
    #[error("disconnected by this client")]
    Local,
    /// The server disconnected the namespace.
    #[error("disconnected by the server")]
    Server,
    /// The server refused the namespace.
    #[error("refused by the server: {0}")]
    Refused(ConnectError),
    /// The connection failed and no attempt was left.
    #[error("connection failed: {0}")]
    Connection(SessionError),
}

/// Why a connection failed. It never holds the text of a backend error, which
/// can include URLs, headers or fragments of a payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum SessionError {
    /// HTTP status from polling or the WebSocket handshake.
    #[error("HTTP status {0}")]
    HttpStatus(u16),
    /// The connection could not be established or the transport failed.
    #[error("transport failure: {0}")]
    Transport(io::ErrorKind),
    /// The peer broke this rule of the protocol.
    #[error("protocol error: {0}")]
    Protocol(&'static str),
    /// The Engine.IO handshake exceeded the configured timeout.
    #[error("handshake timed out")]
    HandshakeTimeout,
    /// The server missed its ping deadline.
    #[error("heartbeat timed out")]
    HeartbeatTimeout,
    /// The peer ended the session.
    #[error("the server closed the session")]
    PeerClosed,
}

impl From<tungstenite::Error> for SessionError {
    fn from(error: tungstenite::Error) -> Self {
        match error {
            tungstenite::Error::Http(answer) => Self::HttpStatus(answer.status().as_u16()),
            tungstenite::Error::ConnectionClosed
            | tungstenite::Error::AlreadyClosed
            | tungstenite::Error::Protocol(ProtocolError::SendAfterClosing) => Self::PeerClosed,
            tungstenite::Error::Protocol(_) => Self::Protocol("invalid WebSocket traffic"),
            tungstenite::Error::Utf8(_) => Self::Protocol("invalid UTF-8 in a text frame"),
            tungstenite::Error::Capacity(_) => Self::Protocol("WebSocket message too large"),
            tungstenite::Error::Io(error) => Self::Transport(error.kind()),
            _ => Self::Transport(io::ErrorKind::Other),
        }
    }
}

impl From<reqwest::Error> for SessionError {
    fn from(error: reqwest::Error) -> Self {
        let kind = std::iter::successors(error.source(), |error| (*error).source())
            .find_map(|error| error.downcast_ref::<io::Error>())
            .map_or(io::ErrorKind::Other, io::Error::kind);
        Self::Transport(kind)
    }
}

impl From<serde_json::Error> for SessionError {
    fn from(_: serde_json::Error) -> Self {
        Self::Protocol("invalid packet JSON")
    }
}

#[cfg(test)]
mod tests {
    use super::SessionError;

    #[test]
    fn connection_errors_discard_backend_data_before_logging() {
        let json = serde_json::from_str::<u32>(r#""secret""#).unwrap_err();
        let ws = tokio_tungstenite::tungstenite::Error::Io(std::io::Error::other("secret"));
        for error in [SessionError::from(json), SessionError::from(ws)] {
            assert!(!format!("{error} {error:?}").contains("secret"));
        }
    }
}
