//! Error types. Each fallible call returns its own type, and [`enum@Error`]
//! gathers them for applications that want one.
//!
//! The client logs connection attempts. After the receiver ends, inspect
//! [`SocketReceiver::terminal_error`](crate::client::SocketReceiver::terminal_error).

use bytestring::ByteString;
use thiserror::Error;
use tokio::sync::oneshot;
use tokio::time::error::Elapsed;
use tokio_tungstenite::tungstenite;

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
}

/// A payload that failed to serialize or deserialize, with the path to the
/// failing field.
#[derive(Debug, Error)]
#[error("invalid payload for `{type_name}`: {source}")]
pub struct PayloadError {
    type_name: &'static str,
    source: serde_path_to_error::Error<serde_json::Error>,
}

impl PayloadError {
    pub(crate) fn new<T>(source: serde_path_to_error::Error<serde_json::Error>) -> Self {
        Self {
            type_name: std::any::type_name::<T>(),
            source,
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
    /// A namespace must start with `/` and contain neither a comma nor
    /// the Engine.IO polling separator U+001E.
    #[error("invalid namespace")]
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
    /// A binary packet has a malformed payload or an invalid placeholder.
    #[error("invalid binary payload or attachment index")]
    InvalidBinaryPayload,
    /// A binary packet has no attachments or more than
    /// [`MAX_ATTACHMENTS`](crate::binary::MAX_ATTACHMENTS).
    #[error("invalid attachment count: {count}")]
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
    /// The type expects an ack, but the server sent no ack id.
    #[error("ack id is missing")]
    MissingAckId,
    /// The type expects no ack, but the server sent an ack id.
    #[error("ack id is unexpected")]
    UnexpectedAckId,
    /// The attachments do not match the type's binary policy.
    #[error(transparent)]
    Attachments(#[from] AttachmentsError),
}

/// An error from waiting for an acknowledgement.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AckError {
    /// The namespace closed or the connection dropped before the server
    /// answered.
    #[error("socket closed before the ack arrived")]
    Closed(#[from] oneshot::error::RecvError),
    /// The deadline passed before the server answered.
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

/// The last connection failure when retries were disabled or exhausted.
/// A namespace refusal arrives separately as [`ServerPacket::ConnectError`](crate::packet::ServerPacket::ConnectError).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum TerminalError {
    /// HTTP status from polling or the WebSocket handshake.
    #[error("HTTP status {0}")]
    HttpStatus(u16),
    /// The connection could not be established or the transport failed.
    #[error("transport failure")]
    Transport,
    /// The peer sent an invalid packet or frame.
    #[error("protocol error")]
    Protocol,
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

/// Why [`SocketReceiver::try_recv`](crate::client::SocketReceiver::try_recv)
/// returned no packet.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
pub enum TryRecvError {
    /// No packet is ready yet.
    #[error("no packet is ready")]
    Empty,
    /// The receiver ended. Its
    /// [`terminal_error`](crate::client::SocketReceiver::terminal_error)
    /// tells whether a connection failure ended it.
    #[error("the receiver ended")]
    Disconnected,
}

/// Only static protocol details and sanitized failures reach the manager.
/// Backend errors can include URLs, headers or fragments of a payload.
#[derive(Debug, Error)]
pub(crate) enum ConnectionError {
    #[error(transparent)]
    Failure(#[from] TerminalError),
    #[error("protocol error: {0}")]
    Protocol(&'static str),
}

impl ConnectionError {
    pub(crate) fn summary(&self) -> TerminalError {
        match self {
            Self::Failure(error) => *error,
            Self::Protocol(_) => TerminalError::Protocol,
        }
    }
}

impl From<tungstenite::Error> for ConnectionError {
    fn from(error: tungstenite::Error) -> Self {
        match error {
            tungstenite::Error::Http(response) => {
                TerminalError::HttpStatus(response.status().as_u16())
            }
            tungstenite::Error::Protocol(_) | tungstenite::Error::Utf8(_) => {
                TerminalError::Protocol
            }
            _ => TerminalError::Transport,
        }
        .into()
    }
}

impl From<reqwest::Error> for ConnectionError {
    fn from(error: reqwest::Error) -> Self {
        error
            .status()
            .map_or(TerminalError::Transport, |status| {
                TerminalError::HttpStatus(status.as_u16())
            })
            .into()
    }
}

impl From<serde_json::Error> for ConnectionError {
    fn from(_: serde_json::Error) -> Self {
        Self::Protocol("invalid packet JSON")
    }
}

#[cfg(test)]
mod tests {
    use super::ConnectionError;

    #[test]
    fn connection_errors_discard_backend_data_before_logging() {
        let json = serde_json::from_str::<u32>(r#""secret""#).unwrap_err();
        let ws = tokio_tungstenite::tungstenite::Error::Io(std::io::Error::other("secret"));
        for error in [ConnectionError::from(json), ConnectionError::from(ws)] {
            assert!(!format!("{error} {error:?}").contains("secret"));
        }
    }
}
