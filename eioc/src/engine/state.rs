//! The session rules, like the state of engine.io-client's `Socket`.

use std::time::Duration;

use bytestring::ByteString;
use tokio::time::Instant;

use crate::error::EngineError;
use crate::packet::{ClientMessage, Handshake, ServerMessage};
use crate::transport::{ClientFrame, ServerFrame};

/// How long the transport may take to send the Close packet before it is
/// dropped, like the `closeTimeout` of the `ws` package that engine.io-client
/// uses in Node.js. A socket that accepts no writes, or a polling server that
/// never answers, would otherwise hold the close open until TCP gives up.
pub const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// What the session can do, like `Socket.readyState`.
#[derive(Debug)]
enum SessionState {
    /// Waiting for the Open packet. The deadline is the handshake timeout,
    /// like the `timeout` option of socket.io-client's `Manager`.
    Opening { deadline: Option<Instant> },
    /// Running. The deadline ends the ping window, like `_pingTimeoutTimer`.
    Open {
        ping_window: Duration,
        deadline: Instant,
    },
    /// Over: frames are discarded and messages refused. The transport may
    /// still be sending the Close packet, and the deadline drops it after
    /// [`CLOSE_TIMEOUT`]. A failed deadline has dropped it already, so then
    /// there is none.
    Closed { deadline: Option<Instant> },
}

/// The Engine.IO session state, like engine.io-client's `Socket` without its
/// transport. Never awaits: the caller passes each input once the matching
/// channel permit is in hand, and sends the returned output on that permit.
#[derive(Debug)]
pub struct EngineCore {
    state: SessionState,
    /// The pong owed to the server's last ping. A later ping replaces it,
    /// because the server needs one pong within its window, not one per ping.
    /// JS writes each pong at once and never holds one.
    pong: Option<ByteString>,
}

impl EngineCore {
    /// Starts opening, like the `Socket` constructor.
    #[must_use]
    pub fn new(handshake_timeout: Option<Duration>, now: Instant) -> Self {
        Self {
            state: SessionState::Opening {
                deadline: handshake_timeout.map(|timeout| now + timeout),
            },
            pong: None,
        }
    }

    /// Handles one server frame, like `Socket._onPacket`, and returns the
    /// message to deliver. A valid frame out of place is ignored, like the JS
    /// client does, so a quirky server cannot end the session. After the
    /// session closed, frames are discarded.
    pub fn on_frame(&mut self, frame: ServerFrame, now: Instant) -> Option<ServerMessage> {
        let (packet, bytes) = frame.summary();
        tracing::trace!(packet, bytes, "received packet");

        match (&mut self.state, frame) {
            (SessionState::Opening { .. }, ServerFrame::Open(handshake)) => {
                tracing::debug!(sid = %handshake.sid, "received handshake");

                let ping_window = ping_window(&handshake);
                self.state = SessionState::Open {
                    ping_window,
                    deadline: now + ping_window,
                };

                Some(ServerMessage::Open(handshake))
            }
            (
                SessionState::Open {
                    ping_window,
                    deadline,
                },
                ServerFrame::Ping(payload),
            ) => {
                self.pong = Some(payload);
                *deadline = now + *ping_window;

                None
            }
            (SessionState::Open { .. }, ServerFrame::Message(payload)) => {
                Some(ServerMessage::Text(payload))
            }
            (SessionState::Open { .. }, ServerFrame::Binary(bytes)) => {
                Some(ServerMessage::Binary(bytes))
            }
            (SessionState::Open { .. }, ServerFrame::Noop) | (SessionState::Closed { .. }, _) => {
                None
            }
            (SessionState::Opening { .. } | SessionState::Open { .. }, _) => {
                tracing::warn!(packet, bytes, "ignored out-of-place packet");

                None
            }
        }
    }

    /// Encodes one manager message, like `Socket.write`. During opening, the
    /// frame waits in the transport channel, which the transport reads only
    /// after the handshake, like `writeBuffer`. After the session closed, the
    /// message is discarded.
    pub fn on_message(&mut self, message: ClientMessage) -> Option<ClientFrame> {
        if self.is_closed() {
            return None;
        }

        let frame = match message {
            ClientMessage::Text(payload) => ClientFrame::Message(payload),
            ClientMessage::Binary(bytes) => ClientFrame::Binary(bytes),
        };
        let (packet, bytes) = frame.summary();
        tracing::trace!(packet, bytes, "sent packet");

        Some(frame)
    }

    /// Ends the session, like `Socket._onClose`, once either side's channel
    /// ended, and gives the transport [`CLOSE_TIMEOUT`] to finish. Closing
    /// again keeps the first deadline.
    pub fn close(&mut self, now: Instant) {
        if self.is_closed() {
            return;
        }

        tracing::debug!("session closed");

        // The server needs no pong once either side has hung up.
        self.pong = None;
        self.state = SessionState::Closed {
            deadline: Some(now + CLOSE_TIMEOUT),
        };
    }

    /// Acts on a deadline that has passed, like the timers of
    /// `_resetPingTimeout`, of the `timeout` option, and of `ws`'s
    /// `closeTimeout`.
    ///
    /// Returns whether the caller must drop the transport because its close
    /// ran out of time. That is not an error, because the session was
    /// already over, like `ws` destroying the socket without an error event.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::HandshakeTimeout`] or
    /// [`EngineError::HeartbeatTimeout`] when the deadline has passed, and the
    /// session is then closed without a close deadline, because the caller
    /// drops the transport at once.
    pub fn on_timeout(&mut self, now: Instant) -> Result<bool, EngineError> {
        let error = match self.state {
            SessionState::Opening {
                deadline: Some(deadline),
            } if now >= deadline => EngineError::HandshakeTimeout,
            SessionState::Open { deadline, .. } if now >= deadline => EngineError::HeartbeatTimeout,
            SessionState::Closed {
                deadline: Some(deadline),
            } if now >= deadline => {
                tracing::warn!("transport close timed out");

                self.state = SessionState::Closed { deadline: None };
                return Ok(true);
            }
            _ => return Ok(false),
        };

        self.close(now);
        self.state = SessionState::Closed { deadline: None };

        Err(error)
    }

    /// Whether a pong waits for a transport permit.
    #[must_use]
    pub fn has_pong(&self) -> bool {
        self.pong.is_some()
    }

    /// Takes the pong to send on a transport permit already in hand.
    pub fn take_pong(&mut self) -> Option<ClientFrame> {
        let frame = ClientFrame::Pong(self.pong.take()?);
        let (packet, bytes) = frame.summary();
        tracing::trace!(packet, bytes, "sent packet");

        Some(frame)
    }

    /// When the session fails, or the transport's close is cut off, if
    /// nothing else happens first.
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        match self.state {
            SessionState::Opening { deadline } | SessionState::Closed { deadline } => deadline,
            SessionState::Open { deadline, .. } => Some(deadline),
        }
    }

    /// Whether the handshake is still pending, so the server holds no session
    /// yet.
    #[must_use]
    pub fn is_opening(&self) -> bool {
        matches!(self.state, SessionState::Opening { .. })
    }

    /// Whether the session is over, so the caller stops sending frames.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        matches!(self.state, SessionState::Closed { .. })
    }
}

/// How long the server may stay silent, `pingInterval + pingTimeout`, like the
/// timer of `_resetPingTimeout`.
fn ping_window(handshake: &Handshake) -> Duration {
    Duration::from_millis(handshake.ping_interval + handshake.ping_timeout)
}
