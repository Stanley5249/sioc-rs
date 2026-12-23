//! The I/O and the waits of the engine. The proofs take each function here as
//! its contract says, so decisions belong elsewhere.

use std::pin::pin;
use std::time::Duration;

use bytestring::ByteString;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::{self, Message as Frame};
use tokio_util::sync::CancellationToken;
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, vstd::future::*, vstd::prelude::*};

use super::packet::Packet;
use super::{ClientMessage, Config, ServerMessage, Transport, WebSocketStream};
use crate::error::{SessionError, TerminalError};

/// A server may announce times past what `Instant` can hold.
const FAR: Duration = Duration::from_secs(86_400 * 365 * 30);

#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures renewed(out, window)))]
pub(crate) fn after(window: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(window).unwrap_or(now + FAR)
}

#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok ==> future.awaited() && (future.obeys_future_laws() ==> out->Ok_0 == future@),
))]
pub(crate) async fn before<F: Future>(
    deadline: Instant,
    future: F,
) -> Result<F::Output, SessionError> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| TerminalError::HeartbeatTimeout.into())
}

/// Logs the type and length, which never show application data.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn trace(event: &'static str, packet: &Packet) {
    let (kind, len) = packet.describe();
    tracing::trace!(kind, len, "{event}");
}

/// Hands a message to the manager, or returns `false` if it is gone.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures
    out ==> delivered(*final(tx)) == delivered(*old(tx)).push(message),
))]
pub(crate) async fn deliver(tx: &mut mpsc::Sender<ServerMessage>, message: ServerMessage) -> bool {
    tx.send(message).await.is_ok()
}

/// Waits until something else ends the session, which drops this future.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(ensures false))]
pub(crate) async fn never() {
    std::future::pending().await
}

/// The server needs one pong per window, so the slot keeps the first.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(ensures offered(*final(tx)) == offered(*old(tx)).push(pong)))]
pub(crate) fn offer(tx: &mut mpsc::Sender<ByteString>, pong: ByteString) {
    let _ = tx.try_send(pong);
}

/// What the engine sends for the manager, and the pongs.
pub(crate) struct Queue {
    pub client_rx: mpsc::Receiver<ClientMessage>,
    pub pong_rx: mpsc::Receiver<ByteString>,
}

#[cfg_attr(verus_only, verus_verify)]
impl Queue {
    /// Waits for the next message, pongs first, or `None` once `pause` is
    /// cancelled or the manager hung up. Cancel safe.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        match out {
            Some(outgoing) => taken(*final(self)) == taken(*old(self)).push(outgoing),
            None => taken(*final(self)) == taken(*old(self)),
        },
    ))]
    pub(crate) async fn next(&mut self, pause: &CancellationToken) -> Option<Outgoing> {
        tokio::select! {
            biased;
            () = pause.cancelled() => None,
            Some(data) = self.pong_rx.recv() => Some(Outgoing::Pong(data)),
            message = self.client_rx.recv() => message.map(Outgoing::Message),
        }
    }

    /// Like [`next`](Self::next), without waiting.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        match out {
            Some(outgoing) => taken(*final(self)) == taken(*old(self)).push(outgoing),
            None => taken(*final(self)) == taken(*old(self)),
        },
    ))]
    pub(crate) fn try_next(&mut self) -> Option<Outgoing> {
        let pong = self.pong_rx.try_recv().map(Outgoing::Pong);
        pong.or_else(|_| self.client_rx.try_recv().map(Outgoing::Message))
            .ok()
    }
}

pub(crate) enum Outgoing {
    Pong(ByteString),
    Message(ClientMessage),
}

/// The GETs of a session. It has one of these, and [`get`](Self::get) borrows
/// it, so the compiler allows one GET in flight.
pub(crate) struct Gets {
    client: reqwest::Client,
    url: Url,
}

/// The POSTs of a session, one in flight like [`Gets`].
pub(crate) struct Posts {
    client: reqwest::Client,
    url: Url,
}

#[cfg_attr(verus_only, verus_verify)]
impl Gets {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    pub(crate) fn new(config: &Config) -> Result<Self, SessionError> {
        let url = Transport::Polling.url(&config.url, None)?;
        let client = config.http.clone();
        Ok(Self { client, url })
    }

    /// Adds the session id to later requests.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    pub(crate) fn join(mut self, sid: &str) -> (Self, Posts) {
        self.url.query_pairs_mut().append_pair("sid", sid);
        let (client, url) = (self.client.clone(), self.url.clone());
        (self, Posts { client, url })
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok ==> got(*final(self)) == got(*old(self)).push(out->Ok_0),
    ))]
    pub(crate) async fn get(&mut self) -> Result<ByteString, SessionError> {
        let response = self.client.get(self.url.clone()).send().await?;
        let body = response.error_for_status()?.bytes().await?;
        tracing::trace!(len = body.len(), "received polling payload");
        ByteString::try_from(body)
            .map_err(|_| SessionError::Protocol("invalid UTF-8 in a polling payload"))
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Posts {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok ==> posted(*final(self)) == posted(*old(self)).push(Post::Body(body@)),
    ))]
    pub(crate) async fn post(&mut self, body: String) -> Result<(), SessionError> {
        tracing::trace!(len = body.len(), "sent polling payload");
        let response = self.client.post(self.url.clone()).body(body).send().await?;
        let body = response.error_for_status()?.bytes().await?;
        // python-engineio sends uppercase OK.
        if body.eq_ignore_ascii_case(b"ok") {
            Ok(())
        } else {
            Err(SessionError::Protocol("unexpected polling response"))
        }
    }

    /// The answer to a POST is the receipt of its packets.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures posted(*final(self)) == posted(*old(self)).push(Post::Receipt(receipt))))]
    pub(crate) fn report(&mut self, tx: &watch::Sender<u64>, receipt: u64) {
        tx.send_replace(receipt);
    }
}

/// The sending half of a WebSocket. Each method returns `false` once the
/// connection is closed, which ends the session like the end of the stream.
pub(crate) struct Sink(SplitSink<WebSocketStream, Frame>);

/// The receiving half, which reports the receipts.
pub(crate) struct Source {
    stream: SplitStream<WebSocketStream>,
    receipts_tx: Option<watch::Sender<u64>>,
}

#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) async fn open(
    config: &Config,
    sid: Option<&str>,
) -> Result<(Sink, Source), SessionError> {
    let url = Transport::WebSocket.url(&config.url, sid)?;
    Ok(split((config.connector)(url).await?))
}

fn split(stream: WebSocketStream) -> (Sink, Source) {
    let (sink, stream) = stream.split();
    let source = Source {
        stream,
        receipts_tx: None,
    };
    (Sink(sink), source)
}

#[cfg_attr(verus_only, verus_verify)]
impl Sink {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out == Ok::<_, SessionError>(true) ==> fed(*final(self)) == fed(*old(self)).push(Out::Packet(packet)),
    ))]
    pub(crate) async fn feed(&mut self, packet: Packet) -> Result<bool, SessionError> {
        trace("sent packet", &packet);
        let frame = match packet {
            Packet::Binary(bytes) => Frame::Binary(bytes),
            packet => {
                let mut text = String::new();
                packet.write(&mut text);
                Frame::text(text)
            }
        };
        opened(self.0.feed(frame).await)
    }

    /// Asks for a receipt. Peers answer control frames in order, and an
    /// Engine.IO ping only flows from the server.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out == Ok::<_, SessionError>(true) ==> fed(*final(self)) == fed(*old(self)).push(Out::Receipt(receipt)),
    ))]
    pub(crate) async fn ping(&mut self, receipt: u64) -> Result<bool, SessionError> {
        let data = receipt.to_be_bytes().to_vec();
        opened(self.0.feed(Frame::Ping(data.into())).await)
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures fed(*final(self)) == fed(*old(self))))]
    pub(crate) async fn flush(&mut self) -> Result<bool, SessionError> {
        opened(self.0.flush().await)
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures fed(*final(self)) == fed(*old(self))))]
    pub(crate) async fn close(&mut self) -> Result<bool, SessionError> {
        opened(self.0.close().await)
    }

    /// Sends or answers a close frame if the socket takes it at once.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    pub(crate) fn close_now(&mut self) {
        let _ = self.0.close().now_or_never();
    }
}

fn opened(result: tungstenite::Result<()>) -> Result<bool, SessionError> {
    match result {
        Ok(()) => Ok(true),
        Err(
            tungstenite::Error::ConnectionClosed
            | tungstenite::Error::AlreadyClosed
            | tungstenite::Error::Protocol(ProtocolError::SendAfterClosing),
        ) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Source {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    pub(crate) fn report_to(&mut self, receipts_tx: watch::Sender<u64>) {
        self.receipts_tx = Some(receipts_tx);
    }

    /// Reads the next packet, or `None` at the close frame or the end of the
    /// stream.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        match out {
            Ok(Some(packet)) => received(*final(self)) == received(*old(self)).push(packet),
            _ => received(*final(self)) == received(*old(self)),
        },
    ))]
    pub(crate) async fn recv(&mut self) -> Result<Option<Packet>, SessionError> {
        while let Some(frame) = self.stream.next().await {
            return match frame? {
                Frame::Text(text) => {
                    let text = ByteString::try_from(bytes::Bytes::from(text));
                    let text = text.expect("tungstenite reads only UTF-8");
                    Packet::decode(&text).map(Some)
                }
                Frame::Binary(bytes) => Ok(Some(Packet::Binary(bytes))),
                Frame::Close(_) => Ok(None),
                Frame::Pong(data) => {
                    let receipt = data[..].try_into().map(u64::from_be_bytes);
                    if let (Some(tx), Ok(receipt)) = (&self.receipts_tx, receipt) {
                        tx.send_replace(receipt);
                    }
                    continue;
                }
                Frame::Ping(_) | Frame::Frame(_) => continue,
            };
        }
        Ok(None)
    }

    /// Reads until the server's close frame.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    pub(crate) async fn drain(&mut self) {
        while let Some(Ok(frame)) = self.stream.next().await
            && !frame.is_close()
        {}
    }
}

/// Waits for whichever ends first, and drops the other.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures (a.awaited() && out == a@) || (b.awaited() && out == b@)))]
pub(crate) async fn first<T>(a: impl Future<Output = T>, b: impl Future<Output = T>) -> T {
    tokio::select! {
        out = a => out,
        out = b => out,
    }
}

/// Runs both loops until both pause, or either ends the session. The writer
/// pauses last, because the reader first hands over the packets it has, and a
/// full channel must not hold up writes, pongs or Close.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures
    out == Ok::<_, SessionError>(Flow::Paused) ==> {
        &&& read.awaited() && read@ is Ok && read@->Ok_0 is Some
        &&& write.awaited() && write@ == out
    },
))]
pub(crate) async fn both(
    read: impl Future<Output = Result<Option<Instant>, SessionError>>,
    write: impl Future<Output = Result<Flow, SessionError>>,
    reader_paused: &CancellationToken,
) -> Result<Flow, SessionError> {
    let mut write = pin!(write);
    let deadline = tokio::select! {
        deadline = read => deadline?,
        flow = &mut write => return flow,
    };
    let Some(deadline) = deadline else {
        return Ok(Flow::Ended);
    };
    reader_paused.cancel();
    // No more GETs will enforce the deadline while the last POST drains.
    before(deadline, write).await?
}

/// Polls while the probe runs. Once the probe answers, pauses the loops and
/// returns its result. A failed probe keeps polling.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok && out->Ok_0 is Some ==> {
        &&& polls.awaited() && polls@ == Ok::<_, SessionError>(Flow::Paused)
        &&& probe.awaited() && probe@ == Ok::<_, SessionError>(out->Ok_0->0)
    },
))]
pub(crate) async fn upgrade<T>(
    polls: impl Future<Output = Result<Flow, SessionError>>,
    probe: impl Future<Output = Result<T, SessionError>>,
    pause: &CancellationToken,
) -> Result<Option<T>, SessionError> {
    let mut polls = pin!(polls);
    let probed = tokio::select! {
        flow = &mut polls => return flow.map(|_| None),
        probed = probe => probed,
    };
    match &probed {
        Ok(_) => pause.cancel(),
        Err(error) => tracing::warn!(%error, "failed to upgrade, continuing to poll"),
    }
    match polls.await? {
        Flow::Paused => {
            tracing::debug!("upgraded to WebSocket");
            Ok(probed.ok())
        }
        Flow::Ended => Ok(None),
    }
}

/// Why a polling loop stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Flow {
    /// An upgrade paused it between requests.
    Paused,
    /// The session ended.
    Ended,
}
