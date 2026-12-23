//! The I/O and the waits of the engine. Verus takes each function here as its
//! contract says, so decisions belong elsewhere.

use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures_util::future::Either;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinError;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::error::ProtocolError::SendAfterClosing;
use tokio_tungstenite::tungstenite::{self, Error as WsError, Message as Frame, Utf8Bytes};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, crate::spec::outside::*, vstd::future::*, vstd::prelude::*};

use super::packet::Packet;
use super::{ClientMessage, Config, Connector, ServerMessage, Transport, WebSocketStream};
use crate::error::{SessionError, TerminalError};

/// A server may announce times past what `Instant` can hold.
const FAR: Duration = Duration::from_secs(86_400 * 365 * 30);

#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures renewed(out, window)))]
pub(crate) fn after(window: Duration) -> Instant {
    Instant::now() + window.min(FAR)
}

#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok ==> future.awaited() && (future.obeys_future_laws() ==> out->Ok_0 == future@),
))]
pub(crate) async fn before<F: Future>(
    deadline: Instant,
    future: F,
) -> Result<F::Output, SessionError> {
    proof! { broadcast use into_itself; }
    match tokio::time::timeout_at(deadline, future).await {
        Ok(out) => Ok(out),
        Err(_) => Err(TerminalError::HeartbeatTimeout.into()),
    }
}

/// Waits for the first of two futures and returns the other as it is. Polls
/// them in a random order, because the one that goes first may use up Tokio's
/// budget for the task each time and leave none for the other.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures raced(a, b, out)))]
pub(crate) async fn race<A, B>(mut a: A, mut b: B) -> Either<(A::Output, B), (B::Output, A)>
where
    A: Future + Unpin,
    B: Future + Unpin,
{
    tokio::select! {
        out = &mut a => Either::Left((out, b)),
        out = &mut b => Either::Right((out, a)),
    }
}

/// Logs the type and length, which never show application data.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn trace(event: &'static str, packet: &Packet) {
    let (kind, len) = packet.describe();
    tracing::trace!(kind, len, "{event}");
}

#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn ignored(kind: &'static str) {
    tracing::warn!(kind, "ignored a packet out of place");
}

#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn upgraded() {
    tracing::debug!("upgraded to WebSocket");
}

pub(crate) type Task = AbortOnDropHandle<Result<(), SessionError>>;

#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn spawn<F>(transport: Transport, session: F) -> Task
where
    F: Future<Output = Result<(), SessionError>> + Send + 'static,
{
    tracing::debug!(?transport, "engine opened");
    let span = tracing::debug_span!("engine", ?transport);
    AbortOnDropHandle::new(tokio::spawn(session.instrument(span)))
}

/// Why the engine's task ended without a result. A panic goes on.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn stopped(error: JoinError) -> SessionError {
    match error.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(_) => TerminalError::Transport.into(),
    }
}

/// Hands a message to the manager, or returns `false` if it is gone.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out ==> sent(*final(tx)) == sent(*old(tx)).push(message)))]
pub(crate) async fn deliver(tx: &mut mpsc::Sender<ServerMessage>, message: ServerMessage) -> bool {
    tx.send(message).await.is_ok()
}

/// The server needs one pong per window, so the slot keeps the first. The
/// contract counts a later one as sent, because pings may share a pong (P5).
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(ensures sent(*final(tx)) == sent(*old(tx)).push(pong)))]
pub(crate) fn offer(tx: &mut mpsc::Sender<ByteString>, pong: ByteString) {
    let _ = tx.try_send(pong);
}

#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(ensures reported(*final(tx)) == reported(*old(tx)).push(receipt)))]
pub(crate) fn report(tx: &mut watch::Sender<u64>, receipt: u64) {
    tx.send_replace(receipt);
}

/// What the engine sends for the manager, and the pongs.
pub(crate) struct Queue {
    pub client_rx: mpsc::Receiver<ClientMessage>,
    pub pong_rx: mpsc::Receiver<ByteString>,
}

pub(crate) enum Outgoing {
    Pong(ByteString),
    Message(ClientMessage),
}

#[cfg_attr(verus_only, verus_verify)]
impl Queue {
    /// Waits for the next message, pongs first, or `None` once `pause` is
    /// cancelled or the manager hung up. Cancel safe.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures took(*final(self), *old(self), out)))]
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
    #[cfg_attr(verus_only, verus_spec(out => ensures took(*final(self), *old(self), out)))]
    pub(crate) fn try_next(&mut self, pause: &CancellationToken) -> Option<Outgoing> {
        self.next(pause).now_or_never().flatten()
    }
}

/// The GETs of a session. It has one of these, and [`get`](Self::get) borrows
/// it, so the compiler allows one GET in flight.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Gets {
    client: reqwest::Client,
    url: Url,
}

/// The POSTs of a session, one in flight like [`Gets`].
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Posts {
    client: reqwest::Client,
    url: Url,
}

#[cfg_attr(verus_only, verus_verify)]
pub(crate) fn http(config: &Config, sid: Option<&str>) -> Result<(Gets, Posts), SessionError> {
    let url = config.url(Transport::Polling, sid)?;
    let (client, other) = (config.http.clone(), config.http.clone());
    let gets = Gets {
        client,
        url: url.clone(),
    };
    Ok((gets, Posts { client: other, url }))
}

async fn answer(request: reqwest::RequestBuilder) -> Result<Bytes, SessionError> {
    Ok(request.send().await?.error_for_status()?.bytes().await?)
}

#[cfg_attr(verus_only, verus_verify)]
impl Gets {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok ==> got(*final(self)) == got(*old(self)).push(out->Ok_0),
    ))]
    pub(crate) async fn get(&mut self) -> Result<Bytes, SessionError> {
        answer(self.client.get(self.url.clone())).await
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Posts {
    /// Returns whether the server took the body.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out == Ok::<_, SessionError>(true) ==> posted(*final(self)) == posted(*old(self)).push(Post::Body(body@)),
    ))]
    pub(crate) async fn post(&mut self, body: String) -> Result<bool, SessionError> {
        let answer = answer(self.client.post(self.url.clone()).body(body)).await?;
        // python-engineio sends uppercase OK.
        Ok(answer.eq_ignore_ascii_case(b"ok"))
    }

    /// The answer to a POST is the receipt of its packets.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures posted(*final(self)) == posted(*old(self)).push(Post::Receipt(receipt))))]
    pub(crate) fn report(&mut self, tx: &watch::Sender<u64>, receipt: u64) {
        tx.send_replace(receipt);
    }
}

pub(crate) struct Sink(SplitSink<WebSocketStream, Frame>);

pub(crate) struct Source(SplitStream<WebSocketStream>);

#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) async fn open(connector: &Connector, url: Url) -> tungstenite::Result<(Sink, Source)> {
    let (sink, source) = (connector.0)(url).await?.split();
    Ok((Sink(sink), Source(source)))
}

#[cfg_attr(verus_only, verus_verify)]
impl Sink {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> fed(*final(self)) == fed(*old(self)).push(frame)))]
    pub(crate) async fn feed(&mut self, frame: Frame) -> tungstenite::Result<()> {
        self.0.feed(frame).await
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures fed(*final(self)) == fed(*old(self))))]
    pub(crate) async fn flush(&mut self) -> tungstenite::Result<()> {
        self.0.flush().await
    }

    /// Flushes and sends or answers a close frame.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures fed(*final(self)) == fed(*old(self))))]
    pub(crate) async fn close(&mut self) -> tungstenite::Result<()> {
        self.0.close().await
    }

    /// Like [`close`](Self::close), if the socket takes it at once.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    pub(crate) fn close_now(&mut self) {
        let _ = self.0.close().now_or_never();
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Source {
    /// Cancel safe.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        match out {
            Some(Ok(frame)) => frames(*final(self)) == frames(*old(self)).push(frame),
            _ => frames(*final(self)) == frames(*old(self)),
        },
    ))]
    pub(crate) async fn next(&mut self) -> Option<tungstenite::Result<Frame>> {
        self.0.next().await
    }
}

/// Whether sending failed because the connection was closed.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn is_closed(error: &tungstenite::Error) -> bool {
    matches!(
        error,
        WsError::ConnectionClosed | WsError::AlreadyClosed | WsError::Protocol(SendAfterClosing)
    )
}

#[cfg_attr(verus_only, verus_spec(out => ensures ns_text(out) == utf8(frame)))]
pub(crate) fn text(frame: Utf8Bytes) -> ByteString {
    ByteString::try_from(Bytes::from(frame)).expect("tungstenite reads only UTF-8")
}

/// The ping that asks for a receipt. Peers answer control frames in order, and
/// an Engine.IO ping only flows from the server.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out == frame(Out::Receipt(receipt))))]
pub(crate) fn ping(receipt: u64) -> Frame {
    Frame::Ping(receipt.to_be_bytes().to_vec().into())
}

/// The receipt that a pong answers.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out == receipt_of(data)))]
pub(crate) fn pong(data: Bytes) -> Option<u64> {
    data[..].try_into().map(u64::from_be_bytes).ok()
}

/// Logs a problem that ends here.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn warn(message: &'static str, error: &SessionError) {
    tracing::warn!(%error, "{message}");
}
