//! The I/O and the waits of the engine. Verus takes each function here as its
//! contract says, so decisions belong elsewhere or need a test of their own.

use std::future::poll_fn;
use std::io::ErrorKind;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinError;
use tokio::time::{Instant, Sleep};
use tokio_tungstenite::tungstenite::{self, Message as Frame, Utf8Bytes};
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, crate::spec::outside::*, vstd::prelude::*};

use super::packet::Packet;
use super::session::{Signal, Wants};
use super::{
    ClientMessage, Config, Connector, ServerMessage, Transport, WebSocketStream, websocket,
};
use crate::error::SessionError;

#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures renewed(out, window)))]
pub(crate) fn after(window: Duration) -> Instant {
    Instant::now() + window
}

/// Logs the type and length, which never show application data.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn trace(event: &'static str, packet: &Packet) {
    let (kind, len) = packet.describe();
    tracing::trace!(kind, len, "{event}");
}

#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn ignored(packet: &Packet) {
    tracing::warn!(kind = packet.describe().0, "ignored a packet out of place");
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
        Err(_) => SessionError::Transport(ErrorKind::Interrupted),
    }
}

/// The manager's side of a session.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Ports {
    pub server_tx: mpsc::Sender<ServerMessage>,
    pub client_rx: mpsc::Receiver<ClientMessage>,
    pub receipts_tx: watch::Sender<u64>,
    /// Set to the deadline before each wait.
    pub timer: Pin<Box<Sleep>>,
}

#[cfg_attr(verus_only, verus_verify)]
impl Ports {
    /// Hands over the message, if there is room for it. A manager that is gone
    /// needs none.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures
        *final(inbox) is None || *final(inbox) == *old(inbox),
        gone(old(self).server_tx) ==> gone(final(self).server_tx),
        gone(final(self).server_tx)
            || sent(final(self).server_tx) + waiting(*final(inbox)) == sent(old(self).server_tx) + waiting(*old(inbox)),
        taken(final(self).client_rx) == taken(old(self).client_rx),
        reported(final(self).receipts_tx) == reported(old(self).receipts_tx),
    ))]
    pub(super) fn deliver(&mut self, inbox: &mut Option<ServerMessage>) {
        if let Some(message) = inbox.take()
            && let Err(TrySendError::Full(message)) = self.server_tx.try_send(message)
        {
            *inbox = Some(message);
        }
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).same(*old(self)),
        reported(final(self).receipts_tx) == reported(old(self).receipts_tx).push(receipt),
    ))]
    pub(super) fn report(&mut self, receipt: u64) {
        self.receipts_tx.send_replace(receipt);
    }

    /// Hands over a message once there is room, after the connection ended.
    /// Takes no more from the manager, which keeps it for the next one (A3).
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures
        gone(old(self).server_tx) ==> gone(final(self).server_tx),
        gone(final(self).server_tx) || sent(final(self).server_tx) == sent(old(self).server_tx) + seq![message],
        taken(final(self).client_rx) == taken(old(self).client_rx),
    ))]
    pub(super) async fn finish(&mut self, message: ServerMessage) {
        self.client_rx.close();
        // Fails only once the manager is gone.
        let _ = self.server_tx.send(message).await;
    }

    /// A message that is there already, so a batch fills before it goes out.
    #[cfg_attr(verus_only, verifier::external)]
    fn ready(&mut self, wants: &Wants) -> Option<Signal> {
        let message = wants.take.then(|| self.client_rx.try_recv().ok())?;
        message.map(Signal::Message)
    }

    /// Waits for the manager or the deadline. Cancel safe.
    #[cfg_attr(verus_only, verifier::external)]
    async fn next(&mut self, wants: &Wants) -> Signal {
        if let Some(until) = wants.until
            && self.timer.deadline() != until
        {
            self.timer.as_mut().reset(until);
        }
        tokio::select! {
            _ = self.server_tx.reserve(), if wants.room => Signal::Room,
            message = self.client_rx.recv(), if wants.take => {
                message.map_or(Signal::HungUp, Signal::Message)
            }
            () = self.timer.as_mut(), if wants.until.is_some() => Signal::Timeout,
            else => std::future::pending().await,
        }
    }
}

#[cfg(verus_only)]
verus! {

impl Ports {
    pub(crate) open spec fn same(self, old: Self) -> bool {
        &&& sent(self.server_tx) == sent(old.server_tx) && (gone(old.server_tx) ==> gone(self.server_tx))
        &&& taken(self.client_rx) == taken(old.client_rx)
    }

    /// The signal is one that `wants` asked for, and only a message leaves the
    /// queue.
    pub(crate) open spec fn signalled(self, old: Self, wants: Wants, signal: Option<Signal>) -> bool {
        &&& sent(self.server_tx) == sent(old.server_tx) && (gone(old.server_tx) ==> gone(self.server_tx))
        &&& reported(self.receipts_tx) == reported(old.receipts_tx)
        &&& taken(self.client_rx) == taken(old.client_rx) + match signal {
            Some(Signal::Message(message)) => seq![message],
            _ => seq![],
        }
        &&& match signal {
            Some(Signal::Message(_) | Signal::HungUp) => wants.take,
            Some(Signal::Timeout) => wants.until is Some,
            _ => true,
        }
    }
}

} // verus!

/// What came back for a request, before [`Answer::body`] decides whether the
/// Engine.IO server sent it.
#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Answer {
    pub status: u16,
    /// The HTTP client followed a redirect, so the answer is to another
    /// request.
    pub redirected: bool,
    pub body: Bytes,
}

/// The size of a polling response or a WebSocket message (A9).
pub(super) const MAX_BODY: usize = 64 << 20;

async fn answer(request: reqwest::RequestBuilder) -> Result<Answer, SessionError> {
    let (client, request) = request.build_split();
    let request = request?;
    let url = request.url().clone();
    let mut response = client.execute(request).await?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > MAX_BODY - body.len() {
            return Err(SessionError::Protocol("polling response too large"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Answer {
        status: response.status().as_u16(),
        redirected: *response.url() != url,
        body: body.into(),
    })
}

/// Opens a polling session.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) async fn get(config: &Config) -> Result<Answer, SessionError> {
    answer(config.http.get(config.url(Transport::Polling, None)?)).await
}

/// The requests of a polling session.
pub(crate) struct Http {
    client: reqwest::Client,
    url: Url,
    /// What is on its way.
    requests: FuturesUnordered<BoxFuture<'static, Polled>>,
}

#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Polled {
    Got(Result<Answer, SessionError>),
    /// The manager has nothing more to send now.
    Idle,
    Posted(Result<Answer, SessionError>),
    Probed(Result<Socket, SessionError>),
    Signal(Signal),
}

#[cfg_attr(verus_only, verus_verify)]
impl Http {
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> {
        let http = out->Ok_0;
        !getting(http) && !posting(http) && !probing(http) && got(http) == Seq::<Bytes>::empty() && posted(http) == Seq::<Seq<char>>::empty()
    }))]
    pub(super) fn new(config: &Config, sid: &str) -> Result<Self, SessionError> {
        Ok(Self {
            client: config.http.clone(),
            url: config.url(Transport::Polling, Some(sid))?,
            requests: FuturesUnordered::new(),
        })
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(
        requires !getting(*old(self)),
        ensures probing(*final(self)) == probing(*old(self)),
            getting(*final(self)), posting(*final(self)) == posting(*old(self)),
            got(*final(self)) == got(*old(self)), posted(*final(self)) == posted(*old(self)),
    ))]
    pub(super) fn get(&mut self) {
        let answer = answer(self.client.get(self.url.clone()));
        self.requests.push(answer.map(Polled::Got).boxed());
    }

    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(
        requires !posting(*old(self)),
        ensures probing(*final(self)) == probing(*old(self)),
            posting(*final(self)), getting(*final(self)) == getting(*old(self)),
            got(*final(self)) == got(*old(self)), posted(*final(self)) == posted(*old(self)).push(body@),
    ))]
    pub(super) fn post(&mut self, body: String) {
        let answer = answer(self.client.post(self.url.clone()).body(body));
        self.requests.push(answer.map(Polled::Posted).boxed());
    }

    /// Opens a WebSocket for this session on the side.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(requires !probing(*old(self)), ensures
        probing(*final(self)),
        getting(*final(self)) == getting(*old(self)), posting(*final(self)) == posting(*old(self)),
        got(*final(self)) == got(*old(self)), posted(*final(self)) == posted(*old(self)),
    ))]
    pub(super) fn probe(&mut self, config: Arc<Config>, sid: ByteString) {
        let probe = async move { Polled::Probed(websocket::probe(&config, &sid).await) };
        self.requests.push(probe.boxed());
    }

    /// Waits for the first of what is on its way and what `wants` says, in a
    /// random order, because one that is always ready must not hold up the
    /// others.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        final(ports).signalled(*old(ports), *wants, match out { Polled::Signal(signal) => Some(signal), _ => None }),
        posted(*final(self)) == posted(*old(self)),
        got(*final(self)) == match out { Polled::Got(Ok(answer)) => got(*old(self)).push(answer.body), _ => got(*old(self)) },
        probing(*final(self)) == (probing(*old(self)) && !(out is Probed)), out is Probed ==> probing(*old(self)),
        getting(*final(self)) == (getting(*old(self)) && !(out is Got)), out is Got ==> getting(*old(self)),
        posting(*final(self)) == (posting(*old(self)) && !(out is Posted)), out is Posted ==> posting(*old(self)),
        out is Idle ==> wants.send,
        out matches Polled::Probed(Ok(socket)) ==> flushed(socket),
    ))]
    pub(super) async fn next(&mut self, ports: &mut Ports, wants: &Wants) -> Polled {
        if let Some(signal) = ports.ready(wants) {
            return Polled::Signal(signal);
        }
        tokio::select! {
            () = std::future::ready(()), if wants.send => Polled::Idle,
            signal = ports.next(wants) => Polled::Signal(signal),
            Some(polled) = self.requests.next() => polled,
        }
    }
}

/// An open WebSocket.
pub(crate) struct Socket {
    stream: Box<WebSocketStream>,
    /// Whose turn it is to go first.
    reads: bool,
}

#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> flushed(out->Ok_0)))]
pub(crate) async fn open(connector: &Connector, url: Url) -> tungstenite::Result<Socket> {
    let stream = Box::new((connector.0)(url).await?);
    Ok(Socket {
        stream,
        reads: false,
    })
}

#[cfg_attr(verus_only, verus_verify)]
pub(crate) enum Streamed {
    Frame(Option<tungstenite::Result<Frame>>),
    /// The socket takes another frame, or a flush is done.
    Ready(tungstenite::Result<()>),
    Signal(Signal),
}

#[cfg_attr(verus_only, verus_verify)]
impl Socket {
    /// Waits like [`Http::next`]. Makes room for another frame if `wants` says
    /// so, or else flushes if `flush` does.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out =>
        // No frame stays behind while the session waits.
        requires flushed(*old(self)) || flush,
        ensures
            final(ports).signalled(*old(ports), *wants, match out { Streamed::Signal(signal) => Some(signal), _ => None }),
            fed(*final(self)) == fed(*old(self)),
            match out {
                Streamed::Frame(Some(Ok(frame))) => frames(*final(self)) == frames(*old(self)).push(frame),
                _ => frames(*final(self)) == frames(*old(self)),
            },
            flushed(*old(self)) || !wants.send && (out matches Streamed::Ready(Ok(_))) ==> flushed(*final(self)),
            // A full inbox pauses reads (A7).
            out is Frame ==> !wants.room,
            out is Ready ==> wants.send || flush,
    ))]
    pub(crate) async fn next(&mut self, ports: &mut Ports, wants: &Wants, flush: bool) -> Streamed {
        if let Some(signal) = ports.ready(wants) {
            return Streamed::Signal(signal);
        }
        tokio::select! {
            streamed = self.advance(!wants.room, wants.send, flush) => streamed,
            signal = ports.next(wants) => Streamed::Signal(signal),
        }
    }

    /// The directions take turns to go first, because one that is always ready
    /// would otherwise use up Tokio's budget for the task each time.
    #[cfg_attr(verus_only, verifier::external)]
    async fn advance(&mut self, read: bool, send: bool, flush: bool) -> Streamed {
        self.reads = !self.reads;
        poll_fn(|cx| {
            for reads in [self.reads, !self.reads] {
                let out = match reads {
                    true if read => self.stream.poll_next_unpin(cx).map(Streamed::Frame),
                    false if send => self.stream.poll_ready_unpin(cx).map(Streamed::Ready),
                    false if flush => self.stream.poll_flush_unpin(cx).map(Streamed::Ready),
                    _ => continue,
                };
                if out.is_ready() {
                    return out;
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Whether the socket takes another frame at once.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(ensures
        fed(*final(self)) == fed(*old(self)), frames(*final(self)) == frames(*old(self)),
        flushed(*old(self)) ==> flushed(*final(self)),
    ))]
    pub(crate) fn is_ready(&mut self) -> tungstenite::Result<bool> {
        let ready = poll_fn(|cx| self.stream.poll_ready_unpin(cx)).now_or_never();
        Ok(ready.transpose()?.is_some())
    }

    /// Hands over a frame. The socket keeps what it cannot send now.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok ==> fed(*final(self)) == fed(*old(self)).push(frame), frames(*final(self)) == frames(*old(self)),
    ))]
    pub(crate) fn feed(&mut self, frame: Frame) -> tungstenite::Result<()> {
        self.stream.start_send_unpin(frame)
    }

    /// Sends what it has, and reads a frame.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(out => ensures out matches Some(Ok(_)) ==> flushed(*final(self))))]
    pub(crate) async fn ask(&mut self) -> Option<tungstenite::Result<Frame>> {
        if let Err(error) = self.stream.flush().await {
            return Some(Err(error));
        }
        self.stream.next().await
    }
}

impl Drop for Socket {
    /// Sends or answers a close frame, if the socket takes it at once.
    fn drop(&mut self) {
        let _ = SinkExt::close(&mut self.stream).now_or_never();
    }
}

#[cfg_attr(verus_only, verus_spec(out => ensures ns_text(out) == utf8(frame)))]
pub(crate) fn text(frame: Utf8Bytes) -> ByteString {
    ByteString::try_from(Bytes::from(frame)).expect("tungstenite reads only UTF-8")
}

/// The ping that asks for a receipt. Peers answer control frames in order, and
/// an Engine.IO ping only flows from the server.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out == Frame::Ping(asking(receipt))))]
pub(crate) fn ping(receipt: u64) -> Frame {
    Frame::Ping(receipt.to_be_bytes().to_vec().into())
}

/// The receipt that a pong answers.
#[cfg_attr(verus_only, verus_verify(external_body))]
#[cfg_attr(verus_only, verus_spec(out => ensures out == receipt_of(data)))]
pub(crate) fn pong(data: Bytes) -> Option<u64> {
    data[..].try_into().map(u64::from_be_bytes).ok()
}

/// Logs a problem that ends here, and when the client tries again.
#[cfg_attr(verus_only, verus_verify(external_body))]
pub(crate) fn warn(message: &'static str, error: &SessionError, retry_in: Option<Duration>) {
    tracing::warn!(%error, retry_in = retry_in.map(tracing::field::debug), "{message}");
}
