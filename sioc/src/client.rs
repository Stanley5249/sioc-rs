//! The client and its namespace handles, like socket.io-client's `Manager`
//! and `Socket`.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures_util::FutureExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SetOnce, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite;
use url::Url;

use crate::ack::AckSender;
use crate::binary::{AttachmentsBuilder, MAX_ATTACHMENTS};
use crate::engine::{ClientMessage, Connector};
pub use crate::engine::{Transport, WebSocketStream};
use crate::error::{CloseReason, SessionError, SocketError, TerminalError, TryRecvError};
use crate::manager::{Backoff, Core, Handle, Message, Shared};
use crate::marker::{AckId, AckMarker, AckType, EventType, HasBinary, NoBinary};
use crate::packet::{ClientPacket, DynAckId, DynEvent, ServerPacket};
use crate::payload::{SerializePayload, ack_to_json, event_to_json};
use crate::{engine, parser};

/// Queue capacities in items. A single `usize` sets all three. These limits
/// do not bound bytes or the number of submitted requests awaiting an ack.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct ChannelConfig {
    /// Each queue between the engine and manager. A client packet occupies
    /// one slot with its attachments. Each server attachment uses its own slot.
    pub engine: usize,
    /// Each namespace's packets that are accepted but not yet with the
    /// engine. A full buffer makes `emit` wait.
    pub sender: usize,
    /// Each namespace's packets waiting for its [`SocketReceiver`].
    pub receiver: usize,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self::from(32)
    }
}

impl From<usize> for ChannelConfig {
    fn from(capacity: usize) -> Self {
        Self {
            engine: capacity,
            sender: capacity,
            receiver: capacity,
        }
    }
}

/// Reconnection settings, with socket.io-client's defaults.
///
/// Attempt `n` waits `delay * 2^n`, moved up or down by a random share of up
/// to `randomization_factor` of itself, and capped at `delay_max`. The count
/// restarts after each successful handshake.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct ReconnectionConfig {
    /// Attempts before giving up, or `None` for no limit (default: `None`).
    pub attempts: Option<u32>,
    /// The first delay (default: 1 second).
    pub delay: Duration,
    /// The longest delay (default: 5 seconds).
    pub delay_max: Duration,
    /// The share of jitter, from 0 to 1 (default: 0.5).
    pub randomization_factor: f64,
}

impl Default for ReconnectionConfig {
    fn default() -> Self {
        Self {
            attempts: None,
            delay: Duration::from_secs(1),
            delay_max: Duration::from_secs(5),
            randomization_factor: 0.5,
        }
    }
}

/// Builds a [`Client`] with settings like socket.io-client's `ManagerOptions`.
///
/// ```rust,no_run
/// # async fn run() -> sioc::error::Result<()> {
/// use sioc::prelude::*;
///
/// let client = ClientBuilder::new("http://localhost:3000".parse()?).open()?;
/// let (tx, mut rx) = client.socket().connect()?;
/// # Ok(())
/// # }
/// ```
#[must_use = "call open() to start the client"]
pub struct ClientBuilder {
    url: Url,
    path: String,
    http: reqwest::Client,
    connector: Connector,
    transport: Transport,
    channels: ChannelConfig,
    reconnection: Option<ReconnectionConfig>,
    timeout: Option<Duration>,
}

impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("transport", &self.transport)
            .field("channels", &self.channels)
            .finish_non_exhaustive()
    }
}

impl ClientBuilder {
    /// Configures a client for an HTTP, HTTPS, WS or WSS URL. The transport
    /// selects the scheme and preserves the URL's security level. Engine.IO
    /// supplies the `EIO`, `transport` and `sid` query parameters.
    pub fn new(url: Url) -> Self {
        Self {
            url,
            path: "socket.io/".to_owned(),
            http: reqwest::Client::new(),
            connector: Box::new(|url| engine::connect(url).boxed()),
            transport: Transport::default(),
            channels: ChannelConfig::default(),
            reconnection: Some(ReconnectionConfig::default()),
            timeout: Some(Duration::from_secs(20)),
        }
    }

    /// Sets the Engine.IO path, joined to the URL (default: `"socket.io/"`).
    /// Keep the trailing slash, which the server expects by default.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// Sets the HTTP client for polling. Closing a polling session waits for
    /// the server to answer the Close request, up to 30 seconds.
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http = client;
        self
    }

    /// Sets how WebSocket connections open, for example with custom TLS or
    /// headers.
    pub fn websocket_connector<F>(
        mut self,
        connect: impl Fn(Url) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = tungstenite::Result<WebSocketStream>> + Send + 'static,
    {
        self.connector = Box::new(move |url| connect(url).boxed());
        self
    }

    /// Sets the first transport (default: polling, upgraded to WebSocket).
    pub fn transport(mut self, transport: Transport) -> Self {
        self.transport = transport;
        self
    }

    /// Sets the queue capacities, from 1 to [`Semaphore::MAX_PERMITS`]
    /// (default: 32 each).
    pub fn channels(mut self, channels: impl Into<ChannelConfig>) -> Self {
        self.channels = channels.into();
        self
    }

    /// Sets reconnection, or `None` to end every namespace when the
    /// connection drops (default: [`ReconnectionConfig::default`]).
    pub fn reconnection(mut self, reconnection: Option<ReconnectionConfig>) -> Self {
        self.reconnection = reconnection;
        self
    }

    /// Limits each Engine.IO handshake, or `None` for no limit, like the
    /// `timeout` option (default: 20 seconds). A timeout counts as a failed
    /// attempt.
    pub fn timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Starts the client's task. The connection opens with the first
    /// namespace.
    ///
    /// # Errors
    ///
    /// Returns an error if the path does not join the URL.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime, or if a capacity is zero or above
    /// [`Semaphore::MAX_PERMITS`].
    pub fn open(self) -> Result<Client, url::ParseError> {
        let ChannelConfig {
            engine,
            sender,
            receiver,
        } = self.channels;
        for capacity in [engine, sender, receiver] {
            assert!(
                (1..=Semaphore::MAX_PERMITS).contains(&capacity),
                "invalid channel capacity {capacity}"
            );
        }
        let mut url = self.url.join(&self.path)?;
        // The query of the base URL goes to every request.
        url.set_query(self.url.query());

        let config = Arc::new(engine::Config {
            url,
            http: self.http,
            connector: self.connector,
            transport: self.transport,
            capacity: engine,
        });
        let timeout = self.timeout;
        let open = move || {
            let handshake = engine::open(Arc::clone(&config));
            async move {
                match timeout {
                    Some(timeout) => tokio::time::timeout(timeout, handshake)
                        .await
                        .unwrap_or(Err(TerminalError::HandshakeTimeout.into())),
                    None => handshake.await,
                }
            }
        };
        let backoff = self
            .reconnection
            .map(|config| Backoff::new(config, fastrand::Rng::new()));
        Ok(Client::start(open, backoff, self.channels))
    }
}

/// A connection to one server that its namespaces share, like
/// socket.io-client's `Manager`. Open a separate client for a namespace that
/// must not share the connection.
#[derive(Debug)]
pub struct Client {
    pub(crate) shared: ClientHandle,
    task: JoinHandle<()>,
    channels: ChannelConfig,
}

/// Lets the task end with the last namespace once the client drops.
#[derive(Debug)]
pub(crate) struct ClientHandle(pub Arc<Shared>);

impl Drop for ClientHandle {
    fn drop(&mut self) {
        self.0.with(|core| core.drop_client());
    }
}

impl Client {
    /// Spawns the manager, which opens each engine with `open`.
    pub(crate) fn start<C, F>(open: C, backoff: Option<Backoff>, channels: ChannelConfig) -> Self
    where
        C: FnMut() -> F + Send + 'static,
        F: Future<Output = Result<engine::Engine, SessionError>> + Send + 'static,
    {
        let shared = Arc::new(Shared::new(Core::new()));
        let guard = crate::manager::ShutdownGuard(Arc::clone(&shared));
        let task = tokio::spawn(crate::manager::run(guard, open, backoff));
        Self {
            shared: ClientHandle(shared),
            task,
            channels,
        }
    }

    /// Configures a socket for the root namespace `/`.
    /// Use [`SocketBuilder::namespace`] to select another namespace.
    pub fn socket(&self) -> SocketBuilder<'_> {
        SocketBuilder {
            client: self,
            ns: ByteString::from_static("/"),
            auth: Ok(ByteString::new()),
        }
    }

    /// Connects to namespace `ns` without an auth payload.
    /// See [`SocketBuilder::namespace`] for how the name is stored.
    ///
    /// # Errors
    ///
    /// Returns any error of [`SocketBuilder::connect`].
    pub fn connect(
        &self,
        ns: impl Into<ByteString>,
    ) -> Result<(SocketSender, SocketReceiver), SocketError> {
        self.socket().namespace(ns).connect()
    }

    /// Drops the client and waits until its last namespace closes and its
    /// connection ends. Ending a connection waits for the server to answer
    /// the close, up to 30 seconds. Dropping the client without this call
    /// leaves the task running in the background until then.
    ///
    /// # Panics
    ///
    /// Resumes a panic of the client's task.
    pub async fn join(self) {
        let Self { shared, task, .. } = self;
        drop(shared);
        if let Err(error) = task.await
            && error.is_panic()
        {
            std::panic::resume_unwind(error.into_panic());
        }
    }
}

/// Configures one namespace, like socket.io-client's `SocketOptions`.
///
/// ```rust,no_run
/// # fn run(client: sioc::prelude::Client) -> sioc::error::Result<()> {
/// let auth = serde_json::json!({ "token": "secret" });
/// let (tx, mut rx) = client.socket().namespace("/chat").auth(&auth).connect()?;
/// # Ok(())
/// # }
/// ```
#[must_use = "call connect() to connect to the namespace"]
pub struct SocketBuilder<'a> {
    client: &'a Client,
    ns: ByteString,
    /// The encoded payload, or the error that `connect` reports.
    auth: Result<ByteString, SocketError>,
}

impl std::fmt::Debug for SocketBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The auth payload often holds a secret.
        f.debug_struct("SocketBuilder")
            .field("ns", &self.ns)
            .finish_non_exhaustive()
    }
}

impl SocketBuilder<'_> {
    /// Selects the namespace. Names start with `/` and cannot contain a comma
    /// or U+001E.
    ///
    /// Passing a `&str` copies the name. [`ByteString::from_static`] avoids
    /// the copy for string literals.
    pub fn namespace(mut self, ns: impl Into<ByteString>) -> Self {
        self.ns = ns.into();
        self
    }

    /// Sets the CONNECT payload, like the `auth` option, which the client
    /// sends again on every reconnection. It must serialize to a JSON object.
    pub fn auth<T: serde::Serialize>(mut self, auth: &T) -> Self {
        self.auth = crate::payload::to_json(auth)
            .map_err(SocketError::from)
            // serde_json writes an object, and only an object, starting
            // with a brace.
            .and_then(|json| match json.starts_with('{') {
                true => Ok(json.into()),
                false => Err(SocketError::Auth),
            });
        self
    }

    /// Connects to the namespace, like `Socket.connect`. The server's answer
    /// arrives on the receiver, and events emitted before it wait in the
    /// send buffer. Keep a [`SocketSender`] alive, because dropping the last
    /// one disconnects the namespace. A name can connect again right after it
    /// disconnected, and its CONNECT then waits until the server has processed
    /// the earlier one.
    ///
    /// # Errors
    ///
    /// Returns an error if the namespace or auth payload is invalid, the
    /// namespace is already open, or the client's task has ended.
    pub fn connect(self) -> Result<(SocketSender, SocketReceiver), SocketError> {
        let ns = self.ns;
        if !ns.starts_with('/') || ns.contains([',', '\x1e']) {
            return Err(SocketError::InvalidNamespace);
        }
        let ChannelConfig {
            sender, receiver, ..
        } = self.client.channels;
        let capacity = Arc::new(Semaphore::new(sender));
        let reason = Arc::new(SetOnce::new());
        let (connection_tx, connection) = watch::channel(0);
        let (packet_tx, packet_rx) = mpsc::channel(receiver);
        let handle = Handle {
            auth: self.auth?,
            capacity: Arc::clone(&capacity),
            connection: connection_tx,
            reason: Arc::clone(&reason),
            packet_tx,
        };
        let shared = &self.client.shared.0;
        let id = shared.with(|core| core.connect(ns.clone(), handle))?;
        let sender = SocketSender {
            inner: Arc::new(Inner {
                shared: Arc::clone(shared),
                ns,
                id,
                capacity,
                connection,
                reason: Arc::clone(&reason),
            }),
        };
        let receiver = SocketReceiver { packet_rx, reason };
        Ok((sender, receiver))
    }
}

/// Sends to one namespace, like `Socket.emit`. Clones share the namespace,
/// and dropping the last one disconnects it.
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
#[derive(Clone, Debug)]
pub struct SocketSender {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    shared: Arc<Shared>,
    ns: ByteString,
    /// Tells this socket from others that use the same name.
    id: u64,
    capacity: Arc<Semaphore>,
    /// The connection that replies can reach, or 0.
    connection: watch::Receiver<u64>,
    reason: Arc<SetOnce<CloseReason>>,
}

impl Inner {
    fn disconnect(&self) {
        self.shared.with(|core| core.disconnect(&self.ns, self.id));
    }

    fn message(
        &self,
        kind: char,
        id: Option<u64>,
        payload: &str,
        attachments: Vec<Bytes>,
        slot: OwnedSemaphorePermit,
    ) -> Message {
        let packet = ClientMessage {
            text: parser::encode(kind, &self.ns, attachments.len(), id, payload),
            attachments,
            receipt: None,
        };
        Message {
            packet,
            _slot: slot,
        }
    }

    async fn event(
        &self,
        payload: &str,
        attachments: Vec<Bytes>,
        ack_tx: Option<AckSender>,
    ) -> Result<(), SocketError> {
        check(payload, &attachments, true)?;
        let slot = Arc::clone(&self.capacity).acquire_owned().await;
        let slot = slot.map_err(|_| SocketError::Closed)?;
        let encode = |id| self.message(parser::EVENT, id, payload, attachments, slot);
        let waiter = ack_tx.map(Into::into);
        self.shared
            .with(|core| core.emit(&self.ns, self.id, waiter, encode))
    }

    async fn reply(
        &self,
        payload: &str,
        attachments: Vec<Bytes>,
        DynAckId { id, connection }: DynAckId,
    ) -> Result<(), SocketError> {
        check(payload, &attachments, false)?;
        // The buffer may stay full across a reconnection, which leaves the
        // reply without a recipient.
        let mut current = self.connection.clone();
        let slot = tokio::select! {
            _ = current.wait_for(|current| *current != connection) => {
                return Err(SocketError::Closed);
            }
            slot = Arc::clone(&self.capacity).acquire_owned() => slot,
        };
        let slot = slot.map_err(|_| SocketError::Closed)?;
        let message = self.message(parser::ACK, Some(id), payload, attachments, slot);
        self.shared
            .with(|core| core.reply(&self.ns, self.id, connection, message))
    }
}

/// Checks what the server would answer by closing the whole connection.
fn check(payload: &str, attachments: &[Bytes], event: bool) -> Result<(), SocketError> {
    let count = attachments.len();
    if count > MAX_ATTACHMENTS {
        return Err(SocketError::AttachmentCount { count });
    }
    parser::check_payload(payload, count, event).map_err(|_| SocketError::InvalidPayload)
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.disconnect();
    }
}

impl SocketSender {
    /// Emits an event and returns `()`, or an
    /// [`AckHandle`](crate::ack::AckHandle) when the event expects an ack.
    /// Waits while the send buffer is full.
    ///
    /// Success means the client accepted the event, which leaves once the
    /// server confirms the namespace, also after a reconnection. Only an ack
    /// shows that the server handled it. It leaves at most once.
    ///
    /// Socket.IO reserves `connect`, `connect_error`, `disconnect`,
    /// `disconnecting`, `newListener` and `removeListener`. The JavaScript
    /// server closes the whole connection if it receives one, so an event
    /// with such a name does not build.
    ///
    /// ```rust,compile_fail
    /// # use sioc::prelude::*;
    /// #[derive(EventType, SerializePayload)]
    /// struct Disconnect;
    ///
    /// # async fn run(tx: SocketSender) {
    /// tx.emit(Disconnect).await;
    /// # }
    /// # // Only code that may run evaluates the check.
    /// # type Task = std::pin::Pin<Box<dyn Future<Output = ()>>>;
    /// # let _: fn(SocketSender) -> Task = |tx| Box::pin(run(tx));
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`SocketError::Closed`] once the namespace ended, or an error
    /// if the payload fails to serialize.
    pub async fn emit<E>(&self, event: E) -> Result<<E::Ack as AckMarker>::Handle, SocketError>
    where
        E: EventType<Binary = NoBinary> + SerializePayload,
    {
        self.request(event, Vec::new()).await
    }

    /// Emits the event that `build` returns, with the attachments it adds,
    /// like [`emit`](Self::emit).
    ///
    /// # Errors
    ///
    /// Returns [`SocketError::AttachmentCount`] without attachments or with
    /// more than [`MAX_ATTACHMENTS`], or any error of [`emit`](Self::emit).
    pub async fn emit_binary<E>(
        &self,
        build: impl FnOnce(&mut AttachmentsBuilder) -> E,
    ) -> Result<<E::Ack as AckMarker>::Handle, SocketError>
    where
        E: EventType<Binary = HasBinary> + SerializePayload,
    {
        let (event, attachments) = attach(build)?;
        self.request(event, attachments).await
    }

    async fn request<E: EventType + SerializePayload>(
        &self,
        event: E,
        attachments: Vec<Bytes>,
    ) -> Result<<E::Ack as AckMarker>::Handle, SocketError> {
        const { assert!(!is_reserved(E::NAME), "Socket.IO reserves this event name") };
        let payload = event_to_json(&event)?;
        drop(event);
        let (ack_tx, handle) = E::Ack::request();
        self.inner.event(&payload, attachments, ack_tx).await?;
        Ok(handle)
    }

    /// Replies to a received event. The reply goes only to the connection
    /// that delivered the event, unlike in socket.io-client, whose callback
    /// writes to whatever connection is current.
    ///
    /// # Errors
    ///
    /// Returns [`SocketError::Closed`] once that connection ended, or an
    /// error if the payload fails to serialize.
    pub async fn acknowledge<A>(&self, id: AckId<A>, ack: A) -> Result<(), SocketError>
    where
        A: AckType<Binary = NoBinary> + SerializePayload,
    {
        let payload = ack_to_json(&ack)?;
        drop(ack);
        self.inner.reply(&payload, Vec::new(), id.into_dyn()).await
    }

    /// Replies with the ack that `build` returns and the attachments it adds,
    /// like [`acknowledge`](Self::acknowledge).
    ///
    /// # Errors
    ///
    /// Returns [`SocketError::AttachmentCount`] without attachments or with
    /// more than [`MAX_ATTACHMENTS`], or any error of
    /// [`acknowledge`](Self::acknowledge).
    pub async fn acknowledge_binary<A>(
        &self,
        id: AckId<A>,
        build: impl FnOnce(&mut AttachmentsBuilder) -> A,
    ) -> Result<(), SocketError>
    where
        A: AckType<Binary = HasBinary> + SerializePayload,
    {
        let (ack, attachments) = attach(build)?;
        let payload = ack_to_json(&ack)?;
        drop(ack);
        self.inner.reply(&payload, attachments, id.into_dyn()).await
    }

    /// Sends a packet that carries its own JSON.
    ///
    /// # Errors
    ///
    /// Returns [`SocketError::InvalidPayload`] if the protocol does not allow
    /// the payload or reserves the event name, or any error of the typed
    /// methods.
    pub async fn send(&self, packet: ClientPacket) -> Result<(), SocketError> {
        match packet {
            ClientPacket::Event {
                payload,
                ack_tx,
                attachments,
            } => {
                // Typed events check their name when they compile.
                if crate::payload::event_name(&payload).is_ok_and(|name| is_reserved(&name)) {
                    return Err(SocketError::InvalidPayload);
                }
                self.inner.event(&payload, attachments, ack_tx).await
            }
            ClientPacket::Ack {
                payload,
                id,
                attachments,
            } => self.inner.reply(&payload, attachments, id).await,
        }
    }

    /// Disconnects the namespace for every clone, like `Socket.disconnect`.
    /// A confirmed namespace sends the packets accepted before the call, then
    /// DISCONNECT. An unconfirmed one drops its buffer.
    pub fn disconnect(&self) {
        self.inner.disconnect();
    }

    /// Waits until the namespace ends and returns why. A reconnection does
    /// not end it.
    pub async fn closed(&self) -> CloseReason {
        self.inner.reason.wait().await.clone()
    }
}

/// Runs the closure of a binary emit or ack.
fn attach<T>(
    build: impl FnOnce(&mut AttachmentsBuilder) -> T,
) -> Result<(T, Vec<Bytes>), SocketError> {
    let mut builder = AttachmentsBuilder::new();
    let payload = build(&mut builder);
    match builder.finish() {
        empty if empty.is_empty() => Err(SocketError::AttachmentCount { count: 0 }),
        attachments => Ok((payload, attachments)),
    }
}

const fn is_reserved(name: &str) -> bool {
    matches!(
        name.as_bytes(),
        b"connect"
            | b"connect_error"
            | b"disconnect"
            | b"disconnecting"
            | b"newListener"
            | b"removeListener"
    )
}

/// Receives from one namespace. When it is full, every namespace of the client
/// waits until it takes a packet. If that takes too long, no pong goes out and
/// the server drops the connection. Drain receivers continuously, or drop the
/// ones you do not need.
///
/// It yields what the server sends, so a reconnection shows up as another
/// [`ServerPacket::Connect`]. It ends with the namespace, after the packets it
/// already holds. Dropping it does not disconnect the namespace.
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
#[derive(Debug)]
pub struct SocketReceiver {
    packet_rx: mpsc::Receiver<ServerPacket>,
    reason: Arc<SetOnce<CloseReason>>,
}

impl SocketReceiver {
    /// Returns why the namespace ended, or `None` while it is open. Packets
    /// may still wait in the receiver.
    #[must_use]
    pub fn close_reason(&self) -> Option<&CloseReason> {
        self.reason.get()
    }

    /// Receives the next packet, or `None` at the end. Cancel safe.
    pub async fn recv(&mut self) -> Option<ServerPacket> {
        self.packet_rx.recv().await
    }

    /// Receives the next packet without waiting.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] while no packet is ready, or
    /// [`TryRecvError::Disconnected`] at the end.
    pub fn try_recv(&mut self) -> Result<ServerPacket, TryRecvError> {
        self.packet_rx.try_recv()
    }

    /// Returns how many packets wait in the queue that
    /// [`ChannelConfig::receiver`] bounds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.packet_rx.len()
    }

    /// Returns whether no packet waits in the queue, as [`len`](Self::len)
    /// counts.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.packet_rx.is_empty()
    }

    /// Receives the next event as `E`, skipping other packets, or `None` at
    /// the end. Cancel safe.
    ///
    /// # Errors
    ///
    /// Returns an error if the event does not convert into `E`.
    pub async fn listen<E: TryFrom<DynEvent>>(&mut self) -> Result<Option<E>, E::Error> {
        loop {
            match self.recv().await {
                None => return Ok(None),
                Some(ServerPacket::Event(event)) => return E::try_from(event).map(Some),
                Some(_) => {}
            }
        }
    }
}
