//! The client and its namespace handles, like socket.io-client's `Manager`
//! and `Socket`.

use std::sync::Arc;
use std::time::Duration;

use bytestring::ByteString;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::ack::Acknowledge;
use crate::engine;
pub use crate::engine::{Transport, WebSocketConnector, WebSocketStream};
use crate::error::{SessionError, SocketError, TerminalError, TryRecvError};
use crate::event::Emit;
use crate::manager::{Backoff, Handles, Shared};
use crate::marker::{AckId, AckMarker, AckType, BinaryMarker};
use crate::packet::{ClientPacket, DynEvent, ServerPacket};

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
pub struct ClientBuilder<C = ()> {
    url: Url,
    path: String,
    http: reqwest::Client,
    connector: C,
    transport: Transport,
    channels: ChannelConfig,
    reconnection: Option<ReconnectionConfig>,
    timeout: Option<Duration>,
}

impl<C> std::fmt::Debug for ClientBuilder<C> {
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
            connector: (),
            transport: Transport::default(),
            channels: ChannelConfig::default(),
            reconnection: Some(ReconnectionConfig::default()),
            timeout: Some(Duration::from_secs(20)),
        }
    }
}

impl<C: WebSocketConnector> ClientBuilder<C> {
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

    /// Sets how WebSocket connections open, for example with custom TLS.
    pub fn websocket_connector<C2: WebSocketConnector>(self, connector: C2) -> ClientBuilder<C2> {
        ClientBuilder {
            url: self.url,
            path: self.path,
            http: self.http,
            connector,
            transport: self.transport,
            channels: self.channels,
            reconnection: self.reconnection,
            timeout: self.timeout,
        }
    }

    /// Sets the first transport (default: polling, upgraded to WebSocket).
    pub fn transport(mut self, transport: Transport) -> Self {
        self.transport = transport;
        self
    }

    /// Sets the queue capacities, which must be positive (default: 32 each).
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
    /// Panics outside a Tokio runtime or if a capacity is zero.
    pub fn open(self) -> Result<Client, url::ParseError> {
        let ChannelConfig {
            engine,
            sender,
            receiver,
        } = self.channels;
        assert!(
            engine > 0 && sender > 0 && receiver > 0,
            "channel capacities must be positive"
        );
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
    shared: ClientHandle,
    task: JoinHandle<()>,
    channels: ChannelConfig,
}

/// Lets the task end with the last namespace once the client drops.
#[derive(Debug)]
struct ClientHandle(Arc<Shared>);

impl Drop for ClientHandle {
    fn drop(&mut self) {
        self.0.with(crate::manager::Core::drop_client);
    }
}

impl Client {
    /// Spawns the manager, which opens each engine with `open`.
    pub(crate) fn start<C, F>(open: C, backoff: Option<Backoff>, channels: ChannelConfig) -> Self
    where
        C: FnMut() -> F + Send + 'static,
        F: Future<Output = Result<engine::Engine, SessionError>> + Send + 'static,
    {
        let shared = Arc::new(Shared::new());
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
    /// one disconnects the namespace. If an earlier CONNECT for this name
    /// is still pending, the new CONNECT waits for its answer or session loss.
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
        let closed = CancellationToken::new();
        let (packet_tx, packet_rx) = mpsc::channel(receiver);
        let (end_tx, end_rx) = oneshot::channel();
        let handles = Handles {
            auth: self.auth?,
            capacity: Arc::clone(&capacity),
            closed: closed.clone(),
            packet_tx,
            end_tx,
        };
        let shared = &self.client.shared.0;
        shared
            .with(|core| core.connect(ns.clone(), handles))
            .ok_or(SocketError::Closed)??;
        let sender = SocketSender {
            inner: Arc::new(Inner {
                shared: Arc::clone(shared),
                ns,
                capacity,
                closed,
            }),
        };
        let receiver = SocketReceiver {
            packet_rx,
            end_rx,
            terminal_error: None,
        };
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
    capacity: Arc<Semaphore>,
    closed: CancellationToken,
}

impl Inner {
    fn disconnect(&self) {
        self.shared
            .with(|core| core.disconnect(&self.ns, &self.capacity));
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.disconnect();
    }
}

impl SocketSender {
    /// Sends a packet that [`emit`](Self::emit) or
    /// [`acknowledge`](Self::acknowledge) built. Waits while the send buffer
    /// is full.
    ///
    /// # Errors
    ///
    /// Returns [`SocketError::AttachmentCount`] for an invalid number of
    /// attachments and [`SocketError::InvalidBinaryPayload`] for a malformed
    /// binary header or placeholder. [`SocketError::Closed`] means the
    /// namespace ended or the reply belongs to a connection that ended.
    pub async fn send(&self, packet: ClientPacket) -> Result<(), SocketError> {
        let Inner {
            shared,
            ns,
            capacity,
            ..
        } = &*self.inner;
        let (payload, attachments) = match &packet {
            ClientPacket::Event {
                payload,
                attachments,
                ..
            }
            | ClientPacket::Ack {
                payload,
                attachments,
                ..
            } => (payload, attachments),
        };
        if let Some(attachments) = attachments {
            let count = attachments.len();
            if !(1..=crate::binary::MAX_ATTACHMENTS).contains(&count) {
                return Err(SocketError::AttachmentCount { count });
            }
            crate::parser::check_binary(
                payload,
                count,
                matches!(packet, ClientPacket::Event { .. }),
            )
            .map_err(|_| SocketError::InvalidBinaryPayload)?;
        }
        let slot = Arc::clone(capacity).acquire_owned();
        let permit = if let ClientPacket::Ack { id, .. } = &packet {
            let connection = id.connection.as_ref().ok_or(SocketError::Closed)?;
            if !shared.with(|core| core.can_reply(ns, id)).unwrap_or(false) {
                return Err(SocketError::Closed);
            }
            tokio::select! {
                () = connection.cancelled() => return Err(SocketError::Closed),
                permit = slot => permit,
            }
        } else {
            slot.await
        }
        .map_err(|_| SocketError::Closed)?;
        shared
            .with(|core| core.send(ns, packet, permit))
            .ok_or(SocketError::Closed)?
    }

    /// Emits an event and returns `()`, or an
    /// [`AckHandle`](crate::ack::AckHandle) when the event expects an ack.
    /// Success means the client accepted the event, which waits for the
    /// namespace's confirmation, also across reconnections.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to serialize, or any error of
    /// [`send`](Self::send).
    pub async fn emit<E, A, B>(&self, event: E) -> Result<E::Output, SocketError>
    where
        E: Emit<A, B>,
        A: AckMarker,
        B: BinaryMarker,
    {
        let (packet, output) = event.prepare()?;
        self.send(packet).await?;
        Ok(output)
    }

    /// Replies to a received event. The reply goes only to the connection
    /// that delivered the event, so after a reconnection it fails with
    /// [`SocketError::Closed`], unlike socket.io-client, whose callback
    /// writes to whatever connection is current.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload fails to serialize, or any error of
    /// [`send`](Self::send).
    pub async fn acknowledge<T, A, B>(&self, id: AckId<A>, ack: T) -> Result<(), SocketError>
    where
        T: Acknowledge<A, B>,
        A: AckType,
        B: BinaryMarker,
    {
        self.send(ack.into_client_packet(id)?).await
    }

    /// Disconnects the namespace for every clone, like `Socket.disconnect`.
    /// A confirmed namespace sends the packets accepted before the call, then
    /// DISCONNECT. An unconfirmed one drops its buffer.
    pub fn disconnect(&self) {
        self.inner.disconnect();
    }

    /// Waits until the namespace stops accepting packets: after a disconnect
    /// by either side, a refused CONNECT, or the end of reconnection. A
    /// reconnection does not end it.
    pub async fn closed(&self) {
        self.inner.closed.cancelled().await;
    }
}

/// Receives from one namespace. When a packet cannot fit in the receiver,
/// delivery stalls for every namespace. A ping trapped behind unread data
/// can then expire the heartbeat. Drain receivers continuously.
///
/// It yields what the server sends, so a reconnection shows up as another
/// [`ServerPacket::Connect`]. It ends after a server
/// [`ServerPacket::Disconnect`] or [`ServerPacket::ConnectError`], a client
/// disconnect, or the end of reconnection. Dropping it does not disconnect
/// the namespace. When the engine ends, packets that no longer fit in the
/// receiver are lost.
///
/// See [Typed events and acks](../index.html#typed-events-and-acks).
#[derive(Debug)]
pub struct SocketReceiver {
    packet_rx: mpsc::Receiver<ServerPacket>,
    end_rx: oneshot::Receiver<Result<ServerPacket, TerminalError>>,
    terminal_error: Option<TerminalError>,
}

impl SocketReceiver {
    /// Returns the last connection failure after [`recv`](Self::recv) or
    /// [`listen`](Self::listen) returns `None`, or [`try_recv`](Self::try_recv)
    /// reports disconnection. Returns `None` before then, on local disconnect,
    /// or when the server ended just this namespace.
    #[must_use]
    pub fn terminal_error(&self) -> Option<TerminalError> {
        self.terminal_error
    }

    // Handles::end sends the final result before dropping the packet sender.
    // Once the queue drains, the oneshot is ready or closed.
    fn finish(&mut self) -> Option<ServerPacket> {
        match self.end_rx.try_recv().ok()? {
            Ok(packet) => Some(packet),
            Err(error) => {
                self.terminal_error = Some(error);
                None
            }
        }
    }

    /// Receives the next packet, or `None` at the end. Cancel safe.
    pub async fn recv(&mut self) -> Option<ServerPacket> {
        if let Some(packet) = self.packet_rx.recv().await {
            return Some(packet);
        }
        self.finish()
    }

    /// Receives the next packet without waiting.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] while no packet is ready, or
    /// [`TryRecvError::Disconnected`] at the end.
    pub fn try_recv(&mut self) -> Result<ServerPacket, TryRecvError> {
        match self.packet_rx.try_recv() {
            Ok(packet) => Ok(packet),
            Err(mpsc::error::TryRecvError::Empty) => Err(TryRecvError::Empty),
            Err(mpsc::error::TryRecvError::Disconnected) => {
                self.finish().ok_or(TryRecvError::Disconnected)
            }
        }
    }

    /// Returns how many packets wait in the queue that
    /// [`ChannelConfig::receiver`] bounds. A final `Disconnect` or
    /// `ConnectError` waits outside it.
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
