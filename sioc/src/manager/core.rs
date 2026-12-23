//! Namespace handles and the driver share this state under one lock.
//! Each socket buffers events until CONNECT, like socket.io-client's
//! `sendBuffer`. The driver submits confirmed sockets' packets in queue order.
//! Submission transfers ownership to the engine. Only then can a request
//! receive an ack, and it can never return to the send buffer.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use bytestring::ByteString;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::engine::{ClientMessage, ServerMessage};
use crate::error::{SessionError, SocketError, TerminalError};
use crate::packet::{ClientPacket, DynAck, DynAckId, ServerPacket};
use crate::parser::{self, Decoded, Decoder};

/// What a namespace's handles share with the manager.
#[derive(Debug)]
pub(crate) struct Handles {
    /// The encoded CONNECT payload, empty for none.
    pub auth: ByteString,
    /// Slots for accepted packets that have not reached the engine.
    pub capacity: Arc<Semaphore>,
    pub closed: CancellationToken,
    pub packet_tx: mpsc::Sender<ServerPacket>,
    /// The final server packet or connection failure bypasses the data queue.
    pub end_tx: oneshot::Sender<Result<ServerPacket, TerminalError>>,
}

impl Handles {
    fn end(self, result: Option<Result<ServerPacket, TerminalError>>) {
        self.capacity.close();
        self.closed.cancel();
        if let Some(result) = result {
            let _ = self.end_tx.send(result);
        }
    }
}

#[derive(Debug)]
struct Socket {
    handles: Handles,
    state: State,
}

#[derive(Debug)]
struct Connection {
    token: Arc<CancellationToken>,
    acks: HashMap<u64, oneshot::Sender<DynAck>>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.token.cancel();
    }
}

impl Socket {
    fn owns(&self, id: &DynAckId) -> bool {
        matches!((&self.state, &id.connection),
            (State::Connected(connection), Some(source)) if Arc::ptr_eq(source, &connection.token))
    }
}

#[derive(Debug)]
enum State {
    /// `sent` records whether the engine has accepted CONNECT.
    Connecting {
        buffer: VecDeque<Queued>,
        sent: bool,
    },
    Connected(Connection),
}

#[derive(Debug)]
enum Closing {
    AwaitingConnect,
    Flushing,
    /// The engine has DISCONNECT and will report this receipt.
    Leaving(u64),
}

#[derive(Debug)]
struct Queued {
    message: ClientMessage,
    delivery: Delivery,
    permit: OwnedSemaphorePermit,
}

#[derive(Debug)]
enum Delivery {
    Event,
    Request(u64, oneshot::Sender<DynAck>),
    /// A reply or a packet flushing after a local disconnect.
    ThisSession,
}

#[derive(Debug)]
enum Write {
    Connect(ByteString),
    Disconnect(ByteString),
    Packet(ByteString, Queued),
}

/// A packet for a full receiver, which holds back every later message until
/// the receiver takes it or its namespace ends.
#[derive(Debug)]
pub(crate) struct Blocked {
    pub tx: mpsc::Sender<ServerPacket>,
    pub closed: CancellationToken,
    pub packet: ServerPacket,
}

/// A name in `sockets` has live handles. A name in `closing` has a predecessor
/// that still owns the wire. Both entries can coexist while a replacement
/// buffers events. Neither exists once the namespace is free.
///
/// Ownership passes when the server has processed DISCONNECT or ends the
/// namespace itself. Only that owner can have packets in the engine queue.
/// The sender semaphore identifies the handles across reconnects. The
/// connection token identifies one session for replies.
#[derive(Debug)]
pub(crate) struct Core {
    sockets: BTreeMap<ByteString, Socket>,
    closing: BTreeMap<ByteString, Closing>,
    next_ack_id: u64,
    last_receipt: u64,
    queue: VecDeque<Write>,
    decoder: Decoder,
    /// Whether an engine is open.
    open: bool,
    /// A live `Client` can still connect to another namespace.
    client: bool,
    /// Set when the driver ends, after which nothing opens.
    shut_down: bool,
}

impl Core {
    pub fn new() -> Self {
        Self {
            sockets: BTreeMap::new(),
            closing: BTreeMap::new(),
            next_ack_id: 0,
            last_receipt: 0,
            queue: VecDeque::new(),
            decoder: Decoder::default(),
            open: false,
            client: true,
            shut_down: false,
        }
    }

    pub fn connect(&mut self, ns: ByteString, handles: Handles) -> Result<(), SocketError> {
        if self.shut_down {
            return Err(SocketError::Closed);
        }
        if self.sockets.contains_key(&ns) {
            return Err(SocketError::NamespaceConflict { ns });
        }
        if self.open && !self.closing.contains_key(&ns) {
            self.queue.push_back(Write::Connect(ns.clone()));
        }
        let socket = Socket {
            handles,
            state: State::Connecting {
                buffer: VecDeque::new(),
                sent: false,
            },
        };
        self.sockets.insert(ns, socket);
        Ok(())
    }

    /// Whether a reply to `id` can go out, which [`send`](Self::send) checks
    /// again once the reply holds a slot.
    pub fn can_reply(&self, ns: &str, id: &DynAckId) -> bool {
        self.sockets.get(ns).is_some_and(|socket| socket.owns(id))
    }

    /// Accepts a packet. Ack ids are assigned now, like `Socket.emit` does.
    pub fn send(
        &mut self,
        ns: &ByteString,
        packet: ClientPacket,
        permit: OwnedSemaphorePermit,
    ) -> Result<(), SocketError> {
        let socket = self
            .sockets
            .get_mut(ns)
            .filter(|socket| Arc::ptr_eq(&socket.handles.capacity, permit.semaphore()))
            .ok_or(SocketError::Closed)?;
        let encode = |kind, id, payload: &str, attachments: Option<Vec<Bytes>>| {
            let attachments = attachments.unwrap_or_default();
            ClientMessage {
                text: parser::encode(kind, ns, attachments.len(), id, payload),
                attachments,
                receipt: None,
            }
        };
        let (message, delivery) = match packet {
            ClientPacket::Event {
                payload,
                ack_tx,
                attachments,
            } => {
                let (id, delivery) = match ack_tx {
                    Some(tx) => {
                        let id = self.next_ack_id;
                        self.next_ack_id += 1;
                        (Some(id), Delivery::Request(id, tx))
                    }
                    None => (None, Delivery::Event),
                };
                (encode(parser::EVENT, id, &payload, attachments), delivery)
            }
            ClientPacket::Ack {
                payload,
                id,
                attachments,
            } => {
                if !socket.owns(&id) {
                    return Err(SocketError::Closed);
                }
                let message = encode(parser::ACK, Some(id.id), &payload, attachments);
                (message, Delivery::ThisSession)
            }
        };
        let queued = Queued {
            message,
            delivery,
            permit,
        };
        match &mut socket.state {
            State::Connecting { buffer, .. } => buffer.push_back(queued),
            State::Connected(_) => self.queue.push_back(Write::Packet(ns.clone(), queued)),
        }
        Ok(())
    }

    /// Closes `ns` for its handles, like `Socket.disconnect`. A confirmed
    /// namespace sends DISCONNECT after the packets accepted before it. An
    /// unconfirmed one drops its buffer. If CONNECT already left, only a
    /// late success permits DISCONNECT on the shared engine.
    pub fn disconnect(&mut self, ns: &str, capacity: &Arc<Semaphore>) {
        if self
            .sockets
            .get(ns)
            .is_none_or(|socket| !Arc::ptr_eq(&socket.handles.capacity, capacity))
        {
            return;
        }
        let (ns, socket) = self.sockets.remove_entry(ns).expect("found above");
        self.decoder.discard(&ns);
        match socket.state {
            State::Connected(_) => {
                for write in &mut self.queue {
                    if let Write::Packet(_, queued) = write
                        && Arc::ptr_eq(queued.permit.semaphore(), capacity)
                    {
                        queued.delivery = Delivery::ThisSession;
                    }
                }
                self.flush(ns);
            }
            State::Connecting { sent: true, .. } => {
                self.closing.insert(ns, Closing::AwaitingConnect);
            }
            State::Connecting { sent: false, .. } => self
                .queue
                .retain(|write| !matches!(write, Write::Connect(name) if *name == ns)),
        }
        socket.handles.end(None);
    }

    fn discard_writes(&mut self, ns: &str) {
        self.queue.retain(|write| match write {
            Write::Connect(name) | Write::Disconnect(name) | Write::Packet(name, _) => name != ns,
        });
    }

    fn flush(&mut self, ns: ByteString) {
        self.closing.insert(ns.clone(), Closing::Flushing);
        self.queue.push_back(Write::Disconnect(ns));
    }

    fn release(&mut self, ns: ByteString) {
        self.closing.remove(&ns);
        if self.sockets.contains_key(&ns) {
            self.queue.push_back(Write::Connect(ns));
        }
    }

    /// Frees the names whose DISCONNECT the server has processed.
    pub fn processed(&mut self, receipt: u64) {
        let left: Vec<_> = self
            .closing
            .iter()
            .filter(|(_, closing)| matches!(closing, Closing::Leaving(id) if *id <= receipt))
            .map(|(ns, _)| ns.clone())
            .collect();
        for ns in left {
            self.release(ns);
        }
    }

    pub fn drop_client(&mut self) {
        self.client = false;
    }

    /// Keep the engine until the last namespace finishes flushing.
    pub fn wants_engine(&self) -> bool {
        !self.sockets.is_empty() || !self.queue.is_empty()
    }

    /// Whether nothing can need an engine again.
    pub fn finished(&self) -> bool {
        !self.client && self.sockets.is_empty()
    }

    pub fn has_message(&self) -> bool {
        !self.queue.is_empty()
    }

    /// Sends CONNECT for every namespace on a new engine.
    pub fn opened(&mut self) {
        self.open = true;
        let connects = self.sockets.keys().cloned().map(Write::Connect);
        self.queue.extend(connects);
    }

    /// Returns the next message for the engine.
    pub fn next_message(&mut self) -> Option<ClientMessage> {
        let (text, receipt) = match self.queue.pop_front()? {
            Write::Connect(ns) => {
                let socket = self
                    .sockets
                    .get_mut(&ns)
                    .expect("disconnect removes pending CONNECT");
                let State::Connecting { sent, .. } = &mut socket.state else {
                    unreachable!("only unconfirmed namespaces queue CONNECT");
                };
                *sent = true;
                let auth = &socket.handles.auth;
                (parser::encode(parser::CONNECT, &ns, 0, None, auth), None)
            }
            Write::Disconnect(ns) => {
                let text = parser::encode(parser::DISCONNECT, &ns, 0, None, "");
                self.last_receipt += 1;
                self.closing.insert(ns, Closing::Leaving(self.last_receipt));
                (text, Some(self.last_receipt))
            }
            Write::Packet(ns, queued) => {
                if let Delivery::Request(id, tx) = queued.delivery
                    && !tx.is_closed()
                {
                    let Some(Socket {
                        state: State::Connected(connection),
                        ..
                    }) = self.sockets.get_mut(&ns)
                    else {
                        unreachable!("disconnect drops request waiters");
                    };
                    let acks = &mut connection.acks;
                    // Scanning on every request makes a burst quadratic.
                    if acks.len() == acks.capacity() {
                        acks.retain(|_, tx| !tx.is_closed());
                    }
                    acks.insert(id, tx);
                }
                return Some(queued.message);
            }
        };
        Some(ClientMessage {
            text,
            attachments: Vec::new(),
            receipt,
        })
    }

    /// Like `Socket.onclose`, fail submitted requests and keep unsent events.
    pub fn closed(&mut self) {
        self.open = false;
        self.closing.clear();
        self.decoder.reset();
        for socket in self.sockets.values_mut() {
            match &mut socket.state {
                State::Connecting { sent, .. } => *sent = false,
                State::Connected(_) => {
                    socket.state = State::Connecting {
                        buffer: VecDeque::new(),
                        sent: false,
                    };
                }
            }
        }
        for write in self.queue.drain(..) {
            if let Write::Packet(ns, queued) = write
                && !matches!(queued.delivery, Delivery::ThisSession)
                && let Some(Socket {
                    state: State::Connecting { buffer, .. },
                    ..
                }) = self.sockets.get_mut(&ns)
            {
                buffer.push_back(queued);
            }
        }
    }

    /// Decodes and routes a message from the engine, like `Socket.onpacket`.
    pub fn receive(&mut self, message: ServerMessage) -> Result<Option<Blocked>, SessionError> {
        let Some((ns, decoded)) = self.decoder.add(message)? else {
            return Ok(None);
        };
        if let Some(closing) = self.closing.get(&ns) {
            match (closing, decoded) {
                (Closing::AwaitingConnect, Decoded::Packet(ServerPacket::Connect(_))) => {
                    self.flush(ns)
                }
                (Closing::Flushing, Decoded::Packet(ServerPacket::Disconnect))
                | (Closing::AwaitingConnect, Decoded::Packet(ServerPacket::ConnectError(_))) => {
                    self.discard_writes(&ns);
                    self.release(ns);
                }
                _ => {}
            }
            return Ok(None);
        }
        let Some(socket) = self.sockets.get_mut(&ns) else {
            tracing::debug!("ignored packet for a closed namespace");
            return Ok(None);
        };
        let packet = match decoded {
            Decoded::Ack(id, ack) => {
                if let State::Connected(connection) = &mut socket.state
                    && let Some(tx) = connection.acks.remove(&id)
                {
                    let _ = tx.send(ack);
                }
                return Ok(None);
            }
            Decoded::Packet(packet) => packet,
        };
        let packet = match (packet, &mut socket.state) {
            (ServerPacket::Connect(connect), State::Connecting { buffer, sent: true }) => {
                self.queue.extend(
                    buffer
                        .drain(..)
                        .map(|queued| Write::Packet(ns.clone(), queued)),
                );
                socket.state = State::Connected(Connection {
                    token: Arc::new(CancellationToken::new()),
                    acks: HashMap::new(),
                });
                ServerPacket::Connect(connect)
            }
            (ServerPacket::Event(mut event), State::Connected(connection)) => {
                if let Some(id) = &mut event.id {
                    id.connection = Some(Arc::clone(&connection.token));
                }
                ServerPacket::Event(event)
            }
            // A DISCONNECT crossing a replacement CONNECT belongs to the
            // old socket. Refusal of a pending CONNECT uses CONNECT_ERROR.
            (packet @ ServerPacket::Disconnect, State::Connected(_))
            | (
                packet @ ServerPacket::ConnectError(_),
                State::Connected(_) | State::Connecting { sent: true, .. },
            ) => {
                let socket = self.sockets.remove(&ns).expect("found above");
                self.discard_writes(&ns);
                socket.handles.end(Some(Ok(packet)));
                return Ok(None);
            }
            _ => {
                tracing::debug!("ignored packet out of place");
                return Ok(None);
            }
        };
        let handles = &socket.handles;
        Ok(match handles.packet_tx.try_send(packet) {
            Err(mpsc::error::TrySendError::Full(packet)) => Some(Blocked {
                tx: handles.packet_tx.clone(),
                closed: handles.closed.clone(),
                packet,
            }),
            // A dropped receiver discards packets.
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => None,
        })
    }

    /// Ends every namespace, when reconnection gives up or is off.
    pub fn end_all(&mut self, failure: Option<TerminalError>) {
        for socket in std::mem::take(&mut self.sockets).into_values() {
            socket.handles.end(failure.map(Err));
        }
        self.queue.clear();
    }

    /// Ends everything when the driver stops, so no handle waits for it.
    pub fn shut_down(&mut self) {
        self.shut_down = true;
        self.end_all(None);
    }
}
