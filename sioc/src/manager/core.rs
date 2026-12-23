//! Every decision of the manager, as state without I/O. `docs/spec.md` lists
//! the rules, and `checker.rs` runs this code through every state it can
//! reach in a small configuration.
//!
//! Each [`Name`] decides from its own fields alone, so namespaces only meet
//! in the order of submission, the held packet and the engine they share.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};

use bytestring::ByteString;

use crate::error::{CloseReason, SocketError, TerminalError};
use crate::packet::{DynAck, ServerPacket};
use crate::parser::Decoded;

/// The manager's end of a `SocketSender` and `SocketReceiver` pair. The core
/// never looks inside, so tests can use plain values.
pub(crate) trait Handle {
    /// Returns the packet if the receiver is full.
    fn offer(&mut self, packet: ServerPacket) -> Result<(), ServerPacket>;
    /// Tells waiting replies which connection they can still reach.
    fn connection(&mut self, connection: Option<u64>);
    fn end(self, reason: CloseReason);
}

/// Resolves one request.
pub(crate) trait Waiter {
    /// From now on the server may see the request, whatever happens next.
    fn submitted(&mut self);
    fn resolve(self, ack: DynAck);
    /// Whether nobody waits for the ack anymore.
    fn abandoned(&self) -> bool;
}

/// `M` is an encoded packet that keeps its send slot until it is dropped.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq, Hash))]
pub(crate) struct Core<H, M, W> {
    pub(super) names: BTreeMap<ByteString, Name<H, M, W>>,
    /// The last name that submitted, so that the next one gets a turn.
    pub(super) turn: ByteString,
    /// A packet for a full receiver, which holds back every later one.
    pub(super) held: Option<(ByteString, ServerPacket)>,
    /// Numbers sockets, requests and receipts, and never repeats.
    pub(super) next_id: u64,
    pub(super) engine: Engine,
    /// A `Client` can still connect to another namespace.
    pub(super) client: bool,
    /// The driver ended, so nothing opens anymore.
    pub(super) shut_down: bool,
}

/// What one namespace has with the application and with the server.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq, Hash))]
pub(super) struct Name<H, M, W> {
    pub(super) socket: Option<Socket<H, M, W>>,
    pub(super) wire: Wire<M, W>,
}

#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq, Hash))]
pub(super) struct Socket<H, M, W> {
    pub(super) id: u64,
    pub(super) handle: H,
    /// Accepted packets that the engine does not have yet.
    pub(super) unsent: VecDeque<(M, Kind<W>)>,
}

#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq, Hash))]
pub(super) enum Kind<W> {
    Event,
    Request(u64, W),
    /// Belongs to the current connection, unlike events.
    Reply,
}

/// What the server was told about the name in this session. `Connecting` and
/// `Connected` belong to the socket. The later states belong to a socket that
/// left, and its successor waits until they return to `Idle`.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq, Hash))]
pub(super) enum Wire<M, W> {
    Idle,
    /// CONNECT is out and the server has not answered.
    Connecting,
    Connected {
        connection: u64,
        acks: BTreeMap<u64, W>,
        /// How many waiters make the next look for abandoned ones due.
        crowd: usize,
    },
    /// The socket left while `Connecting`. A confirmation needs DISCONNECT.
    Abandoned,
    /// The rest of what the socket sent, and then DISCONNECT.
    Flushing(VecDeque<M>),
    /// DISCONNECT is out and the engine will report this receipt.
    Disconnecting(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Engine {
    Idle,
    /// An attempt is running, or the delay before it.
    Opening,
    Open,
}

/// What the driver does before it waits again.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Opens an engine with a fresh retry budget.
    Open,
    /// Drops the attempt or the delay.
    Cancel,
    Close,
    /// Ends after the engines that are still closing.
    Finish,
    Wait,
}

pub(crate) enum Write<'a, H, M> {
    Connect(ByteString, &'a H),
    Message(M),
    Disconnect(ByteString, u64),
}

impl<H: Handle, M, W: Waiter> Name<H, M, W> {
    pub(super) fn ready(&self) -> bool {
        match &self.wire {
            Wire::Idle => self.socket.is_some(),
            Wire::Connected { .. } => self.socket.iter().any(|socket| !socket.unsent.is_empty()),
            Wire::Flushing(_) => true,
            _ => false,
        }
    }

    fn is_over(&self) -> bool {
        self.socket.is_none() && matches!(self.wire, Wire::Idle)
    }

    fn needs_engine(&self) -> bool {
        self.socket.is_some() || matches!(self.wire, Wire::Flushing(_))
    }

    /// The application or a full receiver ends the socket. What it sent on a
    /// confirmed connection still goes out.
    fn leave(&mut self, reason: CloseReason) {
        let Some(socket) = self.socket.take() else {
            return;
        };
        self.wire = match std::mem::replace(&mut self.wire, Wire::Idle) {
            Wire::Connecting => Wire::Abandoned,
            Wire::Connected { .. } => {
                let flush = |(message, kind): (M, Kind<W>)| {
                    if let Kind::Request(_, mut waiter) = kind {
                        waiter.submitted();
                    }
                    message
                };
                Wire::Flushing(socket.unsent.into_iter().map(flush).collect())
            }
            wire => wire,
        };
        socket.handle.end(reason);
    }

    /// The server ended the connection, after which it accepts only CONNECT.
    fn end(&mut self, reason: CloseReason) {
        self.wire = Wire::Idle;
        if let Some(socket) = self.socket.take() {
            socket.handle.end(reason);
        }
    }

    /// The session ended. Events that never left go out on the next one.
    fn lose(&mut self) {
        self.wire = Wire::Idle;
        if let Some(socket) = &mut self.socket {
            socket
                .unsent
                .retain(|(_, kind)| !matches!(kind, Kind::Reply));
            socket.handle.connection(None);
        }
    }

    fn write(&mut self, ns: ByteString, next_id: &mut u64) -> Option<Write<'_, H, M>> {
        match (&mut self.wire, &mut self.socket) {
            (wire @ Wire::Idle, Some(socket)) => {
                *wire = Wire::Connecting;
                Some(Write::Connect(ns, &socket.handle))
            }
            (Wire::Connected { acks, crowd, .. }, Some(socket)) => {
                let (message, kind) = socket.unsent.pop_front()?;
                if let Kind::Request(id, mut waiter) = kind
                    && !waiter.abandoned()
                {
                    waiter.submitted();
                    // Scanning on every request makes a burst quadratic.
                    if acks.len() >= *crowd {
                        acks.retain(|_, waiter| !waiter.abandoned());
                        *crowd = CROWD.max(2 * acks.len());
                    }
                    acks.insert(id, waiter);
                }
                Some(Write::Message(message))
            }
            (Wire::Flushing(messages), _) => {
                if let Some(message) = messages.pop_front() {
                    return Some(Write::Message(message));
                }
                let receipt = fresh(next_id);
                self.wire = Wire::Disconnecting(receipt);
                Some(Write::Disconnect(ns, receipt))
            }
            _ => None,
        }
    }

    /// Returns a packet for the receiver. Anything out of place is ignored,
    /// because it can cross what this client sent.
    fn receive(
        &mut self,
        packet: Decoded,
        connection: impl FnOnce() -> u64,
    ) -> Option<ServerPacket> {
        match (packet, &mut self.wire) {
            (Decoded::Connect(connect), wire @ Wire::Connecting) => {
                let connection = connection();
                if let Some(socket) = &mut self.socket {
                    socket.handle.connection(Some(connection));
                }
                *wire = Wire::Connected {
                    connection,
                    acks: BTreeMap::new(),
                    crowd: CROWD,
                };
                Some(ServerPacket::Connect(connect))
            }
            (Decoded::Connect(_), wire @ Wire::Abandoned) => {
                *wire = Wire::Flushing(VecDeque::new());
                None
            }
            (Decoded::ConnectError(error), Wire::Connecting | Wire::Connected { .. }) => {
                self.end(CloseReason::Refused(error));
                None
            }
            (Decoded::ConnectError(_), wire @ Wire::Abandoned)
            | (Decoded::Disconnect, wire @ Wire::Flushing(_)) => {
                *wire = Wire::Idle;
                None
            }
            // Before confirmation, DISCONNECT belongs to an earlier socket.
            (Decoded::Disconnect, Wire::Connected { .. }) => {
                self.end(CloseReason::Server);
                None
            }
            (Decoded::Event(mut event), Wire::Connected { connection, .. }) => {
                if let Some(id) = &mut event.id {
                    id.connection = *connection;
                }
                Some(ServerPacket::Event(event))
            }
            (Decoded::Ack(id, ack), Wire::Connected { acks, .. }) => {
                if let Some(waiter) = acks.remove(&id) {
                    waiter.resolve(ack);
                }
                None
            }
            _ => {
                tracing::debug!("ignored a packet out of place");
                None
            }
        }
    }
}

/// The fewest waiters worth a look for abandoned ones.
const CROWD: usize = 32;

fn fresh(next_id: &mut u64) -> u64 {
    *next_id += 1;
    *next_id
}

impl<H: Handle, M, W: Waiter> Core<H, M, W> {
    pub fn new() -> Self {
        Self {
            names: BTreeMap::new(),
            turn: ByteString::new(),
            held: None,
            next_id: 0,
            engine: Engine::Idle,
            client: true,
            shut_down: false,
        }
    }

    /// Changes one name, forgets it once nothing is left of it, and drops a
    /// packet held for a socket that ended.
    fn update<T>(&mut self, ns: &str, change: impl FnOnce(&mut Name<H, M, W>) -> T) -> Option<T> {
        let name = self.names.get_mut(ns)?;
        let result = change(name);
        if name.socket.is_none() {
            self.held.take_if(|(held, _)| held == ns);
        }
        if name.is_over() {
            self.names.remove(ns);
        }
        Some(result)
    }

    fn socket(&mut self, ns: &str, id: u64) -> Option<&mut Name<H, M, W>> {
        let owned = |name: &&mut Name<H, M, W>| name.socket.iter().any(|socket| socket.id == id);
        self.names.get_mut(ns).filter(owned)
    }

    /// Returns the id of the new socket.
    pub fn connect(&mut self, ns: ByteString, handle: H) -> Result<u64, SocketError> {
        if self.shut_down {
            return Err(SocketError::Closed);
        }
        let name = self.names.entry(ns.clone()).or_insert(Name {
            socket: None,
            wire: Wire::Idle,
        });
        if name.socket.is_some() {
            return Err(SocketError::NamespaceConflict { ns });
        }
        let id = fresh(&mut self.next_id);
        name.socket = Some(Socket {
            id,
            handle,
            unsent: VecDeque::new(),
        });
        Ok(id)
    }

    /// Accepts an event. `encode` gets the ack id of a request, assigned now
    /// like `Socket.emit` does.
    pub fn emit(
        &mut self,
        ns: &str,
        socket: u64,
        waiter: Option<W>,
        encode: impl FnOnce(Option<u64>) -> M,
    ) -> Result<(), SocketError> {
        let request = waiter.map(|waiter| (fresh(&mut self.next_id), waiter));
        let name = self.socket(ns, socket).ok_or(SocketError::Closed)?;
        let message = encode(request.as_ref().map(|(id, _)| *id));
        let kind = request.map_or(Kind::Event, |(id, waiter)| Kind::Request(id, waiter));
        let socket = name.socket.as_mut().ok_or(SocketError::Closed)?;
        socket.unsent.push_back((message, kind));
        Ok(())
    }

    /// Accepts a reply to an event of the current connection.
    pub fn reply(&mut self, ns: &str, socket: u64, to: u64, message: M) -> Result<(), SocketError> {
        match self.socket(ns, socket) {
            Some(Name {
                wire: Wire::Connected { connection, .. },
                socket: Some(socket),
            }) if *connection == to => socket.unsent.push_back((message, Kind::Reply)),
            _ => return Err(SocketError::Closed),
        }
        Ok(())
    }

    pub fn disconnect(&mut self, ns: &str, socket: u64) {
        if self.socket(ns, socket).is_some() {
            self.update(ns, |name| name.leave(CloseReason::Local));
        }
    }

    pub fn drop_client(&mut self) {
        self.client = false;
    }

    /// Ends every namespace at once.
    fn end_all(&mut self, reason: &CloseReason) {
        self.engine = Engine::Idle;
        self.held = None;
        for mut name in std::mem::take(&mut self.names).into_values() {
            name.end(reason.clone());
        }
    }

    /// The driver stops, so no handle may wait for it.
    pub fn shut_down(&mut self) {
        self.shut_down = true;
        self.end_all(&CloseReason::Local);
    }

    /// Decides whether an engine is due. The driver asks before each wait.
    pub fn step(&mut self) -> Step {
        let wanted = self.names.values().any(Name::needs_engine);
        match (self.engine, wanted) {
            (Engine::Idle, true) => {
                self.engine = Engine::Opening;
                Step::Open
            }
            (Engine::Opening, false) => {
                self.engine = Engine::Idle;
                Step::Cancel
            }
            (Engine::Open, false) => {
                self.lost();
                self.engine = Engine::Idle;
                Step::Close
            }
            (Engine::Idle, false) if !self.client => Step::Finish,
            _ => Step::Wait,
        }
    }

    pub fn opened(&mut self) {
        self.engine = Engine::Open;
    }

    /// The session or the attempt failed. Without another attempt, every
    /// namespace ends.
    pub fn failed(&mut self, error: TerminalError, retry: bool) {
        if retry {
            self.lost();
            self.engine = Engine::Opening;
        } else {
            self.end_all(&CloseReason::Connection(error));
        }
    }

    fn lost(&mut self) {
        debug_assert!(self.held.is_none(), "a held packet delays the end");
        self.names.retain(|_, name| {
            name.lose();
            !name.is_over()
        });
    }

    pub fn has_message(&self) -> bool {
        self.engine == Engine::Open && self.names.values().any(Name::ready)
    }

    /// Takes the next message from the names in turn.
    pub fn next_message(&mut self) -> Option<Write<'_, H, M>> {
        let turn = &*self.turn;
        let ns = self
            .names
            .range::<str, _>((Excluded(turn), Unbounded))
            .chain(self.names.range::<str, _>((Unbounded, Included(turn))))
            .find_map(|(ns, name)| name.ready().then(|| ns.clone()))?;
        self.turn = ns.clone();
        let name = self.names.get_mut(&ns)?;
        name.write(ns, &mut self.next_id)
    }

    /// The server has processed every message up to `receipt`.
    pub fn processed(&mut self, receipt: u64) {
        self.names.retain(|_, name| {
            if matches!(name.wire, Wire::Disconnecting(id) if id <= receipt) {
                name.wire = Wire::Idle;
            }
            !name.is_over()
        });
    }

    /// Routes a packet from the server. The caller waits while one is held.
    pub fn receive(&mut self, ns: &str, packet: Decoded, connection: impl FnOnce() -> u64) {
        debug_assert!(self.held.is_none(), "a held packet pauses reads");
        let packet = self.update(ns, |name| name.receive(packet, connection));
        if let Some(Some(packet)) = packet {
            self.deliver(ns, packet);
        }
    }

    fn deliver(&mut self, ns: &str, packet: ServerPacket) {
        if let Some(name) = self.names.get_mut(ns)
            && let Some(socket) = &mut name.socket
            && let Err(packet) = socket.handle.offer(packet)
        {
            self.held = Some((ns.into(), packet));
        }
    }

    /// The handle whose receiver has no room for the held packet.
    pub fn held(&self) -> Option<&H> {
        let (ns, _) = self.held.as_ref()?;
        Some(&self.names.get(ns)?.socket.as_ref()?.handle)
    }

    /// Offers the held packet again.
    pub fn retry_held(&mut self) {
        if let Some((ns, packet)) = self.held.take() {
            self.deliver(&ns, packet);
        }
    }

    /// The receiver took nothing for too long, so its namespace ends before
    /// the pause costs the others their connection.
    pub fn expire_held(&mut self) {
        if let Some((ns, _)) = self.held.take() {
            self.update(&ns, |name| name.leave(CloseReason::Lagged));
        }
    }
}
