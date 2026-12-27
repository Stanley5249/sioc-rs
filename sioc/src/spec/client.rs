//! One namespace as the client sees it.

use vstd::prelude::*;

verus! {

pub enum Kind {
    Event,
    /// Asks for the ack with this id.
    Request(u64),
    /// Belongs to the current connection, unlike events.
    Reply,
}

/// What the server was told, as `Wire` in `manager/core.rs` explains.
pub enum Wire<M> {
    Idle,
    Connecting,
    Connected(u64),
    Abandoned,
    Flushing(Seq<M>),
    Disconnecting(u64),
}

pub struct Client<M> {
    pub socket: Option<u64>,
    pub unsent: Seq<(M, Kind)>,
    pub wire: Wire<M>,
}

pub enum Out<M> {
    Connect,
    Message(M),
    Disconnect(u64),
}

/// A packet from the server, as far as the state depends on it.
pub enum In {
    Connect,
    Refuse,
    Disconnect,
    Event,
    Ack,
}

pub open spec fn stays<M>() -> spec_fn((M, Kind)) -> bool {
    |item: (M, Kind)| !(item.1 is Reply)
}

impl<M> Client<M> {
    /// A name that nobody uses.
    pub open spec fn new() -> Self {
        Self { socket: None, unsent: Seq::empty(), wire: Wire::Idle }
    }

    pub open spec fn is_over(self) -> bool {
        self.socket is None && self.wire is Idle
    }

    pub open spec fn needs_engine(self) -> bool {
        self.socket is Some || self.wire is Flushing
    }

    /// Holds between any two steps.
    pub open spec fn valid(self) -> bool {
        &&& self.socket is None ==> self.unsent.len() == 0
        &&& self.wire is Connecting || self.wire is Connected ==> self.socket is Some
        &&& forall|i| 0 <= i < self.unsent.len() && (#[trigger] self.unsent[i]).1 is Reply
            ==> self.wire is Connected
    }

    pub open spec fn connect(self, id: u64) -> Self {
        Self { socket: Some(id), unsent: Seq::empty(), ..self }
    }

    pub open spec fn accept(self, message: M, kind: Kind) -> Self {
        Self { unsent: self.unsent.push((message, kind)), ..self }
    }

    /// A4: what was sent on a confirmed connection still goes out.
    pub open spec fn leave(self) -> Self {
        Self {
            wire: match self.wire {
                _ if self.socket is None => self.wire,
                Wire::Connecting => Wire::Abandoned,
                Wire::Connected(_) => Wire::Flushing(self.unsent.map_values(|item: (M, Kind)| item.0)),
                wire => wire,
            },
            ..Self::new()
        }
    }

    /// C3: nothing goes out for a socket that the server ended.
    pub open spec fn end(self) -> Self {
        Self::new()
    }

    /// A3: events that never left stay, and replies end with the connection.
    pub open spec fn lose(self) -> Self {
        Self { unsent: self.unsent.filter(stays()), wire: Wire::Idle, ..self }
    }

    pub open spec fn ready(self) -> bool {
        match self.wire {
            Wire::Idle => self.socket is Some,
            Wire::Connected(_) => self.unsent.len() > 0,
            Wire::Flushing(_) => true,
            _ => false,
        }
    }

    /// The next message for the server. `receipt` numbers a DISCONNECT.
    pub open spec fn write(self, receipt: u64) -> (Self, Out<M>)
        recommends self.ready(),
    {
        match self.wire {
            Wire::Connected(_) => (
                Self { unsent: self.unsent.drop_first(), ..self },
                Out::Message(self.unsent.first().0),
            ),
            Wire::Flushing(rest) if rest.len() > 0 => (
                Self { wire: Wire::Flushing(rest.drop_first()), ..self },
                Out::Message(rest.first()),
            ),
            Wire::Flushing(_) => (
                Self { wire: Wire::Disconnecting(receipt), ..self },
                Out::Disconnect(receipt),
            ),
            _ => (Self { wire: Wire::Connecting, ..self }, Out::Connect),
        }
    }

    /// `connection` numbers a confirmed connection. Anything out of place is
    /// ignored, because it can cross what this client sent.
    pub open spec fn receive(self, packet: In, connection: u64) -> Self {
        match (packet, self.wire) {
            (In::Connect, Wire::Connecting) => Self { wire: Wire::Connected(connection), ..self },
            (In::Connect, Wire::Abandoned) => Self { wire: Wire::Flushing(Seq::empty()), ..self },
            (In::Refuse, Wire::Connecting | Wire::Connected(_)) => self.end(),
            (In::Refuse, Wire::Abandoned) => Self { wire: Wire::Idle, ..self },
            (In::Disconnect, Wire::Flushing(_)) => Self { wire: Wire::Idle, ..self },
            (In::Disconnect, Wire::Connected(_)) => self.end(),
            _ => self,
        }
    }

    /// Whether the application gets to see the packet.
    pub open spec fn passes(self, packet: In) -> bool {
        packet is Connect && self.wire is Connecting || packet is Event && self.wire is Connected
    }

    /// R1 lets the client treat each DISCONNECT through `receipt` as complete.
    pub open spec fn processed(self, receipt: u64) -> Self {
        match self.wire {
            Wire::Disconnecting(id) if id <= receipt => Self { wire: Wire::Idle, ..self },
            _ => self,
        }
    }
}

} // verus!
