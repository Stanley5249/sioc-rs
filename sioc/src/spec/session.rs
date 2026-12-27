//! One namespace between the application, a network that may fail and a server
//! that may refuse, end or defer at any time. The client is the one that
//! `manager/core.rs` implements, and it only learns what [`Label::Deliver`]
//! shows it. The rest records who sent what, so the theorems can say who gets
//! it.
//!
//! Namespaces share a connection, so one event may move several of them, but
//! each only takes its own steps.

use vstd::prelude::*;

use super::client::{Client, In, Kind, Out, Wire};

verus! {

/// An accepted packet. `number` counts what the application sent.
pub struct Msg {
    pub socket: u64,
    pub number: nat,
    /// The connection whose question it answers, unlike an event.
    pub to: Option<u64>,
}

pub enum Up {
    Connect(u64),
    Msg(Msg),
    Disconnect,
}

/// A packet with the socket that the server means.
pub enum Down {
    Connect(u64),
    Refuse(u64),
    Disconnect(u64),
    Event(u64),
}

/// The server's side of the name.
pub enum Member {
    Absent,
    /// The server read CONNECT from this socket and has not answered yet.
    Asking(u64),
    /// The server ended the name, so packets for it can still arrive.
    Ended,
    Joined(u64),
    /// DISCONNECT arrived, but the server holds the name a little longer.
    Leaving(u64),
    /// The server is done with DISCONNECT, so the engine may report it.
    Done,
}

pub struct State {
    pub client: Client<Msg>,
    pub up: Seq<Up>,
    pub member: Member,
    pub down: Seq<Down>,
    /// The highest id of a socket so far.
    pub last: u64,
    /// The last socket that sent CONNECT.
    pub owner: u64,
    /// The number of the last confirmed connection.
    pub connection: u64,
    /// How many packets the client accepted.
    pub accepted: nat,
    /// The client sent no packet with this number or a later one.
    pub sent: nat,
    /// The server handled no packet with this number or a later one.
    pub served: nat,
    /// Nothing went wrong: no lost connection, no server that ended or refused
    /// the name, and no packet left behind before the server confirmed it.
    pub calm: bool,
}

pub enum Label {
    // The application.
    Connect(u64),
    Emit(Kind),
    Leave,
    // The client. A receipt numbers DISCONNECT, and a connection CONNECT.
    Write(u64),
    Deliver(u64),
    Receipt(u64),
    Lose,
    // The server. It reads the next packet, and answers CONNECT in a step of
    // its own, so it can answer one name while it reads for another.
    Serve,
    Answer { accept: bool },
    Forget,
    Kick,
    Push,
}

impl Down {
    pub open spec fn socket(self) -> u64 {
        match self {
            Down::Connect(s) | Down::Refuse(s) | Down::Disconnect(s) | Down::Event(s) => s,
        }
    }

    pub open spec fn kind(self) -> In {
        match self {
            Down::Connect(_) => In::Connect,
            Down::Refuse(_) => In::Refuse,
            Down::Disconnect(_) => In::Disconnect,
            Down::Event(_) => In::Event,
        }
    }
}

impl State {
    pub open spec fn new() -> Self {
        State {
            client: Client::new(),
            up: Seq::empty(),
            member: Member::Absent,
            down: Seq::empty(),
            last: 0,
            owner: 0,
            connection: 0,
            accepted: 0,
            sent: 0,
            served: 0,
            calm: true,
        }
    }

    /// Whether the engine reports the DISCONNECT that the client waits for.
    pub open spec fn acknowledges(self, receipt: u64) -> bool {
        self.client.wire is Disconnecting && self.client.wire->Disconnecting_0 <= receipt
    }

    /// R1, which the theorems assume of the server and the engine: a receipt
    /// that covers the DISCONNECT the client waits for comes only once the
    /// server is done with it. No protocol rule says so. The server profiles distinguish
    /// polling evidence from the unproved WebSocket premise.
    pub open spec fn assumed_receipt(self, receipt: u64) -> bool {
        self.acknowledges(receipt) ==> self.member is Done
    }

    pub open spec fn enabled(self, label: Label) -> bool {
        match label {
            Label::Connect(id) => self.client.socket is None && id > self.last,
            Label::Emit(kind) => self.client.socket is Some
                && (kind is Reply ==> self.client.wire is Connected),
            Label::Leave => self.client.socket is Some,
            Label::Write(_) => self.client.ready(),
            Label::Deliver(connection) => self.down.len() > 0
                && (self.down.first() is Connect ==> connection > self.connection),
            Label::Receipt(receipt) => self.assumed_receipt(receipt),
            Label::Lose => true,
            Label::Serve => self.up.len() > 0,
            Label::Answer { .. } => self.member is Asking,
            Label::Forget => self.member is Leaving,
            Label::Kick | Label::Push => self.member is Joined,
        }
    }

    pub open spec fn next(self, label: Label) -> Self {
        let client = self.client;
        match label {
            Label::Connect(id) => State { client: client.connect(id), last: id, ..self },
            Label::Emit(kind) => {
                let to = if kind is Reply { Some(client.wire->Connected_0) } else { None };
                let msg = Msg { socket: client.socket->0, number: self.accepted, to };
                State { client: client.accept(msg, kind), accepted: self.accepted + 1, ..self }
            },
            Label::Leave => State {
                client: client.leave(),
                calm: self.calm && (client.unsent.len() == 0 || client.wire is Connected),
                ..self
            },
            Label::Write(receipt) => {
                let (client, out) = client.write(receipt);
                match out {
                    Out::Connect => {
                        let owner = client.socket->0;
                        State { client, owner, up: self.up.push(Up::Connect(owner)), ..self }
                    },
                    Out::Message(msg) =>
                        State { client, up: self.up.push(Up::Msg(msg)), sent: msg.number + 1, ..self },
                    Out::Disconnect(_) => State { client, up: self.up.push(Up::Disconnect), ..self },
                }
            },
            Label::Deliver(connection) => {
                let packet = self.down.first();
                State {
                    client: client.receive(packet.kind(), connection),
                    down: self.down.drop_first(),
                    connection: if packet is Connect { connection } else { self.connection },
                    ..self
                }
            },
            Label::Receipt(receipt) => State {
                client: client.processed(receipt),
                member: if self.acknowledges(receipt) { Member::Absent } else { self.member },
                ..self
            },
            // What still arrives later belongs to the old socket of the server.
            Label::Lose => State {
                client: client.lose(),
                up: Seq::empty(),
                member: Member::Absent,
                down: Seq::empty(),
                calm: false,
                ..self
            },
            Label::Serve => {
                let up = self.up.drop_first();
                match self.up.first() {
                    Up::Connect(s) => State { up, member: Member::Asking(s), ..self },
                    Up::Msg(msg) => State { up, served: msg.number + 1, ..self },
                    Up::Disconnect => State {
                        up,
                        member: match self.member {
                            Member::Joined(s) => Member::Leaving(s),
                            _ => Member::Done,
                        },
                        ..self
                    },
                }
            },
            Label::Answer { accept } => {
                let s = self.member->Asking_0;
                if accept {
                    State { member: Member::Joined(s), down: self.down.push(Down::Connect(s)), ..self }
                } else {
                    State { member: Member::Absent, down: self.down.push(Down::Refuse(s)), calm: false, ..self }
                }
            },
            Label::Forget => State { member: Member::Done, ..self },
            Label::Kick => State {
                member: Member::Ended,
                down: self.down.push(Down::Disconnect(self.member->Joined_0)),
                calm: false,
                ..self
            },
            Label::Push => State { down: self.down.push(Down::Event(self.member->Joined_0)), ..self },
        }
    }
}

} // verus!
