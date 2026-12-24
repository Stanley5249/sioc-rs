//! Runs the real driver and handles next to a [`Model`], which makes the same
//! calls to the proved core one by one. Whenever both wait, their cores must
//! be in the same state. The scripts are every sequence of a few actions of
//! the application, the server and the network.

use std::collections::VecDeque;

use bytestring::ByteString;
use futures_util::FutureExt;

use super::core::{Core, Engine, Handle, Step, Waiter, Wire, Write};
use super::tests::{Ack, Rig, Session, event, event_with_ack, settle};
use crate::client::{ChannelConfig, ReconnectionConfig, SocketReceiver, SocketSender};
use crate::engine::ServerMessage;
use crate::error::{CloseReason, TerminalError};
use crate::packet::{ClientPacket, DynAck, DynAckId, ServerPacket};
use crate::parser::Decoder;

pub const NAMES: [&str; 2] = ["/", "/a"];
const PREFIXES: [&str; 2] = ["", "/a,"];
const LENGTH: usize = 5;
/// Packets on their way to the client, as in `Rig`.
const DOWN: usize = 4;

/// A receiver with one slot. It keeps which connection asked a question.
pub struct Inbox {
    packets: VecDeque<Option<u64>>,
    connection: Option<u64>,
}

impl Inbox {
    pub fn new() -> Self {
        Self {
            packets: VecDeque::new(),
            connection: None,
        }
    }
}

impl Handle for Inbox {
    fn auth(&self) -> ByteString {
        ByteString::new()
    }

    fn offer(&mut self, packet: ServerPacket) -> Result<(), ServerPacket> {
        if !self.packets.is_empty() {
            return Err(packet);
        }
        self.packets.push_back(match packet {
            ServerPacket::Event(event) => event.id.map(|id| id.into_parts().1),
            ServerPacket::Connect(_) => None,
        });
        Ok(())
    }

    fn connection(&mut self, connection: Option<u64>) {
        self.connection = connection;
    }

    fn end(self, _: CloseReason) {}
}

impl Waiter for () {
    fn submitted(&mut self) {}

    fn resolve(self, _: DynAck) {}

    fn abandoned(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug)]
enum Action {
    Connect(usize),
    /// With or without a request for an ack.
    Emit(usize, bool),
    Reply(usize),
    Leave(usize),
    Read(usize),
    Lose,
    Kick(usize),
    /// With or without a question.
    Push(usize, bool),
}

/// The core, an application and an obliging server. A message is its ack id.
struct Model {
    core: Core<Inbox, Option<u64>, ()>,
    sockets: [Option<u64>; 2],
    /// The connection whose question the application holds.
    questions: [Option<u64>; 2],
    /// Which names the server knows, and whether it asked them.
    members: [Option<bool>; 2],
    down: VecDeque<String>,
    connections: u64,
    asked: bool,
}

impl Model {
    fn new() -> Self {
        Self {
            core: Core::new(),
            sockets: [None; 2],
            questions: [None; 2],
            members: [None; 2],
            down: VecDeque::new(),
            connections: 0,
            asked: false,
        }
    }

    fn inbox(&mut self, name: usize) -> Option<&mut Inbox> {
        let mut names = self.core.names.iter_mut();
        let of_core = names.find(|of| of.ns == NAMES[name])?;
        Some(&mut of_core.socket.as_mut()?.handle)
    }

    fn actions(&mut self) -> Vec<Action> {
        let mut out = Vec::new();
        let mut offer = |possible: bool, action| out.extend(possible.then_some(action));
        for name in 0..2 {
            let of_core = self.core.names.iter().find(|of| of.ns == NAMES[name]);
            let Some(socket) = of_core.and_then(|of| of.socket.as_ref()) else {
                offer(true, Action::Connect(name));
                continue;
            };
            let room = socket.unsent.is_empty();
            offer(true, Action::Leave(name));
            offer(room, Action::Emit(name, false));
            offer(room && name == 0 && !self.asked, Action::Emit(name, true));
            offer(room && self.questions[name].is_some(), Action::Reply(name));
            offer(!socket.handle.packets.is_empty(), Action::Read(name));
        }
        let open = self.core.engine == Engine::Open;
        offer(open && self.core.held.is_none(), Action::Lose);
        for (name, member) in self.members.iter().enumerate() {
            let joined = member.is_some() && self.down.len() < DOWN;
            offer(joined, Action::Kick(name));
            offer(joined, Action::Push(name, false));
            offer(joined && *member == Some(false), Action::Push(name, true));
        }
        out
    }

    fn act(&mut self, action: Action) {
        match action {
            Action::Connect(name) => {
                let id = self.core.connect(NAMES[name].into(), Inbox::new());
                self.sockets[name] = Some(id.unwrap());
            }
            Action::Emit(name, ask) => {
                self.asked |= ask;
                let id = self.sockets[name].unwrap();
                let sent = self.core.emit(NAMES[name], id, ask.then_some(()), |id| id);
                sent.unwrap();
            }
            Action::Reply(name) => {
                let to = self.questions[name].take().unwrap();
                let id = self.sockets[name].unwrap();
                if self.core.reply(NAMES[name], id, to, None).is_ok() {
                    self.members[name] = Some(false);
                }
            }
            Action::Leave(name) => {
                let id = self.sockets[name].unwrap();
                self.core.disconnect(NAMES[name], id);
            }
            Action::Read(name) => {
                let packet = self.inbox(name).unwrap().packets.pop_front().unwrap();
                self.questions[name] = packet.or(self.questions[name]);
            }
            Action::Lose => {
                self.close();
                self.core.failed(TerminalError::Transport, true);
            }
            Action::Kick(name) => {
                self.members[name] = None;
                self.down.push_back(format!("1{}", PREFIXES[name]));
            }
            Action::Push(name, question) => {
                self.members[name] = self.members[name].map(|asked| asked || question);
                let id = if question { "0" } else { "" };
                self.down.push_back(format!("2{}{id}[1]", PREFIXES[name]));
            }
        }
    }

    fn close(&mut self) {
        self.members = [None; 2];
        self.down.clear();
    }

    /// Lets the driver and the server finish what they can.
    fn settle(&mut self) {
        loop {
            match self.core.step() {
                Step::Open | Step::Cancel => {}
                Step::Close => self.close(),
                Step::Finish => return,
                Step::Wait if self.core.engine == Engine::Opening => self.core.opened(),
                Step::Wait => {
                    self.core.retry_held();
                    if self.core.held.is_none()
                        && let Some(text) = self.down.pop_front()
                    {
                        self.receive(text);
                    } else if self.down.len() == DOWN || !self.serve() {
                        break;
                    }
                }
            }
        }
        for name in 0..2 {
            if self.inbox(name).is_none() {
                self.sockets[name] = None;
                self.questions[name] = None;
            }
        }
    }

    fn receive(&mut self, text: String) {
        self.connections += 1;
        let decoded = Decoder::new().add(ServerMessage::Text(text.into()));
        let (ns, packet) = decoded.unwrap().unwrap();
        self.core.receive(&ns, packet, self.connections);
    }

    /// Answers the next message of the client.
    fn serve(&mut self) -> bool {
        let Some(write) = self.core.next_message() else {
            return false;
        };
        let last = &self.core.names.last().unwrap().ns;
        let name = usize::from(last != NAMES[0]);
        let ns = PREFIXES[name];
        match write {
            Write::Connect(..) => {
                self.members[name] = Some(false);
                self.down.push_back(format!(r#"0{ns}{{"sid":""}}"#));
            }
            Write::Message(Some(id)) => self.down.push_back(format!("3{ns}{id}[]")),
            Write::Message(None) => {}
            Write::Disconnect(_, receipt) => {
                self.members[name] = None;
                self.core.processed(receipt);
            }
        }
        true
    }
}

/// What both cores must agree on. Their numbers and packets differ.
fn state<H: Handle, M, W: Waiter>(core: &Core<H, M, W>) -> String {
    let names = core.names.iter().map(|name| {
        let unsent = name.socket.as_ref().map(|socket| socket.unsent.len());
        let wire = match &name.wire {
            Wire::Idle => "idle",
            Wire::Connecting => "connecting",
            Wire::Connected { .. } => "connected",
            Wire::Abandoned => "abandoned",
            Wire::Flushing(_) => "flushing",
            Wire::Disconnecting(_) => "disconnecting",
        };
        (&name.ns, unsent, wire)
    });
    let held = core.held.as_ref().map(|(ns, _)| ns);
    format!("{:?} {held:?} {:?}", core.engine, names.collect::<Vec<_>>())
}

/// Adds every script that starts with this one.
fn extend(script: &mut Vec<Action>, out: &mut Vec<Vec<Action>>) {
    if script.len() == LENGTH {
        out.push(script.clone());
        return;
    }
    let mut model = Model::new();
    for action in &*script {
        model.act(*action);
        model.settle();
    }
    for action in model.actions() {
        script.push(action);
        extend(script, out);
        script.pop();
    }
}

struct Real {
    rig: Rig,
    session: Option<Session>,
    sockets: [Option<(SocketSender, SocketReceiver)>; 2],
    questions: [Option<DynAckId>; 2],
    acks: Vec<Ack>,
}

impl Real {
    async fn act(&mut self, action: Action) {
        let session = self.session.as_ref();
        match action {
            Action::Connect(name) => {
                self.sockets[name] = Some(self.rig.client.connect(NAMES[name]).unwrap());
            }
            Action::Emit(name, ask) => {
                let (packet, ack) = event_with_ack("[1]");
                let packet = if ask { packet } else { event("[0]") };
                self.acks.push(ack);
                let (tx, _) = self.sockets[name].as_ref().unwrap();
                tx.send(packet)
                    .now_or_never()
                    .expect("a free slot")
                    .unwrap();
            }
            Action::Reply(name) => {
                let (tx, _) = self.sockets[name].as_ref().unwrap();
                let reply = ClientPacket::Ack {
                    payload: "[]".into(),
                    id: self.questions[name].take().unwrap(),
                    attachments: Vec::new(),
                };
                // Fails for an earlier connection, as the state shows.
                let _ = tx.send(reply).now_or_never().expect("a free slot");
            }
            Action::Leave(name) => self.sockets[name] = None,
            Action::Read(name) => {
                let (_, rx) = self.sockets[name].as_mut().unwrap();
                if let ServerPacket::Event(event) = rx.try_recv().unwrap()
                    && event.id.is_some()
                {
                    self.questions[name] = event.id;
                }
            }
            Action::Lose => self.session = None,
            Action::Kick(name) => session.unwrap().send(&format!("1{}", PREFIXES[name])).await,
            Action::Push(name, question) => {
                let id = if question { "0" } else { "" };
                let text = format!("2{}{id}[1]", PREFIXES[name]);
                session.unwrap().send(&text).await;
            }
        }
    }

    /// Plays the server until the client waits.
    async fn settle(&mut self) {
        loop {
            settle().await;
            let engine = self.rig.client.shared.0.lock().engine;
            let Some(session) = &mut self.session else {
                if engine == Engine::Idle {
                    return;
                }
                self.session = Some(self.rig.accept().await);
                continue;
            };
            if engine != Engine::Open {
                self.session = None;
                continue;
            }
            if session.server_tx.capacity() == 0 {
                return;
            }
            let Some(Some(message)) = session.next().now_or_never() else {
                return;
            };
            let text = &message.text;
            let (head, _) = text.split_once('[').unwrap_or((text, ""));
            let ns = if head.contains("/a,") { "/a," } else { "" };
            let id = &head[1 + ns.len()..];
            match &head[..1] {
                "0" => session.send(&format!(r#"0{ns}{{"sid":""}}"#)).await,
                "2" if !id.is_empty() => session.send(&format!("3{ns}{id}[]")).await,
                _ => {}
            }
        }
    }
}

async fn conform(script: &[Action]) {
    let mut real = Real {
        rig: Rig::with(Some(ReconnectionConfig::default()), ChannelConfig::from(1)),
        session: None,
        sockets: [None, None],
        questions: [None, None],
        acks: Vec::new(),
    };
    let mut model = Model::new();
    for (index, action) in script.iter().enumerate() {
        model.act(*action);
        model.settle();
        real.act(*action).await;
        real.settle().await;
        let at = &script[..=index];
        assert_eq!(
            state(&real.rig.client.shared.0.lock()),
            state(&model.core),
            "{at:?}"
        );
        for name in 0..2 {
            let closed = |(_, rx): &(_, SocketReceiver)| rx.close_reason().is_some();
            if real.sockets[name]
                .take_if(|socket| closed(socket))
                .is_some()
            {
                real.questions[name] = None;
            }
            let packets = real.sockets[name].as_ref().map(|(_, rx)| rx.len());
            let expected = model.inbox(name).map(|inbox| inbox.packets.len());
            assert_eq!(packets, expected, "{at:?}");
        }
    }
}

#[test]
fn the_driver_reaches_the_states_of_the_core() {
    let mut scripts = Vec::new();
    extend(&mut Vec::new(), &mut scripts);
    assert!(scripts.len() > 5000, "{} scripts", scripts.len());
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|scope| {
        for scripts in scripts.chunks(scripts.len().div_ceil(threads)) {
            scope.spawn(move || {
                for script in scripts {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_time()
                        .start_paused(true)
                        .build()
                        .unwrap();
                    runtime.block_on(conform(script));
                }
            });
        }
    });
}
