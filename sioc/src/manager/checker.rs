//! Runs the real [`Core`] through every state that it can reach with small
//! queues, for executions of any length.
//!
//! `World` adds what surrounds the core: the application, the driver, both
//! directions of the wire and a server that is as hostile as `docs/spec.md`
//! allows. Each [`Action`] is one step under the core's lock, so the paths
//! cover every interleaving of handles and the driver. `just prove` also shows
//! `spec/Refine.lean` every step.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::mem::{Discriminant, discriminant};

use bytestring::ByteString;

use super::core::{Core, Engine, Handle, Name, Step, Waiter, Wire, Write};
use crate::engine::ServerMessage;
use crate::error::{CloseReason, TerminalError};
use crate::packet::{DynAck, ServerPacket};
use crate::parser::Decoder;

pub const NAMES: [&str; 2] = ["/", "/a"];
/// Name 0 has the marked events, and nobody has to read its receiver.
const SLOW: usize = 0;
/// Connection numbers start here, so that they never look like ids.
const CONNECTIONS: u64 = 1 << 32;
/// Names a directory for the steps that `spec/Refine.lean` reads.
const STEPS: &str = "SIOC_STEPS";

/// The bounds and switches of one run.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Unsent packets of a socket, packets in a receiver, and packets on
    /// their way to the server.
    pub slots: usize,
    /// Packets on their way to the client.
    pub down: usize,
    pub names: usize,
    /// How many marked events the application sends.
    pub marks: Mark,
    /// Marked events ask for an ack.
    pub acks: bool,
    /// The server asks for replies.
    pub questions: bool,
    pub fault: Option<Fault>,
}

/// Breaks an assumption of `docs/spec.md`, which the checker must notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// A receipt says that DISCONNECT arrived, not that the server is done.
    EarlyReceipt,
    /// The driver waits forever for a full receiver.
    NoDeadline,
}

/// An event with its place among the marked ones. A run marks at most two
/// events, any two, so that they show each reordering, repetition or loss.
/// 0 is an unmarked event.
pub type Mark = u8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Message {
    socket: u64,
    mark: Mark,
    ack: Option<u64>,
    /// The connection whose question it answers, unlike an event.
    reply: Option<u64>,
}

/// The receiver of a socket. It keeps which connection asked a question.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Inbox {
    pub packets: VecDeque<Option<u64>>,
    slots: usize,
    connection: Option<u64>,
}

thread_local! {
    /// What the last step told the sockets that ended and a request.
    static ENDED: RefCell<Vec<CloseReason>> = const { RefCell::new(Vec::new()) };
    static RESOLVED: Cell<Option<(Mark, ByteString)>> = const { Cell::new(None) };
}

impl Inbox {
    pub fn new(slots: usize) -> Self {
        Self {
            packets: VecDeque::new(),
            slots,
            connection: None,
        }
    }
}

impl Handle for Inbox {
    fn offer(&mut self, packet: ServerPacket) -> Result<(), ServerPacket> {
        if self.packets.len() == self.slots {
            return Err(packet);
        }
        self.packets.push_back(match packet {
            ServerPacket::Event(event) => event.id.map(|id| id.connection),
            ServerPacket::Connect(_) => None,
        });
        Ok(())
    }

    fn connection(&mut self, connection: Option<u64>) {
        self.connection = connection;
    }

    fn end(self, reason: CloseReason) {
        ENDED.with_borrow_mut(|ended| ended.push(reason));
    }
}

/// A request for the ack of a marked event.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Request {
    mark: Mark,
    submitted: bool,
}

impl Waiter for Request {
    fn submitted(&mut self) {
        self.submitted = true;
    }

    fn resolve(self, ack: DynAck) {
        assert!(self.submitted, "an ack for a request that never left");
        RESOLVED.set(Some((self.mark, ack.payload)));
    }

    fn abandoned(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Up {
    Connect { socket: u64 },
    Message(Message),
    Disconnect { receipt: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Down {
    Connect,
    Refuse,
    Disconnect,
    Event { question: bool },
    Ack { id: u64, mark: Mark },
}

/// The server's side of a name.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Member {
    socket: Option<u64>,
    /// DISCONNECT arrived but the server holds the name a little longer, like
    /// Node, which defers it to the next tick.
    leaving: Option<u64>,
    /// The server ended the name, so packets for it can still arrive.
    ended: bool,
    /// A question has no reply yet. Every question has the ack id 0, because
    /// some servers count per connection.
    asked: bool,
    /// The number that the client gave the connection.
    connection: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Session {
    up: VecDeque<(usize, Up)>,
    /// Packets with the socket that each is for.
    down: VecDeque<(usize, u64, Down)>,
    members: [Member; 2],
    /// Acks that a handler still owes, which it may send after the namespace
    /// ended.
    owed: Vec<(usize, u64, Down)>,
    /// The latest DISCONNECT that the server is done with. The engine reports
    /// it once the server is done with every earlier one too.
    receipt: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct World {
    pub core: Core<Inbox, Message, Request>,
    /// The application's sockets, by id.
    sockets: [Option<u64>; 2],
    /// The connection whose question the application holds.
    questions: [Option<u64>; 2],
    session: Option<Session>,
    connections: u64,
    marked: Mark,
    /// Which marked events a server has seen.
    seen: [bool; 2],
    finished: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    // The application.
    Connect(usize),
    Emit(usize, Mark),
    Reply(usize),
    Leave(usize),
    Read(usize),
    DropClient,
    // The driver.
    Step,
    Opened,
    OpenFailed { retry: bool },
    Submit,
    Receipt,
    Deliver,
    Room,
    Expire,
    Lose { retry: bool },
    Stop,
    // The server.
    Serve,
    Refuse,
    Forget(usize),
    Answer(usize),
    Kick(usize),
    Push { name: usize, question: bool },
}

impl Action {
    /// Steps that follow without anyone asking for more. An execution that
    /// takes no other step must settle.
    pub fn progress(self) -> bool {
        match self {
            Self::Read(name) => name != SLOW,
            Self::Step | Self::Opened | Self::Submit | Self::Receipt => true,
            Self::Deliver | Self::Room | Self::Expire => true,
            Self::Serve | Self::Refuse | Self::Forget(_) | Self::Answer(_) => true,
            _ => false,
        }
    }
}

impl World {
    pub fn new() -> Self {
        Self {
            core: Core::new(),
            sockets: [None; 2],
            questions: [None; 2],
            session: None,
            connections: CONNECTIONS,
            marked: 0,
            seen: [false; 2],
            finished: false,
        }
    }

    pub fn inbox(&self, name: usize) -> Option<&Inbox> {
        let socket = self.core.names.get(NAMES[name])?.socket.as_ref()?;
        Some(&socket.handle)
    }

    fn session(&mut self) -> &mut Session {
        self.session.as_mut().expect("the engine is open")
    }

    pub fn actions(&self, config: Config) -> Vec<Action> {
        let mut out = Vec::new();
        let mut offer = |possible: bool, action| out.extend(possible.then_some(action));
        if self.finished {
            return out;
        }
        for name in 0..config.names {
            let Some(id) = self.sockets[name] else {
                offer(self.core.client, Action::Connect(name));
                continue;
            };
            let socket = self.core.names[NAMES[name]].socket.as_ref().unwrap();
            assert_eq!(socket.id, id, "the application lost its socket");
            let room = socket.unsent.len() < config.slots;
            offer(true, Action::Leave(name));
            offer(room, Action::Emit(name, 0));
            let marks = name == SLOW && self.marked < config.marks;
            offer(room && marks, Action::Emit(name, self.marked + 1));
            offer(room && self.questions[name].is_some(), Action::Reply(name));
            offer(!socket.handle.packets.is_empty(), Action::Read(name));
        }
        offer(self.core.client, Action::DropClient);
        offer(self.core.clone().step() != Step::Wait, Action::Step);
        offer(true, Action::Stop);
        let opening = self.core.engine == Engine::Opening;
        offer(opening, Action::Opened);
        offer(opening, Action::OpenFailed { retry: true });
        offer(opening, Action::OpenFailed { retry: false });

        let Some(session) = &self.session else {
            return out;
        };
        let submit = session.up.len() < config.slots && self.core.has_message();
        offer(submit, Action::Submit);
        let early = config.fault == Some(Fault::EarlyReceipt);
        let mut leaving = session.members.iter().filter_map(|member| member.leaving);
        let done = |receipt| early || leaving.all(|earlier| earlier > receipt);
        offer(session.receipt.is_some_and(done), Action::Receipt);
        if let Some(inbox) = self.core.held() {
            offer(inbox.packets.len() < inbox.slots, Action::Room);
            // Room may come just as the time runs out.
            offer(config.fault != Some(Fault::NoDeadline), Action::Expire);
        } else {
            offer(!session.down.is_empty(), Action::Deliver);
            offer(true, Action::Lose { retry: true });
            offer(true, Action::Lose { retry: false });
        }
        let room = session.down.len() < config.down;
        let next = session.up.front().filter(|_| room);
        offer(next.is_some(), Action::Serve);
        let connect = matches!(next, Some((_, Up::Connect { .. })));
        offer(connect, Action::Refuse);
        for index in 0..session.owed.len() {
            offer(room, Action::Answer(index));
        }
        for (name, member) in session.members.iter().enumerate() {
            offer(member.leaving.is_some(), Action::Forget(name));
            let joined = room && member.socket.is_some() && member.leaving.is_none();
            offer(joined, Action::Kick(name));
            let push = |question| Action::Push { name, question };
            offer(joined, push(false));
            offer(joined && config.questions && !member.asked, push(true));
        }
        out
    }

    /// Takes one step and checks everything that must hold in between.
    pub fn act(&self, config: Config, action: Action) -> Self {
        let mut next = self.clone();
        next.apply(config, action);
        if let Some((mark, ack)) = RESOLVED.take() {
            assert_eq!(ack, format!("[{mark}]"), "an ack resolved another request");
        }
        let mut ended = 0;
        for name in 0..2 {
            if next.sockets[name].is_some() && next.inbox(name).is_none() {
                ended += 1;
                next.sockets[name] = None;
                next.questions[name] = None;
            }
        }
        let reasons = ENDED.take();
        assert_eq!(reasons.len(), ended, "a socket ends once, with a reason");
        assert!(action != Action::Expire || matches!(reasons[..], [CloseReason::Lagged]));
        next.check();
        next
    }

    fn apply(&mut self, config: Config, action: Action) {
        match action {
            Action::Connect(name) => {
                let inbox = Inbox::new(config.slots);
                let id = self.core.connect(NAMES[name].into(), inbox.clone());
                self.sockets[name] = Some(id.expect("a name without a socket is free"));
                let again = self.core.connect(NAMES[name].into(), inbox);
                assert!(again.is_err(), "two sockets share a name");
            }
            Action::Emit(name, mark) => {
                self.marked = self.marked.max(mark);
                let socket = self.sockets[name].unwrap();
                let submitted = false;
                let request = (config.acks && mark > 0).then_some(Request { mark, submitted });
                let encode = |ack| Message {
                    socket,
                    mark,
                    ack,
                    reply: None,
                };
                let sent = self.core.emit(NAMES[name], socket, request, encode);
                assert!(sent.is_ok());
            }
            Action::Reply(name) => {
                let to = self.questions[name].take().unwrap();
                let sent = self.reply(name, self.sockets[name].unwrap(), to);
                assert_eq!(sent, self.inbox(name).unwrap().connection == Some(to));
            }
            Action::Leave(name) => {
                let id = self.sockets[name].unwrap();
                self.core.disconnect(NAMES[name], id);
                assert!(self.inbox(name).is_none());
                // Late calls of a socket that left change nothing.
                let before = self.core.clone();
                self.core.disconnect(NAMES[name], id);
                assert!(!self.reply(name, id, self.connections));
                assert_eq!(self.core, before);
            }
            Action::Read(name) => {
                let socket = self
                    .core
                    .names
                    .get_mut(NAMES[name])
                    .unwrap()
                    .socket
                    .as_mut();
                let packet = socket.unwrap().handle.packets.pop_front().unwrap();
                self.questions[name] = packet.or(self.questions[name]);
            }
            Action::DropClient => self.core.drop_client(),
            Action::Step => match self.core.step() {
                Step::Close => self.session = None,
                Step::Finish => {
                    assert!(self.core.names.is_empty() && self.session.is_none());
                    self.finished = true;
                }
                Step::Open | Step::Cancel => assert!(self.session.is_none()),
                Step::Wait => unreachable!("not offered"),
            },
            Action::Opened => {
                self.core.opened();
                self.session = Some(Session::default());
            }
            Action::OpenFailed { retry } | Action::Lose { retry } => {
                self.session = None;
                self.core.failed(TerminalError::Transport, retry);
            }
            Action::Stop => {
                self.core.shut_down();
                self.session = None;
                self.finished = true;
            }
            Action::Submit => self.submit(),
            Action::Receipt => {
                let receipt = self.session().receipt.take().unwrap();
                self.core.processed(receipt);
            }
            Action::Deliver => {
                let packet = self.session().down.pop_front().unwrap();
                self.receive(packet);
            }
            Action::Room => {
                self.core.retry_held();
                assert!(self.core.held.is_none(), "room was not enough");
            }
            Action::Expire => self.core.expire_held(),
            Action::Serve => self.serve(config, false),
            Action::Refuse => self.serve(config, true),
            Action::Forget(name) => {
                let member = std::mem::take(&mut self.session().members[name]);
                self.session().receipt = self.session().receipt.max(member.leaving);
            }
            Action::Answer(index) => {
                let answer = self.session().owed.remove(index);
                self.session().down.push_back(answer);
            }
            Action::Kick(name) => {
                let ended = Member {
                    ended: true,
                    ..Member::default()
                };
                let member = std::mem::replace(&mut self.session().members[name], ended);
                let packet = (name, member.socket.unwrap(), Down::Disconnect);
                self.session().down.push_back(packet);
            }
            Action::Push { name, question } => {
                let member = &mut self.session().members[name];
                member.asked |= question;
                let packet = (name, member.socket.unwrap(), Down::Event { question });
                self.session().down.push_back(packet);
            }
        }
    }

    fn reply(&mut self, name: usize, socket: u64, to: u64) -> bool {
        let message = Message {
            socket,
            mark: 0,
            ack: None,
            reply: Some(to),
        };
        self.core.reply(NAMES[name], socket, to, message).is_ok()
    }

    fn submit(&mut self) {
        let turn = self.core.turn.clone();
        let ready = |name: &&str| self.core.names.get(*name).is_some_and(Name::ready);
        let others_ready = NAMES.iter().filter(|name| turn != **name).any(ready);
        let up = match self.core.next_message().expect("offered a message") {
            Write::Connect(..) => None,
            Write::Disconnect(_, receipt) => Some(Up::Disconnect { receipt }),
            Write::Message(message) => Some(Up::Message(message)),
        };
        let took_turn = self.core.turn != turn;
        assert!(took_turn || !others_ready, "a name took another's turn");
        let name = usize::from(self.core.turn != NAMES[0]);
        let up = up.unwrap_or_else(|| Up::Connect {
            socket: self.sockets[name].expect("only a socket connects"),
        });
        self.session().up.push_back((name, up));
    }

    /// Hands a packet to the core and checks who gets it.
    fn receive(&mut self, (name, socket, packet): (usize, u64, Down)) {
        self.connections += 1;
        let connection = self.connections;
        let ns = ["", "/a,"][name];
        let text = match packet {
            Down::Connect => format!(r#"0{ns}{{"sid":""}}"#),
            Down::Refuse => format!(r#"4{ns}"""#),
            Down::Disconnect => format!("1{ns}"),
            Down::Event { question: false } => format!(r#"2{ns}[""]"#),
            Down::Event { question: true } => format!(r#"2{ns}0[""]"#),
            Down::Ack { id, mark } => format!("3{ns}{id}[{mark}]"),
        };
        let decoded = Decoder::default().add(ServerMessage::Text(text.into()));
        let (ns, decoded) = decoded.unwrap().unwrap();
        let before = self.inbox(name).cloned();
        self.core.receive(&ns, decoded, || connection);
        let changed = before.as_ref() != self.inbox(name) || self.core.held.is_some();
        let current = self.sockets[name] == Some(socket);
        assert!(current || !changed, "{packet:?} reached another socket");
        let member = &mut self.session().members[name];
        if packet == Down::Connect && member.socket == Some(socket) {
            member.connection = Some(connection);
        }
    }

    fn serve(&mut self, config: Config, refuse: bool) {
        let session = self.session.as_mut().unwrap();
        let (name, packet) = session.up.pop_front().unwrap();
        let member = &mut session.members[name];
        match (packet, member.socket) {
            (Up::Connect { socket }, holder) => {
                assert_eq!(holder, None, "CONNECT for a name that the server holds");
                *member = Member {
                    socket: (!refuse).then_some(socket),
                    ..Member::default()
                };
                let answer = if refuse { Down::Refuse } else { Down::Connect };
                session.down.push_back((name, socket, answer));
            }
            (packet, None) => {
                assert!(member.ended, "{packet:?} for a name that the server lacks");
                if let Up::Disconnect { receipt } = packet {
                    member.ended = false;
                    session.receipt = session.receipt.max(Some(receipt));
                }
            }
            (Up::Disconnect { receipt }, _) => {
                assert_eq!(member.leaving, None, "a second DISCONNECT");
                member.leaving = Some(receipt);
                if config.fault == Some(Fault::EarlyReceipt) {
                    session.receipt = Some(receipt);
                }
            }
            (Up::Message(message), holder) => {
                assert_eq!(member.leaving, None, "{packet:?} after DISCONNECT");
                assert_eq!(Some(message.socket), holder, "a packet of another socket");
                if message.reply.is_some() {
                    assert!(member.asked, "a reply without a question");
                    assert_eq!(member.connection, message.reply, "a stale reply");
                    member.asked = false;
                }
                let mark = message.mark;
                if let Some(index) = usize::from(mark).checked_sub(1) {
                    assert!(!self.seen[index], "event {mark} arrived twice");
                    assert!(!self.seen[1], "event {mark} arrived late");
                    self.seen[index] = true;
                }
                let owed = message
                    .ack
                    .map(|id| (name, message.socket, Down::Ack { id, mark }));
                session.owed.extend(owed);
            }
        }
    }

    /// What holds in every state.
    fn check(&self) {
        let core = &self.core;
        let open = core.engine == Engine::Open;
        assert_eq!(open, self.session.is_some());
        for (ns, name) in &core.names {
            let socket = name.socket.as_ref();
            assert!(socket.is_some() || name.wire != Wire::Idle, "{ns} leaked");
            assert!(open || name.wire == Wire::Idle, "{ns} outlived its session");
            match &name.wire {
                Wire::Connecting => assert!(socket.is_some()),
                Wire::Connected {
                    connection, acks, ..
                } => {
                    assert_eq!(socket.unwrap().handle.connection, Some(*connection));
                    assert!(acks.values().all(|request| request.submitted));
                }
                _ => {}
            }
        }
        if let Some((ns, _)) = &core.held {
            assert!(core.names[ns].socket.is_some(), "held for nobody");
        }
        assert!(!self.finished || core.names.is_empty() && core.held.is_none());
    }

    /// What holds once only the application, the server or a fault can act.
    fn settled(&self) {
        let sockets = self.sockets.iter().flatten().count();
        assert_eq!(self.core.names.len(), sockets, "a name was not released");
        assert_eq!(self.session.is_some(), sockets > 0, "an engine without use");
        assert!(self.core.held.is_none(), "reads stay paused");
        let Some(session) = &self.session else {
            return;
        };
        assert!(session.up.is_empty() && session.down.is_empty());
        for (name, id) in self.sockets.iter().enumerate() {
            let Some(of_core) = self.core.names.get(NAMES[name]) else {
                continue;
            };
            let Wire::Connected { acks, .. } = &of_core.wire else {
                panic!("{} never connected", NAMES[name]);
            };
            assert!(acks.is_empty(), "an answered request still waits");
            assert!(of_core.socket.as_ref().unwrap().unsent.is_empty());
            assert_eq!(session.members[name].socket, *id);
        }
    }

    /// Situations that a run must reach, or its checks say little.
    fn situations(&self) -> [bool; 7] {
        let wire = self.core.names.get(NAMES[0]).map(|name| &name.wire);
        let question = self.questions[0];
        [
            matches!(wire, Some(Wire::Connected { acks, .. }) if acks.len() == 2),
            matches!(wire, Some(Wire::Flushing(messages)) if !messages.is_empty()),
            matches!(wire, Some(Wire::Abandoned)) && self.sockets[0].is_some(),
            matches!(wire, Some(Wire::Disconnecting(_))) && self.sockets[0].is_some(),
            self.core.held.is_some(),
            question.is_some()
                && self
                    .inbox(0)
                    .is_some_and(|inbox| inbox.connection != question),
            self.seen == [true, true],
        ]
    }
}

/// A value as numbers, with each `u64` marked because it names something.
/// The core only compares such names and counts up from the last one, so
/// [`Words::ranked`] keeps nothing but their order. That makes the states of
/// endless runs finite.
#[derive(Default)]
struct Words(Vec<(bool, u64)>);

impl Hasher for Words {
    fn write_u64(&mut self, name: u64) {
        self.0.push((true, name));
    }

    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let word = chunk
                .iter()
                .rev()
                .fold(0, |word, byte| word << 8 | u64::from(*byte));
            self.0.push((false, word));
        }
    }

    fn finish(&self) -> u64 {
        unreachable!("the words are read instead")
    }
}

impl Words {
    fn ranked(value: &impl Hash) -> Vec<u64> {
        let mut words = Self::default();
        value.hash(&mut words);
        let mut names: Vec<_> = words.0.iter().filter(|(name, _)| *name).collect();
        names.sort_unstable();
        names.dedup();
        let ids = names.partition_point(|(_, name)| *name < CONNECTIONS);
        let rank = |word: &(bool, u64)| match (word, names.binary_search(&word)) {
            ((false, word), _) => *word,
            (_, Ok(rank)) if rank < ids => rank as u64 + 1,
            (_, rank) => (rank.unwrap() - ids) as u64 + 1,
        };
        words.0.iter().map(rank).collect()
    }
}

impl World {
    /// Equal for states that differ only in how far they counted. 128 bits
    /// make a collision among millions of states as good as impossible.
    fn key(&self) -> u128 {
        let mut world = self.clone();
        world.core.next_id = 0;
        world.connections = 0;
        let words = Words::ranked(&world);
        let half = |salt: u64| {
            let mut hasher = DefaultHasher::new();
            (salt, &words).hash(&mut hasher);
            u128::from(hasher.finish())
        };
        half(0) << 64 | half(1)
    }
}

/// A message as `spec/Refine.lean` reads it: its socket, whether it is a reply,
/// and its mark.
type Msg = (u64, bool, Mark);

fn msg(message: &Message) -> Msg {
    (message.socket, message.reply.is_some(), message.mark)
}

/// The place of the constructor in `spec/Sioc/Name.lean`.
pub fn wire_number<M, W>(wire: &Wire<M, W>) -> usize {
    match wire {
        Wire::Idle => 0,
        Wire::Connecting => 1,
        Wire::Connected { .. } => 2,
        Wire::Abandoned => 3,
        Wire::Flushing(_) => 4,
        Wire::Disconnecting(_) => 5,
    }
}

impl World {
    /// The fields of `State` in `spec/Sioc/Name.lean`, with a number for each
    /// constructor.
    fn spec(&self, name: usize) -> impl Hash + use<> {
        let of_core = self.core.names.get(NAMES[name]);
        let socket = of_core.and_then(|name| name.socket.as_ref());
        let unsent = socket.iter().flat_map(|socket| &socket.unsent);
        let unsent: Vec<_> = unsent.map(|(message, _)| msg(message)).collect();
        let wire = of_core.map_or(&Wire::Idle, |name| &name.wire);
        let rest: Vec<_> = match wire {
            Wire::Flushing(rest) => rest.iter().map(msg).collect(),
            _ => Vec::new(),
        };
        let empty = Session::default();
        let session = self.session.as_ref().unwrap_or(&empty);
        let up = session.up.iter().filter(|(to, _)| *to == name);
        let up = up.map(|(_, up)| match up {
            Up::Connect { socket } => (0, (*socket, false, 0)),
            Up::Message(message) => (1, msg(message)),
            Up::Disconnect { .. } => (2, (0, false, 0)),
        });
        let up: Vec<(usize, Msg)> = up.collect();
        let member = &session.members[name];
        let member = match (wire, member.socket, member.leaving) {
            (Wire::Disconnecting(id), ..) if Some(*id) <= session.receipt => (4, None),
            (_, None, _) => (usize::from(member.ended), None),
            (_, socket, None) => (2, socket),
            (_, socket, Some(_)) => (3, socket),
        };
        // The specification has no acks.
        let down = session.down.iter().filter_map(|&(to, socket, packet)| {
            let packet: usize = match packet {
                Down::Connect => 0,
                Down::Refuse => 1,
                Down::Disconnect => 2,
                Down::Event { .. } => 3,
                Down::Ack { .. } => return None,
            };
            (to == name).then_some((packet, socket))
        });
        let down: Vec<_> = down.collect();
        (
            socket.map(|socket| socket.id),
            unsent,
            wire_number(wire),
            rest,
            up,
            member,
            down,
        )
    }

    /// A step from the view of one name, with the kind that `Refine.lean`
    /// expects for steps that accept or serve a packet.
    fn spec_step(&self, action: Action, next: &Self, name: usize) -> Vec<u64> {
        let served = || self.session.as_ref().unwrap().up[0].0;
        let kind: usize = match action {
            Action::Emit(at, _) if at == name => 1,
            // A reply to an earlier connection is refused.
            Action::Reply(at) if at == name && self.core != next.core => 1,
            Action::Serve | Action::Refuse if served() == name => 2,
            _ => 0,
        };
        Words::ranked(&(kind, self.spec(name), next.spec(name)))
    }
}

/// The graph of every reachable state.
#[derive(Default)]
struct Graph {
    index: HashMap<u128, u32>,
    states: Vec<State>,
    progress: Vec<(u32, u32)>,
    actions: HashSet<Discriminant<Action>>,
    situations: [bool; 7],
    /// Every different step of a name, if [`STEPS`] asks for them.
    spec_steps: Option<HashSet<Vec<u64>>>,
}

#[derive(Default)]
struct State {
    /// The first way into the state.
    parent: Option<(u32, Action)>,
    /// A hash of every step from here.
    steps: Option<u64>,
    /// Reached again, perhaps after another count.
    again: bool,
}

/// What one thread found. Worlds come only with steps into states that need
/// another look.
#[derive(Default)]
struct Found {
    edges: Vec<(u32, Action, u128, Option<Box<World>>)>,
    actions: HashSet<Discriminant<Action>>,
    steps: Vec<(u32, u64)>,
    situations: [bool; 7],
    spec_steps: HashSet<Vec<u64>>,
}

/// Prints the shortest way to the step whose assertion fails.
struct Trace<'a>(&'a Graph, u32, Option<Action>);

impl Drop for Trace<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let Self(graph, mut at, last) = *self;
            let mut path: Vec<_> = last.into_iter().collect();
            while let Some((parent, action)) = graph.states[at as usize].parent {
                path.push(action);
                at = parent;
            }
            path.reverse();
            eprintln!("after {path:?}");
        }
    }
}

impl Graph {
    /// Takes every step from every state, one distance from the start after
    /// another. A debug build explores each state for two of its counts if it
    /// can, and both must lead to the same states.
    fn explore(config: Config) -> Self {
        let mut graph = Self {
            index: HashMap::from([(World::new().key(), 0)]),
            states: vec![State::default()],
            spec_steps: std::env::var_os(STEPS).map(|_| HashSet::new()),
            ..Self::default()
        };
        let mut level = vec![(0, Box::new(World::new()))];
        while !level.is_empty() {
            let threads = std::thread::available_parallelism().map_or(1, usize::from);
            let size = level.len().div_ceil(threads);
            let found: Vec<_> = std::thread::scope(|scope| {
                let mut workers = Vec::new();
                while !level.is_empty() {
                    let worlds = level.split_off(level.len().saturating_sub(size));
                    workers.push(scope.spawn(|| graph.steps(config, worlds)));
                }
                workers.into_iter().map(|worker| worker.join()).collect()
            });
            for found in found {
                let found = found.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
                graph.add(found, &mut level);
            }
        }
        graph
    }

    fn add(&mut self, found: Found, level: &mut Vec<(u32, Box<World>)>) {
        for (at, steps) in found.steps {
            let known = self.states[at as usize].steps.get_or_insert(steps);
            assert_eq!(*known, steps, "a state depends on how far it counted");
        }
        self.actions.extend(found.actions);
        for (index, reached) in found.situations.into_iter().enumerate() {
            self.situations[index] |= reached;
        }
        self.spec_steps
            .iter_mut()
            .for_each(|steps| steps.extend(found.spec_steps.iter().cloned()));
        for (from, action, key, world) in found.edges {
            let new = u32::try_from(self.states.len()).unwrap();
            let to = *self.index.entry(key).or_insert(new);
            if action.progress() {
                self.progress.push((from, to));
            }
            let parent = Some((from, action));
            if to == new {
                self.states.push(State {
                    parent,
                    // Optimized builds are for larger runs of the same code.
                    again: !cfg!(debug_assertions),
                    ..State::default()
                });
            } else if std::mem::replace(&mut self.states[to as usize].again, true) {
                continue;
            }
            level.extend(world.map(|world| (to, world)));
        }
    }

    fn steps(&self, config: Config, worlds: Vec<(u32, Box<World>)>) -> Found {
        let mut found = Found::default();
        for (from, world) in worlds {
            for (index, reached) in world.situations().into_iter().enumerate() {
                found.situations[index] |= reached;
            }
            let actions = world.actions(config);
            if !actions.iter().any(|action| action.progress()) {
                let _trace = Trace(self, from, None);
                world.settled();
            }
            let mut steps = DefaultHasher::new();
            for action in actions {
                let _trace = Trace(self, from, Some(action));
                let next = world.act(config, action);
                if self.spec_steps.is_some() {
                    let step = |name| world.spec_step(action, &next, name);
                    found.spec_steps.extend((0..config.names).map(step));
                }
                let key = next.key();
                (action, key).hash(&mut steps);
                let known = self.index.get(&key).map(|at| &self.states[*at as usize]);
                let next = known
                    .is_none_or(|state| !state.again)
                    .then(|| Box::new(next));
                found.actions.insert(discriminant(&action));
                if next.is_some() || action.progress() {
                    found.edges.push((from, action, key, next));
                }
            }
            found.steps.push((from, steps.finish()));
        }
        found
    }

    /// Progress alone must end, or an execution could stay busy forever
    /// without settling. Removes states that no progress leads to until only
    /// cycles are left.
    fn check_progress_ends(&self) {
        let states = self.states.len();
        let (mut incoming, mut next) = (vec![0; states], vec![Vec::new(); states]);
        for &(from, to) in &self.progress {
            incoming[to as usize] += 1;
            next[from as usize].push(to as usize);
        }
        let mut ready: Vec<_> = (0..states).filter(|&at| incoming[at] == 0).collect();
        while let Some(at) = ready.pop() {
            for &to in &next[at] {
                incoming[to] -= 1;
                if incoming[to] == 0 {
                    ready.push(to);
                }
            }
        }
        if let Some(at) = incoming.iter().position(|&count| count > 0) {
            let _trace = Trace(self, u32::try_from(at).unwrap(), None);
            panic!("progress can go on forever");
        }
    }
}

pub const ONE: Config = Config {
    slots: 1,
    down: 1,
    names: 1,
    marks: 2,
    acks: true,
    questions: true,
    fault: None,
};

fn check(config: Config) -> Graph {
    let graph = Graph::explore(config);
    graph.check_progress_ends();
    eprintln!("{config:?} has {} states", graph.states.len());
    if let Some((dir, steps)) = std::env::var_os(STEPS).zip(graph.spec_steps.as_ref()) {
        let line = |step: &Vec<u64>| step.iter().map(|word| format!("{word} ")).collect();
        let lines: Vec<String> = steps.iter().map(line).collect();
        let Config {
            slots,
            names,
            marks,
            ..
        } = config;
        let file = std::path::Path::new(&dir).join(format!("{slots}-{names}-{marks}.txt"));
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(file, lines.join("\n")).unwrap();
    }
    graph
}

#[test]
fn one_namespace() {
    let graph = check(ONE);
    assert_eq!(graph.situations, [true; 7]);
    assert_eq!(graph.actions.len(), 22, "an action never happens");
}

#[test]
#[ignore = "needs an optimized build"]
fn two_slots() {
    check(Config {
        slots: 2,
        down: 2,
        ..ONE
    });
}

/// Two namespaces with one kind of traffic at a time, because what they have
/// in common treats every kind the same.
#[test]
#[ignore = "needs an optimized build"]
fn two_namespaces() {
    for (marks, acks, questions) in [(2, false, false), (1, true, false), (0, false, true)] {
        check(Config {
            names: 2,
            marks,
            acks,
            questions,
            ..ONE
        });
    }
}

#[test]
#[should_panic(expected = "CONNECT for a name that the server holds")]
fn a_receipt_needs_a_server_that_is_done() {
    let fault = Some(Fault::EarlyReceipt);
    check(Config { fault, ..ONE });
}

#[test]
#[should_panic(expected = "reads stay paused")]
fn a_full_receiver_needs_a_deadline() {
    let fault = Some(Fault::NoDeadline);
    check(Config { fault, ..ONE });
}
