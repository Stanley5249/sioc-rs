//! Random operation sequences against a model of the JavaScript server.
//!
//! Handles and the driver change the [`Core`] one locked transition at a
//! time, so a sequence of its calls stands for any interleaving of threads.
//! The server panics wherever the real one would close the connection, and
//! handles DISCONNECT later than CONNECT, as Node does. Each socket names
//! itself in its auth and events, so nothing can cross to a replacement
//! unseen. Most sequences are short, which keeps a failure readable.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use bytestring::ByteString;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::{Core, Handles};
use crate::engine::{ClientMessage, ServerMessage};
use crate::packet::{ClientPacket, DynAck, DynAckId, ServerPacket};

const NAMES: [&str; 2] = ["/", "/a"];
const SENDER: usize = 2;
const WIRE: usize = 2;
const ATTACHMENT: &str = "attachment";

/// The application's side of one namespace.
struct Handle {
    ns: ByteString,
    capacity: Arc<Semaphore>,
    closed: CancellationToken,
    packet_rx: mpsc::Receiver<ServerPacket>,
    end_rx: oneshot::Receiver<Result<ServerPacket, crate::error::TerminalError>>,
    /// Whether the last CONNECT the application saw is still current.
    confirmed: bool,
    accepted: u64,
    submitted: u64,
    /// Whether the events accepted before a local disconnect must go out.
    flushes: bool,
    acks: Vec<(u64, oneshot::Receiver<DynAck>)>,
    questions: Vec<(usize, DynAckId)>,
}

#[derive(Default)]
struct Server {
    /// The socket that each connected name belongs to.
    members: BTreeMap<String, usize>,
    /// DISCONNECT packets that wait for the next tick, with their receipts.
    leaving: Vec<(String, u64)>,
    /// Names the server ended, whose packets may still be on their way.
    kicked: BTreeSet<String>,
    /// Sockets with an unanswered question. Every question has the id 0.
    asked: BTreeSet<usize>,
    output: VecDeque<String>,
}

struct World {
    core: Core,
    rng: fastrand::Rng,
    handles: Vec<Handle>,
    /// The current engine session, if any, and how many came before it.
    session: Option<Server>,
    sessions: usize,
    wire: VecDeque<ClientMessage>,
}

fn prefix(ns: &str) -> String {
    match ns {
        "/" => String::new(),
        _ => format!("{ns},"),
    }
}

impl World {
    fn live(&self, ns: &str) -> Option<usize> {
        self.handles
            .iter()
            .position(|handle| handle.ns == ns && !handle.closed.is_cancelled())
    }

    fn connect(&mut self, ns: &'static str) {
        let id = self.handles.len();
        let capacity = Arc::new(Semaphore::new(SENDER));
        let closed = CancellationToken::new();
        let (packet_tx, packet_rx) = mpsc::channel(64);
        let (end_tx, end_rx) = oneshot::channel();
        let handles = Handles {
            auth: format!(r#"{{"id":{id}}}"#).into(),
            capacity: Arc::clone(&capacity),
            closed: closed.clone(),
            packet_tx,
            end_tx,
        };
        let busy = self.live(ns).is_some();
        assert_eq!(self.core.connect(ns.into(), handles).is_err(), busy);
        if !busy {
            self.handles.push(Handle {
                ns: ns.into(),
                capacity,
                closed,
                packet_rx,
                end_rx,
                confirmed: false,
                accepted: 0,
                submitted: 0,
                flushes: false,
                acks: Vec::new(),
                questions: Vec::new(),
            });
        }
    }

    fn emit(&mut self, id: usize) {
        let handle = &mut self.handles[id];
        let Ok(permit) = Arc::clone(&handle.capacity).try_acquire_owned() else {
            return;
        };
        let seq = handle.accepted;
        let (ack_tx, ack_rx) = oneshot::channel();
        let packet = ClientPacket::Event {
            payload: format!("[{id},{seq}]").into(),
            ack_tx: Some(ack_tx),
            attachments: None,
        };
        self.core.send(&handle.ns, packet, permit).unwrap();
        handle.accepted += 1;
        handle.acks.push((seq, ack_rx));
    }

    fn reply(&mut self, id: usize) {
        let handle = &mut self.handles[id];
        let Some((session, question)) = handle.questions.pop() else {
            return;
        };
        let current = handle.confirmed && !handle.closed.is_cancelled() && session == self.sessions;
        if let Ok(permit) = Arc::clone(&handle.capacity).try_acquire_owned() {
            let packet = ClientPacket::Ack {
                payload: format!("[{id}]").into(),
                id: question,
                attachments: None,
            };
            let sent = self.core.send(&handle.ns, packet, permit);
            assert_eq!(sent.is_ok(), current);
        }
    }

    fn disconnect(&mut self, id: usize) {
        let handle = &mut self.handles[id];
        handle.flushes = handle.confirmed && !handle.closed.is_cancelled();
        self.core.disconnect(&handle.ns, &handle.capacity);
        assert!(handle.closed.is_cancelled());
    }

    /// Moves one message from the manager to the engine.
    fn submit(&mut self) {
        if self.session.is_none() || self.wire.len() == WIRE {
            return;
        }
        let Some(message) = self.core.next_message() else {
            return;
        };
        if message.text.starts_with('2') {
            let (id, seq) = event(&message.text);
            let handle = &mut self.handles[id];
            assert_eq!(seq, handle.submitted, "each event goes out once, in order");
            handle.submitted += 1;
        }
        self.wire.push_back(message);
    }

    /// Lets the server read one message.
    fn serve(&mut self) {
        let Some(server) = &mut self.session else {
            return;
        };
        let Some(ClientMessage { text, receipt, .. }) = self.wire.pop_front() else {
            return;
        };
        let ns = match text.split_once(',') {
            Some((head, _)) if head[1..].starts_with('/') => &head[1..],
            _ => "/",
        };
        let member = server.members.get(ns).copied();
        match text.as_bytes()[0] {
            b'0' => {
                assert_eq!(member, None, "CONNECT for a connected namespace");
                let id = number(&text, "\"id\":");
                if self.rng.u8(..8) == 0 {
                    server.output.push_back(format!("4{}\"no\"", prefix(ns)));
                } else {
                    server.members.insert(ns.to_owned(), id);
                    server.kicked.remove(ns);
                    let packet = format!(r#"0{}{{"sid":"{id}"}}"#, prefix(ns));
                    server.output.push_back(packet);
                }
            }
            _ if member.is_none() => {
                assert!(server.kicked.contains(ns), "{text} for a namespace it left");
                // The JavaScript server closes the connection, and others
                // ignore the packet. The transport reports it either way.
                if self.rng.bool() {
                    self.close();
                } else if let Some(receipt) = receipt {
                    server.leaving.push((ns.to_owned(), receipt));
                }
            }
            b'1' => {
                let left = &self.handles[member.unwrap()];
                assert!(!left.flushes || left.submitted == left.accepted);
                server.leaving.push((ns.to_owned(), receipt.unwrap()));
            }
            b'2' => {
                let (id, seq) = event(&text);
                assert_eq!(member, Some(id), "an event crossed to another socket");
                let ack = number::<u64>(&text, &format!("2{}", prefix(ns)));
                let packet = format!("3{}{ack}[{id},{seq}]", prefix(ns));
                // Acks may overtake each other.
                let at = self.rng.usize(..=server.output.len());
                let after_connect = server
                    .output
                    .iter()
                    .rposition(|text| !text.starts_with('3'));
                server
                    .output
                    .insert(at.max(after_connect.map_or(0, |at| at + 1)), packet);
            }
            b'3' => {
                let id = number(&text, "[");
                assert_eq!(member, Some(id), "a reply crossed to another socket");
                assert!(server.asked.remove(&id), "a reply without a question");
            }
            _ => panic!("unexpected packet {text}"),
        }
    }

    /// Handles deferred DISCONNECT packets, which completes their receipts.
    fn tick(&mut self) {
        let Some(server) = &mut self.session else {
            return;
        };
        for (ns, receipt) in server.leaving.drain(..) {
            server.members.remove(&ns);
            self.core.processed(receipt);
        }
    }

    fn act(&mut self, ns: &str) {
        let Some(server) = &mut self.session else {
            return;
        };
        let Some(&id) = server.members.get(ns) else {
            return;
        };
        if self.rng.u8(..3) == 0 {
            server.output.push_back(format!("1{}", prefix(ns)));
            server.members.remove(ns);
            server.asked.remove(&id);
            server.kicked.insert(ns.to_owned());
        } else if server.asked.insert(id) {
            let question = r#"0["ask",{"_placeholder":true,"num":0}]"#;
            let header = format!("51-{}{question}", prefix(ns));
            server.output.extend([header, ATTACHMENT.to_owned()]);
        }
    }

    /// Moves one message from the engine to the manager and the application.
    fn deliver(&mut self) {
        let Some(text) = self.session.as_mut().and_then(|s| s.output.pop_front()) else {
            return;
        };
        let message = match &*text {
            ATTACHMENT => ServerMessage::Binary(ATTACHMENT.into()),
            _ => ServerMessage::Text(text.into()),
        };
        assert!(self.core.receive(message).unwrap().is_none());
        for (id, handle) in self.handles.iter_mut().enumerate() {
            while let Ok(packet) = handle.packet_rx.try_recv() {
                match packet {
                    ServerPacket::Connect(connect) => {
                        assert_eq!(connect.sid, id.to_string());
                        handle.confirmed = true;
                    }
                    ServerPacket::Event(event) => {
                        assert_eq!(event.attachments.unwrap(), [ATTACHMENT]);
                        handle.questions.push((self.sessions, event.id.unwrap()));
                    }
                    packet => panic!("{packet:?} belongs outside the queue"),
                }
            }
            if let Ok(end) = handle.end_rx.try_recv() {
                assert!(end.is_ok() && handle.closed.is_cancelled());
            }
        }
    }

    fn open(&mut self) {
        if self.session.is_none() && self.core.wants_engine() {
            self.session = Some(Server::default());
            self.core.opened();
        }
    }

    fn close(&mut self) {
        if self.session.take().is_some() {
            self.wire.clear();
            self.core.closed();
            self.sessions += 1;
            for handle in &mut self.handles {
                handle.confirmed = false;
            }
        }
    }

    fn check(&mut self) {
        for handle in &mut self.handles {
            if !handle.closed.is_cancelled() {
                let held = SENDER - handle.capacity.available_permits();
                let events = usize::try_from(handle.accepted - handle.submitted).unwrap();
                assert!(events <= held, "an unsent event released its slot");
            }
            let id = |ack: &DynAck| event(&ack.payload);
            handle.acks.retain_mut(|(seq, rx)| match rx.try_recv() {
                Ok(ack) => {
                    assert_eq!(id(&ack).1, *seq, "an ack resolved another request");
                    false
                }
                Err(oneshot::error::TryRecvError::Closed) => false,
                Err(oneshot::error::TryRecvError::Empty) => true,
            });
        }
    }

    fn step(&mut self) {
        let ns = NAMES[self.rng.usize(..NAMES.len())];
        let live = self.live(ns);
        match (self.rng.u8(..20), live) {
            (0..2, _) => self.connect(ns),
            (2..5, Some(id)) => self.emit(id),
            (5, Some(id)) => self.reply(id),
            (6, Some(id)) => self.disconnect(id),
            (7..11, _) => self.submit(),
            (11..14, _) => self.serve(),
            (14, _) => self.tick(),
            (15, _) => self.act(ns),
            (16..19, _) => self.deliver(),
            (19, _) if self.rng.u8(..4) == 0 => self.close(),
            _ => self.open(),
        }
        self.check();
    }

    /// Runs without new faults until nothing is left to do.
    fn settle(&mut self) {
        for _ in 0..200 {
            self.open();
            self.submit();
            self.serve();
            self.tick();
            self.deliver();
            self.check();
        }
        assert!(!self.core.has_message() && self.wire.is_empty());
        for (id, handle) in self.handles.iter().enumerate() {
            assert_eq!(handle.capacity.available_permits(), SENDER, "a slot leaked");
            if !handle.closed.is_cancelled() {
                let members = &self.session.as_ref().unwrap().members;
                assert_eq!(members.get(&*handle.ns), Some(&id));
                assert_eq!(handle.submitted, handle.accepted, "an event was lost");
            }
            let live = !handle.closed.is_cancelled();
            assert!(
                live || handle.acks.is_empty(),
                "a closed socket left a waiter"
            );
        }
    }
}

/// The digits after `marker`.
fn number<T: std::str::FromStr<Err: std::fmt::Debug>>(text: &str, marker: &str) -> T {
    let rest = &text[text.find(marker).unwrap() + marker.len()..];
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    rest[..digits].parse().unwrap()
}

/// The socket and sequence number of `[id,seq]`.
fn event(text: &str) -> (usize, u64) {
    let payload = &text[text.find('[').unwrap()..];
    (number(payload, "["), number(payload, ","))
}

#[test]
fn any_interleaving_keeps_the_strict_server_connected() {
    for seed in 0..5_000 {
        let mut world = World {
            core: Core::new(),
            rng: fastrand::Rng::with_seed(seed),
            handles: Vec::new(),
            session: None,
            sessions: 0,
            wire: VecDeque::new(),
        };
        let guard = Seed(seed);
        for _ in 0..seed % 200 {
            world.step();
        }
        world.settle();
        // Work may still wait for the driver when it stops.
        for _ in 0..seed % 7 {
            world.step();
        }
        world.core.shut_down();
        world.check();
        for handle in &world.handles {
            assert!(handle.closed.is_cancelled() && handle.acks.is_empty());
            assert!(handle.capacity.is_closed());
        }
        std::mem::forget(guard);
    }
}

/// Names the sequence whose assertion is unwinding through it.
struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        eprintln!("failed seed: {}", self.0);
    }
}
