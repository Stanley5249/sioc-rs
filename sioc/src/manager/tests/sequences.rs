//! Seeded random sequences of handle, engine, and server inputs, checked
//! against invariants that no single scenario covers. The model below tracks
//! only what a well-behaved server and engine would allow next, never what
//! the core should decide, so it does not repeat the core's rules.

use std::collections::HashMap;
use std::sync::Arc;

use eioc::prelude::ClientMessage;
use tokio::sync::Semaphore;

use super::rig::{Effect, Rig, TestHandles, event};

const NAMESPACES: [&str; 2] = ["/", "/b"];
const SEEDS: u64 = 200;
const STEPS: usize = 300;

/// The engine as the driver sees it, from the core's effects.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Engine {
    Closed,
    Opening,
    Open,
}

#[derive(Default)]
struct Namespace {
    /// The live handles, if the last `connect` succeeded and they have not
    /// disconnected.
    live: Option<TestHandles>,
    /// The CONNECT the current engine carried and the server has not
    /// answered yet.
    connect_sent: bool,
    /// Whether the server confirmed the namespace on the current engine.
    confirmed: bool,
    /// The last event number the engine carried for this name.
    last_event: Option<u32>,
}

struct Model {
    rig: Rig,
    engine: Engine,
    close_requested: bool,
    retry_scheduled: bool,
    namespaces: HashMap<&'static str, Namespace>,
    /// The event and ack capacities of every `connect`, checked for leaked
    /// slots at the end.
    created: Vec<(Arc<Semaphore>, Arc<Semaphore>)>,
    next_event: u32,
}

impl Model {
    fn new() -> Self {
        Self {
            rig: Rig::reconnecting(),
            engine: Engine::Closed,
            close_requested: false,
            retry_scheduled: false,
            namespaces: NAMESPACES
                .iter()
                .map(|&ns| (ns, Namespace::default()))
                .collect(),
            created: Vec::new(),
            next_event: 0,
        }
    }

    fn apply_effects(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Open => {
                    assert_eq!(self.engine, Engine::Closed, "opened a second engine");
                    self.engine = Engine::Opening;
                    self.close_requested = false;
                    self.retry_scheduled = false;
                }
                Effect::Close => {
                    assert_ne!(self.engine, Engine::Closed, "closed a missing engine");
                    self.close_requested = true;
                }
                Effect::Schedule(_) => self.retry_scheduled = true,
                Effect::Cancel => self.retry_scheduled = false,
            }
        }
    }

    fn effects(&mut self) {
        let effects = self.rig.effects();
        self.apply_effects(effects);
    }

    /// Reads every server packet, so no receiver fills and blocks a packet.
    fn drain_receivers(&mut self) {
        for ns in self.namespaces.values_mut() {
            if let Some(handles) = &mut ns.live {
                while handles.server_packet_rx.try_recv().is_ok() {}
            }
        }
    }

    /// The engine takes one message, which must be one the server accepts.
    fn take_message(&mut self) {
        let Some(message) = self.rig.core.next_message() else {
            return;
        };
        let ClientMessage::Text(message) = message else {
            panic!("these sequences send no binary packets");
        };
        assert_eq!(
            self.engine,
            Engine::Open,
            "wrote {message} before the handshake"
        );
        let message = message.to_string();
        let (kind, rest) = message.split_at(1);
        let (ns, payload) = match rest.strip_prefix('/') {
            Some(rest) => {
                let (name, payload) = rest.split_once(',').expect("a namespace ends at a comma");
                (format!("/{name}"), payload)
            }
            None => ("/".to_owned(), rest),
        };
        let state = self
            .namespaces
            .get_mut(ns.as_str())
            .expect("only opened namespaces send");
        if kind == "0" {
            state.connect_sent = true;
            return;
        }
        assert!(
            state.confirmed,
            "sent {message} for a namespace the current engine has not confirmed"
        );
        match kind {
            "1" => state.confirmed = false,
            "2" => {
                let number = payload
                    .trim_start_matches(|c: char| c.is_ascii_digit())
                    .trim_start_matches("[\"")
                    .trim_end_matches("\"]")
                    .parse::<u32>()
                    .expect("events carry their number");
                assert!(
                    state.last_event.is_none_or(|last| last < number),
                    "event {number} left after event {:?} of {ns}",
                    state.last_event
                );
                state.last_event = Some(number);
            }
            _ => {}
        }
    }

    fn step(&mut self, rng: &mut fastrand::Rng) {
        let ns = NAMESPACES[rng.usize(..NAMESPACES.len())];
        match rng.u8(..10) {
            0 | 1 => {
                if self.namespaces[ns].live.is_some() {
                    self.next_event += 1;
                    let payload: &'static str =
                        Box::leak(format!("[\"{}\"]", self.next_event).into_boxed_str());
                    // A full send buffer or a closing name refuses the event.
                    let _ = self.rig.try_send(ns, event(payload));
                }
            }
            2 | 3 => self.take_message(),
            4 => {
                if self.engine == Engine::Opening && !self.close_requested {
                    self.rig.handshake();
                    self.engine = Engine::Open;
                }
            }
            5 => {
                let talks = self.server_talks();
                let state = self.namespaces.get_mut(ns).expect("known namespace");
                if talks && state.connect_sent {
                    state.connect_sent = false;
                    state.confirmed = true;
                    assert!(self.rig.confirm(ns).is_none());
                }
            }
            6 => {
                if self.server_talks() && self.namespaces[ns].confirmed {
                    let prefix = if ns == "/" {
                        String::new()
                    } else {
                        format!("{ns},")
                    };
                    assert!(self.rig.server(&format!("2{prefix}[\"in\"]")).is_none());
                }
            }
            7 => {
                let talks = self.server_talks();
                let state = self.namespaces.get_mut(ns).expect("known namespace");
                if talks && state.confirmed {
                    state.confirmed = false;
                    let prefix = if ns == "/" {
                        String::new()
                    } else {
                        format!("{ns},")
                    };
                    assert!(self.rig.server(&format!("1{prefix}")).is_none());
                    state.live = None;
                }
            }
            8 => {
                if self.namespaces[ns].live.is_some() {
                    let effects = self.rig.disconnect(ns);
                    self.apply_effects(effects);
                    self.namespaces.get_mut(ns).expect("known namespace").live = None;
                } else {
                    let handles = self.rig.connect(ns, "{}", 64);
                    self.created.push((
                        Arc::clone(&handles.capacity),
                        Arc::clone(&handles.ack_capacity),
                    ));
                    // Otherwise the old handles still flush, so this attempt
                    // waits and the test drops it, as a cancelled `connect`.
                    if matches!(handles.result, Ok(None)) {
                        self.namespaces.get_mut(ns).expect("known namespace").live = Some(handles);
                    }
                }
            }
            _ => {
                if self.engine != Engine::Closed && (self.close_requested || rng.bool()) {
                    self.lose_engine();
                } else if self.retry_scheduled {
                    let effects = self.rig.reconnect();
                    self.retry_scheduled = false;
                    self.apply_effects(effects);
                }
            }
        }
        self.effects();
        self.drain_receivers();
    }

    /// Whether the server's packets reach the core. After the core asks for
    /// the close, a real engine delivers nothing more.
    fn server_talks(&self) -> bool {
        self.engine == Engine::Open && !self.close_requested
    }

    /// The engine ends, by request or by loss, and the server forgets every
    /// namespace with it.
    fn lose_engine(&mut self) {
        self.engine = Engine::Closed;
        for state in self.namespaces.values_mut() {
            state.connect_sent = false;
            state.confirmed = false;
        }
        let effects = self.rig.close();
        self.apply_effects(effects);
    }

    /// Ends every handle and the client, then lets the engine finish, and
    /// checks that every slot came back.
    fn finish(mut self) {
        for ns in NAMESPACES {
            if self.namespaces[ns].live.is_some() {
                let effects = self.rig.disconnect(ns);
                self.apply_effects(effects);
                self.namespaces.get_mut(ns).expect("known namespace").live = None;
            }
        }
        let effects = self.rig.drop_client();
        self.apply_effects(effects);
        for _ in 0..1000 {
            if self.rig.core.is_finished() {
                break;
            }
            while self.rig.core.has_message() {
                self.take_message();
            }
            // The last flushed message may ask for the close.
            self.effects();
            if self.engine != Engine::Closed {
                self.lose_engine();
            } else if self.retry_scheduled {
                let effects = self.rig.reconnect();
                self.retry_scheduled = false;
                self.apply_effects(effects);
            }
            self.effects();
        }
        assert!(
            self.rig.core.is_finished(),
            "the core never finished: {:#?} model engine {:?} retry {}",
            self.rig.core,
            self.engine,
            self.retry_scheduled
        );
        for (capacity, ack_capacity) in &self.created {
            assert_eq!(capacity.available_permits(), 8, "an event slot leaked");
            assert_eq!(ack_capacity.available_permits(), 8, "an ack slot leaked");
        }
    }
}

/// For each seed, events of one name leave in submission order, nothing is
/// written before the handshake or for a namespace the current engine has
/// not confirmed, only one engine runs at a time, and once every handle and
/// the client are gone the core finishes with every slot returned.
#[test]
fn random_sequences_keep_order_confirmation_and_slot_accounting() {
    for seed in 0..SEEDS {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut model = Model::new();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for _ in 0..STEPS {
                model.step(&mut rng);
            }
            model.finish();
        }));
        if let Err(panic) = result {
            eprintln!("seed {seed} failed");
            std::panic::resume_unwind(panic);
        }
    }
}
