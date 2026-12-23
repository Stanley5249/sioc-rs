//! Runs the real driver and handles next to the checker's [`World`], which
//! only takes steps that `checker.rs` has verified. Whenever both wait, their
//! cores must be in the same state. The scripts are every sequence of a few
//! actions of the application, the server and the network.

use futures_util::FutureExt;

use super::checker::{Action, Config, NAMES, ONE, World, wire_number};
use super::core::{Core, Engine, Handle, Waiter};
use super::tests::{Ack, Rig, Session, event, event_with_ack, settle};
use crate::client::{ChannelConfig, ReconnectionConfig, SocketReceiver, SocketSender};
use crate::packet::{ClientPacket, DynAckId, ServerPacket};

const CONFIG: Config = Config {
    names: 2,
    down: 4,
    ..ONE
};
const LENGTH: usize = 5;

/// What both cores must agree on. Their numbers and packets differ.
fn state<H: Handle, M, W: Waiter>(core: &Core<H, M, W>) -> String {
    let names = core.names.iter().map(|(ns, name)| {
        let unsent = name.socket.as_ref().map(|socket| socket.unsent.len());
        (ns, unsent, wire_number(&name.wire))
    });
    let held = core.held.as_ref().map(|(ns, _)| ns);
    format!("{:?} {held:?} {:?}", core.engine, names.collect::<Vec<_>>())
}

/// Whether the script decides when this happens.
fn scripted(action: Action) -> bool {
    match action {
        Action::Connect(_) | Action::Emit(..) | Action::Reply(_) | Action::Leave(_) => true,
        Action::Read(_) | Action::Expire | Action::Kick(_) | Action::Push { .. } => true,
        Action::Lose { retry } => retry,
        _ => false,
    }
}

impl World {
    /// Lets the driver and an obliging server finish what they can.
    fn settle(mut self) -> Self {
        let next =
            |action: &Action| action.progress() && !scripted(*action) && *action != Action::Refuse;
        while let Some(action) = self.actions(CONFIG).into_iter().find(next) {
            self = self.act(CONFIG, action);
        }
        self
    }

    fn scripts(&self, script: &mut Vec<Action>, out: &mut Vec<Vec<Action>>) {
        if script.len() == LENGTH {
            out.push(script.clone());
            return;
        }
        for action in self
            .actions(CONFIG)
            .into_iter()
            .filter(|action| scripted(*action))
        {
            script.push(action);
            self.act(CONFIG, action).settle().scripts(script, out);
            script.pop();
        }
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
        let ns = |name: usize| ["", "/a,"][name];
        let session = self.session.as_ref();
        match action {
            Action::Connect(name) => {
                self.sockets[name] = Some(self.rig.client.connect(NAMES[name]).unwrap());
            }
            Action::Emit(name, mark) => {
                let (packet, ack) = event_with_ack("[1]");
                let packet = if mark > 0 { packet } else { event("[0]") };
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
            Action::Expire => tokio::time::sleep(std::time::Duration::from_secs(10)).await,
            Action::Lose { .. } => self.session = None,
            Action::Kick(name) => session.unwrap().send(&format!("1{}", ns(name))).await,
            Action::Push { name, question } => {
                let id = if question { "0" } else { "" };
                let text = format!("2{}{id}[1]", ns(name));
                session.unwrap().send(&text).await;
            }
            _ => unreachable!("not scripted"),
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
    let mut world = World::new();
    for (index, action) in script.iter().enumerate() {
        world = world.act(CONFIG, *action).settle();
        real.act(*action).await;
        real.settle().await;
        let at = &script[..=index];
        assert_eq!(
            state(&real.rig.client.shared.0.lock()),
            state(&world.core),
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
            let expected = world.inbox(name).map(|inbox| inbox.packets.len());
            assert_eq!(packets, expected, "{at:?}");
        }
    }
}

#[test]
fn the_driver_reaches_the_states_of_the_checker() {
    let mut scripts = Vec::new();
    World::new().scripts(&mut Vec::new(), &mut scripts);
    eprintln!("{} scripts", scripts.len());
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
