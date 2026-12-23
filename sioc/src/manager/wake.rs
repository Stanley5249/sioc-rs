//! Runs the real [`Core`] and [`Shared`] under Loom, which tries every
//! interleaving of handles and a driver. A lost wakeup shows up as a deadlock.
//!
//! Loom cannot look into Tokio, so Loom's `Notify` stands in for Tokio's. Both
//! store one permit for one waiter.

use loom::sync::Arc;
use loom::thread;

use super::conformance::{Inbox, NAMES};
use super::core::{Core, Step, Write};
use crate::parser::Decoded;

#[expect(clippy::duplicate_mod, reason = "Loom replaces its lock and wakeup")]
#[path = "shared.rs"]
mod shared;

mod sync {
    pub use loom::sync::{Mutex, MutexGuard};

    pub struct Notify(loom::sync::Notify);

    impl Notify {
        pub fn new() -> Self {
            Self(loom::sync::Notify::new())
        }

        pub fn notify_one(&self) {
            self.0.notify();
        }

        pub fn wait(&self) {
            self.0.wait();
        }
    }
}

type Shared = shared::Shared<Core<Inbox, (), ()>>;

/// Takes one step per lock like the driver until the core has nothing to do,
/// and returns whether it is done for good.
fn settle(shared: &Shared) -> bool {
    loop {
        let mut core = shared.lock();
        match core.step() {
            Step::Open => core.opened(),
            Step::Finish => return true,
            Step::Wait if core.has_message() => match core.next_message().unwrap() {
                Write::Connect(ns, _) => {
                    let connect = serde_json::from_str(r#"{"sid":""}"#).unwrap();
                    core.receive(&ns, Decoded::Connect(connect), 1);
                }
                Write::Message(()) => {}
                Write::Disconnect(_, receipt) => core.processed(receipt),
            },
            Step::Wait => return false,
            Step::Cancel | Step::Close => {}
        }
    }
}

type Change = fn(&mut Core<Inbox, (), ()>);

/// Each thread makes its changes to socket 1 while the driver runs.
fn no_wakeup_is_lost<const N: usize>(threads: [&'static [Change]; N]) {
    loom::model(move || {
        let shared = Arc::new(Shared::new(Core::new()));
        let connect = |core: &mut Core<_, _, _>| core.connect(NAMES[0].into(), Inbox::new());
        assert_eq!(shared.with(connect).unwrap(), 1);
        assert!(!settle(&shared));
        let threads = threads.map(|changes| {
            let shared = Arc::clone(&shared);
            thread::spawn(move || changes.iter().for_each(|change| shared.with(change)))
        });
        while !settle(&shared) {
            shared.wake.wait();
        }
        for thread in threads {
            thread.join().unwrap();
        }
    });
}

const EMIT: Change = |core| core.emit(NAMES[0], 1, None, |_| ()).unwrap();
const LEAVE: Change = |core| core.disconnect(NAMES[0], 1);

#[test]
fn one_handle_wakes_the_driver() {
    no_wakeup_is_lost([&[EMIT, LEAVE, Core::drop_client]]);
}

#[test]
#[ignore = "needs an optimized build"]
fn two_handles_wake_the_driver() {
    no_wakeup_is_lost([&[LEAVE], &[Core::drop_client]]);
}
