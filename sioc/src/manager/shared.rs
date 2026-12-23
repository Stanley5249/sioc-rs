//! The lock around the core. `wake.rs` compiles this file against Loom.

use std::sync::PoisonError;

use super::sync::{Mutex, MutexGuard, Notify};

pub(crate) struct Shared<C> {
    core: Mutex<C>,
    /// Wakes the driver after a handle changed the core.
    pub wake: Notify,
}

impl<C> std::fmt::Debug for Shared<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").finish_non_exhaustive()
    }
}

impl<C> Shared<C> {
    pub fn new(core: C) -> Self {
        Self {
            core: Mutex::new(core),
            wake: Notify::new(),
        }
    }

    /// Runs `f` on the core and wakes the driver.
    pub fn with<R>(&self, f: impl FnOnce(&mut C) -> R) -> R {
        let result = f(&mut self.lock());
        self.wake.notify_one();
        result
    }

    pub fn lock(&self) -> MutexGuard<'_, C> {
        // A panic under the lock ends the driver, whose guard shuts the core
        // down. Handles must still reach it to see that.
        self.core.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
