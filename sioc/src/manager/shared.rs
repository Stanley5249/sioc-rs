//! The lock around the core. `wake.rs` compiles this file against Loom.

use std::sync::PoisonError;

#[cfg(verus_only)]
use {crate::spec::driver::*, vstd::prelude::*};

use super::sync::{Mutex, MutexGuard, Notify};

#[cfg_attr(verus_only, verus_verify, verifier::reject_recursive_types(C))]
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

#[cfg_attr(verus_only, verus_verify)]
impl<C> Shared<C> {
    #[cfg_attr(verus_only, verus_verify)]
    pub fn new(core: C) -> Self {
        Self {
            core: Mutex::new(core),
            wake: Notify::new(),
        }
    }

    /// Runs `f` for a handle and wakes the driver.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(requires
        forall|core: &mut C| sound(*core) ==> #[trigger] f.requires((core,)),
        forall|core: &mut C, out: R| sound(*core) && #[trigger] f.ensures((core,), out)
            ==> sound(*final(core)) && changes(*final(core), *core),
    ))]
    pub fn with<R>(&self, f: impl FnOnce(&mut C) -> R) -> R {
        let result = f(&mut self.lock());
        self.wake.notify_one();
        result
    }

    #[cfg_attr(verus_only, verifier::external)]
    pub fn lock(&self) -> MutexGuard<'_, C> {
        // A panic under the lock ends the driver, whose guard shuts the core
        // down. Handles must still reach it to see that.
        self.core.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
