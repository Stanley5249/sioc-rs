//! The lock around the core. `wake.rs` compiles this file against Loom.

use std::sync::PoisonError;

#[cfg(verus_only)]
use {crate::spec::driver::*, vstd::prelude::*};

use super::Core;
use super::sync::{Mutex, MutexGuard, Notify};

#[cfg_attr(verus_only, verus_verify)]
pub(crate) struct Shared {
    core: Mutex<Core>,
    /// Wakes the driver after a handle changed the core.
    pub wake: Notify,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").finish_non_exhaustive()
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Shared {
    #[cfg_attr(verus_only, verus_verify)]
    pub fn new(core: Core) -> Self {
        Self {
            core: Mutex::new(core),
            wake: Notify::new(),
        }
    }

    /// Runs `f` for a handle and wakes the driver.
    #[cfg_attr(verus_only, verus_verify(external_body))]
    #[cfg_attr(verus_only, verus_spec(requires
        forall|core: &mut Core| core.wf() ==> #[trigger] f.requires((core,)),
        forall|core: &mut Core, out: R| core.wf() && #[trigger] f.ensures((core,), out)
            ==> final(core).wf() && asked(*final(core), *core),
    ))]
    pub(crate) fn with<R>(&self, f: impl FnOnce(&mut Core) -> R) -> R {
        let result = f(&mut self.lock());
        self.wake.notify_one();
        result
    }

    #[cfg_attr(verus_only, verifier::external)]
    pub fn lock(&self) -> MutexGuard<'_, Core> {
        // A panic under the lock ends the driver, whose guard shuts the core
        // down. Handles must still reach it to see that.
        self.core.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
