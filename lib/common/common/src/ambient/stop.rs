//! Stop flag of the operation running in the current scope.

use std::sync::atomic::Ordering;

use super::slot;

/// Whether the operation running in the current scope was asked to stop, see
/// [`super::AmbientContext::with_stop`].
///
/// For work that may stop early without passing a stop flag down to it, such as populating the
/// page cache. The flag follows the operation wherever its scope is handed off to, see
/// [`super::Handoff`]. A scope without a stop flag, or no scope at all, is never stopped.
///
/// Unlike the rest of [`super`], this doesn't panic outside of any scope in debug builds: the
/// work it is meant for is a hint, which today also runs outside of any scope, e.g. in tests. So a
/// thread hop that forgets the handoff silently loses the flag: the work then just doesn't stop
/// early. Use the checked slot access instead once every caller has a scope.
pub fn is_stopped() -> bool {
    slot::with_context_unchecked(|ctx| {
        ctx.and_then(|ctx| ctx.stop())
            .is_some_and(|stop| stop.load(Ordering::Relaxed))
    })
}
