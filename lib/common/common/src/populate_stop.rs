//! A stop flag for populating the page cache, scoped to the current thread.
//!
//! Populating is only a hint: it warms the page cache, and code that reads the data afterwards is
//! correct whether it ran, ran partly or not at all. So a populate may stop at any point. It is
//! called deep inside storages that don't take a stop flag, and a single populate of a storage
//! larger than the memory can take minutes. [`with_stop_flag`] lets a caller that can be cancelled,
//! such as an optimization, make every populate it runs on this thread stop early.

use std::cell::Cell;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

/// Size of the steps a populate checks the stop flag between.
pub const POPULATE_CHUNK_BYTES: usize = 64 * 1024 * 1024;

thread_local! {
    static STOP_FLAG: Cell<*const AtomicBool> = const { Cell::new(ptr::null()) };
}

/// Run `f` with `stopped` as the stop flag of the populates it runs on this thread.
///
/// Nests: the previous flag is restored when `f` returns or panics.
pub fn with_stop_flag<R>(stopped: &AtomicBool, f: impl FnOnce() -> R) -> R {
    struct Restore(*const AtomicBool);

    impl Drop for Restore {
        fn drop(&mut self) {
            STOP_FLAG.with(|flag| flag.set(self.0));
        }
    }

    let _restore = Restore(STOP_FLAG.with(|flag| flag.replace(stopped)));
    f()
}

/// Whether the populates running on this thread should stop.
pub fn is_stopped() -> bool {
    STOP_FLAG.with(|flag| {
        let stopped = flag.get();
        // SAFETY: a non-null pointer was set by `with_stop_flag` from a reference that outlives the
        // call of `f`, and is reset before `with_stop_flag` returns, also when `f` panics. It is
        // never shared with another thread.
        !stopped.is_null() && unsafe { &*stopped }.load(Ordering::Relaxed)
    })
}

/// Call `populate` on consecutive ranges of at most [`POPULATE_CHUNK_BYTES`] covering `0..len`,
/// until all are done or [`is_stopped`]. Returns whether every range was populated.
pub fn populate_in_chunks(len: usize, mut populate: impl FnMut(usize, usize)) -> bool {
    let mut offset = 0;
    while offset < len {
        if is_stopped() {
            return false;
        }
        let chunk = POPULATE_CHUNK_BYTES.min(len - offset);
        populate(offset, chunk);
        offset += chunk;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn not_stopped_outside_of_a_scope() {
        assert!(!is_stopped());
    }

    #[test]
    fn scope_sets_and_restores_the_flag() {
        let outer = AtomicBool::new(true);
        let inner = AtomicBool::new(false);
        with_stop_flag(&outer, || {
            assert!(is_stopped());
            with_stop_flag(&inner, || assert!(!is_stopped()));
            assert!(is_stopped());
        });
        assert!(!is_stopped());
    }

    #[test]
    fn flag_is_restored_after_a_panic() {
        let stopped = AtomicBool::new(true);
        let result = std::panic::catch_unwind(|| with_stop_flag(&stopped, || panic!("boom")));
        assert!(result.is_err());
        assert!(!is_stopped());
    }

    #[test]
    fn flag_is_per_thread() {
        let stopped = AtomicBool::new(true);
        with_stop_flag(&stopped, || {
            std::thread::scope(|scope| {
                scope.spawn(|| assert!(!is_stopped()));
            });
        });
    }

    #[test]
    fn chunks_cover_the_whole_range() {
        let len = 2 * POPULATE_CHUNK_BYTES + 5;
        let mut ranges = Vec::new();
        assert!(populate_in_chunks(len, |offset, chunk| ranges.push((offset, chunk))));
        assert_eq!(
            ranges,
            vec![
                (0, POPULATE_CHUNK_BYTES),
                (POPULATE_CHUNK_BYTES, POPULATE_CHUNK_BYTES),
                (2 * POPULATE_CHUNK_BYTES, 5),
            ],
        );
        assert!(populate_in_chunks(0, |_, _| panic!("nothing to populate")));
    }

    #[test]
    fn chunks_stop_when_the_flag_is_set() {
        let stopped = AtomicBool::new(false);
        let mut populated = 0;
        let completed = with_stop_flag(&stopped, || {
            populate_in_chunks(10 * POPULATE_CHUNK_BYTES, |_, _| {
                populated += 1;
                if populated == 3 {
                    stopped.store(true, Ordering::Relaxed);
                }
            })
        });
        assert!(!completed);
        assert_eq!(populated, 3);
    }
}
