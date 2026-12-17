//! Populating the page cache in steps that stop early.
//!
//! Populating is only a hint: it warms the page cache, and code that reads the data afterwards is
//! correct whether it ran, ran partly or not at all. So a populate may stop at any point. It is
//! called deep inside storages that don't take a stop flag, and a single populate of a storage
//! larger than the memory can take minutes. It stops when the operation running it is stopped,
//! see [`ambient::is_stopped`]: the stop flag comes from the ambient scope, which follows the
//! operation across threads.

use crate::ambient;

/// Size of the steps a populate checks the stop flag between.
pub const POPULATE_CHUNK_BYTES: usize = 64 * 1024 * 1024;

/// Call `populate` on consecutive ranges of at most [`POPULATE_CHUNK_BYTES`] covering `0..len`,
/// until all are done or [`ambient::is_stopped`]. Returns whether every range was populated.
pub fn populate_in_chunks(len: usize, mut populate: impl FnMut(usize, usize)) -> bool {
    let mut offset = 0;
    while offset < len {
        if ambient::is_stopped() {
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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::ambient::{AmbientContext, Handoff, ThreadPoolExt as _};
    use crate::reason::reason;

    fn stoppable(stop: &Arc<AtomicBool>) -> Handoff {
        Handoff::Unmeasured(Some(
            AmbientContext::root("test", None, None).with_stop(Arc::clone(stop)),
        ))
    }

    #[test]
    fn not_stopped_without_a_stop_flag() {
        ambient::test(|| assert!(!ambient::is_stopped()));
    }

    #[test]
    fn scope_carries_the_flag() {
        let stop = Arc::new(AtomicBool::new(false));
        stoppable(&stop).enter(|| {
            assert!(!ambient::is_stopped());
            stop.store(true, Ordering::Relaxed);
            assert!(ambient::is_stopped());
            // An unmeasured scope inside keeps the node, and so the flag
            ambient::unmeasured(reason("test"), || assert!(ambient::is_stopped()));
        });
        ambient::test(|| assert!(!ambient::is_stopped()));
    }

    #[test]
    fn flag_follows_a_handoff_to_rayon() {
        let stop = Arc::new(AtomicBool::new(true));
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        stoppable(&stop).enter(|| {
            pool.ambient_install(|handoff| {
                rayon::scope(|scope| {
                    scope.spawn(|_| handoff.enter(|| assert!(ambient::is_stopped())));
                });
            });
        });
    }

    #[test]
    fn thread_hop_without_a_handoff_loses_the_flag() {
        let stop = Arc::new(AtomicBool::new(true));
        stoppable(&stop).enter(|| {
            assert!(!populate_in_chunks(1, |_, _| ()));
            std::thread::scope(|scope| {
                scope.spawn(|| assert!(populate_in_chunks(1, |_, _| ())));
            });
        });
    }

    #[test]
    fn chunks_cover_the_whole_range() {
        let _scope = ambient::test_guard();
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
        let stop = Arc::new(AtomicBool::new(false));
        let mut populated = 0;
        let completed = stoppable(&stop).enter(|| {
            populate_in_chunks(10 * POPULATE_CHUNK_BYTES, |_, _| {
                populated += 1;
                if populated == 3 {
                    stop.store(true, Ordering::Relaxed);
                }
            })
        });
        assert!(!completed);
        assert_eq!(populated, 3);
    }
}
