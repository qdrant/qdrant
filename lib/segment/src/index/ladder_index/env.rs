//! What a search spends, and the environment switch of the ladder index prototype. Not part of any
//! public configuration.

#[cfg(any(test, feature = "testing"))]
use std::cell::Cell;
use std::sync::LazyLock;

use parking_lot::RwLock;

use super::limits::REQUEST_BYTES;

/// A ladder index is built where the segment config asks for HNSW, unless this is set to `0`
/// or `false`.
const ENABLED_ENV: &str = "QDRANT_LADDER_INDEX";

static ENABLED: LazyLock<bool> = LazyLock::new(|| {
    !std::env::var(ENABLED_ENV).is_ok_and(|value| value == "0" || value == "false")
});

#[cfg(any(test, feature = "testing"))]
thread_local! {
    /// Set while [`with_ladder_enabled`] or [`with_ladder_disabled`] runs on this thread.
    static FORCED: Cell<Option<bool>> = const { Cell::new(None) };
}

/// How wide a search goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LadderSearchKnobs {
    /// The width that `coverage` is meant for: a request for more leaves misses fewer points.
    pub probe_leaves: usize,
    /// Points estimated at the second stage, per requested result, see [`Self::second_count`].
    pub stage2_factor: usize,
    /// Points scored from their final codes, per requested result, see [`Self::final_count`].
    pub rescore_factor: usize,
    /// Leaves whose cells a search scores at first, per leaf of `probe_leaves`.
    pub cell_pool: usize,
    /// Thousandths of the records looked for that a search expects in the cells it reads: it reads
    /// the best ones until they add up to this. A point has several records, so more of the points
    /// are found. For up to 10 results: a search for more misses up to twice as many.
    pub coverage: usize,
}

/// A search for fewer results takes as many candidates as one for this many.
///
/// The first stage has one bit along a direction. The more points there are, the more of them look as
/// good to it as the nearest ones, and with a few candidates per result these are lost. At 40M points
/// of 512 dimensions 320 candidates and 40 final codes found 90.4 % of the 10 nearest points, 1,280
/// and 80 found 95.6 %. What is read of the records is the same.
const FEW_RESULTS: usize = 20;

impl LadderSearchKnobs {
    /// Points estimated at the second stage of a search for `top` results.
    pub(super) fn second_count(&self, top: usize) -> usize {
        candidates(self.stage2_factor, top)
    }

    /// Points scored from their final codes in a search for `top` results.
    pub(super) fn final_count(&self, top: usize) -> usize {
        candidates(self.rescore_factor, top)
    }
}

fn candidates(factor: usize, top: usize) -> usize {
    factor.saturating_mul(top.max(FEW_RESULTS)).max(top)
}

/// What a search with a filter may read. Byte budgets and not shares of the index, so they mean the same
/// for any index size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LadderFilterKnobs {
    /// Leaf records a search reads at most, unless the leaves to probe hold more. A filtered one stops
    /// when it covers what it looks for, and may spend several times as much.
    pub leaf_bytes: usize,
    /// Thousandths of the points looked for that a search expects in what it reads, when it picks
    /// the records of the points of a filter by their cells. For the default number of leaves to
    /// probe and up to 10 results: a request for more leaves misses fewer points, a request for
    /// more results up to twice as many.
    pub coverage: usize,
    /// The price of asking the payload index about a candidate by one condition, in bytes of the lists
    /// that would tell the same.
    pub check_bytes: usize,
}

static SEARCH_KNOBS: RwLock<LadderSearchKnobs> = RwLock::new(LadderSearchKnobs {
    probe_leaves: 32,
    stage2_factor: 64,
    rescore_factor: 4,
    cell_pool: 8,
    // At 990k points of 1,536 dimensions 950 found 94.0 % of the 10 nearest points, and with 990 for
    // a filter 17 of 50 searches found less than 95 %. With 970 and 994 it is 95.2 % and 8 of 50
    coverage: 970,
});

static FILTER_KNOBS: RwLock<LadderFilterKnobs> = RwLock::new(LadderFilterKnobs {
    leaf_bytes: 32 << 20,
    coverage: 994,
    // Two requests: where the values of the candidate are, and the values. Twice that, for the lists may
    // have to be read after all
    check_bytes: 2 * 2 * REQUEST_BYTES,
});

pub fn search_knobs() -> LadderSearchKnobs {
    *SEARCH_KNOBS.read()
}

pub fn filter_knobs() -> LadderFilterKnobs {
    *FILTER_KNOBS.read()
}

#[cfg(any(test, feature = "testing"))]
pub fn set_search_knobs_for_test(knobs: LadderSearchKnobs) {
    *SEARCH_KNOBS.write() = knobs;
}

#[cfg(any(test, feature = "testing"))]
pub fn set_filter_knobs_for_test(knobs: LadderFilterKnobs) {
    *FILTER_KNOBS.write() = knobs;
}

pub fn ladder_enabled() -> bool {
    #[cfg(any(test, feature = "testing"))]
    if let Some(forced) = FORCED.get() {
        return forced;
    }
    *ENABLED
}

/// Index builds started by `f` on this thread make ladder indexes, whatever the environment
/// says.
#[cfg(any(test, feature = "testing"))]
pub fn with_ladder_enabled<T>(f: impl FnOnce() -> T) -> T {
    with_ladder_forced(true, f)
}

/// Index builds started by `f` on this thread make the index the segment config asks for,
/// whatever the environment says.
#[cfg(any(test, feature = "testing"))]
pub fn with_ladder_disabled<T>(f: impl FnOnce() -> T) -> T {
    with_ladder_forced(false, f)
}

#[cfg(any(test, feature = "testing"))]
fn with_ladder_forced<T>(enabled: bool, f: impl FnOnce() -> T) -> T {
    let before = FORCED.replace(Some(enabled));
    let result = f();
    FORCED.set(before);
    result
}
