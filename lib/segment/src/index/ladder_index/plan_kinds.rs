//! The plans that searches took, for benchmarks and tests.

use std::sync::atomic::{AtomicU64, Ordering};

/// The plans of a search, for [`filter_plan_counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPlanKind {
    Unfiltered,
    PointCodes,
    Records,
    Leaves,
    /// The payload index was asked about the best candidates.
    Asked,
    /// Some conditions of the filter gave a list of points, and the payload index was asked about the
    /// best of those.
    AskedOfListed,
    /// The same, but too few of them passed: the query looked again.
    AskedAgain,
}

const PLAN_KINDS: [FilterPlanKind; 7] = [
    FilterPlanKind::Unfiltered,
    FilterPlanKind::PointCodes,
    FilterPlanKind::Records,
    FilterPlanKind::Leaves,
    FilterPlanKind::Asked,
    FilterPlanKind::AskedOfListed,
    FilterPlanKind::AskedAgain,
];

static PLAN_COUNTS: [AtomicU64; PLAN_KINDS.len()] = [const { AtomicU64::new(0) }; PLAN_KINDS.len()];

/// Queries answered so far in this process, by plan. For benchmarks: tells which plan the
/// filters of a run took.
pub fn filter_plan_counts() -> [(FilterPlanKind, u64); PLAN_KINDS.len()] {
    PLAN_KINDS.map(|kind| (kind, PLAN_COUNTS[kind as usize].load(Ordering::Relaxed)))
}

/// Counts a query that was answered by a plan of `kind`.
pub(super) fn count_plan(kind: FilterPlanKind) {
    PLAN_COUNTS[kind as usize].fetch_add(1, Ordering::Relaxed);
}
