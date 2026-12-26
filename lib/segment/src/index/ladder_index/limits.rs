//! What a search may read, by the size of the index and of the result.

use common::types::PointOffsetType;

use super::cells::Budget;
use super::config::LadderConfig;
use super::coverage::coverage_for;
use super::env::{LadderFilterKnobs, LadderSearchKnobs};

/// The price of a request in bytes read: about what it is on S3 Express One Zone.
pub(super) const REQUEST_BYTES: usize = 50_000;

/// Own points of the probed leaves per result asked for, at least. Makes a large limit probe
/// more leaves than the probe count.
const LEAF_POINTS_PER_RESULT: usize = 16;

/// A search with a filter spends at most this many times what one without a filter does. It stops
/// when it covers what it looks for, long before that: at 10M points and 100 results a scattered 1 %
/// of the points take 2 times as much, and a filter that keeps out the points around the query 5
/// times. The more points there are, the more that is.
const FILTERED_COST: f64 = 8.0;

/// What a search may read.
pub(super) struct Limits {
    /// Points of the index, and of a leaf on average.
    pub(super) indexed: usize,
    pub(super) leaf_points_mean: usize,
    /// Leaves probed without a filter, and the most under one.
    pub(super) base_probe: usize,
    pub(super) most_leaves: usize,
    /// Bytes to read for a leaf, counting its request as so many too.
    pub(super) leaf_price: usize,
    /// Points whose stage codes fit the budget of the leaves, and points whose list does.
    pub(super) by_codes: usize,
    pub(super) by_list: usize,
    /// The budgets of a search that reads cells of the leaves, without a filter and with one.
    pub(super) cells: Budget,
    pub(super) filtered_cells: Budget,
    /// The budget of a search among listed points.
    pub(super) listed: Budget,
    /// Leaves of the index, and those whose cells a search scores at first per leaf to probe.
    leaf_count: usize,
    cell_pool: usize,
}

impl Limits {
    /// The limits of a search for `top` results that probes `probe_leaves` leaves.
    pub(super) fn new(
        config: &LadderConfig,
        knobs: &LadderSearchKnobs,
        filter_knobs: &LadderFilterKnobs,
        probe_leaves: usize,
        top: usize,
    ) -> Self {
        let probe_leaves = probe_leaves.max(1);
        let leaf_count = config.leaf_count;
        let indexed = config.indexed_vector_count.max(1);
        let leaf_points_mean = indexed.div_ceil(leaf_count.max(1)).max(1);
        let base_probe = probe_leaves.max(
            top.saturating_mul(LEAF_POINTS_PER_RESULT)
                .div_ceil(leaf_points_mean),
        );
        let record_bytes = config.record_bytes();
        let leaf_bytes = (config.record_count * record_bytes)
            .div_ceil(leaf_count.max(1))
            .max(1);
        // The most leaves a search reads, and the price of that
        let most_leaves = (filter_knobs.leaf_bytes / leaf_bytes).max(base_probe);
        let request = REQUEST_BYTES as f64 / record_bytes as f64;
        let most_cost = most_leaves as f64 * (leaf_bytes as f64 / record_bytes as f64 + request);
        // A request for twice the width is content to miss half as many of the records
        let width = probe_leaves as f64 / knobs.probe_leaves.max(1) as f64;
        let records_per_point = config.record_count as f64 / indexed as f64;
        let cells = |cost: f64| Budget {
            request,
            cost,
            wanted: top as f64 * records_per_point,
            coverage: coverage_for(knobs.coverage, width, top),
        };
        Self {
            indexed,
            leaf_points_mean,
            base_probe,
            most_leaves,
            leaf_price: leaf_bytes + REQUEST_BYTES,
            by_codes: filter_knobs.leaf_bytes / config.point_code_bytes().max(1),
            by_list: filter_knobs.leaf_bytes / size_of::<PointOffsetType>(),
            cells: cells(most_cost),
            filtered_cells: cells(FILTERED_COST * most_cost),
            listed: Budget {
                request,
                cost: FILTERED_COST * most_cost,
                wanted: top as f64,
                coverage: coverage_for(filter_knobs.coverage, width, top),
            },
            leaf_count,
            cell_pool: knobs.cell_pool,
        }
    }

    /// Leaves to probe under a filter that leaves `points`: as many more as it thins them out.
    pub(super) fn wanted_leaves(&self, points: usize) -> usize {
        self.base_probe
            .saturating_mul(self.indexed.div_ceil(points.max(1)))
    }

    /// Leaves whose cells a search that probes `probe` leaves scores at first. None in an index of a few
    /// leaves: it is read whole.
    pub(super) fn first_leaves(&self, probe: usize) -> usize {
        if self.base_probe < self.leaf_count {
            probe.saturating_mul(self.cell_pool)
        } else {
            0
        }
    }

    /// Whether to list the `points` of a filter: if their stage codes fit the budget of the leaves, or
    /// if the leaves the filter wants do not fit it and the list itself does. The search then needs to
    /// know which leaves hold points of the filter.
    pub(super) fn is_narrow(&self, points: usize) -> bool {
        points <= self.by_codes
            || (self.wanted_leaves(points) > self.most_leaves && points <= self.by_list)
    }
}
