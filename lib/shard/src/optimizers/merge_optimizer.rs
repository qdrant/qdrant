use std::path::{Path, PathBuf};
use std::sync::Arc;

use itertools::Itertools;
use parking_lot::Mutex;
use segment::common::operation_time_statistics::OperationDurationsAggregator;
use segment::entry::ReadSegmentEntry as _;
use segment::types::HnswGlobalConfig;

use super::config::SegmentOptimizerConfig;
use super::segment_optimizer::{OptimizationPlanner, SegmentOptimizer};
use crate::operations::optimization::OptimizerThresholds;
use crate::segment_holder::SegmentId;

const BYTES_IN_KB: usize = 1024;

/// No input of a merge may be more than this percentage of the merged segment
/// (batches up to one indexing threshold are exempt). Without it, segments are
/// taken smallest first and a batch of two fresh segments gets padded with a
/// near-full one, which then is rewritten in full to absorb a few thousand
/// points.
const MAX_MERGE_INPUT_SHARE_PERCENT: usize = 70;

/// Optimizer that tries to reduce number of segments until it fits configured
/// value.
///
/// ```text
/// Suppose we have a set of mergeable segments, sorted by size.
/// `A` is smallest, `M` is largest.
///
///     A B C D E F G H I J K L M
///
/// MergeOptimizer greedily arranges them in batches up to the size threshold.
///
///     [A B C D] [E F G] [H I J] K L M
///     └───X───┘ └──Y──┘ └──Z──┘
///
/// After merging these batches, our segments would look like this:
///
///     ∅ X Y Z K L M
///
/// `∅` is the newly created appendable segment that Qdrant could potentially
/// create because MergeOptimizer merged the last appendable segment.
///
/// To guarantee that the number of segments will be reduced after the merge,
/// either merge a batch of at least 3 segments, or merge at least two batches.
///
/// - bad:   [A B]        →  ∅ X    (segment count is the same)
/// - good:  [A B C]      →  ∅ X    (one segment less)
/// - good:  [A B] [C D]  →  ∅ X Y  (one segment less)
///
/// No input may be more than `MAX_MERGE_INPUT_SHARE_PERCENT` of the batch
/// (unless the batch is at most one indexing threshold). The batch is the
/// longest prefix, under the size cap, that passes:
///
/// - bad:   [2 7 971]      →  971 is rewritten to absorb 9
/// - good:  [2 7] held until more small segments arrive, or [300 400 450]
/// - good:  [100 250 300]  →  [100 250] alone fails (71%), all three pass (46%)
///
/// Exception: a batch that brings the shard to its target segment count on its
/// own only needs to absorb something (still under the size cap). With target 2:
///
/// - good:  [100 200 800]  →  ∅ X  (800 is 73%, but no extra segment is left)
/// ```
pub struct MergeOptimizer {
    default_segments_number: usize,
    thresholds_config: OptimizerThresholds,
    segments_path: PathBuf,
    temp_path: PathBuf,
    segment_optimizer_config: SegmentOptimizerConfig,
    hnsw_global_config: HnswGlobalConfig,
    telemetry_durations_aggregator: Arc<Mutex<OperationDurationsAggregator>>,
}

impl MergeOptimizer {
    pub fn new(
        default_segments_number: usize,
        thresholds_config: OptimizerThresholds,
        segments_path: PathBuf,
        temp_path: PathBuf,
        segment_config: SegmentOptimizerConfig,
        hnsw_global_config: HnswGlobalConfig,
    ) -> Self {
        Self {
            default_segments_number,
            thresholds_config,
            segments_path,
            temp_path,
            segment_optimizer_config: segment_config,
            hnsw_global_config,
            telemetry_durations_aggregator: OperationDurationsAggregator::new(),
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn threshold_config_mut_for_test(&mut self) -> &mut OptimizerThresholds {
        &mut self.thresholds_config
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn set_default_segments_number_for_test(&mut self, value: usize) {
        self.default_segments_number = value;
    }
}

impl SegmentOptimizer for MergeOptimizer {
    fn name(&self) -> &'static str {
        "merge"
    }

    fn segments_path(&self) -> &Path {
        self.segments_path.as_path()
    }

    fn temp_path(&self) -> &Path {
        self.temp_path.as_path()
    }

    fn segment_optimizer_config(&self) -> &SegmentOptimizerConfig {
        &self.segment_optimizer_config
    }

    fn hnsw_global_config(&self) -> &HnswGlobalConfig {
        &self.hnsw_global_config
    }

    fn threshold_config(&self) -> &OptimizerThresholds {
        &self.thresholds_config
    }

    fn plan_optimizations(&self, planner: &mut OptimizationPlanner) {
        let mut candidates = planner
            .remaining()
            .iter()
            .map(|(&segment_id, segment)| {
                let size = segment
                    .read()
                    .max_available_vectors_size_in_bytes()
                    .unwrap_or_default();
                (segment_id, size)
            })
            .collect_vec();

        candidates.sort_by_key(|(_segment_id, size)| *size);
        let threshold = self
            .thresholds_config
            .max_segment_size_kb
            .saturating_mul(BYTES_IN_KB);

        // A batch up to this size is exempt from the share check, so fresh (about
        // indexing-threshold sized) segments still merge freely.
        let share_floor = self
            .thresholds_config
            .indexing_threshold_kb
            .min(self.thresholds_config.max_segment_size_kb)
            .saturating_mul(BYTES_IN_KB);

        // A batch of this many segments brings the shard to its target segment
        // count on its own: it becomes one segment, plus possibly a new empty
        // appendable one. Such a final merge is exempt from the share check,
        // otherwise an idle shard (e.g. after a snapshot restore) stays above
        // the target forever, with a large segment and small leftovers that
        // never get enough peers for a balanced merge. A smaller batch only
        // reduces the count by one, so padding it with a large segment is not
        // worth the rewrite. With a target of 1 no batch qualifies (the merge
        // always leaves an appendable segment), so the share rule always holds.
        let final_merge_len = (planner.expected_segments_number() + 2)
            .saturating_sub(self.default_segments_number)
            .max(3);

        let mut first_batch = None;
        let mut found_batch = false;
        let mut taken_candidates = 0;
        let mut last_candidate =
            (planner.expected_segments_number() + 2).saturating_sub(self.default_segments_number);
        while taken_candidates < last_candidate.min(candidates.len()) {
            let window = &candidates[taken_candidates..last_candidate.min(candidates.len())];
            let batch_len =
                longest_balanced_prefix(window, threshold, share_floor, final_merge_len);
            let batch = window[..batch_len]
                .iter()
                .map(|&(segment_id, _size)| segment_id)
                .collect_vec();

            if batch.len() < 2 {
                // Skip the head instead of ending planning: a lone small
                // segment (often the appendable one) must not block larger
                // similar-size segments from merging.
                taken_candidates += 1;
                last_candidate += 1;
                continue;
            }
            let is_first_batch = !found_batch;
            found_batch = true;
            taken_candidates += batch.len();
            last_candidate += 1;
            if is_first_batch && batch.len() < 3 {
                // First batch has length 2. To guarantee that the number of
                // segments will be reduced, we need another batch.
                // So, hold the first batch until we find the second one.
                first_batch = Some(batch);
                continue;
            }
            if let Some(first_batch) = first_batch.take() {
                planner.plan(first_batch);
            }
            planner.plan(batch);
        }
    }

    fn get_telemetry_counter(&self) -> &Mutex<OperationDurationsAggregator> {
        &self.telemetry_durations_aggregator
    }
}

/// Length of the longest prefix of `candidates` (sorted by size, smallest
/// first) that stays under the size cap and makes a balanced merge, or 0.
/// A prefix of at least `final_merge_len` segments only needs to absorb
/// something, it reaches the target segment count on its own.
///
/// Size-tiered merging: don't rewrite a large segment just to absorb a few
/// small ones. Each merge then grows its largest input by a meaningful
/// fraction, which bounds how often a point is rewritten while a segment grows
/// to the size cap. The check is on the whole prefix, not per candidate: in
/// `[100 250 300]` the prefix `[100 250]` fails, but all three pass.
fn longest_balanced_prefix(
    candidates: &[(SegmentId, usize)],
    size_cap: usize,
    share_floor: usize,
    final_merge_len: usize,
) -> usize {
    let mut total = 0usize;
    let mut longest = 0;
    for (index, &(_segment_id, size)) in candidates.iter().enumerate() {
        total = total.saturating_add(size);
        if total >= size_cap {
            break;
        }
        let len = index + 1;
        // Candidates are sorted, so the last one is the largest input.
        let accepted = if len >= final_merge_len {
            absorbs_something(size, total)
        } else {
            is_balanced_merge(size, total, share_floor)
        };
        if len >= 2 && accepted {
            longest = len;
        }
    }
    longest
}

/// At least two non-empty inputs. Otherwise the merge only rewrites one
/// segment: merging an empty appendable segment creates a new empty one, so
/// the same merge would be planned again and again.
fn absorbs_something(largest: usize, total: usize) -> bool {
    largest < total
}

fn is_balanced_merge(largest: usize, total: usize, share_floor: usize) -> bool {
    let absorbs_something = absorbs_something(largest, total);
    let small_batch = total <= share_floor;
    let largest_within_share =
        largest.saturating_mul(100) <= MAX_MERGE_INPUT_SHARE_PERCENT.saturating_mul(total);
    absorbs_something && (small_batch || largest_within_share)
}
