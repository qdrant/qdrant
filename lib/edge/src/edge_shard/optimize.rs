#![allow(deprecated)]
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::budget::ResourceBudget;
use common::progress_tracker::new_progress_tracker;
use common::reason::Reason;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::types::{HnswGlobalConfig, PayloadFieldSchema, PayloadKeyType};
use shard::files::SEGMENTS_PATH;
use shard::optimizers::config::{
    DEFAULT_DELETED_THRESHOLD, DEFAULT_VACUUM_MIN_VECTOR_NUMBER, LiveVectorNamesProvider,
    TEMP_SEGMENTS_PATH,
};
use shard::optimizers::config_mismatch_optimizer::ConfigMismatchOptimizer;
use shard::optimizers::indexing_optimizer::IndexingOptimizer;
use shard::optimizers::merge_optimizer::MergeOptimizer;
use shard::optimizers::segment_optimizer::{
    Optimizer, max_num_indexing_threads, plan_optimizations,
};
use shard::optimizers::vacuum_optimizer::VacuumOptimizer;
use uuid::Uuid;

use crate::{EdgeScope, EdgeShard, Scoped};

impl EdgeShard {
    /// Run shard optimizers in-process and blocking until no more optimization plans are produced.
    ///
    /// This is synchronous and does not spawn background optimization workers.
    /// Each optimization gets the full number of indexing threads it asks for.
    ///
    /// To make it cancellable, call it in a scope: `shard.with(&scope).optimize()`.
    pub fn optimize(&self) -> OperationResult<bool> {
        self.with(&EdgeScope::new()).optimize()
    }

    /// Like [`optimize`](Self::optimize), but takes CPU/IO for each optimization from `budget`.
    ///
    /// Blocks until `budget` has a permit available, so a clone of one budget shared between
    /// concurrent calls (e.g. across shards) caps their combined resource usage.
    pub fn optimize_with_budget(&self, budget: ResourceBudget) -> OperationResult<bool> {
        self.with(&EdgeScope::new()).optimize_with_budget(budget)
    }

    /// The optimize loop; `payload_schema`, when set, gives every segment it builds exactly those
    /// payload indexes, see `SegmentOptimizerConfig::payload_schema`.
    pub(super) fn optimize_with(
        &self,
        budget: ResourceBudget,
        payload_schema: Option<HashMap<PayloadKeyType, PayloadFieldSchema>>,
        scope: &EdgeScope,
    ) -> OperationResult<bool> {
        let stopped: &AtomicBool = scope.is_stopped();
        // The scope carries `stopped`, so work that takes no stop flag, such as populating the
        // page cache, stops with it too, see `common::ambient::is_stopped`.
        let _scope = scope.handoff().into_scope();
        let _unmeasured = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        let optimizers = self.build_blocking_optimizers(payload_schema.clone());
        let mut optimized_any = false;

        let run = |optimizer: &Arc<Optimizer>, segment_ids| -> OperationResult<usize> {
            let desired_io = optimizer.num_indexing_threads();
            let permit = budget.acquire(0, desired_io, stopped).ok_or_else(|| {
                OperationError::cancelled(format!(
                    "{} optimizer cancelled while waiting for a resource permit",
                    optimizer.name(),
                ))
            })?;

            let (_, progress) = new_progress_tracker();
            optimizer.as_ref().optimize(
                self.segments.clone(),
                segment_ids,
                Uuid::new_v4(),
                permit,
                budget.clone(),
                stopped,
                progress,
                Box::new(|| ()),
            )
        };

        loop {
            let planned = {
                let segments = self.segments.read();
                plan_optimizations(&segments, &optimizers)
            };

            if planned.is_empty() {
                return Ok(optimized_any);
            }

            let mut optimized_in_iteration = false;

            for (optimizer, segment_ids) in planned {
                let points_optimized = match run(&optimizer, segment_ids) {
                    Ok(points_optimized) => points_optimized,
                    Err(err) => {
                        // A failed optimization can leave its CoW segment in the holder, and
                        // earlier ones of this iteration may have swapped segments
                        self.update_segment_manifest()?;
                        return Err(err);
                    }
                };

                if points_optimized > 0 {
                    optimized_in_iteration = true;
                    optimized_any = true;
                }
            }

            // Optimization swapped segments in/out; reflect the new set in the manifest.
            self.update_segment_manifest()?;

            // Avoid repeating the same plan forever if no optimizer made effective progress.
            if !optimized_in_iteration {
                return Ok(optimized_any);
            }
        }
    }

    fn build_blocking_optimizers(
        &self,
        payload_schema: Option<HashMap<PayloadKeyType, PayloadFieldSchema>>,
    ) -> Vec<Arc<Optimizer>> {
        let segments_path = self.path.join(SEGMENTS_PATH);
        let temp_segments_path = self.path.join(TEMP_SEGMENTS_PATH);

        let cfg = self.config();
        // Live read of the vector names so the merge can prune a vector deleted from the config
        // (whose data still lingers in older segment files) instead of cancelling forever, while
        // still cancelling on the CreateVectorName race. Safe here for the same reason as the
        // server wiring: `update` holds the segments read guard across both the segment
        // application and the config update, so any name a proxy-frozen source segment carries is
        // already visible in this read. The provider uses a synchronous `parking_lot` read, fine
        // on this blocking path.
        let live_vector_names = {
            let config = Arc::clone(&self.config);
            LiveVectorNamesProvider::new(move || config.read().vector_names())
        };
        let mut segment_optimizer_config = cfg
            .segment_optimizer_config()
            .with_live_vector_names(live_vector_names);
        segment_optimizer_config.payload_schema = payload_schema;
        let global_hnsw_config = cfg.hnsw_config();
        let optimizers_config = cfg.optimizers();
        let hnsw_global_config = HnswGlobalConfig::default();
        let num_indexing_threads = max_num_indexing_threads(&segment_optimizer_config);
        let threshold_config = cfg.optimizer_thresholds(num_indexing_threads);
        let default_segments_number = optimizers_config.get_number_segments();

        vec![
            Arc::new(MergeOptimizer::new(
                default_segments_number,
                threshold_config,
                segments_path.clone(),
                temp_segments_path.clone(),
                segment_optimizer_config.clone(),
                hnsw_global_config.clone(),
            )),
            Arc::new(IndexingOptimizer::new(
                default_segments_number,
                threshold_config,
                segments_path.clone(),
                temp_segments_path.clone(),
                segment_optimizer_config.clone(),
                hnsw_global_config.clone(),
            )),
            Arc::new(VacuumOptimizer::new(
                optimizers_config
                    .deleted_threshold
                    .unwrap_or(DEFAULT_DELETED_THRESHOLD),
                optimizers_config
                    .vacuum_min_vector_number
                    .unwrap_or(DEFAULT_VACUUM_MIN_VECTOR_NUMBER),
                threshold_config,
                segments_path.clone(),
                temp_segments_path.clone(),
                segment_optimizer_config.clone(),
                hnsw_global_config.clone(),
            )),
            Arc::new(ConfigMismatchOptimizer::new(
                threshold_config,
                segments_path,
                temp_segments_path,
                segment_optimizer_config,
                global_hnsw_config,
                hnsw_global_config,
            )),
        ]
    }
}

impl Scoped<'_, EdgeShard> {
    /// [`EdgeShard::optimize`] in this scope.
    ///
    /// When the scope is cancelled, returns [`OperationError::Cancelled`]. The optimization that
    /// was running is rolled back: its source segments stay in place and its partially built
    /// segment is removed. Optimizations that finished before it stay applied.
    pub fn optimize(&self) -> OperationResult<bool> {
        let num_indexing_threads =
            max_num_indexing_threads(&self.shard.config().segment_optimizer_config());
        self.optimize_with_budget(ResourceBudget::new(
            num_indexing_threads,
            num_indexing_threads,
        ))
    }

    /// [`EdgeShard::optimize_with_budget`] in this scope, see [`optimize`](Self::optimize).
    pub fn optimize_with_budget(&self, budget: ResourceBudget) -> OperationResult<bool> {
        self.shard.optimize_with(budget, None, self.scope)
    }
}

// Tests in this module exercise platform-agnostic optimizer logic but run
// 5-25x slower on Windows due to filesystem IO. They are marked
// `#[ignore]` on Windows; Linux and macOS jobs provide full coverage.
// To execute them locally on Windows, run
// `cargo nextest run -p edge --run-ignored all`.
#[cfg(test)]
mod tests {
    #![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use fs_err as fs;
    use segment::data_types::vectors::{VectorInternal, VectorStructInternal};
    use segment::json_path::JsonPath;
    use segment::types::{
        Distance, ExtendedPointId, PayloadFieldSchema, PayloadSchemaType, WithPayloadInterface,
        WithVector,
    };
    use shard::operations::CollectionUpdateOperations::{
        FieldIndexOperation, PointOperation, VectorNameOperation,
    };
    use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
    use shard::operations::point_ops::PointOperations::{DeletePoints, UpsertPoints};
    use shard::operations::point_ops::{PointStructPersisted, VectorStructPersisted};
    use shard::operations::vector_name_ops::DeleteVectorName;
    use shard::operations::{CreateIndex, FieldIndexOperations, VectorNameOperations};
    use shard::optimizers::config::{TEMP_SEGMENTS_PATH, default_segment_number};
    use shard::segment_manifest::SegmentsManifest;
    use uuid::Uuid;

    use crate::config::vectors::EdgeVectorParams;
    use crate::{
        CountRequest, EdgeConfig, EdgeOptimizersConfig, EdgeScope, EdgeShard, NamedQuery,
        OperationError, QueryEnum, RetrieveRequestBuilder, SearchRequest,
    };

    const VECTOR_NAME: &str = "edge-test-vector";

    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn exact_count_deduplicates_across_segments() {
        let dir = tempfile::Builder::new()
            .prefix("edge-exact-count-dedup")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        shard
            .update(PointOperation(UpsertPoints(PointsList(vec![point(1)]))))
            .unwrap();
        drop(shard);

        duplicate_single_segment(dir.path());

        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        assert_eq!(reopened.info().unwrap().segments_count, 2);

        let count = reopened.count(CountRequest::new()).unwrap();
        assert_eq!(
            count, 1,
            "exact count should deduplicate point ids across segments"
        );
    }

    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn does_not_force_merge_all_segments_into_one() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-do-not-force-one")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        shard
            .update(PointOperation(UpsertPoints(PointsList(vec![point(1)]))))
            .unwrap();
        drop(shard);

        duplicate_single_segment(dir.path());

        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        assert_eq!(reopened.info().unwrap().segments_count, 2);

        let optimized = reopened.optimize().unwrap();
        assert!(!optimized, "optimizer should not force-merge all segments");
        assert_eq!(reopened.info().unwrap().segments_count, 2);

        assert_points_retrievable_with_vectors(&reopened, &[1]);
    }

    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_optimizer_runs_in_blocking_mode_until_idle() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete 250/1000 = 25%, above DEFAULT_DELETED_THRESHOLD (20%)
        let deleted_ids = (1..=250).map(ExtendedPointId::NumId).collect::<Vec<_>>();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(optimized, "vacuum candidate should be optimized");

        let optimized_again = shard.optimize().unwrap();
        assert!(
            !optimized_again,
            "second run should be idle after blocking optimization"
        );

        // Verify surviving points are queryable with correct vectors
        assert_points_retrievable_with_vectors(&shard, &[251, 500, 999, 1000]);
    }

    /// A fresh shard with a single small segment and no deletions should not
    /// trigger any optimizer.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn no_op_on_single_segment_without_deletions() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-noop-single")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=100).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(!optimized, "single clean segment should not be optimized");
        assert_eq!(shard.info().unwrap().points_count, 100);
        assert_eq!(shard.info().unwrap().segments_count, 1);

        assert_points_retrievable_with_vectors(&shard, &[1, 50, 100]);
    }

    /// An empty shard (no data at all) should be a no-op.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn no_op_on_empty_shard() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-noop-empty")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(!optimized, "empty shard should not trigger optimization");
        assert_eq!(shard.info().unwrap().points_count, 0);
    }

    /// Creating more segments than `default_segment_number` should trigger
    /// the merge optimizer to reduce the segment count.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn merge_reduces_excess_segments() {
        let target_count = default_segment_number() + 6;

        let dir = tempfile::Builder::new()
            .prefix("edge-opt-merge-excess")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        shard
            .update(PointOperation(UpsertPoints(PointsList(vec![point(1)]))))
            .unwrap();
        drop(shard);

        multiply_segments(dir.path(), target_count);

        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        reopened.optimize().unwrap();
        let info = reopened.info().unwrap();
        assert!(
            info.segments_count <= default_segment_number() + 1,
            "segments should be reduced after merge: got {} segments, \
             expected at most {} (default_segment_number={}, +1 for appendable)",
            info.segments_count,
            default_segment_number() + 1,
            default_segment_number(),
        );

        // All duplicated segments contained the same point (id=1). After merge,
        // the exact count should deduplicate across remaining segments.
        let count = reopened.count(CountRequest::new()).unwrap();
        assert_eq!(count, 1, "merged shard should have exactly one point");

        assert_points_retrievable_with_vectors(&reopened, &[1]);
    }

    /// After a merge optimization, a second run should be a no-op.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn optimization_is_idempotent_after_merge() {
        let target_count = default_segment_number() + 6;

        let dir = tempfile::Builder::new()
            .prefix("edge-opt-merge-idempotent")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        shard
            .update(PointOperation(UpsertPoints(PointsList(vec![point(1)]))))
            .unwrap();
        drop(shard);

        multiply_segments(dir.path(), target_count);

        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        // First explicit optimization triggers merge.
        reopened.optimize().unwrap();
        let segments_after_first = reopened.info().unwrap().segments_count;

        // Second explicit optimization should be a no-op.
        let optimized = reopened.optimize().unwrap();
        assert!(
            !optimized,
            "second optimization run should be idle after merge"
        );
        assert_eq!(
            reopened.info().unwrap().segments_count,
            segments_after_first
        );

        assert_points_retrievable_with_vectors(&reopened, &[1]);
    }

    /// Deleting less than 20% of points (below the vacuum threshold)
    /// should NOT trigger the vacuum optimizer.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_below_threshold_is_noop() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum-below")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete 5% — below the 20% threshold (DEFAULT_DELETED_THRESHOLD)
        let deleted_ids = (1..=50).map(ExtendedPointId::NumId).collect::<Vec<_>>();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(
            !optimized,
            "5% deletion should not trigger vacuum (threshold is 20%)"
        );

        // Surviving points should still have correct vectors
        assert_points_retrievable_with_vectors(&shard, &[51, 500, 1000]);
    }

    /// Deleting below the minimum vector count (< 1000 total points)
    /// should NOT trigger the vacuum optimizer even with a high deletion ratio.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_below_min_vector_count_is_noop() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum-min-vecs")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        // Only 100 points total (below DEFAULT_VACUUM_MIN_VECTOR_NUMBER=1000)
        let points = (1..=100).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete 50% — above ratio threshold (20%), but total count is below minimum
        let deleted_ids = (1..=50).map(ExtendedPointId::NumId).collect::<Vec<_>>();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(
            !optimized,
            "high deletion ratio with only 100 total points should not trigger vacuum \
             (min_vectors_number=1000)"
        );

        assert_points_retrievable_with_vectors(&shard, &[51, 75, 100]);
    }

    /// After vacuum optimization, all non-deleted points should still be
    /// retrievable and deleted points should be gone.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_preserves_remaining_points() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum-data")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete points 1..=250 (25%, above DEFAULT_DELETED_THRESHOLD=20%)
        let deleted_ids = (1..=250).map(ExtendedPointId::NumId).collect::<Vec<_>>();
        shard
            .update(PointOperation(DeletePoints {
                ids: deleted_ids.clone(),
            }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(optimized, "25% deletion should trigger vacuum");

        // Verify point count
        let count = shard.count(CountRequest::new()).unwrap();
        assert_eq!(count, 750, "should have 750 remaining points after vacuum");

        // Verify deleted points are gone
        let deleted_results = shard
            .retrieve(
                RetrieveRequestBuilder::new(deleted_ids.clone())
                    .with_payload(WithPayloadInterface::Bool(false))
                    .with_vector(WithVector::Bool(false))
                    .build(),
            )
            .unwrap();
        assert!(
            deleted_results.is_empty(),
            "deleted points should not be retrievable"
        );

        // Verify surviving points are accessible with correct vectors
        assert_points_retrievable_with_vectors(&shard, &[251, 500, 750, 1000]);
    }

    /// Deleting all points from a segment should be handled gracefully.
    /// The vacuum optimizer plans the segment for rebuild, but because the
    /// resulting segment has 0 points, `optimize_all_segments_blocking`
    /// reports `false` (zero points processed). The shard should still be
    /// valid and accept new data afterward.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_after_all_points_deleted() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum-all-deleted")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete ALL points
        let deleted_ids = (1..=1000).map(ExtendedPointId::NumId).collect();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        // The vacuum optimizer rebuilds the segment, but since 0 points remain
        // in the result, `points_optimized == 0` and the function returns false.
        let _optimized = shard.optimize().unwrap();

        let count = shard.count(CountRequest::new()).unwrap();
        assert_eq!(count, 0, "all points should be gone after vacuum");

        // Shard should still be functional — can insert new points
        shard
            .update(PointOperation(UpsertPoints(PointsList(vec![point(9999)]))))
            .unwrap();
        let count = shard.count(CountRequest::new()).unwrap();
        assert_eq!(count, 1, "shard should accept new points after full vacuum");

        assert_points_retrievable_with_vectors(&shard, &[9999]);
    }

    /// Vacuum at exactly the threshold boundary (20% deleted, 1000 total).
    /// The threshold check is strictly greater-than, so exactly 20% should
    /// NOT trigger vacuum.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_at_exact_threshold_boundary_is_noop() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum-boundary")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete exactly 20% (200 out of 1000) — matches DEFAULT_DELETED_THRESHOLD
        let deleted_ids = (1..=200).map(ExtendedPointId::NumId).collect();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(
            !optimized,
            "exactly 20% deletion (not strictly greater) should not trigger vacuum"
        );

        assert_points_retrievable_with_vectors(&shard, &[201, 500, 1000]);
    }

    /// Just above the vacuum threshold should trigger optimization.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn vacuum_just_above_threshold_triggers() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-vacuum-above")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete 201 out of 1000 = 20.1% — just above DEFAULT_DELETED_THRESHOLD (20%)
        let deleted_ids = (1..=201).map(ExtendedPointId::NumId).collect();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(
            optimized,
            "20.1% deletion should trigger vacuum (threshold is >20%)"
        );

        // Points 202..=1000 should survive with correct vectors
        assert_points_retrievable_with_vectors(&shard, &[202, 500, 1000]);
    }

    /// When there are excess segments AND some have high deletion ratios,
    /// optimization should handle both (merge + vacuum).
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn merge_and_vacuum_cooperate() {
        let target_count = default_segment_number() + 6;

        let dir = tempfile::Builder::new()
            .prefix("edge-opt-merge-vacuum")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        // Insert 1000 points, then delete 250 (25% — above DEFAULT_DELETED_THRESHOLD=20%)
        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();
        let deleted_ids = (1..=250).map(ExtendedPointId::NumId).collect();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();
        drop(shard);

        // Create excess segments
        multiply_segments(dir.path(), target_count);

        // Explicit optimization (both merge and vacuum should run)
        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        reopened.optimize().unwrap();

        let info = reopened.info().unwrap();
        assert!(
            info.segments_count <= default_segment_number() + 1,
            "excess segments should be merged: got {}",
            info.segments_count,
        );

        // The duplicated segments each had 750 surviving points (same IDs).
        // After merge, the shard should be functional with correct data.
        let count = reopened.count(CountRequest::new()).unwrap();
        assert_eq!(
            count, 750,
            "merged shard should preserve surviving points without double-counting"
        );

        // Surviving points (251..=1000) should be queryable with correct vectors
        assert_points_retrievable_with_vectors(&reopened, &[251, 500, 1000]);

        // Second run should be idle
        let optimized = reopened.optimize().unwrap();
        assert!(!optimized, "second run should be idle after merge+vacuum");
    }

    /// Optimized shard should survive a reload and still serve correct data.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn data_survives_optimize_and_reload() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-reload")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();

        // Delete 250 points (25%, above DEFAULT_DELETED_THRESHOLD=20%), then optimize
        let deleted_ids = (1..=250).map(ExtendedPointId::NumId).collect();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();

        let optimized = shard.optimize().unwrap();
        assert!(optimized);
        drop(shard);

        // Reload the shard
        let reopened = EdgeShard::load(dir.path(), None).unwrap();

        let count = reopened.count(CountRequest::new()).unwrap();
        assert_eq!(count, 750, "point count should be preserved across reload");

        // Verify specific points survive reload with correct vectors
        assert_points_retrievable_with_vectors(&reopened, &[251, 500, 750, 1000]);
    }

    /// Cancelling a scoped optimize stops the graph build, leaves the shard as it was, and a later
    /// plain optimize still completes.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn cancelled_optimize_leaves_shard_intact() {
        cancel_optimize_during_graph_build();
    }

    /// Like [`cancelled_optimize_leaves_shard_intact`], with the segment manifest written: the
    /// CoW segment left by the cancelled optimization must be listed in it.
    #[cfg(feature = "serverless")]
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn cancelled_optimize_keeps_segment_manifest_in_sync() {
        crate::read_only::tests::init_serverless_feature_flags();
        assert!(common::flags::feature_flags().write_segment_manifest);
        cancel_optimize_during_graph_build();
    }

    fn cancel_optimize_during_graph_build() {
        const DIM: usize = 32;
        const NUM_POINTS: u64 = 20_000;

        let dir = tempfile::Builder::new()
            .prefix("edge-opt-cancel")
            .tempdir()
            .unwrap();
        let mut config = test_config();
        config.vectors.get_mut(VECTOR_NAME).unwrap().size = DIM;
        config.optimizers = Some(EdgeOptimizersConfig {
            indexing_threshold: Some(10),
            ..Default::default()
        });

        let shard = EdgeShard::new(dir.path(), config).unwrap();
        let vector = |id: u64| -> Vec<f32> {
            (0..DIM as u64)
                .map(|i| ((id * 31 + i * 17) % 97) as f32 / 97.0)
                .collect()
        };
        for ids in (1..=NUM_POINTS).collect::<Vec<_>>().chunks(1_000) {
            let points = ids
                .iter()
                .map(|&id| PointStructPersisted {
                    id: ExtendedPointId::NumId(id),
                    vector: VectorStructPersisted::from(VectorStructInternal::Named(
                        HashMap::from([(
                            VECTOR_NAME.to_string(),
                            VectorInternal::from(vector(id)),
                        )]),
                    )),
                    payload: None,
                })
                .collect();
            shard
                .update(PointOperation(UpsertPoints(PointsList(points))))
                .unwrap();
        }

        let temp_segments = dir.path().join(TEMP_SEGMENTS_PATH);
        let temp_segments_empty = || {
            fs::read_dir(&temp_segments)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(true)
        };
        // The HNSW build creates its index directory in the segment builder's temp directory
        let graph_build_started = || {
            fs::read_dir(&temp_segments).is_ok_and(|builders| {
                builders.filter_map(Result::ok).any(|builder| {
                    fs::read_dir(builder.path()).is_ok_and(|mut files| {
                        files.any(|file| {
                            file.is_ok_and(|file| {
                                file.file_name()
                                    .to_string_lossy()
                                    .starts_with("vector_index")
                            })
                        })
                    })
                })
            })
        };
        let segments_before = shard.segments.read().len();

        let stopped = Arc::new(AtomicBool::new(false));
        let (result, elapsed) = std::thread::scope(|s| {
            let handle = s.spawn(|| {
                let scope = EdgeScope::new().with_cancellation(stopped.clone());
                shard.with(&scope).optimize()
            });
            while !graph_build_started() && !handle.is_finished() {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(
                !handle.is_finished(),
                "optimize finished before the graph build"
            );
            stopped.store(true, Ordering::Relaxed);
            let cancelled_at = Instant::now();
            let result = handle.join().unwrap();
            (result, cancelled_at.elapsed())
        });
        assert!(
            matches!(result, Err(OperationError::Cancelled { .. })),
            "{result:?}"
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "took {elapsed:?} to stop"
        );
        assert_eq!(shard.segments.read().len(), segments_before); // the empty cow segment is removed
        if let Some(manifest) = &shard.segment_manifest {
            let manifest = manifest.read();
            let holder = shard.segments.read();
            for (uuid, _) in SegmentsManifest::from_segment_holder(&holder).iter() {
                assert!(
                    manifest.get(uuid).is_some(),
                    "segment {uuid} not in manifest"
                );
            }
        }
        drop(shard);

        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        assert!(temp_segments_empty(), "temp segments left behind");
        let query = QueryEnum::Nearest(NamedQuery::new(
            VectorInternal::from(vector(1)),
            VECTOR_NAME.to_string(),
        ));
        let found = reopened
            .search(SearchRequest::new(query, NUM_POINTS as usize))
            .unwrap();
        assert_eq!(found.len(), NUM_POINTS as usize);

        assert!(reopened.optimize().unwrap());
        assert_eq!(
            reopened.count(CountRequest::new()).unwrap(),
            NUM_POINTS as usize
        );
    }

    /// Regression test for the deleted-vector optimizer deadlock on edge.
    ///
    /// A vector name deleted from the config can still linger in older segment files: a
    /// `DeleteVectorName` landing while a segment is proxy-frozen mid-optimization updates the
    /// config and the proxy, but not the frozen source. This test recreates that persisted state
    /// directly (config lacks the vector, segments still carry its data) and checks `optimize()`
    /// prunes the stale data instead of cancelling every merge attempt (and, since edge propagates
    /// the cancellation, erroring out of `optimize()` forever).
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn optimize_prunes_vector_deleted_from_config() {
        let target_count = default_segment_number() + 6;

        let dir = tempfile::Builder::new()
            .prefix("edge-opt-prune-deleted-vector")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), two_vector_config()).unwrap();
        shard
            .update(PointOperation(UpsertPoints(PointsList(vec![
                two_vector_point(1),
            ]))))
            .unwrap();
        drop(shard);

        // Create excess segments so the merge optimizer has to rebuild them.
        multiply_segments(dir.path(), target_count);

        let reopened = EdgeShard::load(dir.path(), None).unwrap();

        // Emulate the raced deletion: remove the vector from the config only, leaving its data in
        // the on-disk segments, exactly what a mid-optimization `DeleteVectorName` leaves behind.
        reopened
            .config
            .write(|cfg| {
                cfg.vectors.remove(DROP_VECTOR_NAME);
            })
            .unwrap();

        let optimized = reopened
            .optimize()
            .expect("optimize must prune the deleted vector data, not cancel the merge");
        assert!(optimized, "excess segments should have been merged");

        let info = reopened.info().unwrap();
        assert!(
            info.segments_count <= default_segment_number() + 1,
            "segments should be reduced after merge: got {} segments",
            info.segments_count,
        );

        // No data loss on the surviving vector.
        let results = reopened
            .retrieve(
                RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(1)])
                    .with_payload(WithPayloadInterface::Bool(false))
                    .with_vector(WithVector::Bool(true))
                    .build(),
            )
            .unwrap();
        assert_eq!(results.len(), 1, "point should survive the merge");
        let vectors = match results[0]
            .vector
            .as_ref()
            .expect("vector should be present")
        {
            VectorStructInternal::Named(named) => named,
            other => panic!("expected Named vectors, got {other:?}"),
        };
        let keep = match vectors
            .get(KEEP_VECTOR_NAME)
            .expect("surviving vector should be present")
        {
            VectorInternal::Dense(v) => v,
            other => panic!("expected Dense vector, got {other:?}"),
        };
        assert_eq!(keep, &vec![1.0], "surviving vector value mismatch");
    }

    /// The optimizers must observe vector-name deletions that land after they were built: the
    /// live provider re-reads the config on every call rather than snapshotting it at build time.
    /// A snapshot would wrongly prune a vector created between the snapshot and the merge.
    #[test]
    fn optimizers_read_live_vector_names() {
        let dir = tempfile::Builder::new()
            .prefix("edge-opt-live-vector-names")
            .tempdir()
            .unwrap();

        let shard = EdgeShard::new(dir.path(), two_vector_config()).unwrap();
        let optimizers = shard.build_blocking_optimizers(None);

        for optimizer in &optimizers {
            let names = optimizer
                .segment_optimizer_config()
                .live_vector_names()
                .expect("live vector names must be wired into edge optimizers");
            assert!(
                names.contains(KEEP_VECTOR_NAME) && names.contains(DROP_VECTOR_NAME),
                "both vector names should be live before the delete: {names:?}",
            );
        }

        shard
            .update(VectorNameOperation(VectorNameOperations::DeleteVectorName(
                DeleteVectorName {
                    vector_name: DROP_VECTOR_NAME.to_string(),
                },
            )))
            .unwrap();

        for optimizer in &optimizers {
            let names = optimizer
                .segment_optimizer_config()
                .live_vector_names()
                .expect("live vector names must be wired into edge optimizers");
            assert!(names.contains(KEEP_VECTOR_NAME));
            assert!(
                !names.contains(DROP_VECTOR_NAME),
                "a deletion after optimizer build must be visible to the live provider",
            );
        }
    }

    /// Retrieve points by ID and verify each one is present with the correct
    /// vector value. Every test point was created with vector `[id as f32]`.
    /// A shard loaded with only immutable segments gets a fresh appendable one that carries the
    /// immutable segments' payload indexes, so writes stay indexed instead of falling back to
    /// full scans until the next merge.
    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn appendable_segment_created_on_load_inherits_payload_indexes() {
        let dir = tempfile::Builder::new()
            .prefix("edge-load-inherit-indexes")
            .tempdir()
            .unwrap();

        // Lowered indexing threshold makes the vacuum rebuild non-appendable.
        let config = EdgeConfig {
            optimizers: Some(EdgeOptimizersConfig {
                deleted_threshold: Some(0.2),
                vacuum_min_vector_number: Some(1),
                indexing_threshold: Some(1),
                ..EdgeOptimizersConfig::default()
            }),
            ..test_config()
        };
        let field: JsonPath = "k".parse().unwrap();
        let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Integer);

        let shard = EdgeShard::new(dir.path(), config).unwrap();
        shard
            .update(FieldIndexOperation(FieldIndexOperations::CreateIndex(
                CreateIndex {
                    field_name: field.clone(),
                    field_schema: Some(schema.clone()),
                },
            )))
            .unwrap();
        let points = (1..=1000).map(point).collect::<Vec<_>>();
        shard
            .update(PointOperation(UpsertPoints(PointsList(points))))
            .unwrap();
        let deleted_ids = (1..=300).map(ExtendedPointId::NumId).collect();
        shard
            .update(PointOperation(DeletePoints { ids: deleted_ids }))
            .unwrap();
        assert!(shard.optimize().unwrap(), "expected a vacuum to run");

        // Wipe the (empty) appendable CoW segment so the reload has to create one.
        let appendable_dirs = shard
            .segments
            .read()
            .iter()
            .filter(|(_, segment)| segment.get().read().is_appendable())
            .map(|(_, segment)| segment.get().read().data_path())
            .collect::<Vec<_>>();
        assert!(!appendable_dirs.is_empty());
        drop(shard);
        for segment_dir in appendable_dirs {
            fs::remove_dir_all(segment_dir).unwrap();
        }

        let reopened = EdgeShard::load(dir.path(), None).unwrap();
        assert_eq!(reopened.count(CountRequest::new()).unwrap(), 700);

        let segments = reopened.segments.read();
        let mut seen_appendable = false;
        for (_, segment) in segments.iter() {
            let segment = segment.get().read();
            if segment.is_appendable() {
                seen_appendable = true;
            }
            assert_eq!(
                segment.get_indexed_fields().get(&field),
                Some(&schema),
                "segment {} lost the payload index",
                segment.data_path().display(),
            );
        }
        assert!(seen_appendable, "load must create an appendable segment");
    }

    fn assert_points_retrievable_with_vectors(shard: &EdgeShard, ids: &[u64]) {
        let point_ids = ids
            .iter()
            .map(|id| ExtendedPointId::NumId(*id))
            .collect::<Vec<_>>();
        let results = shard
            .retrieve(
                RetrieveRequestBuilder::new(point_ids)
                    .with_payload(WithPayloadInterface::Bool(false))
                    .with_vector(WithVector::Bool(true))
                    .build(),
            )
            .unwrap();
        assert_eq!(
            results.len(),
            ids.len(),
            "expected {} retrievable points, got {}",
            ids.len(),
            results.len(),
        );
        for (result, &expected_id) in results.iter().zip(ids) {
            assert_eq!(result.id, ExtendedPointId::NumId(expected_id));
            let vectors = match result.vector.as_ref().expect("vector should be present") {
                VectorStructInternal::Named(named) => named,
                other => panic!("expected Named vectors, got {other:?}"),
            };
            let vec = match vectors.get(VECTOR_NAME).expect("vector name should exist") {
                VectorInternal::Dense(v) => v,
                other => panic!("expected Dense vector, got {other:?}"),
            };
            assert_eq!(
                vec,
                &vec![expected_id as f32],
                "vector value mismatch for point {expected_id}"
            );
        }
    }

    fn test_config() -> EdgeConfig {
        EdgeConfig {
            on_disk_payload: Some(false),
            payload_memory: None,
            id_tracker_memory: None,
            vectors: HashMap::from([(
                VECTOR_NAME.to_string(),
                EdgeVectorParams {
                    size: 1,
                    distance: Distance::Dot,
                    quantization_config: None,
                    multivector_config: None,
                    datatype: None,
                    on_disk: None,
                    memory: None,
                    hnsw_config: None,
                },
            )]),
            sparse_vectors: HashMap::new(),
            hnsw_config: None,
            quantization_config: None,
            optimizers: None,
            wal_options: None,
            wal_enabled: None,
            max_search_threads: None,
            search_pool_core: None,
        }
    }

    const KEEP_VECTOR_NAME: &str = "edge-keep-vector";
    const DROP_VECTOR_NAME: &str = "edge-drop-vector";

    /// Like [`test_config`], but with two dense vectors so one can be deleted.
    fn two_vector_config() -> EdgeConfig {
        let params = EdgeVectorParams {
            size: 1,
            distance: Distance::Dot,
            quantization_config: None,
            multivector_config: None,
            datatype: None,
            on_disk: None,
            memory: None,
            hnsw_config: None,
        };
        EdgeConfig {
            vectors: HashMap::from([
                (KEEP_VECTOR_NAME.to_string(), params.clone()),
                (DROP_VECTOR_NAME.to_string(), params),
            ]),
            ..test_config()
        }
    }

    /// A point populating both vectors of [`two_vector_config`]: keep = `[id]`, drop = `[-id]`.
    fn two_vector_point(id: u64) -> PointStructPersisted {
        PointStructPersisted {
            id: ExtendedPointId::NumId(id),
            vector: VectorStructPersisted::from(VectorStructInternal::Named(HashMap::from([
                (
                    KEEP_VECTOR_NAME.to_string(),
                    VectorInternal::from(vec![id as f32]),
                ),
                (
                    DROP_VECTOR_NAME.to_string(),
                    VectorInternal::from(vec![-(id as f32)]),
                ),
            ]))),
            payload: None,
        }
    }

    fn point(id: u64) -> PointStructPersisted {
        PointStructPersisted {
            id: ExtendedPointId::NumId(id),
            vector: VectorStructPersisted::from(VectorStructInternal::Named(HashMap::from([(
                VECTOR_NAME.to_string(),
                VectorInternal::from(vec![id as f32]),
            )]))),
            payload: None,
        }
    }

    /// Copy the first segment on disk to reach `target_count` total segments.
    fn multiply_segments(shard_dir: &Path, target_count: usize) {
        let segments_path = shard_dir.join("segments");
        let segment_dirs = fs::read_dir(&segments_path)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect::<Vec<_>>();
        assert!(!segment_dirs.is_empty(), "need at least one source segment");

        let source = &segment_dirs[0];
        let current_count = segment_dirs.len();
        for _ in current_count..target_count {
            let target = segments_path.join(Uuid::new_v4().to_string());
            copy_dir_recursive(source, &target);
        }
    }

    fn duplicate_single_segment(shard_dir: &Path) {
        let segments_path = shard_dir.join("segments");
        let segment_dirs = fs::read_dir(&segments_path)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect::<Vec<_>>();
        assert_eq!(segment_dirs.len(), 1, "expected exactly one source segment");

        let source = &segment_dirs[0];
        let target = segments_path.join(Uuid::new_v4().to_string());
        copy_dir_recursive(source, &target);
    }

    fn copy_dir_recursive(from: &Path, to: &Path) {
        fs::create_dir_all(to).unwrap();
        for entry in fs::read_dir(from).unwrap().filter_map(Result::ok) {
            let from_path = entry.path();
            let to_path = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_dir_recursive(&from_path, &to_path);
            } else {
                fs::copy(&from_path, &to_path).unwrap();
            }
        }
    }
}
