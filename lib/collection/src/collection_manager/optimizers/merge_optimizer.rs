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
/// ```
pub use shard::optimizers::merge_optimizer::MergeOptimizer;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::Arc;

    use itertools::Itertools;
    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use segment::segment_constructor::cache_after_build::CacheAfterBuild;
    use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
    use segment::types::{Distance, HnswConfig, HnswGlobalConfig};
    use shard::locked_segment::LockedSegment;
    use shard::operations::optimization::OptimizerThresholds;
    use shard::optimizers::config::{DenseVectorOptimizerConfig, SegmentOptimizerConfig};
    use shard::optimizers::segment_optimizer::{
        Optimizer, RESERVED_APPENDABLE_SEGMENT_THRESHOLD, SegmentOptimizer, plan_optimizations,
    };
    use shard::proxy_segment::UnsyncedProxySegment;
    use shard::segment_holder::locked::LockedSegmentHolder;
    use shard::segment_holder::{FlushMode, SegmentId};
    use tempfile::Builder;

    use super::*;
    use crate::collection_manager::fixtures::random_segment;
    use crate::collection_manager::holders::segment_holder::SegmentHolder;

    fn test_segment_config(dim: usize) -> SegmentOptimizerConfig {
        let temp_dir = Builder::new().prefix("segment_cfg_dir").tempdir().unwrap();
        let segment = build_simple_segment(temp_dir.path(), dim, Distance::Dot).unwrap();
        let mut dense_vectors = HashMap::new();
        for (vector_name, vector_data) in &segment.segment_config.vector_data {
            dense_vectors.insert(
                vector_name.clone(),
                DenseVectorOptimizerConfig {
                    size: vector_data.size,
                    distance: vector_data.distance,
                    memory: None,
                    on_disk: None,
                    hnsw_config: HnswConfig::default(),
                    quantization_config: None,
                    multivector_config: vector_data.multivector_config,
                    datatype: vector_data.datatype,
                },
            );
        }
        SegmentOptimizerConfig {
            payload_storage_type: segment.segment_config.payload_storage_type,
            id_tracker_memory: segment.segment_config.id_tracker_memory,
            dense_vectors,
            sparse_vectors: Default::default(),
            live_vector_names: None,
            payload_schema: None,
            cache_after_build: CacheAfterBuild::Drop,
            temp_segment_absorb_max_points: 0,
        }
    }

    fn get_merge_optimizer(
        segment_path: &Path,
        collection_temp_dir: &Path,
        dim: usize,
        optimizer_thresholds: Option<OptimizerThresholds>,
    ) -> MergeOptimizer {
        MergeOptimizer::new(
            5,
            optimizer_thresholds.unwrap_or(OptimizerThresholds {
                max_segment_size_kb: 1000,
                memmap_threshold_kb: 100,
                indexing_threshold_kb: 50,
                deferred_internal_id: None,
            }),
            segment_path.to_owned(),
            collection_temp_dir.to_owned(),
            test_segment_config(dim),
            HnswGlobalConfig::default(),
        )
    }

    #[test]
    fn test_max_merge_size() {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();

        let mut holder = SegmentHolder::default();
        let dim = 256;

        let _segments_to_merge = [
            holder.add_new(random_segment(dir.path(), 100, 40, dim)),
            holder.add_new(random_segment(dir.path(), 100, 50, dim)),
            holder.add_new(random_segment(dir.path(), 100, 60, dim)),
        ];

        let mut merge_optimizer = get_merge_optimizer(dir.path(), temp_dir.path(), dim, None);

        let locked_holder = LockedSegmentHolder::new(holder);

        merge_optimizer.set_default_segments_number_for_test(1);

        merge_optimizer
            .threshold_config_mut_for_test()
            .max_segment_size_kb = 100;

        let check_result_empty = merge_optimizer.plan_optimizations_for_test(&locked_holder);

        assert!(check_result_empty.is_empty());

        merge_optimizer
            .threshold_config_mut_for_test()
            .max_segment_size_kb = 200;

        let check_result = merge_optimizer.plan_optimizations_for_test(&locked_holder);
        let check_result = check_result.into_iter().exactly_one().unwrap();

        assert_eq!(check_result.len(), 3);
    }

    /// Plan merges for segments of the given sizes (KiB == vectors at dim 256),
    /// with a target of 1 segment.
    fn plan_sizes(sizes: &[usize], max_segment_size_kb: usize) -> Vec<Vec<usize>> {
        plan_sizes_with_target(sizes, max_segment_size_kb, 1)
    }

    /// Plan merges for segments of the given sizes (KiB == vectors at dim 256).
    fn plan_sizes_with_target(
        sizes: &[usize],
        max_segment_size_kb: usize,
        default_segments_number: usize,
    ) -> Vec<Vec<usize>> {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();
        let dim = 256;
        let mut holder = SegmentHolder::default();
        let mut id_to_size = HashMap::new();
        for &size in sizes {
            let id = holder.add_new(random_segment(dir.path(), 100, size as u64, dim));
            id_to_size.insert(id, size);
        }
        let mut merge_optimizer = get_merge_optimizer(dir.path(), temp_dir.path(), dim, None);
        merge_optimizer.set_default_segments_number_for_test(default_segments_number);
        merge_optimizer
            .threshold_config_mut_for_test()
            .max_segment_size_kb = max_segment_size_kb;
        let locked_holder = LockedSegmentHolder::new(holder);
        merge_optimizer
            .plan_optimizations_for_test(&locked_holder)
            .into_iter()
            .map(|batch| batch.iter().map(|id| id_to_size[id]).sorted().collect())
            .collect()
    }

    #[test]
    fn test_merge_does_not_pad_small_segments_with_a_large_one() {
        // Indexing threshold is 50 KiB: two fresh segments must not drag a
        // 900 KiB segment into the batch (it would be rewritten to absorb 9 KiB).
        assert_eq!(plan_sizes(&[2, 7, 900], 2000), Vec::<Vec<usize>>::new());
        // Small segments still merge among themselves (batch below the floor) ...
        assert_eq!(plan_sizes(&[2, 7, 30, 900], 2000), vec![vec![2, 7, 30]]);
        // ... and similar-size large segments still merge.
        assert_eq!(
            plan_sizes(&[300, 400, 450], 2000),
            vec![vec![300, 400, 450]]
        );
        // The share is checked on the whole batch, not per added segment:
        // [100, 250] alone is 71%, but in [100, 250, 300] no input is above 46%.
        assert_eq!(
            plan_sizes(&[100, 250, 300], 2000),
            vec![vec![100, 250, 300]]
        );
        // 800 is 73% of [100, 200, 800]; [100, 200] alone is held.
        assert_eq!(plan_sizes(&[100, 200, 800], 2000), Vec::<Vec<usize>>::new());
        // A small segment is absorbed when the batch stays balanced.
        assert_eq!(plan_sizes(&[2, 300, 310], 2000), vec![vec![2, 300, 310]]);
        assert_eq!(
            plan_sizes(&[2, 300, 300, 300, 300, 300, 300, 300], 2000),
            vec![vec![2, 300, 300, 300, 300, 300, 300]]
        );
        // A held pair is planned together with a later pair, past a skip.
        assert_eq!(
            plan_sizes(&[2, 7, 120, 990, 995], 2000),
            vec![vec![2, 7], vec![990, 995]]
        );
    }

    #[test]
    fn test_merge_does_not_pair_an_empty_segment_with_one_other() {
        // Merging an empty appendable segment with one other segment rewrites
        // that segment and creates a new empty appendable one, so the same
        // merge would be planned forever. It must not count as a batch, even
        // below the floor.
        assert_eq!(
            plan_sizes(&[0, 30, 990, 995], 2000),
            Vec::<Vec<usize>>::new()
        );
        // With two non-empty small segments it is a real merge.
        assert_eq!(
            plan_sizes(&[0, 10, 30, 990, 995], 2000),
            vec![vec![0, 10, 30], vec![990, 995]]
        );
    }

    #[test]
    fn test_final_merge_to_target_ignores_share() {
        // Target 2 (4 CPUs), 3 segments, nothing more arriving (e.g. after a
        // snapshot restore): 800 is 73% of the batch, but merging all three
        // brings the shard to its target, so it runs instead of leaving an
        // extra segment to search forever.
        assert_eq!(
            plan_sizes_with_target(&[100, 200, 800], 2000, 2),
            vec![vec![100, 200, 800]]
        );
        // Same with an empty appendable segment among the leftovers.
        assert_eq!(
            plan_sizes_with_target(&[0, 30, 900], 2000, 2),
            vec![vec![0, 30, 900]]
        );
        // A final merge must still absorb something: an empty segment and one
        // other would only be rewritten and recreated, again and again.
        assert_eq!(
            plan_sizes_with_target(&[0, 0, 900], 2000, 2),
            Vec::<Vec<usize>>::new()
        );
        // A final merge still respects the size cap.
        assert_eq!(
            plan_sizes_with_target(&[2, 7, 900, 1500], 2000, 2),
            Vec::<Vec<usize>>::new()
        );
        // Further from the target, a merge that does not reach it keeps the
        // share rule: [2, 7, 900] would only remove one of the extra segments.
        assert_eq!(
            plan_sizes_with_target(&[2, 7, 900, 1500, 1600], 2000, 2),
            Vec::<Vec<usize>>::new()
        );
        // A target of 1 can never be reached (a merge always leaves an
        // appendable segment), so the share rule always holds.
        assert_eq!(
            plan_sizes_with_target(&[100, 200, 800], 2000, 1),
            Vec::<Vec<usize>>::new()
        );
    }

    #[test]
    fn test_merge_optimizer() {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();

        let mut holder = SegmentHolder::default();
        let dim = 256;

        let segments_to_merge = [
            holder.add_new(random_segment(dir.path(), 100, 3, dim)),
            holder.add_new(random_segment(dir.path(), 100, 3, dim)),
            holder.add_new(random_segment(dir.path(), 100, 3, dim)),
            holder.add_new(random_segment(dir.path(), 100, 10, dim)),
        ];

        let other_segment_ids = [
            holder.add_new(random_segment(dir.path(), 100, 20, dim)),
            holder.add_new(random_segment(dir.path(), 100, 20, dim)),
            holder.add_new(random_segment(dir.path(), 100, 20, dim)),
        ];

        let merge_optimizer = get_merge_optimizer(dir.path(), temp_dir.path(), dim, None);

        let locked_holder = LockedSegmentHolder::new(holder);

        let suggested_to_merge = merge_optimizer.plan_optimizations_for_test(&locked_holder);
        let suggested_for_merge = suggested_to_merge.into_iter().exactly_one().unwrap();
        assert_eq!(suggested_for_merge.len(), 4);

        for segment_in in &suggested_for_merge {
            assert!(segments_to_merge.contains(segment_in));
        }

        let old_path = segments_to_merge
            .iter()
            .map(|sid| match locked_holder.read().get(*sid).unwrap() {
                LockedSegment::Original(x) => x.read().segment_path.clone(),
                LockedSegment::Proxy(_) => panic!("Not expected"),
            })
            .collect_vec();

        merge_optimizer.optimize_for_test(locked_holder.clone(), suggested_for_merge);

        let after_optimization_segments = locked_holder.read().iter().map(|(x, _)| x).collect_vec();

        // Check proper number of segments after optimization
        assert!(after_optimization_segments.len() <= 5);
        assert!(after_optimization_segments.len() > 3);

        // Check other segments are untouched
        for segment_id in &other_segment_ids {
            assert!(after_optimization_segments.contains(segment_id))
        }

        // Check new optimized segment have all vectors in it
        for segment_id in after_optimization_segments {
            if !other_segment_ids.contains(&segment_id) {
                let holder_guard = locked_holder.read();
                let new_segment = holder_guard.get(segment_id).unwrap();
                assert_eq!(new_segment.get().read().available_point_count(), 3 * 3 + 10);
            }
        }

        // The optimization defers destroying the merged source segments to a post-flush action;
        // their files are removed once a flush confirms the merged data is durable (see
        // `SegmentHolder::register_post_flush_action`). Flush to run the action before asserting.
        locked_holder
            .read()
            .flush_all(FlushMode::Sync, true)
            .expect("failed to flush segment holder");

        // Check if optimized segments removed from disk
        old_path.into_iter().for_each(|x| assert!(!x.exists()));
    }

    #[rustfmt::skip]
    const TEST_TABLE: &[(usize, usize, &str)] = &[
        ( 1,  5, ""),
        ( 1, 33, "10+11 =21 | 12+13 =25 | 14+15 =29"),

        (17, 50, "10+11+12+13 =46 | 14+15+16 =45"),
        (18, 50, "10+11+12+13 =46 | 14+15 =29"),
        (20, 50, "10+11+12 =33"),

        ( 1, 54, "10+11+12+13 =46 | 14+15+16 =45 | 17+18 =35 | 19+20 =39 | 21+22 =43 | 23+24 =47 | 25+26 =51"),
        ( 1, 55, "10+11+12+13 =46 | 14+15+16 =45 | 17+18+19 =54 | 20+21 =41 | 22+23 =45 | 24+25 =49 | 26+27 =53"),
        ( 1, 60, "10+11+12+13 =46 | 14+15+16 =45 | 17+18+19 =54 | 20+21 =41 | 22+23 =45 | 24+25 =49 | 26+27 =53 | 28+29 =57"),
        ( 1, 61, "10+11+12+13+14 =60 | 15+16+17 =48 | 18+19+20 =57 | 21+22 =43 | 23+24 =47 | 25+26 =51 | 27+28 =55 | 29+30 =59"),
        ( 1, 66, "10+11+12+13+14 =60 | 15+16+17 =48 | 18+19+20 =57 | 21+22 =43 | 23+24 =47 | 25+26 =51 | 27+28 =55 | 29+30 =59"),
        ( 1, 67, "10+11+12+13+14 =60 | 15+16+17+18 =66 | 19+20+21 =60 | 22+23 =45 | 24+25 =49 | 26+27 =53 | 28+29 =57"),
        ( 1, 70, "10+11+12+13+14 =60 | 15+16+17+18 =66 | 19+20+21 =60 | 22+23+24 =69 | 25+26 =51 | 27+28 =55 | 29+30 =59"),

        ( 5, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22+23+24 =129 | 25+26+27+28+29 =135"),
        ( 6, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22+23+24 =129 | 25+26+27+28 =106"),
        ( 7, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22+23+24 =129 | 25+26+27 =78"),
        ( 8, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22+23+24 =129 | 25+26 =51"),
        ( 9, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22+23+24 =129"),
        (10, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22+23 =105"),
        (11, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21+22 =82"),
        (12, 143, "10+11+12+13+14+15+16+17+18 =126 | 19+20+21 =60"),

        ( 2, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25+26+27+28+29+30 =189"),
        ( 3, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25+26+27+28+29+30 =189"),
        ( 4, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25+26+27+28+29 =159"),
        ( 5, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25+26+27+28 =130"),
        ( 6, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25+26+27 =102"),
        ( 7, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25+26 =75"),
        ( 8, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231 | 24+25 =49"),
        ( 9, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22+23 =231"),
        (10, 233, "10+11+12+13+14+15+16+17+18+19+20+21+22 =208"),
        (11, 233, "10+11+12+13+14+15+16+17+18+19+20+21 =186"),
        (12, 233, "10+11+12+13+14+15+16+17+18+19+20 =165"),
    ];

    #[test]
    fn test_merge_optimizer_test_table() {
        let mut rng = StdRng::seed_from_u64(42);
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();
        let dim = 256; // 1 KiB per vector

        let mut segment_sizes = (10..=30).collect_vec();
        segment_sizes.shuffle(&mut rng);
        let mut holder = SegmentHolder::default();
        let mut segment_id_to_size = HashMap::new();
        for &segment_size in &segment_sizes {
            let segment_id = holder.add_new(random_segment(dir.path(), 100, segment_size, dim));
            segment_id_to_size.insert(segment_id, segment_size);
        }
        let locked_holder = LockedSegmentHolder::new(holder);

        for &(default_segment_number, max_segment_size, expected) in TEST_TABLE {
            let mut merge_optimizer = get_merge_optimizer(dir.path(), temp_dir.path(), dim, None);
            merge_optimizer
                .threshold_config_mut_for_test()
                .max_segment_size_kb = max_segment_size; // 1 KiB == 1 vector
            merge_optimizer.set_default_segments_number_for_test(default_segment_number);
            let result = merge_optimizer
                .plan_optimizations_for_test(&locked_holder)
                .into_iter()
                .map(|batch| {
                    let it = batch.iter().map(|id| segment_id_to_size[id]);
                    format!("{} ={}", it.clone().join("+"), it.clone().sum::<u64>())
                })
                .join(" | ");
            assert_eq!(
                result, expected,
                "Failed on ({default_segment_number}, {max_segment_size})"
            );
        }
    }

    /// Plan with the merge optimizer over `1 + others` appendable segments, the first one smallest,
    /// with `proxied` of the others wrapped in proxies, as if under optimization.
    /// Returns the smallest segment ID and all planned segment IDs.
    fn plan_over_appendable_segments(others: usize, proxied: usize) -> (SegmentId, Vec<SegmentId>) {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();
        let dim = 256;

        let mut holder = SegmentHolder::default();
        let smallest = holder.add_new(random_segment(dir.path(), 100, 1, dim));
        let other_ids = (0..others)
            .map(|_| holder.add_new(random_segment(dir.path(), 100, 3, dim)))
            .collect_vec();
        for &segment_id in &other_ids[..proxied] {
            let wrapped = holder.get(segment_id).unwrap().clone();
            let proxy = UnsyncedProxySegment::new(wrapped).unwrap().finalize();
            holder.replace(segment_id, proxy).unwrap();
        }

        let mut merge_optimizer = get_merge_optimizer(dir.path(), temp_dir.path(), dim, None);
        merge_optimizer.set_default_segments_number_for_test(1);
        let optimizers: Vec<Arc<Optimizer>> = vec![Arc::new(merge_optimizer)];

        let planned = plan_optimizations(&holder, &optimizers)
            .into_iter()
            .flat_map(|(_, batch)| batch)
            .collect_vec();
        (smallest, planned)
    }

    #[test]
    fn test_reserve_appendable_segment() {
        // One past the threshold: the smallest appendable segment stays out of the plan
        let (smallest, planned) =
            plan_over_appendable_segments(RESERVED_APPENDABLE_SEGMENT_THRESHOLD, 0);
        assert_eq!(planned.len(), RESERVED_APPENDABLE_SEGMENT_THRESHOLD);
        assert!(!planned.contains(&smallest));
    }

    #[test]
    fn test_reserve_appendable_segment_counts_proxied() {
        // Segments under optimization count too, a cancellation puts them back
        let proxied = RESERVED_APPENDABLE_SEGMENT_THRESHOLD / 2;
        let (smallest, planned) =
            plan_over_appendable_segments(RESERVED_APPENDABLE_SEGMENT_THRESHOLD, proxied);
        assert_eq!(
            planned.len(),
            RESERVED_APPENDABLE_SEGMENT_THRESHOLD - proxied
        );
        assert!(!planned.contains(&smallest));
    }

    #[test]
    fn test_no_reserved_appendable_segment_at_threshold() {
        // At the threshold planning is unchanged, all segments are merged
        let (smallest, planned) =
            plan_over_appendable_segments(RESERVED_APPENDABLE_SEGMENT_THRESHOLD - 1, 0);
        assert_eq!(planned.len(), RESERVED_APPENDABLE_SEGMENT_THRESHOLD);
        assert!(planned.contains(&smallest));
    }
}
