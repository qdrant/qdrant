use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::budget::{ResourceBudget, ResourcePermit};
use common::flags::feature_flags;
use common::progress_tracker::ProgressTracker;
#[cfg(any(test, feature = "testing"))]
use itertools::Itertools;
use parking_lot::{Mutex, RwLock};
use segment::common::operation_error::{OperationError, OperationResult};
use segment::common::operation_time_statistics::OperationDurationsAggregator;
use segment::entry::ReadSegmentEntry;
use segment::index::hnsw_index::get_num_indexing_threads;
use segment::index::sparse_index::sparse_index_config::SparseIndexType;
use segment::segment::Segment;
use segment::segment_constructor::build_segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::types::{
    HnswGlobalConfig, Memory, PayloadFieldSchema, PayloadKeyType, VectorNameBuf, VectorStorageType,
};
use uuid::Uuid;

use super::config::SegmentOptimizerConfig;
use crate::locked_segment::LockedSegment;
use crate::operations::optimization::OptimizerThresholds;
use crate::optimize::{OptimizationPaths, OptimizationStrategy, execute_optimization};
use crate::segment_holder::locked::LockedSegmentHolder;
use crate::segment_holder::{SegmentHolder, SegmentId, TmpSegmentAbsorbLimits};
use crate::segment_manifest::NewSegmentToken;

const BYTES_IN_KB: usize = 1024;

/// Above this many appendable segments, planning keeps one of them out of every optimization.
///
/// An optimization that takes every appendable segment creates an extra one to receive writes
/// while it runs. When the optimization is cancelled (e.g. by an optimizer config update), that
/// extra segment is kept, the next plan takes it in again and creates another one. Repeated
/// cancellations under writes grow the segment count by one each. Reserving a write target breaks
/// that loop, but only kicks in once the shard is already past normal operation.
pub const RESERVED_APPENDABLE_SEGMENT_THRESHOLD: usize = 16;

/// Resolves per-vector HNSW max_indexing_threads (0 = auto) and returns the actual thread count.
pub fn max_num_indexing_threads(segment_optimizer_config: &SegmentOptimizerConfig) -> usize {
    let segment_resolution = segment_optimizer_config
        .dense_vectors
        .values()
        .map(|cfg| get_num_indexing_threads(cfg.hnsw_config.max_indexing_threads))
        .max();
    if let Some(segment_resolution) = segment_resolution {
        segment_resolution
    } else {
        // If no vector is configured, default to auto.
        get_num_indexing_threads(0)
    }
}

pub type Optimizer = dyn SegmentOptimizer + Sync + Send;

struct ShardOptimizationStrategy<'a, O: SegmentOptimizer + ?Sized> {
    optimizer: &'a O,
}

impl<O: SegmentOptimizer + ?Sized> OptimizationStrategy for ShardOptimizationStrategy<'_, O> {
    fn create_segment_builder(
        &self,
        input_segments: &[LockedSegment],
    ) -> OperationResult<SegmentBuilder> {
        self.optimizer.optimized_segment_builder(input_segments)
    }

    fn create_temp_segment(&self) -> OperationResult<(LockedSegment, NewSegmentToken)> {
        self.optimizer.temp_segment(false)
    }

    fn live_vector_names(&self) -> Option<HashSet<VectorNameBuf>> {
        self.optimizer
            .segment_optimizer_config()
            .live_vector_names()
    }

    fn payload_schema(&self) -> Option<HashMap<PayloadKeyType, PayloadFieldSchema>> {
        self.optimizer
            .segment_optimizer_config()
            .payload_schema
            .clone()
    }
}

/// SegmentOptimizer - trait implementing common functionality of the optimizers
///
/// It provides functions which allow to re-build specified segments into a new, better one.
/// Process allows read and write (with some tricks) access to the optimized segments.
///
/// Process of the optimization is same for all optimizers.
/// The selection of the candidates for optimization and the configuration
/// of resulting segment are up to concrete implementations.
pub trait SegmentOptimizer: Sync {
    /// Get name describing this optimizer
    fn name(&self) -> &'static str;

    /// Get the path of the segments directory
    fn segments_path(&self) -> &Path;

    /// Get temp path, where optimized segments could be temporary stored
    fn temp_path(&self) -> &Path;

    /// Get configuration for desired segment after optimization.
    fn segment_optimizer_config(&self) -> &SegmentOptimizerConfig;

    /// Estimates how many indexing threads should be used for the optimization
    /// based on the configuration and available CPU cores.
    fn num_indexing_threads(&self) -> usize {
        max_num_indexing_threads(self.segment_optimizer_config())
    }

    /// Get HNSW global config
    fn hnsw_global_config(&self) -> &HnswGlobalConfig;

    /// Get thresholds configuration for the current optimizer
    fn threshold_config(&self) -> &OptimizerThresholds;

    /// Find segments that require optimization and write them into `planner`.
    fn plan_optimizations(&self, planner: &mut OptimizationPlanner);

    /// Wrapper around [`SegmentOptimizer::plan_optimizations`].
    /// Simplified interface and extra checks.
    #[cfg(any(test, feature = "testing"))]
    fn plan_optimizations_for_test(&self, segments: &LockedSegmentHolder) -> Vec<Vec<SegmentId>> {
        let segments = segments.read();

        let mut planner = OptimizationPlanner::new(0, segments.iter_original());
        self.plan_optimizations(&mut planner);
        let result = planner.into_scheduled_for_test();

        // Verify consistency: re-planning with remaining segments should match tail
        let mut remaining: BTreeMap<_, _> = segments.iter_original().collect();
        for (i, batch) in result.iter().enumerate() {
            for &id in batch {
                remaining.remove(&id);
            }
            let mut planner =
                OptimizationPlanner::new(i + 1, remaining.iter().map(|(&id, &seg)| (id, seg)));
            self.plan_optimizations(&mut planner);
            let actual = planner.into_scheduled_for_test();
            let expected = &result[i + 1..];
            if self.name() == "merge"
                && actual.is_empty()
                && expected.len() == 1
                && expected[0].len() == 2
            {
                // Special case for MergeOptimizer:
                // `[A B] [C D]` is allowed, but `[C D]` is not. See its doc.
                continue;
            }
            assert_eq!(actual, expected);
        }

        result
    }

    fn get_telemetry_counter(&self) -> &Mutex<OperationDurationsAggregator>;

    /// Build temp segment
    fn temp_segment(
        &self,
        save_version: bool,
    ) -> OperationResult<(LockedSegment, NewSegmentToken)> {
        let config = self.segment_optimizer_config().plain_segment_config();
        let (segment, token) = build_segment(
            self.segments_path(),
            &config,
            self.threshold_config().deferred_internal_id,
            save_version,
        )?;
        let segment = LockedSegment::new(segment);
        Ok((segment, token))
    }

    /// Build optimized segment
    fn optimized_segment_builder(
        &self,
        optimizing_segments: &[LockedSegment],
    ) -> OperationResult<SegmentBuilder> {
        // Example:
        //
        // S1: {
        //     text_vectors: 10000,
        //     image_vectors: 100
        // }
        // S2: {
        //     text_vectors: 200,
        //     image_vectors: 10000
        // }

        // Example: bytes_count_by_vector_name = {
        //     text_vectors: 10200 * dim * VECTOR_ELEMENT_SIZE
        //     image_vectors: 10100 * dim * VECTOR_ELEMENT_SIZE
        // }
        let mut bytes_count_by_vector_name = HashMap::new();

        let mut any_has_deferred = false;

        for segment in optimizing_segments {
            let segment = match segment {
                LockedSegment::Original(segment) => segment,
                LockedSegment::Proxy(_) => {
                    return Err(OperationError::service_error(
                        "Proxy segment is not expected here",
                    ));
                }
            };
            let locked_segment = segment.read();

            any_has_deferred |= locked_segment.has_deferred_points();

            for vector_name in locked_segment.vector_names() {
                let vector_size = locked_segment.available_vectors_size_in_bytes(&vector_name)?;
                let size = bytes_count_by_vector_name.entry(vector_name).or_insert(0);
                *size += vector_size;
            }
        }

        // Example: maximal_vector_store_size_bytes = 10200 * dim * VECTOR_ELEMENT_SIZE
        let maximal_vector_store_size_bytes = bytes_count_by_vector_name
            .values()
            .max()
            .copied()
            .unwrap_or(0);

        let thresholds = self.threshold_config();
        let segment_optimizer_config = self.segment_optimizer_config();

        let threshold_is_indexed = maximal_vector_store_size_bytes
            >= thresholds.indexing_threshold_kb.saturating_mul(BYTES_IN_KB);

        let threshold_is_on_disk = maximal_vector_store_size_bytes
            >= thresholds.memmap_threshold_kb.saturating_mul(BYTES_IN_KB);

        // If indexing, change to HNSW index and quantization
        // We must always create an HNSW index if we have deferred points to be able to promote them
        let indexed = threshold_is_indexed || any_has_deferred;
        if indexed && !threshold_is_indexed {
            log::info!(
                "Segment has deferred points, but doesn't exceed indexing threshold. It will be optimized with HNSW index and quantization."
            );
        }
        let mut vector_data: HashMap<_, _> = segment_optimizer_config
            .dense_vectors
            .iter()
            .map(|(vector_name, config)| {
                let config = if indexed {
                    config.indexed()
                } else {
                    config.plain()
                };
                (vector_name.clone(), config)
            })
            .collect();

        // We want to use single-file mmap in the following cases:
        // - It is explicitly configured by `mmap_threshold` -> threshold_is_on_disk=true
        // - The segment is indexed and configured on disk
        //   -> threshold_is_indexed=true && requested placement is cold
        if threshold_is_on_disk || threshold_is_indexed {
            vector_data.iter_mut().for_each(|(vector_name, config)| {
                // Requested memory placement: explicit `memory`, or the deprecated `on_disk`
                let config_memory = segment_optimizer_config
                    .dense_vectors
                    .get(vector_name)
                    .and_then(|cfg| {
                        Memory::resolve_or_warn(
                            cfg.memory,
                            cfg.on_disk.map(Memory::from_on_disk),
                            &format_args!("dense vector `{vector_name}`"),
                        )
                    });

                match config_memory {
                    // Both agree, but prefer mmap storage type
                    Some(Memory::Cold) => config.storage_type = VectorStorageType::Mmap,
                    // `pinned` is not supported for dense vector storage (rejected by API
                    // validation); defensively treated as the closest supported placement
                    Some(Memory::Cached) | Some(Memory::Pinned) => {
                        if common::flags::feature_flags().single_file_mmap_vector_storage {
                            config.storage_type = VectorStorageType::InRamMmap;
                        }
                        // requested in-RAM placement wins, do nothing
                    }
                    None => {
                        if threshold_is_on_disk {
                            // Mmap threshold wins
                            config.storage_type = VectorStorageType::Mmap
                        } else if common::flags::feature_flags().single_file_mmap_vector_storage {
                            config.storage_type = VectorStorageType::InRamMmap;
                        }
                    }
                }

                // If we explicitly configure the placement, but the segment storage type uses
                // something that doesn't match, warn about it
                if let Some(config_memory) = config_memory
                    && config_memory.is_cold() != config.is_cold()
                {
                    log::warn!(
                        "Collection config for vector {vector_name} has memory placement {config_memory:?} configured, but storage type for segment doesn't match it"
                    );
                }
            });
        }

        let sparse_vector_data = segment_optimizer_config
            .sparse_vectors
            .iter()
            .map(|(vector_name, cfg)| {
                // Requested memory placement: explicit `memory`, or the deprecated `on_disk`
                let config_memory = Memory::resolve_or_warn(
                    cfg.memory,
                    cfg.on_disk.map(Memory::from_on_disk_heap),
                    &format_args!("sparse vector `{vector_name}`"),
                );

                let requested_memory = config_memory
                    .unwrap_or_else(|| Memory::from_on_disk_heap(threshold_is_on_disk));

                // If mmap OR index is exceeded
                let is_big = threshold_is_on_disk || threshold_is_indexed;

                let index_type = if is_big {
                    match requested_memory {
                        // Both cold and cached are backed by the mmap index; the requested
                        // placement is kept in the index config to drive cache population
                        Memory::Cold | Memory::Cached => SparseIndexType::Mmap,
                        Memory::Pinned => SparseIndexType::ImmutableRam,
                    }
                } else {
                    SparseIndexType::MutableRam
                };

                (vector_name.clone(), cfg.with_index_type(index_type))
            })
            .collect();

        let optimized_config = segment::types::SegmentConfig {
            vector_data,
            sparse_vector_data,
            payload_storage_type: segment_optimizer_config.payload_storage_type,
            id_tracker_memory: segment_optimizer_config.id_tracker_memory,
        };

        let mut builder = SegmentBuilder::new(
            self.temp_path(),
            &optimized_config,
            self.hnsw_global_config(),
            feature_flags(),
        )?;
        builder.set_cache_after_build(self.segment_optimizer_config().cache_after_build);
        Ok(builder)
    }

    /// Test wrapper for [`SegmentOptimizer::optimize`].
    #[cfg(any(test, feature = "testing"))]
    fn optimize_for_test(&self, segments: LockedSegmentHolder, ids: Vec<SegmentId>) -> usize {
        let permit_cpu_count = self.num_indexing_threads();
        let budget = ResourceBudget::new(permit_cpu_count, permit_cpu_count);
        self.optimize(
            segments,
            ids,
            Uuid::new_v4(),
            budget.try_acquire(0, permit_cpu_count).unwrap(),
            budget,
            &AtomicBool::new(false),
            ProgressTracker::new_for_test(),
            Box::new(|| ()),
        )
        .unwrap()
    }

    /// Performs optimization of collections's segments.
    ///
    /// It will merge multiple segments into a single new segment.
    ///
    /// # Result
    ///
    /// New optimized segment should be added into `segments`.
    /// If there were any record changes during the optimization - an additional plain segment will be created.
    ///
    /// Returns id of the created optimized segment. If no optimization was done - returns None
    #[expect(clippy::too_many_arguments)]
    fn optimize(
        &self,
        segment_holder: LockedSegmentHolder,
        input_segment_ids: Vec<SegmentId>, // Segment ids to optimize/merge into one
        output_segment_uuid: Uuid,         // The UUID of the resulting optimized segment
        permit: ResourcePermit,
        resource_budget: ResourceBudget,
        stopped: &AtomicBool,
        progress: ProgressTracker,
        on_successful_start: Box<dyn FnOnce()>,
    ) -> OperationResult<usize>
    where
        Self: Sync,
    {
        let paths = OptimizationPaths {
            segments_path: self.segments_path().to_path_buf(),
            temp_path: self.temp_path().to_path_buf(),
        };
        let optimization_strategy = ShardOptimizationStrategy { optimizer: self };

        // Delegate to shard's execute_optimization
        let result = execute_optimization(
            self.name(),
            segment_holder,
            input_segment_ids,
            output_segment_uuid,
            self.threshold_config().deferred_internal_id,
            &paths,
            permit,
            resource_budget,
            stopped,
            progress,
            self.get_telemetry_counter(),
            &optimization_strategy,
            on_successful_start,
            TmpSegmentAbsorbLimits {
                max_points: self
                    .segment_optimizer_config()
                    .temp_segment_absorb_max_points,
                indexing_threshold_kb: self.threshold_config().indexing_threshold_kb,
            },
        )?;

        Ok(result.points_count)
    }
}

pub struct OptimizationPlanner<'a> {
    /// Segments that could be scheduled for optimization.
    remaining: BTreeMap<SegmentId, &'a Arc<RwLock<Segment>>>,

    /// The resulting optimization plan.
    ///
    /// Each entry contains
    /// - a batch of segments to be optimized/merged into a new segment,
    /// - an optional optimizer so you can call [`SegmentOptimizer::optimize`]
    ///   on it later.
    scheduled: Vec<(Option<Arc<Optimizer>>, Vec<SegmentId>)>,

    /// Amount of currently running optimizations. We'll assume that each of
    /// them eventually produces one new segment.
    running: usize,

    /// Segments kept out of the plan, but still part of the shard.
    /// See [`Self::reserve_appendable_segment`].
    reserved: usize,

    /// This goes into [`Self::scheduled`].
    /// Should be set before calling [`Self::plan`].
    optimizer: Option<Arc<Optimizer>>,
}

impl<'a> OptimizationPlanner<'a> {
    pub fn new<I>(running: usize, segments: I) -> Self
    where
        I: IntoIterator<Item = (SegmentId, &'a Arc<RwLock<Segment>>)>,
    {
        Self {
            remaining: segments.into_iter().collect(),
            scheduled: Vec::new(),
            running,
            reserved: 0,
            optimizer: None,
        }
    }

    pub fn remaining(&self) -> &BTreeMap<SegmentId, &'a Arc<RwLock<Segment>>> {
        &self.remaining
    }

    /// Returns [`Self::scheduled`], but without `Option<Arc<Optimizer>>` part.
    #[cfg(any(test, feature = "testing"))]
    pub fn into_scheduled_for_test(self) -> Vec<Vec<SegmentId>> {
        self.scheduled
            .into_iter()
            .map(|(_, segments)| segments)
            .collect_vec()
    }

    /// The expected resulting number of segments after the optimization plan is
    /// executed, and all currently running optimizations are finished.
    pub fn expected_segments_number(&self) -> usize {
        self.remaining.len() + self.scheduled.len() + self.running + self.reserved
    }

    /// If the shard has more than [`RESERVED_APPENDABLE_SEGMENT_THRESHOLD`] appendable segments,
    /// keep the smallest remaining one below `max_segment_size_bytes` out of the plan, so it stays
    /// available as a write target and no optimization has to create a new one.
    fn reserve_appendable_segment(
        &mut self,
        appendable_segments_count: usize,
        max_segment_size_bytes: Option<NonZeroUsize>,
    ) {
        if appendable_segments_count <= RESERVED_APPENDABLE_SEGMENT_THRESHOLD {
            return;
        }

        let appendable = self
            .remaining
            .iter()
            .filter_map(|(&segment_id, segment)| {
                let segment = segment.read();
                segment.is_appendable().then(|| {
                    let size = segment
                        .max_available_vectors_size_in_bytes()
                        .unwrap_or_default();
                    (segment_id, size)
                })
            })
            .collect::<Vec<_>>();

        let reserved = appendable
            .into_iter()
            .filter(|&(_, size)| max_segment_size_bytes.is_none_or(|max| size < max.get()))
            .min_by_key(|&(_, size)| size);

        if let Some((segment_id, _)) = reserved {
            self.remaining.remove(&segment_id);
            self.reserved += 1;
        }
    }

    /// Schedule this batch of segments to be optimized/merged into new segment.
    pub fn plan(&mut self, segments: Vec<SegmentId>) {
        debug_assert!(!segments.is_empty());
        for segment_id in &segments {
            let removed = self.remaining.remove(segment_id).is_some();
            debug_assert!(removed);
        }
        self.scheduled.push((self.optimizer.clone(), segments));
    }
}

/// Count appendable segments, including the ones wrapped by proxies: they are not available to the
/// planner, but a cancelled optimization or a finished snapshot puts them back.
fn count_appendable_segments(segments: &SegmentHolder) -> usize {
    segments
        .iter()
        .filter(|(_, segment)| match segment {
            LockedSegment::Original(segment) => segment.read().is_appendable(),
            LockedSegment::Proxy(proxy) => {
                proxy.read().wrapped_segment.get().read().is_appendable()
            }
        })
        .count()
}

/// Plans optimizations for the given segments and optimizers.
///
/// Returns a list of scheduled optimizations, each containing the
/// corresponding optimizer and a batch of segment IDs to be optimized.
pub fn plan_optimizations(
    segments: &SegmentHolder,
    optimizers: &[Arc<Optimizer>],
) -> Vec<(Arc<Optimizer>, Vec<SegmentId>)> {
    let mut planner = OptimizationPlanner::new(
        segments.running_optimizations.count(),
        segments.iter_original(),
    );
    // Thresholds are shared by all optimizers, take them from the first one
    if let Some(optimizer) = optimizers.first() {
        planner.reserve_appendable_segment(
            count_appendable_segments(segments),
            optimizer.threshold_config().max_segment_size_bytes(),
        );
    }
    for optimizer in optimizers {
        planner.optimizer = Some(Arc::clone(optimizer));
        optimizer.plan_optimizations(&mut planner);
    }
    planner
        .scheduled
        .into_iter()
        .inspect(|(optimizer, _segments)| debug_assert!(optimizer.is_some()))
        .filter_map(|(optimizer, segments)| Some((optimizer?, segments)))
        .collect()
}
