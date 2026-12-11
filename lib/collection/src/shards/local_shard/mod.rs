pub(super) mod bm25;
pub mod clock_map;
pub mod disk_usage_watcher;
pub(super) mod facet;
pub(super) mod filter_update_limit;
pub(super) mod formula_rescore;
pub(super) mod query;
pub(super) mod resolve_submit;
pub(super) mod scroll;
pub(super) mod search;
pub(super) mod shard_ops;

mod generations;
mod optimizers_trigger;
mod snapshot;
mod telemetry;
pub(super) mod updaters;

#[cfg(test)]
mod optimizer_config_update_tests;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod tagged_from_tests;

mod drop;
pub mod indexed_only;
#[cfg(feature = "testing")]
pub mod testing;
mod wal_ops;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::{Duration, Instant};
use std::{cmp, thread};

use arc_swap::ArcSwap;
use common::ambient::{self, Handoff, hw};
use common::budget::ResourceBudget;
use common::defaults::log_load_timing;
use common::rate_limiting::RateLimiter;
use common::reason::reason;
use common::save_on_disk::SaveOnDisk;
use common::types::DeferredBehavior;
use common::{panic, tar_ext};
use fs_err as fs;
use fs_err::tokio as tokio_fs;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use indicatif::{ProgressBar, ProgressStyle};
use itertools::Itertools;
use parking_lot::Mutex as ParkingMutex;
use segment::common::operation_error::OperationResult;
use segment::entry::ReadSegmentEntry as _;
use segment::index::field_index::{CardinalityEstimation, EstimationMerge};
use segment::pending_changes::PersistedProxyChanges;
use segment::segment_constructor::{build_segment, load_segment, normalize_segment_dir};
use segment::types::{
    Filter, PayloadIndexInfo, PayloadKeyType, SegmentConfig, SegmentType, SeqNumberType,
    StrictModeConfig,
};
use shard::files::{NEWEST_CLOCKS_PATH, OLDEST_CLOCKS_PATH, ShardDataFiles};
use shard::generations::ShardGenerations;
use shard::operations::CollectionUpdateOperations;
use shard::operations::optimization::{OptimizationSegmentInfo, PendingOptimization};
use shard::operations::point_ops::{PointInsertOperationsInternal, PointOperations};
use shard::segment_holder::FlushMode;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::wal::SerdeWal;
use tokio::runtime::Handle;
use tokio::sync::mpsc::Sender;
use tokio::sync::{Mutex, RwLock as TokioRwLock, mpsc, oneshot};
use tokio_util::task::AbortOnDropHandle;

use self::clock_map::{ClockMap, RecoveryPoint};
use self::disk_usage_watcher::DiskUsageWatcher;
use super::update_tracker::UpdateTracker;
use crate::collection::payload_index_schema::PayloadIndexSchema;
use crate::collection_manager::collection_updater::CollectionUpdater;
use crate::collection_manager::holders::segment_holder::{
    LockedSegment, PostFlushOutcome, SegmentHolder,
};
use crate::collection_manager::optimizers::TrackerLog;
use crate::collection_manager::optimizers::segment_optimizer::plan_optimizations;
use crate::collection_manager::segments_searcher::SegmentsSearcher;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::common::file_utils::{move_dir, move_file};
use crate::common::memory_reporter::CollectionMemoryReport;
use crate::config::CollectionConfigInternal;
use crate::operations::OperationWithClockTag;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{
    CollectionError, CollectionResult, OptimizersStatus, RateLimiterKind, ShardInfoInternal,
    ShardStatus, ShardUpdateQueueInfo,
};
use crate::optimizers_builder::{OptimizersConfig, build_optimizers, clear_temp_segments};
use crate::shards::CollectionId;
use crate::shards::shard::ShardId;
use crate::shards::shard_config::ShardConfig;
use crate::update_handler::{OperationData, Optimizer, UpdateHandler, UpdateSignal};
use crate::update_workers::applied_seq::AppliedSeqHandler;
use crate::wal_delta::RecoverableWal;
use crate::wal_delta::tagged_from::TaggedFrom;

/// If rendering WAL load progression in basic text form, report progression every 60 seconds.
const WAL_LOAD_REPORT_EVERY: Duration = Duration::from_secs(60);

/// Log a warning if applying a single WAL operation during recovery takes longer than this.
const WAL_SLOW_OP_REPORT_THRESHOLD: Duration = Duration::from_secs(30);

/// LocalShard
///
/// LocalShard is an entity that can be moved between peers and contains some part of one collections data.
///
/// Holds all object, required for collection functioning
#[must_use = "Local Shard must be explicitly handled"]
pub struct LocalShard {
    collection_name: CollectionId,
    pub(super) segments: LockedSegmentHolder,
    pub(super) collection_config: Arc<TokioRwLock<CollectionConfigInternal>>,
    pub(super) shared_storage_config: Arc<SharedStorageConfig>,
    pub(crate) payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
    pub(super) wal: RecoverableWal,
    pub(super) update_handler: Arc<Mutex<UpdateHandler>>,
    /// Shared so that work outliving a borrow of the shard (e.g. snapshot creation) can reach the
    /// current sender, which is replaced when the update workers restart
    pub(super) update_sender: Arc<ArcSwap<Sender<UpdateSignal>>>,
    pub(super) update_tracker: UpdateTracker,
    pub(super) update_lock: tokio::sync::RwLock<()>,
    pub(super) path: PathBuf,
    pub(super) optimizers: ArcSwap<Vec<Arc<Optimizer>>>,
    pub(super) optimizers_log: Arc<ParkingMutex<TrackerLog>>,
    pub(super) total_optimized_points: Arc<AtomicUsize>,
    pub(super) search_runtime: AdaptiveSearchHandle,
    disk_usage_watcher: DiskUsageWatcher,
    read_rate_limiter: Option<ParkingMutex<RateLimiter>>,
    write_rate_limiter: Option<ParkingMutex<RateLimiter>>,

    is_gracefully_stopped: bool,

    /// Update operation lock
    /// The lock, which must prevent updates critical sections of other operations, which
    /// are not compatible with updates.
    ///
    /// Currently used for:
    ///
    /// * Blocking updates during scroll + retrieve operations
    ///   Consistency of scroll operations is especially important for internal processes like
    ///   re-sharding and shard transfer, so explicit lock for those operations is required.
    ///
    /// * Blocking updates during some parts of snapshot creation
    ///   Snapshotting process wraps and unwraps proxy segments, which might
    ///   create inconsistencies if updates are applied concurrently.
    ///
    /// Write lock must be held for updates, while read lock must be held for critical sections
    pub(super) update_operation_lock: Arc<tokio::sync::RwLock<()>>,

    /// Persist the applied op_num sequence number
    applied_seq_handler: Arc<AppliedSeqHandler>,

    /// Effective optimizer config, with any node-local `optimizers_overwrite` applied.
    /// Used everywhere the override must win over the persisted collection config.
    effective_optimizers_config: OptimizersConfig,

    /// Generation history of this shard, see [`ShardGenerations`].
    ///
    /// Fixed for the lifetime of this `LocalShard`. A new list is written to disk before a shard
    /// is built or loaded, and snapshot recovery replaces the whole `LocalShard` with one loaded
    /// from the recovered files. So the field is a plain value, read without locks, and isn't kept
    /// in a `SaveOnDisk`.
    ///
    /// Code that changes the list of a working shard breaks this assumption, and must keep the
    /// list in a `common::save_on_disk::SaveOnDisk`, so that the file and the memory stay in step
    /// and concurrent changes take turns.
    generations: ShardGenerations,
}

/// Shard holds information about segments and WAL.
impl LocalShard {
    /// Moves `wal`, `segments`, `clocks` and `generations` data from one path to another.
    pub async fn move_data(from: &Path, to: &Path) -> CollectionResult<()> {
        log::debug!(
            "Moving local shard from {} to {}",
            from.display(),
            to.display()
        );

        let shard_data_files_from = shard::files::get_shard_data_files(from);
        let shard_data_files_to = shard::files::get_shard_data_files(to);

        let ShardDataFiles {
            wal_path: wal_from,
            segments_path: segments_from,
            segment_manifest_path: segment_manifest_path_from,
            newest_clocks_path: newest_clocks_path_from,
            oldest_clocks_path: oldest_clocks_path_from,
            applied_seq_path: applied_seq_path_from,
            generations_path: generations_path_from,
        } = shard_data_files_from;

        let ShardDataFiles {
            wal_path: wal_to,
            segments_path: segments_to,
            segment_manifest_path: segment_manifest_path_to,
            newest_clocks_path: newest_clocks_path_to,
            oldest_clocks_path: oldest_clocks_path_to,
            applied_seq_path: applied_seq_path_to,
            generations_path: generations_path_to,
        } = shard_data_files_to;

        move_dir(wal_from, wal_to).await?;
        move_dir(segments_from, segments_to).await?;

        if segment_manifest_path_from.exists() {
            move_file(segment_manifest_path_from, segment_manifest_path_to).await?;
        }

        if newest_clocks_path_from.exists() {
            move_file(newest_clocks_path_from, newest_clocks_path_to).await?;
        }

        if oldest_clocks_path_from.exists() {
            move_file(oldest_clocks_path_from, oldest_clocks_path_to).await?;
        }

        if applied_seq_path_from.exists() {
            move_file(applied_seq_path_from, applied_seq_path_to).await?;
        }

        if generations_path_from.exists() {
            move_file(generations_path_from, generations_path_to).await?;
        }

        Ok(())
    }

    /// Checks if path have local shard data present
    pub fn check_data(shard_path: &Path) -> bool {
        shard::files::check_data(shard_path)
    }

    /// Clear local shard related data.
    ///
    /// Do NOT remove config file.
    pub async fn clear(shard_path: &Path) -> CollectionResult<()> {
        let shard_data_files = shard::files::get_shard_data_files(shard_path);

        let ShardDataFiles {
            wal_path,
            segments_path,
            segment_manifest_path,
            newest_clocks_path,
            oldest_clocks_path,
            applied_seq_path,
            generations_path,
        } = shard_data_files;

        if wal_path.exists() {
            tokio_fs::remove_dir_all(wal_path).await?;
        }

        if segments_path.exists() {
            tokio_fs::remove_dir_all(segments_path).await?;
        }

        if segment_manifest_path.exists() {
            tokio_fs::remove_file(segment_manifest_path).await?;
        }

        if newest_clocks_path.exists() {
            tokio_fs::remove_file(newest_clocks_path).await?;
        }

        if oldest_clocks_path.exists() {
            tokio_fs::remove_file(oldest_clocks_path).await?;
        }

        if applied_seq_path.exists() {
            tokio_fs::remove_file(applied_seq_path).await?;
        }

        if generations_path.exists() {
            tokio_fs::remove_file(generations_path).await?;
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        collection_name: String,
        segment_holder: SegmentHolder,
        collection_config: Arc<TokioRwLock<CollectionConfigInternal>>,
        shared_storage_config: Arc<SharedStorageConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        wal: SerdeWal<OperationWithClockTag>,
        optimizers: Arc<Vec<Arc<Optimizer>>>,
        effective_optimizers_config: OptimizersConfig,
        optimizer_resource_budget: ResourceBudget,
        shard_path: &Path,
        clocks: LocalShardClocks,
        generations: ShardGenerations,
        update_runtime: Handle,
        search_runtime: AdaptiveSearchHandle,
    ) -> Self {
        let segment_holder = LockedSegmentHolder::new(segment_holder);
        let config = collection_config.read().await;
        let locked_wal = Arc::new(Mutex::new(wal));
        let optimizers_log = Arc::new(ParkingMutex::new(Default::default()));
        let total_optimized_points = Arc::new(AtomicUsize::new(0));

        // default to 2x the WAL capacity
        let disk_buffer_threshold_mb =
            2 * (collection_config.read().await.wal_config.wal_capacity_mb);

        let disk_usage_watcher = disk_usage_watcher::DiskUsageWatcher::new(
            shard_path.to_owned(),
            disk_buffer_threshold_mb,
        )
        .await;

        let scroll_read_lock = Arc::new(tokio::sync::RwLock::new(()));
        let update_tracker = UpdateTracker::default();

        let wal_last_index = locked_wal.lock().await.last_index();
        let applied_seq_handler =
            Arc::new(AppliedSeqHandler::load_or_init(shard_path, wal_last_index));

        let mut update_handler = UpdateHandler::new(
            collection_name.clone(),
            shared_storage_config.clone(),
            payload_index_schema.clone(),
            optimizers.clone(),
            optimizers_log.clone(),
            total_optimized_points.clone(),
            optimizer_resource_budget.clone(),
            update_runtime.clone(),
            segment_holder.clone(),
            locked_wal.clone(),
            effective_optimizers_config.flush_interval_sec,
            effective_optimizers_config.max_optimization_threads,
            effective_optimizers_config
                .prevent_unoptimized
                .unwrap_or_default(),
            clocks.clone(),
            shard_path.into(),
            scroll_read_lock.clone(),
            update_tracker.clone(),
            applied_seq_handler.clone(),
        );

        let (update_sender, update_receiver) =
            mpsc::channel(shared_storage_config.update_queue_size);
        update_handler.run_workers(update_receiver);

        let read_rate_limiter = config.strict_mode_config.as_ref().and_then(|strict_mode| {
            strict_mode
                .read_rate_limit
                .map(RateLimiter::new_per_minute)
                .map(ParkingMutex::new)
        });
        let write_rate_limiter = config.strict_mode_config.as_ref().and_then(|strict_mode| {
            strict_mode
                .write_rate_limit
                .map(RateLimiter::new_per_minute)
                .map(ParkingMutex::new)
        });

        drop(config); // release `shared_config` from borrow checker

        Self {
            collection_name,
            segments: segment_holder,
            collection_config,
            shared_storage_config,
            payload_index_schema,
            wal: RecoverableWal::new(
                locked_wal,
                clocks.newest_clocks,
                clocks.oldest_clocks,
                clocks.tagged_from,
            ),
            update_handler: Arc::new(Mutex::new(update_handler)),
            update_sender: Arc::new(ArcSwap::from_pointee(update_sender)),
            update_tracker,
            update_lock: tokio::sync::RwLock::new(()),
            path: shard_path.to_owned(),
            search_runtime,
            optimizers: ArcSwap::new(optimizers),
            optimizers_log,
            total_optimized_points,
            disk_usage_watcher,
            read_rate_limiter,
            write_rate_limiter,
            is_gracefully_stopped: false,
            update_operation_lock: scroll_read_lock,
            applied_seq_handler,
            effective_optimizers_config,
            generations,
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn segments(&self) -> LockedSegmentHolder {
        self.segments.clone()
    }

    /// Recovers shard from disk.
    #[allow(clippy::too_many_arguments)]
    pub async fn load(
        shard_id: ShardId,
        collection_id: CollectionId,
        shard_path: &Path,
        collection_config: Arc<TokioRwLock<CollectionConfigInternal>>,
        effective_optimizers_config: OptimizersConfig,
        shared_storage_config: Arc<SharedStorageConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        rebuild_payload_index: bool,
        persisted_proxy_changes: PersistedProxyChanges,
        update_runtime: Handle,
        search_runtime: AdaptiveSearchHandle,
        optimizer_resource_budget: ResourceBudget,
    ) -> CollectionResult<LocalShard> {
        let total_started = Instant::now();

        let collection_config_read = collection_config.read().await;

        let wal_path = Self::wal_path(shard_path);
        let segments_path = Self::segments_path(shard_path);

        let deferred_internal_id = collection_config_read.params.get_deferred_point_id(
            &collection_config_read.hnsw_config,
            effective_optimizers_config.get_deferred_points_threshold_bytes(),
        );

        let wal: SerdeWal<OperationWithClockTag> =
            SerdeWal::new(&wal_path, (&collection_config_read.wal_config).into())
                .map_err(|e| CollectionError::service_error(format!("Wal error: {e}")))?;

        // Walk over segments directory and collect all directory entries now
        // Collect now and error early to prevent errors while we've already spawned load threads
        let segment_paths = fs::read_dir(&segments_path)
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "Can't read segments directory due to {err}\nat {}",
                    segments_path.display(),
                ))
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "Failed to read segment path in segment directory: {err}",
                ))
            })?;

        // Grab segment paths, filter out hidden entries and non-directories
        let segment_paths = segment_paths
            .into_iter()
            .filter(|entry| {
                let is_hidden = entry
                    .file_name()
                    .to_str()
                    .is_some_and(|s| s.starts_with('.'));
                if is_hidden {
                    log::debug!(
                        "Segments path entry prefixed with a period, ignoring: {}",
                        entry.path().display(),
                    );
                }
                !is_hidden
            })
            .filter(|entry| {
                let is_dir = entry.path().is_dir();
                if !is_dir {
                    log::warn!(
                        "Segments path entry is not a directory, skipping: {}",
                        entry.path().display(),
                    );
                }
                is_dir
            })
            .map(|entry| entry.path());

        // Build desired vector names from collection config for segment reconciliation
        let desired_vector_names = desired_vector_names_from_config(&collection_config_read.params);

        let segments_started = Instant::now();
        let handoff = ambient::current();
        let mut segment_stream = futures::stream::iter(segment_paths)
            .map(|segment_path| {
                let payload_index_schema = Arc::clone(&payload_index_schema);
                let desired_vectors = desired_vector_names.clone();
                let handoff = handoff.clone();
                let handle = tokio::task::spawn_blocking(move || {
                    let _scope = handoff.into_scope();
                    let Some((segment_path, uuid)) = normalize_segment_dir(&segment_path)? else {
                        return CollectionResult::Ok(None);
                    };
                    let mut segment = load_segment(
                        &segment_path,
                        uuid,
                        deferred_internal_id,
                        &AtomicBool::new(false),
                        false,
                    )?;

                    let started = Instant::now();
                    segment.check_consistency_and_repair()?;
                    log_load_timing(&segment_path, "check_consistency_and_repair", started);

                    // Replay pending changes persisted by proxy segment. Buffered proxy state
                    // that made it to disk doesn't hold back the WAL acknowledge, so it must be
                    // recovered here before WAL replay to create a consistent view of the
                    // segment. The log files are only safe to remove once the segment durably
                    // persists past `recovered.ready_at`; that is deferred to a post-flush action
                    // registered once this segment has joined the holder, below.
                    // Skipped when loading a mirror of another writer's segment files, such as a
                    // recovered partial snapshot, which must not diverge from the writer's.
                    // Don't build a payload index that the collection no longer has, for the
                    // same reason as in WAL replay, see `load_from_wal`.
                    let recovered =
                        segment::pending_changes::recover_pending_changes_with_index_filter(
                            &mut segment,
                            persisted_proxy_changes,
                            |field_name| {
                                payload_index_schema.read().schema.contains_key(field_name)
                            },
                        )?;

                    if rebuild_payload_index {
                        segment.update_all_field_indices(
                            &payload_index_schema.read().schema.clone(),
                        )?;
                    }

                    // Reconcile named vectors: create vectors that exist in collection config
                    // but are missing from the segment (e.g. after crash between config update and shard update)
                    segment.update_all_vector_names(&desired_vectors)?;

                    CollectionResult::Ok(Some((segment, recovered)))
                });
                AbortOnDropHandle::new(handle)
            })
            .buffer_unordered(
                shared_storage_config
                    .load_concurrency_config
                    .get_concurrent_segments()
                    .get(),
            );

        let mut segment_holder = SegmentHolder::builder();

        while let Some(result) = segment_stream.next().await {
            let Some((segment, recovered)) = result?? else {
                continue;
            };

            segment_holder.add_new(segment);

            // Defer removing the pending changes log files until a future flush proves the
            // replayed operations durable; see `RecoveredPendingChanges::log_files`.
            if !recovered.log_files.is_empty() {
                segment_holder.register_post_flush_action(
                    recovered.ready_at,
                    recovered.ready_at,
                    move || {
                        for path in &recovered.log_files {
                            fs::remove_file(path)?;
                        }
                        Ok(PostFlushOutcome::Done)
                    },
                );
            }
        }
        drop(segment_stream); // release `payload_index_schema` from borrow checker
        log_load_timing(shard_path, "segments", segments_started);

        let started = Instant::now();
        let res = deduplicate_points_async(&segment_holder).await?;
        log_load_timing(shard_path, "deduplicate_points", started);
        if res > 0 {
            log::debug!("Deduplicated {res} points for {collection_id}/{shard_id}");
        }

        clear_temp_segments(shard_path);
        let optimizers = build_optimizers(
            shard_path,
            collection_config.clone(),
            &collection_config_read.params,
            &effective_optimizers_config,
            &collection_config_read.hnsw_config,
            &shared_storage_config.hnsw_global_config,
            &collection_config_read.quantization_config,
            shared_storage_config.temp_segment_absorb_max_points,
        );

        drop(collection_config_read); // release `shared_config` from borrow checker

        // `load_from_wal` starts reading the WAL at its first index
        let clocks = LocalShardClocks::load(shard_path, wal.first_index())?;

        // Always make sure we have any appendable segments, needed for update operations
        if !segment_holder.has_appendable_segment() {
            debug_assert!(
                false,
                "Shard has no appendable segments, this should never happen",
            );
            log::warn!(
                "Shard has no appendable segments, this should never happen. Creating new appendable segment now",
            );
            let segments_path = LocalShard::segments_path(shard_path);
            let segment_config = collection_config.read().await.to_base_segment_config();
            segment_holder.create_appendable_segment(
                &segments_path,
                segment_config,
                payload_index_schema.clone(),
                deferred_internal_id,
            )?;
        }

        // Finalize the holder, wiring up the segment manifest from the freshly populated set.
        let segment_holder = segment_holder.build(shard_path)?;

        // Version before the WAL is replayed: a shard without generations has a known history up to
        // its segments, and the WAL operations are its own updates
        let generations =
            ShardGenerations::load_or_create_at(shard_path, segment_holder.max_segment_version());

        let local_shard = LocalShard::new(
            collection_id.clone(),
            segment_holder,
            collection_config,
            shared_storage_config,
            payload_index_schema,
            wal,
            optimizers,
            effective_optimizers_config,
            optimizer_resource_budget,
            shard_path,
            clocks,
            generations,
            update_runtime,
            search_runtime,
        )
        .await;

        // Apply outstanding operations from WAL
        let started = Instant::now();
        local_shard.load_from_wal(collection_id).await?;
        log_load_timing(shard_path, "wal_replay", started);

        log_load_timing(shard_path, "total", total_started);

        Ok(local_shard)
    }

    /// Generation history of this shard
    pub fn generations(&self) -> &ShardGenerations {
        &self.generations
    }

    pub fn shard_path(&self) -> PathBuf {
        self.path.clone()
    }

    pub fn wal_path(shard_path: &Path) -> PathBuf {
        shard::files::wal_path(shard_path)
    }

    pub fn segments_path(shard_path: &Path) -> PathBuf {
        shard::files::segments_path(shard_path)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn build_local(
        id: ShardId,
        collection_id: CollectionId,
        shard_path: &Path,
        collection_config: Arc<TokioRwLock<CollectionConfigInternal>>,
        shared_storage_config: Arc<SharedStorageConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        update_runtime: Handle,
        search_runtime: AdaptiveSearchHandle,
        optimizer_resource_budget: ResourceBudget,
        effective_optimizers_config: OptimizersConfig,
    ) -> CollectionResult<LocalShard> {
        // initialize local shard config file
        let local_shard_config = ShardConfig::new_replica_set();
        let shard = Self::build(
            id,
            collection_id,
            shard_path,
            collection_config,
            shared_storage_config,
            payload_index_schema,
            update_runtime,
            search_runtime,
            optimizer_resource_budget,
            effective_optimizers_config,
        )
        .await?;
        local_shard_config.save(shard_path)?;
        Ok(shard)
    }

    /// Creates new empty shard with given configuration, initializing all storages, optimizers and directories.
    #[allow(clippy::too_many_arguments)]
    pub async fn build(
        id: ShardId,
        collection_id: CollectionId,
        shard_path: &Path,
        collection_config: Arc<TokioRwLock<CollectionConfigInternal>>,
        shared_storage_config: Arc<SharedStorageConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        update_runtime: Handle,
        search_runtime: AdaptiveSearchHandle,
        optimizer_resource_budget: ResourceBudget,
        effective_optimizers_config: OptimizersConfig,
    ) -> CollectionResult<LocalShard> {
        let config = collection_config.read().await;

        let wal_path = Self::wal_path(shard_path);

        tokio_fs::create_dir_all(&wal_path).await.map_err(|err| {
            CollectionError::service_error(format!(
                "Can't create shard wal directory. Error: {err}"
            ))
        })?;

        let segments_path = Self::segments_path(shard_path);

        tokio_fs::create_dir_all(&segments_path)
            .await
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "Can't create shard segments directory. Error: {err}"
                ))
            })?;

        let mut segment_holder = SegmentHolder::builder();
        let mut build_handlers = vec![];

        let vector_params = config
            .params
            .to_base_vector_data(config.quantization_config.as_ref());
        let sparse_vector_params = config.params.to_sparse_vector_data();
        let segment_number = config.optimizer_config.get_number_segments();
        let deferred_internal_id = config.params.get_deferred_point_id(
            &config.hnsw_config,
            effective_optimizers_config.get_deferred_points_threshold_bytes(),
        );

        for _sid in 0..segment_number {
            let path_clone = segments_path.clone();
            let segment_config = SegmentConfig {
                vector_data: vector_params.clone(),
                sparse_vector_data: sparse_vector_params.clone(),
                payload_storage_type: config.params.payload_storage_type(),
                id_tracker_memory: config.params.id_tracker_memory(),
            };
            let segment = thread::Builder::new()
                .name(format!("shard-build-{collection_id}-{id}"))
                .spawn(move || {
                    build_segment(&path_clone, &segment_config, deferred_internal_id, true)
                })
                .unwrap();
            build_handlers.push(segment);
        }

        let join_results = build_handlers
            .into_iter()
            .map(|handler| handler.join())
            .collect_vec();

        for join_result in join_results {
            let (segment, _token) = join_result.map_err(|err| {
                let message = panic::downcast_str(&err).unwrap_or("");
                let separator = if !message.is_empty() { "with:\n" } else { "" };

                CollectionError::service_error(format!(
                    "Segment DB create panicked{separator}{message}",
                ))
            })??;

            segment_holder.add_new(segment);
        }

        let wal: SerdeWal<OperationWithClockTag> =
            SerdeWal::new(&wal_path, (&config.wal_config).into())?;

        let optimizers = build_optimizers(
            shard_path,
            collection_config.clone(),
            &config.params,
            &effective_optimizers_config,
            &config.hnsw_config,
            &shared_storage_config.hnsw_global_config,
            &config.quantization_config,
            shared_storage_config.temp_segment_absorb_max_points,
        );

        drop(config); // release `shared_config` from borrow checker

        // Finalize the holder, wiring up the segment manifest from the freshly populated set.
        let segment_holder = segment_holder.build(shard_path)?;

        let generations = ShardGenerations::new_at(0);
        generations.save(shard_path)?;

        let local_shard = LocalShard::new(
            collection_id,
            segment_holder,
            collection_config,
            shared_storage_config,
            payload_index_schema,
            wal,
            optimizers,
            effective_optimizers_config,
            optimizer_resource_budget,
            shard_path,
            LocalShardClocks::default(),
            generations,
            update_runtime,
            search_runtime,
        )
        .await;

        local_shard.insert_fake_operation().await?;

        Ok(local_shard)
    }

    /// This operation inserts an empty operation into WAL.
    /// Operation does nothing, but takes a spot in WAL.
    /// We need it mostly to force WAL to start with something besides zero as a first operation number.
    pub async fn insert_fake_operation(&self) -> CollectionResult<()> {
        let mut operation = OperationWithClockTag {
            operation: CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::from(vec![]),
            )),
            clock_tag: None,
        };
        self.wal.lock_and_write(&mut operation).await?;
        Ok(())
    }

    /// Loads latest collection operations from WAL
    pub async fn load_from_wal(&self, collection_id: CollectionId) -> CollectionResult<()> {
        let mut newest_clocks = self.wal.newest_clocks.lock().await;
        let wal = self.wal.wal.lock().await;

        let from = wal.first_index();
        let last_wal_index = from + wal.len(false);

        // Honor `applied_seq` only when the collection prevents unoptimized segments, the same
        // condition that gates the update worker's deferred-points wait.
        //
        // The split it drives skips no work: the synchronous pass below still starts at
        // `first_index` and covers `[from, applied_seq + APPLIED_SEQ_SAVE_INTERVAL + 1)`, which is
        // the *already applied* prefix. What it hands to the update worker instead is the
        // genuinely unapplied tail. Routing that tail through the worker is what deferred points
        // need: the worker signals the optimizer per operation, and optimization is the only thing
        // that makes deferred points visible.
        //
        // Everywhere else that routing buys nothing and costs correctness. The tail is applied in
        // the background *after* `load` returns, so the shard starts serving reads while
        // operations that were already acknowledged to a client are still missing, and they
        // reappear one by one as the worker catches up. Replaying the whole WAL synchronously here
        // (the pre-`applied_seq` behavior) keeps the shard unavailable until every acknowledged
        // operation is applied, which is what every read path assumes.
        let prevent_unoptimized = self
            .effective_optimizers_config
            .prevent_unoptimized
            .unwrap_or_default();
        let op_num_upper_bound = if prevent_unoptimized {
            self.applied_seq_handler.op_num_upper_bound()
        } else {
            None
        };
        let to = op_num_upper_bound.unwrap_or(last_wal_index);

        // Cap the number of WAL entries to move to the update queue size,
        // since the update queue is limited and must hold all pending operations.
        // Use the total configured buffer (`max_capacity`), not the currently
        // available slots (`capacity`), which is what `update_queue_length` below
        // treats as the total too.
        let update_queue_size = self.update_sender.load().max_capacity();
        let to = cmp::max(
            to,
            last_wal_index.saturating_sub(update_queue_size as u64 - 1),
        );

        let to = cmp::min(to, last_wal_index);

        // The WAL is only truncated past operations whose segment flush was confirmed, so
        // `first_index` is itself a durable lower bound on the applied sequence and nothing
        // before it ever needs replay. The persisted applied_seq can legitimately lag behind
        // it: it is saved every `APPLIED_SEQ_SAVE_INTERVAL` update-worker calls from a counter
        // that restarts at zero on every process start, and the synchronous replay below never
        // feeds it. Without this clamp, a replay target computed from such a stale applied_seq
        // would sit before `first_index`, targeting already-truncated entries.
        let to = cmp::max(to, from);
        let wal_entries_to_replay = to - from;

        assert!(
            last_wal_index - to <= update_queue_size as u64,
            "Pending WAL entries ({}) exceed the update queue size ({})",
            last_wal_index - to,
            update_queue_size
        );

        let bar = ProgressBar::new(wal_entries_to_replay);

        let progress_style = ProgressStyle::default_bar()
            .template("{msg} [{elapsed_precise}] {wide_bar} {pos}/{len} (eta:{eta})")
            .expect("Failed to create progress style");
        bar.set_style(progress_style);

        log::debug!(
            "Recovering shard {} starting reading WAL from {} up to {} (last_applied_seq:{:?})",
            self.path.display(),
            from,
            to,
            self.applied_seq_handler.op_num(),
        );

        bar.set_message(format!("Recovering collection {collection_id}"));

        // Fall back to basic text output if the progress bar is hidden (e.g. not a tty)
        let show_progress_bar = !bar.is_hidden();
        let mut last_progress_report = Instant::now();
        if !show_progress_bar {
            log::info!(
                "Recovering shard {}: 0/{} (0%)",
                self.path.display(),
                wal_entries_to_replay,
            );
        }

        // When `Segment`s are flushed, WAL is truncated up to the index of the last operation
        // that has been applied and flushed.
        //
        // `SerdeWal` wrapper persists/keeps track of this index (in addition to any handling
        // in the `wal` crate itself).
        //
        // `SerdeWal::read_all` starts reading WAL from the first "un-truncated" index,
        // so no additional handling required to "skip" any potentially applied entries.
        //
        // Note, that it's not guaranteed that some operation won't be re-applied to the storage.
        // (`SerdeWal::read_all` may even start reading WAL from some already truncated
        // index *occasionally*), but the storage can handle it.

        // Vector names that currently exist in the collection. Historical WAL operations may
        // reference a vector name that was since removed by `delete_named_vector`; replaying
        // such an operation against the post-deletion segment config fails validation and the
        // whole operation (with its points) is dropped. We strip the dead names before applying.
        //
        // Seeded from the current config and grown as the replay re-applies `CreateVectorName`
        // operations, so a name that is created and used within the replay window stays valid.
        let mut valid_vector_names = self.collection_config.read().await.params.vector_names();

        // Steer replayed copy-on-write moves with the same size cap live updates use, so replay
        // picks the same class of destination. A deferred destination keeps the source point
        // alive while a plain one deletes it, and a mismatch with what the live apply did could
        // resurrect stale source data after recovery.
        let max_segment_size_bytes = self
            .optimizers
            .load()
            .first()
            .and_then(|optimizer| optimizer.threshold_config().max_segment_size_bytes());

        let mut skipped_missing_point_ops: usize = 0;

        for entry in wal.read_range(from..to) {
            let (op_num, mut update) = entry.map_err(|e| {
                CollectionError::service_error(format!(
                    "Failed to read WAL during recovery of {}: {e}",
                    self.path.display(),
                ))
            })?;
            match update.clock_tag {
                Some(clock_tag) => newest_clocks.advance_clock(clock_tag),
                None => self.wal.tagged_from.lock().mark_untagged(op_num),
            }

            // Don't build a payload index that the collection no longer has. Its `CreateIndex`
            // stays in the WAL until the segments are flushed past it, while dropping the index
            // in recovery mode only removes it from the collection's payload index schema (the
            // shard is a dummy there). Replaying it would build the index again, and if that
            // build does not fit in memory, the node dies on every start.
            if let Some(field_name) = update.operation.created_field_index()
                && !self
                    .payload_index_schema
                    .read()
                    .schema
                    .contains_key(field_name)
            {
                log::warn!(
                    "Recovering shard {}: skipped WAL operation {op_num}: \
                     payload index on {field_name} is not in the collection schema",
                    self.path.display(),
                );
                bar.inc(1);
                continue;
            }

            // A historical `CreateVectorName` makes its name valid for every operation that
            // follows it in the WAL; track it before stripping so those references survive.
            if let Some(name) = update.operation.created_vector_name() {
                valid_vector_names.insert(name.clone());
            }

            update.operation.retain_vector_names(&valid_vector_names);

            // Capture the operation type before `update.operation` is moved, so we can
            // report it if applying this operation turns out to be slow.
            let op_name = update.operation.operation_name();
            let op_started = Instant::now();

            // Propagate `CollectionError::ServiceError`, but skip other error types.
            match &ambient::unmeasured(reason("Internal operation"), || {
                CollectionUpdater::replay(
                    &self.segments,
                    op_num,
                    update.operation,
                    self.update_operation_lock.clone(),
                    self.update_tracker.clone(),
                    max_segment_size_bytes,
                )
            }) {
                Err(err @ CollectionError::ServiceError { error, backtrace }) => {
                    let path = self.path.display();

                    log::error!(
                        "Can't apply WAL operation: {error}, \
                         collection: {collection_id}, \
                         shard: {path}, \
                         op_num: {op_num}"
                    );

                    if let Some(backtrace) = &backtrace {
                        log::error!("Backtrace: {backtrace}");
                    }

                    return Err(err.clone());
                }
                Err(err @ CollectionError::OutOfMemory { .. }) => {
                    log::error!("{err}");
                    return Err(err.clone());
                }
                // Replay may start before the persisted state of some segments, so an update
                // to a point that a later operation deleted is expected to miss. Count these
                // and report once below, keeping the per-operation detail (incl. the point ID)
                // at debug level.
                Err(err) if err.is_missing_point() => {
                    log::debug!(
                        "Recovering shard {}: skipped WAL operation {op_num}: {err}",
                        self.path.display(),
                    );
                    skipped_missing_point_ops += 1;
                }
                Err(err @ CollectionError::NotFound { .. }) => log::warn!("{err}"),
                Err(err) => log::error!("{err}"),
                Ok(_) => (),
            }

            let op_elapsed = op_started.elapsed();
            if op_elapsed >= WAL_SLOW_OP_REPORT_THRESHOLD {
                log::warn!(
                    "Slow WAL operation during recovery: {op_name} took {op_elapsed:.2?}, \
                     collection: {collection_id}, \
                     op_num: {op_num}"
                );
            }

            // Update progress bar or show text progress every WAL_LOAD_REPORT_EVERY
            bar.inc(1);
            if !show_progress_bar && last_progress_report.elapsed() >= WAL_LOAD_REPORT_EVERY {
                let progress = bar.position();
                log::info!(
                    "{progress}/{} ({}%)",
                    wal_entries_to_replay,
                    (progress as f32 / wal_entries_to_replay as f32 * 100.0) as usize,
                );
                last_progress_report = Instant::now();
            }
        }

        {
            let segments = self.segments.read();

            // Force a flush after re-applying WAL operations, to ensure we maintain on-disk data
            // consistency, if we happened to only apply *past* operations to a segment with newer
            // version.
            segments.flush_all(FlushMode::Sync, true)?;
        }

        bar.finish();
        if skipped_missing_point_ops > 0 {
            log::info!(
                "Recovering shard {}: skipped {skipped_missing_point_ops} WAL operations on \
                 points that no longer exist",
                self.path.display(),
            );
        }
        if !show_progress_bar {
            log::info!(
                "Recovered collection {collection_id}: {wal_entries_to_replay}/{wal_entries_to_replay} (100%)"
            );
        }

        // The storage is expected to be consistent after WAL recovery
        #[cfg(feature = "data-consistency-check")]
        self.check_data_consistency()?;

        // Send remaining pending WAL elements to the update channel
        if to < last_wal_index {
            // The update worker applies these queued tail entries but discards their clock tags
            // (it deserializes only the operation), so advance the newest clocks here, exactly
            // like the synchronous replay above. These operations are durably in the WAL, which
            // is what the recovery point tracks; skipping them would let the recovery point
            // regress across a restart, and the first post-restart updates would then reuse
            // clock ticks that earlier WAL entries already carry for different operations.
            //
            // This tail is only ever non-empty under `prevent_unoptimized`: the
            // `op_num_upper_bound` gate above gives up on `applied_seq` otherwise, which makes
            // the synchronous replay exhaustive and leaves nothing to queue here.
            //
            // An unreadable entry is logged and skipped (its clock tag is lost, but its op_num is
            // still enqueued below): the worker re-reads it and tolerates the same failure by
            // log-and-skip, and failing the whole shard load here would turn a single bad tail
            // entry into a node that cannot start.
            //
            // Two passes because the `read_range` iterator borrows the WAL and is not `Send`,
            // so it cannot be held across the channel-send await below. The range end is
            // `last_wal_index` *exclusive*: it is one past the last entry (`first_index + len`).
            for entry in wal.read_range(to..last_wal_index) {
                match entry {
                    Ok((op_num, update)) => match update.clock_tag {
                        Some(clock_tag) => newest_clocks.advance_clock(clock_tag),
                        None => self.wal.tagged_from.lock().mark_untagged(op_num),
                    },
                    Err(err) => log::error!(
                        "Failed to read WAL tail entry during recovery of {}: {err}",
                        self.path.display(),
                    ),
                }
            }
            log::info!(
                "Loading remaining {} WAL entries from:{to} into update queue",
                last_wal_index - to
            );
            let update_sender = self.update_sender.load();
            for op_num in to..last_wal_index {
                update_sender
                    .send(UpdateSignal::Operation(OperationData {
                        op_num,
                        operation: None,
                        sender: None,
                        wait_for_deferred: false,
                        handoff: Handoff::unmeasured(reason(
                            "TODO use proper collection's hardware measurement",
                        )),
                    }))
                    .await?;
            }
        }

        Ok(())
    }

    /// Check data consistency for all segments
    ///
    /// Returns an error at the first inconsistent segment
    pub fn check_data_consistency(&self) -> CollectionResult<()> {
        log::info!("Checking data consistency for shard {:?}", self.path);
        let segments = self.segments.read();
        for (_idx, segment) in segments.iter() {
            match segment {
                LockedSegment::Original(raw_segment) => {
                    let segment_guard = raw_segment.read();
                    if let Err(err) = segment_guard.check_data_consistency() {
                        log::error!(
                            "Segment {:?} is inconsistent: {}",
                            segment_guard.segment_path,
                            err
                        );
                        return Err(err.into());
                    }
                }
                LockedSegment::Proxy(_) => {
                    return Err(CollectionError::service_error(
                        "Proxy segment found in check_data_consistency",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Apply shard's strict mode configuration update
    /// - Update read and write rate limiters
    ///
    /// The new strict-mode config is passed in explicitly rather than read from
    /// `self.collection_config` so the caller can apply rate-limiter changes
    /// before publishing the new config to readers of `self.collection_config`.
    /// That order ensures `info()` never reports the new strict-mode state
    /// while the rate limiters are still on the old one.
    pub fn on_strict_mode_config_update(&mut self, new_strict_mode: &StrictModeConfig) {
        let strict_mode = Some(new_strict_mode).filter(|cfg| cfg.enabled == Some(true));

        let read_rate_limit_per_min = strict_mode.and_then(|cfg| cfg.read_rate_limit);
        let write_rate_limit_per_min = strict_mode.and_then(|cfg| cfg.write_rate_limit);

        self.read_rate_limiter = read_rate_limit_per_min
            .map(RateLimiter::new_per_minute)
            .map(ParkingMutex::new);
        self.write_rate_limiter = write_rate_limit_per_min
            .map(RateLimiter::new_per_minute)
            .map(ParkingMutex::new);
    }

    pub async fn estimate_cardinality<'a>(
        &'a self,
        filter: Option<&'a Filter>,
    ) -> CollectionResult<CardinalityEstimation> {
        let segments = self.segments.clone();
        let handoff = ambient::current();
        // clone filter for spawning task
        let filter = filter.cloned();
        let cardinality = tokio::task::spawn_blocking(move || -> OperationResult<_> {
            let _scope = handoff.enter_guard();
            // Collect the segments first so we don't lock the segment holder during the operations.
            let segments = segments
                .read()
                .iter()
                .map(|i| i.1.clone())
                .collect::<Vec<_>>();

            segments
                .into_iter()
                .map(|segment| {
                    segment
                        .get()
                        .read() // blocking sync lock
                        .estimate_point_count(filter.as_ref())
                })
                .process_results(|iter| iter.merge_independent())
        });
        let cardinality = AbortOnDropHandle::new(cardinality).await??;
        Ok(cardinality)
    }

    pub async fn count_filtered<'a>(
        &'a self,
        filter: Option<&'a Filter>,
        runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<usize> {
        let segments = self.segments.clone();
        SegmentsSearcher::count_filtered(
            segments,
            filter,
            runtime_handle,
            timeout,
            deferred_behavior,
        )
        .await
    }

    // Perform an operation using the shards segments.
    // This doesn't lock the SegmentHolder during the operation.
    // The function also allows to specify which type of segments to iterate over.
    // `appendable_only` iterates over both non-appendable and appendable segments if `false`
    // and over appendable segments only if `true`.
    fn do_with_segments<R, F>(&self, mut f: F) -> AbortOnDropHandle<R>
    where
        R: Send + 'static,
        F: FnMut(&[LockedSegment]) -> R + Send + 'static,
    {
        let segments_holder = self.segments.clone();

        let handle = tokio::task::spawn_blocking(move || {
            // Collect the segments first so we don't lock the segment holder during the operation `f`.
            let segments: Vec<_> = segments_holder
                .read()
                .iter()
                .map(|(_, segment)| segment.clone())
                .collect();

            f(&segments)
        });

        AbortOnDropHandle::new(handle)
    }

    pub async fn local_update_queue_info(&self) -> ShardUpdateQueueInfo {
        let prevent_unoptimized = self
            .effective_optimizers_config
            .prevent_unoptimized
            .unwrap_or(false);

        let deferred_point_count = if prevent_unoptimized {
            let deferred_point_count = self
                .do_with_segments(|segments| {
                    segments
                        .iter()
                        .map(|segment| segment.get().read().deferred_point_count())
                        .sum::<usize>()
                })
                .await;

            if let Err(err) = &deferred_point_count {
                log::warn!("Failed to get deferred point counts: {err:?}");
            }

            deferred_point_count.ok()
        } else {
            None
        };

        ShardUpdateQueueInfo {
            length: self.update_queue_length(),
            op_num: self.applied_seq_handler.op_num().map(|s| s as usize),
            deferred_points: deferred_point_count,
        }
    }

    /// Whether an optimizer error is recorded on this shard. Recreating optimizers clears it.
    pub async fn has_optimizer_errors(&self) -> bool {
        let segments = self.segments.clone();
        let handle =
            tokio::task::spawn_blocking(move || segments.read().optimizer_errors.is_some());
        // If we can't tell, report an error so callers fall back to recreating optimizers
        AbortOnDropHandle::new(handle).await.unwrap_or(true)
    }

    pub async fn local_shard_status(&self) -> (ShardStatus, OptimizersStatus) {
        {
            let segments = self.segments.clone();

            let has_errored_optimizers = tokio::task::spawn_blocking(move || {
                let segments = segments.read(); // blocking sync lock
                // Red status on failed operation or optimizer error
                if !segments.failed_operation.is_empty() || segments.optimizer_errors.is_some() {
                    let optimizer_status = segments
                        .optimizer_errors
                        .as_ref()
                        .map_or(OptimizersStatus::Ok, |err| {
                            OptimizersStatus::Error(err.clone())
                        });
                    return Some((ShardStatus::Red, optimizer_status));
                }

                // Yellow status if we have a special segment, indicates a proxy segment used during optimization
                // TODO: snapshotting also creates temp proxy segments. should differentiate.
                let has_special_segment = segments
                    .iter()
                    .map(|(_, segment)| segment.get().read().segment_type())
                    .any(|segment_type| segment_type == SegmentType::Special);
                if has_special_segment {
                    Some((ShardStatus::Yellow, OptimizersStatus::Ok))
                } else {
                    None
                }
            });
            let has_errored_optimizers = AbortOnDropHandle::new(has_errored_optimizers).await;

            match has_errored_optimizers {
                Err(err) => log::error!("Failed to get local_shard_status: {err}"),
                Ok(Some(to_report)) => return to_report,
                Ok(None) => (), // no early error to report
            }
        }

        // Yellow or grey status if there are pending optimizations
        // Grey if optimizers were not triggered yet after restart,
        // we don't automatically trigger them to prevent a crash loop
        let (has_triggered_any_optimizers, has_suboptimal_optimizers) = self
            .update_handler
            .lock()
            .await
            .check_optimizer_conditions();
        if has_suboptimal_optimizers {
            let status = if has_triggered_any_optimizers {
                ShardStatus::Yellow
            } else {
                ShardStatus::Grey
            };
            return (status, OptimizersStatus::Ok);
        }

        // Green status because everything is fine
        (ShardStatus::Green, OptimizersStatus::Ok)
    }

    pub async fn memory_report(&self) -> CollectionResult<CollectionMemoryReport> {
        let segments = self.segments.clone();
        tokio::task::spawn_blocking(move || {
            // Collect metadata while the segments are stable, then release all
            // segment locks before issuing page-cache probes.
            let segment_reports = {
                let segments_read = segments.read();
                let mut reports = Vec::new();
                for (_id, locked_segment) in segments_read.iter() {
                    collect_segment_memory_metadata(locked_segment, &mut reports);
                }
                reports
            };

            Ok(crate::common::memory_reporter::report_from_segments(
                segment_reports,
            ))
        })
        .await
        .map_err(|e| CollectionError::service_error(format!("Memory report task failed: {e}")))?
    }

    pub async fn local_shard_info(&self) -> ShardInfoInternal {
        let collection_config = self.collection_config.read().await.clone();

        let segment_info = self
            .do_with_segments(|segments| {
                let mut schema: HashMap<PayloadKeyType, PayloadIndexInfo> = Default::default();
                let mut indexed_vectors_count = 0;
                let mut points_count = 0;
                let mut segments_count = 0;

                for segment in segments {
                    segments_count += 1;

                    let segment_info = segment.get().read().info()?;

                    indexed_vectors_count += segment_info.num_indexed_vectors;
                    points_count += segment_info.num_points;
                    for (key, val) in segment_info.index_schema {
                        schema
                            .entry(key)
                            .and_modify(|entry| entry.points += val.points)
                            .or_insert(val);
                    }
                }
                OperationResult::Ok((schema, indexed_vectors_count, points_count, segments_count))
            })
            .await;

        // Flatten the join error and the per-segment info error into one.
        let segment_info = segment_info
            .map_err(CollectionError::from)
            .and_then(|info| info.map_err(CollectionError::from));

        if let Err(err) = &segment_info {
            log::error!("Failed to get local shard info: {err}");
        }

        let (schema, indexed_vectors_count, points_count, segments_count) =
            segment_info.unwrap_or_default();

        let (status, optimizer_status) = self.local_shard_status().await;

        let update_queue = self.local_update_queue_info().await;

        ShardInfoInternal {
            status,
            optimizer_status,
            indexed_vectors_count,
            points_count,
            segments_count,
            config: collection_config,
            payload_schema: schema,
            update_queue,
        }
    }

    pub fn update_tracker(&self) -> &UpdateTracker {
        &self.update_tracker
    }

    pub fn optimizers_log(&self) -> Arc<ParkingMutex<TrackerLog>> {
        Arc::clone(&self.optimizers_log)
    }

    /// Call [`plan_optimizations`] and return summary.
    pub fn optimizations(&self) -> LocalShardOptimizations {
        let segments = self.segments.read();

        let mut remaining: HashMap<_, _> = segments.iter_original().collect();
        let scheduled = plan_optimizations(&segments, &self.optimizers.load());
        let queued = scheduled
            .into_iter()
            .map(|(optimizer, segment_ids)| PendingOptimization {
                optimizer: optimizer.name().to_string(),
                segments: segment_ids
                    .into_iter()
                    .filter_map(|segment_id| {
                        let segment = remaining.remove(&segment_id)?.read();
                        Some(OptimizationSegmentInfo {
                            uuid: segment.uuid,
                            points_count: segment.available_point_count(),
                        })
                    })
                    .collect(),
            })
            .collect();

        LocalShardOptimizations {
            queued,
            idle_segments: remaining
                .into_values()
                .map(|segment| {
                    let segment = segment.read();
                    OptimizationSegmentInfo {
                        uuid: segment.uuid,
                        points_count: segment.available_point_count(),
                    }
                })
                .collect(),
        }
    }

    /// Get the recovery point for the current shard
    ///
    /// This is sourced from the last seen clocks from other nodes that we know about.
    pub async fn recovery_point(&self) -> RecoveryPoint {
        self.wal.recovery_point().await
    }

    /// How many records a WAL delta scan can read backwards from the end of the current shard's
    /// WAL, see [`RecoverableWal::tagged_records`]
    pub async fn tagged_records(&self) -> u64 {
        self.wal.tagged_records().await
    }

    /// Take snapshot of newest clocks, if not snapshotted already
    ///
    /// Also immediately persists clocks to disk.
    pub async fn take_newest_clocks_snapshot(&self) -> CollectionResult<()> {
        let changed = self.wal.take_newest_clocks_snapshot().await;

        // When taking clocks snapshot, persist changes immediately
        if changed {
            self.update_handler
                .lock()
                .await
                .store_clocks_if_changed()
                .await?;
        }

        Ok(())
    }

    /// Clear any snapshot of newest clocks
    ///
    /// Also immediately persists clocks to disk.
    pub async fn clear_newest_clocks_snapshot(&self) -> CollectionResult<()> {
        let changed = self.wal.clear_newest_clocks_snapshot().await;

        // When clearing clocks snapshot, persist changes immediately
        if changed {
            self.update_handler
                .lock()
                .await
                .store_clocks_if_changed()
                .await?;
        }

        Ok(())
    }

    /// Update the cutoff point on the current shard
    ///
    /// This also updates the highest seen clocks.
    pub async fn update_cutoff(&self, cutoff: &RecoveryPoint) {
        self.wal.update_cutoff(cutoff).await
    }

    /// Get the last N entries from the WAL
    ///
    /// Returns a vector of (sequence_number, operation) tuples, newest first.
    pub async fn get_wal_entries(
        &self,
        count: u64,
    ) -> CollectionResult<Vec<(SeqNumberType, OperationWithClockTag)>> {
        let wal = self.wal.wal.lock().await;

        if wal.len(true) == 0 {
            return Ok(Vec::new());
        }

        let count = cmp::min(count, wal.len(true));

        let end = wal.last_index();
        let start = end.saturating_sub(count);

        wal.read_range(start..end + 1)
            .rev()
            .collect::<shard::wal::Result<Vec<_>>>()
            .map_err(|e| CollectionError::service_error(format!("Failed to read WAL entries: {e}")))
    }

    /// Check if the read rate limiter allows the operation to proceed
    /// - context: the context of the operation to add on the error message
    /// - cost_fn: the cost of the operation called lazily
    ///
    /// Returns an error if the rate limit is exceeded.
    fn check_read_rate_limiter<F>(&self, context: &str, cost_fn: F) -> CollectionResult<()>
    where
        F: FnOnce() -> usize,
    {
        // Do not rate limit internal operation tagged with disposable measurement
        if !hw::is_measured() {
            return Ok(());
        }
        if let Some(rate_limiter) = &self.read_rate_limiter {
            let cost = cost_fn();
            rate_limiter
                .lock()
                .try_consume(cost as f64)
                .map_err(|err| {
                    log::debug!("Read rate limit error on {context} with {err:?}");
                    CollectionError::rate_limit_error(err, cost, RateLimiterKind::Read)
                })?;
        }
        Ok(())
    }

    /// Check if the write rate limiter allows the operation to proceed.
    ///
    /// Mirrors `check_read_rate_limiter` but for writes; the cost is computed
    /// lazily via `cost_fn` (which may be async, e.g. cardinality estimates).
    /// Returns an error if the rate limit is exceeded.
    pub(crate) async fn check_write_rate_limiter<F>(&self, cost_fn: F) -> CollectionResult<()>
    where
        F: AsyncFnOnce() -> usize,
    {
        // Do not rate limit internal operation tagged with disposable measurement
        if !hw::is_measured() {
            return Ok(());
        }
        if let Some(rate_limiter) = &self.write_rate_limiter {
            let cost = cost_fn().await;
            rate_limiter
                .lock()
                .try_consume(cost as f64)
                .map_err(|err| {
                    CollectionError::rate_limit_error(err, cost, RateLimiterKind::Write)
                })?;
        }
        Ok(())
    }

    // Returns configured default search timeout if timeout is None
    fn timeout_or_default_search_timeout(&self, timeout: Option<Duration>) -> Duration {
        timeout.unwrap_or(self.shared_storage_config.search_timeout)
    }

    /// Estimate pending operations count in the channel.
    fn update_queue_length(&self) -> usize {
        let update_sender = self.update_sender.load();
        // `Sender::capacity` is returns available slots in the channel regarding tokio docs.
        // To calculate pending operations we need to subtract it from the max capacity,
        // which is the total capacity defined while creating the channel.
        update_sender
            .max_capacity()
            .saturating_sub(update_sender.capacity())
    }

    /// Send plunger operation
    ///
    /// Returns oneshot channel receiver that will be notified once the plunger operation is
    /// processed.
    pub async fn plunge_async(&self) -> CollectionResult<oneshot::Receiver<()>> {
        let (tx, rx) = oneshot::channel();

        let plunger = UpdateSignal::Plunger(tx);
        self.update_sender.load().send(plunger).await?;

        Ok(rx)
    }
}

/// Return value of [`LocalShard::optimizations`].
pub struct LocalShardOptimizations {
    pub queued: Vec<PendingOptimization>,
    pub idle_segments: Vec<OptimizationSegmentInfo>,
}

fn deduplicate_points_async(
    holder: &SegmentHolder,
) -> impl Future<Output = CollectionResult<usize>> + 'static {
    let mut tasks: FuturesUnordered<_> = holder
        .deduplicate_points_tasks()
        .into_iter()
        .map(tokio::task::spawn_blocking)
        .map(AbortOnDropHandle::new)
        .collect();

    async move {
        let mut total_removed_points = 0;

        while let Some(res) = tasks.next().await {
            let removed_points = res
                .map_err(|join_err| {
                    CollectionError::service_error(format!(
                        "failed to deduplicate points: {join_err}"
                    ))
                })?
                .map_err(|dedup_err| {
                    CollectionError::service_error(format!(
                        "failed to deduplicate points: {dedup_err}"
                    ))
                })?;

            total_removed_points += removed_points;
        }

        Ok(total_removed_points)
    }
}

/// Convenience struct for combining clock maps belonging to a shard
///
/// Holds a clock map for tracking the highest clocks and the cutoff clocks, and the first WAL
/// record from which every record has a clock tag.
#[derive(Clone, Debug, Default)]
pub struct LocalShardClocks {
    newest_clocks: Arc<Mutex<ClockMap>>,
    oldest_clocks: Arc<Mutex<ClockMap>>,
    tagged_from: Arc<ParkingMutex<TaggedFrom>>,
}

impl LocalShardClocks {
    fn new(newest_clocks: ClockMap, oldest_clocks: ClockMap, tagged_from: TaggedFrom) -> Self {
        Self {
            newest_clocks: Arc::new(Mutex::new(newest_clocks)),
            oldest_clocks: Arc::new(Mutex::new(oldest_clocks)),
            tagged_from: Arc::new(ParkingMutex::new(tagged_from)),
        }
    }

    /// Load clock maps and [`TaggedFrom`] from disk
    ///
    /// `first_read_record` is the first WAL record the shard reads on load, see
    /// [`TaggedFrom::load_or_new`].
    pub fn load(shard_path: &Path, first_read_record: u64) -> CollectionResult<Self> {
        let newest_clocks = ClockMap::load_or_default(&Self::newest_clocks_path(shard_path))?;
        let oldest_clocks = ClockMap::load_or_default(&Self::oldest_clocks_path(shard_path))?;
        let tagged_from = TaggedFrom::load_or_new(&Self::wal_path(shard_path), first_read_record)?;
        Ok(Self::new(newest_clocks, oldest_clocks, tagged_from))
    }

    /// Persist clock maps and [`TaggedFrom`] to disk
    ///
    /// Must run before acknowledging the WAL, see [`TaggedFrom`].
    pub fn store_if_changed(&self, shard_path: &Path) -> CollectionResult<()> {
        self.oldest_clocks
            .blocking_lock()
            .store_if_changed(&Self::oldest_clocks_path(shard_path))?;

        self.newest_clocks
            .blocking_lock()
            .store_if_changed(&Self::newest_clocks_path(shard_path))?;

        self.tagged_from
            .lock()
            .store_if_changed(&Self::wal_path(shard_path))?;

        Ok(())
    }

    /// Put clock data from the disk into an archive.
    pub fn archive_data(from: &Path, tar: &tar_ext::BuilderExt) -> CollectionResult<()> {
        let newest_clocks_from = Self::newest_clocks_path(from);
        let oldest_clocks_from = Self::oldest_clocks_path(from);

        if newest_clocks_from.exists() {
            tar.blocking_append_file(&newest_clocks_from, Path::new(NEWEST_CLOCKS_PATH))?;
        }

        if oldest_clocks_from.exists() {
            tar.blocking_append_file(&oldest_clocks_from, Path::new(OLDEST_CLOCKS_PATH))?;
        }

        Ok(())
    }

    /// Put the given clock maps into an archive.
    ///
    /// Unlike [`Self::archive_data`], which copies the persisted clock files from disk, this
    /// serializes the provided clock maps directly into the archive. It is used for snapshots that
    /// exclude the WAL (such as shard transfer): the persisted clocks track the WAL write position
    /// and may be ahead of the snapshotted segment data, and without a WAL the recovered shard
    /// cannot replay operations to catch up. The caller is responsible for providing clock maps that
    /// the snapshot's segment data is guaranteed to include.
    pub fn archive_data_from(
        newest_clocks: &ClockMap,
        oldest_clocks: &ClockMap,
        tar: &tar_ext::BuilderExt,
    ) -> CollectionResult<()> {
        let newest_clocks_data = serde_json::to_vec(newest_clocks).map_err(|err| {
            CollectionError::service_error(format!("Failed to serialize newest clock map: {err}"))
        })?;
        tar.blocking_append_data(&newest_clocks_data, Path::new(NEWEST_CLOCKS_PATH))?;

        let oldest_clocks_data = serde_json::to_vec(oldest_clocks).map_err(|err| {
            CollectionError::service_error(format!("Failed to serialize oldest clock map: {err}"))
        })?;
        tar.blocking_append_data(&oldest_clocks_data, Path::new(OLDEST_CLOCKS_PATH))?;

        Ok(())
    }

    fn newest_clocks_path(shard_path: &Path) -> PathBuf {
        shard::files::newest_clocks_path(shard_path)
    }

    fn oldest_clocks_path(shard_path: &Path) -> PathBuf {
        shard::files::oldest_clocks_path(shard_path)
    }

    /// [`TaggedFrom`] is persisted in the WAL directory, see there
    fn wal_path(shard_path: &Path) -> PathBuf {
        shard::files::wal_path(shard_path)
    }
}

/// Build a list of desired vector names from collection params for segment reconciliation.
fn desired_vector_names_from_config(
    params: &crate::config::CollectionParams,
) -> Vec<(
    segment::types::VectorNameBuf,
    segment::data_types::vector_name_config::VectorNameConfig,
)> {
    use segment::data_types::vector_name_config::{
        DenseVectorConfig, SparseVectorConfig, VectorNameConfig,
    };

    let mut desired = Vec::new();

    for (name, vp) in params.vectors.params_iter() {
        desired.push((
            name.to_owned(),
            VectorNameConfig::dense(DenseVectorConfig {
                size: vp.size.get() as usize,
                distance: vp.distance,
                multivector_config: vp.multivector_config,
                datatype: vp.datatype.map(segment::types::VectorStorageDatatype::from),
            }),
        ));
    }

    if let Some(sparse) = &params.sparse_vectors {
        for (name, sp) in sparse {
            desired.push((
                name.clone(),
                VectorNameConfig::sparse(SparseVectorConfig {
                    modifier: sp.modifier,
                    datatype: sp
                        .index
                        .as_ref()
                        .and_then(|idx| idx.datatype)
                        .map(segment::types::VectorStorageDatatype::from),
                }),
            ));
        }
    }
    desired
}

/// Recursively collect memory metadata from a `LockedSegment`.
///
/// For `Original` segments, collects directly.
/// For `Proxy` segments, collects from the wrapped segment
/// (which is the real data holder during optimization).
fn collect_segment_memory_metadata(
    locked_segment: &LockedSegment,
    reports: &mut Vec<segment::segment::memory::SegmentMemoryReport>,
) {
    match locked_segment {
        LockedSegment::Original(segment) => {
            let segment_guard = segment.read();
            reports.push(segment_guard.memory_report());
        }
        LockedSegment::Proxy(proxy) => {
            let proxy_guard = proxy.read();
            collect_segment_memory_metadata(&proxy_guard.wrapped_segment, reports);
        }
    }
}

// Speeds up compilation of the `qdrant` binary, see `common::impl_send_sync_checked`.
common::impl_send_sync_checked!(LocalShard {
    collection_name,
    segments,
    collection_config,
    shared_storage_config,
    payload_index_schema,
    wal,
    update_handler,
    update_sender,
    update_tracker,
    update_lock,
    path,
    optimizers,
    optimizers_log,
    total_optimized_points,
    search_runtime,
    disk_usage_watcher,
    read_rate_limiter,
    write_rate_limiter,
    is_gracefully_stopped,
    update_operation_lock,
    applied_seq_handler,
    effective_optimizers_config,
    generations,
});
