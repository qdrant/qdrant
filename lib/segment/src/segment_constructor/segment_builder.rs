use std::borrow::Cow;
use std::cmp;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ahash::AHasher;
use atomic_refcell::AtomicRefCell;
use bitvec::macros::internal::funty::Integral;
use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::reason::reason;
use common::small_uint::U24;
use common::storage_version::StorageVersion;
use common::types::{DeferredBehavior, PointOffsetType};
use common::universal_io::MmapFs;
use fs_err as fs;
use itertools::Itertools;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng as _};
use tempfile::TempDir;
use uuid::Uuid;

use super::{
    create_mutable_id_tracker, create_payload_storage, create_sparse_vector_storage,
    get_payload_index_path, get_vector_index_path, get_vector_storage_path,
    open_or_create_sparse_vector_index, open_vector_storage,
};
use crate::common::error_logging::LogError;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::entry::entry_point::StorageSegmentEntry as _;
use crate::id_tracker::compressed::compressed_point_mappings::CompressedPointMappings;
use crate::id_tracker::disk_id_tracker::DiskIdTracker;
use crate::id_tracker::immutable_id_tracker::ImmutableIdTracker;
use crate::id_tracker::in_memory_id_tracker::InMemoryIdTracker;
use crate::id_tracker::{IdTracker, IdTrackerEnum, IdTrackerRead, for_each_unique_point};
use crate::index::field_index::FieldIndex;
use crate::index::sparse_index::sparse_vector_index::SparseVectorIndexOpenArgs;
use crate::index::struct_payload_index::{IndexLoadMode, StorageType, StructPayloadIndex};
use crate::index::{PayloadIndex, PayloadIndexRead, VectorIndexEnum};
use crate::payload_storage::payload_storage_enum::PayloadStorageEnum;
use crate::payload_storage::{PayloadStorage, PayloadStorageRead};
use crate::segment::{Segment, SegmentVersion};
use crate::segment_constructor::batched_reader::{PointData, merge_from};
use crate::segment_constructor::cache_after_build::CacheAfterBuild;
use crate::segment_constructor::{
    VectorIndexBuildArgs, VectorIndexOpenArgs, build_vector_index, load_segment,
};
use crate::types::{
    CompactExtendedPointId, ExtendedPointId, HnswGlobalConfig, Indexes, Memory, PayloadFieldSchema,
    PayloadKeyType, QuantizationConfig, SegmentConfig, SegmentState, SeqNumberType, VectorNameBuf,
    VectorStorageType,
};
use crate::utils::mem::total_memory_bytes;
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use crate::vector_storage::{VectorStorage, VectorStorageEnum, VectorStorageRead, graph_inline};

/// Seed of the random number generator of the index builds. Fixed, so that building the same
/// segment again gives the same graph wherever the builder is deterministic, as PiPNN is.
pub const INDEX_BUILD_SEED: u64 = 42;

/// Structure for constructing segment out of several other segments
pub struct SegmentBuilder {
    version: SeqNumberType,
    id_tracker: IdTrackerEnum,
    payload_storage: PayloadStorageEnum,
    vector_data: HashMap<VectorNameBuf, VectorData>,
    segment_config: SegmentConfig,
    hnsw_global_config: HnswGlobalConfig,
    feature_flags: FeatureFlags,

    // The temporary segment directory
    temp_dir: TempDir,
    indexed_fields: HashMap<PayloadKeyType, PayloadFieldSchema>,

    // Payload key to defragment data to
    defragment_keys: Vec<PayloadKeyType>,

    // Vector names that currently exist in the live collection schema. Used to decide what to do
    // with a source vector name that is absent from this builder's (frozen) target schema:
    // - present here (or `None`, i.e. unknown) => cancel the merge (the CreateVectorName race);
    // - absent here => a previously deleted vector whose data still lingers in older segment
    //   files, safe to prune. See the merge loop in `update`.
    live_vector_names: Option<HashSet<VectorNameBuf>>,

    cache_after_build: CacheAfterBuild,
}

struct VectorData {
    vector_storage: VectorStorageEnum,
    old_indices: Vec<Arc<AtomicRefCell<VectorIndexEnum>>>,
}

impl SegmentBuilder {
    pub fn new(
        temp_dir: &Path,
        segment_config: &SegmentConfig,
        hnsw_global_config: &HnswGlobalConfig,
        feature_flags: FeatureFlags,
    ) -> OperationResult<Self> {
        let temp_dir = create_temp_dir(temp_dir)?;

        let id_tracker = if segment_config.is_appendable() {
            // Deferred state is applied when the freshly built segment is reloaded
            // via `load_segment`. The transient builder tracker doesn't need it.
            IdTrackerEnum::MutableIdTracker(create_mutable_id_tracker(temp_dir.path(), None)?)
        } else {
            IdTrackerEnum::InMemoryIdTracker(InMemoryIdTracker::new())
        };

        // A segment being built is thrown away on a crash, and durably flushed before it is
        // loaded, so its storages don't need a journal to repair torn writes
        let mut payload_storage = create_payload_storage(temp_dir.path(), segment_config)?;
        payload_storage.disable_journal();

        let mut vector_data = HashMap::new();

        for (vector_name, vector_config) in &segment_config.vector_data {
            let vector_storage_path = get_vector_storage_path(temp_dir.path(), vector_name);
            let vector_index_path = get_vector_index_path(temp_dir.path(), vector_name);
            let vector_storage =
                open_vector_storage(vector_config, &vector_storage_path, &vector_index_path)?;

            vector_data.insert(
                vector_name.to_owned(),
                VectorData {
                    vector_storage,
                    old_indices: Vec::new(),
                },
            );
        }

        for (vector_name, sparse_vector_config) in &segment_config.sparse_vector_data {
            let vector_storage_path = get_vector_storage_path(temp_dir.path(), vector_name);

            let mut vector_storage = create_sparse_vector_storage(
                &vector_storage_path,
                &sparse_vector_config.storage_type,
            )?;
            if let VectorStorageEnum::SparseMmap(storage) = &mut vector_storage {
                storage.disable_journal();
            }

            vector_data.insert(
                vector_name.to_owned(),
                VectorData {
                    vector_storage,
                    old_indices: Vec::new(),
                },
            );
        }

        Ok(SegmentBuilder {
            version: Default::default(), // default version is 0
            id_tracker,
            payload_storage,
            vector_data,
            segment_config: segment_config.clone(),
            hnsw_global_config: hnsw_global_config.clone(),
            feature_flags,
            temp_dir,
            indexed_fields: Default::default(),
            defragment_keys: vec![],
            cache_after_build: CacheAfterBuild::Drop,
            live_vector_names: None,
        })
    }

    pub fn set_defragment_keys(&mut self, keys: Vec<PayloadKeyType>) {
        self.defragment_keys = keys;
    }

    /// Set the vector names that currently exist in the live collection schema.
    ///
    /// When set, [`SegmentBuilder::update`] prunes (rather than rejects) source vector names that
    /// are absent from both the target schema and this set, i.e. vectors that were deleted from the
    /// collection but whose data still lingers in older segment files. Source vector names that are
    /// still present in the live schema keep cancelling the merge, since those signal the
    /// CreateVectorName-vs-optimizer race rather than a genuine deletion. When unset, every
    /// source-superset mismatch cancels (the conservative default).
    pub fn set_live_vector_names(&mut self, names: HashSet<VectorNameBuf>) {
        self.live_vector_names = Some(names);
    }

    pub fn set_cache_after_build(&mut self, cache_after_build: CacheAfterBuild) {
        self.cache_after_build = cache_after_build;
    }

    pub fn remove_indexed_field(&mut self, field: &PayloadKeyType) {
        self.indexed_fields.remove(field);
    }

    pub fn remove_index_field_if_incompatible(
        &mut self,
        field: &PayloadKeyType,
        schema: &PayloadFieldSchema,
    ) {
        if let Some(existing_schema) = self.indexed_fields.get(field)
            && existing_schema != schema
        {
            self.indexed_fields.remove(field);
        }
    }

    pub fn add_indexed_field(&mut self, field: PayloadKeyType, schema: PayloadFieldSchema) {
        self.indexed_fields.insert(field, schema);
    }

    /// Replaces the indexes gathered from the source segments.
    pub fn set_indexed_fields(&mut self, fields: HashMap<PayloadKeyType, PayloadFieldSchema>) {
        self.indexed_fields = fields;
    }

    /// Get ordering value from the payload index
    ///
    /// Ordering value is used to sort points to keep points with the same payload together
    /// Under the assumption that points are queried together, this will reduce the number of
    /// random disk reads.
    ///
    /// Note: This value doesn't guarantee strict ordering in ambiguous cases.
    ///       It should only be used in optimization purposes, not for correctness.
    fn _get_ordering_value(
        internal_id: PointOffsetType,
        indices: &[FieldIndex],
    ) -> OperationResult<u64> {
        let mut ordering = 0;
        for payload_index in indices {
            match payload_index {
                FieldIndex::IntMapIndex(index) => {
                    if let Some(numbers) = index.get_values(internal_id)? {
                        for number in numbers {
                            ordering = ordering.wrapping_add(*number as u64);
                        }
                    }
                    break;
                }
                FieldIndex::KeywordIndex(index) => {
                    if let Some(keywords) = index.get_values(internal_id)? {
                        for keyword in keywords {
                            let mut hasher = AHasher::default();
                            keyword.hash(&mut hasher);
                            ordering = ordering.wrapping_add(hasher.finish());
                        }
                    }
                    break;
                }
                FieldIndex::IntIndex(index) => {
                    if let Some(numbers) = index.get_values(internal_id)? {
                        for number in numbers {
                            ordering = ordering.wrapping_add(number as u64);
                        }
                    }
                    break;
                }
                FieldIndex::FloatIndex(index) => {
                    if let Some(numbers) = index.get_values(internal_id)? {
                        for number in numbers {
                            // Bit-level conversion of f64 to u64 preserves ordering
                            // (for positive numbers)
                            //
                            // 0.001 -> 4562254508917369340
                            // 0.01  -> 4576918229304087675
                            // 0.05  -> 4587366580439587226
                            // 0.1   -> 4591870180066957722
                            // 1     -> 4607182418800017408
                            // 2     -> 4611686018427387904
                            // 10    -> 4621819117588971520
                            ordering = ordering.wrapping_add(number.to_bits());
                        }
                    }
                    break;
                }
                FieldIndex::DatetimeIndex(index) => {
                    if let Some(dates) = index.get_values(internal_id)? {
                        for date in dates {
                            ordering = ordering.wrapping_add(date as u64);
                        }
                    }
                    break;
                }
                FieldIndex::UuidMapIndex(index) => {
                    if let Some(ids) = index.get_values(internal_id)? {
                        uuid_hash(&mut ordering, ids.map(Cow::into_owned));
                    }
                    break;
                }
                FieldIndex::UuidIndex(index) => {
                    if let Some(ids) = index.get_values(internal_id)? {
                        uuid_hash(&mut ordering, ids);
                    }
                    break;
                }
                FieldIndex::GeoIndex(_) => {}
                FieldIndex::FullTextIndex(_) => {}
                FieldIndex::BoolIndex(_) => {}
                FieldIndex::NullIndex(_) => {}
                // Values are keyed by elements, not points
                FieldIndex::Nested(_) => {}
            }
        }
        Ok(ordering)
    }

    /// Update current segment builder with all (not deleted) vectors and payload from `segments`.
    /// Also defragments if the `defragment_key` is set.
    /// However only points in the same call get defragmented and grouped together.
    /// Therefore this function should only be called once, unless this behavior is desired.
    ///
    /// # Result
    ///
    /// * `bool` - if `true` - data successfully added, if `false` - process was interrupted
    ///
    pub fn update(&mut self, segments: &[&Segment], stopped: &AtomicBool) -> OperationResult<bool> {
        if segments.is_empty() {
            return Ok(true);
        }

        if segments.len() > U24::MAX as usize {
            return Err(OperationError::service_error("Too many segments to update"));
        }

        let locked_id_trackers = segments.iter().map(|s| s.id_tracker.borrow()).collect_vec();
        let max_point_count = locked_id_trackers
            .iter()
            .map(|id_tracker| id_tracker.available_point_count())
            .max();
        let mut points_to_insert = Vec::with_capacity(max_point_count.unwrap_or_default());
        for_each_unique_point(locked_id_trackers.iter().map(|i| i.deref()), |item| {
            points_to_insert.push(PointData {
                external_id: CompactExtendedPointId::from(item.external_id),
                segment_index: U24::new_wrapped(item.tracker_index as u32),
                internal_id: item.internal_id,
                version: item.version,
                ordering: 0,
            });
        });
        drop(locked_id_trackers);

        let payloads: Vec<_> = segments.iter().map(|i| i.payload_index.borrow()).collect();

        for defragment_key in &self.defragment_keys {
            for point_data in &mut points_to_insert {
                let Some(payload_indices) = payloads[point_data.segment_index.get() as usize]
                    .field_indexes
                    .get(defragment_key)
                else {
                    continue;
                };

                point_data.ordering = point_data.ordering.wrapping_add(Self::_get_ordering_value(
                    point_data.internal_id,
                    payload_indices,
                )?);
            }
        }

        if !self.defragment_keys.is_empty() {
            // Group by defrag key, keeping external-id order within each group.
            // External ids are unique after dedup, so this is a total order.
            points_to_insert.sort_unstable_by_key(|i| (i.ordering, i.external_id));
        }

        let src_segment_max_version = segments.iter().map(|i| i.version()).max().unwrap();
        self.version = cmp::max(self.version, src_segment_max_version);

        let vector_storages: Vec<_> = segments.iter().map(|i| &i.vector_data).collect();

        // The merge loop below iterates `self.vector_data` (target), so any vector name present on
        // a source segment but absent from the target schema is silently dropped. Whether that drop
        // is correct depends on *why* the source carries a name the target lacks:
        //
        // - DeleteVectorName: the name was removed from the collection schema, but its data still
        //   lives in older segment files. Pruning it on rebuild is the desired recovery.
        // - CreateVectorName-vs-optimizer race: an optimizer launched with a pre-`CreateVectorName(V)`
        //   config observes sources that gained V mid-flight. Dropping V here would emit a merged
        //   segment without V at version >= V_opnum and break the next optimization round (whose
        //   refreshed config has V). This must be cancelled and retried.
        //
        // We tell the two apart with the live collection schema (`live_vector_names`), which is
        // authoritative because the schema is persisted before the op is applied to segments: a
        // deleted name is gone from the live schema, a freshly created one is present. When the live
        // schema is unknown (`None`) we conservatively cancel.
        //
        // Cancel via `Cancelled` rather than `ServiceError` so the optimization worker treats it as
        // a recoverable cancellation (logged at debug, tracker marked Cancelled, no shard-level
        // optimizer_errors, no RED status); the retry under the refreshed config merges cleanly.
        for vector_storage in &vector_storages {
            for source_vector_name in vector_storage.keys() {
                if self.vector_data.contains_key(source_vector_name) {
                    continue;
                }
                let deleted_from_schema = self
                    .live_vector_names
                    .as_ref()
                    .is_some_and(|live| !live.contains(source_vector_name));
                if deleted_from_schema {
                    log::debug!(
                        "Dropping vector name {source_vector_name} from source segment during \
                         optimization; it was deleted from the collection schema"
                    );
                } else {
                    return Err(OperationError::cancelled(format!(
                        "Cannot update from other segment because it has an extra \
                         vector name {source_vector_name} not in the target schema; \
                         retry after optimizer config refresh"
                    )));
                }
            }
        }

        let internal_range_start = self.id_tracker.available_point_count() as PointOffsetType;
        let internal_range_end = internal_range_start + points_to_insert.len() as PointOffsetType;

        let new_internal_range = internal_range_start..internal_range_end;

        for (vector_name, vector_data) in &mut self.vector_data {
            check_process_stopped(stopped)?;

            let other_vector_storages = vector_storages
                .iter()
                .map(|i| {
                    // Symmetric counterpart to the source-superset check above:
                    // when target has a vector name a source lacks, the
                    // optimizer-vs-`DeleteVectorName` race is the typical
                    // cause (V was removed from originals before the proxy
                    // wrap, but the frozen `target_config` still has V).
                    // Use `Cancelled` so the optimization worker treats this
                    // as a recoverable cancellation — no shard-level
                    // `optimizer_errors`, no RED status — and the next round
                    // with refreshed config merges cleanly.
                    let other_vector_data = i.get(vector_name).ok_or_else(|| {
                        OperationError::cancelled(format!(
                            "Cannot update from other segment because it is \
                             missing vector name {vector_name}; \
                             retry after optimizer config refresh"
                        ))
                    })?;

                    vector_data
                        .old_indices
                        .push(Arc::clone(&other_vector_data.vector_index));

                    Ok(other_vector_data.vector_storage.borrow())
                })
                .collect::<Result<Vec<_>, OperationError>>()?;

            let source_refs: Vec<&VectorStorageEnum> =
                other_vector_storages.iter().map(|s| &**s).collect();

            // Points are read in external-id order, which can be a random pattern in case of
            // appendable segments with UUIDs. Populate storage first.
            if populate_fits_in_memory(&self.segment_config, vector_name, &source_refs) {
                for source in &source_refs {
                    check_process_stopped(stopped)?;
                    source.populate()?;
                }
            }

            let internal_range = merge_from(
                &mut vector_data.vector_storage,
                &points_to_insert,
                &source_refs,
                stopped,
            )?;

            if new_internal_range != internal_range {
                debug_assert!(
                    new_internal_range != internal_range,
                    "Internal ids range mismatch between self segment vectors and other segment vectors\n\
                        vector_name: {vector_name}, self range: {new_internal_range:?}, other range: {internal_range:?}"
                );
                return Err(OperationError::service_error(format!(
                    "Internal ids range mismatch between self segment vectors and other segment vectors\n\
                        vector_name: {vector_name}, self range: {new_internal_range:?}, other range: {internal_range:?}"
                )));
            }
        }

        let _scope =
            ambient::unmeasured_guard(reason("Disposable counter for internal operations."));

        // Same as for vectors: payloads can be read in random storage order, populate them first.
        for segment in segments {
            check_process_stopped(stopped)?;
            segment.payload_storage.borrow().populate()?;
        }

        let internal_id_iter = new_internal_range.zip(points_to_insert.iter());

        for (new_internal_id, point_data) in internal_id_iter {
            check_process_stopped(stopped)?;

            let old_internal_id = point_data.internal_id;

            let other_payload = payloads[point_data.segment_index.get() as usize]
                .with_view(|v| v.get_payload_sequential(old_internal_id))?;

            match self.id_tracker.internal_id_with_behavior(
                ExtendedPointId::from(point_data.external_id),
                // Dedup guard on a freshly built target (no deferred heads
                // here): match any existing copy of this external id.
                DeferredBehavior::WithDeferred,
            ) {
                Some(existing_internal_id) => {
                    debug_assert!(
                        false,
                        "This code should not be reachable, cause points were resolved with `merged_points`"
                    );

                    let existing_external_version = self
                        .id_tracker
                        .internal_version(existing_internal_id)
                        .unwrap();

                    let remove_id = if existing_external_version < point_data.version {
                        // Other version is the newest, remove the existing one and replace
                        self.id_tracker
                            .drop(ExtendedPointId::from(point_data.external_id), None)?;
                        self.id_tracker.set_link(
                            ExtendedPointId::from(point_data.external_id),
                            new_internal_id,
                        )?;
                        self.id_tracker
                            .set_internal_version(new_internal_id, point_data.version)?;
                        self.payload_storage.clear(existing_internal_id)?;

                        existing_internal_id
                    } else {
                        // Old version is still good, do not move anything else
                        // Mark newly added vector as removed
                        new_internal_id
                    };
                    for vector_data in self.vector_data.values_mut() {
                        vector_data.vector_storage.delete_vector(remove_id)?;
                    }
                }
                None => {
                    self.id_tracker.set_link(
                        ExtendedPointId::from(point_data.external_id),
                        new_internal_id,
                    )?;
                    self.id_tracker
                        .set_internal_version(new_internal_id, point_data.version)?;
                }
            }

            // Propagate payload to new segment
            if !other_payload.is_empty() {
                ambient::unmeasured(reason("Internal operation"), || {
                    self.payload_storage.set(new_internal_id, &other_payload)
                })?;
            }
        }

        for payload in payloads {
            for (field, payload_schema) in payload.with_view(|v| v.indexed_fields()) {
                self.indexed_fields.insert(field, payload_schema);
            }
        }

        Ok(true)
    }

    /// Test wrapper for [`SegmentBuilder::build`].
    #[cfg(feature = "testing")]
    pub fn build_for_test(self, segments_path: &Path) -> Segment {
        use crate::index::hnsw_index::get_num_indexing_threads;

        self.build(
            segments_path,
            Uuid::new_v4(),
            None,
            true,
            ResourcePermit::dummy(get_num_indexing_threads(0) as u32),
            &AtomicBool::new(false),
            &mut StdRng::seed_from_u64(INDEX_BUILD_SEED),
            ProgressTracker::new_for_test(),
        )
        .unwrap()
    }

    /// Build the segment.
    ///
    /// If `ready` is false, the version will not be stored, so the segment is skipped on
    /// restart. The caller is then responsible for saving the version manually, once it is
    /// safe to do so, to make the segment ready.
    #[allow(clippy::too_many_arguments)]
    pub fn build<R: Rng + ?Sized>(
        self,
        segments_path: &Path,
        segment_uuid: Uuid,
        deferred_internal_id: Option<PointOffsetType>,
        ready: bool,
        permit: ResourcePermit,
        stopped: &AtomicBool,
        rng: &mut R,
        progress_segment: ProgressTracker,
    ) -> Result<Segment, OperationError> {
        let temp_dir = {
            let SegmentBuilder {
                version,
                id_tracker,
                payload_storage,
                mut vector_data,
                mut segment_config,
                hnsw_global_config,
                feature_flags,
                temp_dir,
                indexed_fields,
                defragment_keys: _,
                live_vector_names: _,
                cache_after_build,
            } = self;

            let progress_quantization = progress_segment.subtask("quantization");
            let progress_payload_index = progress_segment.subtask("payload_index");
            let indexed_fields = indexed_fields
                .into_iter()
                .map(|(field, payload_schema)| {
                    let progress = progress_payload_index
                        .subtask(format!("{}:{field}", payload_schema.name()));
                    (field, payload_schema, progress)
                })
                .collect::<Vec<(PayloadKeyType, PayloadFieldSchema, ProgressTracker)>>();
            let progress_vector_index = progress_segment.subtask("vector_index");
            let progress_sparse_vector_index = progress_segment.subtask("sparse_vector_index");

            let appendable_flag = segment_config.is_appendable();
            // A non-appendable segment is complete once built, its payloads are only read. Before
            // the flush, which persists the layout
            if !appendable_flag && feature_flags.compact_logstore_tracker {
                payload_storage.make_immutable()?;
            }
            payload_storage.flusher()()?;
            let payload_storage_arc = Arc::new(AtomicRefCell::new(payload_storage));

            let id_tracker = match id_tracker {
                IdTrackerEnum::InMemoryIdTracker(in_memory_id_tracker) => {
                    match segment_config.id_tracker_memory_placement() {
                        // Mapping stays on disk; a cached placement primes the page cache
                        // with it when the built segment is loaded.
                        Memory::Cold | Memory::Cached => {
                            let disk_id_tracker = DiskIdTracker::from_in_memory_tracker(
                                &MmapFs,
                                in_memory_id_tracker,
                                temp_dir.path(),
                            )?;
                            IdTrackerEnum::DiskIdTracker(disk_id_tracker)
                        }
                        // Mapping is held in RAM.
                        Memory::Pinned => {
                            let (versions, mappings) = in_memory_id_tracker.into_internal();
                            let compressed_mapping =
                                CompressedPointMappings::from_mappings(mappings);
                            let immutable_id_tracker = ImmutableIdTracker::new(
                                &MmapFs,
                                temp_dir.path(),
                                &versions,
                                compressed_mapping,
                            )?;
                            IdTrackerEnum::ImmutableIdTracker(immutable_id_tracker)
                        }
                    }
                }
                IdTrackerEnum::MutableIdTracker(_) => id_tracker,
                IdTrackerEnum::ImmutableIdTracker(_) => {
                    unreachable!("ImmutableIdTracker should not be used for building segment")
                }
                IdTrackerEnum::DiskIdTracker(_) => {
                    unreachable!("DiskIdTracker should not be used for building segment")
                }
            };

            id_tracker.mapping_flusher()()?;
            id_tracker.versions_flusher()()?;
            check_process_stopped(stopped)?;
            let id_tracker_arc = Arc::new(AtomicRefCell::new(id_tracker));

            let mut quantized_vectors = Self::update_quantization(
                &segment_config,
                &vector_data,
                temp_dir.path(),
                &permit,
                stopped,
                progress_quantization,
            )?;

            let mut vector_storages_arc = HashMap::new();
            let mut old_indices = HashMap::new();

            for vector_name in segment_config.vector_data.keys() {
                let Some(vector_info) = vector_data.remove(vector_name) else {
                    return Err(OperationError::service_error(format!(
                        "Vector storage for vector name {vector_name} not found on segment build"
                    )));
                };

                vector_info.vector_storage.flusher()()?;

                let vector_storage_arc = Arc::new(AtomicRefCell::new(vector_info.vector_storage));

                old_indices.insert(vector_name.to_owned(), vector_info.old_indices);

                vector_storages_arc.insert(vector_name.to_owned(), vector_storage_arc);
            }

            for vector_name in segment_config.sparse_vector_data.keys() {
                let Some(vector_info) = vector_data.remove(vector_name) else {
                    return Err(OperationError::service_error(format!(
                        "Vector storage for vector name {vector_name} not found on sparse segment build"
                    )));
                };

                vector_info.vector_storage.flusher()()?;

                let vector_storage_arc = Arc::new(AtomicRefCell::new(vector_info.vector_storage));

                vector_storages_arc.insert(vector_name.to_owned(), vector_storage_arc);
            }
            check_process_stopped(stopped)?;

            let payload_index_path = get_payload_index_path(temp_dir.path());

            progress_payload_index.start();
            let mut payload_index = StructPayloadIndex::open(
                payload_storage_arc.clone(),
                id_tracker_arc.clone(),
                vector_storages_arc.clone(),
                &payload_index_path,
                StorageType::from_appendable(appendable_flag),
                IndexLoadMode::CreateIfMissing,
            )?;
            // Like the storages, the field indices of a segment being built need no journal
            payload_index.disable_journal();
            for (field, payload_schema, progress) in indexed_fields {
                progress.start();
                payload_index.set_indexed(&field, payload_schema)?;
                check_process_stopped(stopped)?;
            }
            drop(progress_payload_index);

            payload_index.flusher()()?;
            let payload_index_arc = Arc::new(AtomicRefCell::new(payload_index));

            // Try to lock GPU device.
            #[cfg(feature = "gpu")]
            let gpu_devices_manager = crate::index::hnsw_index::gpu::GPU_DEVICES_MANAGER.read();
            #[cfg(feature = "gpu")]
            let gpu_device = gpu_devices_manager
                .as_ref()
                .map(|devices_manager| devices_manager.lock_device(stopped))
                .transpose()?
                .flatten();
            #[cfg(not(feature = "gpu"))]
            let gpu_device = None;

            // Each vector index gets the permit in turn
            let mut permit = permit;
            check_process_stopped(stopped)?;

            progress_vector_index.start();
            // Every vector's index gets a generator with this same seed, so that it does not
            // depend on the other vectors of the segment or the order they are built in
            let vector_seed = rng.next_u64();
            for (vector_name, vector_config) in segment_config.vector_data.iter_mut() {
                let vector_storage_path = get_vector_storage_path(temp_dir.path(), vector_name);
                let vector_storage = vector_storages_arc.remove(vector_name).unwrap();
                let quantized_vectors =
                    Arc::new(AtomicRefCell::new(quantized_vectors.remove(vector_name)));

                let index = build_vector_index(
                    vector_config,
                    VectorIndexOpenArgs {
                        path: &get_vector_index_path(temp_dir.path(), vector_name),
                        id_tracker: id_tracker_arc.clone(),
                        vector_storage: vector_storage.clone(),
                        payload_index: payload_index_arc.clone(),
                        quantized_vectors: quantized_vectors.clone(),
                    },
                    VectorIndexBuildArgs {
                        permit: &mut permit,
                        old_indices: &old_indices.remove(vector_name).unwrap(),
                        gpu_device: gpu_device.as_ref(),
                        stopped,
                        rng: &mut StdRng::seed_from_u64(vector_seed),
                        hnsw_global_config: &hnsw_global_config,
                        feature_flags,
                        inline_vectors: vector_config.inline_vectors_in_graph(),
                        progress: progress_vector_index.running_subtask(vector_name),
                    },
                )?;

                if cache_after_build.is_drop() {
                    if vector_storage.borrow().is_cold() {
                        // If vector storage is expected to be on-disk, we need to clear cache
                        // to avoid cache pollution
                        vector_storage.borrow().clear_cache()?;
                    }

                    if let Some(quantized_vectors) = quantized_vectors.borrow().as_ref() {
                        quantized_vectors.clear_cache()?;
                    }

                    // Index if always loaded on-disk=true from build function
                    // So we may clear unconditionally
                    index.clear_cache()?;
                }

                if feature_flags.combined_vector_storage && vector_config.inline_vectors_in_graph()
                {
                    // Reclaim the build storage from its other holders and
                    // become the sole owner of it.
                    drop(index);
                    payload_index_arc
                        .borrow_mut()
                        .unregister_vector_storage(vector_name);
                    let vector_storage = Arc::into_inner(vector_storage)
                        .map(AtomicRefCell::into_inner)
                        .ok_or(OperationError::service_error(
                            "failed to reclaim vector storage for graph-inline finalization",
                        ))?;

                    graph_inline::finalize(&vector_storage_path, vector_storage)?;
                    vector_config.storage_type = VectorStorageType::GraphInline;
                }
            }
            drop(progress_vector_index);

            progress_sparse_vector_index.start();
            for (vector_name, sparse_vector_config) in &segment_config.sparse_vector_data {
                let vector_index_path = get_vector_index_path(temp_dir.path(), vector_name);

                let vector_storage_arc = vector_storages_arc.remove(vector_name).unwrap();

                let index = open_or_create_sparse_vector_index(SparseVectorIndexOpenArgs {
                    fs: &MmapFs,
                    config: sparse_vector_config.index,
                    id_tracker: id_tracker_arc.clone(),
                    vector_storage: vector_storage_arc.clone(),
                    payload_index: payload_index_arc.clone(),
                    path: &vector_index_path,
                    stopped,
                    tick_progress: || (),
                })?;

                if cache_after_build.is_drop() {
                    if vector_storage_arc.borrow().is_cold() {
                        // If vector storage is expected to be on-disk, we need to clear cache
                        // to avoid cache pollution
                        vector_storage_arc.borrow().clear_cache()?;
                    }

                    if index.is_cold() {
                        index.clear_cache()?;
                    }
                }

                // Ensure we don't use the sparse vector index in future because it's missing proper setup of deferred points.
                drop(index);
            }
            drop(progress_sparse_vector_index);

            if cache_after_build.is_drop() {
                if payload_storage_arc.borrow().is_cold() {
                    // If payload storage is expected to be on-disk, we need to clear cache
                    // to avoid cache pollution
                    payload_storage_arc.borrow().clear_cache()?;
                }

                // Clear cache for payload index to avoid cache pollution
                payload_index_arc.borrow().clear_cache_if_on_disk()?;

                // The id tracker is loaded into RAM but its on-disk files are written
                // during the build; drop their page cache to avoid cache pollution.
                id_tracker_arc.borrow().clear_cache_if_on_disk()?;
            }

            // We're done with CPU-intensive tasks, release CPU permit
            drop(permit);

            // Finalize the newly created segment by saving config and version
            Segment::save_state(
                &SegmentState {
                    initial_version: Some(version), // TODO!?
                    version: Some(version),
                    config: segment_config,
                },
                temp_dir.path(),
            )?;

            // Postpone until ready: this segment may still be missing pending proxy changes
            if ready {
                SegmentVersion::save(temp_dir.path())?;
            }
            // All temp data is evicted from RAM
            temp_dir
        };

        // Move fully constructed segment into collection directory and load back to RAM
        let destination_path = segments_path.join(segment_uuid.to_string());
        common::fs::rename_while_held(&temp_dir.keep(), &destination_path)
            .describe("Moving segment data after optimization")?;

        load_segment(
            &destination_path,
            segment_uuid,
            deferred_internal_id,
            stopped,
            true, // ignore_missing_version: reloaded here before the version save above, if postponed
        )
    }

    fn update_quantization(
        segment_config: &SegmentConfig,
        vector_storages: &HashMap<VectorNameBuf, VectorData>,
        temp_path: &Path,
        permit: &ResourcePermit,
        stopped: &AtomicBool,
        progress: ProgressTracker,
    ) -> OperationResult<HashMap<VectorNameBuf, QuantizedVectors>> {
        progress.start();

        let mut quantized_vectors_map = HashMap::new();

        for (vector_name, vector_info) in vector_storages {
            let Some(vector_config) = segment_config.vector_data.get(vector_name) else {
                continue;
            };

            let is_appendable = vector_config.is_appendable();

            // If appendable quantization feature is not enabled, skip appendable case.
            if is_appendable && !common::flags::feature_flags().appendable_quantization {
                continue;
            }

            let max_threads = permit.num_cpus as usize;

            if let Some(quantization_config) = segment_config.quantization_config(vector_name) {
                // Don't build quantization for appendable vectors if quantization method does not support it
                if is_appendable && !quantization_config.supports_appendable() {
                    continue;
                }

                let progress_vector = progress.running_subtask(vector_name);

                let segment_path = temp_path;
                let quantized_storage_type = if is_appendable {
                    QuantizedVectorsStorageType::Mutable
                } else {
                    QuantizedVectorsStorageType::Immutable
                };

                let vector_storage_path = get_vector_storage_path(segment_path, vector_name);

                let quantized_vectors = QuantizedVectors::create(
                    &vector_info.vector_storage,
                    quantization_config,
                    quantized_storage_type,
                    &vector_storage_path,
                    max_threads,
                    stopped,
                )?;
                debug_assert!(
                    vector_info.vector_storage.total_vector_count() == 0
                        || quantized_vectors.builds_from_codes(0)
                            == quantization_config.builds_from_codes(),
                );

                quantized_vectors_map.insert(vector_name.to_owned(), quantized_vectors);

                drop(progress_vector);
            }
        }
        Ok(quantized_vectors_map)
    }

    /// Populate cache of all vector storages, so it will be faster to build index
    pub fn populate_vector_storages(&self) -> OperationResult<()> {
        for (vector_name, vector_data) in &self.vector_data {
            if !self.build_reads_original_vectors(vector_name) {
                log::debug!(
                    "Not populating vector storage {vector_name}: no HNSW graph or quantization is built from it",
                );
                continue;
            }
            if self.index_build_reads_only_quantized(vector_name) {
                log::debug!(
                    "Not populating cold vector storage {vector_name}: the index is built from its quantized vectors",
                );
                continue;
            }
            let storage = &vector_data.vector_storage;
            if populate_fits_in_memory(&self.segment_config, vector_name, &[storage]) {
                storage.populate()?;
            }
        }
        Ok(())
    }

    /// Whether building the index or the quantization of `vector_name` reads its original vectors
    /// at all.
    ///
    /// They are not read when nothing is built from them: a plain index, or an HNSW index with
    /// neither a main graph (`m = 0`) nor payload block graphs (an effective `payload_m` of 0, or
    /// no indexed payload field with `enable_hnsw`). Quantization encodes the originals, so a
    /// quantized vector always reads them. Sparse vectors are not checked.
    fn build_reads_original_vectors(&self, vector_name: &VectorNameBuf) -> bool {
        let Some(config) = self.segment_config.vector_data.get(vector_name) else {
            return true;
        };
        if config.quantization_config.is_some() {
            return true;
        }
        let hnsw_config = match &config.index {
            Indexes::Hnsw(hnsw_config) => hnsw_config,
            Indexes::Plain {} => return false,
        };
        if hnsw_config.inline_storage.unwrap_or(false) {
            return true;
        }
        if hnsw_config.m > 0 {
            return true;
        }
        // Without a main graph, `build` still links payload blocks of the indexed fields with
        // `enable_hnsw`, and may even build a main graph when they are too many, see
        // `payload_block_fields` and `field_over_budget_without_main_graph`.
        let payload_m = hnsw_config.payload_m.unwrap_or(hnsw_config.m);
        payload_m > 0
            && self
                .indexed_fields
                .values()
                .any(PayloadFieldSchema::enable_hnsw)
    }

    /// Whether the HNSW build of `vector_name` never reads its original vectors.
    fn index_build_reads_only_quantized(&self, vector_name: &VectorNameBuf) -> bool {
        let Some(config) = self.segment_config.vector_data.get(vector_name) else {
            return false;
        };
        let is_cold = match config.storage_type.memory() {
            Some(Memory::Cold) => true,
            Some(Memory::Cached | Memory::Pinned) | None => false,
        };
        if !is_cold || config.multivector_config.is_some() {
            return false;
        }
        let hnsw_config = match &config.index {
            Indexes::Hnsw(hnsw_config) => hnsw_config,
            Indexes::Plain {} => return false,
        };
        if hnsw_config.inline_storage.unwrap_or(false) {
            return false;
        }
        config
            .quantization_config
            .as_ref()
            .is_some_and(QuantizationConfig::builds_from_codes)
    }
}

/// 🤖 Whether `storages` of `vector_name` stay in the page cache once populated. Larger ones are
/// 🤖 evicted while they are populated, which only costs IO.
fn populate_fits_in_memory(
    segment_config: &SegmentConfig,
    vector_name: &VectorNameBuf,
    storages: &[&VectorStorageEnum],
) -> bool {
    // 🤖 sparse storages don't know their size
    if !segment_config.vector_data.contains_key(vector_name) {
        return true;
    }
    let bytes: usize = storages
        .iter()
        .map(|storage| storage.size_of_available_vectors_in_bytes())
        .sum();
    let fits = bytes as u64 <= total_memory_bytes() / 2;
    if !fits {
        log::debug!(
            "Not populating {bytes} bytes of vector storage {vector_name}: more than half of the memory",
        );
    }
    fits
}

fn uuid_hash<I>(hash: &mut u64, ids: I)
where
    I: Iterator<Item = u128>,
{
    for id in ids {
        let uuid = Uuid::from_u128(id);

        // Not all Uuid versions hold timestamp data. The most common version, v4 for example is completely
        // random and can't be sorted. To still allow defragmentation, we assume that usually the same
        // version gets used for a payload key and implement an alternative sorting criteria, that just
        // takes the Uuids bytes to group equal Uuids together.
        if let Some(timestamp) = uuid.get_timestamp() {
            *hash = hash.wrapping_add(timestamp.to_gregorian().0);
        } else {
            // First part of u128
            *hash = hash.wrapping_add((id >> 64) as u64);

            // Second part of u128
            *hash = hash.wrapping_add(id as u64);
        }
    }
}

fn create_temp_dir(parent_path: &Path) -> Result<TempDir, OperationError> {
    // Ensure parent path exists
    fs::create_dir_all(parent_path)
        .and_then(|_| TempDir::with_prefix_in("segment_builder_", parent_path))
        .map_err(|err| {
            OperationError::service_error(format!(
                "Could not create temp directory in `{}`: {}",
                parent_path.display(),
                err
            ))
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tempfile::Builder;

    use super::*;
    use crate::types::{Distance, HnswConfig, PayloadSchemaType, VectorDataConfig};

    const VECTOR: &str = "dense";

    fn builder(
        index: Indexes,
        quantization: Option<QuantizationConfig>,
        indexed_fields: &[(&str, PayloadFieldSchema)],
    ) -> (tempfile::TempDir, SegmentBuilder) {
        let temp_dir = Builder::new().prefix("populate_check").tempdir().unwrap();
        let config = SegmentConfig {
            vector_data: HashMap::from([(
                VECTOR.to_owned(),
                VectorDataConfig {
                    size: 4,
                    distance: Distance::Dot,
                    storage_type: VectorStorageType::Mmap,
                    index,
                    quantization_config: quantization,
                    multivector_config: None,
                    datatype: None,
                },
            )]),
            sparse_vector_data: HashMap::new(),
            payload_storage_type: Default::default(),
            id_tracker_memory: None,
        };
        let mut builder = SegmentBuilder::new(
            temp_dir.path(),
            &config,
            &HnswGlobalConfig::default(),
            FeatureFlags::default(),
        )
        .unwrap();
        builder.set_indexed_fields(
            indexed_fields
                .iter()
                .map(|(field, schema)| (field.parse().unwrap(), schema.clone()))
                .collect(),
        );
        (temp_dir, builder)
    }

    fn hnsw(m: usize, payload_m: Option<usize>) -> Indexes {
        Indexes::Hnsw(HnswConfig {
            m,
            payload_m,
            ..HnswConfig::default()
        })
    }

    fn keyword() -> PayloadFieldSchema {
        PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)
    }

    fn keyword_without_hnsw() -> PayloadFieldSchema {
        serde_json::from_value(json!({"type": "keyword", "enable_hnsw": false})).unwrap()
    }

    fn scalar() -> QuantizationConfig {
        serde_json::from_value(json!({"scalar": {"type": "int8"}})).unwrap()
    }

    fn reads(
        index: Indexes,
        quantization: Option<QuantizationConfig>,
        fields: &[(&str, PayloadFieldSchema)],
    ) -> bool {
        let (_dir, builder) = builder(index, quantization, fields);
        builder.build_reads_original_vectors(&VECTOR.to_owned())
    }

    #[test]
    fn main_graph_reads_vectors() {
        assert!(reads(hnsw(16, None), None, &[]));
        assert!(reads(hnsw(16, Some(0)), None, &[]));
    }

    #[test]
    fn no_graph_and_no_blocks_reads_nothing() {
        assert!(!reads(Indexes::Plain {}, None, &[("city", keyword())]));
        // `payload_m` falls back to `m`, which is 0
        assert!(!reads(hnsw(0, None), None, &[("city", keyword())]));
        assert!(!reads(hnsw(0, Some(0)), None, &[("city", keyword())]));
        // Payload blocks are asked for, but no indexed field gets them
        assert!(!reads(hnsw(0, Some(16)), None, &[]));
        assert!(!reads(
            hnsw(0, Some(16)),
            None,
            &[("city", keyword_without_hnsw())]
        ));
    }

    #[test]
    fn payload_blocks_read_vectors() {
        assert!(reads(hnsw(0, Some(16)), None, &[("city", keyword())]));
        assert!(reads(
            hnsw(0, Some(16)),
            None,
            &[("city", keyword_without_hnsw()), ("tenant", keyword())],
        ));
    }

    #[test]
    fn quantization_reads_vectors() {
        assert!(reads(Indexes::Plain {}, Some(scalar()), &[]));
        assert!(reads(hnsw(0, None), Some(scalar()), &[]));
    }

    #[test]
    fn unknown_vector_is_populated() {
        let (_dir, builder) = builder(hnsw(0, None), None, &[]);
        assert!(builder.build_reads_original_vectors(&"sparse".to_owned()));
    }
}
