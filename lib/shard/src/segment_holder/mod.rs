mod absorb;
pub use absorb::TmpSegmentAbsorbLimits;
mod flush;
pub mod locked;
pub use flush::FlushMode;
mod proxy;
pub mod quantization;
pub mod read_points;
mod snapshot;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ahash::{AHashMap, AHashSet};
use common::ambient;
use common::process_counter::ProcessCounter;
use common::reason::reason;
use common::save_on_disk::SaveOnDisk;
use common::toposort::TopoSort;
use common::types::{DeferredBehavior, PointOffsetType};
use itertools::Itertools;
use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockUpgradableReadGuard, RwLockWriteGuard};
use rand::seq::IndexedRandom;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::named_vectors::NamedVectors;
use segment::entry::{
    NonAppendableSegmentEntry, ReadSegmentEntry, SegmentEntry, StorageSegmentEntry,
};
use segment::segment::Segment;
use segment::segment_constructor::build_segment;
use segment::types::{
    ExtendedPointId, Payload, PointIdType, RawPayload, SegmentConfig, SeqNumberType, VectorNameBuf,
    WithVector,
};
use smallvec::SmallVec;

use self::quantization::{QuantizationCache, ShardQuantization};
use crate::locked_segment::{DropDataOutcome, LockedSegment};
use crate::payload_index_schema::PayloadIndexSchema;
use crate::segment_manifest::{NewSegmentToken, SegmentsManifest};

pub type SegmentId = usize;

/// All occurrences of a point across segments: (segment_id, version, is_deferred).
type PointOccurrences = SmallVec<[(SegmentId, SeqNumberType, bool); 2]>;

/// Result of running a [`DeferredAction`].
pub enum PostFlushOutcome {
    /// The action completed and should be removed from the queue.
    Done,
    /// The action could not complete yet; keep it queued and retry on a later flush. Its ack pin
    /// stays in effect until it completes.
    Retry,
}

/// An action deferred until a flush proves the data it touches is durable.
/// See [`SegmentHolder::register_post_flush_action`].
struct DeferredAction {
    /// Run the action once the durable waterline reaches this version.
    ready_at: SeqNumberType,
    /// Until the action completes, cap the WAL acknowledge at this version.
    ack_pin: SeqNumberType,
    /// Retryable: returns [`PostFlushOutcome::Retry`] (or `Err`) without finishing, and is called
    /// again on a later flush. Must keep enough state to resume.
    action: Box<dyn FnMut() -> OperationResult<PostFlushOutcome> + Send>,
}

impl std::fmt::Debug for DeferredAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            ready_at,
            ack_pin,
            action: _,
        } = self;
        f.debug_struct("DeferredAction")
            .field("ready_at", ready_at)
            .field("ack_pin", ack_pin)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
pub struct SegmentHolder {
    /// Keep segments sorted by their ID for deterministic iteration order
    appendable_segments: BTreeMap<SegmentId, LockedSegment>,
    non_appendable_segments: BTreeMap<SegmentId, LockedSegment>,

    /// Source for unique (virtual) IDs for newly added segments
    id_source: AtomicUsize,

    /// Seq number of the first un-recovered operation.
    /// If there are no failed operation - None
    pub failed_operation: BTreeSet<SeqNumberType>,

    /// Holds the first uncorrected error happened with optimizer
    pub optimizer_errors: Option<String>,

    /// A special segment version that is usually used to keep track of manually bumped segment versions.
    /// An example for this are operations that don't modify any points but could be expensive to recover from during WAL recovery.
    /// To acknowledge them in WAL, we overwrite the max_persisted value in `Self::flush_all` with the segment version stored here.
    max_persisted_segment_version_overwrite: AtomicU64,

    /// Dependency map for flushing segments.
    /// This structure defines which segments must be flushed before others.
    /// Dependency graph also stores the maximum version of the operation, which created the dependency,
    /// so we can clear all dependencies after flushing up to certain operation.
    flush_dependency: Arc<Mutex<TopoSort<SegmentId, SeqNumberType>>>,

    /// Actions deferred until a flush proves the data they touch is durable.
    /// Each runs once the durable waterline reaches its `ready_at`, and pins the WAL
    /// acknowledge at its `ack_pin` until then. See [`SegmentHolder::register_post_flush_action`].
    post_flush_actions: Mutex<Vec<DeferredAction>>,

    /// Ack-pin floor of the actions `run_ready_post_flush_actions` is currently running, while they
    /// are briefly removed from `post_flush_actions`. Folded into `pending_post_flush_ack_cap` so a
    /// concurrent flush cannot advance the WAL acknowledge past their pins during that window.
    /// Guarded by the `post_flush_actions` lock (always taken first) to stay consistent with it.
    in_flight_ack_floor: Mutex<Option<SeqNumberType>>,

    /// Holder for a thread, which does flushing of all segments sequentially.
    /// This is used to avoid multiple concurrent flushes.
    pub flush_thread: Mutex<Option<JoinHandle<OperationResult<()>>>>,

    /// The amount of currently running optimizations.
    pub running_optimizations: ProcessCounter,

    /// On-disk manifest of this shard's segments, kept in sync with the live segment set so that
    /// out-of-process readers can discover segments. `None` when the `write_segment_manifest`
    /// feature flag is off (or before the holder has been wired up, e.g. during loading).
    ///
    /// The manifest is owned here, by the single source of truth for segment membership, precisely
    /// so that no segment can be added or removed without the manifest following: every mutation
    /// funnels through [`add_existing_locked`](Self::add_existing_locked) and
    /// [`remove`](Self::remove), which reconcile it.
    segment_manifest: Option<Arc<SaveOnDisk<SegmentsManifest>>>,

    /// Quantization configs of the segments, kept up to date by
    /// [`add_existing_locked`](Self::add_existing_locked), [`remove`](Self::remove) and
    /// [`refresh_quantization`](Self::refresh_quantization), so that a search reads them
    /// without locking every segment
    quantization: QuantizationCache,
}

impl Drop for SegmentHolder {
    fn drop(&mut self) {
        if let Err(flushing_err) = self.lock_flushing() {
            log::error!("Failed to flush segments holder during drop: {flushing_err}");
        }
    }
}

/// Builder for a [`SegmentHolder`] that guarantees its segment manifest is wired up.
///
/// The only way to get a finished [`SegmentHolder`] out is [`build`](Self::build), which initializes
/// the manifest from the populated segment set — so a shard's holder can never be constructed
/// without it (no separate, easy-to-forget init step). Populate it through the deref to
/// [`SegmentHolder`] (e.g. [`add_new`](SegmentHolder::add_new)), then call `build`.
#[must_use = "the segment holder is only created by calling `.build(shard_path)`"]
pub struct SegmentHolderBuilder {
    holder: SegmentHolder,
}

impl SegmentHolderBuilder {
    fn new() -> Self {
        Self {
            holder: SegmentHolder::default(),
        }
    }

    /// Finalize: initialize the segment manifest from the current segment set and return the holder.
    pub fn build(mut self, shard_path: &Path) -> OperationResult<SegmentHolder> {
        self.holder.init_segment_manifest(shard_path)?;
        Ok(self.holder)
    }
}

impl Deref for SegmentHolderBuilder {
    type Target = SegmentHolder;

    fn deref(&self) -> &Self::Target {
        &self.holder
    }
}

impl DerefMut for SegmentHolderBuilder {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.holder
    }
}

impl SegmentHolder {
    /// Iterate over all segments with their IDs
    ///
    /// Appendable first, then non-appendable.
    pub fn iter(&self) -> impl Iterator<Item = (SegmentId, &LockedSegment)> {
        self.appendable_segments
            .iter()
            .chain(self.non_appendable_segments.iter())
            .map(|(id, segment)| (*id, segment))
    }

    /// Iterate over all non-proxy segments with their IDs
    pub fn iter_original(&self) -> impl Iterator<Item = (SegmentId, &Arc<RwLock<Segment>>)> {
        self.iter().filter_map(|(id, segment)| match segment {
            LockedSegment::Original(original) => Some((id, original)),
            LockedSegment::Proxy(_) => None,
        })
    }

    /// Start building a holder. The only way to obtain a finished [`SegmentHolder`] from the builder
    /// is [`SegmentHolderBuilder::build`], which wires up the segment manifest — so a shard's holder
    /// can never be constructed without it.
    pub fn builder() -> SegmentHolderBuilder {
        SegmentHolderBuilder::new()
    }

    /// Attach a pre-built segment manifest to this holder. Test-only escape hatch; production code
    /// goes through [`SegmentHolder::builder`] so the manifest is always initialized.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_segment_manifest(&mut self, manifest: Option<Arc<SaveOnDisk<SegmentsManifest>>>) {
        self.segment_manifest = manifest;
    }

    /// Initialize the segment manifest from the current segments and attach it to this holder, when
    /// the `write_segment_manifest` feature flag is enabled. No-op when disabled.
    ///
    /// Private: only [`SegmentHolderBuilder::build`] calls this, right after the holder has been
    /// populated, so the manifest reflects the initial segment set. From then on the holder keeps it
    /// in sync.
    fn init_segment_manifest(&mut self, shard_path: &Path) -> OperationResult<()> {
        if !common::flags::feature_flags().write_segment_manifest {
            return Ok(());
        }

        let manifest = SegmentsManifest::from_segment_holder(self);
        let manifest = SaveOnDisk::new(crate::files::segment_manifest_path(shard_path), manifest)
            .map_err(|err| {
            OperationError::service_error(format!("failed to write segment manifest: {err}"))
        })?;
        self.segment_manifest = Some(Arc::new(manifest));
        Ok(())
    }

    /// Register a newly built segment in the on-disk manifest, consuming its [`NewSegmentToken`].
    ///
    /// The token is produced when a segment is built (e.g. [`build_tmp_segment`](Self::build_tmp_segment));
    /// its `#[must_use]` marker turns "built a segment but forgot to register it" into a compiler
    /// warning. Reconciles the manifest with the current live segment set.
    ///
    /// No-op when no manifest is attached (feature flag off / not yet wired). Errors propagate so
    /// callers that gate destructive work (deleting superseded segments from disk) on a fresh
    /// manifest can abort instead of risking a stale manifest. Idempotent: only writes on change.
    pub fn sync_segment_manifest(&self, token: Option<NewSegmentToken>) -> OperationResult<()> {
        // Register the newly built segment ASAP: it exists on disk, so it must be in the manifest,
        // even if it has not been added to the holder yet (passed as `extra_segment`).
        SegmentsManifest::sync(self.segment_manifest.as_ref(), self, token.map(|t| t.id()))
    }

    /// Build the segment manifest (`segments_manifest.json`) describing the current live segments,
    /// for inclusion in a shard snapshot.
    ///
    /// Returns `None` when no manifest is attached (the `write_segment_manifest` feature flag is
    /// off), so the snapshot omits the file exactly when the running shard would not have one.
    pub fn segment_manifest_for_snapshot(&self) -> Option<SegmentsManifest> {
        self.segment_manifest
            .as_ref()
            .map(|_| SegmentsManifest::from_segment_holder(self))
    }

    pub fn len(&self) -> usize {
        self.appendable_segments.len() + self.non_appendable_segments.len()
    }

    /// Highest version among the segments, or 0 without segments.
    pub fn max_segment_version(&self) -> SeqNumberType {
        self.iter()
            .map(|(_, segment)| segment.get().read().version())
            .max()
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.appendable_segments.is_empty() && self.non_appendable_segments.is_empty()
    }

    fn generate_new_key(&self) -> SegmentId {
        let key: SegmentId = self.id_source.fetch_add(1, Ordering::SeqCst);
        if self.get(key).is_some() {
            debug_assert!(false, "generated new key that already exists");
            self.generate_new_key()
        } else {
            key
        }
    }

    /// Add new segment to storage
    ///
    /// The segment gets assigned a new unique ID.
    pub fn add_new<T>(&mut self, segment: T) -> SegmentId
    where
        T: Into<LockedSegment>,
    {
        let segment_id = self.generate_new_key();
        self.add_existing(segment_id, segment);
        segment_id
    }

    /// Add new segment to storage which is already LockedSegment
    ///
    /// The segment gets assigned a new unique ID.
    pub fn add_new_locked(&mut self, segment: LockedSegment) -> SegmentId {
        let segment_id = self.generate_new_key();
        self.add_existing_locked(segment_id, segment);
        segment_id
    }

    /// Add an existing segment to storage
    ///
    /// The segment gets the provided ID, which must not be in the segment holder yet.
    pub fn add_existing<T>(&mut self, segment_id: SegmentId, segment: T)
    where
        T: Into<LockedSegment>,
    {
        let locked_segment = segment.into();
        self.add_existing_locked(segment_id, locked_segment);
    }

    /// Add an existing segment to storage which is already LockedSegment
    ///
    /// The segment gets the provided ID, which must not be in the segment holder yet.
    pub fn add_existing_locked(&mut self, segment_id: SegmentId, segment: LockedSegment) {
        debug_assert!(
            self.get(segment_id).is_none(),
            "cannot add segment with ID {segment_id}, it already exists",
        );
        let is_appendable = {
            let read_segment = segment.get().read();
            self.quantization.set(segment_id, read_segment.config());
            read_segment.is_appendable()
        };
        if is_appendable {
            self.appendable_segments.insert(segment_id, segment);
        } else {
            self.non_appendable_segments.insert(segment_id, segment);
        }
    }

    pub fn remove(&mut self, remove_ids: &[SegmentId]) -> Vec<LockedSegment> {
        let mut removed_segments = vec![];
        for remove_id in remove_ids {
            self.quantization.remove(*remove_id);
            let removed_segment = self.appendable_segments.remove(remove_id);
            if let Some(segment) = removed_segment {
                removed_segments.push(segment);
            }
            let removed_segment = self.non_appendable_segments.remove(remove_id);
            if let Some(segment) = removed_segment {
                removed_segments.push(segment);
            }
        }
        removed_segments
    }

    /// Replace old segments with a new one
    ///
    /// # Arguments
    ///
    /// * `segment` - segment to insert
    /// * `remove_ids` - ids of segments to replace
    ///
    /// # Result
    ///
    /// Pair of (id of newly inserted segment, Vector of replaced segments)
    ///
    /// The inserted segment gets assigned a new unique ID.
    pub fn swap_new<T>(
        &mut self,
        segment: T,
        remove_ids: &[SegmentId],
    ) -> (SegmentId, Vec<LockedSegment>)
    where
        T: Into<LockedSegment>,
    {
        let new_id = self.add_new(segment);
        (new_id, self.remove(remove_ids))
    }

    /// Replace an existing segment
    ///
    /// # Arguments
    ///
    /// * `segment_id` - segment ID to replace
    /// * `segment` - segment to replace with
    ///
    /// # Result
    ///
    /// Returns the replaced segment. Errors if the segment ID did not exist.
    pub fn replace<T>(
        &mut self,
        segment_id: SegmentId,
        segment: T,
    ) -> OperationResult<LockedSegment>
    where
        T: Into<LockedSegment>,
    {
        // Remove existing segment, check precondition
        let mut removed = self.remove(&[segment_id]);
        if removed.is_empty() {
            return Err(OperationError::service_error(format!(
                "cannot replace segment with ID {segment_id}, it does not exist",
            )));
        }
        debug_assert_eq!(removed.len(), 1);

        self.add_existing(segment_id, segment);

        Ok(removed.pop().unwrap())
    }

    /// Quantization configs of the segments.
    pub fn quantization(&self) -> Arc<ShardQuantization> {
        #[cfg(debug_assertions)]
        self.check_quantization_cache();
        self.quantization.get()
    }

    /// Debug builds: checks that the quantization cache matches the segments and their configs.
    /// Fails if some code changed a segment config in place without
    /// [`refresh_quantization`](Self::refresh_quantization).
    ///
    /// A segment that is locked for writing is skipped. For the others, the config and its cache
    /// entry are compared under the segment's read lock: the cache of a segment changes under
    /// its write lock, or under the holder's write lock, which the caller excludes by holding
    /// the holder.
    #[cfg(debug_assertions)]
    fn check_quantization_cache(&self) {
        let mut cached_ids = self.quantization.segment_ids();
        cached_ids.sort_unstable();
        let mut segment_ids: Vec<_> = self.iter().map(|(segment_id, _)| segment_id).collect();
        segment_ids.sort_unstable();
        assert_eq!(
            cached_ids, segment_ids,
            "the quantization cache is not of the segments of the holder",
        );

        for (segment_id, segment) in self.iter() {
            let Some(read_segment) = segment.get().try_read() else {
                continue;
            };
            let mut actual = ShardQuantization::default();
            actual.add(read_segment.config());
            let cached = self.quantization.segment(segment_id);
            assert_eq!(
                cached.as_ref(),
                Some(&actual),
                "quantization cache of segment {segment_id} is stale: a segment config changed in \
                 place needs `SegmentHolder::refresh_quantization`",
            );
        }
    }

    /// Updates the quantization configs of a segment after its config changed in place, as
    /// when a vector is created or deleted.
    pub fn refresh_quantization(&self, segment_id: SegmentId, segment_config: &SegmentConfig) {
        if self.get(segment_id).is_some() {
            self.quantization.set(segment_id, segment_config);
        }
    }

    pub fn get(&self, id: SegmentId) -> Option<&LockedSegment> {
        self.appendable_segments
            .get(&id)
            .or_else(|| self.non_appendable_segments.get(&id))
    }

    pub fn has_appendable_segment(&self) -> bool {
        !self.appendable_segments.is_empty()
    }

    /// Get all locked segments, non-appendable first, then appendable.
    pub fn non_appendable_then_appendable_segments(&self) -> impl Iterator<Item = LockedSegment> {
        self.non_appendable_segments
            .values()
            .chain(self.appendable_segments.values())
            .cloned()
    }

    /// Get two separate lists for non-appendable and appendable locked segments
    pub fn split_segments(&self) -> (Vec<LockedSegment>, Vec<LockedSegment>) {
        (
            self.non_appendable_segments.values().cloned().collect(),
            self.appendable_segments.values().cloned().collect(),
        )
    }

    /// Return appendable segment IDs sorted by IDs
    pub fn appendable_segments_ids(&self) -> Vec<SegmentId> {
        self.appendable_segments.keys().copied().collect()
    }

    /// Whether `segment` is smaller than `max_segment_size_bytes`.
    ///
    /// A segment that cannot be measured right now counts as having capacity, the size cap is
    /// best effort.
    fn segment_has_capacity(segment: &LockedSegment, max_segment_size_bytes: NonZeroUsize) -> bool {
        let segment_arc = segment.get();
        let Some(segment) = segment_arc.try_read() else {
            return true;
        };
        match segment.max_available_vectors_size_in_bytes() {
            Ok(size) => size < max_segment_size_bytes.get(),
            Err(err) => {
                log::error!("Failed to get segment size, ignoring: {err}");
                true
            }
        }
    }

    /// Return appendable segment IDs smaller than `max_segment_size_bytes`, sorted by IDs.
    fn eligible_appendable_segments_ids(
        &self,
        max_segment_size_bytes: Option<NonZeroUsize>,
    ) -> Vec<SegmentId> {
        let Some(max_segment_size_bytes) = max_segment_size_bytes else {
            return self.appendable_segments_ids();
        };

        self.appendable_segments
            .iter()
            .filter(|(_, segment)| Self::segment_has_capacity(segment, max_segment_size_bytes))
            .map(|(segment_id, _)| *segment_id)
            .collect()
    }

    /// Whether at least one appendable segment is smaller than `max_segment_size_bytes` and
    /// has no pending outgoing copy-on-write move. Also `false` when there is no appendable
    /// segment at all.
    ///
    /// A segment with an outgoing move (left from a time it was proxied) may close a flush
    /// cycle as a destination, see [`Self::acyclic_cow_destinations`]. Requiring one without
    /// makes the caller provision a fresh segment, so moves can avoid the cycle.
    pub fn has_appendable_segment_with_capacity(
        &self,
        max_segment_size_bytes: Option<NonZeroUsize>,
    ) -> bool {
        let flush_dependency = self.flush_dependency.lock();
        self.appendable_segments
            .iter()
            .any(|(segment_id, segment)| {
                let has_capacity = max_segment_size_bytes
                    .is_none_or(|max| Self::segment_has_capacity(segment, max));
                has_capacity
                    && flush_dependency
                        .dependencies_of(segment_id)
                        .next()
                        .is_none()
            })
    }

    /// Candidate destinations for copy-on-write moves, computed lazily on the first move and
    /// kept in `cache` for the rest of the call.
    ///
    /// Falls back to all appendable segments when none is below the cap, a write must not fail
    /// for lack of capacity.
    fn cow_destination_candidates<'a>(
        &self,
        cache: &'a mut Option<Vec<SegmentId>>,
        max_segment_size_bytes: Option<NonZeroUsize>,
    ) -> &'a [SegmentId] {
        cache.get_or_insert_with(|| {
            let eligible = self.eligible_appendable_segments_ids(max_segment_size_bytes);
            if eligible.is_empty() {
                self.appendable_segments_ids()
            } else {
                eligible
            }
        })
    }

    /// Drop the `candidates` a copy-on-write move out of `source` must not target.
    ///
    /// The move makes `source` depend on its destination in the flush topology. A
    /// destination that already depends on `source`, directly or transitively, would close a
    /// cycle that no flush order can honor (#11184). This happens when an appendable segment
    /// is restored by unproxying while it still has unflushed outgoing moves: it is a
    /// destination again before those moves are persisted.
    ///
    /// Such candidates are skipped until a flush retires their edges. Normally none qualify: a
    /// segment only gets outgoing edges while proxied, and before each update
    /// [`Self::has_appendable_segment_with_capacity`] makes the update worker provision a fresh
    /// segment if every appendable one has outgoing edges. If every candidate would still
    /// close a cycle (the fresh segment got proxied in between), the full list is returned,
    /// keeping the previous behavior rather than failing the update.
    fn acyclic_cow_destinations<'a>(
        &self,
        source: SegmentId,
        candidates: &'a [SegmentId],
    ) -> Cow<'a, [SegmentId]> {
        let flush_dependency = self.flush_dependency.lock();
        if !candidates
            .iter()
            .any(|candidate| flush_dependency.reaches(candidate, &source))
        {
            return Cow::Borrowed(candidates);
        }
        let acyclic: Vec<SegmentId> = candidates
            .iter()
            .copied()
            .filter(|candidate| !flush_dependency.reaches(candidate, &source))
            .collect();
        if acyclic.is_empty() {
            log::warn!(
                "Every copy-on-write destination of segment {source} would form a flush cycle, \
                 moving anyway",
            );
            return Cow::Borrowed(candidates);
        }
        Cow::Owned(acyclic)
    }

    /// Return non-appendable segment IDs sorted by IDs
    pub fn non_appendable_segments_ids(&self) -> Vec<SegmentId> {
        self.non_appendable_segments.keys().copied().collect()
    }

    /// Register an action to run once a future flush proves its data durable, i.e. the durable
    /// waterline (the version every segment is persisted up to) has reached `ready_at`. Until it
    /// runs, the version returned by [`flush_all`](Self::flush_all), and thus the WAL acknowledge,
    /// is capped at `ack_pin`, so any operation the not-yet-cleaned data contradicts stays
    /// replayable across a restart.
    ///
    /// Optimizations use this to defer destroying a swapped-out source segment. Points are
    /// copy-on-write moved out of it in memory, and WAL replay can re-derive such a move only
    /// while the source's on-disk pre-image survives; the moved copies may still sit unflushed in
    /// appendable segments, so destroying the source right at the swap would lose them on a
    /// restart. Deferring the destruction to `ready_at` (the optimized segment's version) ensures
    /// those copies are durable in their new home first; in the meantime a restart loads the old
    /// files next to their replacement and load-time deduplication resolves the overlap.
    ///
    /// `ack_pin` is the version up to which the deferred files stay truthful (the source segment's
    /// persisted version). Beyond it they contradict newer state living elsewhere, most importantly
    /// deletions: the files keep a deleted point positively alive, and an absence in the
    /// replacement segment cannot outvote it at load time. Capping the WAL acknowledge at `ack_pin`
    /// keeps those operations replayable until the files are gone; the same pin the proxy imposed
    /// while the optimization ran, extended until the action runs.
    ///
    /// `action` is retried on a later flush if it returns [`PostFlushOutcome::Retry`] or `Err`, so
    /// the ack pin survives a transient failure (e.g. the data is briefly still in use); see
    /// [`run_ready_post_flush_actions`](Self::run_ready_post_flush_actions).
    pub fn register_post_flush_action(
        &self,
        ready_at: SeqNumberType,
        ack_pin: SeqNumberType,
        action: impl FnMut() -> OperationResult<PostFlushOutcome> + Send + 'static,
    ) {
        self.post_flush_actions.lock().push(DeferredAction {
            ready_at,
            ack_pin,
            action: Box::new(action),
        });
    }

    /// Register a [post-flush action](Self::register_post_flush_action) that destroys `segment`'s
    /// data once durable. If the segment is still in use when the action runs, it is handed back
    /// and the destruction is retried on a later flush, keeping the `ack_pin` in effect until the
    /// files are actually gone.
    pub fn register_segment_drop(
        &self,
        ready_at: SeqNumberType,
        ack_pin: SeqNumberType,
        segment: LockedSegment,
    ) {
        let mut segment = Some(segment);
        self.register_post_flush_action(ready_at, ack_pin, move || {
            let to_drop = segment
                .take()
                .expect("post-flush segment drop retried after completion");
            match to_drop.try_drop_data() {
                Ok(()) => Ok(PostFlushOutcome::Done),
                Err(DropDataOutcome::StillInUse(returned, err)) => {
                    log::warn!(
                        "Deferred segment data destruction not ready yet, will retry: {err}"
                    );
                    segment = Some(returned);
                    Ok(PostFlushOutcome::Retry)
                }
                Err(DropDataOutcome::Failed(err)) => Err(err),
            }
        });
    }

    /// The WAL acknowledge cap imposed by pending post-flush actions, if any: the minimum `ack_pin`
    /// across both the queued actions and any currently being run (briefly out of the queue, see
    /// `in_flight_ack_floor`). See [`SegmentHolder::register_post_flush_action`].
    pub(super) fn pending_post_flush_ack_cap(&self) -> Option<SeqNumberType> {
        // Hold the actions lock across both reads so the result is consistent with
        // `run_ready_post_flush_actions`, which moves actions between the queue and the floor under
        // it. Lock order is always actions then floor.
        let actions = self.post_flush_actions.lock();
        let queued = actions.iter().map(|action| action.ack_pin).min();
        let in_flight = *self.in_flight_ack_floor.lock();
        drop(actions);

        match (queued, in_flight) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (cap, None) | (None, cap) => cap,
        }
    }

    /// Run every post-flush action whose `ready_at` is covered by the durable waterline
    /// `persisted_version` (every segment's state up to that version is on disk, so the data each
    /// action cleans up is durable in its new home and replay of any still-unacknowledged
    /// operation on it is an idempotent no-op).
    ///
    /// Returns the remaining WAL acknowledge cap: the minimum `ack_pin` of the actions that did
    /// not run, or `None` when none are pending. See [`SegmentHolder::register_post_flush_action`].
    ///
    /// Like the WAL acknowledge, the maturity waterline is capped by the first failed operation:
    /// its effects are not in the segments, and recovering it may need the deferred pre-images.
    ///
    /// Perf note: the waterline is the minimum persisted version across all segments, so a freshly
    /// created appendable segment (which reports `persistent_version() == 0` until its first flush)
    /// holds the waterline near zero and keeps actions from running. Under heavy optimizer churn
    /// this lets the action backlog and the capped WAL grow, slowing startup replay. A fresh
    /// segment cannot hold any operation from before it existed, so it could report its creation
    /// version as vacuously persisted (e.g. floor `Segment::persistent_version()` on a stamped
    /// `initial_version`) and stop dragging the waterline down. Left out here to keep this change
    /// surgical: it changes the segment durability contract for every caller and deserves its own
    /// change.
    fn run_ready_post_flush_actions(
        &self,
        persisted_version: SeqNumberType,
    ) -> OperationResult<Option<SeqNumberType>> {
        let waterline = match self.failed_operation.first() {
            Some(failed) => persisted_version.min(*failed),
            None => persisted_version,
        };
        let mut ready: Vec<_> = {
            let mut actions = self.post_flush_actions.lock();
            let (ready, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut *actions)
                .into_iter()
                .partition(|action| action.ready_at <= waterline);
            *actions = keep;
            // Record the pins of the actions we are about to run while they are out of the queue, so
            // a concurrent flush still accounts for them and cannot advance the WAL acknowledge past
            // data their files still contradict. Set under the actions lock (see
            // `pending_post_flush_ack_cap`).
            *self.in_flight_ack_floor.lock() = ready.iter().map(|action| action.ack_pin).min();
            ready
        };
        // Run in `ready_at` order: an action can release a resource a later action needs to take
        // sole ownership of (a proxy keeps its shared write segment alive, and `drop_data` needs
        // sole ownership; `ready_at` grows with each optimization). Once an action does not
        // complete (`Retry` or `Err`), stop and re-queue the rest: a later action likely depends on
        // the resource the blocked one still holds. Re-queued actions keep their ack pin in effect
        // until they complete on a later flush, so a transient failure never advances the WAL
        // acknowledge past data that is still on disk.
        ready.sort_by_key(|action| action.ready_at);
        let mut first_error = None;
        let mut blocked = false;
        ready.retain_mut(|action| {
            if blocked {
                return true;
            }

            match (action.action)() {
                Ok(PostFlushOutcome::Done) => false,
                Ok(PostFlushOutcome::Retry) => {
                    blocked = true;
                    true
                }
                // Hard failure: the action is dropped (its data is being destroyed and cannot be
                // retried), the error is surfaced, and the rest is deferred to the next flush.
                Err(err) => {
                    first_error = Some(err);
                    blocked = true;
                    false
                }
            }
        });

        {
            // Re-queue survivors and clear the in-flight floor together under the actions lock:
            // survivors are back in the queue before the floor stops covering them, so the cap never
            // dips. Lock order is always actions then floor.
            let mut actions = self.post_flush_actions.lock();
            actions.extend(ready);
            *self.in_flight_ack_floor.lock() = None;
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        Ok(self.pending_post_flush_ack_cap())
    }

    /// Suggests a new maximum persisted segment version when calling `flush_all`. This can be used to make WAL acknowledge no-op operations,
    /// so we don't replay them on startup. This is especially helpful if the no-op operation is computational expensive and could cause
    /// WAL replay, and thus Qdrant startup, take a significant amount of time.
    pub fn bump_max_segment_version_overwrite(&self, op_num: SeqNumberType) {
        self.max_persisted_segment_version_overwrite
            .fetch_max(op_num, Ordering::Relaxed);
    }

    pub fn segment_ids(&self) -> Vec<SegmentId> {
        self.appendable_segments_ids()
            .into_iter()
            .chain(self.non_appendable_segments_ids())
            .collect()
    }

    /// Get a random appendable segment
    ///
    /// If you want the smallest segment, use `random_appendable_segment_with_capacity` instead.
    pub fn random_appendable_segment(&self) -> Option<LockedSegment> {
        let segment_ids: Vec<_> = self.appendable_segments_ids();
        segment_ids
            .choose(&mut rand::rng())
            .and_then(|idx| self.appendable_segments.get(idx).cloned())
    }

    /// Get the smallest appendable segment
    ///
    /// The returned segment likely has the most capacity for new points, which will help balance
    /// new incoming data over all segments we have.
    ///
    /// This attempts a non-blocking read-lock on all segments to find the smallest one. Segments
    /// that cannot be read-locked at this time are skipped. If no segment can be read-locked at
    /// all, a random one is returned.
    ///
    /// If capacity is not important use `random_appendable_segment` instead because it is cheaper.
    pub fn smallest_appendable_segment(&self) -> Option<LockedSegment> {
        let segment_ids: Vec<_> = self.appendable_segments_ids();

        // Try a non-blocking read lock on all segments and return the smallest one
        let smallest_segment = segment_ids
            .iter()
            .filter_map(|segment_id| self.get(*segment_id))
            .filter_map(|locked_segment| {
                match locked_segment
                    .get()
                    .try_read()
                    .map(|segment| segment.max_available_vectors_size_in_bytes())?
                {
                    Ok(size) => Some((locked_segment, size)),
                    Err(err) => {
                        log::error!("Failed to get segment size, ignoring: {err}");
                        None
                    }
                }
            })
            .min_by_key(|(_, segment_size)| *segment_size);
        if let Some((smallest_segment, _)) = smallest_segment {
            return Some(LockedSegment::clone(smallest_segment));
        }

        // Fall back to picking a random segment
        segment_ids
            .choose(&mut rand::rng())
            .and_then(|idx| self.appendable_segments.get(idx).cloned())
    }

    /// Selects point ids, which is stored in this segment
    fn segment_points(
        ids: &[PointIdType],
        segment: &dyn ReadSegmentEntry,
        deferred_behavior: DeferredBehavior,
    ) -> Vec<PointIdType> {
        ids.iter()
            .cloned()
            .filter(|id| segment.has_point(*id, deferred_behavior))
            .collect()
    }

    /// Select what point IDs to update and delete in each segment
    ///
    /// Each external point ID might have multiple point versions across all segments.
    ///
    /// This finds all point versions and groups them per segment. The newest point versions are
    /// selected to be updated, all older versions are marked to be deleted.
    ///
    /// Deferred points are never deleted here — the optimizer handles their lifecycle.
    ///
    /// Points that are already soft deleted are not included.
    fn find_points_to_update_and_delete(
        &self,
        ids: &[PointIdType],
    ) -> (
        AHashMap<SegmentId, Vec<PointIdType>>,
        AHashMap<SegmentId, Vec<PointIdType>>,
    ) {
        // Two-pass approach for order-independent correctness.
        //
        // Rules:
        // - Always update the latest version regardless of deferred status
        // - Never delete deferred points — optimizer handles them
        // - Delete older non-deferred copies only if the latest version has a non-deferred copy too
        // - Keep older non-deferred copies when the latest is deferred

        let segment_count = self.len().max(1);
        let default_capacity = ids.len() / segment_count;

        // Pass 1: collect all occurrences of each point across segments
        let mut all_occurrences: AHashMap<PointIdType, PointOccurrences> =
            AHashMap::with_capacity(ids.len());

        for (segment_id, segment) in self.iter() {
            let segment_arc = segment.get();
            let segment_lock = segment_arc.read();
            let segment_points =
                Self::segment_points(ids, segment_lock.deref(), DeferredBehavior::WithDeferred);
            for segment_point in segment_points {
                let Some(point_version) = segment_lock.point_version(segment_point) else {
                    continue;
                };
                let is_deferred = segment_lock.point_is_deferred(segment_point);
                all_occurrences.entry(segment_point).or_default().push((
                    segment_id,
                    point_version,
                    is_deferred,
                ));
            }
        }

        // Pass 2: for each point, determine what to update and what to delete
        let mut to_update: AHashMap<SegmentId, Vec<PointIdType>> =
            AHashMap::with_capacity(segment_count);
        let mut to_delete: AHashMap<SegmentId, Vec<PointIdType>> = AHashMap::new();

        for (point_id, occurrences) in all_occurrences {
            let latest_version = occurrences
                .iter()
                .map(|(_, version, _)| *version)
                .max()
                .unwrap();

            let latest_has_non_deferred = occurrences
                .iter()
                .any(|(_, version, is_deferred)| *version == latest_version && !*is_deferred);

            for (segment_id, version, is_deferred) in occurrences {
                if version == latest_version {
                    // Latest version: always update
                    to_update
                        .entry(segment_id)
                        .or_insert_with(|| Vec::with_capacity(default_capacity))
                        .push(point_id);
                } else if !is_deferred && latest_has_non_deferred {
                    // Older non-deferred copy: safe to delete only if the latest
                    // version also has a non-deferred copy
                    to_delete
                        .entry(segment_id)
                        .or_insert_with(|| Vec::with_capacity(default_capacity))
                        .push(point_id);
                }
                // Otherwise: deferred copies are never deleted (optimizer handles them),
                // and older non-deferred copies are kept when the latest is deferred-only
            }
        }

        // Assert each segment does not have overlapping updates and deletes
        debug_assert!(
            to_update
                .iter()
                .filter_map(|(segment_id, updates)| {
                    to_delete.get(segment_id).map(|deletes| (updates, deletes))
                })
                .all(|(updates, deletes)| {
                    let updates: HashSet<&ExtendedPointId> = HashSet::from_iter(updates);
                    let deletes = HashSet::from_iter(deletes);
                    updates.is_disjoint(&deletes)
                }),
            "segments should not have overlapping updates and deletes",
        );

        (to_update, to_delete)
    }

    pub fn apply_segments<F>(&self, mut f: F) -> OperationResult<usize>
    where
        F: FnMut(
            &mut RwLockUpgradableReadGuard<dyn SegmentEntry + 'static>,
        ) -> OperationResult<bool>,
    {
        self.apply_segments_with_id(|_id, segment| f(segment))
    }

    pub fn apply_segments_with_id<F>(&self, mut f: F) -> OperationResult<usize>
    where
        F: FnMut(
            SegmentId,
            &mut RwLockUpgradableReadGuard<dyn SegmentEntry + 'static>,
        ) -> OperationResult<bool>,
    {
        let mut processed_segments = 0;
        for (id, segment) in self.iter() {
            let is_applied = f(id, &mut segment.get().upgradable_read())?;
            processed_segments += usize::from(is_applied);
        }
        Ok(processed_segments)
    }

    pub fn apply_segments_batched<F>(&self, mut f: F) -> OperationResult<()>
    where
        F: FnMut(
            &mut RwLockWriteGuard<dyn SegmentEntry + 'static>,
            SegmentId,
        ) -> OperationResult<bool>,
    {
        loop {
            let mut did_apply = false;

            // It is important to iterate over all segments for each batch
            // to avoid blocking of a single segment with sequential updates
            for (segment_id, segment) in self.iter() {
                did_apply |= f(&mut segment.get().write(), segment_id)?;
            }

            // No segment update => we're done
            if !did_apply {
                break;
            }
        }

        Ok(())
    }

    /// Apply an operation `point_operation` to a set of points `ids`.
    ///
    /// This operation additionally checks if there are older versions of the points we are
    /// about to update, and deletes those older versions first.
    /// Older points are obsolete and updating them would bump their version,
    /// which could make the inconsistent with actual latest version of the point.
    ///
    /// In case of delete operations, we must apply them to all versions of a point. Otherwise
    /// future operations may revive deletions through older point versions.
    pub fn apply_points<F>(
        &self,
        ids: &[PointIdType],
        mut point_operation: F,
    ) -> OperationResult<usize>
    where
        F: FnMut(
            PointIdType,
            SegmentId,
            &mut RwLockWriteGuard<dyn SegmentEntry>,
        ) -> OperationResult<bool>,
    {
        let (to_update, to_delete) = self.find_points_to_update_and_delete(ids);

        // Delete old points first, because we want to handle copy-on-write in multiple proxy segments properly
        self.delete_points_from_segments(to_delete)?;

        // Apply point operations to selected segments
        let mut applied_points = 0;
        for (segment_id, points) in to_update {
            let segment = self.get(segment_id).unwrap();
            let segment_arc = segment.get();
            let mut write_segment = segment_arc.write();

            for point_id in points {
                let is_applied = point_operation(point_id, segment_id, &mut write_segment)?;
                applied_points += usize::from(is_applied);
            }
        }

        Ok(applied_points)
    }

    pub fn delete_points_from_segments(
        &self,
        to_delete: AHashMap<SegmentId, Vec<PointIdType>>,
    ) -> OperationResult<()> {
        for (segment_id, points) in to_delete {
            let segment = self.get(segment_id).unwrap();
            let segment_arc = segment.get();
            let mut write_segment = segment_arc.write();

            for point_id in points {
                if let Some(version) = write_segment.point_version(point_id) {
                    write_segment.delete_point(version, point_id)?;
                }
            }
        }
        Ok(())
    }

    /// This operation deduplicates subset of points across all segments.
    /// It scans all segments for presence of the points, detects points with the highest version,
    /// and removes all other versions of the points from all segments.
    pub fn deduplicate_points(&self, points: &[PointIdType]) -> OperationResult<()> {
        let (_to_keep, to_delete) = self.find_points_to_update_and_delete(points);
        self.delete_points_from_segments(to_delete)
    }

    /// Try to acquire read lock over the given segment with increasing wait time.
    /// Should prevent deadlock in case if multiple threads tries to lock segments sequentially.
    fn aloha_lock_segment_read(
        segment: &'_ RwLock<dyn StorageSegmentEntry>,
    ) -> RwLockReadGuard<'_, dyn StorageSegmentEntry> {
        let start = Instant::now();
        let mut interval = Duration::from_nanos(100);

        for i in 0u64.. {
            if let Some(guard) = segment.try_read_for(interval) {
                return guard;
            }

            interval = interval.saturating_mul(2);
            if interval.as_secs() >= 10 {
                log::warn!(
                    "Trying to read-lock a segment is taking a long time. This could be a deadlock and may block new updates. (waited: {:?}, attempt: {})",
                    start.elapsed(),
                    i + 1,
                );
            }
        }

        unreachable!("above loop is practically infinite");
    }

    /// Try to acquire write lock over random segment with increasing wait time.
    /// Should prevent deadlock in case if multiple threads tries to lock segments sequentially.
    pub fn aloha_random_write<F>(
        &self,
        segment_ids: &[SegmentId],
        mut apply: F,
    ) -> OperationResult<bool>
    where
        F: FnMut(SegmentId, &mut RwLockWriteGuard<dyn SegmentEntry>) -> OperationResult<bool>,
    {
        if segment_ids.is_empty() {
            return Err(OperationError::service_error(
                "No appendable segments exists, expected at least one",
            ));
        }

        let mut entries: Vec<_> = Vec::with_capacity(segment_ids.len());

        // Try to access each segment first without any timeout (fast)
        for segment_id in segment_ids {
            let segment_opt = self.get(*segment_id).map(|x| x.get());
            match segment_opt {
                None => {}
                Some(segment_lock) => {
                    match segment_lock.try_write() {
                        None => {}
                        Some(mut lock) => return apply(*segment_id, &mut lock),
                    }
                    // save segments for further lock attempts
                    entries.push((*segment_id, segment_lock))
                }
            };
        }

        let mut rng = rand::rng();
        let (segment_id, segment_lock) = entries.choose(&mut rng).unwrap();
        let mut segment_write = segment_lock.write();
        apply(*segment_id, &mut segment_write)
    }

    /// Apply an operation `point_operation` to a set of points `ids`, and, if necessary, move the
    /// points into appendable segments.
    ///
    /// If the segment containing the point is appendable, then point is updated in-place without moving.
    /// If the segment containing the point is immutable, then point is moved to a random appendable segment.
    ///
    /// Returns set of point ids which were successfully (already) applied to segments.
    ///
    /// `point_cow_operation` receives the moved point's vectors twice: as
    /// storage-native bytes (as read from the source; remove a named vector by
    /// `retain`ing on the list) and as an initially empty decoded overlay
    /// (insert fresh vectors there to overwrite names; entries may borrow from
    /// the operation data via `'op`). Untouched names travel to the
    /// destination as verbatim bytes, which keeps requantizing storages
    /// (TurboQuant-as-datatype) lossless across moves.
    ///
    /// # Warning
    ///
    /// This function must not be used to apply point deletions, and [`apply_points`] must be used
    /// instead. There are two reasons for this:
    ///
    /// 1. moving a point first and deleting it after is unnecessary overhead.
    /// 2. this leaves older point versions in place, which may accidentally be revived by some
    ///    other operation later.
    pub fn apply_points_with_conditional_move<'op, F, G>(
        &self,
        op_num: SeqNumberType,
        ids: &[PointIdType],
        point_operation: F,
        point_cow_operation: G,
        max_segment_size_bytes: Option<NonZeroUsize>,
    ) -> OperationResult<AHashSet<PointIdType>>
    where
        F: FnMut(PointIdType, &mut RwLockWriteGuard<dyn SegmentEntry>) -> OperationResult<bool>,
        G: FnMut(
            PointIdType,
            &mut SmallVec<[(VectorNameBuf, Vec<u8>); 1]>,
            &mut NamedVectors<'op>,
            &mut Payload,
        ),
    {
        self.apply_points_with_conditional_move_impl(
            op_num,
            ids,
            point_operation,
            point_cow_operation,
            max_segment_size_bytes,
            true,
        )
    }

    /// Same as [`Self::apply_points_with_conditional_move`], for operations that
    /// replace the whole point (upsert).
    ///
    /// A moved point's existing vectors and payload are not read from the source
    /// segment: `point_cow_operation` receives empty buffers and must fill in the
    /// complete new point. This avoids reading data that would be discarded anyway,
    /// which on cold (evicted) storages means random disk reads per moved point.
    pub fn apply_points_with_conditional_replace<'op, F, G>(
        &self,
        op_num: SeqNumberType,
        ids: &[PointIdType],
        point_operation: F,
        point_cow_operation: G,
        max_segment_size_bytes: Option<NonZeroUsize>,
    ) -> OperationResult<AHashSet<PointIdType>>
    where
        F: FnMut(PointIdType, &mut RwLockWriteGuard<dyn SegmentEntry>) -> OperationResult<bool>,
        G: FnMut(
            PointIdType,
            &mut SmallVec<[(VectorNameBuf, Vec<u8>); 1]>,
            &mut NamedVectors<'op>,
            &mut Payload,
        ),
    {
        self.apply_points_with_conditional_move_impl(
            op_num,
            ids,
            point_operation,
            point_cow_operation,
            max_segment_size_bytes,
            false,
        )
    }

    /// `read_source_point`: whether the CoW move reads the point's existing
    /// vectors and payload from the source segment and hands them to
    /// `point_cow_operation`. If `false`, the callback gets empty buffers.
    fn apply_points_with_conditional_move_impl<'op, F, G>(
        &self,
        op_num: SeqNumberType,
        ids: &[PointIdType],
        mut point_operation: F,
        mut point_cow_operation: G,
        max_segment_size_bytes: Option<NonZeroUsize>,
        read_source_point: bool,
    ) -> OperationResult<AHashSet<PointIdType>>
    where
        F: FnMut(PointIdType, &mut RwLockWriteGuard<dyn SegmentEntry>) -> OperationResult<bool>,
        G: FnMut(
            PointIdType,
            &mut SmallVec<[(VectorNameBuf, Vec<u8>); 1]>,
            &mut NamedVectors<'op>,
            &mut Payload,
        ),
    {
        let mut destination_cache: Option<Vec<SegmentId>> = None;

        let mut applied_points: AHashSet<PointIdType> = Default::default();
        let stopped = AtomicBool::new(false);

        let _ = self.apply_points(ids,  |point_id, idx, write_segment| {
            if let Some(point_version) = write_segment.point_version(point_id)
                && point_version >= op_num
            {
                applied_points.insert(point_id);
                return Ok(false);
            }

            let can_apply_operation = !write_segment.is_proxy() && write_segment.is_appendable();

            let is_applied = if can_apply_operation {
                point_operation(point_id, write_segment)?
            } else {
                let candidates =
                    self.cow_destination_candidates(&mut destination_cache, max_segment_size_bytes);
                self.aloha_random_write(
                    &self.acyclic_cow_destinations(idx, candidates),
                    |appendable_idx, appendable_write_segment| {
                        // If we are moving point from one segment to another,
                        // we must guarantee, that data in new segment will be persisted before
                        // deleting point from old segment.
                        // Do ensure that, we add a flush dependency
                        self.flush_dependency
                            .lock()
                            .add_dependency(idx, appendable_idx, op_num);

                        // Read the latest head of the point, including a
                        // deferred head that is invisible to ordinary
                        // (`VisibleOnly`) reads. A deferred source point would
                        // otherwise yield no record, surfacing as a spurious
                        // "No point with id ... found" on a plain upsert that
                        // races a `prevent_unoptimized` optimization.
                        //
                        // Vectors are read as storage-native bytes: names the
                        // operation does not touch travel verbatim, avoiding
                        // the lossy dequantize→requantize round-trip of
                        // TurboQuant-as-datatype storages.
                        let (mut raw_vectors, mut payload) = if read_source_point {
                            let mut record = write_segment
                                .retrieve_raw(
                                    &[point_id],
                                    &WithVector::Bool(true),

                                    &stopped,
                                    DeferredBehavior::WithDeferred,
                                )?
                                .remove(&point_id)
                                .ok_or(OperationError::PointIdError {
                                    missed_point_id: point_id,
                                })?;

                            let raw_vectors = record.vectors.take().unwrap_or_default();
                            // The `SetPayload` callback below merges into the parsed
                            // payload, so a stored blob is decoded here.
                            let payload = record
                                .payload
                                .as_ref()
                                .map(RawPayload::decode)
                                .transpose()?
                                .unwrap_or_default();
                            (raw_vectors, payload)
                        } else {
                            // The whole point is replaced: nothing of the source
                            // survives, so only check that the point exists here
                            // (including a deferred head, like the read branch).
                            if !write_segment.has_point(point_id, DeferredBehavior::WithDeferred) {
                                return Err(OperationError::PointIdError {
                                    missed_point_id: point_id,
                                });
                            }
                            (SmallVec::new(), Payload::default())
                        };
                        let mut updated_vectors = NamedVectors::default();

                        point_cow_operation(
                            point_id,
                            &mut raw_vectors,
                            &mut updated_vectors,
                            &mut payload,
                        );

                        // Names overlaid with fresh data don't travel as bytes.
                        raw_vectors
                            .retain(|(name, _)| updated_vectors.get(name).is_none());

                        // Byte portability requires encoding-compatible vector
                        // configs on both sides (size, distance, datatype,
                        // multivector config). Segment-role fields — storage
                        // type, index, quantization — legitimately differ
                        // between an optimized source and an appendable
                        // destination; `check_compatible` ignores them.
                        debug_assert!(
                            raw_vectors.iter().all(|(name, _)| {
                                let src = write_segment.config();
                                let dst = appendable_write_segment.config();
                                let dense = (src.vector_data.get(name), dst.vector_data.get(name));
                                let sparse = (
                                    src.sparse_vector_data.get(name),
                                    dst.sparse_vector_data.get(name),
                                );
                                match (dense, sparse) {
                                    ((Some(src), Some(dst)), (None, None)) => {
                                        src.check_compatible(dst).is_ok()
                                    }
                                    ((None, None), (Some(src), Some(dst))) => {
                                        src.check_compatible(dst).is_ok()
                                    }
                                    _ => false,
                                }
                            }),
                            "CoW raw move requires encoding-compatible vector configs on source and destination",
                        );

                        // One fused write: issuing raw vectors, updated vectors and
                        // payload as separate operations would clone the point once
                        // per step on append-only destinations.
                        appendable_write_segment.upsert_moved_point(
                            op_num,
                            point_id,
                            &raw_vectors,
                            updated_vectors,
                            &payload,

                        )?;

                        // Keep the source of the CoW operation as the deferred point is invisible until indexing.
                        if !appendable_write_segment.point_is_deferred(point_id) {
                            write_segment.delete_point(op_num, point_id)?;
                        }

                        Ok(true)
                    },
                )?
            };
            applied_points.insert(point_id);
            Ok(is_applied)
        })?;
        Ok(applied_points)
    }

    /// Out of a list of point IDs, select only those that exist in at least one segment.
    ///
    /// Optimized for many segments and long lists of IDs:
    /// - Removes found IDs from consideration for subsequent segments
    /// - Early terminates when all IDs are found
    /// - Pre-allocates result set
    pub fn select_existing_points(&self, ids: Vec<PointIdType>) -> AHashSet<PointIdType> {
        let mut remaining_ids = ids;
        if remaining_ids.is_empty() {
            return AHashSet::new();
        }

        let mut existing_points = AHashSet::with_capacity(remaining_ids.len());

        // Iterate through segments in proper order (non-appendable first for consistency)
        for segment in self.non_appendable_then_appendable_segments() {
            let segment_guard = segment.get().read();

            // Partition remaining IDs: found ones go to existing_points, rest stay in remaining
            remaining_ids.retain(|&id| {
                if segment_guard.has_point(id, DeferredBehavior::WithDeferred) {
                    existing_points.insert(id);
                    false // Remove from remaining
                } else {
                    true // Keep in remaining
                }
            });

            // Early termination if all points found
            if remaining_ids.is_empty() {
                break;
            }
        }

        existing_points
    }

    /// Create a new appendable segment and add it to the segment holder.
    ///
    /// The segment configuration is sourced from the given collection parameters.
    pub fn create_appendable_segment(
        &mut self,
        segments_path: &Path,
        segment_config: SegmentConfig,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        deferred_internal_id: Option<PointOffsetType>,
    ) -> OperationResult<LockedSegment> {
        let (segment, token) = self.build_tmp_segment(
            segments_path,
            Some(segment_config),
            payload_index_schema,
            deferred_internal_id,
            true,
        )?;
        // Register the new segment ASAP — it exists on disk, so it must be in the manifest. No-op
        // when no manifest is attached yet (e.g. during shard load).
        self.sync_segment_manifest(Some(token))?;
        self.add_new_locked(segment.clone());
        Ok(segment)
    }

    /// Build a temporary appendable segment, usually for proxying writes into.
    ///
    /// The segment configuration is sourced from the given collection parameters. If none is
    /// specified this will fall back and clone the configuration of any existing appendable
    /// segment in the segment holder.
    ///
    /// # Errors
    ///
    /// Errors if:
    /// - building the segment fails
    /// - no segment configuration is provided, and no appendable segment is in the segment holder
    ///
    /// # Warning
    ///
    /// This builds a segment on disk, but does NOT add it to the current segment holder. That must
    /// be done explicitly. `save_version` must be true for the segment to be loaded when Qdrant
    /// restarts.
    pub fn build_tmp_segment(
        &self,
        segments_path: &Path,
        segment_config: Option<SegmentConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        deferred_internal_id: Option<PointOffsetType>,
        save_version: bool,
    ) -> OperationResult<(LockedSegment, NewSegmentToken)> {
        let config = match segment_config {
            // Base config on collection params
            Some(config) => config,

            // Fall back: base config on existing appendable segment
            None => self
                .random_appendable_segment()
                .ok_or_else(|| {
                    OperationError::service_error(
                        "No existing segment to source temporary segment configuration from",
                    )
                })?
                .get()
                .read()
                .config()
                .clone(),
        };

        let (mut segment, token) =
            build_segment(segments_path, &config, deferred_internal_id, save_version)?;

        let _scope = ambient::unmeasured_guard(reason("Internal operation"));

        let payload_schema_lock = payload_index_schema.read();
        for (key, schema) in payload_schema_lock.schema.iter() {
            segment.create_field_index(0, key, Some(schema))?;
        }

        Ok((LockedSegment::new(segment), token))
    }

    /// Method tries to remove the segment with the given ID under the following conditions:
    ///
    /// - The segment exists in the holder, if not - it is ignored.
    /// - The segment is a raw segment and not some special proxy segment.
    /// - The segment is empty.
    /// - We are not removing the last appendable segment.
    ///
    /// A removed segment leaves the segment manifest now, and its files are deleted after the next
    /// flush, see [`Self::register_segment_drop`].
    ///
    /// Returns `true` if the segment was removed, `false` otherwise.
    pub fn remove_segment_if_not_needed(&mut self, segment_id: SegmentId) -> bool {
        let tmp_segment = {
            let mut segments = self.remove(&[segment_id]);
            if segments.is_empty() {
                // Seems like segment is already removed, ignore
                return false;
            }
            assert_eq!(segments.len(), 1, "expected exactly one segment");
            segments.pop().unwrap()
        };

        // Append a temp segment to collection if it is not empty or there is no other appendable segment
        if !self.has_appendable_segment()
            || !tmp_segment.get().read().is_empty()
            || !tmp_segment.is_original()
        {
            log::trace!(
                "Keeping temporary segment with {} points",
                tmp_segment.get().read().available_point_count(),
            );
            self.add_existing_locked(segment_id, tmp_segment);
            false
        } else {
            log::trace!("Dropping temporary segment with no changes");

            // This runs while updates are blocked. Deleting the files waits for readers that
            // still use the segment, so do it after the next flush, outside the holder lock.
            let ack_pin = tmp_segment.get().read().persistent_version();
            self.register_segment_drop(0, ack_pin, tmp_segment);

            // A temp segment is listed in the segment manifest. Remove it there before its files
            // are deleted, so a reader that reloads never finds a listed segment without files.
            if let Err(err) = self.sync_segment_manifest(None) {
                log::warn!(
                    "Failed to update segment manifest after removing temporary segment \
                     {segment_id}: {err}",
                );
            }

            true
        }
    }

    pub fn report_optimizer_error<E: ToString>(&mut self, error: E) {
        // Save only the first error
        // If is more likely to be the real cause of all further problems
        if self.optimizer_errors.is_none() {
            self.optimizer_errors = Some(error.to_string());
        }
    }

    /// Duplicated points can appear in case of interrupted optimization.
    /// LocalShard can still work with duplicated points, but it is better to remove them.
    /// Duplicated points should not affect the search results.
    ///
    /// Checks all segments and removes duplicated and outdated points.
    /// If two points have the same id, the point with the highest version is kept.
    /// If two points have the same id and version, the copy in the most recently built segment is
    /// kept, or in the one with the most points if that doesn't tell them apart.
    pub fn deduplicate_points_tasks(&self) -> Vec<impl Fn() -> OperationResult<usize> + 'static> {
        let points_to_remove = self.find_duplicated_points();

        points_to_remove
            .into_iter()
            .map(|(segment_id, points)| {
                let locked_segment = self.get(segment_id).unwrap().clone();

                move || {
                    let mut removed_points = 0;
                    let segment_arc = locked_segment.get();
                    let mut write_segment = segment_arc.write();

                    let _scope = ambient::unmeasured_guard(reason("Internal operation"));

                    for &point_id in &points {
                        if let Some(point_version) = write_segment.point_version(point_id) {
                            removed_points += 1;
                            write_segment.delete_point(point_version, point_id)?;
                        }
                    }

                    log::trace!("Deleted {removed_points} points from segment {segment_id} to deduplicate: {points:?}");

                    OperationResult::Ok(removed_points)
                }
            })
            .collect::<Vec<_>>()
    }

    pub fn find_duplicated_points(&self) -> AHashMap<SegmentId, Vec<PointIdType>> {
        struct DedupPoint {
            segment_id: SegmentId,
            /// Position of the segment in the order of preference for copies of the same version.
            segment_rank: usize,
            point_id: PointIdType,
            version: Option<SeqNumberType>,
            is_deferred: bool,
        }

        // Dedup needs to enumerate all points in every segment, which is only
        // available on a concrete `Segment`. Proxy segments cannot be enumerated
        // this way (their internals span a wrapped read segment plus an
        // in-memory write segment), so we panic if one shows up here — matching
        // the pre-existing behavior when `iter_points` was a trait method that
        // `unimplemented!()`'d for proxies.
        let segments = self
            .iter()
            .map(|(segment_id, locked_segment)| match locked_segment {
                LockedSegment::Original(segment) => (segment_id, segment.as_ref()),
                LockedSegment::Proxy(_) => panic!(
                    "deduplicate_points cannot enumerate points of proxy segment {segment_id}",
                ),
            })
            .collect::<Vec<_>>();
        let locked_segments = segments
            .iter()
            .map(|(segment_id, segment)| (*segment_id, segment.read()))
            .collect::<BTreeMap<_, _>>();

        // Copies of the same version are usually left by an interrupted optimization: one is in a
        // source segment, the other in the segment built from it. Prefer the newest segment, so the
        // result of the optimization is kept. An optimized segment has the highest version of its
        // sources as initial version, plain appendable segments have none and come last.
        // Size can't tell them apart: rebuilding a single segment keeps its point count, and later
        // deletes make the new segment smaller than its source.
        //
        // If segments are equally new, prefer the larger one. Spreading copies over many segments
        // leaves each HNSW graph with mostly deleted points, which hurts search recall.
        //
        // Segment IDs depend on the order in which segments finished loading, so break ties by
        // UUID to keep the same copies on each load.
        let ranked_segments = locked_segments
            .iter()
            .sorted_by_key(|(_, segment)| {
                (
                    Reverse(segment.initial_version),
                    Reverse(segment.available_point_count()),
                    segment.segment_uuid(),
                )
            })
            .enumerate();

        // Iterator produces groups of points by point ID
        let point_group_iter = ranked_segments
            .map(|(segment_rank, (&segment_id, segment))| {
                segment.iter_points().map(move |point_id| DedupPoint {
                    segment_id,
                    segment_rank,
                    point_id,
                    version: None,
                    is_deferred: false,
                })
            })
            .kmerge_by(|a, b| a.point_id < b.point_id)
            .chunk_by(|entry| entry.point_id);

        let mut points = Vec::new();
        let mut points_to_remove: AHashMap<SegmentId, Vec<PointIdType>> = AHashMap::new();

        for (point_id, group_iter) in &point_group_iter {
            // Fill buffer with points of current chunk, need at least 2 points to deduplicate
            points.clear();
            points.extend(group_iter);
            if points.len() < 2 {
                continue;
            }

            // Enrich with point version and deferred status
            for dedup_point in &mut points {
                let segment = &locked_segments[&dedup_point.segment_id];
                dedup_point.version = segment.point_version(point_id);
                dedup_point.is_deferred = segment.point_is_deferred(point_id);
            }

            // Sort points from highest to lowest version
            // If versions are equal, sort by segment rank to make the order deterministic.
            points.sort_unstable_by_key(|p| (Reverse(p.version), p.segment_rank));

            let latest_version = points[0].version;

            // Check if the latest version has a non-deferred copy
            let latest_has_non_deferred = points
                .iter()
                .any(|p| p.version == latest_version && !p.is_deferred);

            // Decide which copies to remove:
            // - Deferred: keep the first, remove duplicates
            // - Non-deferred with latest version: keep the first (the winner)
            // - Older non-deferred: remove only if the latest has a non-deferred copy
            //   (otherwise keep visible until the deferred point is indexed)
            let mut kept_deferred = false;
            let mut kept_non_deferred = false;

            for dedup_point in &points {
                let should_remove = if dedup_point.is_deferred {
                    let duplicate = kept_deferred;
                    kept_deferred = true;
                    duplicate
                } else if dedup_point.version == latest_version && !kept_non_deferred {
                    kept_non_deferred = true;
                    false
                } else {
                    latest_has_non_deferred
                };

                if should_remove {
                    points_to_remove
                        .entry(dedup_point.segment_id)
                        .or_default()
                        .push(dedup_point.point_id);
                }
            }
        }

        points_to_remove
    }
}
