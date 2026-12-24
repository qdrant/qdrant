use std::path::Path;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::bitvec::BitSlice;
#[cfg(target_os = "linux")]
use common::cpu::linux_low_thread_priority;
use common::progress_tracker::ProgressTracker;
use common::types::PointOffsetType;
use itertools::Itertools as _;
use parking_lot::Mutex;

use super::{StorageType, StructPayloadIndex};
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::index_selector::{IndexSelector, wipe_field_dirs};
use crate::index::field_index::{FieldIndex, FieldIndexBuilder, FieldIndexBuilderTrait as _};
use crate::index::payload_config::FullPayloadIndexType;
use crate::index::{BuildIndexResult, PayloadIndex as _};
use crate::payload_storage::PayloadStorageRead;
use crate::types::{
    Payload, PayloadContainer, PayloadFieldSchema, PayloadKeyType, PayloadKeyTypeRef,
};

/// A field to index, with its schema and the progress of its build.
pub type FieldToIndex = (PayloadKeyType, PayloadFieldSchema, ProgressTracker);

type BuiltField = (PayloadKeyType, PayloadFieldSchema, BuildIndexResult);

impl StructPayloadIndex {
    /// Index several fields, building up to `threads` of them at the same time.
    ///
    /// Builds of different fields only read the payload storage and the id tracker, and each
    /// one writes to directories of its own.
    pub fn set_indexed_parallel(
        &mut self,
        fields: Vec<FieldToIndex>,
        threads: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<()> {
        let threads = threads.min(fields.len());
        if threads <= 1 {
            for (field, payload_schema, progress) in fields {
                progress.start();
                self.set_indexed(&field, payload_schema)?;
                check_process_stopped(stopped)?;
            }
            return Ok(());
        }

        for (field, payload_schema, _) in &fields {
            self.drop_index_if_incompatible(field, payload_schema)?;
        }

        for (field, payload_schema, result) in self.build_parallel(fields, threads, stopped)? {
            match result {
                BuildIndexResult::Built(indexes) => {
                    self.apply_index(field, payload_schema, indexes)?;
                }
                BuildIndexResult::AlreadyBuilt => {}
                BuildIndexResult::IncompatibleSchema => {
                    return Err(OperationError::service_error(format!(
                        "Incompatible schema for field `{field}`. Please drop the index first."
                    )));
                }
            }
        }
        Ok(())
    }

    /// Build the indexes of `fields` on `threads` threads, without applying them. No other
    /// build starts after one failed.
    fn build_parallel(
        &self,
        fields: Vec<FieldToIndex>,
        threads: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<Vec<BuiltField>> {
        let handoff = ambient::current();
        let queue = Mutex::new(fields.into_iter());

        let results = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..threads)
                .map(|i| {
                    let handoff = handoff.clone();
                    let queue = &queue;
                    std::thread::Builder::new()
                        .name(format!("build-field-{i}"))
                        .spawn_scoped(scope, move || {
                            let _scope = handoff.into_scope();
                            self.build_queued(queue, stopped)
                        })
                })
                .collect::<Result<_, _>>()?;

            let mut results = Vec::with_capacity(threads);
            for worker in workers {
                match worker.join() {
                    Ok(built) => results.push(built),
                    Err(panic) => std::panic::resume_unwind(panic),
                }
            }
            Ok::<_, std::io::Error>(results)
        })?;
        check_process_stopped(stopped)?;

        let built: Vec<_> = results.into_iter().try_collect()?;
        Ok(built.into_iter().flatten().collect())
    }

    /// Worker of [`Self::build_parallel`]: build fields until the queue is empty, and empty it
    /// on failure.
    fn build_queued(
        &self,
        queue: &Mutex<std::vec::IntoIter<FieldToIndex>>,
        stopped: &AtomicBool,
    ) -> OperationResult<Vec<BuiltField>> {
        // Like the HNSW build, interfere less with serving traffic
        #[cfg(target_os = "linux")]
        if let Err(err) = linux_low_thread_priority() {
            log::debug!("Failed to set low thread priority for field indexing, ignoring: {err}");
        }

        let mut built = Vec::new();
        loop {
            let next = queue.lock().next();
            let Some((field, payload_schema, progress)) = next else {
                return Ok(built);
            };
            progress.start();
            let result = check_process_stopped(stopped)
                .map_err(OperationError::from)
                .and_then(|()| self.build_index(&field, &payload_schema));
            match result {
                Ok(result) => built.push((field, payload_schema, result)),
                Err(err) => {
                    *queue.lock() = Vec::new().into_iter();
                    return Err(err);
                }
            }
        }
    }

    pub fn build_field_indexes(
        &self,
        field: PayloadKeyTypeRef,
        payload_schema: &PayloadFieldSchema,
    ) -> OperationResult<Vec<FieldIndex>> {
        // A build must start from a clean slate: files can be left behind by a build
        // that crashed before its config entry was written, or by an index that
        // failed to load. Appendable builders open existing storages, so leftovers
        // would leak stale postings into the fresh build.
        wipe_field_dirs(&self.path, field)?;

        // Note: durability of the state this build reads (id tracker, payload storage)
        // is the caller's responsibility. Component flushers must not be invoked here:
        // flusher executions are serialized end-to-end with their capture by the shard
        // flush pipeline, and an extra flush run between another flusher's capture and
        // execution corrupts storage (Gridstore double-frees superseded blocks). The
        // live update path pins the observed state by flushing the whole segment under
        // that serialization before building (`shard::update::create_field_index`).
        let payload_storage = self.payload.borrow();
        let id_tracker_borrow = self.id_tracker.borrow();
        let mut builders = field_builders(
            &self.selector(payload_schema),
            field,
            payload_schema,
            id_tracker_borrow.deleted_point_bitslice(),
            id_tracker_borrow.total_point_count(),
            self.journaled,
        )?;

        payload_storage.iter(|point_id, point_payload| {
            if id_tracker_borrow.is_deleted_point(point_id) {
                return Ok(true);
            }
            for builder in &mut builders {
                let values = point_payload.get_value(builder.input_path(field));
                builder.add_point(point_id, &values)?;
            }
            Ok(true)
        })?;

        builders
            .into_iter()
            .map(|builder| builder.finalize())
            .collect()
    }

    /// Build a field index by reusing its already-persisted files, loaded in
    /// the representation requested by `payload_schema` (honoring a changed
    /// `on_disk` flag), instead of rebuilding it from payload storage. Falls
    /// back to a full rebuild if the files cannot be loaded.
    pub(super) fn reuse_or_build_index(
        &self,
        field: PayloadKeyTypeRef,
        payload_schema: &PayloadFieldSchema,
    ) -> OperationResult<BuildIndexResult> {
        // Per-element indexes keep an element map next to the inner index, rebuilding
        // is simpler than reopening both in another mode
        if payload_schema.nested().is_some() {
            return Ok(BuildIndexResult::Built(
                self.build_field_indexes(field, payload_schema)?,
            ));
        }

        let loaded = {
            let selector = self.selector(payload_schema);
            let id_tracker = self.id_tracker.borrow();
            let deleted_points = id_tracker.deleted_point_bitslice();
            match selector.new_index(field, payload_schema, false, deleted_points)? {
                Some(mut indexes) => {
                    if let Some(null_index) = selector.new_null_index(
                        field,
                        false,
                        id_tracker.total_point_count(),
                        deleted_points,
                        selector.default_mutability(),
                    )? {
                        indexes.push(null_index);
                    }
                    Some(indexes)
                }
                None => None,
            }
        };

        match loaded {
            Some(indexes) => Ok(BuildIndexResult::Built(indexes)),
            None => Ok(BuildIndexResult::Built(
                self.build_field_indexes(field, payload_schema)?,
            )),
        }
    }

    pub(super) fn clear_index_for_point(
        &mut self,
        point_id: PointOffsetType,
    ) -> OperationResult<()> {
        for field_indexes in self.field_indexes.values_mut() {
            for index in field_indexes {
                index.remove_point(point_id)?;
            }
        }
        Ok(())
    }
}

fn field_builders(
    selector: &IndexSelector,
    field: PayloadKeyTypeRef,
    payload_schema: &PayloadFieldSchema,
    deleted: &BitSlice,
    total_point_count: usize,
    journaled: bool,
) -> OperationResult<Vec<FieldIndexBuilder>> {
    let mut builders = selector.index_builder(field, payload_schema, deleted)?;

    // Special null index complements every index. Seed it with the segment's total
    // point count so `iter_falses()` returns points that are missing from payload
    // storage (e.g. after `clear_payload`), matching the regular "no value" points.
    // Bug: <https://github.com/qdrant/qdrant/issues/8723>
    builders.push(selector.null_builder(field, payload_schema, total_point_count)?);

    for index in &mut builders {
        index.init()?;
        if !journaled {
            index.disable_journal();
        }
    }
    Ok(builders)
}

/// Builds without opening the segment; recording the indexes in its payload config is the caller's.
pub fn build_detached_field_indexes(
    dir: &Path,
    storage_type: StorageType,
    field: PayloadKeyTypeRef,
    payload_schema: &PayloadFieldSchema,
    payload_storage: &impl PayloadStorageRead,
    id_tracker: &impl IdTrackerRead,
    mut on_payload: impl FnMut(&Payload) -> OperationResult<()>,
) -> OperationResult<Vec<FullPayloadIndexType>> {
    wipe_field_dirs(dir, field)?;
    let selector = match storage_type {
        StorageType::Appendable => IndexSelector::Appendable { dir },
        StorageType::NonAppendable => IndexSelector::NonAppendable {
            dir,
            memory: payload_schema.memory_placement(),
        },
    };
    let total_point_count = id_tracker.total_point_count();
    let mut builders = field_builders(
        &selector,
        field,
        payload_schema,
        id_tracker.deleted_point_bitslice(),
        total_point_count,
        false,
    )?;

    payload_storage.iter(|point_id, payload| {
        // Payload storage may hold slots past the id tracker's total that no point owns yet.
        if point_id as usize >= total_point_count || id_tracker.is_deleted_point(point_id) {
            return Ok(true);
        }
        on_payload(payload)?;
        for builder in &mut builders {
            let values = payload.get_value(builder.input_path(field));
            builder.add_point(point_id, &values)?;
        }
        Ok(true)
    })?;

    builders
        .into_iter()
        .map(|builder| {
            let index = builder.finalize()?;
            index.flusher()()?;
            Ok(index.get_full_index_type())
        })
        .collect()
}
