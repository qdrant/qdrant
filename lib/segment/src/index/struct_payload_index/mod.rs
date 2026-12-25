mod build;
mod bulk_build;
mod nested;
mod payload_index;
mod read_view;

pub use build::build_detached_field_indexes;
pub use read_view::{IdsConditionChecker, MaterializationHint, StructPayloadIndexReadView};

pub mod read_only;
#[cfg(test)]
mod tests;
pub mod update_only;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::defaults::log_load_timing;
use common::reason::reason;
use fs_err as fs;

use super::field_index::index_selector::IndexSelector;
use super::field_index::{FieldIndex, FieldIndexRead as _};
use super::payload_config::{FullPayloadIndexType, PayloadFieldSchemaWithIndexType};
use crate::common::operation_error::OperationResult;
use crate::common::utils::IndexesMap;
use crate::id_tracker::{IdTrackerEnum, IdTrackerRead};
use crate::index::payload_config::PayloadConfig;
use crate::index::visited_pool::VisitedPool;
use crate::payload_storage::payload_storage_enum::PayloadStorageEnum;
use crate::types::{PayloadFieldSchema, PayloadKeyType, VectorNameBuf};
use crate::vector_storage::VectorStorageEnum;

/// Desired storage type for payload indices of a segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageType {
    Appendable,
    NonAppendable,
}

impl StorageType {
    /// Storage type for payload indices of a segment, given whether the segment is appendable.
    pub fn from_appendable(appendable: bool) -> Self {
        if appendable {
            StorageType::Appendable
        } else {
            StorageType::NonAppendable
        }
    }
}

/// Whether opening a payload index may create missing index data or must only load existing data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexLoadMode {
    /// Create missing index data while loading.
    CreateIfMissing,
    /// Only load existing index data.
    LoadExisting,
}

/// `PayloadIndex` implementation, which actually uses index structures for providing faster search
#[derive(Debug)]
pub struct StructPayloadIndex {
    /// Payload storage
    pub(super) payload: Arc<AtomicRefCell<PayloadStorageEnum>>,
    /// Used for `has_id` condition and estimating cardinality
    pub(super) id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
    /// Vector storages for each field, used for `has_vector` condition
    pub(super) vector_storages: HashMap<VectorNameBuf, Arc<AtomicRefCell<VectorStorageEnum>>>,
    /// Indexes, associated with fields
    pub field_indexes: IndexesMap,
    config: PayloadConfig,
    /// Root of index persistence dir
    path: PathBuf,
    /// Used to select unique point ids
    pub(super) visited_pool: VisitedPool,
    /// Desired storage type for payload indices, used in builder to pick correct type
    storage_type: StorageType,
    /// Whether the value mappings of field indices built from now on are journaled, see
    /// [`Self::disable_journal`]
    journaled: bool,
}

impl StructPayloadIndex {
    fn config_path(&self) -> PathBuf {
        PayloadConfig::get_config_path(&self.path)
    }

    /// Don't journal the value mappings of field indices built from now on, see
    /// [`Blobstore::disable_journal`](blobstore::Blobstore::disable_journal).
    pub fn disable_journal(&mut self) {
        self.journaled = false;
    }

    pub(super) fn save_config(&self) -> OperationResult<()> {
        let config_path = self.config_path();
        self.config.save(&config_path)
    }

    fn load_all_fields(&mut self, create_if_missing: bool) -> OperationResult<()> {
        let mut field_indexes: IndexesMap = Default::default();

        let mut indices = std::mem::take(&mut self.config.indices);
        let mut is_dirty = false;

        let threads = payload_index_load_threads().min(indices.len());
        let loaded = if threads <= 1 {
            let mut loaded = Vec::with_capacity(indices.len());
            for (field, payload_schema) in indices.iter_mut() {
                let started = Instant::now();
                let result = self.load_from_db(field, payload_schema, create_if_missing);
                log_load_timing(&self.path, &format!("field `{field}`"), started);
                loaded.push((field.clone(), result?));
            }
            loaded
        } else {
            self.load_fields_parallel(&mut indices, create_if_missing, threads)?
        };

        for (field, (field_index, dirty)) in loaded {
            field_indexes.insert(field, field_index);
            is_dirty |= dirty;
        }

        // Put updated payload schemas back into the config
        self.config.indices = indices;

        if is_dirty {
            self.save_config()?;
        }

        self.field_indexes = field_indexes;
        Ok(())
    }

    /// Load field indexes on `threads` threads.
    ///
    /// Each field index is opened independently. On a high-latency disk, opening one is mostly
    /// waiting on reads, so loading several at once keeps more reads in flight.
    #[expect(clippy::type_complexity)]
    fn load_fields_parallel(
        &self,
        indices: &mut super::payload_config::PayloadIndices,
        create_if_missing: bool,
        threads: usize,
    ) -> OperationResult<Vec<(PayloadKeyType, (Vec<FieldIndex>, bool))>> {
        let handoff = ambient::current();
        let queue = parking_lot::Mutex::new(indices.iter_mut());
        let results: Vec<(PayloadKeyType, OperationResult<(Vec<FieldIndex>, bool)>)> =
            std::thread::scope(|scope| {
                let workers: Vec<_> = (0..threads)
                    .map(|i| {
                        let handoff = handoff.clone();
                        let queue = &queue;
                        std::thread::Builder::new()
                            .name(format!("load-field-{i}"))
                            .spawn_scoped(scope, move || {
                                let _scope = handoff.into_scope();
                                let mut out = Vec::new();
                                loop {
                                    let Some((field, payload_schema)) = queue.lock().next() else {
                                        break;
                                    };
                                    let started = Instant::now();
                                    let result =
                                        self.load_from_db(field, payload_schema, create_if_missing);
                                    log_load_timing(
                                        &self.path,
                                        &format!("field `{field}`"),
                                        started,
                                    );
                                    let failed = result.is_err();
                                    out.push((field.clone(), result));
                                    if failed {
                                        break;
                                    }
                                }
                                out
                            })
                    })
                    .collect::<Result<_, _>>()?;
                let mut results = Vec::new();
                for worker in workers {
                    match worker.join() {
                        Ok(out) => results.extend(out),
                        Err(panic) => std::panic::resume_unwind(panic),
                    }
                }
                Ok::<_, std::io::Error>(results)
            })?;
        results
            .into_iter()
            .map(|(field, result)| result.map(|loaded| (field, loaded)))
            .collect()
    }

    fn load_from_db(
        &self,
        field: &PayloadKeyType,
        // TODO: refactor this and remove the &mut reference.
        payload_schema: &mut PayloadFieldSchemaWithIndexType,
        create_if_missing: bool,
    ) -> OperationResult<(Vec<FieldIndex>, bool)> {
        let id_tracker_borrow = self.id_tracker.borrow();
        let deleted_points = id_tracker_borrow.deleted_point_bitslice();
        let mut rebuild = false;
        let mut load_error = None;
        let mut is_dirty = false;

        let nested = payload_schema.schema.nested();

        let mut indexes = if nested.is_some() && payload_schema.types.is_empty() {
            // No exact index types to open per element
            rebuild = true;
            vec![]
        } else if payload_schema.types.is_empty() {
            let selector = self.selector(&payload_schema.schema);
            let indexes = selector.new_index(
                field,
                &payload_schema.schema,
                create_if_missing,
                deleted_points,
            )?;

            if let Some(mut indexes) = indexes {
                debug_assert!(
                    !indexes
                        .iter()
                        .any(|index| matches!(index, FieldIndex::NullIndex(_))),
                    "index selector is not expected to provide null index",
                );

                // Special null index complements every index.
                if let Some(null_index) = selector.new_null_index(
                    field,
                    create_if_missing,
                    id_tracker_borrow.total_point_count(),
                    deleted_points,
                    selector.default_mutability(),
                )? {
                    indexes.push(null_index);
                }

                // Persist exact payload index types
                is_dirty = true;
                payload_schema.types = indexes.iter().map(|i| i.get_full_index_type()).collect();

                indexes
            } else {
                rebuild = true;
                vec![]
            }
        } else {
            payload_schema
                .types
                .iter()
                // Load each index
                .map(|index| {
                    let selector = self.selector_with_type(index, &payload_schema.schema);
                    match nested {
                        Some(array_key) => self.open_nested_index(
                            &selector,
                            field,
                            array_key,
                            &payload_schema.schema,
                            index,
                            create_if_missing,
                            &id_tracker_borrow,
                        ),
                        None => selector.new_index_with_type(
                            field,
                            &payload_schema.schema,
                            index,
                            create_if_missing,
                            id_tracker_borrow.total_point_count(),
                            deleted_points,
                        ),
                    }
                })
                // Interrupt loading indices if one fails to load
                // Set rebuild flag if any index fails to load
                .take_while(|index| {
                    let is_loaded = index.as_ref().is_ok_and(|index| index.is_some());
                    rebuild |= !is_loaded;
                    if let Err(err) = index {
                        load_error = Some(err.to_string());
                    }
                    is_loaded
                })
                .filter_map(|index| index.transpose())
                .collect::<OperationResult<Vec<_>>>()?
        };

        // If index is not properly loaded or when migrating, rebuild indices
        if rebuild {
            match &load_error {
                // For example corrupt index data, repaired by rebuilding from payload storage
                Some(err) => log::warn!(
                    "Failed to load payload index for field `{field}` at {}, rebuilding it: {err}",
                    self.path.display(),
                ),
                None => log::debug!("Rebuilding payload index for field `{field}`..."),
            }
            // Close any partially-loaded index storages first: the rebuild wipes
            // their directories before building fresh.
            indexes.clear();
            indexes = ambient::unmeasured(reason("Internal operation"), || {
                self.build_field_indexes(field, &payload_schema.schema)
            })?;

            // The durable config keeps listing this field: persist the rebuilt data
            // now, or a crash before the next flush cycle would leave the config
            // pointing at empty index storages that silently load as a complete
            // index. Safe here: the segment is still being opened, so no flush
            // pipeline capture of these storages can exist yet.
            for index in &indexes {
                index.flusher()()?;
            }

            // Persist exact payload index types of newly built indices
            is_dirty = true;
            payload_schema.types = indexes.iter().map(|i| i.get_full_index_type()).collect();
        }

        Ok((indexes, is_dirty))
    }

    pub fn open(
        payload: Arc<AtomicRefCell<PayloadStorageEnum>>,
        id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
        vector_storages: HashMap<VectorNameBuf, Arc<AtomicRefCell<VectorStorageEnum>>>,
        path: &Path,
        storage_type: StorageType,
        load_mode: IndexLoadMode,
    ) -> OperationResult<Self> {
        fs::create_dir_all(path)?;
        let config_path = PayloadConfig::get_config_path(path);
        let config = if config_path.exists() {
            PayloadConfig::load(&config_path)?
        } else {
            PayloadConfig::default()
        };

        let mut index = StructPayloadIndex {
            payload,
            id_tracker,
            vector_storages,
            field_indexes: Default::default(),
            config,
            path: path.to_owned(),
            visited_pool: Default::default(),
            storage_type,
            journaled: true,
        };

        if !index.config_path().exists() {
            // Save default config
            index.save_config()?;
        }

        index.load_all_fields(load_mode == IndexLoadMode::CreateIfMissing)?;

        Ok(index)
    }

    /// Register a vector storage for the `has_vector` filtering condition.
    ///
    /// Must be called whenever a new named vector is added to the segment after the
    /// payload index has been opened, otherwise `has_vector` queries will see stale
    /// state (no matches for the new vector) until the segment is reloaded.
    pub fn register_vector_storage(
        &mut self,
        vector_name: VectorNameBuf,
        vector_storage: Arc<AtomicRefCell<VectorStorageEnum>>,
    ) {
        self.vector_storages.insert(vector_name, vector_storage);
    }

    /// Drop a vector storage from the `has_vector` lookup map.
    ///
    /// Must be called whenever a named vector is removed from the segment, otherwise
    /// `has_vector` queries will keep matching points against the deleted storage
    /// until the segment is reloaded.
    pub fn unregister_vector_storage(&mut self, vector_name: &str) {
        self.vector_storages.remove(vector_name);
    }

    /// Number of available points
    ///
    /// - excludes soft deleted points
    pub fn available_point_count(&self) -> usize {
        self.id_tracker.borrow().available_point_count()
    }

    pub fn config(&self) -> &PayloadConfig {
        &self.config
    }

    pub fn is_tenant(&self, field: &PayloadKeyType) -> bool {
        self.config
            .indices
            .get(field)
            .map(|indexed_field| indexed_field.schema.is_tenant())
            .unwrap_or(false)
    }

    /// Select which type of PayloadIndex to use for the field
    pub(super) fn selector(&self, payload_schema: &PayloadFieldSchema) -> IndexSelector<'_> {
        let memory = payload_schema.memory_placement();

        match &self.storage_type {
            StorageType::Appendable => IndexSelector::Appendable { dir: &self.path },
            StorageType::NonAppendable => IndexSelector::NonAppendable {
                dir: &self.path,
                memory,
            },
        }
    }

    fn selector_with_type(
        &self,
        index_type: &FullPayloadIndexType,
        payload_schema: &PayloadFieldSchema,
    ) -> IndexSelector<'_> {
        match index_type
            .storage_type
            .immutable_memory(payload_schema.memory_placement())
        {
            None => IndexSelector::Appendable { dir: &self.path },
            Some(memory) => IndexSelector::NonAppendable {
                dir: &self.path,
                memory,
            },
        }
    }

    pub fn populate(&self) -> OperationResult<()> {
        for field_indexes in self.field_indexes.values() {
            for index in field_indexes {
                index.populate()?;
            }
        }
        Ok(())
    }

    pub fn clear_cache(&self) -> OperationResult<()> {
        for field_indexes in self.field_indexes.values() {
            for index in field_indexes {
                index.clear_cache()?;
            }
        }
        Ok(())
    }

    pub fn clear_cache_if_on_disk(&self) -> OperationResult<()> {
        for field_indexes in self.field_indexes.values() {
            for index in field_indexes {
                if index.is_cold() {
                    index.clear_cache()?;
                }
            }
        }
        Ok(())
    }

    /// Run a closure with a borrowed read-only view of this index.
    ///
    /// The view borrows `id_tracker` (and the payload `Arc`) for the
    /// duration of the closure, collapsing the per-method
    /// `AtomicRefCell::borrow()` cost into a single up-front borrow.
    /// All `PayloadIndexRead` methods are available on the view.
    pub fn with_view<R>(
        &self,
        f: impl FnOnce(
            StructPayloadIndexReadView<
                '_,
                PayloadStorageEnum,
                IdTrackerEnum,
                VectorStorageEnum,
                FieldIndex,
            >,
        ) -> R,
    ) -> R {
        let id_tracker = self.id_tracker.borrow();
        let view = StructPayloadIndexReadView {
            payload: &self.payload,
            id_tracker: &*id_tracker,
            vector_storages: &self.vector_storages,
            field_indexes: &self.field_indexes,
            config: &self.config,
            visited_pool: &self.visited_pool,
        };
        f(view)
    }
}

/// Number of threads to open the field indexes of one segment with.
///
/// Prototype knob: `QDRANT_PAYLOAD_INDEX_LOAD_THREADS`, `1` restores serial loading.
fn payload_index_load_threads() -> usize {
    static THREADS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        std::env::var("QDRANT_PAYLOAD_INDEX_LOAD_THREADS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(4)
    });
    *THREADS
}
