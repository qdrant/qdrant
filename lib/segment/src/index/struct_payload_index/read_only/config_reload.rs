use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use atomic_refcell::AtomicRefCell;
use common::universal_io::UniversalReadFs;

use super::{ReadOnlyIndexesMap, ReadOnlyStructPayloadIndex};
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::UniversalReadExt;
use crate::index::field_index::ReadOnlyFieldIndex;
use crate::index::field_index::index_selector::field_index_dirs;
use crate::index::payload_config::PayloadConfig;
use crate::types::{PayloadKeyType, VectorName, VectorNameBuf};
use crate::vector_storage::read_only::VectorStorageReadEnum;

/// Field indexes a config reload swapped out, see
/// [`ReadOnlyStructPayloadIndex::apply_config_reload`].
#[must_use = "drop the retired field indexes after releasing the exclusive lock"]
pub struct RetiredFieldIndexes<S: UniversalReadExt> {
    pub indexes: Vec<ReadOnlyFieldIndex<S>>,
    /// Field index directories no index uses once `indexes` are dropped.
    pub unused_dirs: Vec<PathBuf>,
}

/// Difference between the in-memory payload field indexes and the on-disk
/// payload config, with every new or changed field index already loaded.
///
/// Produced by [`ReadOnlyStructPayloadIndex::config_reload_diff`] (heavy load,
/// shared `&self`) and consumed by [`ReadOnlyStructPayloadIndex::apply_config_reload`]
/// (cheap swap, `&mut self`).
pub struct PayloadIndexReloadDiff<S: UniversalReadExt> {
    /// Full on-disk payload config to install on apply.
    new_config: PayloadConfig,
    /// Field indexes that are new, or whose config changed — loaded, ready to
    /// install. Installing overwrites any existing entry for the same field; an
    /// empty entry means the field is no longer indexed and is dropped instead.
    added: ReadOnlyIndexesMap<S>,
    /// Fields that disappeared from the config entirely — to drop.
    removed: Vec<PayloadKeyType>,
}

impl<S: UniversalReadExt> PayloadIndexReloadDiff<S> {
    /// Whether the on-disk config matches the loaded field indexes (nothing to apply).
    pub fn is_empty(&self) -> bool {
        let Self {
            new_config: _,
            added,
            removed,
        } = self;
        added.is_empty() && removed.is_empty()
    }
}

impl<S: UniversalReadExt> ReadOnlyStructPayloadIndex<S> {
    /// Compute the difference between the loaded field indexes and `new_config`,
    /// eagerly loading every new or changed field index through `fs`.
    ///
    /// Uses shared `&self`, so the index keeps serving reads while the (heavy)
    /// loading happens. A field present in both configs but with a different
    /// schema/type set is reloaded — it lands in `added` and overwrites the old
    /// entry on apply.
    pub fn config_reload_diff(
        &self,
        fs: &impl UniversalReadFs<File = S>,
        new_config: PayloadConfig,
    ) -> OperationResult<PayloadIndexReloadDiff<S>> {
        let mut added: ReadOnlyIndexesMap<S> = Default::default();
        {
            let id_tracker = self.id_tracker.borrow();
            let total_point_count = id_tracker.total_point_count();
            let deleted_points = id_tracker.deleted_point_bitslice();

            for (field, indexed) in new_config.indices.iter() {
                // Unchanged fields keep their already-loaded indexes untouched.
                if self.config.indices.get(field) == Some(indexed) {
                    continue;
                }

                let mut indexes = Vec::with_capacity(indexed.types.len());
                for index_type in &indexed.types {
                    // A config reload follows the new config alone: the
                    // request-specific load profile of the original open (if
                    // any) does not outlive it.
                    if let Some(index) = ReadOnlyFieldIndex::open(
                        fs,
                        &self.path,
                        field,
                        &indexed.schema,
                        index_type,
                        total_point_count,
                        deleted_points,
                        None,
                    )? {
                        indexes.push(index);
                    }
                }
                // Keep empty vectors: apply turns them into a removal so the map
                // never holds an empty entry (mirrors `open`).
                added.insert(field.clone(), indexes);
            }
        }

        let removed = self
            .config
            .indices
            .keys()
            .filter(|field| !new_config.indices.contains_key(*field))
            .cloned()
            .collect();

        Ok(PayloadIndexReloadDiff {
            new_config,
            added,
            removed,
        })
    }

    /// Install a [`PayloadIndexReloadDiff`] produced by [`config_reload_diff`].
    ///
    /// Cheap, `&mut self`: no I/O, just swapping the already-loaded field indexes
    /// and the config into place.
    ///
    /// Returns the field indexes that were swapped out instead of dropping them:
    /// freeing them can be slow (large in-RAM structures, unmapping, removing
    /// disk-cache files), so the caller should drop them after releasing any
    /// exclusive lock it holds. Along with them come the field index directories
    /// the new config no longer uses.
    ///
    /// [`config_reload_diff`]: Self::config_reload_diff
    #[must_use = "drop the retired field indexes after releasing the exclusive lock"]
    pub fn apply_config_reload(
        &mut self,
        diff: PayloadIndexReloadDiff<S>,
    ) -> RetiredFieldIndexes<S> {
        let PayloadIndexReloadDiff {
            new_config,
            added,
            removed,
        } = diff;

        let unused_dirs = self.unused_field_dirs(&new_config, removed.iter().chain(added.keys()));

        let mut indexes = Vec::new();
        for field in &removed {
            indexes.extend(self.field_indexes.remove(field).into_iter().flatten());
        }
        for (field, field_indexes) in added {
            // An empty index set means the field dropped all its index types.
            let replaced = if field_indexes.is_empty() {
                self.field_indexes.remove(&field)
            } else {
                self.field_indexes.insert(field, field_indexes)
            };
            indexes.extend(replaced.into_iter().flatten());
        }

        self.config = new_config;
        RetiredFieldIndexes {
            indexes,
            unused_dirs,
        }
    }

    /// Directories the indexes of `changed` fields use under the current config, but no
    /// field index uses under `new_config`. A directory an index of the new config reuses,
    /// e.g. a field switching between two map-based index types, is not listed.
    fn unused_field_dirs<'a>(
        &self,
        new_config: &PayloadConfig,
        changed: impl Iterator<Item = &'a PayloadKeyType>,
    ) -> Vec<PathBuf> {
        let still_used: HashSet<PathBuf> = new_config
            .indices
            .iter()
            .flat_map(|(field, indexed)| field_index_dirs(&self.path, field, &indexed.types))
            .collect();
        let mut unused = Vec::new();
        for field in changed {
            let Some(indexed) = self.config.indices.get(field) else {
                continue;
            };
            for dir in field_index_dirs(&self.path, field, &indexed.types) {
                if !still_used.contains(&dir) && !unused.contains(&dir) {
                    unused.push(dir);
                }
            }
        }
        unused
    }

    /// Register a vector storage in the `has_vector` lookup map.
    ///
    /// Must be called whenever a named vector is added to the segment, otherwise
    /// `has_vector` queries cannot see the new storage.
    pub fn register_vector_storage(
        &mut self,
        vector_name: VectorNameBuf,
        vector_storage: Arc<AtomicRefCell<VectorStorageReadEnum<S>>>,
    ) {
        self.vector_storages.insert(vector_name, vector_storage);
    }

    /// Drop a vector storage from the `has_vector` lookup map.
    ///
    /// Must be called whenever a named vector is removed from the segment,
    /// otherwise `has_vector` queries keep matching against the deleted storage.
    pub fn unregister_vector_storage(&mut self, vector_name: &VectorName) {
        self.vector_storages.remove(vector_name);
    }
}
