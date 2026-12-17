use std::collections::HashMap;
use std::sync::Arc;

use atomic_refcell::AtomicRefCell;
use common::storage_version::{StorageVersion, VERSION_FILE};
use common::universal_io::{UniversalReadFs, UniversalReadFsAsync, read_json_via};

use super::lifecycle::payload_populate;
use super::{ReadOnlySegment, ReadOnlyVectorData};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::load_profile::{LoadProfile, ProfileChange};
use crate::index::UniversalReadExt;
use crate::index::field_index::ReadOnlyFieldIndex;
use crate::index::payload_config::PayloadConfig;
use crate::index::struct_payload_index::read_only::PayloadIndexReloadDiff;
use crate::payload_storage::read_only::ReadOnlyPayloadStorage;
use crate::segment::{SEGMENT_STATE_FILE, SegmentVersion};
use crate::segment_constructor::{
    get_payload_index_path, get_vector_index_path, get_vector_storage_path,
};
use crate::types::{
    SegmentConfig, SegmentState, SegmentType, SparseVectorDataConfig, VectorDataConfig, VectorName,
    VectorNameBuf,
};
use crate::vector_storage::read_only::VectorStorageReadEnum;
use crate::vector_storage::sparse::read_only::ReadOnlySparseVectorStorage;

/// Vectors loaded by the diff phase, keyed by name, ready to install.
type AddedVectors<S> = HashMap<VectorNameBuf, ReadOnlyVectorData<S>>;

/// Split two config maps into the names to (re)load and the names to drop.
///
/// A name is loaded when it is new or its config changed; it is removed when it
/// vanished or its config changed. A changed name appears in *both* lists so the
/// stale component is dropped and the freshly loaded one installed.
fn diff_config_map<C: PartialEq>(
    old: &HashMap<VectorNameBuf, C>,
    new: &HashMap<VectorNameBuf, C>,
) -> (Vec<VectorNameBuf>, Vec<VectorNameBuf>) {
    let to_load = new
        .iter()
        .filter(|(name, config)| old.get(*name) != Some(config))
        .map(|(name, _)| name.clone())
        .collect();
    let to_remove = old
        .iter()
        .filter(|(name, config)| new.get(*name) != Some(config))
        .map(|(name, _)| name.clone())
        .collect();
    (to_load, to_remove)
}

/// Names whose config is unchanged but whose components `change` places differently.
fn replaced_names<'a, C: PartialEq>(
    old: &'a HashMap<VectorNameBuf, C>,
    new: &'a HashMap<VectorNameBuf, C>,
    change: ProfileChange<'a>,
) -> impl Iterator<Item = VectorNameBuf> + 'a {
    new.iter()
        .filter(move |(name, config)| {
            old.get(*name) == Some(config) && change.places_vector_differently(name)
        })
        .map(|(name, _)| name.clone())
}

/// Difference between a read-only segment's in-memory config and the current
/// on-disk config, with every newly added (or reloaded) vector already loaded.
///
/// Produced by [`ReadOnlySegment::config_reload_diff`] and consumed by
/// [`ReadOnlySegment::apply_config_reload`]. The split exists so the heavy
/// loading runs under a shared `&self` borrow (the segment keeps serving reads),
/// while the exclusive `&mut self` apply is a cheap swap.
///
/// A vector present in both configs but with a changed config is *reloaded*: its
/// name appears in both `removed_vectors` and `added_vectors`, so apply drops the
/// stale component and installs the freshly loaded one.
pub struct SegmentConfigReloadDiff<S: UniversalReadExt + 'static> {
    /// Full on-disk segment config to install on apply.
    new_config: SegmentConfig,
    /// Vectors that are new or changed — loaded, ready to install.
    added_vectors: AddedVectors<S>,
    /// Vectors that disappeared or changed — to drop before installing.
    removed_vectors: Vec<VectorNameBuf>,
    /// Payload field-index changes, with new indexes already loaded.
    payload: PayloadIndexReloadDiff<S>,
    /// Payload storage the new profile places differently, loaded, ready to install.
    payload_storage: Option<ReadOnlyPayloadStorage<S>>,
    /// Profile the loaded components are placed by, to install on apply.
    load_profile: Option<LoadProfile>,
}

/// Components a config reload swapped out. Freeing them can be slow (large in-RAM indexes,
/// unmapping files, removing disk-cache mirror files): drop them after releasing the exclusive
/// lock the apply ran under.
#[must_use = "drop the swapped-out components after releasing the exclusive lock"]
pub struct RetiredComponents<S: UniversalReadExt + 'static> {
    pub vectors: Vec<ReadOnlyVectorData<S>>,
    pub field_indexes: Vec<ReadOnlyFieldIndex<S>>,
    pub payload_storage: Option<ReadOnlyPayloadStorage<S>>,
}

impl<S: UniversalReadExt + 'static> SegmentConfigReloadDiff<S> {
    /// Whether the on-disk config matches the in-memory state (nothing to apply).
    pub fn is_empty(&self) -> bool {
        let Self {
            new_config: _,
            added_vectors,
            removed_vectors,
            payload,
            payload_storage,
            load_profile: _,
        } = self;
        added_vectors.is_empty()
            && removed_vectors.is_empty()
            && payload.is_empty()
            && payload_storage.is_none()
    }
}

impl<S: UniversalReadExt<Fs: UniversalReadFsAsync> + 'static> ReadOnlySegment<S> {
    /// Re-read the on-disk config and compute its difference against the
    /// in-memory config, eagerly loading every new or changed component.
    ///
    /// Heavy I/O (opening vector storages, indexes, quantized vectors and payload
    /// field indexes) happens here under a shared `&self` borrow, so the segment
    /// keeps answering queries while loading. Apply the result with
    /// [`apply_config_reload`](Self::apply_config_reload) under `&mut self`.
    ///
    /// Covers added/removed dense vectors, sparse vectors and payload field
    /// indexes. Vectors whose config changed are reloaded (drop + load).
    ///
    /// Every loaded component is placed by `load_profile`, and the components it places
    /// differently from the profile the segment holds are reloaded too: that is how a shard
    /// upgrades the profile of an open segment.
    pub fn config_reload_diff(
        &self,
        fs: &S::Fs,
        load_profile: Option<&LoadProfile>,
    ) -> OperationResult<SegmentConfigReloadDiff<S>> {
        // Component opens go straight to the raw backend — per-reload
        // caching/prefetch is a later iteration.
        let new_config = self.read_new_config(fs)?;
        let change = ProfileChange {
            held: self.load_profile.as_ref(),
            target: load_profile,
        };
        let (added_vectors, removed_vectors) = self.diff_vectors(fs, &new_config, change)?;
        let payload = self.diff_payload(fs, change)?;
        let payload_storage = if change.places_payload_storage_differently() {
            let populate = load_profile
                .and_then(|profile| profile.payload_storage_placement())
                .unwrap_or_else(|| payload_populate(&new_config));
            Some(ReadOnlyPayloadStorage::open(
                fs,
                self.segment_path.clone(),
                populate,
            )?)
        } else {
            None
        };

        Ok(SegmentConfigReloadDiff {
            new_config,
            added_vectors,
            removed_vectors,
            payload,
            payload_storage,
            load_profile: load_profile.cloned(),
        })
    }

    /// Re-read the on-disk segment config, verifying the version file is present.
    fn read_new_config(&self, fs: &S::Fs) -> OperationResult<SegmentConfig> {
        let segment_path = &self.segment_path;
        if SegmentVersion::load_universal(fs, segment_path)?.is_none() {
            // `FileNotFound`, not a service error, as in `open`: the leader removes a segment by
            // renaming its directory away, so a missing version file means the segment vanished
            // mid-reload. The follower resolves that against a re-read manifest.
            return Err(OperationError::FileNotFound {
                path: segment_path.join(VERSION_FILE),
            });
        }

        let SegmentState {
            initial_version: _,
            version: _,
            config,
        } = read_json_via(fs, segment_path.join(SEGMENT_STATE_FILE))?;
        Ok(config)
    }

    /// Compute the dense + sparse vector diff against `new_config`, eagerly
    /// loading every new, changed or differently placed vector. Returns `(added, removed)`.
    fn diff_vectors(
        &self,
        fs: &S::Fs,
        new_config: &SegmentConfig,
        change: ProfileChange,
    ) -> OperationResult<(AddedVectors<S>, Vec<VectorNameBuf>)> {
        let mut added = HashMap::new();
        let mut removed = Vec::new();

        let (load, drop) =
            diff_config_map(&self.segment_config.vector_data, &new_config.vector_data);
        let replaced = replaced_names(
            &self.segment_config.vector_data,
            &new_config.vector_data,
            change,
        );
        for name in load.into_iter().chain(replaced) {
            let config = &new_config.vector_data[&name];
            let data = self.load_dense_vector(fs, &name, config, new_config, change.target)?;
            added.insert(name, data);
        }
        removed.extend(drop);

        let (load, drop) = diff_config_map(
            &self.segment_config.sparse_vector_data,
            &new_config.sparse_vector_data,
        );
        let replaced = replaced_names(
            &self.segment_config.sparse_vector_data,
            &new_config.sparse_vector_data,
            change,
        );
        for name in load.into_iter().chain(replaced) {
            let config = &new_config.sparse_vector_data[&name];
            let data = self.load_sparse_vector(fs, &name, config, change.target)?;
            added.insert(name, data);
        }
        removed.extend(drop);

        Ok((added, removed))
    }

    /// Open one dense vector's storage, index and quantized vectors from disk.
    fn load_dense_vector(
        &self,
        fs: &S::Fs,
        name: &VectorName,
        config: &VectorDataConfig,
        new_config: &SegmentConfig,
        load_profile: Option<&LoadProfile>,
    ) -> OperationResult<ReadOnlyVectorData<S>> {
        let path = get_vector_storage_path(&self.segment_path, name);
        let index_path = get_vector_index_path(&self.segment_path, name);
        let storage_populate =
            load_profile.and_then(|profile| profile.vector_storage_placement(name));
        let storage =
            VectorStorageReadEnum::open(fs, config, &path, &index_path, storage_populate)?
                .ok_or_else(|| {
                    OperationError::service_error(format!(
                        "Read-only dense vector storage '{name}' was not found, or is corrupted.",
                    ))
                })?;
        let storage = Arc::new(AtomicRefCell::new(storage));
        ReadOnlyVectorData::open_dense(
            fs,
            fs,
            &self.segment_path,
            name,
            config,
            new_config,
            self.id_tracker.clone(),
            self.payload_index.clone(),
            storage,
            load_profile,
        )
    }

    /// Open one sparse vector's storage and index from disk (never quantized).
    fn load_sparse_vector(
        &self,
        fs: &S::Fs,
        name: &VectorName,
        config: &SparseVectorDataConfig,
        load_profile: Option<&LoadProfile>,
    ) -> OperationResult<ReadOnlyVectorData<S>> {
        let path = get_vector_storage_path(&self.segment_path, name);
        let storage = VectorStorageReadEnum::Sparse(Box::new(ReadOnlySparseVectorStorage::open(
            fs,
            &path,
            super::lifecycle::sparse_storage_populate(config),
        )?));
        let storage = Arc::new(AtomicRefCell::new(storage));
        ReadOnlyVectorData::open_sparse(
            fs,
            &self.segment_path,
            name,
            config,
            self.id_tracker.clone(),
            self.payload_index.clone(),
            storage,
            load_profile,
        )
    }

    /// Load the payload field-index diff (delegates to the payload index, which
    /// loads its own new/changed field indexes under a shared borrow).
    fn diff_payload(
        &self,
        fs: &impl UniversalReadFs<File = S>,
        change: ProfileChange,
    ) -> OperationResult<PayloadIndexReloadDiff<S>> {
        let payload_index_path = get_payload_index_path(&self.segment_path);
        let payload_config_path = PayloadConfig::get_config_path(&payload_index_path);
        let new_payload_config = PayloadConfig::load_universal(fs, &payload_config_path)?
            .ok_or_else(|| {
                OperationError::service_error(format!(
                    "Read-only payload index missing config at {}",
                    payload_config_path.display(),
                ))
            })?;
        self.payload_index
            .borrow()
            .config_reload_diff(fs, new_payload_config, change)
    }

    /// Install a [`SegmentConfigReloadDiff`] produced by
    /// [`config_reload_diff`](Self::config_reload_diff).
    ///
    /// Cheap, `&mut self`: no loading happens here — components were loaded while
    /// computing the diff. Removals run before insertions so a reloaded vector
    /// (present in both lists) ends up with its fresh component.
    ///
    /// Returns the components it swapped out instead of dropping them.
    pub fn apply_config_reload(
        &mut self,
        diff: SegmentConfigReloadDiff<S>,
    ) -> RetiredComponents<S> {
        let Self {
            uuid: _,
            segment_path: _,
            id_tracker: _,
            vector_data,
            payload_index,
            payload_storage,
            pending_reload: _,
            reload_fs: _,
            load_profile,
            segment_type,
            segment_config,
        } = self;

        let SegmentConfigReloadDiff {
            new_config,
            added_vectors,
            removed_vectors,
            payload,
            payload_storage: new_payload_storage,
            load_profile: new_load_profile,
        } = diff;

        // Keep the payload index's `has_vector` map and field indexes in sync
        // under a single exclusive borrow.
        let retired_field_indexes = {
            let mut payload_index = payload_index.borrow_mut();
            for vector_name in &removed_vectors {
                payload_index.unregister_vector_storage(vector_name);
            }
            for (vector_name, data) in &added_vectors {
                payload_index
                    .register_vector_storage(vector_name.clone(), data.vector_storage.clone());
            }
            payload_index.apply_config_reload(payload)
        };

        let mut retired_vectors = Vec::with_capacity(removed_vectors.len());
        for vector_name in &removed_vectors {
            retired_vectors.extend(vector_data.remove(vector_name));
        }
        for (vector_name, data) in added_vectors {
            retired_vectors.extend(vector_data.insert(vector_name, data));
        }

        *segment_type = if new_config.is_any_vector_indexed() {
            SegmentType::Indexed
        } else {
            SegmentType::Plain
        };
        *segment_config = new_config;
        *load_profile = new_load_profile;

        // The payload index reads the storage through the same cell, so it is replaced in place.
        let retired_payload_storage = new_payload_storage
            .map(|new| std::mem::replace(&mut *payload_storage.borrow_mut(), new));

        RetiredComponents {
            vectors: retired_vectors,
            field_indexes: retired_field_indexes,
            payload_storage: retired_payload_storage,
        }
    }
}
