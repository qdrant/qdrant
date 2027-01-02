use std::collections::{BTreeMap, HashMap};

use collection::collection::Collection;
use collection::collection::payload_index_schema::PayloadIndexSchema;
use collection::common::sha_256::hashes_equal;
use collection::config::{CollectionConfigInternal, CollectionParams};
use collection::operations::snapshot_ops::{SnapshotPriority, SnapshotRecover};
use collection::operations::types::{Datatype, SparseIndexParams, SparseVectorParams};
use collection::operations::verification::new_unchecked_verification_pass;
use collection::shards::check_shard_path;
use collection::shards::replica_set::replica_set_state::{
    MANUAL_RECOVERY_SHARD_STATE_VERSION, ReplicaState,
};
use collection::shards::shard::{PeerId, ShardId};
use common::ambient::AmbientFutureExt;
use common::save_on_disk::{self, SaveOnDisk};
use fs_err::tokio as tokio_fs;
use segment::data_types::modifier::Modifier;
use segment::types::VectorNameBuf;
use shard::files::PAYLOAD_INDEX_CONFIG_FILE;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::RecoveryType;

use crate::content_manager::collection_meta_ops::{
    CollectionMetaOperations, CreateCollectionOperation, CreatePayloadIndex,
    DeleteCollectionOperation,
};
use crate::content_manager::snapshots::download::download_snapshot;
use crate::content_manager::snapshots::download_result::DownloadResult;
use crate::dispatcher::Dispatcher;
use crate::rbac::{AccessRequirements, Auth, CollectionPass};
use crate::{StorageError, TableOfContent};

pub async fn activate_shard(
    toc: &TableOfContent,
    collection: &Collection,
    peer_id: PeerId,
    shard_id: &ShardId,
) -> Result<(), StorageError> {
    if toc.is_distributed() {
        log::debug!(
            "Activating shard {} of collection {} with consensus",
            shard_id,
            collection.name()
        );
        toc.send_set_replica_state_proposal(
            collection.name().to_string(),
            peer_id,
            *shard_id,
            ReplicaState::Active,
            None,
        )?;
    } else {
        log::debug!(
            "Activating shard {} of collection {} locally",
            shard_id,
            collection.name()
        );
        collection
            .set_shard_replica_state(*shard_id, peer_id, ReplicaState::Active, None)
            .await?;
    }
    Ok(())
}

/// # Cancel safety
///
/// This method is cancel safe.
pub async fn do_recover_from_snapshot(
    dispatcher: &Dispatcher,
    collection_name: &str,
    source: SnapshotRecover,
    auth: Auth,
    client: reqwest::Client,
) -> Result<bool, StorageError> {
    let multipass =
        auth.check_global_access(AccessRequirements::new().manage(), "recover_from_snapshot")?;

    let dispatcher = dispatcher.clone();
    let collection_pass = multipass.issue_pass(collection_name).into_static();

    let toc = dispatcher
        .toc(&auth, &new_unchecked_verification_pass())
        .clone();

    let res = toc
        .general_runtime_handle()
        .spawn(
            async move {
                _do_recover_from_snapshot(dispatcher, auth, collection_pass, source, &client).await
            }
            .in_current_ambient(),
        )
        .await??;

    Ok(res)
}

/// # Cancel safety
///
/// This method is *not* cancel safe.
async fn _do_recover_from_snapshot(
    dispatcher: Dispatcher,
    auth: Auth,
    collection_pass: CollectionPass<'static>,
    source: SnapshotRecover,
    client: &reqwest::Client,
) -> Result<bool, StorageError> {
    let SnapshotRecover {
        location,
        priority,
        checksum,
        api_key: _,
    } = source;

    // All checks should've been done at this point.
    let pass = new_unchecked_verification_pass();

    let toc = dispatcher.toc(&auth, &pass);

    // Measure this scope for metrics/telemetry.
    // (This must be a named variable so it doesn't get dropped prematurely!)
    let _measure_guard = toc
        .snapshot_telemetry_collector(collection_pass.name())
        .running_snapshot_recovery
        .measure_scope();

    let DownloadResult {
        snapshot: snapshot_data,
        hash: snapshot_hash,
    } = download_snapshot(
        client,
        location,
        // Default temporary path to storage dir, to allow faster recovery within the same volume
        &toc.optional_temp_or_storage_temp_path()?,
        toc.snapshots_path(),
        checksum.is_some(),
        None,
    )
    .await?;

    if let Some(checksum) = checksum {
        let Some(snapshot_checksum) = snapshot_hash else {
            return Err(StorageError::service_error(
                "Snapshot checksum was not computed during download",
            ));
        };
        if !hashes_equal(&snapshot_checksum, &checksum) {
            return Err(StorageError::bad_input(format!(
                "Snapshot checksum mismatch: expected {checksum}, got {snapshot_checksum}"
            )));
        }
    }

    recover_from_snapshot_data(
        &dispatcher,
        &auth,
        &collection_pass,
        snapshot_data,
        priority,
    )
    .await
}

/// Check that a snapshot with the given params can be restored into an existing collection.
fn check_params_compatible(
    snapshot: &CollectionParams,
    collection: &CollectionParams,
) -> Result<(), StorageError> {
    // List all fields, so that a new one can't be added without deciding whether to check it
    #[expect(deprecated, reason = "`on_disk_payload` must be listed too")]
    let CollectionParams {
        vectors,
        shard_number,
        sparse_vectors,
        // Not checked, the existing collection keeps its own values
        sharding_method: _,
        replication_factor: _,
        write_consistency_factor: _,
        read_fan_out_factor: _,
        read_fan_out_delay_ms: _,
        on_disk_payload: _,
        payload: _,
        id_tracker: _,
    } = snapshot;

    if vectors != &collection.vectors {
        return Err(StorageError::bad_input(format!(
            "Snapshot is not compatible with existing collection: Collection vectors: {:?} Snapshot Vectors: {vectors:?}",
            collection.vectors,
        )));
    }

    if !sparse_vectors_compatible(sparse_vectors.as_ref(), collection.sparse_vectors.as_ref()) {
        return Err(StorageError::bad_input(format!(
            "Snapshot is not compatible with existing collection: Collection sparse vectors: {:?} Snapshot sparse vectors: {sparse_vectors:?}",
            collection.sparse_vectors,
        )));
    }

    if shard_number != &collection.shard_number {
        return Err(StorageError::bad_input(format!(
            "Snapshot is not compatible with existing collection: Collection shard number: {:?} Snapshot shard number: {shard_number:?}",
            collection.shard_number,
        )));
    }

    Ok(())
}

/// Check that sparse vectors have the same names, modifiers and index datatypes.
///
/// Index tuning params are ignored, so that a snapshot taken before they were changed can still be
/// restored. A missing config is the same as an empty one, and an omitted modifier or datatype is
/// the same as its default.
fn sparse_vectors_compatible(
    snapshot: Option<&BTreeMap<VectorNameBuf, SparseVectorParams>>,
    collection: Option<&BTreeMap<VectorNameBuf, SparseVectorParams>>,
) -> bool {
    let schema = |(name, params)| (name, sparse_vector_schema(params));

    // `BTreeMap` iterates in key order, so equal maps yield equal sequences
    snapshot
        .into_iter()
        .flatten()
        .map(schema)
        .eq(collection.into_iter().flatten().map(schema))
}

/// The part of sparse vector params that a snapshot must share with the collection.
fn sparse_vector_schema(params: &SparseVectorParams) -> (Modifier, Datatype) {
    let SparseVectorParams { index, modifier } = params;

    let datatype = index.and_then(|index| {
        #[expect(deprecated, reason = "`on_disk` must be listed to match all fields")]
        let SparseIndexParams {
            full_scan_threshold: _,
            on_disk: _,
            memory: _,
            datatype,
        } = index;
        datatype
    });

    (modifier.unwrap_or_default(), datatype.unwrap_or_default())
}

/// Recover a collection from a snapshot that is already on this node.
///
/// # Cancel safety
///
/// This method is *not* cancel safe.
pub(super) async fn recover_from_snapshot_data(
    dispatcher: &Dispatcher,
    auth: &Auth,
    collection_pass: &CollectionPass<'_>,
    snapshot_data: SnapshotData,
    priority: Option<SnapshotPriority>,
) -> Result<bool, StorageError> {
    // All checks should've been done at this point.
    let pass = new_unchecked_verification_pass();

    let toc = dispatcher.toc(auth, &pass);

    let this_peer_id = toc.this_peer_id;

    let is_distributed = toc.is_distributed();

    let temp_storage_path = toc.optional_temp_or_storage_temp_path()?;

    let tmp_collection_dir = tempfile::Builder::new()
        .prefix(&format!("col-{collection_pass}-recovery-"))
        .tempdir_in(temp_storage_path)?;

    let tmp_collection_dir_clone = tmp_collection_dir.path().to_path_buf();

    let restoring = tokio::task::spawn_blocking(move || {
        Collection::restore_snapshot(
            snapshot_data,
            &tmp_collection_dir_clone,
            this_peer_id,
            is_distributed,
        )?;
        Ok::<(), StorageError>(())
    });
    restoring.await??;

    // A snapshot without a collection config is a malformed archive. Reject it
    // explicitly: the raw IO error from `load` would embed the server-side
    // temporary path in the API response.
    if !CollectionConfigInternal::check(tmp_collection_dir.path()) {
        return Err(StorageError::bad_input(
            "Snapshot archive does not contain a collection config",
        ));
    }
    let snapshot_config = CollectionConfigInternal::load(tmp_collection_dir.path())?;
    snapshot_config.validate_and_warn();

    let payload_index_file = tmp_collection_dir.path().join(PAYLOAD_INDEX_CONFIG_FILE);

    // Don't put the server-side temporary path into the API response
    let payload_schema: SaveOnDisk<PayloadIndexSchema> =
        SaveOnDisk::load_or_init_default(&payload_index_file).map_err(|err| match err {
            save_on_disk::Error::JsonError(err) => {
                StorageError::bad_input(format!("Snapshot payload index schema is invalid: {err}"))
            }
            save_on_disk::Error::AtomicWrite(_)
            | save_on_disk::Error::IoError(_)
            | save_on_disk::Error::FromClosure(_) => {
                StorageError::service_error("Failed to load snapshot payload index schema")
            }
        })?;

    let schema = payload_schema.read().schema.clone();

    let mut created_collection = false;
    let result: Result<bool, StorageError> = async {
        let collection = match toc.get_collection(collection_pass).await.ok() {
            Some(collection) => collection,
            None => {
                log::debug!("Collection {collection_pass} does not exist, creating it");
                let operation = CollectionMetaOperations::CreateCollection(
                    CreateCollectionOperation::for_existing_collection(
                        collection_pass.to_string(),
                        snapshot_config.clone().into(),
                    )?,
                );
                dispatcher
                    .submit_collection_meta_op(operation, auth.clone(), None)
                    .await?;
                created_collection = true;

                // Since we not just copy files into a collection dir,
                // but create collection in consensus and then copy data into recreated collection,
                // we also need to register all associated payload indexes in consensus.
                for (field_name, field_schema) in schema.iter() {
                    let consensus_op =
                        CollectionMetaOperations::CreatePayloadIndex(CreatePayloadIndex {
                            collection_name: collection_pass.to_string(),
                            field_name: field_name.clone(),
                            field_schema: field_schema.clone(),
                        });

                    dispatcher
                        .submit_collection_meta_op(consensus_op, auth.clone(), None)
                        .await?;
                }

                toc.get_collection(collection_pass).await?
            }
        };

        let state = collection.state().await;

        check_params_compatible(&snapshot_config.params, &state.config.params)?;

        let is_manual_recovery_state_supported = toc
            .get_channel_service()
            .all_peers_at_version(&MANUAL_RECOVERY_SHARD_STATE_VERSION);

        let recovery_state = if is_manual_recovery_state_supported {
            ReplicaState::ManualRecovery
        } else {
            ReplicaState::Partial
        };

        let local_states_before_recovery: HashMap<_, _> = state
            .shards
            .iter()
            .filter_map(|(&shard_id, shard_info)| {
                shard_info
                    .replicas
                    .get(&this_peer_id)
                    .copied()
                    .map(|replica_state| (shard_id, replica_state))
            })
            .collect();

        // Deactivate collection local shards during recovery
        for (shard_id, shard_info) in &state.shards {
            let local_shard_state = shard_info.replicas.get(&this_peer_id);
            match local_shard_state {
                Some(state) if state != &recovery_state => {
                    toc.send_set_replica_state_proposal(
                        collection_pass.to_string(),
                        this_peer_id,
                        *shard_id,
                        recovery_state,
                        None,
                    )?;
                }
                Some(_) | None => {} // Shard is not on this node, skip
            }
        }

        let priority = priority.unwrap_or_default();

        // Recover shards from the snapshot
        for (shard_id, shard_info) in &state.shards {
            let snapshot_shard_path = check_shard_path(tmp_collection_dir.path(), *shard_id).await?;
            log::debug!(
                "Recovering shard {} from {}",
                shard_id,
                snapshot_shard_path.display(),
            );

            // Restoring the shard also triggers its optimizers, so an unoptimized snapshot does not
            // remain in grey state (see `ShardReplicaSet::restore_local_replica_from`).
            // See: <https://github.com/qdrant/qdrant/issues/5139>
            //
            // TODO:
            //   `_do_recover_from_snapshot` is not *yet* analyzed/organized for cancel safety,
            //   but `recover_local_shard_from` requires `cancel::CancellationToken` argument *now*,
            //   so we provide a token that is never triggered (in this case `recover_local_shard_from`
            //   works *exactly* as before the `cancel::CancellationToken` parameter was added to it)
            let recovered = collection
                .recover_local_shard_from(
                    &snapshot_shard_path,
                    RecoveryType::Full,
                    *shard_id,
                    cancel::CancellationToken::new(),
                )
                .await?;

            if !recovered {
                log::debug!("Shard {shard_id} is not in snapshot");

                // This peer may have been switched into recovery state before restore. If the snapshot
                // does not contain local data for this shard, revert to previous state so the replica
                // is not left stuck in `Partial`/`ManualRecovery`.
                if let Some(previous_state) = local_states_before_recovery.get(shard_id).copied()
                    && previous_state != recovery_state
                {
                    if toc.is_distributed() {
                        toc.send_set_replica_state_proposal(
                            collection_pass.to_string(),
                            this_peer_id,
                            *shard_id,
                            previous_state,
                            Some(recovery_state),
                        )?;
                    } else {
                        collection
                            .set_shard_replica_state(
                                *shard_id,
                                this_peer_id,
                                previous_state,
                                Some(recovery_state),
                            )
                            .await?;
                    }
                }

                continue;
            }

            // Staging delay: Allow observing Partial state before activation
            #[cfg(feature = "staging")]
            {
                let delay_secs: f64 = std::env::var("QDRANT__STAGING__SNAPSHOT_RECOVERY_DELAY")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                if delay_secs > 0.0 {
                    log::debug!(
                        "Staging: Delaying shard {shard_id} activation for {delay_secs}s (shard is in Partial state)"
                    );
                    tokio::time::sleep(std::time::Duration::from_secs_f64(delay_secs)).await;
                    log::debug!("Staging: Delay complete, proceeding with activation");
                }
            }

            // If this is the only replica, we can activate it
            // If not - de-sync is possible, so we need to run synchronization
            let other_active_replicas: Vec<_> = shard_info
                .replicas
                .iter()
                .filter(|&(&peer_id, &state)| {
                    // Check if there are *other* active replicas, after recovering collection snapshot.
                    // This should include `ReshardingScaleDown` replicas.

                    let is_active = matches!(
                        state,
                        ReplicaState::Active | ReplicaState::ReshardingScaleDown
                    );

                    peer_id != this_peer_id && is_active
                })
                .collect();

            if other_active_replicas.is_empty() {
                // No other active replicas, we can activate this shard
                // as there is no de-sync possible
                activate_shard(toc, &collection, this_peer_id, shard_id).await?;
            } else {
                match priority {
                    SnapshotPriority::NoSync => {
                        activate_shard(toc, &collection, this_peer_id, shard_id).await?;
                    }

                    SnapshotPriority::Snapshot => {
                        // Snapshot is the source of truth, we need to remove all other replicas
                        activate_shard(toc, &collection, this_peer_id, shard_id).await?;

                        let replicas_to_keep = state.config.params.replication_factor.get() - 1;
                        let mut replicas_to_remove = other_active_replicas
                            .len()
                            .saturating_sub(replicas_to_keep as usize);

                        for (peer_id, _) in other_active_replicas {
                            if replicas_to_remove > 0 {
                                // Don't need more replicas, remove this one
                                replicas_to_remove -= 1;

                                toc.request_remove_replica(
                                    collection_pass.to_string(),
                                    *shard_id,
                                    *peer_id,
                                )?;
                            } else {
                                toc.send_set_replica_state_proposal(
                                    collection_pass.to_string(),
                                    *peer_id,
                                    *shard_id,
                                    ReplicaState::Dead,
                                    None,
                                )?;
                            }
                        }
                    }

                    SnapshotPriority::Replica => {
                        // Replica is the source of truth, we need to sync recovered data with this replica
                        let (replica_peer_id, _state) =
                            other_active_replicas.into_iter().next().unwrap();
                        log::debug!(
                            "Running synchronization for shard {shard_id} of collection {collection_pass} from {replica_peer_id}",
                        );

                        // assume that if there is another peers, the server is distributed
                        toc.request_shard_transfer(
                            collection_pass.to_string(),
                            *shard_id,
                            *replica_peer_id,
                            this_peer_id,
                            true,
                            None,
                        )?;
                    }

                    // `ShardTransfer` is only used during snapshot *shard transfer*.
                    // It is only exposed in internal gRPC API and only used for *shard* snapshot recovery.
                    SnapshotPriority::ShardTransfer => unreachable!(),
                }
            }
        }

        // Remove tmp collection dir
        tokio_fs::remove_dir_all(&tmp_collection_dir).await?;

        Ok(true)
    }
    .await;

    if result.is_err() && created_collection {
        let cleanup = CollectionMetaOperations::DeleteCollection(DeleteCollectionOperation(
            collection_pass.to_string(),
        ));
        if let Err(err) = dispatcher
            .submit_collection_meta_op(cleanup, auth.clone(), None)
            .await
        {
            log::error!(
                "Failed to delete collection {collection_pass} after failed snapshot recovery: {err}",
            );
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use collection::optimizers_builder::OptimizersConfig;
    use collection::shards::channel_service::ChannelService;
    use common::ambient::{AmbientContext, AmbientFutureExt};
    use common::budget::ResourceBudget;
    use common::load_concurrency::LoadConcurrencyConfig;
    use common::mmap;
    use common::tar_unpack::tar_unpack_file;
    use fs_err as fs;
    use tempfile::{Builder, TempDir};

    use super::*;
    use crate::content_manager::collection_meta_ops::CreateCollection;
    use crate::content_manager::toc::TableOfContent;
    use crate::rbac::{Access, CollectionMultipass};
    use crate::types::{LimitsConfig, PerformanceConfig, StorageConfig};

    const SOURCE: &str = "source";
    const RECOVERED: &str = "recovered";

    fn new_test_dispatcher() -> (TempDir, tokio::runtime::Handle, Dispatcher) {
        let storage_dir = Builder::new().prefix("storage").tempdir().unwrap();
        let config = StorageConfig {
            storage_path: storage_dir.path().to_path_buf(),
            snapshots_path: storage_dir.path().join("snapshots"),
            snapshots_config: Default::default(),
            temp_path: None,
            #[expect(deprecated)]
            on_disk_payload: false,
            payload: None,
            optimizers: OptimizersConfig {
                deleted_threshold: 0.5,
                vacuum_min_vector_number: 100,
                default_segment_number: 1,
                max_segment_size: None,
                #[expect(deprecated)]
                memmap_threshold: None,
                indexing_threshold: Some(100),
                flush_interval_sec: 2,
                max_optimization_threads: Some(1),
                prevent_unoptimized: None,
            },
            optimizers_overwrite: None,
            wal: Default::default(),
            performance: PerformanceConfig {
                max_search_threads: 1,
                max_optimization_runtime_threads: 1,
                optimizer_cpu_budget: 0,
                optimizer_io_budget: 0,
                update_rate_limit: None,
                search_timeout_sec: None,
                incoming_shard_transfers_limit: Some(1),
                outgoing_shard_transfers_limit: Some(1),
                async_scorer: None,
                io_uring: None,
                load_concurrency: LoadConcurrencyConfig::default(),
                temp_segment_absorb_max_points: None,
            },
            hnsw_index: Default::default(),
            hnsw_global_config: Default::default(),
            mmap_advice: mmap::Advice::Random,
            low_memory_mode: Default::default(),
            node_type: Default::default(),
            update_queue_size: Default::default(),
            handle_collection_load_errors: false,
            recovery_mode: None,
            update_concurrency: Some(NonZeroUsize::new(1).unwrap()),
            shard_transfer_method: None,
            collection: None,
            max_collections: None,
            limits: LimitsConfig {
                max_shard_number: None,
                max_named_vectors: None,
            },
            quotas: Default::default(),
        };

        let toc = Arc::new(
            TableOfContent::new(
                &config,
                ResourceBudget::default(),
                ChannelService::new(6333, false, None, None),
                0,
                None,
            )
            .unwrap(),
        );
        let handle = toc.general_runtime_handle().clone();
        (storage_dir, handle, Dispatcher::new(toc))
    }

    fn create_source_collection(
        handle: &tokio::runtime::Handle,
        dispatcher: &Dispatcher,
        auth: &Auth,
    ) {
        let create: CreateCollection = serde_json::from_value(serde_json::json!({
            "vectors": {"size": 4, "distance": "Dot"},
            "shard_number": 1,
        }))
        .unwrap();
        handle
            .block_on(dispatcher.submit_collection_meta_op(
                CollectionMetaOperations::CreateCollection(
                    CreateCollectionOperation::new(SOURCE.to_string(), create).unwrap(),
                ),
                auth.clone(),
                None,
            ))
            .unwrap();
    }

    /// Unpack a collection snapshot and corrupt every segment's payload index config.
    ///
    /// The snapshot passes restore validation, but loading the restored shard fails after the
    /// collection has already been created.
    fn unpack_corrupted_snapshot(
        archive: &std::path::Path,
        temp_parent: &std::path::Path,
    ) -> TempDir {
        let snapshot_dir = Builder::new()
            .prefix("unpacked-snapshot")
            .tempdir_in(temp_parent)
            .unwrap();
        tar_unpack_file(archive, snapshot_dir.path()).unwrap();

        let mut segment_tars = Vec::new();
        for shard in fs::read_dir(snapshot_dir.path()).unwrap() {
            let shard_path = shard.unwrap().path();
            let segments_dir = shard_path.join("segments");
            if !segments_dir.is_dir() {
                continue;
            }
            for segment in fs::read_dir(&segments_dir).unwrap() {
                let path = segment.unwrap().path();
                if path.extension().and_then(|ext| ext.to_str()) == Some("tar") {
                    segment_tars.push(path);
                }
            }
        }
        assert!(!segment_tars.is_empty(), "snapshot has no segments");

        for segment_tar in segment_tars {
            let segments_dir = segment_tar.parent().unwrap();
            let segment_dir = segments_dir.join(segment_tar.file_stem().unwrap());
            tar_unpack_file(&segment_tar, &segment_dir).unwrap();
            fs::remove_file(&segment_tar).unwrap();

            // Lay out the segment as `restore_snapshot_in_place` would before validation
            let inner = segment_dir.join("snapshot");
            if inner.is_dir() {
                let files = inner.join("files");
                if files.is_dir() {
                    move_entries(&files, &inner);
                    fs::remove_dir(&files).unwrap();
                }
                move_entries(&inner, &segment_dir);
                fs::remove_dir(&inner).unwrap();
            }

            let payload_config = find_file(&segment_dir, "config.json")
                .into_iter()
                .find(|path| path.parent().unwrap().ends_with("payload_index"))
                .expect("segment snapshot has a payload index config");
            fs::write(payload_config, "corrupted").unwrap();
        }

        snapshot_dir
    }

    fn move_entries(from: &std::path::Path, to: &std::path::Path) {
        for entry in fs::read_dir(from).unwrap() {
            let path = entry.unwrap().path();
            fs::rename(&path, to.join(path.file_name().unwrap())).unwrap();
        }
    }

    fn find_file(dir: &std::path::Path, file_name: &str) -> Vec<std::path::PathBuf> {
        let mut found = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.extend(find_file(&path, file_name));
            } else if path.file_name().and_then(|name| name.to_str()) == Some(file_name) {
                found.push(path);
            }
        }
        found
    }

    #[test]
    fn failed_snapshot_recovery_removes_newly_created_collection() {
        let (storage_dir, handle, dispatcher) = new_test_dispatcher();
        let auth = Auth::new_internal(Access::full("snapshot recovery test"));
        create_source_collection(&handle, &dispatcher, &auth);

        let source_pass = CollectionMultipass.issue_pass(SOURCE);
        let snapshot = handle
            .block_on(
                dispatcher
                    .toc(&auth, &new_unchecked_verification_pass())
                    .create_snapshot(&source_pass),
            )
            .unwrap();
        let archive = dispatcher
            .toc(&auth, &new_unchecked_verification_pass())
            .snapshots_path_for_collection(SOURCE)
            .join(&snapshot.name);

        let recovered_pass = CollectionMultipass.issue_pass(RECOVERED);
        let corrupt_snapshot = unpack_corrupted_snapshot(&archive, storage_dir.path());
        let error = handle
            .block_on(
                recover_from_snapshot_data(
                    &dispatcher,
                    &auth,
                    &recovered_pass,
                    SnapshotData::Unpacked(corrupt_snapshot),
                    None,
                )
                .measured(AmbientContext::new()),
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("Failed to deserialize"),
            "unexpected recovery error: {error}"
        );

        let toc = dispatcher.toc(&auth, &new_unchecked_verification_pass());
        assert!(
            handle
                .block_on(toc.get_collection(&recovered_pass))
                .is_err()
        );
        assert!(
            !storage_dir
                .path()
                .join("collections")
                .join(RECOVERED)
                .exists()
        );

        // A failed recovery into an existing collection must keep it
        let corrupt_snapshot = unpack_corrupted_snapshot(&archive, storage_dir.path());
        let error = handle
            .block_on(
                recover_from_snapshot_data(
                    &dispatcher,
                    &auth,
                    &source_pass,
                    SnapshotData::Unpacked(corrupt_snapshot),
                    None,
                )
                .measured(AmbientContext::new()),
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("Failed to deserialize"),
            "unexpected recovery error: {error}"
        );
        assert!(handle.block_on(toc.get_collection(&source_pass)).is_ok());
        assert!(storage_dir.path().join("collections").join(SOURCE).exists());
    }
}
