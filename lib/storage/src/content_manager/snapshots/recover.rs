use std::collections::HashMap;

use collection::collection::Collection;
use collection::collection::payload_index_schema::PayloadIndexSchema;
use collection::common::sha_256::hashes_equal;
use collection::config::{CollectionConfigInternal, CollectionParams};
use collection::operations::snapshot_ops::{SnapshotPriority, SnapshotRecover};
use collection::operations::types::{SparseIndexParams, SparseVectorParams};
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
use shard::files::PAYLOAD_INDEX_CONFIG_FILE;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::RecoveryType;

use crate::content_manager::collection_meta_ops::{
    CollectionMetaOperations, CreateCollectionOperation, CreatePayloadIndex,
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

    // Dense vectors, sparse vectors, and shard count must match. A sparse
    // vector present only in the snapshot used to be accepted, then queries
    // for that name panicked.
    ensure_snapshot_compatible(&snapshot_config.params, &state.config.params)?;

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

/// Refuse recovery into an existing collection whose vector schema or shard
/// count does not match the snapshot.
fn ensure_snapshot_compatible(
    snapshot: &CollectionParams,
    existing: &CollectionParams,
) -> Result<(), StorageError> {
    if snapshot.vectors != existing.vectors {
        return Err(StorageError::bad_input(format!(
            "Snapshot is not compatible with existing collection: Collection vectors: {:?} Snapshot Vectors: {:?}",
            existing.vectors, snapshot.vectors
        )));
    }
    // An absent sparse-vector map and an empty one describe the same storage.
    let sparse_vectors_match = match (&snapshot.sparse_vectors, &existing.sparse_vectors) {
        (Some(a), Some(b)) => {
            // An absent sparse index and an index with no settings are equivalent.
            let compatible = |x: &SparseVectorParams, y: &SparseVectorParams| {
                let mut x = x.clone();
                let mut y = y.clone();
                x.index = x
                    .index
                    .filter(|index| *index != SparseIndexParams::default());
                y.index = y
                    .index
                    .filter(|index| *index != SparseIndexParams::default());
                // An absent modifier and an explicit none both disable IDF weighting.
                x.modifier = x.modifier.filter(|modifier| *modifier != Modifier::None);
                y.modifier = y.modifier.filter(|modifier| *modifier != Modifier::None);
                x == y
            };
            a.len() == b.len()
                && a.iter()
                    .all(|(name, x)| b.get(name).is_some_and(|y| compatible(x, y)))
        }
        (Some(a), None) | (None, Some(a)) => a.is_empty(),
        (None, None) => true,
    };
    if !sparse_vectors_match {
        return Err(StorageError::bad_input(format!(
            "Snapshot is not compatible with existing collection: Collection sparse vectors: {:?} Snapshot sparse vectors: {:?}",
            existing.sparse_vectors, snapshot.sparse_vectors
        )));
    }
    if snapshot.shard_number != existing.shard_number {
        return Err(StorageError::bad_input(format!(
            "Snapshot is not compatible with existing collection: Collection shard number: {:?} Snapshot shard number: {:?}",
            existing.shard_number, snapshot.shard_number
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroU32;

    use collection::config::CollectionParams;
    use collection::operations::types::{SparseIndexParams, SparseVectorParams, VectorsConfig};
    use collection::operations::vector_params_builder::VectorParamsBuilder;
    use segment::data_types::modifier::Modifier;
    use segment::types::Distance;

    use super::ensure_snapshot_compatible;
    use crate::StorageError;

    fn params_with_sparse(sparse_name: Option<&str>) -> CollectionParams {
        let mut params = CollectionParams::empty();
        params.vectors = VectorsConfig::Multi(BTreeMap::from([(
            "d".to_string(),
            VectorParamsBuilder::new(2, Distance::Dot).build(),
        )]));
        if let Some(name) = sparse_name {
            params.sparse_vectors = Some(BTreeMap::from([(
                name.to_string(),
                SparseVectorParams {
                    index: None,
                    modifier: None,
                },
            )]));
        }
        params
    }

    fn assert_incompatible(snapshot: &CollectionParams, existing: &CollectionParams) {
        let err = ensure_snapshot_compatible(snapshot, existing).unwrap_err();
        let StorageError::BadInput { description } = err else {
            panic!("expected bad input, got {err:?}");
        };
        assert!(
            description.starts_with("Snapshot is not compatible with existing collection"),
            "{description}"
        );
    }

    #[test]
    fn sparse_vector_mismatch_is_incompatible() {
        let existing = params_with_sparse(None);
        let snapshot = params_with_sparse(Some("s"));
        assert_incompatible(&snapshot, &existing);

        let existing = params_with_sparse(Some("s"));
        let snapshot = params_with_sparse(Some("other"));
        assert_incompatible(&snapshot, &existing);
    }

    #[test]
    fn matching_sparse_vectors_are_compatible() {
        let without = params_with_sparse(None);
        assert!(ensure_snapshot_compatible(&without, &without).is_ok());

        let with_sparse = params_with_sparse(Some("s"));
        assert!(ensure_snapshot_compatible(&with_sparse, &with_sparse).is_ok());
    }

    #[test]
    fn dense_or_shard_mismatch_stays_incompatible() {
        let existing = params_with_sparse(None);
        let mut snapshot = params_with_sparse(None);
        snapshot.vectors = VectorsConfig::Multi(BTreeMap::from([(
            "other".to_string(),
            VectorParamsBuilder::new(2, Distance::Dot).build(),
        )]));
        assert_incompatible(&snapshot, &existing);

        let mut snapshot = params_with_sparse(Some("s"));
        snapshot.shard_number = NonZeroU32::new(3).expect("shard number");
        let existing = params_with_sparse(Some("s"));
        assert_incompatible(&snapshot, &existing);
    }
    #[test]
    fn absent_and_empty_sparse_vectors_are_compatible() {
        let absent = params_with_sparse(None);
        let mut empty = params_with_sparse(None);
        empty.sparse_vectors = Some(BTreeMap::new());

        assert!(ensure_snapshot_compatible(&absent, &empty).is_ok());
        assert!(ensure_snapshot_compatible(&empty, &absent).is_ok());

        let nonempty = params_with_sparse(Some("s"));
        assert_incompatible(&empty, &nonempty);
        assert_incompatible(&nonempty, &empty);
        assert_incompatible(&nonempty, &absent);
    }

    #[test]
    fn absent_and_default_sparse_index_are_compatible() {
        let absent = params_with_sparse(Some("s"));
        let with_params = |params: SparseVectorParams| {
            let mut collection = params_with_sparse(Some("s"));
            collection
                .sparse_vectors
                .as_mut()
                .unwrap()
                .insert("s".to_string(), params);
            collection
        };
        let default_index = with_params(serde_json::from_str(r#"{"index": {}}"#).unwrap());
        assert_eq!(
            default_index.sparse_vectors.as_ref().unwrap()["s"].index,
            Some(SparseIndexParams::default())
        );

        assert!(ensure_snapshot_compatible(&absent, &default_index).is_ok());
        assert!(ensure_snapshot_compatible(&default_index, &absent).is_ok());

        let different = [
            SparseVectorParams {
                index: Some(SparseIndexParams {
                    full_scan_threshold: Some(100),
                    ..SparseIndexParams::default()
                }),
                modifier: None,
            },
            SparseVectorParams {
                index: None,
                modifier: Some(Modifier::Idf),
            },
            SparseVectorParams {
                index: Some(SparseIndexParams::default()),
                modifier: Some(Modifier::Idf),
            },
        ];
        for params in different {
            let other = with_params(params);
            assert_incompatible(&absent, &other);
            assert_incompatible(&other, &absent);
            assert_incompatible(&default_index, &other);
            assert_incompatible(&other, &default_index);
        }
    }

    #[test]
    fn absent_and_none_sparse_modifiers_are_compatible() {
        let sparse = |index: Option<SparseIndexParams>, modifier: Option<Modifier>| {
            let mut params = params_with_sparse(Some("s"));
            params
                .sparse_vectors
                .as_mut()
                .unwrap()
                .insert("s".to_string(), SparseVectorParams { index, modifier });
            params
        };
        let default_index: SparseVectorParams =
            serde_json::from_str(r#"{"index": {}, "modifier": "none"}"#).unwrap();
        assert_eq!(default_index.modifier, Some(Modifier::None));

        let absent = sparse(None, None);
        let explicit = [
            sparse(None, Some(Modifier::None)),
            sparse(default_index.index, default_index.modifier),
        ];
        let idf = sparse(None, Some(Modifier::Idf));
        for equivalent in &explicit {
            assert!(ensure_snapshot_compatible(&absent, equivalent).is_ok());
            assert!(ensure_snapshot_compatible(equivalent, &absent).is_ok());
            assert_incompatible(equivalent, &idf);
            assert_incompatible(&idf, equivalent);
        }
        assert_incompatible(&absent, &idf);
        assert_incompatible(&idf, &absent);
    }
}
