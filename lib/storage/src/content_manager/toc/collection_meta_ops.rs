use std::collections::HashSet;

use collection::collection::AbortReshardingScope;
use collection::collection_state;
use collection::config::ShardingMethod;
use collection::events::{CollectionDeletedEvent, IndexCreatedEvent};
use collection::shards::collection_shard_distribution::CollectionShardDistribution;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::transfer::ShardTransfer;
use collection::shards::{CollectionId, transfer};
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::fs::safe_delete_in_tmp;

use super::temp_directories::DELETED_SUBDIR_NAME;
use super::{COLLECTION_DELETE_SPIN_INTERVAL, COLLECTION_DELETE_WAIT_TIMEOUT, TableOfContent};
use crate::common::utils::try_unwrap_with_timeout_async;
use crate::content_manager::alias_mapping::AliasMapping;
use crate::content_manager::collection_meta_ops::*;
use crate::content_manager::collections_ops::Checker as _;
use crate::content_manager::consensus_ops::ConsensusOperations;
use crate::content_manager::consensus_state_machine::apply_collection_config_diffs;
use crate::content_manager::errors::StorageError;
use crate::content_manager::shard_distribution::ShardDistributionProposal;

impl TableOfContent {
    pub(super) fn perform_collection_meta_op_sync(
        &self,
        operation: CollectionMetaOperations,
    ) -> Result<bool, StorageError> {
        self.general_runtime
            .block_on(self.perform_collection_meta_op(operation))
    }

    /// ## Cancel safety
    ///
    /// This function is **not** cancel safe.
    pub async fn perform_collection_meta_op(
        &self,
        operation: CollectionMetaOperations,
    ) -> Result<bool, StorageError> {
        match operation {
            CollectionMetaOperations::CreateCollection(mut operation) => {
                log::info!("Creating collection {}", operation.collection_name);
                let distribution = match operation.take_distribution() {
                    None => match operation
                        .create_collection
                        .sharding_method
                        .unwrap_or_default()
                    {
                        ShardingMethod::Auto => {
                            let collection_defaults = self.storage_config.collection.as_ref();

                            let number_of_peers = 1; // this is a single node deployment
                            let suggested_shard_number = collection_defaults
                                .map(|config| config.get_shard_number(number_of_peers, 1));

                            let shard_number = operation
                                .create_collection
                                .shard_number
                                .or(suggested_shard_number);
                            CollectionShardDistribution::all_local(shard_number, self.this_peer_id)
                        }
                        ShardingMethod::Custom => ShardDistributionProposal::empty().into(),
                    },
                    Some(distribution) => distribution.into(),
                };
                self.create_collection(
                    &operation.collection_name,
                    operation.create_collection,
                    distribution,
                )
                .await
            }
            CollectionMetaOperations::UpdateCollection(operation) => {
                log::info!("Updating collection {}", operation.collection_name);
                self.update_collection(operation).await
            }
            CollectionMetaOperations::DeleteCollection(operation) => {
                log::info!("Deleting collection {}", operation.0);
                self.delete_collection(&operation.0).await
            }
            CollectionMetaOperations::ChangeAliases(operation) => {
                log::debug!("Changing aliases");
                self.update_aliases(operation).await
            }
            CollectionMetaOperations::Resharding(collection, operation) => {
                log::debug!("Resharding {operation:?} of {collection}");

                self.handle_resharding(collection, operation)
                    .await
                    .map(|_| true)
            }
            CollectionMetaOperations::TransferShard(collection, operation) => {
                log::debug!("Transfer shard {operation:?} of {collection}");

                self.handle_transfer(collection, operation)
                    .await
                    .map(|()| true)
            }
            CollectionMetaOperations::SetShardReplicaState(operation) => {
                log::debug!("Set shard replica state {operation:?}");
                self.set_shard_replica_state(operation).await.map(|()| true)
            }
            CollectionMetaOperations::Nop { .. } => Ok(true),
            CollectionMetaOperations::CreateShardKey(create_shard_key) => {
                log::debug!("Create shard key {create_shard_key:?}");
                self.create_shard_key(create_shard_key).await.map(|()| true)
            }
            CollectionMetaOperations::DropShardKey(drop_shard_key) => {
                log::debug!("Drop shard key {drop_shard_key:?}");
                self.drop_shard_key(drop_shard_key).await.map(|()| true)
            }
            CollectionMetaOperations::CreatePayloadIndex(create_payload_index) => {
                log::debug!("Create payload index {create_payload_index:?}");
                self.create_payload_index(create_payload_index)
                    .await
                    .map(|()| true)
            }
            CollectionMetaOperations::DropPayloadIndex(drop_payload_index) => {
                log::debug!("Drop payload index {drop_payload_index:?}");
                self.drop_payload_index(drop_payload_index)
                    .await
                    .map(|()| true)
            }
            CollectionMetaOperations::CreateNamedVector(create_named_vector) => {
                log::debug!("Create named vector {create_named_vector:?}");
                self.create_named_vector(create_named_vector)
                    .await
                    .map(|()| true)
            }
            CollectionMetaOperations::DeleteNamedVector(delete_named_vector) => {
                log::debug!("Delete named vector {delete_named_vector:?}");
                self.delete_named_vector(delete_named_vector)
                    .await
                    .map(|()| true)
            }
            #[cfg(feature = "staging")]
            CollectionMetaOperations::TestSlowDown(test_slow_down) => {
                test_slow_down.execute(self.this_peer_id).await;
                Ok(true)
            }
            #[cfg(feature = "staging")]
            CollectionMetaOperations::TestTransientError(test_transient_error) => {
                test_transient_error
                    .execute(self.this_peer_id)
                    .map(|()| true)
            }
        }
    }

    async fn update_collection(
        &self,
        mut operation: UpdateCollectionOperation,
    ) -> Result<bool, StorageError> {
        let replica_changes = operation.take_shard_replica_changes();
        let collection = self
            .get_collection_unchecked(&operation.collection_name)
            .await?;

        // Check every diff against a copy of the config first. A diff rejected in the middle of
        // the operation must not keep the diffs saved before it.
        //
        // `ClusterState::plan_update_collection` checks an operation with the same call, so both
        // reject the same ones. Once the state machine drives consensus, this call is the only
        // thing checking a diff on this path, and it goes with the code below it.
        let config_before = collection.config().await;
        let mut config_after = config_before.clone();
        apply_collection_config_diffs(&mut config_after, &operation.update_collection)?;

        // Recreating optimizers cancels in-flight optimizations, so only do it when the update
        // changes what optimizers are built from. Clients that re-send the same config on every
        // run would otherwise keep cancelling optimizations, and every cancelled optimization
        // under writes leaves an extra segment behind.
        //
        // Recreating also clears optimizer errors, and re-sending an unchanged config is how
        // users restart failed optimizers, so keep doing it while an error is recorded.
        let recreate_optimizers = config_before.is_core_config_updated(&config_after)
            || collection.has_optimizer_errors().await;

        let UpdateCollection {
            vectors,
            hnsw_config,
            params,
            optimizers_config,
            quantization_config,
            sparse_vectors,
            strict_mode_config: strict_mode,
            metadata,
            rescoring_strategy,
        } = operation.update_collection;
        if let Some(diff) = optimizers_config {
            collection.update_optimizer_params_from_diff(diff).await?;
        }
        if let Some(diff) = params {
            collection.update_params_from_diff(diff).await?;
        }
        if let Some(diff) = hnsw_config {
            collection.update_hnsw_config_from_diff(diff).await?;
        }
        if let Some(diff) = vectors {
            collection.update_vectors_from_diff(&diff).await?;
        }
        if let Some(diff) = quantization_config {
            collection
                .update_quantization_config_from_diff(diff)
                .await?;
        }
        if let Some(diff) = sparse_vectors {
            collection.update_sparse_vectors_from_other(&diff).await?;
        }
        if let Some(changes) = replica_changes {
            collection.handle_replica_changes(changes).await?;
        }
        if let Some(strict_mode) = strict_mode {
            collection.update_strict_mode_config(strict_mode).await?;
        }

        if let Some(metadata) = metadata {
            collection.update_metadata(metadata).await?;
        }

        if let Some(strategy) = rescoring_strategy {
            collection.update_rescoring_strategy(strategy).await?;
        }

        collection.print_warnings().await;

        // Recreate optimizers
        //
        // This runs in the background and does not block: this path is reached from consensus, and
        // stopping the existing optimizers can take a long time (in-flight optimizations are
        // awaited), which would otherwise stall the consensus loop and can take down a cluster.
        if recreate_optimizers {
            collection.recreate_optimizers_background();
        }

        // Wake up the optimizers, as any update does. Re-sending an unchanged config is how
        // users start optimizations that wait for a trigger, e.g. after a restart.
        collection.trigger_optimizers().await;
        Ok(true)
    }

    pub(super) async fn delete_collection(
        &self,
        collection_name: &str,
    ) -> Result<bool, StorageError> {
        let _collection_create_guard = self.collection_create_lock.lock().await;

        self.alias_persistence
            .write()
            .await
            .remove_collection(collection_name)?;

        let to_delete;
        let result;
        let collection_path = self.get_collection_path(collection_name);
        let safe_delete_path = self.storage_config.storage_path.join(DELETED_SUBDIR_NAME);

        let removed_opt = self.collections.write().await.remove(collection_name);
        if let Some(removed) = removed_opt {
            if let Some(state) = removed.resharding_state().await
                && let Err(err) = removed
                    .abort_resharding(state.key(), true, AbortReshardingScope::default())
                    .await
            {
                log::error!(
                    "Failed to abort resharding {} when deleting collection {collection_name}: \
                         {err}",
                    state.key(),
                );
            }

            removed.stop_gracefully().await;

            // If we try to wait for the collection to be freed, and fail if it is still busy after timeout
            // it can risk stopping the consensus progress.
            //
            // Instead, we proceed with removal regardless, as it should be safe to remove files
            // at least on Linux.
            let removed_collection_res = try_unwrap_with_timeout_async(
                removed,
                COLLECTION_DELETE_SPIN_INTERVAL,
                COLLECTION_DELETE_WAIT_TIMEOUT,
            )
            .await;

            match removed_collection_res {
                Ok(collection) => drop(collection),
                Err(busy_collection) => {
                    debug_assert!(false, "Collection `{collection_name}` is busy");
                    log::error!(
                        "Collection `{collection_name}` is busy and cannot be removed in time."
                    );
                    drop(busy_collection);
                }
            };

            to_delete = Some(safe_delete_in_tmp(&collection_path, &safe_delete_path)?);

            // Solve all issues related to this collection
            issues::publish(CollectionDeletedEvent {
                collection_id: collection_name.to_string(),
            });

            result = true;
        } else {
            // we hold the collection_create lock to make sure no one is creating this collection
            // otherwise we would delete its content now
            if collection_path.exists() {
                log::warn!(
                    "Collection {collection_name} is not loaded, but its directory still exists. Deleting it."
                );
                to_delete = Some(safe_delete_in_tmp(&collection_path, &safe_delete_path)?);
            } else {
                to_delete = None;
            }

            result = false;
        }

        if let Some(to_delete) = to_delete {
            tokio::task::spawn_blocking(move || {
                if let Err(error) = to_delete.close() {
                    log::error!("Can't delete collection from disk: {error}");
                }
            });
        }

        Ok(result)
    }

    /// performs several alias changes in an atomic fashion
    async fn update_aliases(
        &self,
        operation: ChangeAliasesOperation,
    ) -> Result<bool, StorageError> {
        // Lock all collections for alias changes
        // Prevent search on partially switched collections
        let collection_lock = self.collections.write().await;
        let mut alias_lock = self.alias_persistence.write().await;

        // Validate and apply `actions` to a copy of the mapping, and save it once at the end.
        //
        // Rejecting an action in the middle of the list must not keep the actions before it,
        // so nothing is persisted until every action is validated.
        let mut aliases = alias_lock.state().clone();

        apply_alias_actions(&mut aliases, &operation.actions, |collection_name| {
            collection_lock.collection_exists(collection_name)
        })?;

        alias_lock.apply_state(aliases)?;

        Ok(true)
    }

    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    async fn handle_resharding(
        &self,
        collection_id: CollectionId,
        operation: ReshardingOperation,
    ) -> Result<(), StorageError> {
        let collection = self.get_collection_unchecked(&collection_id).await?;
        let Some(proposal_sender) = self.consensus_proposal_sender.clone() else {
            return Err(StorageError::service_error(
                "Can't handle resharding, this is a single node deployment",
            ));
        };

        match operation {
            ReshardingOperation::Start(key) => {
                let consensus = match self.toc_dispatcher.lock().as_ref() {
                    Some(consensus) => Box::new(consensus.clone()),
                    None => {
                        return Err(StorageError::service_error(
                            "Can't handle transfer, this is a single node deployment",
                        ));
                    }
                };

                let on_finish = {
                    let collection_id = collection_id.clone();
                    let key = key.clone();
                    let proposal_sender = proposal_sender.clone();
                    async move {
                        let operation = ConsensusOperations::finish_resharding(collection_id, key);
                        if let Err(error) = proposal_sender.send(operation) {
                            log::error!("Can't report resharding progress to consensus: {error}");
                        };
                    }
                };

                let on_failure = {
                    let collection_id = collection_id.clone();
                    let key = key.clone();
                    async move {
                        if let Err(error) = proposal_sender
                            .send(ConsensusOperations::abort_resharding(collection_id, key))
                        {
                            log::error!("Can't report resharding progress to consensus: {error}");
                        };
                    }
                };

                collection
                    .start_resharding(key, consensus, on_finish, on_failure)
                    .await?;
            }

            ReshardingOperation::CommitRead(key) => {
                collection.commit_read_hashring(&key).await?;
            }

            ReshardingOperation::CommitWrite(key) => {
                collection.commit_write_hashring(&key).await?;
            }

            ReshardingOperation::Finish(key) => {
                collection.finish_resharding(key).await?;
            }

            ReshardingOperation::Abort(key) => {
                collection
                    .abort_resharding(key, false, AbortReshardingScope::default())
                    .await?;
            }
        }

        Ok(())
    }

    async fn handle_transfer(
        &self,
        collection_id: CollectionId,
        transfer_operation: ShardTransferOperations,
    ) -> Result<(), StorageError> {
        let collection = self.get_collection_unchecked(&collection_id).await?;
        let Some(proposal_sender) = self.consensus_proposal_sender.clone() else {
            return Err(StorageError::service_error(
                "Can't handle transfer, this is a single node deployment",
            ));
        };

        match transfer_operation {
            ShardTransferOperations::Start(transfer) => {
                let collection_state::State {
                    shards,
                    transfers,
                    shards_key_mapping,
                    resharding,
                    ..
                } = collection.state().await;
                let all_peers: HashSet<_> = self
                    .channel_service
                    .id_to_address
                    .read()
                    .keys()
                    .cloned()
                    .collect();

                let source_replicas = shards.get(&transfer.shard_id).map(|info| &info.replicas);

                let destination_replicas = transfer
                    .to_shard_id
                    .and_then(|to_shard_id| shards.get(&to_shard_id))
                    .map(|info| &info.replicas);

                // Valid transfer:
                // All peers: 123, 321, 111, 222, 333
                // Peers: shard_id=1 - [{123: Active}]
                // Transfer: {123 -> 321}, shard_id=1

                // Invalid transfer:
                // All peers: 123, 321, 111, 222, 333
                // Peers: shard_id=1 - [{123: Active}]
                // Transfer: {321 -> 123}, shard_id=1

                transfer::helpers::validate_transfer(
                    &transfer,
                    &all_peers,
                    source_replicas,
                    destination_replicas,
                    &transfers,
                    &shards_key_mapping,
                    resharding.as_ref().map(|resharding| resharding.direction),
                )?;

                let is_resharding =
                    transfer.method == Some(transfer::ShardTransferMethod::ReshardingStreamRecords);

                if is_resharding {
                    let Some(resharding) = resharding.as_ref() else {
                        return Err(StorageError::bad_request(
                            "Resharding shard transfer can't be started, because resharding is not in progress",
                        ));
                    };

                    let Some(to_shard_id) = transfer.to_shard_id else {
                        return Err(StorageError::bad_request(
                            "Target shard is not set for resharding transfer",
                        ));
                    };

                    transfer::helpers::check_resharding_transfer_target(
                        resharding.direction,
                        resharding.shard_id,
                        &transfer,
                        to_shard_id,
                    )
                    .map_err(StorageError::bad_request)?;
                }

                let on_finish = {
                    let collection_id = collection_id.clone();
                    let transfer = transfer.clone();
                    let proposal_sender = proposal_sender.clone();
                    async move {
                        let operation =
                            ConsensusOperations::finish_transfer(collection_id, transfer);

                        if let Err(error) = proposal_sender.send(operation) {
                            log::error!("Can't report transfer progress to consensus: {error}");
                        };
                    }
                };

                let on_failure = {
                    let collection_id = collection_id.clone();
                    let transfer = transfer.clone();
                    async move {
                        if let Err(error) =
                            proposal_sender.send(ConsensusOperations::abort_transfer(
                                collection_id,
                                transfer,
                                "transmission failed",
                            ))
                        {
                            log::error!("Can't report transfer progress to consensus: {error}");
                        };
                    }
                };

                let shard_consensus = match self.toc_dispatcher.lock().as_ref() {
                    Some(consensus) => Box::new(consensus.clone()),
                    None => {
                        return Err(StorageError::service_error(
                            "Can't handle transfer, this is a single node deployment",
                        ));
                    }
                };

                let temp_dir = self.optional_temp_or_storage_temp_path()?;
                collection
                    .start_shard_transfer(
                        transfer,
                        shard_consensus,
                        temp_dir,
                        on_finish,
                        on_failure,
                    )
                    .await?;
            }
            ShardTransferOperations::Restart(transfer_restart) => {
                let transfer_key = transfer_restart.key();

                // The record must exist. A restart updates the record in place, never
                // removing it, so a missing record means a stale duplicate restart —
                // reject it. A restart to an unchanged method is not rejected here; it
                // is an idempotent no-op inside `restart_shard_transfer`.
                let Some(old_transfer) = collection
                    .shards_holder()
                    .read()
                    .await
                    .get_transfer(&transfer_key)
                else {
                    return Err(StorageError::bad_request(format!(
                        "There is no transfer for shard {} from {} to {}",
                        transfer_key.shard_id, transfer_key.from, transfer_key.to,
                    )));
                };

                // The replacement record: preserve the old sync flag, drop
                // to_shard_id and any filter, switch to the new method.
                let new_transfer = ShardTransfer {
                    shard_id: transfer_restart.shard_id,
                    to_shard_id: None,
                    from: transfer_restart.from,
                    to: transfer_restart.to,
                    sync: old_transfer.sync,
                    method: Some(transfer_restart.method),
                    filter: None,
                };

                let on_finish = {
                    let collection_id = collection_id.clone();
                    let transfer = new_transfer.clone();
                    let proposal_sender = proposal_sender.clone();
                    async move {
                        let operation =
                            ConsensusOperations::finish_transfer(collection_id, transfer);

                        if let Err(error) = proposal_sender.send(operation) {
                            log::error!("Can't report transfer progress to consensus: {error}");
                        };
                    }
                };

                let on_failure = {
                    let collection_id = collection_id.clone();
                    let transfer = new_transfer.clone();
                    async move {
                        if let Err(error) =
                            proposal_sender.send(ConsensusOperations::abort_transfer(
                                collection_id,
                                transfer,
                                "transmission failed",
                            ))
                        {
                            log::error!("Can't report transfer progress to consensus: {error}");
                        };
                    }
                };

                let shard_consensus = match self.toc_dispatcher.lock().as_ref() {
                    Some(consensus) => Box::new(consensus.clone()),
                    None => {
                        return Err(StorageError::service_error(
                            "Can't handle transfer, this is a single node deployment",
                        ));
                    }
                };

                let temp_dir = self.optional_temp_or_storage_temp_path()?;
                collection
                    .restart_shard_transfer(
                        transfer_key,
                        new_transfer,
                        shard_consensus,
                        temp_dir,
                        on_finish,
                        on_failure,
                    )
                    .await?;
            }
            ShardTransferOperations::Finish(transfer) => {
                // Validate transfer exists to prevent double handling
                collection.validate_transfer_exists(&transfer.key()).await?;

                collection.finish_shard_transfer(transfer, None).await?;
            }
            ShardTransferOperations::RecoveryToPartial(transfer)
            | ShardTransferOperations::SnapshotRecovered(transfer) => {
                // Validate transfer exists
                collection.validate_transfer_exists(&transfer).await?;

                let collection = self.get_collection_unchecked(&collection_id).await?;

                let current_state = collection
                    .shards_holder()
                    .read()
                    .await
                    .get_shard(transfer.shard_id)
                    .and_then(|replica_set| replica_set.peer_state(transfer.to));

                let Some(current_state) = current_state else {
                    return Err(StorageError::bad_input(format!(
                        "Replica {} of {collection_id}:{} does not exist",
                        transfer.to, transfer.shard_id,
                    )));
                };

                match current_state {
                    ReplicaState::PartialSnapshot | ReplicaState::Recovery => (),
                    ReplicaState::Active
                    | ReplicaState::Dead
                    | ReplicaState::Partial
                    | ReplicaState::Initializing
                    | ReplicaState::Listener
                    | ReplicaState::Resharding
                    | ReplicaState::ReshardingScaleDown
                    | ReplicaState::ActiveRead
                    | ReplicaState::ManualRecovery => {
                        return Err(StorageError::bad_input(format!(
                            "Replica {} of {collection_id}:{} has unexpected {current_state:?} \
                             (expected {:?} or {:?})",
                            transfer.to,
                            transfer.shard_id,
                            ReplicaState::PartialSnapshot,
                            ReplicaState::Recovery,
                        )));
                    }
                }

                log::debug!(
                    "Set shard replica state from {current_state:?} to {:?}",
                    ReplicaState::Partial,
                );

                collection
                    .set_shard_replica_state(
                        transfer.shard_id,
                        transfer.to,
                        ReplicaState::Partial,
                        Some(current_state),
                    )
                    .await?;
            }
            ShardTransferOperations::Abort { transfer, reason } => {
                // Validate transfer exists to prevent double handling
                collection.validate_transfer_exists(&transfer).await?;
                log::warn!("Aborting shard transfer: {reason}");
                collection
                    .abort_shard_transfer_and_resharding(transfer)
                    .await?;
            }
        };
        Ok(())
    }

    async fn set_shard_replica_state(
        &self,
        operation: SetShardReplicaState,
    ) -> Result<(), StorageError> {
        self.get_collection_unchecked(&operation.collection_name)
            .await?
            .set_shard_replica_state(
                operation.shard_id,
                operation.peer_id,
                operation.state,
                operation.from_state,
            )
            .await?;
        Ok(())
    }

    /// ## Cancel safety
    ///
    /// This function is **not** cancel safe.
    async fn create_shard_key(&self, operation: CreateShardKey) -> Result<(), StorageError> {
        let use_initializing_state = self.is_distributed()
            && self
                .get_channel_service()
                .all_peers_at_version(&CREATE_CUSTOM_SHARDS_IN_INITIALIZING_STATE);

        let init_state = if let Some(initial_state) = operation.initial_state {
            initial_state
        } else if use_initializing_state {
            ReplicaState::Initializing
        } else {
            ReplicaState::Active
        };

        self.get_collection_unchecked(&operation.collection_name)
            .await?
            .create_shard_key(operation.shard_key, operation.placement, init_state)
            .await?;

        Ok(())
    }

    async fn drop_shard_key(&self, operation: DropShardKey) -> Result<(), StorageError> {
        self.get_collection_unchecked(&operation.collection_name)
            .await?
            .drop_shard_key(operation.shard_key)
            .await?;
        Ok(())
    }

    async fn create_payload_index(
        &self,
        operation: CreatePayloadIndex,
    ) -> Result<(), StorageError> {
        // We measure hardware on collection level here to not touch consensus for measurements but still
        // measure hw for payload index creation on all nodes.
        let collection_ctx = AmbientContext::request(
            &operation.collection_name,
            self.get_collection_hw_metrics(operation.collection_name.clone()),
        );

        let collection = self
            .get_collection_unchecked(&operation.collection_name)
            .await?;
        collection
            .create_payload_index(operation.field_name.clone(), operation.field_schema)
            .measured(collection_ctx)
            .await?;

        // We can solve issues related to this missing index
        issues::publish(IndexCreatedEvent {
            collection_id: operation.collection_name,
            field_name: operation.field_name,
        });

        Ok(())
    }

    async fn drop_payload_index(&self, operation: DropPayloadIndex) -> Result<(), StorageError> {
        self.get_collection_unchecked(&operation.collection_name)
            .await?
            .drop_payload_index(operation.field_name)
            .await?;
        Ok(())
    }

    async fn create_named_vector(&self, operation: CreateNamedVector) -> Result<(), StorageError> {
        let collection_ctx = AmbientContext::request(
            &operation.collection_name,
            self.get_collection_hw_metrics(operation.collection_name.clone()),
        );

        let collection = self
            .get_collection_unchecked(&operation.collection_name)
            .await?;
        collection
            .create_named_vector(operation.vector_name, operation.config)
            .measured(collection_ctx)
            .await?;

        Ok(())
    }

    async fn delete_named_vector(&self, operation: DeleteNamedVector) -> Result<(), StorageError> {
        self.get_collection_unchecked(&operation.collection_name)
            .await?
            .delete_named_vector(operation.vector_name)
            .await?;

        Ok(())
    }
}

/// Apply `actions` to `aliases`, validating each one against `collection_exists`.
///
/// Returns on the first invalid action, leaving `aliases` partially updated. `update_aliases`
/// works on a copy it only saves on success, so a rejected operation changes nothing.
///
/// `ClusterState::plan_change_aliases` calls this as well, so that both accept and reject the
/// same operations. Inline it back here once the state machine drives consensus and this is the
/// only caller.
pub(crate) fn apply_alias_actions(
    aliases: &mut AliasMapping,
    actions: &[AliasOperations],
    collection_exists: impl Fn(&str) -> bool,
) -> Result<(), StorageError> {
    for action in actions {
        match action {
            AliasOperations::CreateAlias(CreateAliasOperation { create_alias }) => {
                let CreateAlias {
                    collection_name,
                    alias_name,
                } = create_alias;

                // `collection_name` must name a collection, not an alias
                if !collection_exists(collection_name) {
                    return Err(StorageError::not_found(format!(
                        "Collection `{collection_name}` does not exist"
                    )));
                }

                if collection_exists(alias_name) {
                    return Err(StorageError::already_exists(format!(
                        "Collection `{alias_name}` already exists"
                    )));
                }

                aliases.insert(alias_name.clone(), collection_name.clone());
            }

            AliasOperations::DeleteAlias(DeleteAliasOperation { delete_alias }) => {
                let DeleteAlias { alias_name } = delete_alias;

                // Deleting an alias that does not exist is a no-op, not an error
                aliases.remove(alias_name);
            }

            AliasOperations::RenameAlias(RenameAliasOperation { rename_alias }) => {
                let RenameAlias {
                    old_alias_name,
                    new_alias_name,
                } = rename_alias;

                if collection_exists(new_alias_name) {
                    return Err(StorageError::already_exists(format!(
                        "Collection `{new_alias_name}` already exists"
                    )));
                }

                if !aliases.rename(old_alias_name, new_alias_name.clone()) {
                    return Err(StorageError::not_found(format!(
                        "Alias {old_alias_name} does not exist"
                    )));
                }
            }
        }
    }

    Ok(())
}
