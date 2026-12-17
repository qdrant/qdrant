// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::sync::Arc;

use collection::collection_state::State;
use collection::config::{CollectionConfigInternal, ShardingMethod};
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::shard::PeerId;
use storage::content_manager::collection_meta_ops::{
    ChangeAliasesOperation, CollectionMetaOperations, CreateAlias, CreateCollection,
    CreateCollectionOperation, CreateShardKey, SetShardReplicaState,
};
use storage::content_manager::consensus_manager::ConsensusStateRef;
use storage::content_manager::consensus_ops::ConsensusOperations;
use storage::content_manager::errors::StorageError;
use storage::content_manager::shard_distribution::ShardDistributionProposal;
use storage::content_manager::toc::TableOfContent;
use storage::dispatcher::Dispatcher;
use storage::rbac::{Access, AccessRequirements, Auth};

/// Processes the existing collections, which were created outside the consensus:
/// - during the migration from single to cluster
/// - during restoring from a backup
pub async fn handle_existing_collections(
    toc_arc: Arc<TableOfContent>,
    consensus_state: ConsensusStateRef,
    dispatcher_arc: Arc<Dispatcher>,
    this_peer_id: PeerId,
    collections: Vec<String>,
) {
    let full_access = Access::full("Migration from single to cluster");
    let full_auth = Auth::new_internal(full_access.clone());
    let multipass = full_auth
        .check_global_access(AccessRequirements::new().manage(), "migration")
        .expect("Full access should have manage rights");

    consensus_state.is_leader_established.await_ready();
    let mut alias_actions = Vec::new();
    for collection_name in collections {
        let Ok(collection_obj) = toc_arc
            .get_collection(&multipass.issue_pass(&collection_name))
            .await
        else {
            break;
        };

        alias_actions.extend(
            toc_arc
                .all_collection_aliases(&collection_name, &multipass)
                .await
                .into_iter()
                .map(|alias_name| {
                    CreateAlias {
                        collection_name: collection_name.clone(),
                        alias_name,
                    }
                    .into()
                }),
        );

        let State {
            config,
            shards,
            resharding: _, // resharding can't exist outside of consensus
            transfers: _,  // transfers can't exist outside of consensus
            shards_key_mapping,
            payload_index_schema: _, // payload index schema doesn't require special handling in this case
        } = collection_obj.state().await;

        let CollectionConfigInternal {
            params,
            hnsw_config,
            optimizer_config,
            wal_config,
            quantization_config,
            strict_mode_config,
            uuid,
            metadata,
            created_at,
            rescoring_strategy,
        } = config;

        // A collection created in standalone mode has no UUID. Assign it before proposing the
        // creation, so peers that replay the proposal get the same identity as this one.
        // Otherwise, a Raft snapshot from a peer recreates the collection, and its data is lost.
        let uuid = uuid.unwrap_or_else(uuid::Uuid::new_v4);
        match collection_obj.assign_missing_uuid(uuid).await {
            Ok(_) => toc_arc.mark_collection_dirty(&collection_name),
            Err(err) => {
                log::error!("Failed to assign UUID to collection {collection_name}: {err}");
                continue;
            }
        }

        let shards_number = params.shard_number.get();
        let sharding_method = params.sharding_method;

        let mut collection_create_operation = CreateCollectionOperation::for_existing_collection(
            collection_name.clone(),
            CreateCollection {
                vectors: params.vectors,
                sparse_vectors: params.sparse_vectors,
                shard_number: Some(shards_number),
                sharding_method,
                replication_factor: Some(params.replication_factor.get()),
                write_consistency_factor: Some(params.write_consistency_factor.get()),
                on_disk_payload: params.on_disk_payload,
                payload: params.payload,
                id_tracker: params.id_tracker,
                rescoring_strategy: Some(rescoring_strategy),
                hnsw_config: Some(hnsw_config.into()),
                wal_config: Some(wal_config.into()),
                optimizers_config: Some(optimizer_config.into()),
                quantization_config,
                strict_mode_config,
                uuid: Some(uuid),
                metadata,
                created_at,
            },
        )
        .expect("Failed to create collection operation");

        let mut consensus_operations = Vec::new();

        match sharding_method.unwrap_or_default() {
            ShardingMethod::Auto => {
                collection_create_operation.set_distribution(ShardDistributionProposal {
                    distribution: shards
                        .iter()
                        .filter_map(|(shard_id, shard_info)| {
                            if shard_info.replicas.contains_key(&this_peer_id) {
                                Some((*shard_id, vec![this_peer_id]))
                            } else {
                                None
                            }
                        })
                        .collect(),
                });
            }
            ShardingMethod::Custom => {
                // We should create additional consensus operations here to set the shard distribution
                collection_create_operation.set_distribution(ShardDistributionProposal::empty());

                for (shard_key, shard_ids) in shards_key_mapping.iter() {
                    let mut placement = Vec::new();

                    for shard_id in shard_ids {
                        let shard_info = shards.get(shard_id).unwrap();
                        let mut replicas: Vec<_> = shard_info.replicas.keys().copied().collect();
                        replicas.sort_unstable();
                        placement.push(replicas);
                    }

                    consensus_operations.push(CollectionMetaOperations::CreateShardKey(
                        CreateShardKey {
                            collection_name: collection_name.clone(),
                            shard_key: shard_key.clone(),
                            placement,
                            initial_state: None, // Initial state can't be set during migration
                        },
                    ))
                }
            }
        }

        // Proposed directly, because the dispatcher replaces the UUID with a random one
        let create_result = consensus_state
            .propose_consensus_op_with_await(
                ConsensusOperations::CollectionMeta(Box::new(
                    CollectionMetaOperations::CreateCollection(collection_create_operation),
                )),
                None,
            )
            .await;

        match create_result {
            Ok(_) => {}
            // The collection already exists on this peer, only other peers create it
            Err(StorageError::AlreadyExists { .. }) => {}
            Err(err) => {
                log::error!("Failed to register collection {collection_name} in consensus: {err}");
            }
        }

        for operation in consensus_operations {
            let _res = dispatcher_arc
                .submit_collection_meta_op(operation, full_auth.clone(), None)
                .await;
        }

        for (shard_id, shard_info) in shards {
            if shard_info.replicas.contains_key(&this_peer_id) {
                let _res = dispatcher_arc
                    .submit_collection_meta_op(
                        CollectionMetaOperations::SetShardReplicaState(SetShardReplicaState {
                            collection_name: collection_name.clone(),
                            shard_id,
                            peer_id: this_peer_id,
                            state: ReplicaState::Active,
                            from_state: None,
                        }),
                        full_auth.clone(),
                        None,
                    )
                    .await;
            }
        }
    }

    if !alias_actions.is_empty()
        && let Err(error) = dispatcher_arc
            .submit_collection_meta_op(
                CollectionMetaOperations::ChangeAliases(ChangeAliasesOperation {
                    actions: alias_actions,
                }),
                full_auth,
                None,
            )
            .await
    {
        log::error!("Failed to migrate collection aliases to consensus: {error}");
    }
}
