//! Proptest generators for cluster state and consensus operations

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;

use collection::collection_state::{self, ShardInfo};
use collection::config::ShardingMethod;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::config_diff::{HnswConfigDiff, QuantizationConfigDiff};
use collection::operations::types::{
    PeerMetadata, SparseVectorParams, SparseVectorsConfig, VectorParamsDiff, VectorsConfigDiff,
};
use collection::shards::CollectionId;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::{ReshardKey, ReshardState, ReshardingStage};
use collection::shards::shard::ShardId;
use collection::shards::transfer::{
    ShardTransfer, ShardTransferKey, ShardTransferMethod, ShardTransferRestart,
};
use proptest::prelude::*;
use segment::data_types::modifier::Modifier;
use segment::data_types::vector_name_config::*;
use segment::json_path::JsonPath;
use segment::types::*;
use tonic::transport::Uri;
use uuid::Uuid;

use super::*;
use crate::content_manager::alias_mapping::AliasMapping;
use crate::content_manager::collection_meta_ops::*;
use crate::content_manager::consensus_ops::ConsensusOperations;
use crate::content_manager::consensus_state_machine::*;
use crate::content_manager::shard_distribution::ShardDistributionProposal;
use crate::quota::QuotaConfig;
use crate::shared_indexing::SharedIndexingConfig;
use crate::types::{PeerAddressById, PeerMetadataById};

const PEER_IDS: &[PeerId] = &[PEER_ID, OTHER_PEER_ID];
const PEER_VERSIONS: &[&str] = &["1.14.0", "1.15.0"];

const COLLECTION_NAMES: &[&str] = &["alpha", "beta", "gamma"];
const MISSING_COLLECTION_NAME: &str = "missing";

const ALIAS_NAMES: &[&str] = &["primary", "secondary"];
const DANGLING_ALIAS_NAME: &str = "dangling";

const SHARD_KEYS: &[&str] = &["north", "south"];

const VECTOR_NAMES: &[&str] = &["", "text", "image"];
const FIELD_NAMES: &[&str] = &["city", "count", "nested.key"];

const METADATA_KEYS: &[&str] = &["region", "tier"];

pub fn arb_state_and_operation() -> impl Strategy<Value = (ClusterState, ConsensusOperations)> {
    arb_cluster_state().prop_flat_map(|state| {
        let collections = state.collections.keys().cloned();
        let aliases = state.aliases.iter().map(|(alias, _)| alias.clone());
        let names = collections.chain(aliases).collect();
        let peers = state.peer_address_by_id.keys().copied().collect();
        let operations = arb_consensus_operation(names, peers);

        (Just(state), operations)
            .prop_filter("valid internal transfer operation", |(state, operation)| {
                is_valid_internal_transfer(state, operation)
            })
    })
}

// Check that transfer operation is valid and should not trigger debug assertions
fn is_valid_internal_transfer(state: &ClusterState, operation: &ConsensusOperations) -> bool {
    let ConsensusOperations::CollectionMeta(operation) = operation else {
        return true;
    };

    let CollectionMetaOperations::TransferShard(collection, operation) = operation.as_ref() else {
        return true;
    };

    let Ok(collection) = state.resolve_collection(collection) else {
        return true;
    };

    let collection = state.collection(&collection).expect("collection resolved");

    match operation {
        ShardTransferOperations::Start(_)
        | ShardTransferOperations::Finish(_)
        | ShardTransferOperations::Abort { .. } => true,

        ShardTransferOperations::Restart(restart) => {
            let transfer = collection
                .transfers
                .iter()
                .find(|transfer| restart.key().check(transfer));

            let Some(transfer) = transfer else {
                return true;
            };

            let is_no_op = transfer.method == Some(restart.method);
            let is_ordinary = transfer.to_shard_id.is_none() && transfer.filter.is_none();

            let is_resharding_transfer =
                transfer.method == Some(ShardTransferMethod::ReshardingStreamRecords);

            let is_resharding_restart =
                restart.method == ShardTransferMethod::ReshardingStreamRecords;

            is_no_op || is_ordinary && !is_resharding_transfer && !is_resharding_restart
        }

        ShardTransferOperations::SnapshotRecovered(key)
        | ShardTransferOperations::RecoveryToPartial(key) => {
            let transfer = collection
                .transfers
                .iter()
                .find(|transfer| key.check(transfer));

            let Some(transfer) = transfer else {
                return true;
            };

            let is_snapshot_or_wal_delta = matches!(
                transfer.method,
                Some(ShardTransferMethod::Snapshot | ShardTransferMethod::WalDelta),
            );

            let is_ordinary = transfer.to_shard_id.is_none() && transfer.filter.is_none();

            is_snapshot_or_wal_delta && is_ordinary
        }
    }
}

pub fn arb_cluster_state() -> impl Strategy<Value = ClusterState> {
    let collections = proptest::collection::hash_map(
        proptest::sample::select(COLLECTION_NAMES).prop_map(CollectionId::from),
        arb_collection_state(),
        0..3,
    );

    collections.prop_flat_map(|collections| {
        let names = collections.keys().cloned().collect();

        let state = (
            Just(collections),
            arb_aliases(names),
            arb_peer_address_by_id(),
            arb_peer_metadata_by_id(),
            arb_cluster_metadata(),
            arb_quota_config(),
            proptest::option::of(
                any::<bool>().prop_map(|enabled| SharedIndexingConfig { enabled }),
            ),
        );

        state.prop_map(|state| {
            let (
                collections,
                aliases,
                peer_address_by_id,
                peer_metadata_by_id,
                cluster_metadata,
                quota_config,
                shared_indexing,
            ) = state;

            ClusterState {
                collections,
                aliases,
                peer_address_by_id,
                peer_metadata_by_id,
                cluster_metadata,
                quota_config,
                shared_indexing,
            }
        })
    })
}

fn arb_collection_state() -> impl Strategy<Value = collection_state::State> {
    let vectors =
        proptest::collection::btree_map(arb_vector_name(), arb_vector_name_config(), 0..3);

    let sharding_method = proptest::option::of(prop_oneof![
        Just(ShardingMethod::Auto),
        Just(ShardingMethod::Custom),
    ]);
    let replicas = proptest::collection::vec((arb_peer_id(), arb_replica_state()), 1..3);
    let shard_key = arb_shard_key();
    let shards = proptest::collection::vec((replicas, shard_key), 0..3);

    let indexes = proptest::collection::hash_map(arb_field_name(), arb_field_schema(), 0..3);

    let resharding = proptest::option::of((
        prop_oneof![
            Just(ReshardingDirection::Up),
            Just(ReshardingDirection::Down),
        ],
        arb_peer_id(),
        any::<proptest::sample::Index>(),
        proptest::sample::select(vec![
            ReshardingStage::MigratingPoints,
            ReshardingStage::ReadHashRingCommitted,
            ReshardingStage::WriteHashRingCommitted,
        ]),
    ));
    let transfers = proptest::collection::hash_set(arb_shard_transfer(), 0..3);

    let state = (
        vectors,
        sharding_method,
        indexes,
        shards,
        resharding,
        transfers,
    );

    state.prop_map(|state| {
        let (vectors, sharding_method, indexes, shards, resharding, transfers) = state;

        let mut state = collection_state(vectors.into_iter().collect());
        state.config.params.sharding_method = sharding_method;
        state.payload_index_schema.schema = indexes;

        let is_custom_sharding = sharding_method.unwrap_or_default() == ShardingMethod::Custom;

        for (shard_id, (replicas, shard_key)) in shards.into_iter().enumerate() {
            let shard_id = shard_id as ShardId;
            let replicas = replicas.into_iter().collect();

            state.shards.insert(shard_id, ShardInfo { replicas });

            if is_custom_sharding {
                state
                    .shards_key_mapping
                    .entry(shard_key)
                    .or_default()
                    .insert(shard_id);
            }
        }

        if !is_custom_sharding && !state.shards.is_empty() {
            state.config.params.shard_number = NonZeroU32::new(state.shards.len() as u32).unwrap();
        }

        state.resharding = resharding.and_then(|(direction, peer_id, target, stage)| {
            let (shard_id, shard_key) = if is_custom_sharding {
                let mut candidates: Vec<_> = state
                    .shards_key_mapping
                    .iter()
                    .flat_map(|(shard_key, shard_ids)| {
                        shard_ids
                            .iter()
                            .map(|&shard_id| (shard_id, shard_key.clone()))
                    })
                    .collect();

                candidates.sort_unstable_by_key(|(shard_id, _)| *shard_id);

                if candidates.is_empty() {
                    return None;
                }

                let (shard_id, shard_key) = target.get(&candidates);
                (*shard_id, Some(shard_key.clone()))
            } else {
                // Auto sharding derives the restored shard count from the target ID, so an
                // in-progress resharding must target the last nonzero shard.
                let shard_id = state.shards.keys().copied().max()?;
                (shard_id > 0).then_some(())?;
                (shard_id, None)
            };

            let resharding = ReshardState {
                uuid: Uuid::nil(),
                peer_id,
                shard_id,
                shard_key,
                direction,
                stage,
            };

            Some(resharding)
        });

        state.transfers = transfers;

        state
    })
}

fn arb_aliases(collections: Vec<CollectionId>) -> impl Strategy<Value = AliasMapping> {
    // `select` samples from a non-empty list, and a state without collections has nothing to alias
    let aliases = if collections.is_empty() {
        Just(Vec::new()).boxed()
    } else {
        let alias = proptest::sample::select(ALIAS_NAMES);
        let collection = proptest::sample::select(collections);

        proptest::collection::vec((alias, collection), 0..2).boxed()
    };

    (aliases, proptest::bool::ANY).prop_map(|(aliases, dangling)| {
        let mut mapping = AliasMapping::default();

        for (alias, collection) in aliases {
            mapping.insert(alias.into(), collection);
        }

        if dangling {
            mapping.insert(DANGLING_ALIAS_NAME.into(), MISSING_COLLECTION_NAME.into());
        }

        mapping
    })
}

fn arb_peer_metadata_by_id() -> impl Strategy<Value = PeerMetadataById> {
    proptest::collection::hash_map(arb_peer_id(), arb_peer_metadata(), 0..3)
}

fn arb_peer_address_by_id() -> impl Strategy<Value = PeerAddressById> {
    proptest::collection::hash_set(arb_peer_id(), 0..3).prop_map(|peer_ids| {
        peer_ids
            .into_iter()
            .map(|peer_id| (peer_id, peer_address(peer_id)))
            .collect()
    })
}

fn arb_peer_id() -> impl Strategy<Value = PeerId> {
    proptest::sample::select(PEER_IDS)
}

fn arb_replica_state() -> impl Strategy<Value = ReplicaState> {
    proptest::sample::select(vec![
        ReplicaState::Active,
        ReplicaState::Dead,
        ReplicaState::Partial,
        ReplicaState::Initializing,
        ReplicaState::Listener,
        ReplicaState::PartialSnapshot,
        ReplicaState::Recovery,
        ReplicaState::Resharding,
        ReplicaState::ReshardingScaleDown,
        ReplicaState::ActiveRead,
        ReplicaState::ManualRecovery,
    ])
}

fn arb_peer_metadata() -> impl Strategy<Value = PeerMetadata> {
    proptest::sample::select(PEER_VERSIONS)
        .prop_map(|version| PeerMetadata::new(version.parse().expect("valid version")))
}

fn peer_address(peer_id: PeerId) -> Uri {
    format!("http://peer-{peer_id}")
        .parse()
        .expect("valid peer URI")
}

fn arb_shard_key() -> impl Strategy<Value = ShardKey> {
    prop_oneof![
        proptest::sample::select(SHARD_KEYS).prop_map(ShardKey::from),
        (1_u64..=2).prop_map(ShardKey::from),
    ]
}

/// Cluster metadata never holds a null value: that is how a key is removed
fn arb_cluster_metadata() -> impl Strategy<Value = HashMap<String, serde_json::Value>> {
    proptest::collection::hash_map(arb_metadata_key(), arb_metadata_value(), 0..2)
}

fn arb_metadata_key() -> impl Strategy<Value = String> {
    proptest::sample::select(METADATA_KEYS).prop_map(String::from)
}

fn arb_metadata_value() -> impl Strategy<Value = serde_json::Value> {
    prop_oneof![
        Just(serde_json::json!("text")),
        Just(serde_json::json!(42)),
        Just(serde_json::json!(true)),
    ]
}

/// Quota config varying two of its fields: no covered operation reads any of them
fn arb_quota_config() -> impl Strategy<Value = QuotaConfig> {
    let enabled = proptest::bool::ANY;
    let max_resident_memory_percent = proptest::option::of(Just(90));

    (enabled, max_resident_memory_percent).prop_map(|(enabled, max_resident_memory_percent)| {
        QuotaConfig {
            enabled,
            max_resident_memory_percent,
            max_disk_usage_percent: None,
            release_margin_percent: None,
        }
    })
}

pub fn arb_consensus_operation(
    collection_names: Vec<String>,
    peer_ids: Vec<PeerId>,
) -> impl Strategy<Value = ConsensusOperations> {
    let collection_meta = arb_collection_meta_operation(collection_names, peer_ids)
        .prop_map(|operation| ConsensusOperations::CollectionMeta(Box::new(operation)));

    // Weighted by how many operations each arm covers, so one operation is as likely as another
    prop_oneof![
        14 => collection_meta,
        1 => arb_add_peer(),
        1 => arb_peer_id().prop_map(ConsensusOperations::RemovePeer),
        1 => arb_update_peer_metadata(),
        1 => arb_update_cluster_metadata(),
        1 => arb_quota_config().prop_map(ConsensusOperations::SetQuotaConfig),
        1 => any::<bool>()
            .prop_map(|enabled| ConsensusOperations::SetSharedIndexing(SharedIndexingConfig {
                enabled
            })),
    ]
}

fn arb_add_peer() -> impl Strategy<Value = ConsensusOperations> {
    arb_peer_id().prop_map(|peer_id| ConsensusOperations::AddPeer {
        peer_id,
        uri: peer_address(peer_id).to_string(),
    })
}

fn arb_collection_meta_operation(
    mut collection_names: Vec<String>,
    peer_ids: Vec<PeerId>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    collection_names.push(MISSING_COLLECTION_NAME.into());

    prop_oneof![
        Just(CollectionMetaOperations::Nop { token: 0 }),
        arb_create_collection(collection_names.clone()),
        arb_update_collection(collection_names.clone()),
        arb_delete_collection(collection_names.clone()),
        arb_change_aliases(collection_names.clone()),
        arb_resharding(collection_names.clone()),
        arb_transfer(collection_names.clone()),
        arb_set_shard_replica_state(collection_names.clone()),
        arb_create_shard_key(collection_names.clone(), peer_ids),
        arb_drop_shard_key(collection_names.clone()),
        arb_create_named_vector(collection_names.clone()),
        arb_delete_named_vector(collection_names.clone()),
        arb_create_payload_index(collection_names.clone()),
        arb_drop_payload_index(collection_names.clone()),
    ]
}

fn arb_set_shard_replica_state(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    (
        arb_collection_name(collections),
        0..3_u32,
        arb_peer_id(),
        arb_replica_state(),
        proptest::option::of(arb_replica_state()),
    )
        .prop_map(|(collection_name, shard_id, peer_id, state, from_state)| {
            CollectionMetaOperations::SetShardReplicaState(SetShardReplicaState {
                collection_name,
                shard_id,
                peer_id,
                state,
                from_state,
            })
        })
}

fn arb_transfer(collections: Vec<String>) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection = arb_collection_name(collections);
    let operation = prop_oneof![
        arb_shard_transfer().prop_map(ShardTransferOperations::Start),
        arb_shard_transfer_restart().prop_map(ShardTransferOperations::Restart),
        arb_shard_transfer().prop_map(ShardTransferOperations::Finish),
        arb_shard_transfer_key().prop_map(ShardTransferOperations::SnapshotRecovered),
        arb_shard_transfer_key().prop_map(ShardTransferOperations::RecoveryToPartial),
        arb_shard_transfer_key().prop_map(|transfer| ShardTransferOperations::Abort {
            transfer,
            reason: "generated".into(),
        }),
    ];

    (collection, operation).prop_map(|(collection, operation)| {
        CollectionMetaOperations::TransferShard(collection, operation)
    })
}

fn arb_shard_transfer() -> impl Strategy<Value = ShardTransfer> {
    (
        arb_shard_transfer_key(),
        proptest::bool::ANY,
        proptest::option::of(arb_transfer_method()),
    )
        .prop_map(|(key, sync, method)| ShardTransfer {
            shard_id: key.shard_id,
            to_shard_id: key.to_shard_id,
            from: key.from,
            to: key.to,
            sync,
            method,
            filter: None,
        })
}

fn arb_shard_transfer_restart() -> impl Strategy<Value = ShardTransferRestart> {
    (arb_shard_transfer_key(), arb_transfer_method()).prop_map(|(key, method)| {
        ShardTransferRestart {
            shard_id: key.shard_id,
            to_shard_id: key.to_shard_id,
            from: key.from,
            to: key.to,
            method,
        }
    })
}

fn arb_shard_transfer_key() -> impl Strategy<Value = ShardTransferKey> {
    (
        0..3_u32,
        proptest::option::of(0..3_u32),
        arb_peer_id(),
        arb_peer_id(),
    )
        .prop_filter(
            "valid shard transfer peer pair",
            |(shard_id, to_shard_id, from, to)| {
                common::validation::validate_shard_different_peers(
                    *from,
                    *to,
                    *shard_id,
                    *to_shard_id,
                )
                .is_ok()
            },
        )
        .prop_map(|(shard_id, to_shard_id, from, to)| ShardTransferKey {
            shard_id,
            to_shard_id,
            from,
            to,
        })
}

fn arb_transfer_method() -> impl Strategy<Value = ShardTransferMethod> {
    proptest::sample::select(vec![
        ShardTransferMethod::StreamRecords,
        ShardTransferMethod::Snapshot,
        ShardTransferMethod::WalDelta,
        ShardTransferMethod::ReshardingStreamRecords,
    ])
}

fn arb_resharding(collections: Vec<String>) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection = arb_collection_name(collections);

    let direction = prop_oneof![
        Just(ReshardingDirection::Up),
        Just(ReshardingDirection::Down),
    ];
    let peer_id = arb_peer_id();
    let shard_id = 0..3_u32;
    let shard_key = proptest::option::of(arb_shard_key());

    let key = (direction, peer_id, shard_id, shard_key)
        .prop_map(|(direction, peer_id, shard_id, shard_key)| ReshardKey {
            uuid: Uuid::nil(),
            direction,
            peer_id,
            shard_id,
            shard_key,
        })
        .boxed();

    let operation = prop_oneof![
        key.clone().prop_map(ReshardingOperation::Start),
        key.clone().prop_map(ReshardingOperation::CommitRead),
        key.clone().prop_map(ReshardingOperation::CommitWrite),
        key.clone().prop_map(ReshardingOperation::Finish),
        key.prop_map(ReshardingOperation::Abort),
    ];

    (collection, operation).prop_map(|(collection, operation)| {
        CollectionMetaOperations::Resharding(collection, operation)
    })
}

fn arb_drop_shard_key(collections: Vec<String>) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection_name = arb_collection_name(collections);
    let shard_key = arb_shard_key();

    (collection_name, shard_key).prop_map(|(collection_name, shard_key)| {
        CollectionMetaOperations::DropShardKey(DropShardKey {
            collection_name,
            shard_key,
        })
    })
}

fn arb_create_shard_key(
    collections: Vec<String>,
    mut peer_ids: Vec<PeerId>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    // An empty peer map cannot produce a valid placement. Keep generating placement so those
    // states exercise unknown-peer rejection as well as the empty-placement check.
    if peer_ids.is_empty() {
        peer_ids.extend(PEER_IDS);
    }

    let collection_name = arb_collection_name(collections);
    let shard_key = arb_shard_key();
    let placement = proptest::collection::vec(
        proptest::collection::vec(proptest::sample::select(peer_ids), 1..3),
        0..3,
    );
    let initial_state = proptest::option::of(proptest::sample::select(vec![
        ReplicaState::Active,
        ReplicaState::Initializing,
        ReplicaState::Partial,
    ]));

    (collection_name, shard_key, placement, initial_state).prop_map(
        |(collection_name, shard_key, placement, initial_state)| {
            CollectionMetaOperations::CreateShardKey(CreateShardKey {
                collection_name,
                shard_key,
                placement,
                initial_state,
            })
        },
    )
}

fn arb_update_peer_metadata() -> impl Strategy<Value = ConsensusOperations> {
    (arb_peer_id(), arb_peer_metadata()).prop_map(|(peer_id, metadata)| {
        ConsensusOperations::UpdatePeerMetadata { peer_id, metadata }
    })
}

fn arb_update_cluster_metadata() -> impl Strategy<Value = ConsensusOperations> {
    let value = prop_oneof![arb_metadata_value(), Just(serde_json::Value::Null)];

    (arb_metadata_key(), value)
        .prop_map(|(key, value)| ConsensusOperations::UpdateClusterMetadata { key, value })
}

fn arb_collection_name(names: Vec<String>) -> impl Strategy<Value = String> {
    proptest::sample::select(names)
}

/// Only the sharding method and the distribution vary: everything else the operation carries goes
/// into the config unchanged, or picks up a node-local default that no generated state sets.
fn arb_create_collection(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    let sharding_method = proptest::option::of(prop_oneof![
        Just(ShardingMethod::Auto),
        Just(ShardingMethod::Custom),
    ]);

    (
        arb_collection_name(collections),
        sharding_method,
        arb_shard_distribution(),
    )
        .prop_map(|(collection_name, sharding_method, distribution)| {
            let mut create_collection = create_collection_request();
            create_collection.sharding_method = sharding_method;

            let mut operation = CreateCollectionOperation::new(collection_name, create_collection)
                .expect("valid operation");

            if let Some(distribution) = distribution {
                operation.set_distribution(distribution);
            }

            CollectionMetaOperations::CreateCollection(operation)
        })
}

/// The proposer picks the distribution, and only a single node proposes without one.
/// An empty one leaves auto sharding with no shards, which is rejected.
fn arb_shard_distribution() -> impl Strategy<Value = Option<ShardDistributionProposal>> {
    let placement = proptest::collection::vec(proptest::collection::vec(arb_peer_id(), 1..3), 0..3);

    let distribution = placement.prop_map(|placement| ShardDistributionProposal {
        distribution: placement
            .into_iter()
            .enumerate()
            .map(|(idx, peers)| (idx as ShardId, peers))
            .collect(),
    });

    proptest::option::of(distribution)
}

/// The optimizers and params diffs are always absent. Both merge into the config exactly the way
/// the strict-mode diff does, and that one is generated.
fn arb_update_collection(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    let diffs = (
        proptest::option::of(arb_vectors_diff()),
        proptest::option::of(arb_hnsw_diff()),
        proptest::option::of(arb_quantization_diff()),
        proptest::option::of(arb_sparse_vectors_diff()),
        proptest::option::of(arb_strict_mode_diff()),
        proptest::option::of(arb_metadata_diff()),
    );

    let config_update =
        (arb_collection_name(collections.clone()), diffs).prop_map(|(collection_name, diffs)| {
            let (
                vectors,
                hnsw_config,
                quantization_config,
                sparse_vectors,
                strict_mode_config,
                metadata,
            ) = diffs;

            let update_collection = UpdateCollection {
                vectors,
                optimizers_config: None,
                params: None,
                hnsw_config,
                quantization_config,
                sparse_vectors,
                strict_mode_config,
                metadata,
                rescoring_strategy: None,
            };
            let operation = UpdateCollectionOperation::new(collection_name, update_collection)
                .expect("valid operation");

            CollectionMetaOperations::UpdateCollection(operation)
        });

    // Consensus constructs replica updates without config diffs. Combined updates retain a known
    // legacy replay divergence when removal lands before a trailing diff.
    let replica_update = (arb_collection_name(collections), 0..3_u32, arb_peer_id()).prop_map(
        |(collection_name, shard_id, peer_id)| {
            let mut operation = UpdateCollectionOperation::new_empty(collection_name);
            operation.set_shard_replica_changes(vec![
                collection::shards::replica_set::Change::Remove(shard_id, peer_id),
            ]);

            CollectionMetaOperations::UpdateCollection(operation)
        },
    );

    prop_oneof![config_update, replica_update]
}

/// Name may be missing from the collection, or name a sparse vector, both of which are rejected
fn arb_vectors_diff() -> impl Strategy<Value = VectorsConfigDiff> {
    (arb_vector_name(), arb_hnsw_diff()).prop_map(|(vector_name, hnsw_config)| {
        let params = VectorParamsDiff {
            hnsw_config: Some(hnsw_config),
            quantization_config: None,
            #[expect(deprecated)]
            on_disk: None,
            memory: None,
        };

        VectorsConfigDiff(BTreeMap::from([(vector_name, params)]))
    })
}

/// Name may be missing from the collection, or name a dense vector, both of which are rejected
fn arb_sparse_vectors_diff() -> impl Strategy<Value = SparseVectorsConfig> {
    arb_vector_name().prop_map(|vector_name| {
        let params = SparseVectorParams {
            index: None,
            modifier: Some(Modifier::Idf),
        };

        SparseVectorsConfig(BTreeMap::from([(vector_name, params)]))
    })
}

fn arb_hnsw_diff() -> impl Strategy<Value = HnswConfigDiff> {
    proptest::sample::select(vec![8_usize, 16]).prop_map(|m| HnswConfigDiff {
        m: Some(m),
        ..Default::default()
    })
}

/// Disabled clears the config, any other variant replaces it
fn arb_quantization_diff() -> impl Strategy<Value = QuantizationConfigDiff> {
    let scalar = ScalarQuantization {
        scalar: ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: None,
            #[expect(deprecated)]
            always_ram: None,
            memory: None,
        },
    };

    prop_oneof![
        Just(QuantizationConfigDiff::new_disabled()),
        Just(QuantizationConfigDiff::Scalar(scalar)),
    ]
}

fn arb_strict_mode_diff() -> impl Strategy<Value = StrictModeConfig> {
    proptest::bool::ANY.prop_map(|enabled| StrictModeConfig {
        enabled: Some(enabled),
        ..Default::default()
    })
}

/// A null value removes the key it names
fn arb_metadata_diff() -> impl Strategy<Value = Payload> {
    let value = prop_oneof![arb_metadata_value(), Just(serde_json::Value::Null)];

    (arb_metadata_key(), value)
        .prop_map(|(key, value)| Payload(serde_json::Map::from_iter([(key, value)])))
}

fn arb_delete_collection(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    arb_collection_name(collections).prop_map(|collection_name| {
        CollectionMetaOperations::DeleteCollection(DeleteCollectionOperation(collection_name))
    })
}

fn arb_change_aliases(collections: Vec<String>) -> impl Strategy<Value = CollectionMetaOperations> {
    let actions = proptest::collection::vec(arb_alias_operation(collections), 1..=4);

    actions.prop_map(|actions| {
        CollectionMetaOperations::ChangeAliases(ChangeAliasesOperation { actions })
    })
}

fn arb_alias_operation(collections: Vec<String>) -> impl Strategy<Value = AliasOperations> {
    let create = (arb_alias_name(), arb_collection_name(collections)).prop_map(
        |(alias_name, collection_name)| {
            CreateAlias {
                collection_name,
                alias_name,
            }
            .into()
        },
    );

    let delete = arb_alias_name().prop_map(|alias_name| DeleteAlias { alias_name }.into());

    let rename =
        (arb_alias_name(), arb_alias_name()).prop_map(|(old_alias_name, new_alias_name)| {
            RenameAlias {
                old_alias_name,
                new_alias_name,
            }
            .into()
        });

    prop_oneof![create, delete, rename]
}

fn arb_alias_name() -> impl Strategy<Value = String> {
    let names: Vec<_> = ALIAS_NAMES
        .iter()
        .chain([&DANGLING_ALIAS_NAME])
        .copied()
        .collect();

    proptest::sample::select(names).prop_map(String::from)
}

fn arb_create_named_vector(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection_name = arb_collection_name(collections);
    let vector_name = arb_vector_name();
    let config = arb_vector_name_config();

    (collection_name, vector_name, config).prop_map(|(collection_name, vector_name, config)| {
        CollectionMetaOperations::CreateNamedVector(CreateNamedVector {
            collection_name,
            vector_name,
            config,
        })
    })
}

fn arb_delete_named_vector(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection_name = arb_collection_name(collections);
    let vector_name = arb_vector_name();

    (collection_name, vector_name).prop_map(|(collection_name, vector_name)| {
        CollectionMetaOperations::DeleteNamedVector(DeleteNamedVector {
            collection_name,
            vector_name,
        })
    })
}

fn arb_create_payload_index(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection_name = arb_collection_name(collections);
    let field_name = arb_field_name();
    let field_schema = arb_field_schema();

    (collection_name, field_name, field_schema).prop_map(
        |(collection_name, field_name, field_schema)| {
            CollectionMetaOperations::CreatePayloadIndex(CreatePayloadIndex {
                collection_name,
                field_name,
                field_schema,
            })
        },
    )
}

fn arb_drop_payload_index(
    collections: Vec<String>,
) -> impl Strategy<Value = CollectionMetaOperations> {
    let collection_name = arb_collection_name(collections);
    let field_name = arb_field_name();

    (collection_name, field_name).prop_map(|(collection_name, field_name)| {
        CollectionMetaOperations::DropPayloadIndex(DropPayloadIndex {
            collection_name,
            field_name,
        })
    })
}

fn arb_vector_name() -> impl Strategy<Value = VectorNameBuf> {
    proptest::sample::select(VECTOR_NAMES).prop_map(VectorNameBuf::from)
}

fn arb_vector_name_config() -> impl Strategy<Value = VectorNameConfig> {
    prop_oneof![
        arb_dense_config().prop_map(VectorNameConfig::dense),
        arb_sparse_config().prop_map(VectorNameConfig::sparse),
    ]
}

fn arb_dense_config() -> impl Strategy<Value = DenseVectorConfig> {
    let size = proptest::sample::select(vec![4_usize, 8]);
    let distance = proptest::sample::select(vec![Distance::Cosine, Distance::Dot]);

    (size, distance).prop_map(|(size, distance)| DenseVectorConfig {
        size,
        distance,
        multivector_config: None,
        datatype: None,
    })
}

fn arb_sparse_config() -> impl Strategy<Value = SparseVectorConfig> {
    let modifier = proptest::option::of(Just(Modifier::Idf));

    modifier.prop_map(|modifier| SparseVectorConfig {
        modifier,
        datatype: None,
    })
}

fn arb_field_name() -> impl Strategy<Value = JsonPath> {
    proptest::sample::select(FIELD_NAMES).prop_map(|name| name.parse().expect("valid field name"))
}

fn arb_field_schema() -> impl Strategy<Value = PayloadFieldSchema> {
    const SCHEMA_TYPES: &[PayloadSchemaType] = &[
        PayloadSchemaType::Keyword,
        PayloadSchemaType::Integer,
        PayloadSchemaType::Float,
    ];

    proptest::sample::select(SCHEMA_TYPES).prop_map(PayloadFieldSchema::FieldType)
}
