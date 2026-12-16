use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use collection::collection_state;
use collection::config::{CollectionConfigInternal, RescoringStrategy};
use collection::operations::config_diff::{
    CollectionParamsDiff, DiffConfig as _, HnswConfigDiff, OptimizersConfigDiff,
    QuantizationConfigDiff,
};
use collection::operations::types::{PeerMetadata, SparseVectorsConfig, VectorsConfigDiff};
use collection::shards::CollectionId;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::{ReshardKey, ReshardState, ReshardingStage};
use collection::shards::shard::{PeerId, ShardId};
use collection::shards::transfer::{ShardTransfer, ShardTransferKey, ShardTransferMethod};
use segment::types::{
    Payload, PayloadFieldSchema, PayloadKeyType, QuantizationConfig, ShardKey, StrictModeConfig,
    VectorNameBuf,
};
use shard::operations::vector_name_ops::VectorNameConfig;
use tonic::transport::Uri;

use crate::content_manager::collection_meta_ops::UpdateCollection;
#[cfg(feature = "staging")]
use crate::content_manager::collection_meta_ops::{TestSlowDown, TestTransientError};
use crate::content_manager::errors::StorageResult;
use crate::quota::QuotaConfig;
use crate::shared_indexing::SharedIndexingConfig;

mod display;

/// A single change a consensus operation makes
#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    AddPeer {
        peer_id: PeerId,
        uri: Uri,
    },

    /// Remove peer address and metadata after every collection has dropped its replicas
    RemovePeer {
        peer_id: PeerId,
    },

    CreateCollection {
        collection: CollectionId,
        state: Box<collection_state::State>,
    },

    DropCollection {
        collection: CollectionId,
    },

    UpdateCollectionConfig {
        collection: CollectionId,
        diff: Box<CollectionConfigDiff>,
    },

    AddNamedVector {
        collection: CollectionId,
        vector_name: VectorNameBuf,
        config: Box<VectorNameConfig>,
    },

    DropNamedVector {
        collection: CollectionId,
        vector_name: VectorNameBuf,
    },

    SetPayloadIndex {
        collection: CollectionId,
        field_name: PayloadKeyType,
        field_schema: PayloadFieldSchema,
    },

    DropPayloadIndex {
        collection: CollectionId,
        field_name: PayloadKeyType,
    },

    /// Build shard replica sets before registering them with one mapping write
    CreateAndRegisterShards {
        collection: CollectionId,
        shard_key: Option<ShardKey>,
        shards: Vec<(ShardId, Vec<PeerId>, ReplicaState)>,
    },

    /// Stop cleanup tasks before their shard directories disappear
    InvalidateCleanLocalShards {
        collection: CollectionId,
        shard_ids: Vec<ShardId>,
    },

    /// Persist the replay gate before dropping shard directories
    RemoveShardKey {
        collection: CollectionId,
        shard_key: ShardKey,
    },

    DropShard {
        collection: CollectionId,
        shard_id: ShardId,
    },

    SetShardNumber {
        collection: CollectionId,
        shard_number: NonZeroU32,
    },

    RemoveShardFromKeyMapping {
        collection: CollectionId,
        shard_id: ShardId,
        shard_key: ShardKey,
    },

    SetReplicaState {
        collection: CollectionId,
        shard_id: ShardId,
        peer_id: PeerId,
        state: ReplicaState,
    },

    RemoveReplica {
        collection: CollectionId,
        shard_id: ShardId,
        peer_id: PeerId,
    },

    /// Build or reset the receiver's local shard before changing its replica state
    InitLocalShard {
        collection: CollectionId,
        shard_id: ShardId,
        mode: LocalShardInitMode,
    },

    RegisterTransfer {
        collection: CollectionId,
        transfer: ShardTransfer,
    },

    SetTransferMethod {
        collection: CollectionId,
        key: ShardTransferKey,
        method: ShardTransferMethod,
    },

    /// Delete points copied from the scale-down target into the remaining shards
    DeleteMigratedPoints {
        collection: CollectionId,
        key: ReshardKey,
    },

    /// Clean the transfer target again after an aborted scale-down, before promoting it
    ScaleDownCleanupAfterTransfer {
        collection: CollectionId,
        transfer: ShardTransfer,
    },

    /// Restore the hash ring that preceded `key`
    RevertHashRing {
        collection: CollectionId,
        key: ReshardKey,
    },

    SetReshardingState {
        collection: CollectionId,
        state: Option<ReshardState>,
    },

    SetReshardingStage {
        collection: CollectionId,
        stage: ReshardingStage,
    },

    /// Stop the node-local transfer task if this peer is its sender
    StopTransferDriver {
        collection: CollectionId,
        key: ShardTransferKey,
    },

    /// Restore a sender's proxied shard after an aborted transfer
    RevertProxyShard {
        collection: CollectionId,
        shard_id: ShardId,
    },

    /// Remove the sender's update proxy after a successful transfer
    UnproxifyShard {
        collection: CollectionId,
        shard_id: ShardId,
    },

    /// Start the node-local transfer task if this peer is its sender
    SpawnTransferDriver {
        collection: CollectionId,
        transfer: ShardTransfer,
    },

    UnregisterTransfer {
        collection: CollectionId,
        key: ShardTransferKey,
        outcome: TransferOutcome,
    },

    UpdateAliases {
        set: BTreeMap<String, CollectionId>,
        remove: BTreeSet<String>,
    },

    SetPeerMetadata {
        peer_id: PeerId,
        metadata: PeerMetadata,
    },

    SetClusterMetadataKey {
        key: String,
        value: serde_json::Value,
    },

    SetQuotaConfig {
        config: QuotaConfig,
    },

    SetSharedIndexing {
        config: SharedIndexingConfig,
    },

    /// Introduce the requested delay on the selected peers
    #[cfg(feature = "staging")]
    TestSlowDown(TestSlowDown),

    /// Draw a transient failure on the selected peers each time the action is applied
    #[cfg(feature = "staging")]
    TestTransientError(TestTransientError),

    /// Pause the sender before persisting the transfer so restart replays its start entry
    #[cfg(feature = "staging")]
    TestPauseShardTransferStart,

    /// Hold abort after clearing resharding state, before the remaining transfer or replica writes
    #[cfg(feature = "staging")]
    TestPauseReshardingAbort,

    /// Crash after clearing scale-down resharding state to test replay of the remaining actions
    #[cfg(feature = "staging")]
    TestCrashAfterScaleDownStateClear,
}

impl Action {
    /// Collection this action changes, if it is scoped to one
    pub fn collection(&self) -> Option<&CollectionId> {
        match self {
            Action::CreateCollection { collection, .. }
            | Action::UpdateCollectionConfig { collection, .. }
            | Action::DropCollection { collection }
            | Action::CreateAndRegisterShards { collection, .. }
            | Action::InvalidateCleanLocalShards { collection, .. }
            | Action::RemoveShardKey { collection, .. }
            | Action::DropShard { collection, .. }
            | Action::SetShardNumber { collection, .. }
            | Action::RemoveShardFromKeyMapping { collection, .. }
            | Action::SetReplicaState { collection, .. }
            | Action::RemoveReplica { collection, .. }
            | Action::InitLocalShard { collection, .. }
            | Action::RegisterTransfer { collection, .. }
            | Action::SetTransferMethod { collection, .. }
            | Action::DeleteMigratedPoints { collection, .. }
            | Action::ScaleDownCleanupAfterTransfer { collection, .. }
            | Action::RevertHashRing { collection, .. }
            | Action::SetReshardingState { collection, .. }
            | Action::SetReshardingStage { collection, .. }
            | Action::StopTransferDriver { collection, .. }
            | Action::RevertProxyShard { collection, .. }
            | Action::UnproxifyShard { collection, .. }
            | Action::SpawnTransferDriver { collection, .. }
            | Action::UnregisterTransfer { collection, .. }
            | Action::AddNamedVector { collection, .. }
            | Action::DropNamedVector { collection, .. }
            | Action::SetPayloadIndex { collection, .. }
            | Action::DropPayloadIndex { collection, .. } => Some(collection),

            Action::AddPeer { .. }
            | Action::RemovePeer { .. }
            | Action::UpdateAliases { .. }
            | Action::SetPeerMetadata { .. }
            | Action::SetClusterMetadataKey { .. }
            | Action::SetQuotaConfig { .. }
            | Action::SetSharedIndexing { .. } => None,

            // Staging actions only pause or interrupt application on this peer.
            #[cfg(feature = "staging")]
            Action::TestSlowDown(_)
            | Action::TestTransientError(_)
            | Action::TestPauseShardTransferStart
            | Action::TestPauseReshardingAbort
            | Action::TestCrashAfterScaleDownStateClear => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferOutcome {
    Finish,
    Abort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalShardInitMode {
    EnsureExists,
    ResetToEmpty,
}

/// One of the config updates `UpdateCollection` makes, each a separate save today
#[derive(Clone, Debug, PartialEq)]
pub enum CollectionConfigDiff {
    Optimizers(OptimizersConfigDiff),
    Params(CollectionParamsDiff),
    Hnsw(HnswConfigDiff),
    Vectors(VectorsConfigDiff),
    Quantization(QuantizationConfigDiff),
    SparseVectors(SparseVectorsConfig),
    StrictMode(StrictModeConfig),
    Metadata(Payload),
    RescoringStrategy(RescoringStrategy),
}

impl CollectionConfigDiff {
    /// Update `config` the way the matching `Collection::update_*` method does.
    ///
    /// Planning validates against a copy of the config, so the interpreter runs the same code on
    /// the state itself.
    pub fn apply(&self, config: &mut CollectionConfigInternal) -> StorageResult<()> {
        match self {
            CollectionConfigDiff::Optimizers(diff) => {
                config.optimizer_config = config.optimizer_config.update(diff);
            }

            CollectionConfigDiff::Params(diff) => {
                config.params = config.params.update(diff);
            }

            CollectionConfigDiff::Hnsw(diff) => {
                config.hnsw_config = config.hnsw_config.update(diff);
            }

            CollectionConfigDiff::Vectors(diff) => {
                diff.check_vector_names(&config.params)?;
                config.params.update_vectors_from_diff(diff)?;
            }

            CollectionConfigDiff::Quantization(diff) => {
                config.quantization_config = match diff.clone() {
                    QuantizationConfigDiff::Scalar(scalar) => {
                        Some(QuantizationConfig::Scalar(scalar))
                    }
                    QuantizationConfigDiff::Product(product) => {
                        Some(QuantizationConfig::Product(product))
                    }
                    QuantizationConfigDiff::Binary(binary) => {
                        Some(QuantizationConfig::Binary(binary))
                    }
                    QuantizationConfigDiff::Turbo(turbo) => Some(QuantizationConfig::Turbo(turbo)),
                    QuantizationConfigDiff::Disabled(_) => None,
                };
            }

            CollectionConfigDiff::SparseVectors(diff) => {
                diff.check_vector_names(&config.params)?;
                config.params.update_sparse_vectors_from_other(diff)?;
            }

            CollectionConfigDiff::StrictMode(diff) => {
                config.strict_mode_config = Some(match &config.strict_mode_config {
                    Some(current) => current.update(diff),
                    None => diff.clone(),
                });
            }

            // Metadata update is merged into existing metadata, and a `null` value removes its key.
            //
            // If collection has no metadata yet, saving the update as is would store `null` values:
            // `{"a": 1, "b": null}` would be saved with `"b": null`.
            // Merging into empty metadata removes `null` values on the first update too.
            CollectionConfigDiff::Metadata(metadata) => {
                config.metadata.get_or_insert_default().merge(metadata);
            }

            CollectionConfigDiff::RescoringStrategy(strategy) => {
                config.rescoring_strategy = *strategy;
            }
        }

        Ok(())
    }
}

/// Diffs `update` carries, in the order `TableOfContent::update_collection` applies them, each
/// applied to `config`.
///
/// Only `Vectors` and `SparseVectors` can be rejected, both for naming a vector the collection
/// does not have. `config` holds a partial result when that happens, so the caller has to work
/// on a copy.
pub fn apply_collection_config_diffs(
    config: &mut CollectionConfigInternal,
    update: &UpdateCollection,
) -> StorageResult<Vec<CollectionConfigDiff>> {
    let UpdateCollection {
        vectors,
        optimizers_config,
        params,
        hnsw_config,
        quantization_config,
        sparse_vectors,
        strict_mode_config,
        metadata,
        rescoring_strategy,
    } = update;

    let diffs = [
        optimizers_config
            .clone()
            .map(CollectionConfigDiff::Optimizers),
        params.clone().map(CollectionConfigDiff::Params),
        (*hnsw_config).map(CollectionConfigDiff::Hnsw),
        vectors.clone().map(CollectionConfigDiff::Vectors),
        quantization_config
            .clone()
            .map(CollectionConfigDiff::Quantization),
        sparse_vectors
            .clone()
            .map(CollectionConfigDiff::SparseVectors),
        strict_mode_config
            .clone()
            .map(CollectionConfigDiff::StrictMode),
        metadata.clone().map(CollectionConfigDiff::Metadata),
        rescoring_strategy.map(CollectionConfigDiff::RescoringStrategy),
    ];

    let mut applied = Vec::new();

    for diff in diffs.into_iter().flatten() {
        diff.apply(config)?;
        applied.push(diff);
    }

    Ok(applied)
}
