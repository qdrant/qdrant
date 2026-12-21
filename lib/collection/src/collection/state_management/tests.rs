use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;

use ahash::AHashMap;
use common::ambient;
use common::budget::ResourceBudget;
use segment::types::Distance;
use tempfile::TempDir;

use crate::collection::{Collection, RequestShardTransfer};
use crate::config::CollectionConfigInternal;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::VectorsConfig;
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::replica_set::{
    AbortShardTransferCallback, ChangePeerFromState, ShardReplicaSet,
};
use crate::shards::shard::{PeerId, ShardId};
use crate::tests::fixtures::create_collection_config;

const PEER_ID: PeerId = 1;
const SHARD_ID: ShardId = 0;

async fn collection_fixture(path: &Path, mut config: CollectionConfigInternal) -> Collection {
    // Only schema operations should change the segments in these tests.
    config.optimizer_config.max_optimization_threads = Some(0);
    config.optimizer_config.flush_interval_sec = 30;

    let collection = Collection::new(
        "snapshot-vector-schema".to_owned(),
        PEER_ID,
        path,
        &path.join("snapshots"),
        &config,
        Arc::new(SharedStorageConfig::default()),
        CollectionShardDistribution {
            shards: AHashMap::from_iter([(SHARD_ID, HashSet::from([PEER_ID]))]),
        },
        None,
        ChannelService::default(),
        ChangePeerFromState::new(|_, _, _| {}),
        RequestShardTransfer::new(|_| {}),
        AbortShardTransferCallback::new(|_, _| {}),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await
    .unwrap();
    collection
        .set_shard_replica_state(SHARD_ID, PEER_ID, ReplicaState::Active, None)
        .await
        .unwrap();
    collection
}

async fn local_replica(collection: &Collection) -> Arc<ShardReplicaSet> {
    let holder = collection.shards_holder().read_owned().await;
    Arc::clone(holder.get_shard(SHARD_ID).unwrap())
}

#[tokio::test]
async fn snapshot_vector_schema_keeps_the_only_vector_config_during_reconciliation() {
    let _scope = ambient::async_test_guard();
    let dir = TempDir::new().unwrap();
    let mut initial = create_collection_config();
    initial.params.vectors = VectorsConfig::Multi(BTreeMap::from([(
        "v1".to_owned(),
        VectorParamsBuilder::new(4, Distance::Dot).build(),
    )]));
    let collection = collection_fixture(dir.path(), initial).await;
    let mut target = collection.config().await;
    let old_params = target.params.clone();
    target.params.vectors = VectorsConfig::Multi(BTreeMap::from([(
        "v1".to_owned(),
        VectorParamsBuilder::new(8, Distance::Cosine).build(),
    )]));
    collection.apply_config(target.clone()).await.unwrap();

    // Hold the local shard lock so that the first delete operation cannot finish.
    // Poll through the synchronous part of reconciliation before reading the config.
    let replica = local_replica(&collection).await;
    let local_guard = replica.lock_local_for_test().await;
    let mut reconcile = pin!(tokio::task::unconstrained(
        collection.apply_vector_name_schema(old_params, &target),
    ));
    assert!(futures::poll!(reconcile.as_mut()).is_pending());
    let config_during_reconciliation = collection.config().await;
    let persisted_during_reconciliation = CollectionConfigInternal::load(dir.path()).unwrap();
    drop(local_guard);

    reconcile.await.unwrap();
    collection.stop_gracefully().await;

    assert_eq!(config_during_reconciliation, target);
    assert_eq!(persisted_during_reconciliation, target);
}
