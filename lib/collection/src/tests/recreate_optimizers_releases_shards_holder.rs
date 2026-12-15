//! Recreating optimizers must not hold the `shards_holder` read lock while shards stop their
//! optimizations. That can take a while, and blocks collection changes that need the write lock,
//! such as creating a shard key.

use std::collections::HashSet;
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ahash::AHashMap;
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use segment::types::{Distance, ExtendedPointId};
use tempfile::Builder;
use tokio::sync::oneshot;

use crate::collection::Collection;
use crate::config::{CollectionConfigInternal, CollectionParams, WalConfig};
use crate::operations::CollectionUpdateOperations;
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, VectorStructPersisted,
    WriteOrdering,
};
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::VectorsConfig;
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::optimizers_builder::OptimizersConfig;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::local_shard::optimizer_config_update_tests::worker_restart_hooks::{
    clear_worker_restart_hook, install_worker_restart_hook,
};
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_trait::WaitUntil;
use crate::tests::points_dedup::{
    dummy_abort_shard_transfer, dummy_on_replica_failure, dummy_request_shard_transfer,
};

const COLLECTION_NAME: &str = "recreate_optimizers_releases_shards_holder";
const DIM: u64 = 4;
const PEER_ID: PeerId = 1;
const SHARD_ID: ShardId = 0;

const TIMEOUT: Duration = Duration::from_secs(10);

/// Time for a spawned task to reach the lock it waits on
const SETTLE_TIME: Duration = Duration::from_millis(100);

async fn fixture(path: &Path) -> Collection {
    let config = CollectionConfigInternal {
        params: CollectionParams {
            vectors: VectorsConfig::Single(VectorParamsBuilder::new(DIM, Distance::Dot).build()),
            shard_number: NonZeroU32::new(1).unwrap(),
            replication_factor: NonZeroU32::new(1).unwrap(),
            write_consistency_factor: NonZeroU32::new(1).unwrap(),
            ..CollectionParams::empty()
        },
        optimizer_config: OptimizersConfig::fixture(),
        wal_config: WalConfig {
            wal_capacity_mb: 1,
            wal_segments_ahead: 0,
            wal_retain_closed: 1,
        },
        hnsw_config: Default::default(),
        quantization_config: Default::default(),
        strict_mode_config: Default::default(),
        uuid: None,
        metadata: None,
        created_at: None,
    };

    let collection_path = path.join("collection");
    let snapshots_path = path.join("snapshots");
    fs_err::create_dir_all(&collection_path).unwrap();
    fs_err::create_dir_all(&snapshots_path).unwrap();

    let shards: AHashMap<ShardId, HashSet<PeerId>> =
        AHashMap::from_iter([(SHARD_ID, HashSet::from([PEER_ID]))]);

    let collection = Collection::new(
        COLLECTION_NAME.to_string(),
        PEER_ID,
        &collection_path,
        &snapshots_path,
        &config,
        Arc::new(SharedStorageConfig::default()),
        CollectionShardDistribution { shards },
        None,
        ChannelService::default(),
        dummy_on_replica_failure(),
        dummy_request_shard_transfer(),
        dummy_abort_shard_transfer(),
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

/// Pause the restart of the local shard's workers right after they stopped.
///
/// Returns a receiver that fires once the restart is paused, and a sender that releases it.
fn pause_worker_restart() -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (paused_tx, paused_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    install_worker_restart_hook(
        COLLECTION_NAME.to_string(),
        String::new(),
        paused_tx,
        release_rx,
    );
    (paused_rx, release_tx)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recreate_optimizers_releases_shards_holder_lock() {
    let dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let collection = fixture(dir.path()).await;

    let (paused, release) = pause_worker_restart();
    collection.recreate_optimizers_background();
    tokio::time::timeout(TIMEOUT, paused)
        .await
        .expect("worker restart should pause")
        .unwrap();

    // The shards holder write lock must be available while the shard restarts its workers
    let shards_holder_guard = tokio::time::timeout(TIMEOUT, collection.shards_holder.write())
        .await
        .expect("optimizer recreation holds the shards holder lock while restarting workers");
    drop(shards_holder_guard);

    release.send(()).unwrap();
    clear_worker_restart_hook();

    // The restart must still complete: the new update worker applies an update
    let points = vec![PointStructPersisted {
        id: ExtendedPointId::from(1),
        vector: VectorStructPersisted::Single(vec![1.0; DIM as usize]),
        payload: None,
    }];
    let upsert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(points),
    ));
    tokio::time::timeout(
        TIMEOUT,
        collection
            .update_from_client(upsert, WaitUntil::Segment, None, WriteOrdering::Weak, None)
            .measured(AmbientContext::new()),
    )
    .await
    .expect("update workers should run again after recreation")
    .unwrap();
}

/// Recreation releases the shards holder lock, so a shard can be removed while it restarts.
/// Removal waits for the restart and then stops the restarted workers.
#[tokio::test(flavor = "multi_thread")]
async fn test_shard_removed_during_optimizer_recreation() {
    let dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let collection = Arc::new(fixture(dir.path()).await);
    let replica_set = Arc::clone(
        collection
            .shards_holder
            .read()
            .await
            .get_shard(SHARD_ID)
            .unwrap(),
    );

    let (paused, release) = pause_worker_restart();
    collection.recreate_optimizers_background();
    tokio::time::timeout(TIMEOUT, paused)
        .await
        .expect("worker restart should pause")
        .unwrap();

    let remove_task = tokio::spawn({
        let collection = Arc::clone(&collection);
        async move {
            collection
                .shards_holder
                .write()
                .await
                .drop_and_remove_shard(SHARD_ID)
                .await
        }
    });
    tokio::time::sleep(SETTLE_TIME).await;
    assert!(
        !remove_task.is_finished(),
        "shard removal must wait for the restart of its workers",
    );

    release.send(()).unwrap();
    clear_worker_restart_hook();

    tokio::time::timeout(TIMEOUT, remove_task)
        .await
        .expect("shard removal should finish after the restart")
        .unwrap()
        .unwrap();
    assert!(!replica_set.has_local_shard().await);
}

/// Recreation may reach a shard that was removed after it took the list of shards. That shard must
/// not get its workers restarted.
#[tokio::test(flavor = "multi_thread")]
async fn test_removed_shard_is_not_restarted() {
    let dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let collection = fixture(dir.path()).await;
    let replica_set = Arc::clone(
        collection
            .shards_holder
            .read()
            .await
            .get_shard(SHARD_ID)
            .unwrap(),
    );

    collection
        .shards_holder
        .write()
        .await
        .drop_and_remove_shard(SHARD_ID)
        .await
        .unwrap();

    replica_set.on_optimizer_config_update().await.unwrap();
    assert!(!replica_set.has_local_shard().await);
}
