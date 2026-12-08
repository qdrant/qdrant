use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
};
use collection::operations::{CollectionUpdateOperations, OperationWithClockTag};
use collection::shards::channel_service::ChannelService;
use collection::shards::remote_shard::RemoteShard;
use collection::shards::resharding::ReshardKey;
use collection::shards::shard_trait::WaitUntil;
use common::ambient::{AmbientContext, AmbientFutureExt};
use segment::types::PointIdType;
use tempfile::Builder;
use uuid::Uuid;

use crate::common::{NoopReshardingConsensus, simple_collection_fixture};

const POINTS: u64 = 100;

#[tokio::test(flavor = "multi_thread")]
async fn test_plain_stream_records_transfer_skips_points_outside_ring() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(dir.path(), 2).await;
    let shard_holder = collection.shards_holder();
    let receiver = shard_holder.read().await.get_shard(0).unwrap().clone();

    // Copies of shard 1's points
    let batch = BatchPersisted {
        ids: (0..POINTS).map(PointIdType::from).collect(),
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0; 4]; POINTS as usize]),
        payloads: None,
    };
    let upsert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    receiver
        .update_local(
            OperationWithClockTag::from(upsert),
            WaitUntil::Segment,
            None,
            true,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap()
        .unwrap();

    let ring = shard_holder
        .read()
        .await
        .plain_transfer_hashring(0)
        .unwrap();
    let in_ring = (0..POINTS)
        .filter(|&id| ring.is_in_shard(&PointIdType::from(id), 0))
        .count();
    assert!(in_ring < POINTS as usize);

    let remote = RemoteShard::new(0, "test".to_string(), 1, ChannelService::default());
    receiver.proxify_local(remote, None, None).await.unwrap();
    let batch = receiver
        .read_transfer_batch(None, POINTS as usize + 1, Some(&ring), false)
        .await
        .unwrap();
    assert_eq!(batch.count, in_ring, "the transfer must skip copies");

    let key = ReshardKey {
        uuid: Uuid::new_v4(),
        direction: ReshardingDirection::Down,
        peer_id: 0,
        shard_id: 1,
        shard_key: None,
    };
    collection
        .start_resharding(
            key,
            Box::new(NoopReshardingConsensus),
            std::future::ready(()),
            std::future::ready(()),
        )
        .await
        .unwrap();
    assert!(
        shard_holder
            .read()
            .await
            .plain_transfer_hashring(0)
            .is_none()
    );
}
