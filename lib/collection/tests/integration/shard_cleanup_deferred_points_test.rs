//! Shard cleanup must not wait for deferred points to become visible, and must
//! still delete deferred points that the shard doesn't own.
//!
//! With `prevent_unoptimized`, a `WaitUntil::Visible` shard update only
//! resolves once an optimization clears every deferred point. If the optimizer
//! can't progress, a cleanup that waits for visibility never finishes.

use std::time::Duration;

use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    PointSyncOperation, WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::types::UpdateStatus;
use collection::operations::{CollectionUpdateOperations, OperationWithClockTag};
use collection::optimizers_builder::OptimizersConfig;
use collection::shards::shard_trait::WaitUntil;
use common::ambient::{AmbientContext, AmbientFutureExt};
use itertools::Itertools;
use tempfile::Builder;

use crate::common::{TEST_OPTIMIZERS_CONFIG, collection_fixture};

const N_POINTS: u64 = 1000;

/// The optimizer is disabled (`max_optimization_threads: 0`), so deferred
/// points stay deferred: a cleanup that waits for visibility hangs and trips
/// the timeout.
#[tokio::test(flavor = "multi_thread")]
async fn test_shard_cleanup_does_not_wait_for_deferred_points() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();

    let optimizer_config = OptimizersConfig {
        // 1 KB indexing threshold: 1000 small points leave deferred points behind.
        indexing_threshold: Some(1),
        max_optimization_threads: Some(0),
        prevent_unoptimized: Some(true),
        ..TEST_OPTIMIZERS_CONFIG
    };
    let collection = collection_fixture(dir.path(), 2, optimizer_config).await;

    // Write every point into both shards, so each shard holds the points of
    // the other one. Upserts would drop those points, because the hash ring
    // doesn't route them to the shard, but `SyncPoints` keeps them.
    // `WaitUntil::Segment`: the setup itself must not wait on the disabled
    // optimizer.
    for shard_id in [0, 1] {
        let batch = BatchPersisted {
            ids: (0..N_POINTS).map(u64::into).collect_vec(),
            vectors: BatchVectorStructPersisted::Single(
                (0..N_POINTS)
                    .map(|i| vec![i as f32, 0.0, 1.0, 1.0])
                    .collect(),
            ),
            payloads: None,
        };
        let sync = CollectionUpdateOperations::PointOperation(PointOperations::SyncPoints(
            PointSyncOperation {
                from_id: None,
                to_id: None,
                points: PointInsertOperationsInternal::from(batch).into_point_vec(),
            },
        ));
        collection
            .update_from_peer(
                OperationWithClockTag::from(sync),
                shard_id,
                WaitUntil::Segment,
                None,
                WriteOrdering::Weak,
            )
            .measured(AmbientContext::new())
            .await
            .expect("sync must succeed");
    }

    let info = collection.info(&ShardSelectorInternal::All).await.unwrap();
    assert_eq!(info.points_count, Some(2 * N_POINTS as usize));
    let deferred = info
        .update_queue
        .and_then(|queue| queue.deferred_points)
        .unwrap_or(0);
    assert!(deferred > 0, "setup must leave deferred points behind");

    for shard_id in [0, 1] {
        let status = tokio::time::timeout(
            Duration::from_secs(30),
            collection.cleanup_local_shard(shard_id, true, None),
        )
        .await
        .expect("cleanup must not wait for deferred points to become visible")
        .expect("cleanup must succeed")
        .status;
        assert_eq!(status, UpdateStatus::Completed);
    }

    // Each point is left only in the shard that owns it, deferred ones included
    let info = collection.info(&ShardSelectorInternal::All).await.unwrap();
    assert_eq!(info.points_count, Some(N_POINTS as usize));
}
