//! Regression test: deleting a named vector must not wait for deferred points
//! to become visible.
//!
//! `delete_named_vector` is applied from consensus. If its shard update waits
//! for visibility (`WaitUntil::Visible`, no timeout) and `prevent_unoptimized`
//! is enabled, it only resolves once an optimization has cleared every
//! deferred point of the shard. But the optimizers still expect the deleted
//! vector until they are refreshed after that update, so they cancel every
//! optimization of a segment that lost it. The update then never completes,
//! and the consensus thread is blocked until the node restarts.

use std::time::Duration;

use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::optimizers_builder::OptimizersConfig;
use collection::shards::shard_trait::WaitUntil;
use common::ambient::{AmbientContext, AmbientFutureExt};
use itertools::Itertools;
use segment::data_types::vector_name_config::{DenseVectorConfig, VectorNameConfig};
use segment::types::Distance;
use tempfile::Builder;

use crate::common::{TEST_OPTIMIZERS_CONFIG, collection_fixture};

const VECTOR_NAME: &str = "extra";

/// Deleting a named vector must complete even if deferred points can never
/// become visible. The optimizer is disabled here
/// (`max_optimization_threads: 0`), so once a point is deferred it stays
/// deferred, like it does when every optimization is cancelled: a delete that
/// waits for visibility hangs forever and trips the timeout below.
#[tokio::test(flavor = "multi_thread")]
async fn test_delete_named_vector_does_not_wait_for_deferred_points() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();

    let optimizer_config = OptimizersConfig {
        // 1 KB indexing threshold: with two 4-dim f32 vectors points become
        // deferred from segment offset 32 on, so a moderate insert is
        // guaranteed to leave deferred points behind.
        indexing_threshold: Some(1),
        max_optimization_threads: Some(0),
        prevent_unoptimized: Some(true),
        ..TEST_OPTIMIZERS_CONFIG
    };
    let collection = collection_fixture(dir.path(), 1, optimizer_config).await;

    collection
        .create_named_vector(
            VECTOR_NAME.to_string(),
            VectorNameConfig::dense(DenseVectorConfig {
                size: 4,
                distance: Distance::Dot,
                multivector_config: None,
                datatype: None,
            }),
        )
        .measured(AmbientContext::new())
        .await
        .expect("create_named_vector must succeed");

    // `WaitUntil::Segment` (not `Visible`): the setup itself must not wait on
    // the disabled optimizer.
    let batch = BatchPersisted {
        ids: (0..1000_u64).map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(
            (0..1000).map(|i| vec![i as f32, 0.0, 1.0, 1.0]).collect(),
        ),
        payloads: None,
    };
    let insert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    collection
        .update_from_client(
            insert,
            WaitUntil::Segment,
            None,
            WriteOrdering::default(),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("insert must succeed");

    // The delete must not depend on optimizer progress, so it has to finish
    // promptly; the generous timeout only guards against the hang.
    let delete = collection.delete_named_vector(VECTOR_NAME.to_string());
    tokio::time::timeout(Duration::from_secs(30), delete)
        .await
        .expect("delete_named_vector must not hang waiting for deferred points to become visible")
        .expect("delete_named_vector must succeed");

    let params = collection.state().await.config.params;
    assert!(
        params.vectors.get_params(VECTOR_NAME).is_none(),
        "vector must be removed from the collection config",
    );
}
