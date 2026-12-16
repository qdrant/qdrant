//! Schema changes applied from consensus must not wait for deferred points to
//! become visible.
//!
//! Consensus applies these ops with no timeout. With `prevent_unoptimized`, a
//! `WaitUntil::Visible` shard update only resolves once an optimization clears
//! every deferred point, so an optimizer that can't progress blocks consensus.

use std::time::Duration;

use collection::collection::Collection;
use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::optimizers_builder::OptimizersConfig;
use collection::shards::shard_trait::WaitUntil;
use common::ambient::{AmbientContext, AmbientFutureExt};
use rstest::rstest;
use segment::data_types::vector_name_config::{DenseVectorConfig, VectorNameConfig};
use segment::types::{Distance, PayloadFieldSchema, PayloadSchemaType};
use tempfile::Builder;

use crate::common::{TEST_OPTIMIZERS_CONFIG, collection_fixture};

const VECTOR_NAME: &str = "extra";
const PAYLOAD_KEY: &str = "num";

#[derive(Debug, Clone, Copy)]
enum SchemaOp {
    CreateNamedVector,
    DeleteNamedVector,
    CreatePayloadIndex,
    DropPayloadIndex,
}

async fn apply(collection: &Collection, op: SchemaOp) {
    let key = PAYLOAD_KEY.parse().unwrap();
    match op {
        SchemaOp::CreateNamedVector => {
            let config = VectorNameConfig::dense(DenseVectorConfig {
                size: 4,
                distance: Distance::Dot,
                multivector_config: None,
                datatype: None,
            });
            collection
                .create_named_vector(VECTOR_NAME.to_string(), config)
                .measured(AmbientContext::new())
                .await
                .unwrap();
        }
        SchemaOp::DeleteNamedVector => {
            collection
                .delete_named_vector(VECTOR_NAME.to_string())
                .await
                .unwrap();
        }
        SchemaOp::CreatePayloadIndex => {
            let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Integer);
            collection
                .create_payload_index(key, schema)
                .measured(AmbientContext::new())
                .await
                .unwrap();
        }
        SchemaOp::DropPayloadIndex => {
            collection.drop_payload_index(key).await.unwrap();
        }
    }
}

/// The optimizer is disabled (`max_optimization_threads: 0`), so deferred
/// points stay deferred: an op that waits for visibility hangs and trips the
/// timeout.
#[rstest]
#[case::create_named_vector(None, SchemaOp::CreateNamedVector)]
#[case::delete_named_vector(Some(SchemaOp::CreateNamedVector), SchemaOp::DeleteNamedVector)]
#[case::create_payload_index(None, SchemaOp::CreatePayloadIndex)]
#[case::drop_payload_index(Some(SchemaOp::CreatePayloadIndex), SchemaOp::DropPayloadIndex)]
#[tokio::test(flavor = "multi_thread")]
async fn test_schema_op_does_not_wait_for_deferred_points(
    #[case] setup: Option<SchemaOp>,
    #[case] op: SchemaOp,
) {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let optimizer_config = OptimizersConfig {
        // 1 KB indexing threshold: 1000 small points leave deferred points behind.
        indexing_threshold: Some(1),
        max_optimization_threads: Some(0),
        prevent_unoptimized: Some(true),
        ..TEST_OPTIMIZERS_CONFIG
    };
    let collection = collection_fixture(dir.path(), 1, optimizer_config).await;

    if let Some(setup) = setup {
        apply(&collection, setup).await;
    }

    // `WaitUntil::Segment`: the insert itself must not wait on the disabled optimizer
    let batch = BatchPersisted {
        ids: (0..1000_u64).map(u64::into).collect(),
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0; 4]; 1000]),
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
        .unwrap();

    let info = collection.info(&ShardSelectorInternal::All).await.unwrap();
    let deferred = info.update_queue.and_then(|q| q.deferred_points);
    assert!(
        deferred > Some(0),
        "setup must leave deferred points behind"
    );

    tokio::time::timeout(Duration::from_secs(30), apply(&collection, op))
        .await
        .unwrap_or_else(|_| panic!("{op:?} must not wait for deferred points to become visible"));
}
