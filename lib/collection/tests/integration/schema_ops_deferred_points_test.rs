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
use itertools::Itertools;
use rstest::rstest;
use segment::data_types::vector_name_config::{DenseVectorConfig, VectorNameConfig};
use segment::json_path::JsonPath;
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

fn extra_vector_config() -> VectorNameConfig {
    VectorNameConfig::dense(DenseVectorConfig {
        size: 4,
        distance: Distance::Dot,
        multivector_config: None,
        datatype: None,
    })
}

fn payload_key() -> JsonPath {
    PAYLOAD_KEY.parse().unwrap()
}

fn payload_schema() -> PayloadFieldSchema {
    PayloadFieldSchema::FieldType(PayloadSchemaType::Integer)
}

async fn apply(collection: &Collection, op: SchemaOp) {
    match op {
        SchemaOp::CreateNamedVector => collection
            .create_named_vector(VECTOR_NAME.to_string(), extra_vector_config())
            .measured(AmbientContext::new())
            .await
            .expect("create_named_vector must succeed"),
        SchemaOp::DeleteNamedVector => collection
            .delete_named_vector(VECTOR_NAME.to_string())
            .await
            .expect("delete_named_vector must succeed"),
        SchemaOp::CreatePayloadIndex => {
            collection
                .create_payload_index(payload_key(), payload_schema())
                .measured(AmbientContext::new())
                .await
                .expect("create_payload_index must succeed");
        }
        SchemaOp::DropPayloadIndex => {
            collection
                .drop_payload_index(payload_key())
                .await
                .expect("drop_payload_index must succeed");
        }
    }
}

/// The optimizer is disabled (`max_optimization_threads: 0`), so deferred
/// points stay deferred: an op that waits for visibility hangs and trips the
/// timeout.
#[rstest]
#[case::create_named_vector(SchemaOp::CreateNamedVector)]
#[case::delete_named_vector(SchemaOp::DeleteNamedVector)]
#[case::create_payload_index(SchemaOp::CreatePayloadIndex)]
#[case::drop_payload_index(SchemaOp::DropPayloadIndex)]
#[tokio::test(flavor = "multi_thread")]
async fn test_schema_op_does_not_wait_for_deferred_points(#[case] op: SchemaOp) {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();

    let optimizer_config = OptimizersConfig {
        // 1 KB indexing threshold: 1000 small points leave deferred points behind.
        indexing_threshold: Some(1),
        max_optimization_threads: Some(0),
        prevent_unoptimized: Some(true),
        ..TEST_OPTIMIZERS_CONFIG
    };
    let collection = collection_fixture(dir.path(), 1, optimizer_config).await;

    // Bring the schema to the state the op starts from
    match op {
        SchemaOp::CreateNamedVector | SchemaOp::CreatePayloadIndex => {}
        SchemaOp::DeleteNamedVector => apply(&collection, SchemaOp::CreateNamedVector).await,
        SchemaOp::DropPayloadIndex => apply(&collection, SchemaOp::CreatePayloadIndex).await,
    }

    // `WaitUntil::Segment`: the setup itself must not wait on the disabled optimizer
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

    let info = collection.info(&ShardSelectorInternal::All).await.unwrap();
    let deferred = info
        .update_queue
        .and_then(|queue| queue.deferred_points)
        .unwrap_or(0);
    assert!(deferred > 0, "setup must leave deferred points behind");

    tokio::time::timeout(Duration::from_secs(30), apply(&collection, op))
        .await
        .unwrap_or_else(|_| panic!("{op:?} must not wait for deferred points to become visible"));

    let state = collection.state().await;
    let vectors = &state.config.params.vectors;
    let indexes = &state.payload_index_schema.schema;
    match op {
        SchemaOp::CreateNamedVector => {
            assert!(vectors.get_params(VECTOR_NAME).is_some())
        }
        SchemaOp::DeleteNamedVector => {
            assert!(vectors.get_params(VECTOR_NAME).is_none())
        }
        SchemaOp::CreatePayloadIndex => {
            assert!(indexes.contains_key(&payload_key()))
        }
        SchemaOp::DropPayloadIndex => {
            assert!(!indexes.contains_key(&payload_key()))
        }
    }
}
