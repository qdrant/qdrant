//! Regression test for qdrant/qdrant#12268.
//!
//! `UpdateVectors` that names a vector missing from the collection config is
//! rejected at apply time, but the operation used to be appended to the WAL
//! first. After that name was created, WAL replay (restart or snapshot
//! recovery) applied the previously rejected update.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::DeferredBehavior;
use segment::data_types::vector_name_config::{DenseVectorConfig, VectorNameConfig};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, VectorInternal, VectorStructInternal};
use segment::pending_changes::PersistedProxyChanges;
use segment::types::{Distance, WithPayload, WithVector};
use sparse::common::sparse_vector::SparseVector;
use tempfile::Builder;
use tokio::runtime::Handle;
use tokio::sync::RwLock;

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::{CollectionConfigInternal, CollectionParams, WalConfig};
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, VectorPersisted,
    VectorStructPersisted,
};
use crate::operations::types::{
    CollectionError, PointRequestInternal, SparseVectorParams, VectorsConfig,
};
use crate::operations::vector_ops::{PointVectorsPersisted, UpdateVectorsOp, VectorOperations};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::operations::{
    ClockTag, CollectionUpdateOperations, CreateVectorName, DeleteVectorName,
    OperationWithClockTag, VectorNameOperations,
};
use crate::optimizers_builder::OptimizersConfig;
use crate::shards::local_shard::LocalShard;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};

const DENSE_NAME: &str = "a";
const SPARSE_NAME: &str = "s";
const UNKNOWN_NAME: &str = "b";
const DIM: usize = 2;

fn named_dense_config(names: &[&str]) -> CollectionConfigInternal {
    let mut config = named_dense_sparse_config();
    config.params.vectors = VectorsConfig::Multi(
        names
            .iter()
            .map(|name| {
                (
                    (*name).to_string(),
                    VectorParamsBuilder::new(DIM as u64, Distance::Dot).build(),
                )
            })
            .collect(),
    );
    config.params.sparse_vectors = None;
    config
}

fn named_dense_sparse_config() -> CollectionConfigInternal {
    CollectionConfigInternal {
        params: CollectionParams {
            vectors: VectorsConfig::Multi(BTreeMap::from([(
                DENSE_NAME.to_string(),
                VectorParamsBuilder::new(DIM as u64, Distance::Dot).build(),
            )])),
            sparse_vectors: Some(BTreeMap::from([(
                SPARSE_NAME.to_string(),
                SparseVectorParams {
                    index: None,
                    modifier: None,
                },
            )])),
            ..CollectionParams::empty()
        },
        optimizer_config: OptimizersConfig {
            deleted_threshold: 0.9,
            vacuum_min_vector_number: 1000,
            default_segment_number: 1,
            max_segment_size: None,
            #[expect(deprecated)]
            memmap_threshold: None,
            indexing_threshold: Some(50_000),
            flush_interval_sec: 30,
            max_optimization_threads: Some(0),
            prevent_unoptimized: None,
        },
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
        rescoring_strategy: crate::config::RescoringStrategy::Auto,
    }
}

fn update_vectors_op(
    id: u64,
    vectors: HashMap<String, VectorPersisted>,
) -> CollectionUpdateOperations {
    CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(UpdateVectorsOp {
        points: vec![PointVectorsPersisted {
            id: id.into(),
            vector: VectorStructPersisted::Named(vectors),
        }],
        update_filter: None,
    }))
}

fn wal_contains_update_for_vector(
    records: &[(u64, crate::operations::OperationWithClockTag)],
    vector_name: &str,
) -> bool {
    records.iter().any(|(_, record)| {
        let CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(op)) =
            &record.operation
        else {
            return false;
        };
        op.points.iter().any(|point| match &point.vector {
            VectorStructPersisted::Named(named) => named.contains_key(vector_name),
            VectorStructPersisted::Single(_) | VectorStructPersisted::MultiDense(_) => {
                vector_name == DEFAULT_VECTOR_NAME
            }
        })
    })
}

async fn retrieve_named_vectors(
    shard: &LocalShard,
    search_runtime: &AdaptiveSearchHandle,
    id: u64,
) -> HashMap<String, segment::data_types::vectors::VectorInternal> {
    let records = shard
        .retrieve(
            Arc::new(PointRequestInternal {
                ids: vec![id.into()],
                with_payload: None,
                with_vector: WithVector::Bool(true),
            }),
            &WithPayload::from(false),
            &WithVector::Bool(true),
            search_runtime,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    let vector = records.into_iter().next().and_then(|record| record.vector);
    let Some(VectorStructInternal::Named(named)) = vector else {
        panic!("expected named vectors, got {vector:?}");
    };
    named
}

fn assert_unknown_vector_error(err: CollectionError, name: &str) {
    assert_eq!(
        err.to_string(),
        format!("Wrong input: Not existing vector name error: {name}"),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rejected_update_vectors_unknown_name_is_not_written_to_wal() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();

    let collection_dir = Builder::new().prefix("uv_unknown_name").tempdir().unwrap();
    let config = named_dense_sparse_config();
    let config_lock = Arc::new(RwLock::new(config.clone()));
    let collection_name = "test".to_string();
    let update_runtime = Handle::current();
    let search_runtime = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        config_lock.clone(),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        search_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();
    let point_id = 1u64;

    shard
        .update(
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::from(vec![PointStructPersisted {
                    id: point_id.into(),
                    vector: VectorStructPersisted::Named(HashMap::from([
                        (
                            DENSE_NAME.to_string(),
                            VectorPersisted::Dense(vec![1.0, 0.0]),
                        ),
                        (
                            SPARSE_NAME.to_string(),
                            VectorPersisted::Sparse(
                                SparseVector::new(vec![0, 2], vec![0.5, 0.7]).unwrap(),
                            ),
                        ),
                    ])),
                    payload: None,
                }]),
            ))
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("initial upsert should succeed");

    // Valid dense and sparse updates must keep working.
    shard
        .update(
            update_vectors_op(
                point_id,
                HashMap::from([(
                    DENSE_NAME.to_string(),
                    VectorPersisted::Dense(vec![0.0, 1.0]),
                )]),
            )
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("valid dense UpdateVectors should succeed");

    shard
        .update(
            update_vectors_op(
                point_id,
                HashMap::from([(
                    SPARSE_NAME.to_string(),
                    VectorPersisted::Sparse(SparseVector::new(vec![1, 3], vec![0.2, 0.8]).unwrap()),
                )]),
            )
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("valid sparse UpdateVectors should succeed");

    let wal_before_reject = shard.read_all_wal_operations().await.len();

    // wait=true: unknown name is rejected.
    let err = shard
        .update(
            update_vectors_op(
                point_id,
                HashMap::from([(
                    UNKNOWN_NAME.to_string(),
                    VectorPersisted::Dense(vec![-1.0, 3.0]),
                )]),
            )
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect_err("UpdateVectors for a missing name must fail");
    assert_unknown_vector_error(err, UNKNOWN_NAME);

    // wait=false must reject the same way, before the WAL write.
    let err = shard
        .update(
            update_vectors_op(
                point_id,
                HashMap::from([(
                    UNKNOWN_NAME.to_string(),
                    VectorPersisted::Dense(vec![-1.0, 3.0]),
                )]),
            )
            .into(),
            WaitUntil::Wal,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect_err("async UpdateVectors for a missing name must fail");
    assert_unknown_vector_error(err, UNKNOWN_NAME);

    // Default unnamed vector is also unknown in this named-only collection.
    let err = shard
        .update(
            CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(
                UpdateVectorsOp {
                    points: vec![PointVectorsPersisted {
                        id: point_id.into(),
                        vector: VectorStructPersisted::Single(vec![-1.0, 3.0]),
                    }],
                    update_filter: None,
                },
            ))
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect_err("UpdateVectors for the missing default vector must fail");
    assert_unknown_vector_error(err, DEFAULT_VECTOR_NAME);

    let wal_after_reject = shard.read_all_wal_operations().await;
    assert_eq!(
        wal_after_reject.len(),
        wal_before_reject,
        "rejected UpdateVectors must not be appended to the WAL: {wal_after_reject:?}",
    );
    assert!(
        !wal_contains_update_for_vector(&wal_after_reject, UNKNOWN_NAME),
        "WAL must not contain the rejected UpdateVectors for {UNKNOWN_NAME}: {wal_after_reject:?}",
    );

    // Create the previously missing name, then reload so WAL is replayed
    // against a config that now includes `b`.
    {
        let mut config = config_lock.write().await;
        match &mut config.params.vectors {
            VectorsConfig::Multi(vectors) => {
                vectors.insert(
                    UNKNOWN_NAME.to_string(),
                    VectorParamsBuilder::new(DIM as u64, Distance::Dot).build(),
                );
            }
            VectorsConfig::Single(_) => panic!("test collection uses named vectors"),
        }
    }
    shard
        .update(
            CollectionUpdateOperations::VectorNameOperation(
                VectorNameOperations::CreateVectorName(CreateVectorName {
                    vector_name: UNKNOWN_NAME.to_string(),
                    config: VectorNameConfig::dense(DenseVectorConfig {
                        size: DIM,
                        distance: Distance::Dot,
                        multivector_config: None,
                        datatype: None,
                    }),
                }),
            )
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("creating vector b should succeed");

    let live_vectors = retrieve_named_vectors(&shard, &search_runtime, point_id).await;
    assert!(
        !live_vectors.contains_key(UNKNOWN_NAME),
        "live point must not gain vector {UNKNOWN_NAME} from a rejected update: {live_vectors:?}",
    );

    shard.stop_gracefully().await;

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        config_lock,
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        update_runtime,
        search_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    let replayed_vectors = retrieve_named_vectors(&shard, &search_runtime, point_id).await;
    assert!(
        replayed_vectors.contains_key(DENSE_NAME),
        "dense vector must survive reload: {replayed_vectors:?}",
    );
    assert!(
        replayed_vectors.contains_key(SPARSE_NAME),
        "sparse vector must survive reload: {replayed_vectors:?}",
    );
    assert!(
        !replayed_vectors.contains_key(UNKNOWN_NAME),
        "rejected UpdateVectors must not apply after WAL replay once {UNKNOWN_NAME} exists: {replayed_vectors:?}",
    );

    shard.stop_gracefully().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn update_vectors_default_name_is_accepted() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();

    let collection_dir = Builder::new().prefix("uv_default_name").tempdir().unwrap();
    let mut config = named_dense_sparse_config();
    config.params.vectors =
        VectorsConfig::Single(VectorParamsBuilder::new(DIM as u64, Distance::Dot).build());
    config.params.sparse_vectors = None;

    let collection_name = "test".to_string();
    let update_runtime = Handle::current();
    let search_runtime = AdaptiveSearchHandle::current_for_tests();
    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema,
        update_runtime,
        search_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();
    shard
        .update(
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::from(vec![PointStructPersisted {
                    id: 1.into(),
                    vector: VectorStructPersisted::Single(vec![1.0, 0.0]),
                    payload: None,
                }]),
            ))
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    shard
        .update(
            CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(
                UpdateVectorsOp {
                    points: vec![PointVectorsPersisted {
                        id: 1.into(),
                        vector: VectorStructPersisted::Single(vec![0.0, 1.0]),
                    }],
                    update_filter: None,
                },
            ))
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(ctx)
        .await
        .expect("UpdateVectors for the default vector name should succeed");

    shard.stop_gracefully().await;
}

/// Receiver-side replica of a queue-proxy WAL transfer.
///
/// Sequence on the sender: `CreateVectorName(b)` → `UpdateVectors(p1, {a, b})` →
/// `DeleteVectorName(b)`. The sender applied the mixed update while `b` still
/// existed. During WAL-delta recovery the receiver already has the later
/// `DeleteVectorName` from consensus (`force` shard apply + current collection
/// config without `b`). The queue proxy then forwards the historical
/// `UpdateVectors` with `clock_tag.force = true`.
///
/// The pre-WAL name check reads that current config, returns `VectorNameNotExists`
/// (`BadInput`), and `transfer_batch` / `skip_if_rejected` drop the operation.
/// The receiver never updates vector `a`, while the sender did.
#[tokio::test(flavor = "multi_thread")]
async fn transferred_update_vectors_after_deleted_name_still_updates_surviving_vector() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();

    let collection_dir = Builder::new()
        .prefix("uv_transfer_deleted_name")
        .tempdir()
        .unwrap();
    let config = named_dense_config(&[DENSE_NAME, UNKNOWN_NAME]);
    let config_lock = Arc::new(RwLock::new(config.clone()));
    let collection_name = "test".to_string();
    let update_runtime = Handle::current();
    let search_runtime = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name,
        collection_dir.path(),
        config_lock.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        update_runtime,
        search_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();
    let point_id = 1u64;

    shard
        .update(
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::from(vec![PointStructPersisted {
                    id: point_id.into(),
                    vector: VectorStructPersisted::Named(HashMap::from([
                        (
                            DENSE_NAME.to_string(),
                            VectorPersisted::Dense(vec![1.0, 0.0]),
                        ),
                        (
                            UNKNOWN_NAME.to_string(),
                            VectorPersisted::Dense(vec![0.0, 1.0]),
                        ),
                    ])),
                    payload: None,
                }]),
            ))
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("initial upsert should succeed");

    // Consensus applies DeleteVectorName on the recovering replica before the
    // WAL delta is forwarded: config and segments no longer contain `b`.
    {
        let mut config = config_lock.write().await;
        match &mut config.params.vectors {
            VectorsConfig::Multi(vectors) => {
                vectors.remove(UNKNOWN_NAME);
            }
            VectorsConfig::Single(_) => panic!("test collection uses named vectors"),
        }
    }
    shard
        .update(
            CollectionUpdateOperations::VectorNameOperation(
                VectorNameOperations::DeleteVectorName(DeleteVectorName {
                    vector_name: UNKNOWN_NAME.to_string(),
                }),
            )
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("deleting vector b should succeed");

    // Historical mixed update as the queue proxy forwards it (`force = true`).
    let transferred = OperationWithClockTag::new(
        update_vectors_op(
            point_id,
            HashMap::from([
                (
                    DENSE_NAME.to_string(),
                    VectorPersisted::Dense(vec![0.0, 1.0]),
                ),
                (
                    UNKNOWN_NAME.to_string(),
                    VectorPersisted::Dense(vec![1.0, 0.0]),
                ),
            ]),
        ),
        Some(ClockTag::new(1, 0, 1).force(true)),
    );

    shard
        .update(transferred, WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect(
            "transferred UpdateVectors must still apply to surviving vector a after b was deleted",
        );

    let live_vectors = retrieve_named_vectors(&shard, &search_runtime, point_id).await;
    assert_eq!(
        live_vectors.get(DENSE_NAME),
        Some(&VectorInternal::Dense(vec![0.0, 1.0])),
        "receiver must apply the historical update to vector a: {live_vectors:?}",
    );
    assert!(
        !live_vectors.contains_key(UNKNOWN_NAME),
        "deleted vector b must stay absent: {live_vectors:?}",
    );

    // Client requests (force = false) must still be rejected before the WAL write.
    let err = shard
        .update(
            update_vectors_op(
                point_id,
                HashMap::from([(
                    UNKNOWN_NAME.to_string(),
                    VectorPersisted::Dense(vec![-1.0, 3.0]),
                )]),
            )
            .into(),
            WaitUntil::Visible,
            None,
        )
        .measured(ctx)
        .await
        .expect_err("client UpdateVectors for a deleted name must still fail");
    assert_unknown_vector_error(err, UNKNOWN_NAME);

    shard.stop_gracefully().await;
}
