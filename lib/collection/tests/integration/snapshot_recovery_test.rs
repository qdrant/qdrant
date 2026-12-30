use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use actix_web::Responder as _;
use ahash::AHashMap;
use api::grpc::internal_api_key::InternalApiKey;
use api::rest::SearchRequestInternal;
use collection::collection::Collection;
use collection::config::{CollectionConfigInternal, CollectionParams, WalConfig};
use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, VectorStructPersisted,
    WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::shared_storage_config::SharedStorageConfig;
use collection::operations::types::{NodeType, VectorsConfig};
use collection::operations::vector_params_builder::VectorParamsBuilder;
use collection::shards::channel_service::ChannelService;
use collection::shards::collection_shard_distribution::CollectionShardDistribution;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::shard_initializing_flag_path;
use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::tar_unpack::tar_unpack_file;
use segment::types::{
    Distance, PayloadFieldSchema, PayloadSchemaType, WithPayloadInterface, WithVector,
};
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::{RecoveryType, SnapshotManifest};
use tempfile::Builder;

use crate::common::{
    REST_PORT, TEST_OPTIMIZERS_CONFIG, dummy_abort_shard_transfer, dummy_on_replica_failure,
    dummy_request_shard_transfer,
};

/// Create a collection with points in its local shards
async fn create_collection(
    node_type: NodeType,
    collection_dir: &Path,
    snapshots_path: &Path,
) -> Collection {
    let wal_config = WalConfig {
        wal_capacity_mb: 1,
        wal_segments_ahead: 0,
        wal_retain_closed: 1,
    };

    let collection_params = CollectionParams {
        vectors: VectorsConfig::Single(VectorParamsBuilder::new(4, Distance::Dot).build()),
        ..CollectionParams::empty()
    };

    let config = CollectionConfigInternal {
        params: collection_params,
        optimizer_config: TEST_OPTIMIZERS_CONFIG.clone(),
        wal_config,
        hnsw_config: Default::default(),
        quantization_config: Default::default(),
        strict_mode_config: Default::default(),
        uuid: None,
        metadata: None,
        created_at: None,
        rescoring_strategy: collection::config::RescoringStrategy::Auto,
    };

    let collection_name = "test".to_string();

    let storage_config: SharedStorageConfig = SharedStorageConfig {
        node_type,
        ..Default::default()
    };

    let this_peer_id = 0;
    let shard_distribution = CollectionShardDistribution::all_local(
        Some(config.params.shard_number.into()),
        this_peer_id,
    );

    let collection = Collection::new(
        collection_name,
        this_peer_id,
        collection_dir,
        snapshots_path,
        &config,
        Arc::new(storage_config),
        shard_distribution,
        None,
        ChannelService::new(REST_PORT, false, InternalApiKey::none()),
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

    let local_shards = collection.get_local_shards().await;
    for shard_id in local_shards {
        collection
            .set_shard_replica_state(shard_id, 0, ReplicaState::Active, None)
            .await
            .unwrap();
    }

    // Upload 1000 random vectors to the collection
    let mut points = Vec::new();
    for i in 0..100 {
        points.push(PointStructPersisted {
            id: i.into(),
            vector: VectorStructPersisted::Single(vec![i as f32, 0.0, 0.0, 0.0]),
            payload: Some(serde_json::from_str(r#"{"number": "John Doe"}"#).unwrap()),
        });
    }
    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(points),
    ));
    let ctx = AmbientContext::new();
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(ctx)
        .await
        .unwrap();

    collection
}

async fn _test_snapshot_and_recover_collection(node_type: NodeType) {
    let snapshots_path = Builder::new().prefix("test_snapshots").tempdir().unwrap();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let recover_dir = Builder::new()
        .prefix("test_collection_rec")
        .tempdir()
        .unwrap();
    let collection_name_rec = "test_rec".to_string();
    let this_peer_id = 0;

    let collection =
        create_collection(node_type, collection_dir.path(), snapshots_path.path()).await;

    // Take a snapshot
    let snapshots_temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let snapshot_description = collection
        .create_snapshot(snapshots_temp_dir.path(), 0)
        .await
        .unwrap();

    let snapshot_data =
        SnapshotData::new_packed_persistent(snapshots_path.path().join(snapshot_description.name));

    if let Err(err) = Collection::restore_snapshot(snapshot_data, recover_dir.path(), 0, false) {
        panic!("Failed to restore snapshot: {err}")
    }

    let recovered_collection = Collection::load(
        collection_name_rec,
        this_peer_id,
        recover_dir.path(),
        snapshots_path.path(),
        Default::default(),
        ChannelService::new(REST_PORT, false, InternalApiKey::none()),
        dummy_on_replica_failure(),
        dummy_request_shard_transfer(),
        dummy_abort_shard_transfer(),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await;

    let query_vector = vec![1.0, 0.0, 0.0, 0.0];

    let full_search_request = SearchRequestInternal {
        vector: query_vector.clone().into(),
        filter: None,
        limit: 100,
        offset: None,
        with_payload: Some(WithPayloadInterface::Bool(true)),
        with_vector: Some(WithVector::Bool(true)),
        params: None,
        score_threshold: None,
    };

    let ctx = AmbientContext::new();
    let reference_result = collection
        .search(
            full_search_request.clone().into(),
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(ctx)
        .await
        .unwrap();

    let ctx = AmbientContext::new();
    let recovered_result = recovered_collection
        .search(
            full_search_request.into(),
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(ctx)
        .await
        .unwrap();

    assert_eq!(reference_result.len(), recovered_result.len());

    for (reference, recovered) in reference_result.iter().zip(recovered_result.iter()) {
        assert_eq!(reference.id, recovered.id);
        assert_eq!(reference.payload, recovered.payload);
        assert_eq!(reference.vector, recovered.vector);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_and_recover_collection_normal() {
    let _scope = ambient::async_test_guard();
    _test_snapshot_and_recover_collection(NodeType::Normal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_and_recover_collection_listener() {
    let _scope = ambient::async_test_guard();
    _test_snapshot_and_recover_collection(NodeType::Listener).await;
}

/// Restoring a collection snapshot validates the untrusted snapshot data. Until that completes,
/// shards stay marked as initializing, so an interrupted restore loads them as dirty.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_restore_marks_shards_initializing_until_validated() {
    let _scope = ambient::async_test_guard();
    let snapshots_path = Builder::new().prefix("test_snapshots").tempdir().unwrap();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let collection = create_collection(
        NodeType::Normal,
        collection_dir.path(),
        snapshots_path.path(),
    )
    .await;
    let snapshots_temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let snapshot_description = collection
        .create_snapshot(snapshots_temp_dir.path(), 0)
        .await
        .unwrap();
    let snapshot_path = snapshots_path.path().join(snapshot_description.name);

    // A successful restore removes the flag
    let recover_dir = Builder::new().prefix("test_recover").tempdir().unwrap();
    Collection::restore_snapshot(
        SnapshotData::new_packed_persistent(&snapshot_path),
        recover_dir.path(),
        0,
        false,
    )
    .unwrap();
    assert!(!shard_initializing_flag_path(recover_dir.path(), 0).exists());

    // Add a segment that fails validation to the snapshot
    let unpacked_dir = Builder::new().prefix("test_unpacked").tempdir().unwrap();
    tar_unpack_file(&snapshot_path, unpacked_dir.path()).unwrap();
    let invalid_segment = unpacked_dir
        .path()
        .join("0")
        .join("segments")
        .join("invalid");
    fs_err::create_dir(&invalid_segment).unwrap();
    fs_err::write(invalid_segment.join("segment.json"), "not a segment state").unwrap();

    // A failed restore keeps the flag, as a restore interrupted before validation does
    let failed_dir = Builder::new().prefix("test_failed").tempdir().unwrap();
    Collection::restore_snapshot(
        SnapshotData::Unpacked(unpacked_dir),
        failed_dir.path(),
        0,
        false,
    )
    .unwrap_err();
    assert!(shard_initializing_flag_path(failed_dir.path(), 0).exists());
}

/// A partial snapshot recovery on a peer that does not hold every shard must succeed.
///
/// After applying the snapshot, the collection refreshes its payload index schema by querying all
/// its shards. Shards without a local replica on this peer must be skipped instead of failing with
/// "Local shard N not found".
#[tokio::test(flavor = "multi_thread")]
async fn test_partial_snapshot_recovery_on_peer_with_missing_shards() {
    let _scope = ambient::async_test_guard();

    let source_snapshots = Builder::new()
        .prefix("test_source_snapshots")
        .tempdir()
        .unwrap();
    let source_dir = Builder::new()
        .prefix("test_source_collection")
        .tempdir()
        .unwrap();
    let source =
        create_collection(NodeType::Normal, source_dir.path(), source_snapshots.path()).await;

    // A payload index gives the recovered shard a non-empty schema, so computing the common
    // schema does not stop at the first (local) shard.
    source
        .create_payload_index_with_wait(
            "number".parse().unwrap(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
            true,
        )
        .await
        .unwrap();

    // Produce a genuine partial snapshot with all segment data, as if the receiver held none.
    let stream_temp = Builder::new()
        .prefix("test_snapshot_stream")
        .tempdir()
        .unwrap();
    let stream = source
        .stream_shard_snapshot(0, Some(SnapshotManifest::default()), stream_temp.path())
        .await
        .unwrap();
    let request = actix_web::test::TestRequest::default().to_http_request();
    let body = actix_web::body::to_bytes(stream.respond_to(&request).into_body())
        .await
        .unwrap();
    let partial_snapshot_path = stream_temp.path().join("partial.snapshot");
    fs_err::write(&partial_snapshot_path, body).unwrap();

    // The receiving peer only holds shard 0. Shard 1 lives on another peer.
    let target_snapshots = Builder::new()
        .prefix("test_target_snapshots")
        .tempdir()
        .unwrap();
    let target_dir = Builder::new()
        .prefix("test_target_collection")
        .tempdir()
        .unwrap();
    let target_config = CollectionConfigInternal {
        params: CollectionParams {
            vectors: VectorsConfig::Single(VectorParamsBuilder::new(4, Distance::Dot).build()),
            ..CollectionParams::empty()
        },
        optimizer_config: TEST_OPTIMIZERS_CONFIG.clone(),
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
        rescoring_strategy: collection::config::RescoringStrategy::Auto,
    };
    let distribution = CollectionShardDistribution {
        shards: AHashMap::from([(0, HashSet::from([0])), (1, HashSet::from([1]))]),
    };
    let target = Collection::new(
        "test-target".to_string(),
        0,
        target_dir.path(),
        target_snapshots.path(),
        &target_config,
        Arc::new(SharedStorageConfig {
            node_type: NodeType::Normal,
            ..Default::default()
        }),
        distribution,
        None,
        ChannelService::new(REST_PORT, false, InternalApiKey::none()),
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
    target
        .set_shard_replica_state(0, 0, ReplicaState::Active, None)
        .await
        .unwrap();

    let restore_temp = Builder::new().prefix("test_restore").tempdir().unwrap();
    target
        .restore_shard_snapshot(
            0,
            SnapshotData::new_packed_persistent(&partial_snapshot_path),
            RecoveryType::Partial,
            0,
            true,
            restore_temp.path(),
            None,
            cancel::CancellationToken::new(),
        )
        .await
        .unwrap()
        .await
        .unwrap();

    // The recovered shard is usable and the collection schema was refreshed from local shards.
    let replica = target
        .shards_holder()
        .read()
        .await
        .get_shard(0)
        .cloned()
        .unwrap();
    let info = replica.info(true).await.unwrap();
    assert_eq!(info.points_count, Some(100));
    assert_eq!(
        info.payload_schema
            .get(&"number".parse().unwrap())
            .unwrap()
            .data_type,
        PayloadSchemaType::Keyword
    );
    assert!(
        target
            .payload_key_index_schema(&"number".parse().unwrap())
            .is_some()
    );

    target.stop_gracefully().await;
}
