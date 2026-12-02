use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::ambient;
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::{DetailsLevel, TelemetryDetail};
use fs_err as fs;
use segment::pending_changes::PersistedProxyChanges;
use shard::files::lineage_path;
use shard::lineage::LineageKind;
use shard::payload_index_schema::PayloadIndexSchema;
use tempfile::Builder;
use tokio::runtime::Handle;
use tokio::sync::RwLock;

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::CollectionConfigInternal;
use crate::shards::local_shard::LocalShard;
use crate::shards::shard_trait::ShardOperation as _;
use crate::tests::fixtures::create_collection_config;

async fn load_shard(
    shard_path: &Path,
    config: &CollectionConfigInternal,
    payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
) -> LocalShard {
    LocalShard::load(
        0,
        "test".to_string(),
        shard_path,
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
    )
    .await
    .unwrap()
}

/// The lineage id is created with a new shard, kept across reloads, and created on load for
/// a shard that has none (e.g. created by an older version).
#[tokio::test(flavor = "multi_thread")]
async fn test_shard_lineage_lifecycle() {
    let _scope = ambient::async_test_guard();

    let shard_dir = Builder::new().prefix("shard_lineage").tempdir().unwrap();
    let shard_path = shard_dir.path();
    let config = create_collection_config();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema = Arc::new(
        SaveOnDisk::load_or_init_default(
            payload_index_schema_dir.path().join("payload-schema.json"),
        )
        .unwrap(),
    );

    // A new shard gets its own lineage, persisted on disk
    let shard = LocalShard::build(
        0,
        "test".to_string(),
        shard_path,
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let built = shard.lineage();
    assert_eq!(built.kind, LineageKind::Own);
    assert!(lineage_path(shard_path).exists());

    // The snapshot manifest carries the lineage id
    let manifest = shard.snapshot_manifest().await.unwrap();
    assert_eq!(manifest.lineage_id(), Some(built.id));

    // So does the shard telemetry, at the lowest details level
    let telemetry = shard
        .get_telemetry_data(
            TelemetryDetail::new(DetailsLevel::Level0, false),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    assert_eq!(telemetry.lineage_id, Some(built.id));
    shard.stop_gracefully().await;

    // Restart keeps the lineage
    let shard = load_shard(shard_path, &config, payload_index_schema.clone()).await;
    assert_eq!(shard.lineage(), built);
    shard.stop_gracefully().await;

    // A shard without a lineage file gets a new one on load
    fs::remove_file(lineage_path(shard_path)).unwrap();
    let shard = load_shard(shard_path, &config, payload_index_schema.clone()).await;
    let created = shard.lineage();
    assert_eq!(created.kind, LineageKind::Own);
    assert_ne!(created.id, built.id);
    assert!(lineage_path(shard_path).exists());
    shard.stop_gracefully().await;

    // Clearing shard data removes the lineage too
    LocalShard::clear(shard_path).await.unwrap();
    assert!(!lineage_path(shard_path).exists());
}
