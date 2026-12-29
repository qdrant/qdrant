use std::sync::Arc;

use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use futures::FutureExt as _;
use segment::types::StrictModeConfig;
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;
use tokio::sync::RwLock;

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::CollectionConfigInternal;
use crate::shards::local_shard::LocalShard;
use crate::shards::shard_trait::ShardOperation as _;
use crate::tests::fixtures::{create_collection_config, init_test_feature_flags};

/// Strict mode with the same read and write limit per minute
fn strict_mode(limit: usize) -> StrictModeConfig {
    StrictModeConfig {
        enabled: Some(true),
        read_rate_limit: Some(limit),
        write_rate_limit: Some(limit),
        ..Default::default()
    }
}

async fn shard_with_limit(
    limit: usize,
) -> (
    LocalShard,
    Arc<RwLock<CollectionConfigInternal>>,
    [TempDir; 2],
) {
    init_test_feature_flags();

    let collection_dir = Builder::new().prefix("rate_limiter").tempdir().unwrap();
    let schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema = Arc::new(
        SaveOnDisk::load_or_init_default(schema_dir.path().join("payload-schema.json")).unwrap(),
    );

    let mut config = create_collection_config();
    config.strict_mode_config = Some(strict_mode(limit));
    let optimizer_config = config.optimizer_config.clone();
    let config = Arc::new(RwLock::new(config));

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        collection_dir.path(),
        Arc::clone(&config),
        Arc::new(Default::default()),
        payload_index_schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        optimizer_config,
    )
    .await
    .unwrap();

    (shard, config, [collection_dir, schema_dir])
}

/// The limit changes while a write estimates its cost, so it must not bring back the old limit
#[tokio::test(flavor = "multi_thread")]
async fn test_write_rate_limit_changed_during_cost_estimation() {
    let _scope = ambient::async_test_guard();
    let (shard, config, _dirs) = shard_with_limit(2).await;

    async {
        let slow_write = shard
            .check_write_rate_limiter(async || {
                config.write().await.strict_mode_config = Some(strict_mode(1));
                // Uses up the whole budget of the new limit
                shard.check_write_rate_limiter(async || 1).await.unwrap();
                1
            })
            .await;
        assert!(slow_write.is_err(), "slow write got a budget of its own");

        let next_write = shard.check_write_rate_limiter(async || 1).await;
        assert!(next_write.is_err(), "the used up budget was reset");
    }
    .measured(AmbientContext::new())
    .await;

    shard.stop_gracefully().await;
}

/// Like the write test, for a limit that changes while the cost of a read is computed
#[tokio::test(flavor = "multi_thread")]
async fn test_read_rate_limit_changed_during_cost_estimation() {
    let _scope = ambient::async_test_guard();
    let (shard, config, _dirs) = shard_with_limit(2).await;

    async {
        let slow_read = shard
            .check_read_rate_limiter("test", || {
                config.try_write().unwrap().strict_mode_config = Some(strict_mode(1));
                // Uses up the whole budget of the new limit
                shard
                    .check_read_rate_limiter("test", || 1)
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                1
            })
            .await;
        assert!(slow_read.is_err(), "slow read got a budget of its own");

        let next_read = shard.check_read_rate_limiter("test", || 1).await;
        assert!(next_read.is_err(), "the used up budget was reset");
    }
    .measured(AmbientContext::new())
    .await;

    shard.stop_gracefully().await;
}
