use std::assert_matches;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::{DetailsLevel, TelemetryDetail};
use strum::IntoEnumIterator;
use tempfile::Builder;
use tokio::runtime::Handle;
use tokio::sync::RwLock;

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::types::CollectionError;
use crate::shards::local_shard::LocalShard;
use crate::tests::fixtures::*;

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)] // required for creating the synthetic lock test situation
async fn test_shard_telemetry() {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let mut config = create_collection_config();
    // A flush would keep the segment holder locked while it waits for a segment we lock below
    config.optimizer_config.flush_interval_sec = 3600;

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Validate for all details levels because the implementations are different
    for detail_level in DetailsLevel::iter() {
        let details = TelemetryDetail::new(detail_level, false);

        let telemetry = shard
            .get_telemetry_data(details, Duration::from_millis(10))
            .await
            .unwrap();
        assert_eq!(telemetry.num_points, Some(0));

        // test that it timeouts if the segment_holder lock can't be acquired
        let segments = shard.segments();
        let write_segment_holder_guard = segments.write();
        let telemetry = shard
            .get_telemetry_data(details, Duration::from_millis(10))
            .await;
        assert_matches!(telemetry, Err(CollectionError::Timeout { .. }));

        drop(write_segment_holder_guard);
        let telemetry = shard
            .get_telemetry_data(details, Duration::from_millis(10))
            .await
            .unwrap();
        assert_eq!(telemetry.num_points, Some(0));
        assert!(telemetry.history.is_some());
    }

    // The history times out on a segment lock too, instead of blocking
    shard.history(Duration::from_millis(10)).await.unwrap();

    let segments = shard.segments();
    let segment = segments
        .read()
        .iter()
        .map(|(_, segment)| segment.clone())
        .next()
        .unwrap();
    let write_segment_guard = segment.get().write();
    let history = shard.history(Duration::from_millis(10)).await;
    assert_matches!(history, Err(CollectionError::Timeout { .. }));

    // So does the telemetry, and it doesn't keep the segment holder locked while waiting: a
    // pending writer on the holder would block searches
    for detail_level in [DetailsLevel::Level3, DetailsLevel::Level4] {
        let details = TelemetryDetail::new(detail_level, false);
        let telemetry = shard.get_telemetry_data(details, Duration::from_secs(1));
        let segments = shard.segments().clone();
        let write_segment_holder = tokio::task::spawn_blocking(move || {
            std::thread::sleep(Duration::from_millis(200));
            let start = Instant::now();
            drop(segments.write());
            start.elapsed()
        });
        let (telemetry, holder_wait) = tokio::join!(telemetry, write_segment_holder);
        assert_matches!(telemetry, Err(CollectionError::Timeout { .. }));
        assert!(holder_wait.unwrap() < Duration::from_millis(500));
    }
    drop(write_segment_guard);
}
