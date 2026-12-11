use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;

use ahash::AHashMap;
use common::ambient;
use common::budget::ResourceBudget;
use segment::types::Distance;
use shard::snapshots::snapshot_data::SnapshotData;
use tempfile::Builder;

use crate::collection::{Collection, RequestShardTransfer};
use crate::config::{CollectionConfigInternal, CollectionParams, WalConfig};
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{NodeType, VectorsConfig};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::replica_set::{AbortShardTransfer, ChangePeerFromState};
use crate::tests::fixtures::TEST_OPTIMIZERS_CONFIG;

pub fn dummy_on_replica_failure() -> ChangePeerFromState {
    Arc::new(move |_peer_id, _shard_id, _from_state| {})
}

pub fn dummy_request_shard_transfer() -> RequestShardTransfer {
    Arc::new(move |_transfer| {})
}

pub fn dummy_abort_shard_transfer() -> AbortShardTransfer {
    Arc::new(|_transfer, _reason| {})
}

fn init_logger() {
    let _ = env_logger::builder().is_test(true).try_init();
}

async fn _test_snapshot_collection(node_type: NodeType) {
    let wal_config = WalConfig {
        wal_capacity_mb: 1,
        wal_segments_ahead: 0,
        wal_retain_closed: 1,
    };

    let collection_params = CollectionParams {
        vectors: VectorsConfig::Single(VectorParamsBuilder::new(4, Distance::Dot).build()),
        shard_number: NonZeroU32::new(4).unwrap(),
        replication_factor: NonZeroU32::new(3).unwrap(),
        write_consistency_factor: NonZeroU32::new(2).unwrap(),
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
    };

    let snapshots_path = Builder::new().prefix("test_snapshots").tempdir().unwrap();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let collection_name = "test".to_string();
    let collection_name_rec = "test_rec".to_string();
    let mut shards = AHashMap::new();
    shards.insert(0, HashSet::from([1]));
    shards.insert(1, HashSet::from([1]));
    shards.insert(2, HashSet::from([10_000])); // remote shard
    shards.insert(3, HashSet::from([1, 20_000, 30_000]));

    let storage_config: SharedStorageConfig = SharedStorageConfig {
        node_type,
        ..Default::default()
    };

    let collection = Collection::new(
        collection_name,
        1,
        collection_dir.path(),
        snapshots_path.path(),
        &config,
        Arc::new(storage_config),
        CollectionShardDistribution { shards },
        None,
        ChannelService::default(),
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

    let snapshots_temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let snapshot_description = collection
        .create_snapshot(snapshots_temp_dir.path(), 0)
        .await
        .unwrap();

    assert_eq!(snapshot_description.checksum.unwrap().len(), 64);

    {
        let recover_dir = Builder::new()
            .prefix("test_collection_rec")
            .tempdir()
            .unwrap();
        let snapshot_data = SnapshotData::new_packed_persistent(
            snapshots_path.path().join(&snapshot_description.name),
        );

        // Do not recover in local mode if some shards are remote
        assert!(
            Collection::restore_snapshot(snapshot_data, recover_dir.path(), 0, false,).is_err(),
        );
    }

    let recover_dir = Builder::new()
        .prefix("test_collection_rec")
        .tempdir()
        .unwrap();
    let snapshot_data =
        SnapshotData::new_packed_persistent(snapshots_path.path().join(&snapshot_description.name));
    if let Err(err) = Collection::restore_snapshot(snapshot_data, recover_dir.path(), 0, true) {
        panic!("Failed to restore snapshot: {err}")
    }

    let recovered_collection = Collection::load(
        collection_name_rec,
        1,
        recover_dir.path(),
        snapshots_path.path(),
        Default::default(),
        ChannelService::default(),
        dummy_on_replica_failure(),
        dummy_request_shard_transfer(),
        dummy_abort_shard_transfer(),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await;

    {
        let shards_holder = &recovered_collection.shards_holder.read().await;

        let replica_ser_0 = shards_holder.get_shard(0).unwrap();
        assert!(replica_ser_0.is_local().await);
        let replica_ser_1 = shards_holder.get_shard(1).unwrap();
        assert!(replica_ser_1.is_local().await);
        let replica_ser_2 = shards_holder.get_shard(2).unwrap();
        assert!(!replica_ser_2.is_local().await);
        assert_eq!(replica_ser_2.peers().len(), 1);

        let replica_ser_3 = shards_holder.get_shard(3).unwrap();

        assert!(replica_ser_3.is_local().await);
        assert_eq!(replica_ser_3.peers().len(), 3); // 2 remotes + 1 local
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_collection_normal() {
    let _scope = ambient::async_test_guard();
    init_logger();
    _test_snapshot_collection(NodeType::Normal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_collection_listener() {
    let _scope = ambient::async_test_guard();
    init_logger();
    _test_snapshot_collection(NodeType::Listener).await;
}

/// Snapshot archives must not materialize long all-zero runs from preallocated storage files.
///
/// Before this was fixed, extending a snapshot-included gridstore page with dense zeros made the
/// archive as large as the zeros themselves. On the CI tmpfs that doubles the collection's disk
/// usage while a background snapshot runs, which is what exhausted the mount in
/// `model_testing::tests::harness_no_optimizer_snapshots`.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_archive_does_not_materialize_zero_pages() {
    use std::io::{Seek as _, SeekFrom, Write as _};
    use std::os::unix::fs::MetadataExt as _;

    use fs_err as fs;

    use crate::operations::point_ops::WriteOrdering;
    use crate::shards::replica_set::replica_set_state::ReplicaState;
    use crate::tests::fixtures::{create_collection_config, upsert_operation};

    fn find_gridstore_page(dir: &std::path::Path) -> Option<std::path::PathBuf> {
        for entry in fs::read_dir(dir).ok()? {
            let path = entry.ok()?.path();
            if path.is_dir() {
                if let Some(page) = find_gridstore_page(&path) {
                    return Some(page);
                }
            } else if path.file_name().is_some_and(|name| name == "page_0.dat") {
                return Some(path);
            }
        }
        None
    }

    let _scope = ambient::async_test_guard();
    init_logger();

    let config = create_collection_config();
    let snapshots_path = Builder::new().prefix("test_snapshots").tempdir().unwrap();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let this_peer_id = 1;

    let collection = Collection::new(
        "test".to_string(),
        this_peer_id,
        collection_dir.path(),
        snapshots_path.path(),
        &config,
        Arc::new(SharedStorageConfig::default()),
        CollectionShardDistribution::all_local(
            Some(config.params.shard_number.into()),
            this_peer_id,
        ),
        None,
        ChannelService::default(),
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

    collection
        .set_shard_replica_state(0, this_peer_id, ReplicaState::Active, None)
        .await
        .unwrap();
    collection
        .update_from_client_simple(upsert_operation(), true, None, WriteOrdering::default())
        .await
        .unwrap();

    let page = find_gridstore_page(&collection_dir.path().join("0").join("segments"))
        .expect("collection has no gridstore page to extend");
    let page_len = fs::metadata(&page).unwrap().len();
    let zero_len: u64 = 8 * 1024 * 1024;
    let mut file = fs::OpenOptions::new().write(true).open(&page).unwrap();
    file.seek(SeekFrom::Start(page_len)).unwrap();
    let zeros = vec![0_u8; 64 * 1024];
    let mut remaining = zero_len;
    while remaining > 0 {
        let chunk = remaining.min(zeros.len() as u64) as usize;
        file.write_all(&zeros[..chunk]).unwrap();
        remaining -= chunk as u64;
    }
    file.sync_all().unwrap();
    drop(file);

    let temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let description = collection
        .create_snapshot(temp_dir.path(), this_peer_id)
        .await
        .unwrap();

    let archive = snapshots_path.path().join(&description.name);
    let metadata = fs::metadata(&archive).unwrap();
    assert!(
        metadata.len() > zero_len,
        "snapshot archive does not contain the appended zero region: {} <= {zero_len}",
        metadata.len(),
    );

    let physical = metadata.blocks() * 512;
    assert!(
        physical < zero_len / 4,
        "snapshot archive materialized the zero pages: {physical} physical bytes for a \
         {zero_len}-byte zero run (archive length {})",
        metadata.len(),
    );
}
