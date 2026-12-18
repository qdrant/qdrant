use std::collections::HashSet;
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;

use ahash::AHashMap;
use common::ambient;
use common::budget::ResourceBudget;
use segment::types::{Distance, ShardKey};
use shard::files::{generations_path, snapshot_generations_path};
use shard::generations::ShardGenerations;
use shard::snapshots::snapshot_data::SnapshotData;
use tempfile::Builder;

use crate::collection::{Collection, RequestShardTransfer};
use crate::config::{CollectionConfigInternal, CollectionParams, ShardingMethod, WalConfig};
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{CollectionError, NodeType, VectorsConfig};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::replica_set::{AbortShardTransfer, ChangePeerFromState};
use crate::shards::shard_config::{ShardConfig, ShardType};
use crate::shards::shard_holder::SHARD_KEY_MAPPING_FILE;
use crate::shards::shard_holder::shard_mapping::ShardKeyMapping;
use crate::shards::shard_path;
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

fn read_generations(shard_path: &Path) -> ShardGenerations {
    common::fs::read_json(&generations_path(shard_path)).unwrap()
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
        rescoring_strategy: crate::config::RescoringStrategy::Auto,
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

    // Restored local shards copy the source's generations and add one of their own, remote ones
    // have none
    for shard_id in [0, 1, 3] {
        let source = read_generations(&shard_path(collection_dir.path(), shard_id));
        let restored = read_generations(&shard_path(recover_dir.path(), shard_id));
        let (last, previous) = restored.as_slice().split_last().unwrap();
        assert_eq!(previous, source.visible(last.start).as_slice());
        assert!(source.as_slice().iter().all(|other| other.id != last.id));
        assert!(!snapshot_generations_path(&shard_path(recover_dir.path(), shard_id)).exists());
    }
    assert!(!generations_path(&shard_path(recover_dir.path(), 2)).exists());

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

/// Write an unpacked snapshot with the given shard config, containing only shard 0
fn unpacked_snapshot_with_shard_zero(
    shard_number: NonZeroU32,
    shard_key_mapping: Option<ShardKeyMapping>,
) -> tempfile::TempDir {
    let dir = Builder::new().prefix("test_snapshot").tempdir().unwrap();

    let config = CollectionConfigInternal {
        params: CollectionParams {
            vectors: VectorsConfig::Single(VectorParamsBuilder::new(4, Distance::Dot).build()),
            shard_number,
            sharding_method: shard_key_mapping.as_ref().map(|_| ShardingMethod::Custom),
            ..CollectionParams::empty()
        },
        optimizer_config: TEST_OPTIMIZERS_CONFIG.clone(),
        wal_config: WalConfig::default(),
        hnsw_config: Default::default(),
        quantization_config: Default::default(),
        strict_mode_config: Default::default(),
        uuid: None,
        metadata: None,
        created_at: None,
        rescoring_strategy: crate::config::RescoringStrategy::Auto,
    };
    config.save(dir.path()).unwrap();

    if let Some(shard_key_mapping) = shard_key_mapping {
        common::fs::atomic_save_json(&dir.path().join(SHARD_KEY_MAPPING_FILE), &shard_key_mapping)
            .unwrap();
    }

    // A temporary shard needs no data to restore
    let shard_dir = shard_path(dir.path(), 0);
    fs_err::create_dir_all(&shard_dir).unwrap();
    ShardConfig {
        r#type: ShardType::Temporary,
    }
    .save(&shard_dir)
    .unwrap();

    dir
}

/// Shard initializing flags left in a restore target directory
fn initializing_flags(dir: &Path) -> Vec<String> {
    fs_err::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".initializing"))
        .collect()
}

/// The shard list of a snapshot comes from the archive and can be much longer than the shards it
/// contains. Restoring must reject it before doing work per listed shard, such as creating flags.
#[test]
fn test_restore_snapshot_rejects_missing_shards() {
    init_logger();

    let mut custom_mapping = ShardKeyMapping::default();
    custom_mapping.insert(ShardKey::Number(1), HashSet::from([0, 1]));
    let cases = [
        ("auto, 3 shards", NonZeroU32::new(3).unwrap(), None),
        ("auto, u32::MAX shards", NonZeroU32::MAX, None),
        (
            "custom, mapping lists shard 1",
            NonZeroU32::MIN,
            Some(custom_mapping),
        ),
    ];

    for (name, shard_number, shard_key_mapping) in cases {
        let snapshot_dir = unpacked_snapshot_with_shard_zero(shard_number, shard_key_mapping);
        let target_dir = Builder::new().prefix("test_restore").tempdir().unwrap();

        let result = Collection::restore_snapshot(
            SnapshotData::Unpacked {
                dir: snapshot_dir,
                received_bytes: 0,
            },
            target_dir.path(),
            0,
            false,
        );

        assert!(
            matches!(result, Err(CollectionError::BadInput { .. })),
            "{name}: expected bad input, got {result:?}",
        );
        assert_eq!(
            initializing_flags(target_dir.path()),
            Vec::<String>::new(),
            "{name}: must not create initializing flags",
        );
    }

    // The same snapshot restores fine when the shard list matches its contents
    let snapshot_dir = unpacked_snapshot_with_shard_zero(NonZeroU32::MIN, None);
    let target_dir = Builder::new().prefix("test_restore").tempdir().unwrap();
    Collection::restore_snapshot(
        SnapshotData::Unpacked {
            dir: snapshot_dir,
            received_bytes: 0,
        },
        target_dir.path(),
        0,
        false,
    )
    .unwrap();
    assert_eq!(initializing_flags(target_dir.path()), Vec::<String>::new());
}
