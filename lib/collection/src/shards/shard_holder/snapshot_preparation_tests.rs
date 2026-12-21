use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use ahash::AHashMap;
use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use fs_err as fs;
use rstest::rstest;
use segment::types::StrictModeConfig;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::RecoveryType;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::collection::{Collection, RequestShardTransfer};
use crate::operations::types::CollectionError;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::replica_set::{AbortShardTransferCallback, ChangePeerFromState};
use crate::shards::shard_trait::WaitUntil;
use crate::tests::fixtures::{create_collection_config, upsert_operation};

type PreparationHook = (oneshot::Sender<()>, oneshot::Receiver<()>);

static PREPARATION_HOOKS: LazyLock<Mutex<HashMap<PathBuf, PreparationHook>>> =
    LazyLock::new(Mutex::default);

pub(super) async fn pause_preparation(temp_dir: &Path) {
    let hook = PREPARATION_HOOKS.lock().unwrap().remove(temp_dir);

    if let Some((reached, release)) = hook {
        let _ = reached.send(());
        let _ = release.await;
    }
}

#[derive(Clone, Copy)]
enum ShardChange {
    Keep,
    Remove,
    Replace,
    Cancel,
    DropFuture,
}

#[rstest]
#[case::packed(ShardChange::Keep, false)]
#[case::unpacked(ShardChange::Keep, true)]
#[case::removed(ShardChange::Remove, false)]
#[case::replaced(ShardChange::Replace, false)]
#[case::cancelled(ShardChange::Cancel, false)]
#[case::dropped(ShardChange::DropFuture, false)]
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_preparation_releases_shard_holder(
    #[case] change: ShardChange,
    #[case] unpacked: bool,
) {
    let _scope = ambient::async_test_guard();
    let collection_dir = tempfile::tempdir().unwrap();
    let snapshots_dir = tempfile::tempdir().unwrap();
    let temp_dir = tempfile::tempdir().unwrap();
    let config = create_collection_config();
    let distribution = CollectionShardDistribution {
        shards: AHashMap::from([(0, HashSet::from([1]))]),
    };
    let collection = Collection::new(
        "test".to_string(),
        1,
        collection_dir.path(),
        snapshots_dir.path(),
        &config,
        Arc::new(Default::default()),
        distribution,
        None,
        ChannelService::default(),
        ChangePeerFromState::new(|_, _, _| {}),
        RequestShardTransfer::new(|_| {}),
        AbortShardTransferCallback::new(|_, _| {}),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await
    .unwrap();

    let original = collection
        .shards_holder()
        .read()
        .await
        .get_shard(0)
        .cloned()
        .unwrap();
    original
        .update_local(upsert_operation().into(), WaitUntil::Visible, None, false)
        .measured(AmbientContext::new())
        .await
        .unwrap();
    let original_points = original.info(true).await.unwrap().points_count;
    let snapshot = collection
        .create_shard_snapshot(0, temp_dir.path())
        .await
        .unwrap();
    let snapshot_path = snapshots_dir.path().join("shards/0").join(snapshot.name);
    let snapshot_data = if unpacked {
        let snapshot_dir = tempfile::tempdir().unwrap();
        common::tar_unpack::tar_unpack_file(&snapshot_path, snapshot_dir.path()).unwrap();
        SnapshotData::Unpacked(snapshot_dir)
    } else {
        SnapshotData::new_packed_persistent(snapshot_path)
    };
    let cancel = cancel::CancellationToken::new();

    let (reached_tx, reached_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    PREPARATION_HOOKS
        .lock()
        .unwrap()
        .insert(temp_dir.path().to_path_buf(), (reached_tx, release_rx));

    let mut restore = Box::pin(async {
        collection
            .restore_shard_snapshot(
                0,
                snapshot_data,
                RecoveryType::Full,
                1,
                false,
                temp_dir.path(),
                None,
                cancel.clone(),
            )
            .await?
            .await
    });
    tokio::select! {
        result = &mut restore => panic!("restore finished before preparation paused: {result:?}"),
        reached = timeout(Duration::from_secs(10), reached_rx) => reached.unwrap().unwrap(),
    }

    // A real writer and a subsequent reader must finish while preparation is paused.
    let strict_mode = StrictModeConfig {
        enabled: Some(true),
        ..Default::default()
    };
    timeout(
        Duration::from_secs(10),
        collection.update_strict_mode_config(strict_mode),
    )
    .await
    .expect("configuration update blocked during snapshot preparation")
    .unwrap();
    timeout(Duration::from_secs(10), collection.state())
        .await
        .expect("collection reader blocked during snapshot preparation");

    if matches!(change, ShardChange::Remove | ShardChange::Replace) {
        collection
            .shards_holder()
            .write()
            .await
            .drop_and_remove_shard(0)
            .await
            .unwrap();
    }
    if matches!(change, ShardChange::Replace) {
        let replacement = collection
            .create_replica_set(0, None, &[1], None)
            .await
            .unwrap();
        collection
            .shards_holder()
            .write()
            .await
            .add_shards(vec![(0, replacement)], None)
            .await
            .unwrap();
    }

    if matches!(change, ShardChange::DropFuture) {
        drop(restore);

        // Preparation runs in the caller: dropping it must release the paused future.
        assert!(
            release_tx.is_closed(),
            "preparation continued in a detached task"
        );
        assert_eq!(
            original.info(true).await.unwrap().points_count,
            original_points
        );
        collection.stop_gracefully().await;
        return;
    }

    if matches!(change, ShardChange::Cancel) {
        cancel.cancel();
    }

    release_tx.send(()).unwrap();
    let result = timeout(Duration::from_secs(10), restore).await.unwrap();

    match change {
        ShardChange::DropFuture => unreachable!(),
        ShardChange::Keep => {
            result.unwrap();
            assert_eq!(
                original.info(true).await.unwrap().points_count,
                original_points
            );
        }
        ShardChange::Cancel => {
            assert!(matches!(result, Err(CollectionError::Cancelled { .. })));
            assert_eq!(
                original.info(true).await.unwrap().points_count,
                original_points
            );
        }
        ShardChange::Remove => {
            assert!(matches!(result, Err(CollectionError::NotFound { .. })));
            assert!(!collection.shards_holder().read().await.contains_shard(0));
        }
        ShardChange::Replace => {
            assert!(matches!(result, Err(CollectionError::BadRequest { .. })));
            let replacement = collection
                .shards_holder()
                .read()
                .await
                .get_shard(0)
                .cloned()
                .unwrap();
            assert_eq!(replacement.info(true).await.unwrap().points_count, Some(0));
        }
    }

    collection.stop_gracefully().await;
}

type ExtractionHook = (oneshot::Sender<PathBuf>, oneshot::Receiver<()>);

static EXTRACTION_HOOKS: LazyLock<Mutex<HashMap<PathBuf, ExtractionHook>>> =
    LazyLock::new(Mutex::default);

pub(super) fn pause_extraction(snapshot_temp_dir: &Path) {
    let parent = snapshot_temp_dir.parent().unwrap();
    let hook = EXTRACTION_HOOKS.lock().unwrap().remove(parent);

    if let Some((reached, release)) = hook {
        let _ = reached.send(snapshot_temp_dir.to_path_buf());
        if release.blocking_recv().is_ok() {
            // Writing after the caller exits must still be safe: the task owns the directory.
            fs::write(snapshot_temp_dir.join("after-cancellation"), b"test").unwrap();
        }
    }
}

#[rstest]
#[case::drop_future(false)]
#[case::cancel_token(true)]
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_preparation_keeps_temp_dir_until_extraction_finishes(#[case] cancel_token: bool) {
    let _scope = ambient::async_test_guard();
    let temp_dir = tempfile::tempdir().unwrap();
    let snapshot_dir = tempfile::tempdir().unwrap();
    fs::write(snapshot_dir.path().join("data"), b"snapshot").unwrap();
    let cancel = cancel::CancellationToken::new();
    let task_cancel = cancel.clone();
    let temp_path = temp_dir.path().to_path_buf();

    let (reached_tx, reached_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    EXTRACTION_HOOKS
        .lock()
        .unwrap()
        .insert(temp_path.clone(), (reached_tx, release_rx));

    let preparation = tokio::spawn(
        async move {
            super::ShardHolder::prepare_shard_snapshot(
                SnapshotData::Unpacked(snapshot_dir),
                "test",
                0,
                1,
                true,
                &temp_path,
                None,
                task_cancel,
            )
            .await
        }
        .in_current_ambient(),
    );
    let prepared_path = timeout(Duration::from_secs(10), reached_rx)
        .await
        .unwrap()
        .unwrap();

    if cancel_token {
        cancel.cancel();
        let result = timeout(Duration::from_secs(10), preparation)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(CollectionError::Cancelled { .. })));
    } else {
        preparation.abort();
        let error = timeout(Duration::from_secs(10), preparation)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is_cancelled());
    }

    assert!(
        prepared_path.is_dir(),
        "caller deleted the running task's directory"
    );
    assert_eq!(fs::read(prepared_path.join("data")).unwrap(), b"snapshot");

    release_tx.send(()).unwrap();
    timeout(Duration::from_secs(10), async {
        while prepared_path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("temporary directory was not cleaned up after extraction finished");
}
