use std::collections::HashSet;
use std::io::Read as _;
use std::sync::Arc;
use std::time::Duration;

use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::tar_ext;
use fs_err::File;
use segment::data_types::vectors::VectorStructInternal;
use segment::entry::ReadSegmentEntry as _;
use segment::segment::SEGMENT_STATE_FILE;
use segment::types::SnapshotFormat;
use shard::files::{NEWEST_CLOCKS_PATH, SEGMENT_MANIFEST_FILE, SEGMENTS_PATH, WAL_PATH};
use shard::fixtures::{build_segment_1, build_segment_2};
use shard::locked_segment::LockedSegment;
use shard::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted,
};
use shard::operations::{ClockTag, CollectionUpdateOperations, OperationWithClockTag};
use shard::payload_index_schema::PayloadIndexSchema;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::segment_holder::{FlushMode, SegmentHolder, TmpSegmentAbsorbLimits};
use shard::segment_manifest::{SegmentManifestState, SegmentsManifest};
use tempfile::Builder;
use tokio::runtime::Handle;
use tokio::sync::RwLock;

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::shards::local_shard::LocalShard;
use crate::shards::local_shard::snapshot::{proxy_all_segments_and_apply, snapshot_all_segments};
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::tests::fixtures::{
    create_collection_config, delete_point_operation, init_test_feature_flags,
};
use crate::update_workers::UpdateWorkers;
use crate::update_workers::flush_workers::wal_ack_version;

#[test]
fn test_snapshot_all() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment1 = build_segment_1(dir.path());
    let segment2 = build_segment_2(dir.path());

    let mut holder = SegmentHolder::default();

    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);
    assert_ne!(sid1, sid2);

    let holder = LockedSegmentHolder::new(holder);

    let before_ids = holder
        .read()
        .iter()
        .map(|(id, _)| id)
        .collect::<HashSet<_>>();

    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let snapshot_file = Builder::new().suffix(".snapshot.tar").tempfile().unwrap();
    let tar = tar_ext::BuilderExt::new_seekable_owned(File::create(snapshot_file.path()).unwrap());

    let payload_schema_file = dir.path().join("payload.schema");
    let schema: Arc<SaveOnDisk<PayloadIndexSchema>> =
        Arc::new(SaveOnDisk::load_or_init_default(payload_schema_file).unwrap());

    snapshot_all_segments(
        holder.clone(),
        segments_dir.path(),
        None,
        schema,
        None,
        temp_dir.path(),
        &tar,
        SnapshotFormat::Regular,
        None,
        None,
        TmpSegmentAbsorbLimits::DISABLED,
    )
    .unwrap();

    let after_ids = holder
        .read()
        .iter()
        .map(|(id, _)| id)
        .collect::<HashSet<_>>();

    assert_eq!(
        before_ids, after_ids,
        "segment holder IDs before and after snapshotting must be equal",
    );

    let mut tar = tar::Archive::new(File::open(snapshot_file.path()).unwrap());
    let archive_count = tar.entries_with_seek().unwrap().count();
    // one archive produced per concrete segment in the SegmentHolder
    assert_eq!(archive_count, 2);
}

/// A failed flush must fail the snapshot, but still unproxy all segments. Otherwise the proxies
/// stay installed, every later write goes into the temporary segment, and the optimizers, which
/// skip proxy segments, can't clean it up.
#[test]
fn test_snapshot_flush_error_still_unproxies_segments() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment1 = build_segment_1(dir.path());
    let segment2 = build_segment_2(dir.path());

    // Make flushing segment 1 fail: its state file is atomically replaced on flush, which fails
    // when a non-empty directory is in its place
    let state_path = segment1.segment_path.join(SEGMENT_STATE_FILE);
    fs_err::remove_file(&state_path).unwrap();
    fs_err::create_dir(&state_path).unwrap();
    File::create(state_path.join("blocker")).unwrap();

    let mut holder = SegmentHolder::default();
    holder.add_new(segment1);
    holder.add_new(segment2);
    let holder = LockedSegmentHolder::new(holder);

    let before_ids = holder
        .read()
        .iter()
        .map(|(id, _)| id)
        .collect::<HashSet<_>>();

    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let payload_schema_file = dir.path().join("payload.schema");
    let schema: Arc<SaveOnDisk<PayloadIndexSchema>> =
        Arc::new(SaveOnDisk::load_or_init_default(payload_schema_file).unwrap());

    let mut applied = 0;
    let result = proxy_all_segments_and_apply(
        holder.clone(),
        None,
        segments_dir.path(),
        None,
        schema,
        None,
        TmpSegmentAbsorbLimits::DISABLED,
        |_segment| {
            applied += 1;
            Ok(())
        },
    );

    assert!(result.is_err(), "a failed flush must fail the snapshot");
    assert_eq!(applied, 0, "nothing may be snapshotted without the flush");

    let segments = holder.read();
    for (segment_id, segment) in segments.iter() {
        match segment {
            LockedSegment::Original(_) => {}
            LockedSegment::Proxy(_) => panic!("segment {segment_id} must not stay proxied"),
        }
    }
    let after_ids = segments.iter().map(|(id, _)| id).collect::<HashSet<_>>();
    assert_eq!(
        before_ids, after_ids,
        "segment holder IDs before and after the failed snapshot must be equal",
    );
}

/// With the `write_segment_manifest` flag enabled, a shard snapshot includes the segment manifest
/// (`segments_manifest.json`, next to the `segments/` directory) listing every snapshotted segment
/// as `active`.
#[test]
fn test_snapshot_includes_segment_manifest() {
    init_test_feature_flags();

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment1 = build_segment_1(dir.path());
    let segment2 = build_segment_2(dir.path());

    let expected_uuids = [segment1.segment_uuid(), segment2.segment_uuid()]
        .into_iter()
        .collect::<HashSet<_>>();

    // The manifest is written to `<shard>/segments_manifest.json`, next to the `segments/`
    // directory, so that directory must exist for the segments themselves.
    fs_err::create_dir_all(dir.path().join(SEGMENTS_PATH)).unwrap();

    let mut holder = SegmentHolder::builder();
    holder.add_new(segment1);
    holder.add_new(segment2);
    let holder = holder.build(dir.path()).unwrap();

    let holder = LockedSegmentHolder::new(holder);

    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let snapshot_file = Builder::new().suffix(".snapshot.tar").tempfile().unwrap();
    let tar = tar_ext::BuilderExt::new_seekable_owned(File::create(snapshot_file.path()).unwrap());

    let payload_schema_file = dir.path().join("payload.schema");
    let schema: Arc<SaveOnDisk<PayloadIndexSchema>> =
        Arc::new(SaveOnDisk::load_or_init_default(payload_schema_file).unwrap());

    // Write the segment manifest next to `segments/` at the snapshot root, mirroring how the local
    // shard snapshot is produced.
    let segment_manifest = holder
        .read()
        .segment_manifest_for_snapshot()
        .expect("manifest must be present when flag is enabled");
    let segment_manifest_json = serde_json::to_vec(&segment_manifest).unwrap();
    tar.blocking_append_data(
        &segment_manifest_json,
        std::path::Path::new(SEGMENT_MANIFEST_FILE),
    )
    .unwrap();

    snapshot_all_segments(
        holder.clone(),
        segments_dir.path(),
        None,
        schema,
        None,
        temp_dir.path(),
        // Descend into `segments/`, mirroring how the local shard snapshot is produced.
        &tar.descend(std::path::Path::new(SEGMENTS_PATH)).unwrap(),
        SnapshotFormat::Regular,
        None,
        None,
        TmpSegmentAbsorbLimits::DISABLED,
    )
    .unwrap();

    // The manifest sits at the snapshot root, next to (not inside) `segments/`.
    let manifest_entry_path = SEGMENT_MANIFEST_FILE.to_string();

    let mut tar = tar::Archive::new(File::open(snapshot_file.path()).unwrap());
    let mut manifest_bytes = None;
    for entry in tar.entries_with_seek().unwrap() {
        let mut entry = entry.unwrap();
        let path = entry.path().unwrap().to_string_lossy().into_owned();
        if path == manifest_entry_path {
            let mut buf = Vec::new();
            entry.read_to_end(&mut buf).unwrap();
            manifest_bytes = Some(buf);
        }
    }

    let manifest_bytes =
        manifest_bytes.expect("snapshot must contain segments_manifest.json when flag is enabled");
    let manifest: SegmentsManifest = serde_json::from_slice(&manifest_bytes).unwrap();

    let manifest_uuids = manifest
        .iter()
        .map(|(uuid, _)| *uuid)
        .collect::<HashSet<_>>();
    assert_eq!(
        manifest_uuids, expected_uuids,
        "manifest must list exactly the snapshotted segments",
    );
    for (_uuid, state) in manifest.iter() {
        assert_eq!(*state, SegmentManifestState::Active);
    }
}

/// A snapshot that includes the WAL pins the WAL acknowledge before it copies the segment files,
/// and holds that pin until the WAL is archived. Operations applied in between are persisted by
/// the proxies — into their pending changes logs while installed, into the wrapped segments once
/// unproxied — so a flush pass reports them durable and would otherwise have them acknowledged
/// away. The copied segment files predate them, so they only survive in the archived WAL: the pin
/// is what keeps them there.
///
/// This pins exactly as [`LocalShard::get_snapshot_creator`] does, then checks the version the
/// flush worker would acknowledge.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_snapshot_pin_keeps_changes_made_during_copy_replayable() {
    init_test_feature_flags();

    let collection_dir = Builder::new().prefix("wal_snapshot_pin").tempdir().unwrap();
    let config = create_collection_config();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema = Arc::new(
        SaveOnDisk::load_or_init_default(
            payload_index_schema_dir.path().join("payload-schema.json"),
        )
        .unwrap(),
    );

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Keep flushing and WAL acknowledging under the test's control
    shard.stop_flush_worker().await;

    let ctx = AmbientContext::new();

    // Insert points; WAL indices: fake operation at 0, then one entry per upsert (1..=total)
    let total_points = 10u64;
    for i in 0..total_points {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::clone(&ctx))
            .await
            .unwrap();
    }

    // Pin the WAL acknowledge exactly as a WAL-including snapshot does, before the segment files
    // would be copied
    let wal_ack_pins = shard.update_handler.lock().await.wal_ack_pins.clone();
    let wal_first_index = shard.wal.wal.lock().await.first_index();
    let pin = wal_ack_pins.pin(wal_first_index);

    // A change that lands while the snapshot runs, and is made durable by a flush
    let delete_op_num = total_points + 1;
    shard
        .update(delete_point_operation(3).into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();
    let confirmed = shard
        .segments()
        .read()
        .flush_all(FlushMode::Sync, true)
        .unwrap();
    assert!(
        confirmed >= delete_op_num,
        "the delete must be durable ({confirmed} >= {delete_op_num}), or this proves nothing",
    );

    // While the pin is held the delete must stay in the WAL, however durable it is
    let acknowledged = wal_ack_version(confirmed, &wal_ack_pins);
    assert!(
        acknowledged.is_none_or(|acknowledged| acknowledged < delete_op_num),
        "the snapshot copied the segment files before the delete at {delete_op_num}, but the WAL \
         would be acknowledged at {acknowledged:?}, so a WAL copied afterwards cannot replay it",
    );

    // Releasing the pin, as the snapshot does once the WAL is archived, lifts the hold
    drop(pin);
    assert_eq!(
        wal_ack_version(confirmed, &wal_ack_pins),
        Some(confirmed),
        "releasing the snapshot's pin must let the acknowledge catch up",
    );
}

/// A WAL acknowledge pin at index 0 makes `wal_ack_version` return `None`, so a flush pass
/// acknowledges nothing at all. It must still persist the clock maps, which are durable state of
/// their own: the pin a WAL-including snapshot takes is `wal.first_index()`, which is 0 on a shard
/// that never acknowledged, and it is held for the entire snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_ack_pin_at_zero_does_not_suppress_clock_persistence() {
    init_test_feature_flags();

    let collection_dir = Builder::new()
        .prefix("wal_ack_pin_clocks")
        .tempdir()
        .unwrap();
    let config = create_collection_config();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema = Arc::new(
        SaveOnDisk::load_or_init_default(
            payload_index_schema_dir.path().join("payload-schema.json"),
        )
        .unwrap(),
    );

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    shard.stop_flush_worker().await;

    let ctx = AmbientContext::new();
    let upsert = |id: u64, tick: u64| {
        let point = PointStructPersisted {
            id: id.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        OperationWithClockTag::new(op, Some(ClockTag::new(1, 0, tick)))
    };

    shard
        .update(upsert(1, 1), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let shard_path = shard.path.clone();
    let newest_clocks = shard_path.join(NEWEST_CLOCKS_PATH);
    assert!(
        !newest_clocks.exists(),
        "clocks must not be persisted yet, or this proves nothing",
    );

    let (segments, wal, wal_ack_pins, clocks, applied_seq_handler) = {
        let update_handler = shard.update_handler.lock().await;
        (
            shard.segments().clone(),
            shard.wal.wal.clone(),
            update_handler.wal_ack_pins.clone(),
            update_handler.clocks.clone(),
            shard.applied_seq_handler.clone(),
        )
    };

    let flush_pass = || {
        let segments = segments.clone();
        let wal = wal.clone();
        let wal_ack_pins = wal_ack_pins.clone();
        let clocks = clocks.clone();
        let shard_path = shard_path.clone();
        let applied_seq_handler = applied_seq_handler.clone();
        tokio::task::spawn_blocking(move || {
            UpdateWorkers::flush_worker_internal(
                segments,
                wal,
                wal_ack_pins,
                clocks,
                shard_path,
                applied_seq_handler,
            )
        })
    };

    // Pin exactly as a WAL-including snapshot does on a shard that never acknowledged
    let wal_first_index = wal.lock().await.first_index();
    assert_eq!(
        wal_first_index, 0,
        "setup must reproduce the pin-at-zero case",
    );
    let pin = wal_ack_pins.pin(wal_first_index);
    flush_pass().await.unwrap();
    let clocks_stored_while_pinned = newest_clocks.exists();

    // Same flush pass, same pending clock change, only the pin released
    drop(pin);
    shard
        .update(upsert(2, 2), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();
    flush_pass().await.unwrap();

    assert!(
        newest_clocks.exists(),
        "control: without a pin the flush worker must persist the clock maps",
    );
    assert!(
        clocks_stored_while_pinned,
        "a WAL acknowledge pin must hold back the acknowledge only, not clock persistence",
    );
}

/// A flush pass must respect a WAL acknowledge pin taken while it runs.
///
/// Snapshots and queue proxy shards take their pin under the WAL lock. The flush pass used to read
/// the pins before taking the WAL lock to acknowledge, so a pin taken in between was ignored and
/// the WAL was acknowledged past it.
#[tokio::test(flavor = "multi_thread")]
async fn test_flush_pass_respects_wal_ack_pin_taken_while_it_runs() {
    /// How long to give the flush pass to reach the next lock.
    const WAIT: Duration = Duration::from_millis(100);

    init_test_feature_flags();

    let collection_dir = Builder::new().prefix("wal_ack_pin_race").tempdir().unwrap();
    let config = create_collection_config();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema = Arc::new(
        SaveOnDisk::load_or_init_default(
            payload_index_schema_dir.path().join("payload-schema.json"),
        )
        .unwrap(),
    );

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Keep flushing and WAL acknowledging under the test's control
    shard.stop_flush_worker().await;

    let ctx = AmbientContext::new();
    let upsert_points = async |ids: std::ops::Range<u64>| {
        for id in ids {
            let point = PointStructPersisted {
                id: id.into(),
                vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
                payload: None,
            };
            let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::PointsList(vec![point]),
            ));
            shard
                .update(op.into(), WaitUntil::Visible, None)
                .measured(AmbientContext::clone(&ctx))
                .await
                .unwrap();
        }
    };

    let (segments, wal, wal_ack_pins, clocks, applied_seq_handler) = {
        let update_handler = shard.update_handler.lock().await;
        (
            shard.segments().clone(),
            shard.wal.wal.clone(),
            update_handler.wal_ack_pins.clone(),
            update_handler.clocks.clone(),
            shard.applied_seq_handler.clone(),
        )
    };
    let shard_path = shard.path.clone();

    let flush_pass = {
        let segments = segments.clone();
        let wal = wal.clone();
        let wal_ack_pins = wal_ack_pins.clone();
        move || {
            let segments = segments.clone();
            let wal = wal.clone();
            let wal_ack_pins = wal_ack_pins.clone();
            let clocks = clocks.clone();
            let shard_path = shard_path.clone();
            let applied_seq_handler = applied_seq_handler.clone();
            std::thread::spawn(move || {
                UpdateWorkers::flush_worker_internal(
                    segments,
                    wal,
                    wal_ack_pins,
                    clocks,
                    shard_path,
                    applied_seq_handler,
                )
            })
        }
    };

    // Acknowledge a first batch, so the WAL doesn't start at 0
    upsert_points(0..10).await;
    segments.read().flush_all(FlushMode::Sync, true).unwrap();
    flush_pass().join().unwrap();

    // A second batch that the next flush pass wants to acknowledge
    upsert_points(10..20).await;
    segments.read().flush_all(FlushMode::Sync, true).unwrap();

    let (pinned_version, first_index_after_pass) = tokio::task::spawn_blocking({
        let segments = segments.clone();
        let wal = wal.clone();
        let wal_ack_pins = wal_ack_pins.clone();
        let flush_pass = flush_pass.clone();
        move || {
            // Stop the flush pass after it flushed the WAL, before it reads the pins
            let segments_lock = segments.write();
            let pass = flush_pass();
            std::thread::sleep(WAIT);

            // Hold the WAL lock and let the flush pass run up to acknowledging
            let wal_lock = wal.blocking_lock();
            drop(segments_lock);
            std::thread::sleep(WAIT);

            // Pin under the WAL lock, as snapshots and queue proxy shards do
            let pinned_version = wal_lock.first_index();
            let pin = wal_ack_pins.pin(pinned_version);
            drop(wal_lock);

            pass.join().unwrap();
            let first_index_after_pass = wal.blocking_lock().first_index();
            drop(pin);

            (pinned_version, first_index_after_pass)
        }
    })
    .await
    .unwrap();

    assert!(
        pinned_version > 0,
        "the first batch must be acknowledged, or this proves nothing",
    );
    assert!(
        first_index_after_pass <= pinned_version,
        "WAL was acknowledged to {first_index_after_pass}, past the pin at {pinned_version}",
    );

    // Without the pin, the same flush pass does acknowledge past it
    flush_pass().join().unwrap();
    let first_index = wal.lock().await.first_index();
    assert!(
        first_index > pinned_version,
        "control: without the pin the WAL must be acknowledged past {pinned_version}, but is at {first_index}",
    );
}

/// WAL snapshots must skip temporary segment files (`tmp-*`) created by the WAL's background
/// segment creator thread. Those files can be renamed out from under `snapshot_wal` even while
/// `wal_guard` is held, and are never valid WAL segments (`Wal::open` deletes any `tmp-*` files).
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_wal_skips_temporary_segment_files() {
    init_test_feature_flags();

    let collection_dir = Builder::new().prefix("wal_snapshot_tmp").tempdir().unwrap();
    let config = create_collection_config();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema = Arc::new(
        SaveOnDisk::load_or_init_default(
            payload_index_schema_dir.path().join("payload-schema.json"),
        )
        .unwrap(),
    );

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();
    let point = PointStructPersisted {
        id: 1.into(),
        vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
        payload: None,
    };
    let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(vec![point]),
    ));
    shard
        .update(op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    // Simulate an in-progress `tmp-open-*` file written by `SegmentCreatorV2` in the WAL directory.
    let wal_dir = shard.wal.wal.lock().await.path().to_path_buf();
    let tmp_segment_name = "tmp-open-999";
    fs_err::write(wal_dir.join(tmp_segment_name), b"in-progress wal segment").unwrap();

    let temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    let snapshot_file = Builder::new().suffix(".snapshot.tar").tempfile().unwrap();
    let tar = tar_ext::BuilderExt::new_seekable_owned(File::create(snapshot_file.path()).unwrap());

    shard
        .get_snapshot_creator(temp_dir.path(), &tar, SnapshotFormat::Regular, None, true)
        .await
        .unwrap()
        .await
        .unwrap();
    tar.finish().await.unwrap();

    let mut archive = tar::Archive::new(File::open(snapshot_file.path()).unwrap());
    let wal_entries: Vec<String> = archive
        .entries_with_seek()
        .unwrap()
        .map(|entry| {
            entry
                .unwrap()
                .path()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|entry_path| entry_path.starts_with(&format!("{WAL_PATH}/")))
        .collect();

    assert!(
        wal_entries
            .iter()
            .any(|entry_path| entry_path.starts_with(&format!("{WAL_PATH}/open-"))),
        "snapshot must still archive real WAL segments, got: {wal_entries:?}",
    );
    assert!(
        !wal_entries
            .iter()
            .any(|entry_path| entry_path.ends_with(tmp_segment_name)),
        "snapshot must skip temporary WAL files (`tmp-*`), got: {wal_entries:?}",
    );
    assert!(
        !wal_entries
            .iter()
            .any(|entry_path| entry_path == &format!("{WAL_PATH}/.wal")),
        "snapshot must skip the `.wal` lock file, got: {wal_entries:?}",
    );
}
