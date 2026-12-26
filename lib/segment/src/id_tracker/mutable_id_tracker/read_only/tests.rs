use std::io::Write;
use std::sync::Arc;

use common::types::{DeferredBehavior, PointOffsetType};
use common::universal_io::{
    DiskCache, DiskCacheConfig, DiskCacheFs, DiskCacheFsContext, MmapFile, MmapFs, UniversalReadFs,
};
use fs_err as fs;
use tempfile::Builder;

use super::{LiveReloadResult, ReadOnlyAppendableIdTracker, TrackerProbe};
use crate::id_tracker::mutable_id_tracker::MutableIdTracker;
use crate::id_tracker::mutable_id_tracker::change::{
    MAPPING_FRAME_TAG, MappingChange, frame_header_crc, write_entry,
};
use crate::id_tracker::mutable_id_tracker::mappings_storage::mappings_path;
use crate::id_tracker::mutable_id_tracker::update_only::{
    MappingOperation, UpdateOnlyAppendableIdTracker,
};
use crate::id_tracker::mutable_id_tracker::versions_storage::versions_path;
use crate::id_tracker::{IdTracker, IdTrackerRead};
use crate::types::{PointIdType, SeqNumberType};

type ReadOnlyTracker = ReadOnlyAppendableIdTracker<MmapFile>;

/// Flush both mapping and version changes of a mutable tracker to disk.
fn flush(tracker: &MutableIdTracker) {
    tracker.mapping_flusher()().unwrap();
    tracker.versions_flusher()().unwrap();
}

/// Insert a point with a version into the mutable tracker.
fn insert(
    tracker: &mut MutableIdTracker,
    external: PointIdType,
    internal: PointOffsetType,
    version: SeqNumberType,
) {
    tracker.set_link(external, internal).unwrap();
    tracker.set_internal_version(internal, version).unwrap();
}

/// Live-reload and publish, as a reload whose components all succeed does.
fn reload(
    read_only: &mut ReadOnlyTracker,
    max_committed_id: Option<PointOffsetType>,
) -> LiveReloadResult {
    let result = read_only.live_reload(&MmapFs, max_committed_id).unwrap();
    read_only.publish_staged();
    result
}

/// Assert that the read-only tracker exposes the same live points and versions as the mutable one.
///
/// Note `total_point_count` is not compared: a point inserted and deleted before its version was
/// committed never enters the read-only mapping, while the mutable tracker keeps it as a deleted
/// slot, so the read-only total can legitimately be smaller. The live points must still match.
fn assert_in_sync(read_only: &ReadOnlyTracker, mutable: &MutableIdTracker) {
    assert_eq!(
        read_only.available_point_count(),
        mutable.available_point_count(),
    );
    for internal_id in 0..mutable.total_point_count() as PointOffsetType {
        assert_eq!(
            read_only.is_deleted_point(internal_id),
            mutable.is_deleted_point(internal_id),
            "deleted state mismatch at offset {internal_id}",
        );
        assert_eq!(
            read_only.external_id(internal_id),
            mutable.external_id(internal_id),
            "external id mismatch at offset {internal_id}",
        );
        // Versions are only meaningful for live points. A deleted point's version is considered
        // gone, the read-only tracker does not refresh it (it keeps whatever stale value it had).
        if !mutable.is_deleted_point(internal_id) {
            assert_eq!(
                read_only.internal_version(internal_id),
                mutable.internal_version(internal_id),
                "version mismatch at offset {internal_id}",
            );
        }
    }
}

#[test]
fn test_open_matches_mutable_tracker() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    insert(&mut mutable, 200.into(), 1, 11);
    insert(&mut mutable, 300.into(), 2, 12);
    mutable.drop(200.into(), None).unwrap();
    flush(&mutable);

    let read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_in_sync(&read_only, &mutable);

    // Spot check resolved ids
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(0)
    );
    assert_eq!(
        read_only
            .internal_id_with_behavior(200.into(), common::types::DeferredBehavior::VisibleOnly),
        None
    );
    assert_eq!(read_only.external_id(2), Some(300.into()));
}

#[test]
fn test_open_without_storage_is_empty() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    // No storage exists yet: the files are absent while empty, so a read-only view opens as an
    // empty tracker (matching `MutableIdTracker::open`) rather than erroring.
    let read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(read_only.available_point_count(), 0);
    assert_eq!(read_only.total_point_count(), 0);
}

#[test]
fn test_open_with_missing_versions_is_empty() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    // Create only the mappings file by writing then removing the versions file.
    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);
    fs::remove_file(versions_path(segment_dir.path())).unwrap();

    // With no versions file no point is committed (a point becomes visible only once its version is
    // present), so the read-only view opens empty instead of erroring.
    let read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(read_only.available_point_count(), 0);
}

#[test]
fn test_live_reload_reports_inserts_and_deletes() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    // Initial state: three points, persisted before opening the read-only view
    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    insert(&mut mutable, 200.into(), 1, 11);
    insert(&mut mutable, 300.into(), 2, 12);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_in_sync(&read_only, &mutable);

    // A reload with no new changes reports nothing
    assert_eq!(reload(&mut read_only, None), LiveReloadResult::default(),);

    // Append more changes: insert two new points, delete one existing point
    insert(&mut mutable, 400.into(), 3, 13);
    insert(&mut mutable, 500.into(), 4, 14);
    mutable.drop(200.into(), None).unwrap();
    flush(&mutable);

    let result = reload(&mut read_only, None);
    assert_eq!(result.inserted, vec![3, 4]);
    assert_eq!(result.deleted, vec![1]);
    assert_in_sync(&read_only, &mutable);

    // The deleted point is gone; the live ones carry their versions.
    assert!(read_only.is_deleted_point(1));
    assert_eq!(read_only.internal_version(3), Some(13));
    assert_eq!(read_only.internal_version(4), Some(14));
}

/// A point that is inserted and then deleted within a single un-reloaded batch was never observed
/// as available, so it must be reported as neither inserted nor deleted.
#[test]
fn test_live_reload_insert_then_delete_within_batch() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // Insert a brand-new point and delete it again, all before the read-only view reloads.
    insert(&mut mutable, 200.into(), 1, 11);
    mutable.drop(200.into(), None).unwrap();
    flush(&mutable);

    let result = reload(&mut read_only, None);
    assert_eq!(result.inserted, Vec::<PointOffsetType>::new());
    assert_eq!(result.deleted, Vec::<PointOffsetType>::new());
    assert_in_sync(&read_only, &mutable);

    // The pre-existing point is untouched.
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(0)
    );
    assert!(read_only.is_deleted_point(1));
}

/// Upserting an existing point re-links its external id to a new offset and marks the old offset
/// deleted (append-only storage). A reload must report the new offset as inserted and the old one
/// as deleted, and resolve the external id to the new offset.
#[test]
fn test_live_reload_upsert_relinks_to_new_offset() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(0)
    );

    // Upsert point 100: it moves to a new offset, the old offset is marked deleted.
    mutable.set_link(100.into(), 1).unwrap();
    mutable.set_internal_version(1, 20).unwrap();
    flush(&mutable);

    let result = reload(&mut read_only, None);
    assert_eq!(result.inserted, vec![1]);
    assert_eq!(result.deleted, vec![0]);
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(1)
    );
    assert_eq!(read_only.internal_version(1), Some(20));
    assert!(read_only.is_deleted_point(0));
    assert_in_sync(&read_only, &mutable);
}

/// The writer flushes mappings before data before versions. A point whose mapping is flushed but
/// whose version is not yet on disk must NOT be reported as inserted (its data may be partially
/// written). It is reported on a later reload, once its version lands, even if no new mapping
/// changes arrive in between.
#[test]
fn test_live_reload_withholds_insert_until_version_present() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    // Baseline point, fully flushed.
    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // Insert a point but flush *only* the mapping, mimicking observing storage mid-flush-cycle.
    insert(&mut mutable, 200.into(), 1, 11);
    mutable.mapping_flusher()().unwrap();

    // The version is not flushed yet, so the point is withheld from the result and, crucially, is
    // not present in the mapping at all (its data may be partially written).
    let result = reload(&mut read_only, None);
    assert_eq!(result, LiveReloadResult::default());
    assert_eq!(
        read_only
            .internal_id_with_behavior(200.into(), common::types::DeferredBehavior::VisibleOnly),
        None
    );
    assert_eq!(read_only.internal_version(1), None);

    // The writer flushes the versions afterwards. A reload with no new mapping changes now reports
    // the insert, links it into the mapping, and reconciles the version.
    mutable.versions_flusher()().unwrap();

    let result = reload(&mut read_only, None);
    assert_eq!(result.inserted, vec![1]);
    assert_eq!(result.deleted, Vec::<PointOffsetType>::new());
    assert_eq!(
        read_only
            .internal_id_with_behavior(200.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(1)
    );
    assert_eq!(read_only.internal_version(1), Some(11));
    assert_in_sync(&read_only, &mutable);
}

/// An update whose version lands in the same reload that reads a newer, still unversioned update
/// of the same point is served, rather than the copy before both.
#[test]
fn test_live_reload_serves_update_versioned_alongside_newer_pending_one() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);
    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // An update to slot 1: its mapping is flushed, its version is not.
    insert(&mut mutable, 100.into(), 1, 11);
    mutable.mapping_flusher()().unwrap();
    assert_eq!(reload(&mut read_only, None), LiveReloadResult::default());

    // Its version lands, and the mapping of a newer update to slot 2 is flushed without a version.
    mutable.versions_flusher()().unwrap();
    insert(&mut mutable, 100.into(), 2, 12);
    mutable.mapping_flusher()().unwrap();

    let result = reload(&mut read_only, None);
    assert_eq!(result.inserted, vec![1]);
    assert_eq!(result.deleted, vec![0]);
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(1)
    );
}

#[test]
fn test_live_reload_relink_restores_an_unpublished_committed_slot() {
    let dir = Builder::new().prefix("reload_relink").tempdir().unwrap();
    let resume = || {
        let view = ReadOnlyTracker::open(&MmapFs, dir.path(), None).unwrap();
        UpdateOnlyAppendableIdTracker::new(
            &MmapFs,
            dir.path(),
            view.max_claimed_internal_id(),
            view.pending_inserts(),
            view.mappings_read_to(),
        )
        .unwrap()
    };
    let mut writer = resume();
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(100.into())])
        .unwrap();
    writer.set_internal_versions(&MmapFs, &[0], &[100]).unwrap();
    let mut reader = ReadOnlyTracker::open(&MmapFs, dir.path(), None).unwrap();

    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(100.into())])
        .unwrap();
    writer.set_internal_versions(&MmapFs, &[1], &[101]).unwrap();
    // The first reload reports slot 1, but a component fails, preventing publication.
    let mut pending = reader.live_reload(&MmapFs, None).unwrap();
    assert_eq!(pending.inserted, vec![1]);
    assert_eq!(pending.deleted, vec![0]);

    // A store at slot 2 fails. Recovery relinks 1 and commits another point at 3.
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(100.into())])
        .unwrap();
    writer = resume();
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(200.into())])
        .unwrap();
    writer.set_internal_versions(&MmapFs, &[3], &[103]).unwrap();
    let fresh = reader.live_reload(&MmapFs, None).unwrap();
    assert_eq!(fresh.inserted, vec![1, 3]);
    assert_eq!(
        fresh.deleted,
        vec![0],
        "slot 1 survived recovery: {fresh:?}"
    );
    pending.merge(fresh);
    assert_eq!(pending.inserted, vec![1, 3]);
    reader.publish_staged();
    assert_eq!(
        reader.internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(1),
    );
}

#[test]
fn test_live_reload_repeated_relinks_keep_the_published_slot() {
    let dir = Builder::new().prefix("reload_relink").tempdir().unwrap();
    let resume = || {
        let view = ReadOnlyTracker::open(&MmapFs, dir.path(), None).unwrap();
        UpdateOnlyAppendableIdTracker::new(
            &MmapFs,
            dir.path(),
            view.max_claimed_internal_id(),
            view.pending_inserts(),
            view.mappings_read_to(),
        )
        .unwrap()
    };
    let mut writer = resume();
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(100.into())])
        .unwrap();
    writer.set_internal_versions(&MmapFs, &[0], &[100]).unwrap();
    let mut reader = ReadOnlyTracker::open(&MmapFs, dir.path(), None).unwrap();

    // A failed update to point 100, followed by recovery and a successful other insert.
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(100.into())])
        .unwrap();
    writer = resume();
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(200.into())])
        .unwrap();
    writer.set_internal_versions(&MmapFs, &[2], &[102]).unwrap();
    let mut pending = reader.live_reload(&MmapFs, None).unwrap();
    assert_eq!(pending.inserted, vec![2]);
    assert!(pending.deleted.is_empty());
    // A component failed during the reload: leave its inserts unpublished.

    // Another failed update to 100, recovery, and successful insert of a third point.
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(100.into())])
        .unwrap();
    writer = resume();
    writer
        .insert_operations(&MmapFs, &[MappingOperation::Insert(300.into())])
        .unwrap();
    writer.set_internal_versions(&MmapFs, &[4], &[104]).unwrap();
    let fresh = reader.live_reload(&MmapFs, None).unwrap();
    assert!(
        !fresh.deleted.contains(&0),
        "slot 0 is still the committed copy of point 100, but delta is {fresh:?}",
    );
    pending.merge(fresh);
    assert_eq!(pending.inserted, vec![2, 4]);
    assert!(pending.deleted.is_empty());
    reader.publish_staged();
    assert_eq!(
        reader.internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(0),
    );
}

/// A re-insert whose version is not flushed yet must not hide the earlier insert of the same point
/// whose version is: the point resolves to the earlier offset until the re-insert's version lands.
/// A reload that read the versions before the earlier insert's version landed reads both inserts
/// as pending, and must still stage the earlier one once its version is read. A fresh open reads
/// both inserts in one go.
#[test]
fn test_unversioned_reinsert_keeps_earlier_versioned_insert() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let resolve = |read_only: &ReadOnlyTracker| {
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly)
    };

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    let mut reloaded = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // Point 100 is inserted at offset 0 and re-inserted at offset 1, and the reload reads both
    // inserts before either version
    insert(&mut mutable, 100.into(), 0, 10);
    mutable.set_link(100.into(), 1).unwrap();
    mutable.mapping_flusher()().unwrap();
    assert_eq!(reload(&mut reloaded, None), LiveReloadResult::default());
    assert_eq!(resolve(&reloaded), None);

    // The first insert's version lands, the re-insert has none yet
    mutable.versions_flusher()().unwrap();
    let result = reload(&mut reloaded, None);
    assert_eq!(result.inserted, vec![0]);
    assert_eq!(result.deleted, Vec::<PointOffsetType>::new());
    assert_eq!(resolve(&reloaded), Some(0));
    assert_eq!(reloaded.internal_version(0), Some(10));

    let mut opened = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(resolve(&opened), Some(0), "fresh open");

    // The re-insert's version lands: the point moves to the new offset
    mutable.set_internal_version(1, 20).unwrap();
    mutable.versions_flusher()().unwrap();
    for read_only in [&mut reloaded, &mut opened] {
        let result = reload(read_only, None);
        assert_eq!(result.inserted, vec![1]);
        assert_eq!(result.deleted, vec![0]);
        assert_eq!(resolve(read_only), Some(1));
        assert_in_sync(read_only, &mutable);
    }
}

/// A partially-written trailing mapping entry (e.g. a flush observed mid-append) must be ignored,
/// and the next live-reload must re-read from the start of that incomplete entry.
#[test]
fn test_live_reload_ignores_partial_trailing_mapping_entry() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    // Two complete, flushed points
    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_in_sync(&read_only, &mutable);

    // Byte offset of the last fully-consumed mapping entry, the position we expect to resume from.
    let complete_len = read_only.mappings_read_to;
    assert!(complete_len > 0);

    // Append a torn `InsertNum` entry: the type byte plus only part of its payload. A complete
    // `InsertNum` entry is 1 + 8 + 4 = 13 bytes; we write just 5, simulating a half-flushed record.
    let mappings_file_path = mappings_path(segment_dir.path());
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&mappings_file_path)
            .unwrap();
        file.write_all(&[1, 0, 0, 0, 0]).unwrap();
    }

    // The partial entry is ignored and we don't advance past it.
    let result = reload(&mut read_only, None);
    assert_eq!(result, LiveReloadResult::default());
    assert_eq!(
        read_only.mappings_read_to, complete_len,
        "must not consume the partial trailing entry",
    );

    // The writer's next flush truncates the torn bytes (the file is longer than its persisted size)
    // and appends the real next entry, and a later live-reload resumes from the preserved position
    // and picks it up. That truncation is a `set_len`, which Windows forbids while the read-only
    // view keeps the file mapped, so the resume check only runs off Windows.
    #[cfg(not(target_os = "windows"))]
    {
        insert(&mut mutable, 300.into(), 2, 12);
        flush(&mutable);

        let result = reload(&mut read_only, None);
        assert_eq!(result.inserted, vec![2]);
        assert_eq!(result.deleted, Vec::<PointOffsetType>::new());
        assert_in_sync(&read_only, &mutable);
    }
}

/// A zero-extended tail or a CRC32C-mismatched trailing frame (from a power loss or unfinished
/// flush) must be ignored by live-reload without erroring or advancing `mappings_read_to`.
#[test]
fn test_live_reload_ignores_zero_extended_and_torn_framed_tail() {
    let cases: [(&str, Vec<u8>); 3] = [
        ("zero-extended tail", vec![0u8; 16]),
        ("torn zero-extended frame header", {
            let mut torn = vec![MAPPING_FRAME_TAG, 13, 0, 0, 0];
            torn.resize(26, 0);
            torn
        }),
        ("torn CRC32C frame payload", {
            let payload_len = 13u32;
            let payload_crc = 0x1234_5678u32;
            let header_crc = frame_header_crc(payload_len, payload_crc);
            let mut torn = Vec::new();
            torn.push(MAPPING_FRAME_TAG);
            torn.extend_from_slice(&payload_len.to_le_bytes());
            torn.extend_from_slice(&payload_crc.to_le_bytes());
            torn.extend_from_slice(&header_crc.to_le_bytes());
            torn.extend_from_slice(&[0u8; 13]);
            torn
        }),
    ];

    for (label, tail) in cases {
        let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

        let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
        insert(&mut mutable, 100.into(), 0, 10);
        insert(&mut mutable, 200.into(), 1, 11);
        flush(&mutable);

        let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
        let complete_len = read_only.mappings_read_to;
        assert!(complete_len > 0, "{label}");

        let mappings_file_path = mappings_path(segment_dir.path());
        {
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(&mappings_file_path)
                .unwrap();
            file.write_all(&tail).unwrap();
        }

        let result = reload(&mut read_only, None);
        assert_eq!(result, LiveReloadResult::default(), "{label}");
        assert_eq!(read_only.mappings_read_to, complete_len, "{label}");

        // Writer's next flush truncates the torn tail and writes a larger valid frame so MmapFile
        // grows monotonically (off Windows, where truncating a mapped file is forbidden).
        #[cfg(not(target_os = "windows"))]
        {
            insert(&mut mutable, 300.into(), 2, 12);
            insert(&mut mutable, 400.into(), 3, 13);
            flush(&mutable);

            let result = reload(&mut read_only, None);
            assert_eq!(result.inserted, vec![2, 3], "{label}");
            assert_eq!(result.deleted, Vec::<PointOffsetType>::new(), "{label}");
            assert_in_sync(&read_only, &mutable);
        }
    }
}

/// Read-only followers and `UpdateOnlyAppendableIdTracker` must agree with `MutableIdTracker` on a
/// legacy unframed log whose final `Insert` before a zero-extended tail collides with a live slot
/// owner: the torn insert must neither overwrite the live point nor be retained past the repair
/// boundary.
#[test]
fn test_read_only_legacy_torn_insert_matches_mutable() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mappings_file = mappings_path(segment_dir.path());
    let versions_file = versions_path(segment_dir.path());

    // Legacy log: committed Insert(4420 -> slot 0), torn Insert(4409 -> slot 0), then zero tail.
    let mut legacy = Vec::new();
    write_entry(
        &mut legacy,
        MappingChange::Insert(PointIdType::NumId(4420), 0),
    )
    .unwrap();
    let entry0_len = legacy.len() as u64;
    write_entry(
        &mut legacy,
        MappingChange::Insert(PointIdType::NumId(4409), 0),
    )
    .unwrap();
    legacy.extend_from_slice(&[0u8; 26]);
    fs::write(&mappings_file, &legacy).unwrap();
    fs::write(&versions_file, 10u64.to_le_bytes()).unwrap();

    // Read-only open ignores the torn legacy insert and stops `mappings_read_to` right before it.
    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(read_only.mappings_read_to(), entry0_len);
    assert_eq!(reload(&mut read_only, None), LiveReloadResult::default());
    assert_eq!(read_only.mappings_read_to(), entry0_len);
    assert_eq!(
        read_only
            .internal_id_with_behavior(PointIdType::NumId(4420), DeferredBehavior::VisibleOnly),
        Some(0),
    );
    assert_eq!(
        read_only
            .internal_id_with_behavior(PointIdType::NumId(4409), DeferredBehavior::VisibleOnly),
        None,
    );

    // An update-only successor seeded from the read-only cursor cuts off the torn legacy insert
    // and zero tail rather than retaining the damaged record on disk.
    let max_claimed = read_only.max_claimed_internal_id();
    let mappings_end = read_only.mappings_read_to();
    drop(read_only);

    let mut writer = UpdateOnlyAppendableIdTracker::new(
        &MmapFs,
        segment_dir.path(),
        max_claimed,
        [],
        mappings_end,
    )
    .unwrap();
    let inserted = writer
        .insert_operations(
            &MmapFs,
            &[MappingOperation::Insert(PointIdType::NumId(4409))],
        )
        .unwrap();
    assert_eq!(inserted, vec![(PointIdType::NumId(4409), 1)]);
    writer.set_internal_versions(&MmapFs, &[1], &[11]).unwrap();

    let reopened = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    assert_eq!(
        reopened.internal_id_with_behavior(PointIdType::NumId(4420), DeferredBehavior::VisibleOnly),
        Some(0),
    );
    assert_eq!(
        reopened.internal_id_with_behavior(PointIdType::NumId(4409), DeferredBehavior::VisibleOnly),
        Some(1),
    );
}

/// A partially-written trailing versions entry (a u64 that isn't fully flushed) must be ignored
/// rather than producing a corrupt version or an error.
#[test]
fn test_open_and_reload_ignore_partial_trailing_version() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    // Append a few stray bytes, fewer than a full 8-byte version entry.
    let versions_file_path = versions_path(segment_dir.path());
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&versions_file_path)
            .unwrap();
        file.write_all(&[1, 2, 3]).unwrap();
    }

    // Open ignores the partial trailing bytes, versions match the complete entries.
    let read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(read_only.internal_version(0), Some(10));
    assert_eq!(read_only.internal_version(1), Some(11));
    assert_in_sync(&read_only, &mutable);
}

/// During live-reload a point whose version is only partially written must be treated like a point
/// with no version at all: withheld until the full version is flushed.
#[test]
fn test_live_reload_withholds_partially_written_version() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // Insert a third point and flush its mapping, then simulate a torn version flush by appending
    // only part of its 8-byte version entry.
    insert(&mut mutable, 300.into(), 2, 12);
    mutable.mapping_flusher()().unwrap();
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(versions_path(segment_dir.path()))
            .unwrap();
        file.write_all(&[1, 2, 3]).unwrap();
    }

    // Only part of the version is written, so the point is withheld.
    let result = reload(&mut read_only, None);
    assert_eq!(result.inserted, Vec::<PointOffsetType>::new());
    assert_eq!(read_only.internal_version(2), None);

    // Completing the version flush truncates the torn bytes (a `set_len`) and writes the full entry,
    // and a later live-reload picks up the now-complete version. That truncation is a `set_len`,
    // which Windows forbids while the read-only view keeps the versions file mapped, so this resume
    // check only runs off Windows.
    #[cfg(not(target_os = "windows"))]
    {
        mutable.versions_flusher()().unwrap();

        let result = reload(&mut read_only, None);
        assert_eq!(result.inserted, vec![2]);
        assert_eq!(
            read_only.internal_id_with_behavior(
                300.into(),
                common::types::DeferredBehavior::VisibleOnly
            ),
            Some(2)
        );
        assert_eq!(read_only.internal_version(2), Some(12));
        assert_in_sync(&read_only, &mutable);
    }
}

#[test]
fn test_merge_accumulates_unapplied_delta() {
    // A delete folded into an earlier insert/delete delta keeps both lists sorted
    // and deduplicated, and survives so a failed reload can replay it.
    let mut pending = LiveReloadResult {
        inserted: vec![5, 1, 3],
        deleted: vec![10, 2],
    };
    pending.merge(LiveReloadResult {
        inserted: vec![7],
        deleted: vec![8, 2],
    });
    assert_eq!(pending.inserted, vec![1, 3, 5, 7]);
    assert_eq!(pending.deleted, vec![2, 8, 10]);
}

#[test]
fn test_merge_cancels_insert_then_delete() {
    // An offset inserted (but not yet applied) and then deleted is ultimately gone:
    // dropped from `inserted`, kept in `deleted` so a partially-applied component
    // drops it on replay.
    let mut pending = LiveReloadResult {
        inserted: vec![3, 4],
        deleted: vec![],
    };
    pending.merge(LiveReloadResult {
        inserted: vec![],
        deleted: vec![4],
    });
    assert_eq!(pending.inserted, vec![3]);
    assert_eq!(pending.deleted, vec![4]);
    assert!(!pending.is_empty());
}

#[test]
fn test_merge_empty_is_noop() {
    let mut pending = LiveReloadResult {
        inserted: vec![1],
        deleted: vec![2],
    };
    pending.merge(LiveReloadResult::default());
    assert_eq!(pending.inserted, vec![1]);
    assert_eq!(pending.deleted, vec![2]);

    let mut empty = LiveReloadResult::default();
    assert!(empty.is_empty());
    empty.merge(LiveReloadResult::default());
    assert!(empty.is_empty());
}

#[test]
fn test_inserts_invisible_until_publish() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    // Reported, but not reachable before it is published
    let delta = read_only.live_reload(&MmapFs, None).unwrap();
    assert_eq!(delta.inserted, vec![1]);
    assert_eq!(read_only.available_point_count(), 1);
    assert!(read_only.is_deleted_point(1));
    assert_eq!(read_only.external_id(1), None);
    assert_eq!(
        read_only
            .internal_id_with_behavior(200.into(), common::types::DeferredBehavior::VisibleOnly),
        None,
    );
    // Fully written, so a resuming writer must not retire it
    assert_eq!(read_only.pending_inserts().count(), 0);

    // An unpublished insert is reported again by a retried reload
    let delta = read_only.live_reload(&MmapFs, None).unwrap();
    assert_eq!(delta.inserted, vec![1]);

    read_only.publish_staged();
    assert_in_sync(&read_only, &mutable);
}

#[test]
fn test_upsert_keeps_old_offset_until_publish() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // Move point 100 from offset 0 to offset 1
    mutable.drop(100.into(), None).unwrap();
    insert(&mut mutable, 100.into(), 1, 11);
    flush(&mutable);

    let delta = read_only.live_reload(&MmapFs, None).unwrap();
    assert_eq!(delta.inserted, vec![1]);
    assert_eq!(delta.deleted, vec![0]);

    read_only.publish_staged();
    assert_in_sync(&read_only, &mutable);
}

#[test]
fn test_upsert_without_delete_keeps_old_offset_until_publish() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // Re-link point 100 to offset 1 without an explicit delete: the displaced offset is reported
    insert(&mut mutable, 100.into(), 1, 11);
    flush(&mutable);

    let delta = read_only.live_reload(&MmapFs, None).unwrap();
    assert_eq!(delta.inserted, vec![1]);
    assert_eq!(delta.deleted, vec![0]);

    // The old offset keeps serving the point until published
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(0),
    );
    assert!(!read_only.is_deleted_point(0));

    read_only.publish_staged();
    assert_eq!(
        read_only
            .internal_id_with_behavior(100.into(), common::types::DeferredBehavior::VisibleOnly),
        Some(1),
    );
    assert!(read_only.is_deleted_point(0));
}

#[test]
fn test_retry_after_unpublished_insert_was_deleted() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    // Attempted reload whose components fail: not published
    let mut pending = read_only.live_reload(&MmapFs, None).unwrap();
    assert_eq!(pending.inserted, vec![1]);

    // The writer deletes the point before the retry
    mutable.drop(200.into(), None).unwrap();
    flush(&mutable);

    // The staged offset is reported as deleted, so a component that already ingested it drops it
    let fresh = read_only.live_reload(&MmapFs, None).unwrap();
    assert_eq!(fresh.inserted, Vec::<PointOffsetType>::new());
    assert_eq!(fresh.deleted, vec![1]);

    pending.merge(fresh);
    assert_eq!(pending.inserted, Vec::<PointOffsetType>::new());
    assert_eq!(pending.deleted, vec![1]);

    read_only.publish_staged();
    assert_in_sync(&read_only, &mutable);
}

#[test]
fn test_probe_changes_anchors_max_committed_id_and_detects_pure_delete() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let mut read_only = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();

    // 1. Probe when nothing changed reports unchanged
    let probe = futures::executor::block_on(read_only.probe_committed(&MmapFs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Unchanged {
            max_committed_id: 1
        },
        "probe must report unchanged when no writes occurred"
    );

    // 2. Insert point 200, flush mappings and versions
    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    // Probe now detects changes and anchors max_committed_id to 2 points
    let probe = futures::executor::block_on(read_only.probe_committed(&MmapFs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Changed {
            max_committed_id: 2
        },
        "probe must report changed with max_committed_id 2 after inserts"
    );
    let max_committed_id = probe.max_committed_id();

    // Before reload, writer adds point 300
    insert(&mut mutable, 300.into(), 2, 12);
    flush(&mutable);

    // Reload is clamped to the probed max_committed_id passed as argument (2 points, internal_id 1),
    // so point 300 (offset 2) is NOT committed yet!
    let result = reload(&mut read_only, max_committed_id);
    assert_eq!(result.inserted, vec![1]);
    assert_eq!(read_only.available_point_count(), 2);
    assert_eq!(
        read_only
            .internal_id_with_behavior(300.into(), common::types::DeferredBehavior::VisibleOnly),
        None,
    );

    // Subsequent probe now sees point 300 and commits it
    let probe = futures::executor::block_on(read_only.probe_committed(&MmapFs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Changed {
            max_committed_id: 3
        }
    );
    let result = reload(&mut read_only, probe.max_committed_id());
    assert_eq!(result.inserted, vec![2]);
    assert_eq!(read_only.available_point_count(), 3);

    // 3. Pure delete without inserts: versions.dat does not grow, but mappings.dat changed
    mutable.drop(200.into(), None).unwrap();
    flush(&mutable);

    let probe = futures::executor::block_on(read_only.probe_committed(&MmapFs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Changed {
            max_committed_id: 3
        },
        "probe must detect pure delete via mappings change"
    );
    let result = reload(&mut read_only, probe.max_committed_id());
    assert_eq!(result.deleted, vec![1]);
    assert_eq!(read_only.available_point_count(), 2);
}

#[test]
fn test_probe_committed_over_disk_cache() {
    let _scope = common::ambient::test_guard();
    let tmp = Builder::new()
        .prefix("disk_cache_tracker")
        .tempdir()
        .unwrap();
    let remote_root = tmp.path().join("remote");
    let local_root = tmp.path().join("local");
    let segment_dir = remote_root.join("segment");
    fs::create_dir_all(&segment_dir).unwrap();
    fs::create_dir_all(&local_root).unwrap();

    let mut mutable = MutableIdTracker::open(&segment_dir, None).unwrap();
    insert(&mut mutable, 100.into(), 0, 10);
    flush(&mutable);

    let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
        config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
        remote: Default::default(),
    })
    .unwrap();

    let read_only =
        ReadOnlyAppendableIdTracker::<DiskCache<MmapFile>>::open(&cache_fs, &segment_dir, None)
            .unwrap();

    // 1. Probe when nothing changed reports unchanged
    let probe = futures::executor::block_on(read_only.probe_committed(&cache_fs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Unchanged {
            max_committed_id: 1
        }
    );

    // 2. Insert point 200, flush mappings and versions
    insert(&mut mutable, 200.into(), 1, 11);
    flush(&mutable);

    // Probe now should detect changes!
    let probe = futures::executor::block_on(read_only.probe_committed(&cache_fs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Changed {
            max_committed_id: 2
        },
        "probe_committed over DiskCache must report changed after inserts"
    );
}

/// A writer that recovers an abandoned relocation (its mappings flushed, its version not) must
/// leave the point on its previous copy for every reader of the log, also once a later version
/// write covers the abandoned slots. Writing a version past them extends the versions file with
/// zero-filled gaps, after which those slots look committed to a reader of the log.
#[test]
fn recovered_relocation_survives_covered_abandoned_slots() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let relocated = PointIdType::NumId(203);
    let resolve = |tracker: &dyn Fn(PointIdType) -> Option<PointOffsetType>| tracker(relocated);

    {
        let mut writer = MutableIdTracker::open(segment_dir.path(), None).unwrap();
        insert(&mut writer, relocated, 0, 53);
        insert(&mut writer, PointIdType::NumId(7), 1, 54);
        flush(&writer);

        // Relocate twice, then crash after flushing mappings only
        insert(&mut writer, relocated, 2, 600);
        insert(&mut writer, relocated, 3, 601);
        writer.mapping_flusher()().unwrap();
    }

    // A follower that was live across the crash holds the abandoned inserts as pending
    let mut live_follower = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(
        live_follower.internal_id_with_behavior(relocated, DeferredBehavior::WithDeferred),
        Some(0),
    );

    {
        // Writer restarts and recovers
        let mut writer = MutableIdTracker::open(segment_dir.path(), None).unwrap();
        writer.fix_inconsistencies().unwrap();
        assert_eq!(
            resolve(&|id| writer.internal_id_with_behavior(id, DeferredBehavior::WithDeferred)),
            Some(0),
        );

        // A new point lands above the abandoned slots: their versions become zero-filled gaps
        assert_eq!(writer.total_point_count(), 4);
        insert(&mut writer, PointIdType::NumId(8), 4, 700);
        flush(&writer);
    }
    assert_eq!(
        fs::metadata(versions_path(segment_dir.path()))
            .unwrap()
            .len(),
        5 * size_of::<SeqNumberType>() as u64,
        "the abandoned slots must be covered for this test to mean anything",
    );

    let writer = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    assert_eq!(
        writer.internal_id_with_behavior(relocated, DeferredBehavior::WithDeferred),
        Some(0),
        "writer reopened over covered abandoned slots",
    );
    assert_eq!(writer.internal_version(0), Some(53));

    let fresh_follower = ReadOnlyTracker::open(&MmapFs, segment_dir.path(), None).unwrap();
    assert_eq!(
        fresh_follower.internal_id_with_behavior(relocated, DeferredBehavior::WithDeferred),
        Some(0),
        "follower opened over covered abandoned slots",
    );

    let result = reload(&mut live_follower, None);
    assert_eq!(
        live_follower.internal_id_with_behavior(relocated, DeferredBehavior::WithDeferred),
        Some(0),
        "live follower reloaded over covered abandoned slots",
    );
    assert!(
        !result.inserted.contains(&2) && !result.inserted.contains(&3),
        "abandoned slots must never be reported as inserted: {result:?}",
    );
    assert_in_sync(&live_follower, &writer);
}
