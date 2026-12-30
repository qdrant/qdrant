use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Cursor, Seek};
use std::path::Path;

use common::types::{DeferredBehavior, PointOffsetType};
use fs_err as fs;
use itertools::Itertools;
use rand::prelude::*;
use tempfile::Builder;
use uuid::Uuid;

use super::MutableIdTracker;
use super::change::{MappingChange, read_entry, write_entry};
use super::mappings_storage::{
    LoadedMappings, load_mappings, mappings_path, read_mappings, read_mappings_iter,
};
use super::versions_storage::{
    VERSION_ELEMENT_SIZE, load_versions, store_version_changes, versions_path,
};
use crate::id_tracker::compressed::compressed_point_mappings::CompressedPointMappings;
use crate::id_tracker::delete_versions::DeleteVersioning;
use crate::id_tracker::in_memory_id_tracker::InMemoryIdTracker;
use crate::id_tracker::{IdTracker, IdTrackerRead};
use crate::types::{PointIdType, SeqNumberType};

const RAND_SEED: u64 = 42;
const DEFAULT_VERSION: SeqNumberType = 42;

#[test]
fn test_iterator() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();

    id_tracker.set_link(200.into(), 0).unwrap();
    id_tracker.set_link(100.into(), 1).unwrap();
    id_tracker.set_link(150.into(), 2).unwrap();
    id_tracker.set_link(120.into(), 3).unwrap();
    id_tracker.set_link(180.into(), 4).unwrap();
    id_tracker.set_link(110.into(), 5).unwrap();
    id_tracker.set_link(115.into(), 6).unwrap();
    id_tracker.set_link(190.into(), 7).unwrap();
    id_tracker.set_link(177.into(), 8).unwrap();
    id_tracker.set_link(118.into(), 9).unwrap();

    let first_four = id_tracker
        .point_mappings()
        .iter_from(None)
        .take(4)
        .collect_vec();

    assert_eq!(first_four.len(), 4);
    assert_eq!(first_four[0].0, 100.into());

    let last = id_tracker
        .point_mappings()
        .iter_from(Some(first_four[3].0))
        .collect_vec();
    assert_eq!(last.len(), 7);
}

pub const TEST_POINTS: &[PointIdType] = &[
    PointIdType::NumId(100),
    PointIdType::Uuid(Uuid::from_u128(123_u128)),
    PointIdType::Uuid(Uuid::from_u128(156_u128)),
    PointIdType::NumId(150),
    PointIdType::NumId(120),
    PointIdType::Uuid(Uuid::from_u128(12_u128)),
    PointIdType::NumId(180),
    PointIdType::NumId(110),
    PointIdType::NumId(115),
    PointIdType::Uuid(Uuid::from_u128(673_u128)),
    PointIdType::NumId(190),
    PointIdType::NumId(177),
    PointIdType::Uuid(Uuid::from_u128(971_u128)),
];

#[test]
fn test_mixed_types_iterator() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let id_tracker = make_mutable_tracker(segment_dir.path());

    let sorted_from_tracker = id_tracker
        .point_mappings()
        .iter_from(None)
        .map(|(k, _)| k)
        .collect_vec();

    let mut values = TEST_POINTS.to_vec();
    values.sort();

    assert_eq!(sorted_from_tracker, values);
}

#[test]
fn test_load_store() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (old_mappings, old_versions) = {
        let id_tracker = make_mutable_tracker(segment_dir.path());
        (id_tracker.mappings, id_tracker.internal_to_version)
    };

    let mut loaded_id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();

    assert_eq!(
        old_versions.len(),
        loaded_id_tracker.internal_to_version.len(),
    );
    for i in 0..old_versions.len() {
        assert_eq!(
            old_versions.get(i),
            loaded_id_tracker.internal_to_version.get(i),
            "Version mismatch at index {i}",
        );
    }

    assert_eq!(old_mappings, loaded_id_tracker.mappings);

    loaded_id_tracker
        .drop(PointIdType::NumId(180), None)
        .unwrap();
}

/// Mutates an ID tracker and stores it to disk. Tests whether loading results in the exact same
/// ID tracker.
#[test]
fn test_store_load_mutated() {
    let mut rng = SmallRng::seed_from_u64(RAND_SEED);

    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (dropped_points, custom_version) = {
        let mut id_tracker = make_mutable_tracker(segment_dir.path());

        let mut dropped_points = HashSet::new();
        let mut custom_version = HashMap::new();

        for (index, point) in TEST_POINTS.iter().enumerate() {
            if index % 2 == 0 {
                continue;
            }

            if index % 3 == 0 {
                id_tracker.drop(*point, None).unwrap();
                dropped_points.insert(*point);
                continue;
            }

            if index % 5 == 0 {
                let new_version = rng.next_u64();
                id_tracker
                    .set_internal_version(index as PointOffsetType, new_version)
                    .unwrap();
                custom_version.insert(index as PointOffsetType, new_version);
            }
        }

        id_tracker.mapping_flusher()().unwrap();
        id_tracker.versions_flusher()().unwrap();

        (dropped_points, custom_version)
    };

    let id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    for (index, point) in TEST_POINTS.iter().enumerate() {
        let internal_id = index as PointOffsetType;

        if dropped_points.contains(point) {
            assert!(id_tracker.is_deleted_point(internal_id));
            assert_eq!(id_tracker.external_id(internal_id), None);
            assert!(
                id_tracker
                    .mappings
                    .internal_id_with_behavior(point, common::types::DeferredBehavior::VisibleOnly)
                    .is_none()
            );

            continue;
        }

        // Check version
        let expect_version = custom_version
            .get(&internal_id)
            .copied()
            .unwrap_or(DEFAULT_VERSION);

        assert_eq!(
            id_tracker.internal_version(internal_id),
            Some(expect_version),
        );

        // Check that unmodified points still haven't changed.
        assert_eq!(
            id_tracker.external_id(index as PointOffsetType),
            Some(*point),
        );
    }
}

#[test]
fn test_all_points_have_version() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let id_tracker = make_mutable_tracker(segment_dir.path());
    for i in id_tracker.point_mappings().iter_internal() {
        assert!(id_tracker.internal_version(i).is_some());
    }
}

#[test]
fn test_point_deletion_correctness() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut id_tracker = make_mutable_tracker(segment_dir.path());

    let deleted_points = id_tracker.total_point_count() - id_tracker.available_point_count();

    let point_to_delete = PointIdType::NumId(100);

    assert!(
        id_tracker
            .point_mappings()
            .iter_external()
            .contains(&point_to_delete)
    );

    assert_eq!(
        id_tracker.internal_id_with_behavior(
            point_to_delete,
            common::types::DeferredBehavior::VisibleOnly
        ),
        Some(0)
    );

    id_tracker.drop(point_to_delete, None).unwrap();

    let point_exists = id_tracker
        .internal_id_with_behavior(
            point_to_delete,
            common::types::DeferredBehavior::VisibleOnly,
        )
        .is_some()
        && id_tracker
            .point_mappings()
            .iter_external()
            .contains(&point_to_delete)
        && id_tracker
            .point_mappings()
            .iter_from(None)
            .any(|i| i.0 == point_to_delete);

    assert!(!point_exists);

    let new_deleted_points = id_tracker.total_point_count() - id_tracker.available_point_count();

    assert_eq!(new_deleted_points, deleted_points + 1);
}

#[test]
fn test_point_deletion_persists_reload() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let point_to_delete = PointIdType::NumId(100);

    let old_mappings = {
        let mut id_tracker = make_mutable_tracker(segment_dir.path());
        let intetrnal_id = id_tracker
            .internal_id_with_behavior(
                point_to_delete,
                common::types::DeferredBehavior::VisibleOnly,
            )
            .expect("Point to delete exists.");
        assert!(!id_tracker.is_deleted_point(intetrnal_id));
        id_tracker.drop(point_to_delete, None).unwrap();
        id_tracker.mapping_flusher()().unwrap();
        id_tracker.versions_flusher()().unwrap();
        id_tracker.mappings
    };

    // Point should still be gone
    let id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    assert_eq!(
        id_tracker.internal_id_with_behavior(
            point_to_delete,
            common::types::DeferredBehavior::VisibleOnly
        ),
        None
    );

    old_mappings
        .iter_internal_raw()
        .zip(id_tracker.mappings.iter_internal_raw())
        .for_each(
            |((old_internal, old_external), (new_internal, new_external))| {
                assert_eq!(old_internal, new_internal);
                assert_eq!(old_external, new_external);
            },
        );
}

/// Tests de/serializing of only single ID mappings.
#[test]
fn test_point_mappings_de_serialization_single() {
    let mut rng = SmallRng::seed_from_u64(RAND_SEED);

    const SIZE: usize = 400_000;

    let mappings = CompressedPointMappings::random(&mut rng, SIZE as u32);

    for i in 0..SIZE {
        let mut buf = vec![];

        let internal_id = i as PointOffsetType;

        let expected_external = mappings.external_id(internal_id).unwrap();

        let change = MappingChange::Insert(expected_external, internal_id);

        write_entry(&mut buf, change).unwrap();

        let (got_change, bytes_read) = read_entry(&mut buf.as_slice()).unwrap();

        assert_eq!(change, got_change);
        assert!(bytes_read == 13 || bytes_read == 21);
    }
}

/// Some more special test cases for deserializing point mappings.
#[test]
fn test_point_mappings_deserializing_special() {
    // Empty reader creates empty mappings
    let buf = Cursor::new(b"");
    assert_eq!(
        read_mappings(buf, None, |_| true)
            .unwrap()
            .total_point_count(),
        0
    );

    // All-zero file (e.g. ext4 zero-extended tail from an unfinished first flush) loads as empty
    let buf = Cursor::new(b"\x00");
    assert_eq!(
        read_mappings(buf, None, |_| true)
            .unwrap()
            .total_point_count(),
        0
    );

    // Corrupt if reading invalid non-zero type byte
    let buf = Cursor::new(b"\xff");
    assert!(
        read_mappings(buf, None, |_| true)
            .unwrap_err()
            .to_string()
            .contains("Corrupted ID tracker mapping storage")
    );

    let buf = Cursor::new(b"malformed!");
    assert!(read_mappings(buf, None, |_| true).is_err());

    // Empty if change is not fully written
    let buf = Cursor::new(b"\x01\x01\x00\x00\x00\x00");
    assert_eq!(
        read_mappings(buf, None, |_| true)
            .unwrap()
            .total_point_count(),
        0
    );

    // Exactly one entry
    let buf = Cursor::new(b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00");
    assert_eq!(
        read_mappings(buf, None, |_| true)
            .unwrap()
            .internal_id_with_behavior(
                &PointIdType::NumId(1),
                common::types::DeferredBehavior::VisibleOnly,
            ),
        Some(2)
    );

    // Exactly one entry and a malformed second one
    let buf = Cursor::new(b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x01\x00");
    assert!(
        read_mappings(buf, None, |_| true)
            .unwrap_err()
            .to_string()
            .contains("Corrupted ID tracker mapping storage")
    );

    // Exactly one entry and an incomplete second one
    let buf = Cursor::new(b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x03\x01\x00");
    let mappings = read_mappings(buf, None, |_| true).unwrap();
    assert_eq!(mappings.total_point_count(), 1);
    assert_eq!(
        mappings.internal_id_with_behavior(
            &PointIdType::NumId(1),
            common::types::DeferredBehavior::VisibleOnly
        ),
        Some(0)
    );
}

/// Test that `operation_size` returns the correct size
///
/// Must have read exactly the same number of bytes from the stream as we return.
#[test]
fn test_operation_size() {
    let items = [
        (
            b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00".as_slice(),
            MappingChange::Insert(PointIdType::NumId(1), 2),
        ),
        (
            b"\x02\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00"
                .as_slice(),
            MappingChange::Insert(
                PointIdType::Uuid(Uuid::parse_str("10000000-0000-0000-0000-000000000000").unwrap()),
                2,
            ),
        ),
        (
            b"\x03\x01\x00\x00\x00\x00\x00\x00\x00".as_slice(),
            MappingChange::Delete(PointIdType::NumId(1)),
        ),
        (
            b"\x04\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00".as_slice(),
            MappingChange::Delete(PointIdType::Uuid(
                Uuid::parse_str("10000000-0000-0000-0000-000000000000").unwrap(),
            )),
        ),
    ];

    // Test each change type
    for (buf, expected_change) in items {
        let mut buf = Cursor::new(buf);
        let (entry, bytes_read) = read_entry(&mut buf).unwrap();
        assert_eq!(entry, expected_change);
        assert_eq!(
            bytes_read,
            buf.stream_position().unwrap(),
            "read different number of bytes from stream than returned",
        );
    }
}

/// Test that we truncate a partially written entry at the end.
#[test]
fn test_point_mappings_truncation() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mappings_path = mappings_path(segment_dir.path());

    // Exactly one entry
    fs::write(
        &mappings_path,
        b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00",
    )
    .unwrap();
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 13);
    assert_eq!(
        load_mappings(&mappings_path, None, |_| true)
            .unwrap()
            .mappings
            .internal_id_with_behavior(
                &PointIdType::NumId(1),
                common::types::DeferredBehavior::VisibleOnly,
            ),
        Some(2)
    );
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 13);

    // One entry and one extra byte, file must be truncated
    fs::write(
        &mappings_path,
        b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x01",
    )
    .unwrap();
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 14);
    assert_eq!(
        load_mappings(&mappings_path, None, |_| true)
            .unwrap()
            .mappings
            .internal_id_with_behavior(
                &PointIdType::NumId(1),
                common::types::DeferredBehavior::VisibleOnly,
            ),
        Some(2)
    );
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 13);

    // One entry and an incomplete second one, file must be truncated
    fs::write(
        &mappings_path,
        b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x01\x02\x00",
    )
    .unwrap();
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 16);
    assert_eq!(
        load_mappings(&mappings_path, None, |_| true)
            .unwrap()
            .mappings
            .internal_id_with_behavior(
                &PointIdType::NumId(1),
                common::types::DeferredBehavior::VisibleOnly,
            ),
        Some(2)
    );
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 13);

    // Two entries and an incomplete third one, file must be truncated
    fs::write(
        &mappings_path,
        b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x01\x02\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x02\x00",
    ).unwrap();
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 28);
    assert_eq!(
        load_mappings(&mappings_path, None, |_| true)
            .unwrap()
            .mappings
            .internal_id_with_behavior(
                &PointIdType::NumId(1),
                common::types::DeferredBehavior::VisibleOnly,
            ),
        Some(2)
    );
    assert_eq!(fs::metadata(&mappings_path).unwrap().len(), 26);
}

fn make_in_memory_tracker_from_memory() -> InMemoryIdTracker {
    let mut id_tracker = InMemoryIdTracker::new();

    for value in TEST_POINTS.iter() {
        let internal_id = id_tracker.total_point_count() as PointOffsetType;
        id_tracker.set_link(*value, internal_id).unwrap();
        id_tracker
            .set_internal_version(internal_id, DEFAULT_VERSION)
            .unwrap()
    }

    id_tracker
}

fn make_mutable_tracker(path: &Path) -> MutableIdTracker {
    let mut id_tracker =
        MutableIdTracker::open(path, None).expect("failed to open mutable ID tracker");

    for value in TEST_POINTS.iter() {
        let internal_id = id_tracker.total_point_count() as PointOffsetType;
        id_tracker.set_link(*value, internal_id).unwrap();
        id_tracker
            .set_internal_version(internal_id, DEFAULT_VERSION)
            .unwrap()
    }

    id_tracker.mapping_flusher()().expect("failed to flush ID tracker mappings");
    id_tracker.versions_flusher()().expect("failed to flush ID tracker versions");

    id_tracker
}

#[test]
fn test_id_tracker_equal() {
    let in_memory_id_tracker = make_in_memory_tracker_from_memory();

    let mutable_id_tracker_dir = Builder::new()
        .prefix("segment_dir_mutable")
        .tempdir()
        .unwrap();
    let mutable_id_tracker = make_mutable_tracker(mutable_id_tracker_dir.path());

    assert_eq!(
        in_memory_id_tracker.available_point_count(),
        mutable_id_tracker.available_point_count(),
    );
    assert_eq!(
        in_memory_id_tracker.total_point_count(),
        mutable_id_tracker.total_point_count(),
    );

    for (internal, external) in TEST_POINTS.iter().enumerate() {
        let internal = internal as PointOffsetType;

        assert_eq!(
            in_memory_id_tracker
                .internal_id_with_behavior(*external, common::types::DeferredBehavior::VisibleOnly),
            mutable_id_tracker
                .internal_id_with_behavior(*external, common::types::DeferredBehavior::VisibleOnly),
        );

        assert_eq!(
            in_memory_id_tracker
                .internal_version(internal)
                .unwrap_or_default(),
            mutable_id_tracker
                .internal_version(internal)
                .unwrap_or_default(),
        );

        assert_eq!(
            in_memory_id_tracker.external_id(internal),
            mutable_id_tracker.external_id(internal),
        );
    }
}

#[test]
fn in_memory_id_tracker_vs_mutable_tracker_congruence() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut mutable_id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    let mut in_memory_id_tracker = InMemoryIdTracker::new();

    // Insert 100 random points into id_tracker

    let num_points = 200;
    let mut rng = SmallRng::seed_from_u64(RAND_SEED);

    for _ in 0..num_points {
        // Generate num id in range from 0 to 100

        let point_id = PointIdType::NumId(rng.random_range(0..num_points as u64));

        let version = rng.random_range(0..1000);

        let internal_id_mmap = mutable_id_tracker.total_point_count() as PointOffsetType;
        let internal_id_in_memory = in_memory_id_tracker.total_point_count() as PointOffsetType;

        assert_eq!(internal_id_mmap, internal_id_in_memory);

        if mutable_id_tracker
            .internal_id_with_behavior(point_id, common::types::DeferredBehavior::VisibleOnly)
            .is_some()
        {
            mutable_id_tracker.drop(point_id, None).unwrap();
        }
        mutable_id_tracker
            .set_link(point_id, internal_id_mmap)
            .unwrap();
        mutable_id_tracker
            .set_internal_version(internal_id_mmap, version)
            .unwrap();

        if in_memory_id_tracker
            .internal_id_with_behavior(point_id, common::types::DeferredBehavior::VisibleOnly)
            .is_some()
        {
            in_memory_id_tracker.drop(point_id, None).unwrap();
        }
        in_memory_id_tracker
            .set_link(point_id, internal_id_in_memory)
            .unwrap();
        in_memory_id_tracker
            .set_internal_version(internal_id_in_memory, version)
            .unwrap();
    }

    fn check_trackers(a: &InMemoryIdTracker, b: &MutableIdTracker) {
        for (external_id, internal_id) in a.point_mappings().iter_from(None) {
            assert_eq!(
                a.internal_version(internal_id).unwrap(),
                b.internal_version(internal_id).unwrap()
            );
            assert_eq!(a.external_id(internal_id), b.external_id(internal_id));
            assert_eq!(external_id, b.external_id(internal_id).unwrap());
            assert_eq!(
                a.external_id(internal_id).unwrap(),
                b.external_id(internal_id).unwrap()
            );
        }

        for (external_id, internal_id) in b.point_mappings().iter_from(None) {
            assert_eq!(
                a.internal_version(internal_id).unwrap(),
                b.internal_version(internal_id).unwrap()
            );
            assert_eq!(a.external_id(internal_id), b.external_id(internal_id));
            assert_eq!(external_id, a.external_id(internal_id).unwrap());
            assert_eq!(
                a.external_id(internal_id).unwrap(),
                b.external_id(internal_id).unwrap()
            );
        }
    }

    check_trackers(&in_memory_id_tracker, &mutable_id_tracker);

    // Persist and reload mutable tracker and test again
    mutable_id_tracker.mapping_flusher()().unwrap();
    mutable_id_tracker.versions_flusher()().unwrap();
    drop(mutable_id_tracker);
    let mutable_id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();

    check_trackers(&in_memory_id_tracker, &mutable_id_tracker);
}

/// Loading versions with a partial trailing entry should ignore the incomplete bytes
/// without modifying the file (read-only safe).
#[test]
fn test_load_versions_partial_tail_ignored() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let path = versions_path(dir.path());

    // Write 3 complete u64 entries (24 bytes) + 5 garbage bytes = 29 bytes
    let mut data = Vec::new();
    for v in [10u64, 20, 30] {
        data.extend_from_slice(&v.to_le_bytes());
    }
    data.extend_from_slice(&[0xFF; 5]);
    fs::write(&path, &data).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), 29);

    let versions = load_versions(&path).unwrap();
    assert_eq!(versions, vec![10, 20, 30]);

    // File must NOT be truncated by load (read-only operation)
    assert_eq!(fs::metadata(&path).unwrap().len(), 29);
}

/// Writing versions should truncate a partial trailing entry left from a previous crash,
/// then correctly write the new versions.
#[test]
fn test_store_versions_truncates_partial_tail() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let path = versions_path(dir.path());

    // Write 2 complete entries + 3 garbage bytes
    let mut data = Vec::new();
    for v in [10u64, 20] {
        data.extend_from_slice(&v.to_le_bytes());
    }
    data.extend_from_slice(&[0xFF; 3]);
    fs::write(&path, &data).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), 19);

    // Store a version change for internal_id=1
    let mut changes = BTreeMap::new();
    changes.insert(1u32, 99u64);
    store_version_changes(&path, &changes).unwrap();

    // File should be aligned and contain correct data
    let file_len = fs::metadata(&path).unwrap().len();
    assert_eq!(file_len % VERSION_ELEMENT_SIZE, 0);

    let versions = load_versions(&path).unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0], 10); // untouched
    assert_eq!(versions[1], 99); // updated
}

/// Writing versions past the current file end should extend the file via seek+write,
/// with zero-filled gaps (version 0 = DELETED_POINT_VERSION).
#[test]
fn test_store_versions_extends_without_set_len() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let path = versions_path(dir.path());

    // Write 2 initial entries
    let mut changes = BTreeMap::new();
    changes.insert(0u32, 100u64);
    changes.insert(1u32, 200u64);
    store_version_changes(&path, &changes).unwrap();

    let versions = load_versions(&path).unwrap();
    assert_eq!(versions, vec![100, 200]);

    // Now write at internal_id=5, leaving a gap at 2,3,4
    let mut changes = BTreeMap::new();
    changes.insert(5u32, 500u64);
    store_version_changes(&path, &changes).unwrap();

    let versions = load_versions(&path).unwrap();
    assert_eq!(versions.len(), 6);
    assert_eq!(versions[0], 100);
    assert_eq!(versions[1], 200);
    // Gap entries should be zero-filled (DELETED_POINT_VERSION)
    assert_eq!(versions[2], 0);
    assert_eq!(versions[3], 0);
    assert_eq!(versions[4], 0);
    assert_eq!(versions[5], 500);
}

/// Review finding (shadow durability): PR-B keeps a mutated point's active
/// (visible) head alive and shadows it with the deferred head, so a
/// deferred-mutated point stays visible to `VisibleOnly` readers. But the
/// persisted format is a single combined map, and `PointMappings::new` (the
/// load entry point) cannot reconstruct a shadow — each ext is partitioned
/// into exactly one track. The append-only change journal records only
/// `Insert(ext, internal_id)`, so on reload the later deferred insert
/// overwrites the active entry and the combined map collapses to
/// deferred-only.
///
/// This is a live-vs-reload divergence the PR introduces: on `dev` a deferred
/// write tombstones the active, so the point is `None` for `VisibleOnly` both
/// live and after reload (consistent). Here it is `Some(2)` live but `None`
/// after a plain mappings flush + reload. The reload state is also *torn*: the
/// active slot survives as a live orphan in the inverse map (so a `VisibleOnly`
/// scroll still surfaces the stale copy), while by-id resolution is broken.
///
/// The test isolates the persistence layer (no WAL replay); in the full system
/// the active head is only restored if the deferred op is still in the WAL and
/// gets re-applied, so durability hinges on flush-vs-WAL-truncate ordering.
#[test]
fn shadow_visible_head_survives_mapping_flush_reload() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let cutoff = Some(5 as PointOffsetType);
    let p7 = PointIdType::NumId(7);

    {
        let mut id_tracker = MutableIdTracker::open(segment_dir.path(), cutoff).unwrap();
        // Active head below the cutoff — the visible version.
        id_tracker.set_link(p7, 2).unwrap();
        id_tracker.set_internal_version(2, 1).unwrap();
        // Deferred head above the cutoff (in-place mutation) shadows the active.
        id_tracker.set_link(p7, 9).unwrap();
        id_tracker.set_internal_version(9, 2).unwrap();

        // Live: VisibleOnly readers still resolve the point to its active head.
        assert_eq!(
            id_tracker.internal_id_with_behavior(p7, DeferredBehavior::VisibleOnly),
            Some(2),
            "live: the visible (active) head should resolve",
        );

        assert_eq!(
            id_tracker.internal_id_with_behavior(p7, DeferredBehavior::WithDeferred),
            Some(9),
            "live: the visible (active) head should resolve",
        );

        id_tracker.mapping_flusher()().unwrap();
        id_tracker.versions_flusher()().unwrap();
    }

    // Reload from disk only (no WAL replay).
    let id_tracker = MutableIdTracker::open(segment_dir.path(), cutoff).unwrap();

    // The mapping collapsed to deferred-only: the combined map kept only the
    // last-written head (9), so a plain lookup resolves the deferred slot.
    assert_eq!(
        id_tracker.internal_id_with_behavior(p7, DeferredBehavior::VisibleOnly),
        Some(2)
    );
    assert_eq!(
        id_tracker.internal_id_with_behavior(p7, DeferredBehavior::WithDeferred),
        Some(9),
    );
    // Torn state: the active slot survived as a live orphan in the inverse map
    // (a VisibleOnly scroll would still surface this stale copy)
    assert_eq!(id_tracker.external_id(2), Some(p7));
    assert!(!id_tracker.is_deleted_point(2));
}

/// With versioned deletes, a delete is persisted with the version it was dropped with, and a
/// delete without a version as a plain delete. Unversioned, every delete is plain.
#[test]
fn deletes_persist_the_version_they_are_given() {
    for (versioning, expected) in [
        (
            DeleteVersioning::Versioned,
            [
                MappingChange::DeleteVersioned(PointIdType::NumId(1), 7),
                MappingChange::Delete(PointIdType::NumId(2)),
            ],
        ),
        (
            DeleteVersioning::Unversioned,
            [
                MappingChange::Delete(PointIdType::NumId(1)),
                MappingChange::Delete(PointIdType::NumId(2)),
            ],
        ),
    ] {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let mut tracker =
            MutableIdTracker::open_with_delete_versioning(dir.path(), None, versioning).unwrap();
        for id in 0..3 {
            tracker
                .set_link(PointIdType::NumId(id), id as PointOffsetType)
                .unwrap();
            tracker
                .set_internal_version(id as PointOffsetType, 3)
                .unwrap();
        }
        tracker.drop(PointIdType::NumId(1), Some(7)).unwrap();
        tracker.drop_internal(2, None).unwrap();
        // The slot's version changing before the flush does not change the persisted one
        tracker.set_internal_version(1, 99).unwrap();
        tracker.mapping_flusher()().unwrap();
        tracker.versions_flusher()().unwrap();
        drop(tracker);

        let file = fs::File::open(mappings_path(dir.path())).unwrap();
        let deletes: Vec<MappingChange> = read_mappings_iter(file)
            .map(Result::unwrap)
            .filter(|change| !matches!(change, MappingChange::Insert(..)))
            .collect();
        assert_eq!(deletes, expected, "{versioning:?}");
    }
}

/// Append-only mutations relocate a point within its segment: the mutated copy is written to a
/// fresh slot and `set_link` repoints the external id to it, tombstoning the old slot. Mappings
/// are flushed before versions, so a crash between the two leaves the relocation on disk while
/// the fresh slot has no version.
///
/// On reload the point must still resolve to its last fully persisted copy, the old slot, so that
/// WAL replay of the relocating operation finds and mutates it again. Dropping the point instead
/// loses it for good: the operation that created it is usually no longer in the WAL.
#[test]
fn relocation_without_persisted_version_keeps_previous_copy() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let relocated = PointIdType::NumId(203);
    let untouched = PointIdType::NumId(7);

    {
        let mut id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
        id_tracker.set_link(relocated, 0).unwrap();
        id_tracker.set_internal_version(0, 53).unwrap();
        id_tracker.set_link(untouched, 1).unwrap();
        id_tracker.set_internal_version(1, 54).unwrap();
        id_tracker.mapping_flusher()().unwrap();
        id_tracker.versions_flusher()().unwrap();

        // Relocate twice (clone-and-mutate), then crash after flushing mappings only
        id_tracker.set_link(relocated, 2).unwrap();
        id_tracker.set_internal_version(2, 600).unwrap();
        id_tracker.set_link(relocated, 3).unwrap();
        id_tracker.set_internal_version(3, 601).unwrap();
        id_tracker.mapping_flusher()().unwrap();
    }

    let mut id_tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    let to_clean = id_tracker.fix_inconsistencies().unwrap();

    assert_eq!(
        id_tracker.internal_id_with_behavior(relocated, DeferredBehavior::WithDeferred),
        Some(0)
    );
    assert_eq!(id_tracker.internal_version(0), Some(53));
    assert_eq!(id_tracker.external_id(0), Some(relocated));
    assert!(!id_tracker.is_deleted_point(0));
    assert_eq!(
        id_tracker.internal_id_with_behavior(untouched, DeferredBehavior::WithDeferred),
        Some(1)
    );
    assert!(
        !to_clean.contains(&0),
        "the previous copy must not be cleaned up",
    );

    // The unversioned slots stay allocated, so new points never reuse their storage
    assert_eq!(id_tracker.total_point_count(), 4);
    assert_eq!(id_tracker.available_point_count(), 2);
    assert!(id_tracker.is_deleted_point(2));
    assert!(id_tracker.is_deleted_point(3));
}

/// Every prefix truncation AND every ext4-style zero-extended tail across a newly appended
/// CRC32C-framed batch must recover cleanly to the exact previous frame boundary without ever
/// silently applying a torn insert, delete, or versioned delete.
#[test]
fn test_framed_mappings_power_loss_sweep() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let victim = PointIdType::NumId(0x0000_0000_0000_002a); // id = 42
    let target = PointIdType::NumId(0x0000_0001_0000_002a); // shares low 32 bits with `victim`
    let uuid_point =
        PointIdType::Uuid(Uuid::parse_str("12345678-1234-5678-9abc-def012345678").unwrap());

    let mappings_file = mappings_path(segment_dir.path());
    let batch1_len: usize;
    let pristine: Vec<u8>;
    {
        let mut tracker = MutableIdTracker::open_with_delete_versioning(
            segment_dir.path(),
            None,
            DeleteVersioning::Versioned,
        )
        .unwrap();

        // Batch 1 (committed)
        tracker.set_link(victim, 0).unwrap();
        tracker.set_internal_version(0, 10).unwrap();
        tracker.set_link(target, 1).unwrap();
        tracker.set_internal_version(1, 11).unwrap();
        tracker.mapping_flusher()().unwrap();
        tracker.versions_flusher()().unwrap();
        batch1_len = fs::metadata(&mappings_file).unwrap().len() as usize;
        assert!(batch1_len > 0);

        // Batch 2 (mix of delete sharing low bits with `victim`, versioned delete, and inserts)
        tracker.drop(target, Some(20)).unwrap();
        tracker.set_link(uuid_point, 2).unwrap();
        tracker.set_link(PointIdType::NumId(9999), 3).unwrap();
        tracker.mapping_flusher()().unwrap();
        pristine = fs::read(&mappings_file).unwrap();
        assert!(pristine.len() > batch1_len);
    }

    // Sweep every single cut point inside batch 2 for both prefix truncation and zero-extended tail
    for cut in batch1_len..pristine.len() {
        for zero_extend in [false, true] {
            let mut mangled = pristine[..cut].to_vec();
            if zero_extend {
                mangled.resize(pristine.len(), 0);
                // If the trailing bytes of `pristine` were already 0x00 (e.g. high bytes of a
                // small u32 slot), zero-extending produces the intact file itself.
                if mangled == pristine {
                    continue;
                }
            }
            fs::write(&mappings_file, &mangled).unwrap();

            let loaded = MutableIdTracker::open(segment_dir.path(), None).unwrap_or_else(|err| {
                panic!("cut={cut}, zero_extend={zero_extend} must recover cleanly: {err}")
            });

            // File must be truncated cleanly back to batch 1 boundary
            assert_eq!(
                fs::metadata(&mappings_file).unwrap().len() as usize,
                batch1_len,
                "cut={cut}, zero_extend={zero_extend} must truncate torn batch 2",
            );
            // `victim` must NEVER be silently deleted by a zero-torn Delete(target), and `target`
            // must remain live at slot 1 since batch 2 did not complete.
            assert_eq!(
                loaded.internal_id_with_behavior(victim, DeferredBehavior::WithDeferred),
                Some(0),
                "cut={cut}, zero_extend={zero_extend} must preserve victim",
            );
            assert_eq!(
                loaded.internal_id_with_behavior(target, DeferredBehavior::WithDeferred),
                Some(1),
                "cut={cut}, zero_extend={zero_extend} must preserve target",
            );
            assert_eq!(
                loaded.internal_id_with_behavior(uuid_point, DeferredBehavior::WithDeferred),
                None,
                "cut={cut}, zero_extend={zero_extend} must not expose partial batch 2",
            );
        }
    }

    // Also verify all-zero tail appended after a complete batch (ext4 i_size extended with zeros)
    let mut with_zero_tail = pristine.clone();
    with_zero_tail.extend_from_slice(&[0u8; 4096]);
    fs::write(&mappings_file, &with_zero_tail).unwrap();
    let mut loaded = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    assert_eq!(
        fs::metadata(&mappings_file).unwrap().len() as usize,
        pristine.len(),
    );
    assert_eq!(
        loaded.internal_id_with_behavior(uuid_point, DeferredBehavior::WithDeferred),
        Some(2),
    );

    // Subsequent flushes after truncation must append cleanly and reload
    loaded.set_link(PointIdType::NumId(10000), 4).unwrap();
    loaded.set_internal_version(4, 30).unwrap();
    loaded.mapping_flusher()().unwrap();
    loaded.versions_flusher()().unwrap();
    drop(loaded);

    let reopened = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    assert_eq!(
        reopened
            .internal_id_with_behavior(PointIdType::NumId(10000), DeferredBehavior::WithDeferred),
        Some(4),
    );
}

/// Bit-flip corruption inside a committed frame followed by another frame must fail loudly
/// instead of silently truncating acknowledged entries after it.
#[test]
fn test_framed_mappings_mid_file_crc_corruption_errors() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mappings_file = mappings_path(segment_dir.path());

    let frame1_len: usize;
    {
        let mut tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
        tracker.set_link(PointIdType::NumId(1), 0).unwrap();
        tracker.set_internal_version(0, 1).unwrap();
        tracker.mapping_flusher()().unwrap();
        tracker.versions_flusher()().unwrap();
        frame1_len = fs::metadata(&mappings_file).unwrap().len() as usize;

        tracker.set_link(PointIdType::NumId(2), 1).unwrap();
        tracker.set_internal_version(1, 2).unwrap();
        tracker.mapping_flusher()().unwrap();
        tracker.versions_flusher()().unwrap();
    }

    // Flip a bit inside the first frame's payload (after its 13-byte header)
    let mut bytes = fs::read(&mappings_file).unwrap();
    assert!(bytes.len() > frame1_len);
    bytes[14] ^= 0xFF;
    fs::write(&mappings_file, &bytes).unwrap();

    let err = MutableIdTracker::open(segment_dir.path(), None).unwrap_err();
    assert!(
        err.to_string().contains("CRC32C mismatch"),
        "expected CRC32C mismatch error, got: {err}",
    );
    assert_eq!(
        fs::metadata(&mappings_file).unwrap().len() as usize,
        bytes.len(),
        "mid-file payload corruption must not truncate valid frames after it",
    );
}

/// Bit-flip corruption in a frame header's `payload_len` (even one that stretches past EOF)
/// must fail with a header CRC mismatch instead of being misclassified as a truncated tail and
/// silently deleting subsequent valid frames.
#[test]
fn test_framed_mappings_mid_file_header_length_corruption_errors() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mappings_file = mappings_path(segment_dir.path());

    let frame1_len: usize;
    {
        let mut tracker = MutableIdTracker::open(segment_dir.path(), None).unwrap();
        tracker.set_link(PointIdType::NumId(1), 0).unwrap();
        tracker.set_internal_version(0, 1).unwrap();
        tracker.mapping_flusher()().unwrap();
        tracker.versions_flusher()().unwrap();
        frame1_len = fs::metadata(&mappings_file).unwrap().len() as usize;

        tracker.set_link(PointIdType::NumId(2), 1).unwrap();
        tracker.set_internal_version(1, 2).unwrap();
        tracker.mapping_flusher()().unwrap();
        tracker.versions_flusher()().unwrap();
    }

    // Flip a single bit in frame 1's `payload_len` (bytes 1..5), changing 13 -> 269 (past EOF)
    let mut bytes = fs::read(&mappings_file).unwrap();
    assert!(bytes.len() > frame1_len);
    assert_eq!(u32::from_le_bytes(bytes[1..5].try_into().unwrap()), 13);
    bytes[2] ^= 0x01; // 13 -> 269
    assert!(269 > bytes.len());
    fs::write(&mappings_file, &bytes).unwrap();

    let err = MutableIdTracker::open(segment_dir.path(), None).unwrap_err();
    assert!(
        err.to_string()
            .contains("CRC32C mismatch in mapping frame header"),
        "expected header CRC32C mismatch error, got: {err}",
    );
    assert_eq!(
        fs::metadata(&mappings_file).unwrap().len() as usize,
        bytes.len(),
        "damaged frame length must not truncate valid frames after it",
    );
}

/// Pre-upgrade legacy unframed logs that suffered an ext4 power-loss zero-extended tail (including
/// mid-entry zeroing of an Insert's slot into an already-owned live slot, as in #12403) must
/// recover cleanly without losing previously committed points, while keeping legitimate legacy
/// relinks and deleted-slot reuses.
#[test]
fn test_legacy_unframed_zero_tail_recovery() {
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mappings_file = mappings_path(segment_dir.path());

    // Exact #12403 layout:
    //   Entry 0: legacy InsertNum(point 4420 -> slot 0)
    //   Entry 1: torn legacy InsertNum(point 4409 -> slot 0, slot bytes zeroed on power loss)
    //   Tail:    26 zero bytes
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

    let LoadedMappings {
        mappings,
        abandoned_relocations: _,
        read_to,
    } = load_mappings(&mappings_file, None, |_| true).unwrap();
    assert_eq!(read_to, entry0_len);
    assert_eq!(fs::metadata(&mappings_file).unwrap().len(), entry0_len);
    assert_eq!(
        mappings
            .internal_id_with_behavior(&PointIdType::NumId(4420), DeferredBehavior::VisibleOnly),
        Some(0),
    );
    assert_eq!(
        mappings
            .internal_id_with_behavior(&PointIdType::NumId(4409), DeferredBehavior::VisibleOnly),
        None,
    );

    // A legitimate legacy relink of the SAME external_id back to its own slot before a zero tail
    // must NOT be treated as a slot collision.
    let mut relink_legacy = Vec::new();
    write_entry(
        &mut relink_legacy,
        MappingChange::Insert(PointIdType::NumId(4420), 0),
    )
    .unwrap();
    write_entry(
        &mut relink_legacy,
        MappingChange::Insert(PointIdType::NumId(4420), 0),
    )
    .unwrap();
    let valid_len = relink_legacy.len() as u64;
    relink_legacy.extend_from_slice(&[0u8; 16]);
    fs::write(&mappings_file, &relink_legacy).unwrap();

    let LoadedMappings {
        mappings,
        abandoned_relocations: _,
        read_to,
    } = load_mappings(&mappings_file, None, |_| true).unwrap();
    assert_eq!(read_to, valid_len);
    assert_eq!(
        mappings
            .internal_id_with_behavior(&PointIdType::NumId(4420), DeferredBehavior::VisibleOnly),
        Some(0),
    );

    // Legitimate reuse of a deleted slot (`Insert(A, 0), Delete(A), Insert(B, 0)`) before a zero
    // tail must NOT be discarded because slot 0 has no live owner.
    let mut reuse_legacy = Vec::new();
    write_entry(
        &mut reuse_legacy,
        MappingChange::Insert(PointIdType::NumId(4420), 0),
    )
    .unwrap();
    write_entry(
        &mut reuse_legacy,
        MappingChange::Delete(PointIdType::NumId(4420)),
    )
    .unwrap();
    write_entry(
        &mut reuse_legacy,
        MappingChange::Insert(PointIdType::NumId(4409), 0),
    )
    .unwrap();
    let reuse_valid_len = reuse_legacy.len() as u64;
    reuse_legacy.extend_from_slice(&[0u8; 16]);
    fs::write(&mappings_file, &reuse_legacy).unwrap();

    let LoadedMappings {
        mappings,
        abandoned_relocations: _,
        read_to,
    } = load_mappings(&mappings_file, None, |_| true).unwrap();
    assert_eq!(read_to, reuse_valid_len);
    assert_eq!(fs::metadata(&mappings_file).unwrap().len(), reuse_valid_len);
    assert_eq!(
        mappings
            .internal_id_with_behavior(&PointIdType::NumId(4420), DeferredBehavior::VisibleOnly),
        None,
    );
    assert_eq!(
        mappings
            .internal_id_with_behavior(&PointIdType::NumId(4409), DeferredBehavior::VisibleOnly),
        Some(0),
    );
}
