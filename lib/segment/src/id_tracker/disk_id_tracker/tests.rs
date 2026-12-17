use ahash::AHashMap;
use common::types::DeferredBehavior;
use common::universal_io::{MmapFile, MmapFs, Populate};
use rand::SeedableRng as _;
use rand::rngs::StdRng;
use tempfile::Builder;

use super::{DiskIdTracker, ReadOnlyDiskIdTracker, VersionsFormat, compact_versions};
use crate::id_tracker::compressed::compressed_point_mappings::CompressedPointMappings;
use crate::id_tracker::delete_versions::DeleteGating;
use crate::id_tracker::immutable_id_tracker::ImmutableIdTracker;
use crate::id_tracker::in_memory_id_tracker::InMemoryIdTracker;
use crate::id_tracker::read_only_tracker_enum::ReadOnlyIdTrackerEnum;
use crate::id_tracker::{IdTracker, IdTrackerRead};
use crate::types::{PointIdType, SeqNumberType};

/// Random data source shared by both trackers so parity can be asserted.
fn make_data(seed: u64) -> (Vec<SeqNumberType>, CompressedPointMappings) {
    let mut rng = StdRng::seed_from_u64(seed);
    let in_memory = InMemoryIdTracker::random(&mut rng, 5_000, 4_200, 32);
    let (versions, mappings) = in_memory.into_internal();
    (versions, CompressedPointMappings::from_mappings(mappings))
}

fn build_immutable(
    versions: &[SeqNumberType],
    mappings: CompressedPointMappings,
) -> ImmutableIdTracker<MmapFile> {
    let dir = Builder::new().prefix("imm").tempdir().unwrap();
    let tracker = ImmutableIdTracker::new(&MmapFs, dir.path(), versions, mappings).unwrap();
    // Keep the dir alive for the tracker's lifetime by leaking it (test-only).
    std::mem::forget(dir);
    tracker
}

/// Assert every read-path method agrees between two trackers built from the
/// same data.
fn assert_read_parity<A: IdTrackerRead, B: IdTrackerRead>(reference: &A, candidate: &B) {
    assert_eq!(reference.total_point_count(), candidate.total_point_count());
    assert_eq!(
        reference.deleted_point_count(),
        candidate.deleted_point_count()
    );
    assert_eq!(
        reference.available_point_count(),
        candidate.available_point_count()
    );

    let reference_iter: Vec<_> = reference.point_mappings().iter_from(None).collect();
    let candidate_iter: Vec<_> = candidate.point_mappings().iter_from(None).collect();
    assert_eq!(reference_iter, candidate_iter, "iter_from(None) mismatch");

    for (external_id, offset) in &reference_iter {
        assert_eq!(
            candidate.internal_id_with_behavior(*external_id, DeferredBehavior::VisibleOnly),
            Some(*offset),
        );
        assert_eq!(candidate.external_id(*offset), Some(*external_id));
    }

    // Cover every offset, including build-deleted ones.
    for offset in 0..reference.total_point_count() as u32 {
        assert_eq!(
            reference.external_id(offset),
            candidate.external_id(offset),
            "external_id mismatch at {offset}",
        );
        assert_eq!(
            reference.is_deleted_point(offset),
            candidate.is_deleted_point(offset),
            "is_deleted mismatch at {offset}",
        );
        assert_eq!(
            reference.internal_version(offset),
            candidate.internal_version(offset),
            "version mismatch at {offset}",
        );
    }
}

/// Assert every batch lookup agrees with its single-point counterpart,
/// including missing ids, duplicates, deleted points and out-of-range offsets.
fn assert_batch_parity<T: IdTrackerRead>(tracker: &T) {
    let live: Vec<(PointIdType, u32)> = tracker.point_mappings().iter_from(None).collect();

    // External ids to probe: every live id, ids that are absent, a duplicate.
    let mut external_ids: Vec<PointIdType> = live.iter().map(|&(id, _)| id).collect();
    external_ids.push(PointIdType::NumId(u64::MAX));
    external_ids.push(PointIdType::Uuid(uuid::Uuid::from_u128(u128::MAX)));
    if let Some(&first) = external_ids.first() {
        external_ids.push(first);
    }

    let mut resolved: Vec<(PointIdType, u32)> = Vec::new();
    tracker
        .resolve_external_ids(
            external_ids.iter().copied(),
            DeferredBehavior::VisibleOnly,
            |external_id, offset| resolved.push((external_id, offset)),
        )
        .unwrap();
    let expected: Vec<(PointIdType, u32)> = external_ids
        .iter()
        .filter_map(|&external_id| {
            tracker
                .internal_id_with_behavior(external_id, DeferredBehavior::VisibleOnly)
                .map(|offset| (external_id, offset))
        })
        .collect();
    assert_eq!(resolved, expected, "resolve_external_ids mismatch");

    // Offsets to probe: every offset (live and deleted), out-of-range ones,
    // and a duplicate.
    let mut offsets: Vec<u32> = (0..tracker.total_point_count() as u32 + 10).collect();
    offsets.push(0);

    let mut batch_external_ids: AHashMap<u32, PointIdType> = AHashMap::new();
    tracker
        .external_ids_batch(offsets.iter().copied(), |internal_id, external_id| {
            batch_external_ids.insert(internal_id, external_id);
        })
        .unwrap();
    let mut batch_versions: AHashMap<u32, SeqNumberType> = AHashMap::new();
    tracker
        .internal_versions_batch(offsets.iter().copied(), |internal_id, version| {
            batch_versions.insert(internal_id, version);
        })
        .unwrap();
    for &offset in &offsets {
        assert_eq!(
            batch_external_ids.get(&offset).copied(),
            tracker.external_id(offset),
            "external_ids_batch mismatch at {offset}",
        );
        assert_eq!(
            batch_versions.get(&offset).copied(),
            tracker.internal_version(offset),
            "internal_versions_batch mismatch at {offset}",
        );
    }

    // Empty inputs stay empty.
    tracker
        .external_ids_batch(std::iter::empty(), |_, _| {
            panic!("no ids expected for empty input")
        })
        .unwrap();
    tracker
        .internal_versions_batch(std::iter::empty(), |_, _| {
            panic!("no versions expected for empty input")
        })
        .unwrap();
    tracker
        .resolve_external_ids(std::iter::empty(), DeferredBehavior::VisibleOnly, |_, _| {
            panic!("no pairs expected for empty input")
        })
        .unwrap();
}

#[test]
fn batch_lookups_match_single() {
    let (versions, mappings) = make_data(8);

    // Trait defaults on the in-RAM tracker.
    let immutable = build_immutable(&versions, mappings.clone());
    assert_batch_parity(&immutable);

    // Batched overrides on both disk trackers.
    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let disk = DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();
    assert_batch_parity(&disk);

    let read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert_batch_parity(&read_only);
}

#[test]
fn disk_matches_immutable() {
    let (versions, mappings) = make_data(1);
    let immutable = build_immutable(&versions, mappings.clone());

    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let disk = DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    assert_read_parity(&immutable, &disk);
}

#[test]
fn read_only_matches_immutable() {
    let (versions, mappings) = make_data(2);
    let immutable = build_immutable(&versions, mappings.clone());

    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    // Writing the files also validates the on-disk format round-trips.
    let _disk = DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    let read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert_read_parity(&immutable, &read_only);
}

#[test]
fn iter_from_boundaries() {
    let (versions, mappings) = make_data(3);
    let immutable = build_immutable(&versions, mappings.clone());

    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let disk = DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    let ids: Vec<_> = immutable.point_mappings().iter_external().collect();
    let starts = [
        None,
        Some(PointIdType::NumId(0)),
        Some(PointIdType::NumId(u64::MAX)),
        Some(PointIdType::Uuid(uuid::Uuid::from_u128(0))),
        Some(PointIdType::Uuid(uuid::Uuid::from_u128(u128::MAX))),
        Some(ids[ids.len() / 4]),
        Some(ids[ids.len() * 3 / 4]),
    ];
    for start in starts {
        let expected: Vec<_> = immutable.point_mappings().iter_from(start).collect();
        let actual: Vec<_> = disk.point_mappings().iter_from(start).collect();
        assert_eq!(expected, actual, "iter_from({start:?}) mismatch");
    }
}

#[test]
fn detect_and_load_selects_disk_format() {
    let (versions, mappings) = make_data(6);
    let immutable = build_immutable(&versions, mappings.clone());

    // A disk-format segment.
    let disk_dir = Builder::new().prefix("disk").tempdir().unwrap();
    let _disk =
        DiskIdTracker::<MmapFile>::new(&MmapFs, disk_dir.path(), &versions, mappings).unwrap();
    let loaded = ReadOnlyIdTrackerEnum::<MmapFile>::detect_and_load(
        &MmapFs,
        disk_dir.path(),
        None,
        None,
        Populate::No,
        DeleteGating::Immediate,
    )
    .unwrap();
    assert_eq!(loaded.name(), "read-only disk id tracker");
    assert_read_parity(&immutable, &loaded);

    // An immutable-format segment loads as the immutable reader.
    let (versions2, mappings2) = make_data(7);
    let imm_dir = Builder::new().prefix("imm").tempdir().unwrap();
    let _imm = ImmutableIdTracker::<MmapFile>::new(&MmapFs, imm_dir.path(), &versions2, mappings2)
        .unwrap();
    let loaded = ReadOnlyIdTrackerEnum::<MmapFile>::detect_and_load(
        &MmapFs,
        imm_dir.path(),
        None,
        None,
        Populate::No,
        DeleteGating::Immediate,
    )
    .unwrap();
    assert_eq!(loaded.name(), "read-only immutable id tracker");

    // An empty segment (no mapping files) falls back to the appendable reader.
    let empty_dir = Builder::new().prefix("empty").tempdir().unwrap();
    let loaded = ReadOnlyIdTrackerEnum::<MmapFile>::detect_and_load(
        &MmapFs,
        empty_dir.path(),
        None,
        None,
        Populate::No,
        DeleteGating::Immediate,
    )
    .unwrap();
    assert_eq!(loaded.name(), "read-only appendable id tracker");
}

#[test]
fn is_uuid_sidecar_written_and_listed() {
    let (versions, mappings) = make_data(8);
    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let disk = DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    let is_uuid_file = super::on_disk_format::is_uuid_path(dir.path());
    assert!(is_uuid_file.is_file());
    assert!(disk.files().contains(&is_uuid_file));
    assert!(disk.immutable_files().contains(&is_uuid_file));

    let read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert!(read_only.files().contains(&is_uuid_file));
}

#[test]
fn iter_random_yields_all_live_points() {
    use std::collections::HashSet;

    let (versions, mappings) = make_data(9);
    let immutable = build_immutable(&versions, mappings.clone());
    let expected: HashSet<(PointIdType, u32)> =
        immutable.point_mappings().iter_from(None).collect();

    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let disk = DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    // A random-order full drain must cover exactly the live set, once each.
    let random: Vec<(PointIdType, u32)> = disk.point_mappings().iter_random_visible().collect();
    let random_set: HashSet<(PointIdType, u32)> = random.iter().copied().collect();
    assert_eq!(
        random.len(),
        random_set.len(),
        "iter_random yielded duplicates"
    );
    assert_eq!(random_set, expected, "iter_random must cover the live set");
    // It should genuinely be reordered, not the sorted iter_from sequence.
    let ordered: Vec<(PointIdType, u32)> = disk.point_mappings().iter_from(None).collect();
    assert_ne!(random, ordered, "iter_random should not be in sorted order");
}

#[test]
fn deletion_and_live_reload() {
    let (versions, mappings) = make_data(5);
    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let mut disk =
        DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    // A reader opened before the deletions; it will pick them up via live_reload.
    let mut read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();

    let to_delete: Vec<(PointIdType, u32)> =
        disk.point_mappings().iter_from(None).take(50).collect();

    for (external_id, _) in &to_delete {
        disk.drop(*external_id, None).unwrap();
    }
    // Writable tracker: deletions are hidden immediately.
    for (external_id, offset) in &to_delete {
        assert_eq!(
            disk.internal_id_with_behavior(*external_id, DeferredBehavior::VisibleOnly),
            None,
        );
        assert!(disk.is_deleted_point(*offset));
        assert_eq!(disk.external_id(*offset), None);
    }
    // Persist deletions so the reader can observe them.
    disk.mapping_flusher()().unwrap();
    disk.versions_flusher()().unwrap();

    let result = read_only.live_reload(&MmapFs).unwrap();
    let mut reported = result.deleted.clone();
    reported.sort_unstable();
    let mut expected: Vec<u32> = to_delete.iter().map(|(_, offset)| *offset).collect();
    expected.sort_unstable();
    assert_eq!(reported, expected, "live_reload delta mismatch");
    assert!(result.inserted.is_empty());

    // After reload, the reader hides the deleted points on every path.
    for (external_id, offset) in &to_delete {
        assert_eq!(
            read_only.internal_id_with_behavior(*external_id, DeferredBehavior::VisibleOnly),
            None,
        );
        assert!(read_only.is_deleted_point(*offset));
        assert_eq!(read_only.external_id(*offset), None);
    }

    // The reader keeps its deleted count in step with the deleted set, and a reload with
    // nothing new leaves it alone.
    assert_eq!(read_only.deleted_point_count(), disk.deleted_point_count());
    assert!(read_only.live_reload(&MmapFs).unwrap().deleted.is_empty());
    assert_eq!(read_only.deleted_point_count(), disk.deleted_point_count());

    // Batch lookups agree with the single-point paths after the deletions too.
    assert_batch_parity(&disk);
    assert_batch_parity(&read_only);
}

/// The writable tracker's cached deleted count follows every delete path, counts a point once,
/// and matches a fresh count after reopening.
#[test]
fn deleted_count_follows_drops() {
    let (versions, mappings) = make_data(6);
    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let mut disk =
        DiskIdTracker::<MmapFile>::new(&MmapFs, dir.path(), &versions, mappings).unwrap();

    let bitslice_count =
        |disk: &DiskIdTracker<MmapFile>| disk.deleted_point_bitslice().count_ones();
    let initial = disk.deleted_point_count();
    assert_eq!(initial, bitslice_count(&disk));

    let live: Vec<(PointIdType, u32)> = disk.point_mappings().iter_from(None).take(20).collect();
    let (by_external, by_internal) = live.split_at(10);

    for (external_id, _) in by_external {
        disk.drop(*external_id, None).unwrap();
    }
    // Dropping again by external id finds nothing live.
    disk.drop(by_external[0].0, None).unwrap();
    assert_eq!(disk.deleted_point_count(), initial + 10);

    for (_, offset) in by_internal {
        disk.drop_internal(*offset, None).unwrap();
    }
    // An already deleted slot, by either path, is not counted twice.
    disk.drop_internal(by_internal[0].1, None).unwrap();
    disk.drop_internal(by_external[0].1, None).unwrap();
    assert_eq!(disk.deleted_point_count(), initial + 20);
    assert_eq!(disk.deleted_point_count(), bitslice_count(&disk));

    disk.mapping_flusher()().unwrap();
    disk.versions_flusher()().unwrap();
    let expected = disk.deleted_point_count();
    drop(disk);

    let reopened = DiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert_eq!(reopened.deleted_point_count(), expected);
    let read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert_eq!(read_only.deleted_point_count(), expected);
}

/// Live-reload staleness regression (audit cases 1+2): the `deleted` file is
/// mutated in place, so `live_reload` must open a fresh handle rather than
/// `reopen()` a held one. Driven over `DiskCacheFs`, where the stale cache
/// actually reproduces (mmap readers are read-through and can't catch it).
#[test]
fn deletion_and_live_reload_disk_cache() {
    let _scope = common::ambient::test_guard();
    use std::sync::Arc;

    use common::universal_io::{
        DiskCache, DiskCacheConfig, DiskCacheFs, DiskCacheFsContext, UniversalReadFs,
    };

    use crate::id_tracker::immutable_id_tracker::read_only::ReadOnlyImmutableIdTracker;

    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let remote_root = dir.path().join("remote");
    let local_root = dir.path().join("local");
    let immutable_path = remote_root.join("immutable_tracker");
    let disk_path = remote_root.join("disk_tracker");
    fs_err::create_dir_all(&immutable_path).unwrap();
    fs_err::create_dir_all(&disk_path).unwrap();
    fs_err::create_dir_all(&local_root).unwrap();

    // The writers work on the "remote" directly; the readers mirror it into
    // `local_root` through the disk cache.
    let (versions, mappings) = make_data(6);
    let mut immutable =
        ImmutableIdTracker::<MmapFile>::new(&MmapFs, &immutable_path, &versions, mappings.clone())
            .unwrap();
    let mut disk =
        DiskIdTracker::<MmapFile>::new(&MmapFs, &disk_path, &versions, mappings).unwrap();

    let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
        config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
        remote: Default::default(),
    })
    .unwrap();
    // Both trackers' `open` reads the whole pre-deletion deleted bitmap, so
    // the state this test must escape ends up in the readers' local caches.
    let mut read_only_immutable = ReadOnlyImmutableIdTracker::<DiskCache<MmapFile>>::open(
        &cache_fs,
        &immutable_path,
        DeleteGating::Immediate,
    )
    .unwrap();
    let mut read_only_disk =
        ReadOnlyDiskIdTracker::<DiskCache<MmapFile>>::open(&cache_fs, &disk_path, Populate::No)
            .unwrap();

    let to_delete: Vec<(PointIdType, u32)> = immutable
        .point_mappings()
        .iter_from(None)
        .take(50)
        .collect();
    for (external_id, _) in &to_delete {
        immutable.drop(*external_id, None).unwrap();
        disk.drop(*external_id, None).unwrap();
    }
    immutable.mapping_flusher()().unwrap();
    immutable.versions_flusher()().unwrap();
    disk.mapping_flusher()().unwrap();
    disk.versions_flusher()().unwrap();

    let mut expected: Vec<u32> = to_delete.iter().map(|(_, offset)| *offset).collect();
    expected.sort_unstable();

    for result in [
        read_only_immutable.live_reload(&cache_fs).unwrap(),
        read_only_disk.live_reload(&cache_fs).unwrap(),
    ] {
        assert_eq!(result.deleted, expected, "live_reload delta mismatch");
        assert!(result.inserted.is_empty());
    }

    // After reload, both readers hide the deleted points on every path.
    for (external_id, offset) in &to_delete {
        assert_eq!(
            read_only_immutable
                .internal_id_with_behavior(*external_id, DeferredBehavior::VisibleOnly),
            None,
        );
        assert!(read_only_immutable.is_deleted_point(*offset));
        assert_eq!(read_only_immutable.external_id(*offset), None);

        assert_eq!(
            read_only_disk.internal_id_with_behavior(*external_id, DeferredBehavior::VisibleOnly),
            None,
        );
        assert!(read_only_disk.is_deleted_point(*offset));
        assert_eq!(read_only_disk.external_id(*offset), None);
    }
}

/// The on-disk layout must keep headers and every section start aligned to
/// `SECTION_ALIGN`, so the files stay mmap+transmute-friendly (`u128` requires
/// 16-byte alignment). Also pins the store/parse padding agreement: parsed
/// offsets must land exactly at the section ends implied by the written bytes.
#[test]
fn on_disk_sections_are_aligned() {
    use super::on_disk_format::{
        E2I_HEADER_SIZE, E2iHeader, I2E_HEADER_SIZE, I2eHeader, NUM_ENTRY_SIZE, SECTION_ALIGN,
        UUID_ENTRY_SIZE, store_e2i, store_i2e,
    };

    assert_eq!(I2E_HEADER_SIZE % SECTION_ALIGN, 0);
    assert_eq!(E2I_HEADER_SIZE % SECTION_ALIGN, 0);

    // Several seeds so both runs hit block-count/entry-count parities that
    // require actual padding bytes.
    for seed in [1, 2, 3] {
        let (_versions, mappings) = make_data(seed);

        let mut i2e_bytes = Vec::new();
        store_i2e(&mappings, &mut i2e_bytes).unwrap();
        let i2e = I2eHeader::parse(&i2e_bytes).unwrap();
        assert_eq!(i2e.data_offset % SECTION_ALIGN, 0);
        assert_eq!(
            i2e_bytes.len() as u64,
            i2e.data_offset + i2e.total * 16,
            "i2e file length must match the parsed layout",
        );

        let mut e2i_bytes = Vec::new();
        store_e2i(&mappings, &mut e2i_bytes).unwrap();
        let e2i = E2iHeader::parse(&e2i_bytes).unwrap();
        assert_eq!(e2i.num_sparse_offset % SECTION_ALIGN, 0);
        assert_eq!(e2i.uuid_sparse_offset % SECTION_ALIGN, 0);
        assert_eq!(e2i.num_run_offset % SECTION_ALIGN, 0);
        assert_eq!(e2i.uuid_run_offset % SECTION_ALIGN, 0);
        assert_eq!(
            e2i_bytes.len() as u64,
            e2i.uuid_run_offset + e2i.uuid_count * UUID_ENTRY_SIZE,
            "e2i file length must match the parsed layout",
        );
        // The parsed offsets must also cover the written sections exactly.
        assert!(e2i.uuid_sparse_offset >= e2i.num_sparse_offset + e2i.num_blocks() * 8);
        assert!(e2i.num_run_offset >= e2i.uuid_sparse_offset + e2i.uuid_blocks() * 16);
        assert!(e2i.uuid_run_offset >= e2i.num_run_offset + e2i.num_count * NUM_ENTRY_SIZE);
    }
}

#[test]
fn compact_versions_roundtrip() {
    let (versions, mappings) = make_data(9);
    let immutable = build_immutable(&versions, mappings.clone());

    let dir = Builder::new().prefix("disk").tempdir().unwrap();
    let mut disk = DiskIdTracker::<MmapFile>::new_with_versions_format(
        &MmapFs,
        dir.path(),
        &versions,
        mappings,
        VersionsFormat::Compact,
    )
    .unwrap();
    assert!(!dir.path().join("id_tracker.versions").exists());
    assert!(
        disk.files()
            .contains(&compact_versions::compact_versions_path(dir.path()))
    );

    let read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert_read_parity(&immutable, &read_only);
    assert_batch_parity(&read_only);

    // A live point's version change is persisted on flush, a deletion is not
    let mut live = disk.point_mappings().iter_internal();
    let (updated, dropped) = (live.next().unwrap(), live.next().unwrap());
    drop(live);
    disk.set_internal_version(updated, 1_000_000).unwrap();
    disk.drop_internal(dropped, None).unwrap();
    disk.versions_flusher()().unwrap();
    disk.mapping_flusher()().unwrap();

    let reopened = DiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    let read_only =
        ReadOnlyDiskIdTracker::<MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
    assert_eq!(reopened.internal_version(updated), Some(1_000_000));
    assert_eq!(read_only.internal_version(updated), Some(1_000_000));
    assert!(reopened.is_deleted_point(dropped));
    assert!(read_only.is_deleted_point(dropped));
}
