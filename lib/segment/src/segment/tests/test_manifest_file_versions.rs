//! A segment manifest keeps a file's version while the file's size and modification time stay
//! the same, even when the version tracker would report a newer one.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, SystemTime};

use common::ambient;
use fs_err as fs;
use tempfile::Builder;

use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_vector};
use crate::entry::entry_point::{SegmentEntry as _, StorageSegmentEntry as _};
use crate::entry::snapshot_entry::SnapshotEntry as _;
use crate::payload_json;
use crate::payload_storage::PayloadStorage as _;
use crate::segment::Segment;
use crate::segment::file_observations::Observe;
use crate::segment_constructor::load_segment;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::Distance;
use crate::utils::path::strip_prefix;
use crate::vector_storage::VectorStorage as _;

/// Set the modification time of every file under `dir` to a minute ago, so it's old enough for
/// its size and modification time to be trusted
fn age_files(dir: &Path) {
    let modified = SystemTime::now() - Duration::from_secs(60);

    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();

        if path.is_dir() {
            age_files(&path);
        } else {
            let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.file().set_modified(modified).unwrap();
        }
    }
}

/// Size and modification time of each vector storage file, by path relative to the segment
fn vector_storage_stats(
    segment_path: &Path,
    segment: &Segment,
) -> HashMap<PathBuf, (u64, SystemTime)> {
    segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_storage
        .borrow()
        .files()
        .into_iter()
        .map(|file| {
            let metadata = fs::metadata(&file).unwrap();
            let stat = (metadata.len(), metadata.modified().unwrap());
            let file = strip_prefix(&file, segment_path).unwrap().to_path_buf();
            (file, stat)
        })
        .collect()
}

/// A segment with 10 points at versions 1 to 10, reloaded so its version tracker starts empty and
/// every storage falls back to the segment version, as after a restart. Its files are aged, so
/// their size and modification time can be trusted.
fn reloaded_segment(dir: &Path) -> Segment {
    let mut segment = build_simple_segment(dir, 4, Distance::Dot).unwrap();
    for i in 0..10u64 {
        let vector = [1.0, 0.0, 0.0, i as f32];
        segment
            .upsert_point(i + 1, i.into(), only_default_vector(&vector))
            .unwrap();
    }
    segment.flush(true).unwrap();

    let segment_path = segment.segment_path.clone();
    let segment_uuid = segment.uuid;
    drop(segment);
    let segment = load_segment(
        &segment_path,
        segment_uuid,
        None,
        &AtomicBool::new(false),
        false,
    )
    .unwrap();
    age_files(&segment_path);

    segment
}

#[test]
fn test_manifest_keeps_versions_of_unchanged_files() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut segment = reloaded_segment(dir.path());
    let segment_path = segment.segment_path.clone();

    // Recorded as a partial snapshot records it, right after a flush
    let before = segment._get_segment_manifest(&[], Observe::Record).unwrap();
    let stats_before = vector_storage_stats(&segment_path, &segment);

    // Change only the payload of one point
    segment
        .set_payload(20, 0.into(), &payload_json! {"color": "red"}, &None)
        .unwrap();
    segment.flush(true).unwrap();

    let after = segment.get_segment_manifest().unwrap();
    let stats_after = vector_storage_stats(&segment_path, &segment);

    assert_eq!(before.segment_version, 10);
    assert_eq!(after.segment_version, 20);

    // Vector storage files the flush didn't touch keep the version they had before. Without the
    // observations, the mutable ones among them would get the new segment version.
    let unchanged: Vec<&PathBuf> = stats_after
        .iter()
        .filter(|(file, stat)| stats_before.get(*file) == Some(stat))
        .map(|(file, _)| file)
        .collect();
    for file in &unchanged {
        assert_eq!(
            after.file_version(file),
            before.file_version(file),
            "unchanged file {} must keep its version",
            file.display(),
        );
    }
    let kept_old_version = unchanged
        .iter()
        .any(|file| after.file_version(file) == Some(10));
    assert!(
        kept_old_version,
        "a mutable vector storage file must keep version 10",
    );

    // The payload storage changed, so some of its files get the new version
    let payload_storage_files = segment.payload_storage.borrow().files();
    let changed = payload_storage_files.iter().any(|file| {
        let file = strip_prefix(file, &segment_path).unwrap();
        after.file_version(file) == Some(20)
    });
    assert!(
        changed,
        "changed payload storage files must get the new version"
    );
}

/// A manifest built outside a partial snapshot records no file observations, so a later manifest
/// can't keep a version from it
#[test]
fn test_manifest_outside_partial_snapshot_records_nothing() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut segment = reloaded_segment(dir.path());
    let segment_path = segment.segment_path.clone();

    let before = segment.get_segment_manifest().unwrap();

    // Change only the payload of one point
    segment
        .set_payload(20, 0.into(), &payload_json! {"color": "red"}, &None)
        .unwrap();
    segment.flush(true).unwrap();

    let after = segment.get_segment_manifest().unwrap();

    assert_eq!(before.segment_version, 10);
    for file in vector_storage_stats(&segment_path, &segment).keys() {
        assert_ne!(
            after.file_version(file),
            Some(10),
            "file {} must not keep a version no snapshot recorded",
            file.display(),
        );
    }
}
