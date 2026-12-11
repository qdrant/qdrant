use std::collections::HashMap;
use std::path::PathBuf;

use segment::data_types::manifest::{FileVersion, SegmentManifest};
use uuid::Uuid;

use super::*;
use crate::generations::Generation;

const A: u128 = 0xa;
const B: u128 = 0xb;
const C: u128 = 0xc;
const R: u128 = 0x7;

fn list(generations: &[(u128, SeqNumberType)]) -> ShardGenerations {
    let generations: Vec<_> = generations
        .iter()
        .map(|&(id, start)| Generation {
            id: Uuid::from_u128(id).into(),
            start,
        })
        .collect();
    ShardGenerations::try_from(generations).unwrap()
}

/// A source W2, created from a snapshot of another writer W1 at version 100, now at version 110
fn source() -> (ShardGenerations, SeqNumberType) {
    (list(&[(A, 0), (B, 100)]), 110)
}

fn segment(
    id: &str,
    segment_version: SeqNumberType,
    files: &[(&str, FileVersion)],
) -> SegmentManifest {
    SegmentManifest {
        segment_id: id.to_string(),
        segment_version,
        file_versions: files
            .iter()
            .map(|&(file, version)| (PathBuf::from(file), version))
            .collect(),
    }
}

fn manifest(
    generations: Option<ShardGenerations>,
    segments: impl IntoIterator<Item = SegmentManifest>,
) -> SnapshotManifest {
    let mut manifest = SnapshotManifest::default();
    for segment in segments {
        manifest.add(segment);
    }
    manifest.set_generations(generations);
    manifest
}

/// A reader that followed W1 up to version 120: segments with files from before the fork, at
/// the fork point, and after it, versioned and not
fn reader_segments() -> Vec<SegmentManifest> {
    vec![
        segment(
            "old",
            80,
            &[
                ("versioned.dat", FileVersion::Version(50)),
                ("unversioned.dat", FileVersion::Unversioned),
            ],
        ),
        segment(
            "mixed",
            120,
            &[
                ("before.dat", FileVersion::Version(90)),
                ("at_fork.dat", FileVersion::Version(100)),
                ("after.dat", FileVersion::Version(101)),
                ("unversioned.dat", FileVersion::Unversioned),
            ],
        ),
        segment("new", 115, &[("after.dat", FileVersion::Version(115))]),
    ]
}

fn file_names(manifest: &SnapshotManifest, segment_id: &str) -> Vec<String> {
    let mut files: Vec<_> = manifest
        .get(segment_id)
        .unwrap()
        .file_versions
        .keys()
        .map(|file| file.display().to_string())
        .collect();
    files.sort();
    files
}

#[test]
fn test_forward_keeps_manifest() {
    let (source, source_version) = source();

    // The reader followed W1 only up to 90, before the fork
    let reader = manifest(
        Some(list(&[(A, 0)])),
        [segment("old", 90, &[("a.dat", FileVersion::Version(90))])],
    );

    let (sync_kind, filtered) = reader.clone().for_partial_snapshot(&source, source_version);

    assert_eq!(sync_kind, Some(SyncKind::Forward { fork_point: 90 }));
    assert_eq!(filtered, reader);
}

#[test]
fn test_rewind_drops_files_above_fork_point() {
    let (source, source_version) = source();

    // The reader followed W1 up to 120, past W2's fork at 100
    let reader = manifest(Some(list(&[(A, 0)])), reader_segments());

    let (sync_kind, filtered) = reader.for_partial_snapshot(&source, source_version);

    assert_eq!(sync_kind, Some(SyncKind::Rewind { fork_point: 100 }));
    assert_eq!(filtered.generations(), Some(&list(&[(A, 0)])));
    assert_eq!(
        file_names(&filtered, "old"),
        ["unversioned.dat", "versioned.dat"],
    );
    assert_eq!(
        file_names(&filtered, "mixed"),
        ["at_fork.dat", "before.dat"]
    );
    // Kept without files, so the source sends all of its files for it
    assert!(file_names(&filtered, "new").is_empty());
    assert_eq!(filtered.len(), 3);
}

#[test]
fn test_rewind_is_idempotent() {
    let (source, source_version) = source();
    let reader = manifest(Some(list(&[(A, 0)])), reader_segments());

    let (_, once) = reader.for_partial_snapshot(&source, source_version);
    let (sync_kind, twice) = once.clone().for_partial_snapshot(&source, source_version);

    assert_eq!(sync_kind, Some(SyncKind::Rewind { fork_point: 100 }));
    assert_eq!(twice, once);
}

#[test]
fn test_full_empties_manifest() {
    let (source, source_version) = source();

    // The reader's history is unrelated to the source's
    let reader = manifest(Some(list(&[(C, 0)])), reader_segments());

    let (sync_kind, filtered) = reader.for_partial_snapshot(&source, source_version);

    assert_eq!(sync_kind, Some(SyncKind::Full));
    assert!(filtered.is_empty());
    assert_eq!(filtered.generations(), Some(&list(&[(C, 0)])));

    let (sync_kind, twice) = filtered
        .clone()
        .for_partial_snapshot(&source, source_version);
    assert_eq!(sync_kind, None);
    assert_eq!(twice, filtered);
}

#[test]
fn test_unknown_history_keeps_manifest() {
    let (source, source_version) = source();

    for generations in [
        // A reader from an older version, or one that sent the format before generations
        None,
        // A reader recovered from a snapshot without generations: its only generation is empty
        Some(list(&[])),
        Some(list(&[(R, 120)])),
    ] {
        let reader = manifest(generations.clone(), reader_segments());

        let (sync_kind, filtered) = reader.clone().for_partial_snapshot(&source, source_version);

        assert_eq!(sync_kind, None, "{generations:?}");
        assert_eq!(filtered, reader, "{generations:?}");
    }
}

#[test]
fn test_empty_reader() {
    let (source, source_version) = source();

    // A new reader shard with no segments yet
    let reader = manifest(Some(list(&[(R, 0)])), []);

    let (sync_kind, filtered) = reader.clone().for_partial_snapshot(&source, source_version);

    assert_eq!(sync_kind, None);
    assert_eq!(filtered, reader);
    assert_eq!(filtered.segments(), &HashMap::new());
}
