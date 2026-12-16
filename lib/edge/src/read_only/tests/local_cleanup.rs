//! [`ReadOnlyOpenOptions::mirrors`]: a follower removes from its local mirror the
//! directories of the segments and components it dropped, and of segments the manifest no
//! longer lists.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::universal_io::{DiskCacheConfig, MmapFile, MmapFs};
use shard::files::SEGMENTS_PATH;
use shard::operations::CollectionUpdateOperations::PointOperation;
use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
use uuid::Uuid;

use super::{delete, exact_count, tag_index_operation, tagged_points, test_config, upsert};
use crate::PointOperations::UpsertPoints;
use crate::{EdgeScope, EdgeShard, LocalSegmentEnumerator, ReadOnlyEdgeShard, ReadOnlyOpenOptions};

/// Marker standing for a mirrored file in every mirrored directory.
const MIRRORED_FILE: &str = "mirrored.partial";

fn open_mirrored_follower(path: &Path, local: &Path) -> ReadOnlyEdgeShard<MmapFile> {
    let options = ReadOnlyOpenOptions {
        mirrors: Some(Arc::new(
            DiskCacheConfig::new(path.to_path_buf(), local.to_path_buf()).unwrap(),
        )),
        ..ReadOnlyOpenOptions::default()
    };
    ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        path,
        LocalSegmentEnumerator::new(path),
        options,
        &EdgeScope::new(),
    )
    .unwrap()
}

/// Every directory under `root/segments`, relative to `root`.
fn segment_tree(root: &Path) -> BTreeSet<PathBuf> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeSet<PathBuf>) {
        let Ok(entries) = fs_err::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                out.insert(path.strip_prefix(root).unwrap().to_path_buf());
                walk(root, &path, out);
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(root, &root.join(SEGMENTS_PATH), &mut out);
    out
}

/// Mirror the directory tree of the shard at `remote` into `local`, as a disk cache keeping its
/// mirrors would leave it: the same directories, with mirror files in them.
fn mirror_tree(remote: &Path, local: &Path) {
    for rel in segment_tree(remote) {
        let dir = local.join(rel);
        fs_err::create_dir_all(&dir).unwrap();
        fs_err::write(dir.join(MIRRORED_FILE), b"").unwrap();
    }
}

fn segment_dir(root: &Path, uuid: Uuid) -> PathBuf {
    root.join(SEGMENTS_PATH).join(uuid.to_string())
}

#[cfg_attr(
    target_os = "windows",
    ignore = "leader can't delete a segment dir held open (mmap) by the follower"
)]
#[test]
fn follower_removes_local_dirs_of_unlisted_and_dropped_segments() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-cleanup-segments")
        .tempdir()
        .unwrap();
    let local = tempfile::Builder::new()
        .prefix("edge-ro-cleanup-local")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=1000);
    // Enough deletes to make the segment a vacuum candidate (>20%).
    delete(&leader, 1..=300);
    leader.flush().unwrap();

    // A previous process left the mirror of a segment the leader has removed since, and the
    // mirror holds something that is not a segment directory.
    mirror_tree(dir.path(), local.path());
    let stale = Uuid::new_v4();
    fs_err::create_dir_all(segment_dir(local.path(), stale)).unwrap();
    let not_a_segment = local.path().join(SEGMENTS_PATH).join("not-a-segment");
    fs_err::create_dir_all(&not_a_segment).unwrap();

    // The open removes the stale segment and keeps the listed ones.
    let follower = open_mirrored_follower(dir.path(), local.path());
    assert_eq!(exact_count(&follower), 700);
    let opened = follower.segment_uuids();
    assert!(!opened.is_empty());
    assert!(!segment_dir(local.path(), stale).exists());
    assert!(not_a_segment.exists());
    for uuid in &opened {
        assert!(segment_dir(local.path(), *uuid).exists(), "{uuid}");
    }

    // Vacuum rebuilds the segment under a new UUID and removes the old one, while a reader
    // still holds the follower's handles.
    assert!(leader.optimize().unwrap(), "expected a vacuum optimization");
    leader.flush().unwrap();
    let reader = follower.segments.read().read_handles();
    follower.live_reload().unwrap();
    let removed: Vec<Uuid> = opened
        .iter()
        .copied()
        .filter(|uuid| !follower.segment_uuids().contains(uuid))
        .collect();
    assert!(!removed.is_empty(), "the vacuum should replace a segment");
    for uuid in &removed {
        assert!(
            segment_dir(local.path(), *uuid).exists(),
            "{uuid} is removed while a reader holds it",
        );
    }

    // Once the reader lets go, the next reload removes them.
    drop(reader);
    follower.live_reload().unwrap();
    for uuid in &removed {
        assert!(!segment_dir(local.path(), *uuid).exists(), "{uuid}");
    }
    assert!(not_a_segment.exists());
    assert_eq!(exact_count(&follower), 700);
}

#[test]
fn follower_removes_local_dirs_of_a_dropped_index() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-cleanup-index")
        .tempdir()
        .unwrap();
    let local = tempfile::Builder::new()
        .prefix("edge-ro-cleanup-index-local")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    leader
        .update(PointOperation(UpsertPoints(PointsList(tagged_points(
            1..=20,
        )))))
        .unwrap();
    leader.update(tag_index_operation(true)).unwrap();
    leader.flush().unwrap();

    let follower = open_mirrored_follower(dir.path(), local.path());
    assert_eq!(exact_count(&follower), 20);
    mirror_tree(dir.path(), local.path());
    let mirrored = segment_tree(local.path());

    // DropIndex wipes the index directories on the leader; the reload drops the index.
    leader.update(tag_index_operation(false)).unwrap();
    leader.flush().unwrap();
    let remote_after = segment_tree(dir.path());
    let wiped: Vec<&PathBuf> = mirrored.difference(&remote_after).collect();
    assert!(
        !wiped.is_empty(),
        "DropIndex should remove index directories"
    );

    follower.live_reload().unwrap();
    assert_eq!(exact_count(&follower), 20);

    // Exactly the wiped directories are gone from the mirror.
    let expected: BTreeSet<PathBuf> = mirrored.intersection(&remote_after).cloned().collect();
    assert_eq!(segment_tree(local.path()), expected);

    // Recreating the index mirrors into the same directories again: nothing is removed.
    leader.update(tag_index_operation(true)).unwrap();
    leader.flush().unwrap();
    follower.live_reload().unwrap();
    mirror_tree(dir.path(), local.path());
    let recreated = segment_tree(local.path());
    follower.live_reload().unwrap();
    assert_eq!(segment_tree(local.path()), recreated);
}
