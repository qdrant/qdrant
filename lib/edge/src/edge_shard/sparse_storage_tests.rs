//! Edge stores sparse vectors as float32 only, and refuses to write next to a
//! segment that holds them in another format.

use std::collections::HashMap;

use segment::entry::StorageSegmentEntry as _;
use segment::index::sparse_index::sparse_index_config::{SparseIndexConfig, SparseIndexType};
use segment::segment::SEGMENT_STATE_FILE;
use segment::segment_constructor::build_segment;
use segment::types::{
    PayloadStorageType, SegmentConfig, SparseVectorDataConfig, SparseVectorStorageType,
    VectorStorageDatatype,
};
use shard::files::SEGMENTS_PATH;
use shard::snapshots::snapshot_manifest::SnapshotManifest;
use tempfile::TempDir;

use super::check_snapshot_segments_supported;
use crate::EdgeShard;

fn segment_config(datatype: Option<VectorStorageDatatype>) -> SegmentConfig {
    SegmentConfig {
        vector_data: HashMap::new(),
        sparse_vector_data: HashMap::from([(
            "sparse".to_owned(),
            SparseVectorDataConfig {
                index: SparseIndexConfig::new(None, SparseIndexType::MutableRam, None, None),
                storage_type: SparseVectorStorageType::Mmap,
                modifier: None,
                datatype,
            },
        )]),
        payload_storage_type: PayloadStorageType::Mmap,
        id_tracker_memory: None,
    }
}

/// A shard directory holding one segment with the given sparse storage datatype.
fn shard_with_segment(datatype: Option<VectorStorageDatatype>) -> TempDir {
    let dir = tempfile::Builder::new()
        .prefix("edge-sparse-storage")
        .tempdir()
        .unwrap();
    let segments_path = dir.path().join(SEGMENTS_PATH);
    fs_err::create_dir_all(&segments_path).unwrap();
    let (segment, _) =
        build_segment(&segments_path, &segment_config(datatype), None, true).unwrap();
    segment.flush(true).unwrap();
    dir
}

fn load_shard_with_segment(datatype: Option<VectorStorageDatatype>) -> String {
    let dir = shard_with_segment(datatype);
    match EdgeShard::load(dir.path(), None) {
        Ok(_) => String::new(),
        Err(err) => err.to_string(),
    }
}

#[test]
fn float16_sparse_segment_is_rejected() {
    let error = load_shard_with_segment(Some(VectorStorageDatatype::Float16));
    assert!(
        error.contains("sparse vector `sparse` is stored as float16"),
        "{error}"
    );
}

#[test]
fn float32_sparse_segment_loads() {
    for datatype in [None, Some(VectorStorageDatatype::Float32)] {
        assert_eq!(load_shard_with_segment(datatype), "", "{datatype:?}");
    }
}

/// The snapshot is rejected before the merge touches the local shard.
#[test]
fn float16_partial_snapshot_leaves_shard_intact() {
    let shard = shard_with_segment(None);
    let snapshot = shard_with_segment(Some(VectorStorageDatatype::Float16));

    let error = EdgeShard::recover_partial_snapshot(
        shard.path(),
        &SnapshotManifest::default(),
        snapshot.path(),
        &SnapshotManifest::default(),
    )
    .err()
    .unwrap()
    .to_string();
    assert!(error.contains("stored as float16"), "{error}");

    EdgeShard::load(shard.path(), None).unwrap();
}

/// What callers check before clearing a shard for a full snapshot: segments a
/// load would skip are skipped, and states the guard can't read are left to
/// the load, which migrates older formats.
#[test]
fn snapshot_check_skips_what_load_skips() {
    let snapshot = shard_with_segment(None);
    check_snapshot_segments_supported(snapshot.path()).unwrap();

    // A hidden float16 leftover is ignored, as a load ignores it
    let float16 = shard_with_segment(Some(VectorStorageDatatype::Float16));
    let float16_segment = only_segment_dir(float16.path());
    let segments_path = snapshot.path().join(SEGMENTS_PATH);
    fs_err::rename(&float16_segment, segments_path.join(".hidden")).unwrap();
    check_snapshot_segments_supported(snapshot.path()).unwrap();

    // A state in another format is left to the load
    let unreadable = segments_path.join("unreadable");
    fs_err::create_dir_all(&unreadable).unwrap();
    fs_err::write(unreadable.join(SEGMENT_STATE_FILE), "{\"legacy\": true}").unwrap();
    check_snapshot_segments_supported(snapshot.path()).unwrap();

    // A visible float16 segment is rejected
    fs_err::rename(segments_path.join(".hidden"), segments_path.join("visible")).unwrap();
    let error = check_snapshot_segments_supported(snapshot.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("stored as float16"), "{error}");
}

fn only_segment_dir(shard_path: &std::path::Path) -> std::path::PathBuf {
    let mut dirs: Vec<_> = fs_err::read_dir(shard_path.join(SEGMENTS_PATH))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .collect();
    assert_eq!(dirs.len(), 1);
    dirs.pop().unwrap()
}
