use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

use common::flags::FeatureFlags;
use common::tar_unpack::tar_unpack_file;
use common::{ambient, tar_ext};
use rstest::rstest;
use sparse::common::sparse_vector::SparseVector;
use tempfile::Builder;
use uuid::Uuid;

use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::vector_name_config::{
    DenseVectorConfig, SparseVectorConfig, VectorNameConfig,
};
use crate::data_types::vectors::DEFAULT_VECTOR_NAME;
use crate::entry::entry_point::{
    NonAppendableSegmentEntry as _, ReadSegmentEntry as _, SegmentEntry as _,
    StorageSegmentEntry as _,
};
use crate::entry::snapshot_entry::SnapshotEntry as _;
use crate::segment::{SEGMENT_STATE_FILE, Segment};
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::segment_constructor::{
    build_segment, get_vector_index_path, get_vector_storage_path, load_segment,
};
use crate::types::{
    Distance, HnswGlobalConfig, Indexes, MultiVectorComparator, MultiVectorConfig, SegmentConfig,
    SnapshotFormat, VectorDataConfig, VectorStorageDatatype, VectorStorageType, WithPayload,
};
use crate::vector_storage::{VectorStorageEnum, VectorStorageRead as _};

const DIM: usize = 4;
const NUM_POINTS: usize = 5;

fn default_dense_config(dim: usize) -> VectorDataConfig {
    VectorDataConfig {
        size: dim,
        distance: Distance::Dot,
        storage_type: VectorStorageType::default(),
        index: Indexes::Plain {},
        quantization_config: None,
        multivector_config: None,
        datatype: None,
    }
}

fn mmap_dense_config(dim: usize) -> VectorDataConfig {
    VectorDataConfig {
        storage_type: VectorStorageType::Mmap,
        ..default_dense_config(dim)
    }
}

fn dense_vector_name_config(dim: usize) -> VectorNameConfig {
    VectorNameConfig::dense(DenseVectorConfig {
        size: dim,
        distance: Distance::Dot,
        multivector_config: None,
        datatype: None,
    })
}

fn sparse_vector_name_config() -> VectorNameConfig {
    VectorNameConfig::sparse(SparseVectorConfig {
        modifier: None,
        datatype: None,
    })
}

/// Build an appendable segment with NUM_POINTS points on the default vector.
fn build_appendable_segment_with_data(path: &std::path::Path) -> Segment {
    let (mut segment, _) = build_segment(
        path,
        &SegmentConfig {
            vector_data: HashMap::from([(
                DEFAULT_VECTOR_NAME.to_owned(),
                default_dense_config(DIM),
            )]),
            sparse_vector_data: Default::default(),
            payload_storage_type: Default::default(),
            id_tracker_memory: None,
        },
        None,
        true,
    )
    .unwrap();

    let _scope = ambient::test_guard();
    for i in 0..NUM_POINTS {
        let vec = vec![(i + 1) as f32; DIM];
        let vectors = NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vec.as_slice().into());
        segment
            .upsert_point((i + 1) as u64, (i as u64 + 1).into(), vectors)
            .unwrap();
    }

    assert_eq!(segment.available_point_count(), NUM_POINTS);
    segment
}

/// Build a proper immutable segment by optimizing an appendable segment through SegmentBuilder.
fn build_immutable_segment_with_data(
    segments_path: &std::path::Path,
    temp_path: &std::path::Path,
) -> Segment {
    let source = build_appendable_segment_with_data(segments_path);

    // Target config with Mmap storage -> non-appendable
    let target_config = SegmentConfig {
        vector_data: HashMap::from([(DEFAULT_VECTOR_NAME.to_owned(), mmap_dense_config(DIM))]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    assert!(!target_config.is_appendable());

    let mut builder = SegmentBuilder::new(
        temp_path,
        &target_config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();

    let stopped = AtomicBool::new(false);
    builder.update(&[&source], &stopped).unwrap();

    let segment = builder.build_for_test(segments_path);
    assert!(!segment.appendable_flag);
    assert_eq!(segment.available_point_count(), NUM_POINTS);
    segment
}

// ---------------------------------------------------------------------------
// Creating dense vectors
// ---------------------------------------------------------------------------

#[test]
fn test_create_dense_vector_on_appendable_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    assert_eq!(segment.available_point_count(), NUM_POINTS);

    // Create a new dense vector
    let new_dim = 8;
    let result = segment
        .create_vector_name(100, "v2", &dense_vector_name_config(new_dim))
        .unwrap();
    assert!(result);

    assert_eq!(segment.segment_config.vector_data["v2"].size, new_dim);
    assert!(segment.vector_data.contains_key("v2"));

    // Insert a new point with both vectors
    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![9.0f32; DIM].into());
    vectors.insert("v2".to_owned(), vec![1.0f32; new_dim].into());
    segment
        .upsert_point(101, (NUM_POINTS as u64 + 1).into(), vectors)
        .unwrap();

    assert_eq!(segment.available_point_count(), NUM_POINTS + 1);

    // The new point has both vectors
    let all_vecs = segment.all_vectors((NUM_POINTS as u64 + 1).into()).unwrap();
    assert!(all_vecs.contains_key(DEFAULT_VECTOR_NAME));
    assert!(all_vecs.contains_key("v2"));

    // Can read the new vector back
    let v2_vec = segment
        .vector("v2", (NUM_POINTS as u64 + 1).into())
        .unwrap();
    assert!(v2_vec.is_some());
}

#[test]
fn test_create_sparse_vector_on_appendable_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    let result = segment
        .create_vector_name(100, "sparse1", &sparse_vector_name_config())
        .unwrap();
    assert!(result);
    assert!(
        segment
            .segment_config
            .sparse_vector_data
            .contains_key("sparse1")
    );

    // Insert a point with sparse data
    let sparse_vec = SparseVector::new(vec![0, 2, 5], vec![1.0, 0.5, 0.3]).unwrap();
    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![7.0f32; DIM].into());
    vectors.insert("sparse1".to_owned(), sparse_vec.into());
    segment
        .upsert_point(101, (NUM_POINTS as u64 + 1).into(), vectors)
        .unwrap();

    // Verify the sparse vector is retrievable
    let all_vecs = segment.all_vectors((NUM_POINTS as u64 + 1).into()).unwrap();
    assert!(all_vecs.contains_key("sparse1"));
}

#[test]
fn test_create_dense_vector_on_immutable_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(!segment.appendable_flag);
    assert_eq!(segment.available_point_count(), NUM_POINTS);

    // Create a new dense vector on immutable segment -> empty placeholder
    let new_dim = 8;
    let result = segment
        .create_vector_name(100, "v2", &dense_vector_name_config(new_dim))
        .unwrap();
    assert!(result);
    assert!(segment.segment_config.vector_data.contains_key("v2"));

    // Empty placeholder: all existing points have the vector deleted
    let storage = segment.vector_data["v2"].vector_storage.borrow();
    assert_eq!(storage.total_vector_count(), NUM_POINTS);
    assert_eq!(storage.available_vector_count(), 0);
    assert_eq!(storage.deleted_vector_count(), NUM_POINTS);
    drop(storage);

    // Existing points should not have the new vector
    for i in 1..=NUM_POINTS as u64 {
        let v2_vec = segment.vector("v2", i.into()).unwrap();
        assert!(v2_vec.is_none(), "point {i} should not have v2");
    }

    // Original default vector is still readable for all points
    for i in 1..=NUM_POINTS as u64 {
        let default_vec = segment.vector(DEFAULT_VECTOR_NAME, i.into()).unwrap();
        assert!(
            default_vec.is_some(),
            "point {i} should have default vector"
        );
    }
}

#[test]
fn test_create_sparse_vector_on_immutable_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(!segment.appendable_flag);
    assert_eq!(segment.available_point_count(), NUM_POINTS);

    // Create a sparse vector on immutable segment with MutableRam config.
    // The implementation should upgrade to a non-appendable index type (Mmap).
    let result = segment
        .create_vector_name(100, "sp", &sparse_vector_name_config())
        .unwrap();
    assert!(result);
    assert!(segment.segment_config.sparse_vector_data.contains_key("sp"));

    // Verify the index type was upgraded from MutableRam to Mmap
    let stored_index_type = segment.segment_config.sparse_vector_data["sp"]
        .index
        .index_type;
    assert!(
        stored_index_type.is_immutable(),
        "expected immutable sparse index type on immutable segment, got {stored_index_type:?}"
    );

    // Empty placeholder: all existing points have the vector deleted
    let storage = segment.vector_data["sp"].vector_storage.borrow();
    assert_eq!(storage.total_vector_count(), NUM_POINTS);
    assert_eq!(storage.available_vector_count(), 0);
    assert_eq!(storage.deleted_vector_count(), NUM_POINTS);
    drop(storage);

    // Existing points should not have the sparse vector
    for i in 1..=NUM_POINTS as u64 {
        let sp_vec = segment.vector("sp", i.into()).unwrap();
        assert!(sp_vec.is_none(), "point {i} should not have sp");
    }

    // Original default vector is still readable
    for i in 1..=NUM_POINTS as u64 {
        let default_vec = segment.vector(DEFAULT_VECTOR_NAME, i.into()).unwrap();
        assert!(
            default_vec.is_some(),
            "point {i} should have default vector"
        );
    }
}

// ---------------------------------------------------------------------------
// Idempotency
// ---------------------------------------------------------------------------

#[test]
fn test_create_vector_idempotent() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());

    let config = dense_vector_name_config(8);

    assert!(segment.create_vector_name(100, "v2", &config).unwrap());
    // Second call returns false (already exists)
    assert!(!segment.create_vector_name(101, "v2", &config).unwrap());
}

#[test]
fn test_delete_vector_idempotent() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());

    assert!(!segment.delete_vector_name(100, "nonexistent").unwrap());
}

// ---------------------------------------------------------------------------
// Deleting named vectors
// ---------------------------------------------------------------------------

#[test]
fn test_delete_dense_vector_with_data() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    // Create vector and insert data
    let new_dim = 8;
    segment
        .create_vector_name(100, "to_delete", &dense_vector_name_config(new_dim))
        .unwrap();

    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![5.0f32; DIM].into());
    vectors.insert("to_delete".to_owned(), vec![2.0f32; new_dim].into());
    segment
        .upsert_point(101, (NUM_POINTS as u64 + 1).into(), vectors)
        .unwrap();

    // Confirm the new vector is there
    let all_vecs = segment.all_vectors((NUM_POINTS as u64 + 1).into()).unwrap();
    assert!(all_vecs.contains_key("to_delete"));

    // Delete the vector
    assert!(segment.delete_vector_name(102, "to_delete").unwrap());

    assert!(!segment.vector_data.contains_key("to_delete"));
    assert!(!segment.segment_config.vector_data.contains_key("to_delete"));

    // Original points and the default vector are still intact
    assert_eq!(segment.available_point_count(), NUM_POINTS + 1);
    for i in 1..=NUM_POINTS as u64 {
        let default_vec = segment.vector(DEFAULT_VECTOR_NAME, i.into()).unwrap();
        assert!(default_vec.is_some());
    }
}

#[test]
fn test_delete_sparse_vector_with_data() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    segment
        .create_vector_name(100, "sp", &sparse_vector_name_config())
        .unwrap();

    // Insert a point with sparse data
    let sparse_vec = SparseVector::new(vec![1, 3], vec![0.5, 0.8]).unwrap();
    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![4.0f32; DIM].into());
    vectors.insert("sp".to_owned(), sparse_vec.into());
    segment
        .upsert_point(101, (NUM_POINTS as u64 + 1).into(), vectors)
        .unwrap();

    // Verify data is there
    let all_vecs = segment.all_vectors((NUM_POINTS as u64 + 1).into()).unwrap();
    assert!(all_vecs.contains_key("sp"));

    // Delete
    assert!(segment.delete_vector_name(102, "sp").unwrap());
    assert!(!segment.segment_config.sparse_vector_data.contains_key("sp"));
    assert!(!segment.vector_data.contains_key("sp"));
}

// ---------------------------------------------------------------------------
// Persistence (save/reload)
// ---------------------------------------------------------------------------

#[test]
fn test_persistence_after_create_with_data() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    let new_dim = 6;
    segment
        .create_vector_name(100, "persisted", &dense_vector_name_config(new_dim))
        .unwrap();

    // Insert data into the new vector
    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![8.0f32; DIM].into());
    vectors.insert("persisted".to_owned(), vec![1.5f32; new_dim].into());
    segment
        .upsert_point(101, (NUM_POINTS as u64 + 1).into(), vectors)
        .unwrap();

    // Save, drop, reload
    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();

    // Config persisted
    assert_eq!(loaded.segment_config.vector_data["persisted"].size, new_dim);
    assert_eq!(loaded.available_point_count(), NUM_POINTS + 1);

    // Data persisted - vector is readable
    let vec = loaded
        .vector("persisted", (NUM_POINTS as u64 + 1).into())
        .unwrap();
    assert!(vec.is_some());

    // Original data intact
    for i in 1..=NUM_POINTS as u64 {
        let original = loaded.vector(DEFAULT_VECTOR_NAME, i.into()).unwrap();
        assert!(
            original.is_some(),
            "point {i} should have default vector after reload"
        );
    }
}

/// Recursively copy a directory tree (test helper).
fn copy_dir_all(src: &std::path::Path, dst: &std::path::Path) {
    fs_err::create_dir_all(dst).unwrap();
    for entry in fs_err::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let dst_path = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &dst_path);
        } else {
            fs_err::copy(entry.path(), &dst_path).unwrap();
        }
    }
}

/// Regression test for vector-data resurrection across a `DeleteVectorName` /
/// `CreateVectorName` cycle.
///
/// `delete_vector_name` removes the vector's storage directory, but that
/// removal is best-effort: it logs a warning and continues on failure (and a
/// crash mid-delete leaves the directory too), so it can still be on disk after
/// the delete. We reproduce that outcome deterministically: snapshot the
/// storage (and index) directory, delete the name, then restore the snapshot
/// before recreating, standing in for files the delete did not remove.
///
/// When the name is recreated, `create_vector_name` must start from a clean
/// slate. Otherwise it reopens the stale files and a point that was never
/// re-upserted silently regains its old vector after reload.
fn check_recreate_does_not_resurrect(
    config: VectorNameConfig,
    build_value: impl Fn() -> crate::data_types::vectors::VectorInternal,
) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let backup = Builder::new().prefix("stale_backup").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    let new_point = (NUM_POINTS as u64 + 1).into();

    // Create "v2", write a point carrying v2 data, then persist it to disk.
    segment.create_vector_name(100, "v2", &config).unwrap();
    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![9.0f32; DIM].into());
    vectors.insert("v2".to_owned(), build_value());
    segment.upsert_point(101, new_point, vectors).unwrap();
    segment.flush(true).unwrap();

    // Snapshot the on-disk storage/index, so we can restore them after the
    // delete — simulating an in-flight flush writing them back behind the
    // delete's `remove_dir_all`.
    let segment_path = segment.data_path();
    let storage_path = get_vector_storage_path(&segment_path, "v2");
    let index_path = get_vector_index_path(&segment_path, "v2");
    let storage_backup = backup.path().join("storage");
    let index_backup = backup.path().join("index");
    copy_dir_all(&storage_path, &storage_backup);
    if index_path.exists() {
        copy_dir_all(&index_path, &index_backup);
    }

    segment.delete_vector_name(102, "v2").unwrap();

    // The stale files reappear on disk after the delete removed them.
    copy_dir_all(&storage_backup, &storage_path);
    if index_backup.exists() {
        copy_dir_all(&index_backup, &index_path);
    }

    // Recreate the same name — must produce an empty vector, not reopen stale data.
    segment.create_vector_name(103, "v2", &config).unwrap();

    let v2 = segment.vector("v2", new_point).unwrap();
    assert!(
        v2.is_none(),
        "recreated vector resurrected stale data in memory"
    );

    // The clean slate must also survive a reload.
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();
    let v2 = loaded.vector("v2", new_point).unwrap();
    assert!(
        v2.is_none(),
        "recreated vector resurrected stale data after reload"
    );
}

#[test]
fn test_recreate_dense_vector_name_does_not_resurrect_stale_data() {
    check_recreate_does_not_resurrect(dense_vector_name_config(8), || vec![3.0f32; 8].into());
}

#[test]
fn test_recreate_sparse_vector_name_does_not_resurrect_stale_data() {
    check_recreate_does_not_resurrect(sparse_vector_name_config(), || {
        SparseVector::new(vec![1, 29], vec![0.25, 0.5])
            .unwrap()
            .into()
    });
}

#[test]
fn test_persistence_after_delete_with_data() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = build_appendable_segment_with_data(dir.path());
    let _scope = ambient::test_guard();

    let new_dim = 8;
    segment
        .create_vector_name(100, "temp", &dense_vector_name_config(new_dim))
        .unwrap();

    // Insert data, then delete the vector
    let mut vectors = NamedVectors::default();
    vectors.insert(DEFAULT_VECTOR_NAME.to_owned(), vec![6.0f32; DIM].into());
    vectors.insert("temp".to_owned(), vec![2.0f32; new_dim].into());
    segment
        .upsert_point(101, (NUM_POINTS as u64 + 1).into(), vectors)
        .unwrap();

    segment.delete_vector_name(102, "temp").unwrap();

    // Save, drop, reload
    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();

    assert!(!loaded.segment_config.vector_data.contains_key("temp"));
    assert_eq!(loaded.available_point_count(), NUM_POINTS + 1);

    // Original data still intact
    for i in 1..=NUM_POINTS as u64 {
        let original = loaded.vector(DEFAULT_VECTOR_NAME, i.into()).unwrap();
        assert!(
            original.is_some(),
            "point {i} should have default vector after reload"
        );
    }
}

#[test]
fn test_immutable_dense_placeholder_survives_reload_without_ram_or_disk() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    let new_dim = 128;
    assert!(
        segment
            .create_vector_name(100, "v2", &dense_vector_name_config(new_dim))
            .unwrap()
    );

    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    assert!(!get_vector_storage_path(&segment_path, "v2").exists());
    assert!(!get_vector_index_path(&segment_path, "v2").exists());

    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();

    assert!(
        !get_vector_storage_path(&segment_path, "v2").exists(),
        "reloading an empty dense placeholder on an immutable segment must not allocate storage files on disk"
    );
    assert!(
        !get_vector_index_path(&segment_path, "v2").exists(),
        "reloading an empty dense placeholder on an immutable segment must not allocate index files on disk"
    );

    let report = loaded.memory_report();
    let v2_storage_mem = &report.vectors["v2"].storage;
    assert!(
        v2_storage_mem.files.is_empty(),
        "expected empty placeholder storage to report zero backing files, got {:?}",
        v2_storage_mem.files
    );
    assert_eq!(v2_storage_mem.extra_ram_bytes, None);

    assert_eq!(loaded.available_point_count(), NUM_POINTS);
    for i in 1..=NUM_POINTS as u64 {
        assert!(loaded.vector("v2", i.into()).unwrap().is_none());
        assert!(
            loaded
                .vector(DEFAULT_VECTOR_NAME, i.into())
                .unwrap()
                .is_some()
        );
    }

    let search_res = loaded
        .search(
            "v2",
            &vec![1.0f32; new_dim].into(),
            &WithPayload::default(),
            &false.into(),
            None,
            10,
            None,
        )
        .unwrap();
    assert!(search_res.is_empty());
}

#[test]
fn test_immutable_sparse_placeholder_survives_reload_without_storage_files() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(
        segment
            .create_vector_name(100, "sp", &sparse_vector_name_config())
            .unwrap()
    );

    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    assert!(!get_vector_storage_path(&segment_path, "sp").exists());

    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();

    assert!(
        !get_vector_storage_path(&segment_path, "sp").exists(),
        "reloading an empty sparse placeholder on an immutable segment must not allocate storage files on disk"
    );

    let report = loaded.memory_report();
    let sp_storage_mem = &report.sparse_vectors["sp"].storage;
    assert!(
        sp_storage_mem.files.is_empty(),
        "expected empty sparse placeholder storage to report zero backing files, got {:?}",
        sp_storage_mem.files
    );
    assert_eq!(sp_storage_mem.extra_ram_bytes, None);

    assert_eq!(loaded.available_point_count(), NUM_POINTS);
    for i in 1..=NUM_POINTS as u64 {
        assert!(loaded.vector("sp", i.into()).unwrap().is_none());
        assert!(
            loaded
                .vector(DEFAULT_VECTOR_NAME, i.into())
                .unwrap()
                .is_some()
        );
    }

    let query = SparseVector::new(vec![0, 2], vec![1.0, 0.5]).unwrap();
    let search_res = loaded
        .search(
            "sp",
            &query.into(),
            &WithPayload::default(),
            &false.into(),
            None,
            10,
            None,
        )
        .unwrap();
    assert!(search_res.is_empty());
}

#[test]
fn test_immutable_segment_stays_non_appendable_after_creating_dense_and_deleting_original() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(
        segment
            .create_vector_name(100, "v2", &dense_vector_name_config(16))
            .unwrap()
    );
    assert!(
        !segment.segment_config.vector_data["v2"].is_appendable(),
        "expected non-appendable vector config on immutable segment, got {:?}",
        segment.segment_config.vector_data["v2"].storage_type
    );

    assert!(
        segment
            .delete_vector_name(101, DEFAULT_VECTOR_NAME)
            .unwrap()
    );
    assert!(
        !segment.segment_config.is_appendable(),
        "deleting original vector must not flip immutable segment config to appendable"
    );

    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();

    assert!(!loaded.appendable_flag);
    assert_eq!(loaded.available_point_count(), NUM_POINTS);
    for i in 1..=NUM_POINTS as u64 {
        assert!(
            loaded.has_point(i.into(), common::types::DeferredBehavior::VisibleOnly),
            "point {i} must survive reload"
        );
        assert!(loaded.vector("v2", i.into()).unwrap().is_none());
    }
    assert!(!get_vector_storage_path(&segment_path, "v2").exists());

    let report = loaded.memory_report();
    let v2_storage_mem = &report.vectors["v2"].storage;
    assert!(v2_storage_mem.files.is_empty());
    assert_eq!(v2_storage_mem.extra_ram_bytes, None);
}

#[test]
fn test_legacy_in_ram_chunked_mmap_placeholder_on_immutable_segment_reloads_empty() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(
        segment
            .create_vector_name(100, "v2", &dense_vector_name_config(32))
            .unwrap()
    );

    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let state_path = segment_path.join(SEGMENT_STATE_FILE);
    let state_str = fs_err::read_to_string(&state_path).unwrap();
    let mut state: serde_json::Value = serde_json::from_str(&state_str).unwrap();
    state["config"]["vector_data"]["v2"]["storage_type"] = serde_json::json!("InRamChunkedMmap");
    fs_err::write(&state_path, serde_json::to_string_pretty(&state).unwrap()).unwrap();

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();

    assert!(!get_vector_storage_path(&segment_path, "v2").exists());
    assert!(!get_vector_index_path(&segment_path, "v2").exists());
    assert!(
        loaded.memory_report().vectors["v2"]
            .storage
            .files
            .is_empty()
    );
    assert!(
        loaded.memory_report().vectors["v2"]
            .storage
            .extra_ram_bytes
            .is_none()
    );
    assert_eq!(loaded.available_point_count(), NUM_POINTS);
}

#[test]
fn test_immutable_dense_placeholder_preserves_datatype_distance_and_multivector_on_reload() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    let mv_config = MultiVectorConfig {
        comparator: MultiVectorComparator::MaxSim,
    };
    let specs = [
        (
            "u8",
            3,
            Distance::Euclid,
            Some(VectorStorageDatatype::Uint8),
            None,
        ),
        (
            "f16",
            4,
            Distance::Cosine,
            Some(VectorStorageDatatype::Float16),
            None,
        ),
        ("mv", 2, Distance::Cosine, None, Some(mv_config)),
    ];

    for (idx, (name, size, distance, datatype, multivector_config)) in specs.iter().enumerate() {
        let cfg = VectorNameConfig::dense(DenseVectorConfig {
            size: *size,
            distance: *distance,
            multivector_config: *multivector_config,
            datatype: *datatype,
        });
        assert!(
            segment
                .create_vector_name(100 + idx as u64, name, &cfg)
                .unwrap()
        );
    }

    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let stopped = AtomicBool::new(false);
    let loaded = load_segment(&segment_path, segment_uuid, None, &stopped, false).unwrap();
    let report = loaded.memory_report();

    for (name, _size, expected_distance, expected_datatype, expected_mv_config) in specs {
        assert!(!get_vector_storage_path(&segment_path, name).exists());
        assert!(!get_vector_index_path(&segment_path, name).exists());

        let storage_mem = &report.vectors[name].storage;
        assert!(
            storage_mem.files.is_empty(),
            "expected empty placeholder storage for {name} to report zero backing files, got {:?}",
            storage_mem.files
        );
        assert_eq!(storage_mem.extra_ram_bytes, None);

        let storage = loaded.vector_data[name].vector_storage.borrow();
        assert!(
            matches!(&*storage, VectorStorageEnum::EmptyDense(_)),
            "expected EmptyDense placeholder storage for {name}"
        );
        assert_eq!(
            storage.datatype(),
            expected_datatype.unwrap_or(VectorStorageDatatype::Float32)
        );
        assert_eq!(storage.distance(), expected_distance);
        assert_eq!(storage.total_vector_count(), NUM_POINTS);
        assert_eq!(storage.available_vector_count(), 0);
        if let VectorStorageEnum::EmptyDense(empty_storage) = &*storage {
            assert_eq!(
                empty_storage.multi_vector_config().is_some(),
                expected_mv_config.is_some()
            );
            assert_eq!(
                empty_storage.multi_vector_config(),
                expected_mv_config.as_ref()
            );
        }
    }
}

#[rstest]
#[case::regular(SnapshotFormat::Regular)]
#[case::streamable(SnapshotFormat::Streamable)]
fn test_snapshot_restore_preserves_empty_placeholders_on_immutable_segment(
    #[case] format: SnapshotFormat,
) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(
        segment
            .create_vector_name(100, "v2", &dense_vector_name_config(64))
            .unwrap()
    );
    assert!(
        segment
            .create_vector_name(101, "sp", &sparse_vector_name_config())
            .unwrap()
    );

    segment.flush(true).unwrap();

    let segment_id = segment
        .segment_path
        .file_stem()
        .and_then(|f| f.to_str())
        .unwrap()
        .to_string();

    let snap_temp_dir = Builder::new().prefix("snap_temp").tempdir().unwrap();
    let parent_snapshot_tar = Builder::new()
        .prefix("parent_snapshot")
        .suffix(".tar")
        .tempfile()
        .unwrap();

    let tar = tar_ext::BuilderExt::new_seekable_owned(
        fs_err::File::create(parent_snapshot_tar.path()).unwrap(),
    );
    segment
        .take_snapshot(snap_temp_dir.path(), &tar, format, None)
        .unwrap();
    tar.blocking_finish().unwrap();

    let unpacked_dir = Builder::new().prefix("unpacked").tempdir().unwrap();
    tar_unpack_file(parent_snapshot_tar.path(), unpacked_dir.path()).unwrap();

    let snapshot_entry_path = match format {
        SnapshotFormat::Ancient => unreachable!(),
        SnapshotFormat::Regular => unpacked_dir.path().join(format!("{segment_id}.tar")),
        SnapshotFormat::Streamable => unpacked_dir.path().join(&segment_id),
    };
    Segment::restore_snapshot_in_place(&snapshot_entry_path).unwrap();

    let restored_path = unpacked_dir.path().join(&segment_id);
    let stopped = AtomicBool::new(false);
    let restored = load_segment(&restored_path, Uuid::nil(), None, &stopped, false).unwrap();

    assert!(!get_vector_storage_path(&restored_path, "v2").exists());
    assert!(!get_vector_storage_path(&restored_path, "sp").exists());

    let report = restored.memory_report();
    assert!(report.vectors["v2"].storage.files.is_empty());
    assert_eq!(report.vectors["v2"].storage.extra_ram_bytes, None);
    assert!(report.sparse_vectors["sp"].storage.files.is_empty());
    assert_eq!(report.sparse_vectors["sp"].storage.extra_ram_bytes, None);

    assert_eq!(restored.available_point_count(), NUM_POINTS);
    for i in 1..=NUM_POINTS as u64 {
        assert!(restored.vector("v2", i.into()).unwrap().is_none());
        assert!(restored.vector("sp", i.into()).unwrap().is_none());
        assert!(
            restored
                .vector(DEFAULT_VECTOR_NAME, i.into())
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn test_missing_storage_for_hnsw_indexed_vector_does_not_fallback_to_empty_placeholder() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp").tempdir().unwrap();
    let mut segment = build_immutable_segment_with_data(dir.path(), temp_dir.path());
    let _scope = ambient::test_guard();

    assert!(
        segment
            .create_vector_name(100, "v2", &dense_vector_name_config(32))
            .unwrap()
    );

    let segment_path = segment.data_path();
    let segment_uuid = segment.uuid;
    segment.flush(true).unwrap();
    drop(segment);

    let state_path = segment_path.join(SEGMENT_STATE_FILE);
    let state_str = fs_err::read_to_string(&state_path).unwrap();
    let mut state: serde_json::Value = serde_json::from_str(&state_str).unwrap();
    state["config"]["vector_data"]["v2"]["index"] =
        serde_json::to_value(Indexes::Hnsw(Default::default())).unwrap();
    fs_err::write(&state_path, serde_json::to_string_pretty(&state).unwrap()).unwrap();

    assert!(!get_vector_storage_path(&segment_path, "v2").exists());
    assert!(!get_vector_index_path(&segment_path, "v2").exists());

    let stopped = AtomicBool::new(false);
    let result = load_segment(&segment_path, segment_uuid, None, &stopped, false);
    assert!(
        result.is_err(),
        "HNSW-indexed vector missing storage files must fail to load rather than falling back to an empty placeholder"
    );
}
