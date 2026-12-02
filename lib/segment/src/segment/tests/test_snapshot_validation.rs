//! Restoring a segment from a snapshot validates its untrusted sparse vector index, and removes an
//! invalid one to be rebuilt on load.

use std::collections::HashMap;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use half::f16;
use rstest::rstest;
use sparse::common::sparse_vector::SparseVector;
use sparse::common::types::{QuantizedU8, Weight};
use sparse::index::compressed_posting_list::CompressedPostingChunk;
use sparse::index::inverted_index::inverted_index_compressed_mmap::{
    PostingListFileHeader, index_file_path,
};
use tempfile::Builder;
use uuid::Uuid;
use zerocopy::FromBytes as _;

use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::vectors::VectorInternal;
use crate::entry::entry_point::SegmentEntry as _;
use crate::index::sparse_index::sparse_index_config::{SparseIndexConfig, SparseIndexType};
use crate::segment::Segment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::segment_constructor::{build_segment, get_vector_index_path, load_segment};
use crate::types::{
    HnswGlobalConfig, SegmentConfig, SparseVectorDataConfig, SparseVectorStorageType,
    VectorStorageDatatype,
};

const SPARSE: &str = "sparse";

fn segment_config(index_type: SparseIndexType, datatype: VectorStorageDatatype) -> SegmentConfig {
    SegmentConfig {
        vector_data: HashMap::new(),
        sparse_vector_data: HashMap::from([(
            SPARSE.to_owned(),
            SparseVectorDataConfig {
                index: SparseIndexConfig::new(None, index_type, Some(datatype), None),
                storage_type: SparseVectorStorageType::Mmap,
                modifier: None,
                datatype: None,
            },
        )]),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    }
}

/// Build a segment with a persisted sparse index. Its first posting list has a chunk and
/// remainders.
fn build_indexed_segment(
    segments_dir: &Path,
    index_type: SparseIndexType,
    datatype: VectorStorageDatatype,
) -> PathBuf {
    let source_dir = Builder::new().prefix("source").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("temp").tempdir().unwrap();

    let appendable_config = segment_config(SparseIndexType::MutableRam, datatype);
    let (mut source, _) = build_segment(source_dir.path(), &appendable_config, None, true).unwrap();
    for i in 0..200u64 {
        let sparse =
            SparseVector::new(vec![0, 1, (i % 7) as u32 + 2], vec![1.0, 2.0, 3.0]).unwrap();
        let mut vectors = NamedVectors::default();
        vectors.insert(SPARSE.to_owned(), VectorInternal::from(sparse));
        source.upsert_point(i + 1, i.into(), vectors).unwrap();
    }

    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &segment_config(index_type, datatype),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(segments_dir);
    segment.segment_path.clone()
}

/// Set the first remainder id of the first posting list below the ids of its chunk
fn corrupt_first_remainder<W: Weight>(segment_path: &Path) {
    let file_path = index_file_path(&get_vector_index_path(segment_path, SPARSE));
    let mut data = fs_err::read(&file_path).unwrap();

    let (header, _) = PostingListFileHeader::<W>::read_from_prefix(&data).unwrap();
    assert!(header.chunks_count > 0);
    let remainders_start = header.ids_start as usize
        + header.ids_len as usize
        + header.chunks_count as usize * size_of::<CompressedPostingChunk<W>>();
    data[remainders_start..remainders_start + size_of::<u32>()]
        .copy_from_slice(&0u32.to_ne_bytes());

    fs_err::write(&file_path, data).unwrap();
}

#[rstest]
fn test_restore_validates_sparse_index(
    #[values(SparseIndexType::Mmap, SparseIndexType::ImmutableRam)] index_type: SparseIndexType,
    #[values(
        VectorStorageDatatype::Float32,
        VectorStorageDatatype::Float16,
        VectorStorageDatatype::Uint8
    )]
    datatype: VectorStorageDatatype,
) {
    let _scope = ambient::test_guard();
    let segments_dir = Builder::new().prefix("segments").tempdir().unwrap();
    let segment_path = build_indexed_segment(segments_dir.path(), index_type, datatype);

    // A segment directory is restored in place, a sound index is kept
    Segment::restore_snapshot_in_place(&segment_path).unwrap();
    assert!(get_vector_index_path(&segment_path, SPARSE).exists());

    match datatype {
        VectorStorageDatatype::Float32 => corrupt_first_remainder::<f32>(&segment_path),
        VectorStorageDatatype::Float16 => corrupt_first_remainder::<f16>(&segment_path),
        VectorStorageDatatype::Uint8 => corrupt_first_remainder::<QuantizedU8>(&segment_path),
        VectorStorageDatatype::Turbo4
        | VectorStorageDatatype::Turbo8
        | VectorStorageDatatype::Turbo16 => unreachable!(),
    }

    assert_restore_rebuilds_sparse_index(&segment_path);
}

#[test]
fn test_restore_rebuilds_mismatching_sparse_index_datatype() {
    let _scope = ambient::test_guard();
    let segments_dir = Builder::new().prefix("segments").tempdir().unwrap();
    let segment_path = build_indexed_segment(
        segments_dir.path(),
        SparseIndexType::Mmap,
        VectorStorageDatatype::Float32,
    );

    // Read-only segments load the index with the datatype from its stored config
    let config_path =
        SparseIndexConfig::get_config_path(&get_vector_index_path(&segment_path, SPARSE));
    let mut stored_config = SparseIndexConfig::load(&config_path).unwrap();
    stored_config.datatype = Some(VectorStorageDatatype::Uint8);
    stored_config.save(&config_path).unwrap();

    assert_restore_rebuilds_sparse_index(&segment_path);
}

/// Restoring removes the invalid sparse index, and loading the segment rebuilds a sound one
fn assert_restore_rebuilds_sparse_index(segment_path: &Path) {
    let index_path = get_vector_index_path(segment_path, SPARSE);
    Segment::restore_snapshot_in_place(segment_path).unwrap();
    assert!(!index_path.exists(), "invalid sparse index must be removed");

    drop(
        load_segment(
            segment_path,
            Uuid::nil(),
            None,
            &AtomicBool::new(false),
            false,
        )
        .unwrap(),
    );
    Segment::restore_snapshot_in_place(segment_path).unwrap();
    assert!(index_path.exists(), "rebuilt sparse index must be kept");
}
