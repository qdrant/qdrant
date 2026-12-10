//! Restoring a segment from a snapshot validates its untrusted sparse vector index, and removes an
//! invalid one to be rebuilt on load.

use std::collections::HashMap;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use common::storage_version::VERSION_FILE;
use common::types::DeferredBehavior;
use half::f16;
use posting_list::CHUNK_LEN;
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

use crate::data_types::index::TextIndexParams;
use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, VectorInternal};
use crate::entry::entry_point::{
    NonAppendableSegmentEntry as _, ReadSegmentEntry as _, SegmentEntry as _,
};
use crate::index::payload_config::PayloadIndexType;
use crate::index::sparse_index::sparse_index_config::{SparseIndexConfig, SparseIndexType};
use crate::json_path::JsonPath;
use crate::payload_json;
use crate::segment::{SEGMENT_STATE_FILE, Segment};
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::segment_constructor::{
    build_segment, get_payload_index_path, get_vector_index_path, load_segment,
};
use crate::types::{
    Condition, Distance, FieldCondition, Filter, HnswGlobalConfig, Indexes, Match, Memory,
    PayloadFieldSchema, PayloadSchemaParams, SegmentConfig, SparseVectorDataConfig,
    SparseVectorStorageType, VectorDataConfig, VectorStorageDatatype, VectorStorageType,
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

const TEXT: &str = "text";

/// Points with the shared token, so its posting list spans a few chunks
const TEXT_POINTS: u64 = 300;

fn text_index_path(segment_path: &Path) -> PathBuf {
    PayloadIndexType::FullTextIndex
        .storage_dir(&get_payload_index_path(segment_path), &JsonPath::new(TEXT))
}

/// Build a non-appendable segment with a persisted full-text index. Every document holds the token
/// `common`.
fn build_text_indexed_segment(segments_dir: &Path, params: TextIndexParams) -> PathBuf {
    let source_dir = Builder::new().prefix("source").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("temp").tempdir().unwrap();

    let config = |storage_type| SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: 1,
                distance: Distance::Dot,
                storage_type,
                index: Indexes::Plain {},
                quantization_config: None,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: HashMap::new(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };

    let (mut source, _) = build_segment(
        source_dir.path(),
        &config(VectorStorageType::default()),
        None,
        true,
    )
    .unwrap();
    for i in 0..TEXT_POINTS {
        let vectors = NamedVectors::from_ref(DEFAULT_VECTOR_NAME, [1.0].as_slice().into());
        source.upsert_point(i + 1, i.into(), vectors).unwrap();
        let payload = payload_json! { "text": format!("common word{i}") };
        source.set_full_payload(i + 1, i.into(), &payload).unwrap();
    }
    let schema = PayloadFieldSchema::FieldParams(PayloadSchemaParams::Text(params));
    source
        .create_field_index(TEXT_POINTS + 1, &JsonPath::new(TEXT), Some(&schema))
        .unwrap();

    let target_config = config(VectorStorageType::Mmap);
    assert!(!target_config.is_appendable());
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &target_config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(segments_dir);
    segment.segment_path.clone()
}

/// Which offset of a posting list with two chunks to set to all ones, as fuzzing a snapshot did
#[derive(Clone, Copy, Debug)]
enum Corruption {
    /// Its offset in the file, in its header
    PostingOffset,
    /// The id data offset of its second chunk
    ChunkOffset,
}

fn corrupt_text_postings(segment_path: &Path, phrase_matching: bool, corruption: Corruption) {
    let path = text_index_path(segment_path).join("postings.dat");
    let mut data = fs_err::read(&path).unwrap();
    let read_u32 =
        |data: &[u8], at: usize| u32::from_ne_bytes(data[at..at + 4].try_into().unwrap());

    // File header of 40 bytes, starting with the posting count. Then a header of 24 bytes per
    // posting list, starting with its offset and chunk count.
    let posting_count = read_u32(&data, 0) as usize;
    let header = (0..posting_count)
        .map(|token| 40 + token * 24)
        .find(|&header| read_u32(&data, header + 8) >= 2)
        .expect("a posting list with two chunks");
    if let Corruption::PostingOffset = corruption {
        data[header..header + size_of::<u64>()].fill(0xFF);
        fs_err::write(&path, data).unwrap();
        return;
    }
    let posting_offset = read_u32(&data, header) as usize;

    // A posting list starts with its last id, then the chunks: initial id, id data offset, and
    // with positions an offset into the positions per id
    let chunk_size = 2 * size_of::<u32>() + usize::from(phrase_matching) * 4 * CHUNK_LEN;
    let second_chunk_offset = posting_offset + size_of::<u32>() + chunk_size + size_of::<u32>();
    data[second_chunk_offset..second_chunk_offset + 4].fill(0xFF);

    fs_err::write(&path, data).unwrap();
}

/// Points matching the token `common` with a full-text condition
fn read_common(segment: &Segment) -> usize {
    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        JsonPath::new(TEXT),
        Match::new_text("common"),
    )));
    segment
        .read_filtered(
            None,
            None,
            Some(&filter),
            &AtomicBool::new(false),
            DeferredBehavior::WithDeferred,
        )
        .unwrap()
        .len()
}

fn load(segment_path: &Path) -> Segment {
    load_segment(
        segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .unwrap()
}

#[rstest]
fn test_restore_validates_full_text_index(
    #[values(false, true)] phrase_matching: bool,
    #[values(Memory::Pinned, Memory::Cached, Memory::Cold)] memory: Memory,
    #[values(Corruption::PostingOffset, Corruption::ChunkOffset)] corruption: Corruption,
) {
    let _scope = ambient::test_guard();
    let segments_dir = Builder::new().prefix("segments").tempdir().unwrap();
    let params = TextIndexParams {
        phrase_matching: Some(phrase_matching),
        memory: Some(memory),
        ..Default::default()
    };
    let segment_path = build_text_indexed_segment(segments_dir.path(), params);
    let postings_path = text_index_path(&segment_path).join("postings.dat");

    // A segment directory is restored in place, a sound index is kept
    Segment::restore_snapshot_in_place(&segment_path).unwrap();
    assert!(postings_path.exists());

    corrupt_text_postings(&segment_path, phrase_matching, corruption);

    // Restoring removes the invalid index
    Segment::restore_snapshot_in_place(&segment_path).unwrap();
    assert!(
        !text_index_path(&segment_path).exists(),
        "invalid full-text index must be removed",
    );

    // Loading rebuilds a sound one
    let segment = load(&segment_path);
    assert_eq!(read_common(&segment), TEXT_POINTS as usize);
    drop(segment);
    Segment::restore_snapshot_in_place(&segment_path).unwrap();
    assert!(
        postings_path.exists(),
        "rebuilt full-text index must be kept"
    );
}

/// Rewrite the segment as a legacy v0.5 segment, as a snapshot may claim. Loading it only
/// migrates its state, see `load_segment`, so the rest of the segment stays as is.
fn downgrade_to_v5(segment_path: &Path) {
    let state_path = segment_path.join(SEGMENT_STATE_FILE);
    let state: serde_json::Value =
        serde_json::from_slice(&fs_err::read(&state_path).unwrap()).unwrap();
    let state_v5 = serde_json::json!({
        "version": state["version"],
        "config": {
            "vector_data": {
                DEFAULT_VECTOR_NAME: { "size": 1, "distance": "Dot", "on_disk": true },
            },
            "index": { "type": "plain", "options": {} },
            "storage_type": { "type": "mmap" },
            "payload_storage_type": state["config"]["payload_storage_type"],
        },
    });
    fs_err::write(&state_path, serde_json::to_vec(&state_v5).unwrap()).unwrap();
    fs_err::write(segment_path.join(VERSION_FILE), "0.5.0").unwrap();
}

#[rstest]
fn test_restore_validates_full_text_index_of_legacy_segment(
    #[values(Corruption::PostingOffset, Corruption::ChunkOffset)] corruption: Corruption,
) {
    let _scope = ambient::test_guard();
    let segments_dir = Builder::new().prefix("segments").tempdir().unwrap();
    let params = TextIndexParams {
        memory: Some(Memory::Cold),
        ..Default::default()
    };
    let segment_path = build_text_indexed_segment(segments_dir.path(), params);
    downgrade_to_v5(&segment_path);

    // A sound index is kept
    Segment::restore_snapshot_in_place(&segment_path).unwrap();
    assert!(text_index_path(&segment_path).join("postings.dat").exists());

    corrupt_text_postings(&segment_path, false, corruption);

    // The legacy version doesn't skip validating the full-text index
    Segment::restore_snapshot_in_place(&segment_path).unwrap();
    assert!(
        !text_index_path(&segment_path).exists(),
        "invalid full-text index of a legacy segment must be removed",
    );

    // Loading migrates the segment and rebuilds a sound index
    let segment = load(&segment_path);
    assert_eq!(read_common(&segment), TEXT_POINTS as usize);
}
