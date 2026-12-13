use std::borrow::Cow;
use std::mem::{offset_of, size_of};

use common::ambient;
use common::types::PointOffsetType;
use common::universal_io::{MmapFile, MmapFs};
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng as _};

use super::{CHUNK_SIZE, CompressedPostingList};
use crate::common::types::DimWeight;
use crate::index::inverted_index::InvertedIndex as _;
use crate::index::inverted_index::inverted_index_compressed_mmap::{
    InvertedIndexCompressedMmap, InvertedIndexFileHeader, PostingListFileHeader,
    index_config_file_path, index_file_path,
};
use crate::index::inverted_index::inverted_index_ram::InvertedIndexRam;
use crate::index::posting_list::PostingList;

/// Sorted ids with gaps, as a built posting list has
fn ids(count: usize) -> Vec<PointOffsetType> {
    (0..count as PointOffsetType)
        .map(|i| 1000 + i * 3)
        .collect()
}

fn records(ids: &[PointOffsetType]) -> Vec<(PointOffsetType, DimWeight)> {
    ids.iter().map(|&id| (id, 1.0)).collect()
}

fn list(ids: &[PointOffsetType]) -> CompressedPostingList<f32> {
    CompressedPostingList::from(records(ids))
}

#[test]
fn test_validate_built_lists() {
    for count in [
        0,
        1,
        2,
        CHUNK_SIZE - 1,
        CHUNK_SIZE,
        CHUNK_SIZE + 1,
        3 * CHUNK_SIZE + 5,
    ] {
        assert_eq!(list(&ids(count)).view().validate(), Ok(()), "count {count}");
    }

    // Random gaps, including ids close to the maximum
    let mut rng = StdRng::seed_from_u64(42);
    for _ in 0..100 {
        let count = rng.random_range(0..1000);
        let mut ids: Vec<PointOffsetType> = (0..count).map(|_| rng.random()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(list(&ids).view().validate(), Ok(()));
    }
}

#[test]
fn test_validate_unsorted_remainders() {
    // Remainder below the previous remainder
    let mut list = list(&ids(3));
    list.remainders[2].record_id = 0;
    assert!(list.view().validate().is_err());

    // Remainder below the last chunk id
    let mut list = list_with_chunks();
    list.remainders[0].record_id = 1000;
    assert!(list.view().validate().is_err());
}

#[test]
fn test_validate_duplicate_ids() {
    // Duplicates are not built, but keep search in bounds, so they are accepted
    let mut list = list(&ids(3));
    list.remainders[1].record_id = list.remainders[0].record_id;
    assert_eq!(list.view().validate(), Ok(()));
}

#[test]
fn test_validate_unsorted_chunks() {
    // Chunk below the previous chunk
    let mut list = list_with_chunks();
    list.chunks[1].initial = 0;
    assert!(list.view().validate().is_err());

    // Chunk ids that wrap around on decompression
    let mut list = list_with_chunks();
    list.chunks[1].initial = PointOffsetType::MAX - 10;
    assert!(list.view().validate().is_err());
}

#[test]
fn test_validate_invalid_chunk_data() {
    // Chunk offset out of bounds
    let mut list = list_with_chunks();
    list.chunks[1].offset = list.id_data.len() as u32 + 1;
    assert!(list.view().validate().is_err());

    // Chunk offsets in the wrong order
    let mut list = list_with_chunks();
    list.chunks.swap(0, 1);
    assert!(list.view().validate().is_err());

    // Chunk size that is not a bit-packed block
    let mut list = list_with_chunks();
    list.id_data.pop();
    assert!(list.view().validate().is_err());

    // Chunk size of more than 32 bits per id
    let mut list = list_with_chunks();
    let last_offset = list.chunks.last().unwrap().offset as usize;
    list.id_data.resize(last_offset + 33 * CHUNK_SIZE / 8, 0);
    assert!(list.view().validate().is_err());
}

#[test]
fn test_validate_wrong_last_id() {
    for count in [1, 3, CHUNK_SIZE, 2 * CHUNK_SIZE + 2] {
        let mut list = list(&ids(count));
        list.last_id = Some(list.last_id.unwrap() + 1);
        assert!(list.view().validate().is_err(), "count {count}");

        list.last_id = None;
        assert!(list.view().validate().is_err(), "count {count}");
    }

    let mut list = list(&[]);
    list.last_id = Some(0);
    assert!(list.view().validate().is_err());
}

/// List with two chunks and two remainders
fn list_with_chunks() -> CompressedPostingList<f32> {
    let list = list(&ids(2 * CHUNK_SIZE + 2));
    assert_eq!(list.chunks.len(), 2);
    assert_eq!(list.remainders.len(), 2);
    list
}

/// Write an index with two non-empty posting lists to disk
fn write_index(dir: &std::path::Path) {
    let ram_index = InvertedIndexRam {
        postings: vec![
            PostingList::from(records(&ids(CHUNK_SIZE + 3))),
            PostingList::from(records(&ids(5))),
        ],
        vector_count: CHUNK_SIZE + 3,
        total_sparse_size: 0,
    };
    InvertedIndexCompressedMmap::<f32, MmapFile>::from_ram_index(
        &MmapFs,
        Cow::Owned(ram_index),
        dir,
    )
    .unwrap();
}

fn validate_index(dir: &std::path::Path) -> bool {
    InvertedIndexCompressedMmap::<f32, MmapFile>::open_ro(&MmapFs, dir)
        .unwrap()
        .validate()
        .is_ok()
}

#[test]
fn test_validate_index_file() {
    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new().tempdir().unwrap();
    write_index(dir.path());
    assert!(validate_index(dir.path()));

    // Corrupt the last id of the second posting list in the file
    let file_path = index_file_path(dir.path());
    let mut data = fs_err::read(&file_path).unwrap();
    let header_size = size_of::<PostingListFileHeader<f32>>();
    let offset = header_size + offset_of!(PostingListFileHeader<f32>, last_id);
    data[offset..offset + size_of::<u32>()].copy_from_slice(&1u32.to_ne_bytes());
    fs_err::write(&file_path, data).unwrap();

    assert!(!validate_index(dir.path()));
}

#[test]
fn test_validate_index_file_posting_count_overflow() {
    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new().tempdir().unwrap();
    write_index(dir.path());

    // A posting count whose headers size overflows must not wrap to a few valid headers
    let config_path = index_config_file_path(dir.path());
    let mut header: InvertedIndexFileHeader =
        serde_json::from_slice(&fs_err::read(&config_path).unwrap()).unwrap();
    let header_size = size_of::<PostingListFileHeader<f32>>();
    header.posting_count = usize::MAX / header_size + 2;
    assert!(header.posting_count.wrapping_mul(header_size) < 4 * header_size);
    fs_err::write(&config_path, serde_json::to_vec(&header).unwrap()).unwrap();

    assert!(!validate_index(dir.path()));
}
