//! Tests for [`PostingListView::validate`].

use std::panic::{AssertUnwindSafe, catch_unwind};

use common::types::PointOffsetType;
use zerocopy::little_endian::U32;

use crate::{CHUNK_LEN, PostingList, PostingValue, RemainderPosting, UnsizedHandler, UnsizedValue};

/// Value stored in the variable-size data, decodes any bytes
#[derive(Debug, Clone)]
struct Bytes(Vec<u8>);

impl PostingValue for Bytes {
    type Handler = UnsizedHandler<Bytes>;
}

impl UnsizedValue for Bytes {
    fn write_len(&self) -> usize {
        self.0.len()
    }

    fn write_to(&self, dst: &mut [u8]) {
        dst.copy_from_slice(&self.0);
    }

    fn from_bytes(data: &[u8]) -> Self {
        Bytes(data.to_vec())
    }
}

/// Lengths around the chunk and remainder boundaries
const LENGTHS: [usize; 7] = [
    0,
    1,
    CHUNK_LEN - 1,
    CHUNK_LEN,
    CHUNK_LEN + 1,
    3 * CHUNK_LEN + 5,
    1000,
];

/// Ids with growing gaps, so chunks use different bit widths
fn ids(len: usize) -> impl Iterator<Item = PointOffsetType> {
    (0..len as PointOffsetType).map(|i| i * 3 + i * i / 7)
}

fn ids_list(len: usize) -> PostingList<()> {
    ids(len).map(|id| (id, ())).collect()
}

fn bytes_list(len: usize) -> PostingList<Bytes> {
    ids(len)
        .map(|id| (id, Bytes(vec![id as u8; id as usize % 5])))
        .collect()
}

/// Reading every element, as a search may
fn read_all<V: PostingValue>(list: &PostingList<V>) {
    let view = list.view();
    view.for_each_id_chunk(|_| {});
    view.clone().len_iter().for_each(drop);
    view.into_iter().for_each(drop);
}

/// A malformed list must fail validation, and indeed panics on reading
fn assert_invalid<V: PostingValue>(list: &PostingList<V>, expected: &str) {
    assert_eq!(list.view().validate(), Err(expected));
    assert!(
        catch_unwind(AssertUnwindSafe(|| read_all(list))).is_err(),
        "reading must panic, or validating it is not needed",
    );
}

#[test]
fn test_built_lists_are_valid() {
    for len in LENGTHS {
        let list = ids_list(len);
        assert_eq!(list.view().validate(), Ok(()), "ids, len {len}");

        let list: PostingList<u32> = ids(len).map(|id| (id, id)).collect();
        assert_eq!(list.view().validate(), Ok(()), "sized values, len {len}");

        let list = bytes_list(len);
        assert_eq!(list.view().validate(), Ok(()), "unsized values, len {len}");
    }
}

#[test]
fn test_chunk_offset_out_of_bounds() {
    // As written by a fuzzed snapshot, all bytes set
    let mut list = ids_list(1000);
    list.chunks[1].offset = U32::new(u32::MAX);
    assert_invalid(&list, "chunk offset out of bounds");

    // Offsets that decrease
    let mut list = ids_list(1000);
    list.chunks.swap(1, 2);
    assert!(list.view().validate().is_err());
}

#[test]
fn test_chunk_not_a_bitpacked_block() {
    // The last chunk loses a byte. Its ids decompress wrong, but without panicking.
    let mut list = ids_list(1000);
    list.id_data.pop();
    assert_eq!(
        list.view().validate(),
        Err("chunk size is not a valid bit-packed block"),
    );

    // A single chunk of more bits per id than an id has
    let mut list = ids_list(CHUNK_LEN);
    list.id_data.resize(34 * CHUNK_LEN / 8, 0);
    assert_eq!(
        list.view().validate(),
        Err("chunk size is not a valid bit-packed block"),
    );
}

#[test]
fn test_chunk_does_not_start_at_initial_id() {
    let mut list = ids_list(1000);
    let start = list.chunks[1].offset.get() as usize;
    list.id_data[start] ^= 1;
    assert_eq!(
        list.view().validate(),
        Err("chunk does not start at its initial id"),
    );
}

#[test]
fn test_ids_not_sorted() {
    let mut list = ids_list(1000);
    list.chunks[1].initial_id = U32::new(0);
    let start = list.chunks[1].offset.get() as usize;
    let end = list.chunks[2].offset.get() as usize;
    list.id_data[start..end].fill(0);
    assert_eq!(list.view().validate(), Err("chunk ids are not sorted"));

    let mut list = ids_list(CHUNK_LEN + 5);
    list.remainders.swap(1, 2);
    assert_eq!(list.view().validate(), Err("remainder ids are not sorted"),);
}

#[test]
fn test_too_many_remainders() {
    let mut list = ids_list(CHUNK_LEN - 1);
    for _ in 0..2 {
        let next_id = list.last_id.unwrap() + 1;
        list.remainders.push(RemainderPosting {
            id: U32::new(next_id),
            value: (),
        });
        list.last_id = Some(next_id);
    }
    assert_invalid(&list, "too many remainders");
}

#[test]
fn test_value_offsets() {
    // Beyond the variable-size data
    let mut list = bytes_list(1000);
    list.remainders.last_mut().unwrap().value = U32::new(u32::MAX);
    assert_invalid(&list, "value offset out of bounds");

    // Decreasing
    let mut list = bytes_list(1000);
    list.chunks[1].sized_values[3] = U32::new(0);
    assert_invalid(&list, "value offsets are not sorted");
}
