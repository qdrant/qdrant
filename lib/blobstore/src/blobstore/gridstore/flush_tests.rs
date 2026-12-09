//! Tests for flushers: their pending updates, and detecting overlapping flushers, which must
//! never happen.

use std::path::Path;

use ahash::AHashMap;
use common::ambient;
use common::ambient::hw::HwMetric;
use common::generic_consts::Random;
use common::universal_io::{MmapFile, MmapFs, Populate};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::Gridstore;
use crate::blobstore::{Blobstore, BlobstoreReader, Flusher};
use crate::config::{Compression, DEFAULT_PAGE_SIZE_BYTES};
use crate::fixtures::{Payload, empty_storage_sized};
use crate::tracker::{PointOffset, ValuePointer};

const READ: HwMetric = HwMetric::PayloadIoRead;
const WRITE: HwMetric = HwMetric::PayloadIoWrite;

type Values = AHashMap<PointOffset, Payload>;

fn empty_storage() -> (tempfile::TempDir, Blobstore<Payload>) {
    // No compression, so equally long values take equally many blocks and reuse freed blocks
    empty_storage_sized(DEFAULT_PAGE_SIZE_BYTES, Compression::None)
}

fn payload(value: &str) -> Payload {
    let mut payload = Payload::default();
    payload.0.insert(
        "key".to_string(),
        serde_json::Value::String(value.to_string()),
    );
    payload
}

fn get(storage: &Blobstore<Payload>, point_offset: PointOffset) -> Option<Payload> {
    storage.get_value::<Random>(point_offset, READ).unwrap()
}

/// Read the values from disk, as a reopen would see them, without replaying the journal
fn get_on_disk(path: &Path, point_offsets: impl Iterator<Item = PointOffset>) -> Values {
    let reader =
        BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path.to_path_buf(), Populate::No)
            .unwrap();
    point_offsets
        .filter_map(|point_offset| {
            let value = reader.get_value::<Random>(point_offset, READ).unwrap()?;
            Some((point_offset, value))
        })
        .collect()
}

fn blocks_of(storage: &Blobstore<Payload>, pointer: ValuePointer) -> u32 {
    let block_size = storage.as_gridstore().config.block_size_bytes;
    Gridstore::<Payload, MmapFile>::blocks_for_value(pointer.length as usize, block_size)
}

/// Assert that the blocks of all values are marked as used, so they can't be reused
fn assert_values_blocks_used(storage: &Blobstore<Payload>) {
    let bitmask = storage.as_gridstore().bitmask.read();
    for point_offset in 0..storage.max_point_offset() {
        let Some(pointer) = storage.get_pointer(point_offset) else {
            continue;
        };
        for block in 0..blocks_of(storage, pointer) {
            assert!(
                bitmask
                    .is_block_used(pointer.page_id, pointer.block_offset + block)
                    .unwrap(),
                "block {block} of point {point_offset} is free: {pointer:?}",
            );
        }
    }
}

/// Capturing a flusher while another one is alive is a bug, flushes are serialized.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "overlapping Gridstore flushers")]
fn test_overlapping_flushers_panic() {
    let (_dir, mut storage) = empty_storage();
    let _scope = ambient::test_guard();

    storage.put_value(0, &payload("value 0"), WRITE).unwrap();

    let _flusher_1 = storage.flusher();
    let _flusher_2 = storage.flusher();
}

/// In release builds, an overlapping flusher fails without writing, the other one still works.
#[test]
#[cfg(not(debug_assertions))]
fn test_overlapping_flusher_fails() {
    let (dir, mut storage) = empty_storage();
    let path = dir.path().to_path_buf();
    let _scope = ambient::test_guard();

    storage.put_value(0, &payload("value A"), WRITE).unwrap();
    let flusher_1 = storage.flusher();
    storage.put_value(0, &payload("value B"), WRITE).unwrap();
    let flusher_2 = storage.flusher();

    flusher_2().unwrap_err();
    assert!(get_on_disk(&path, 0..1).is_empty());

    flusher_1().unwrap();
    assert_eq!(
        get_on_disk(&path, 0..1),
        Values::from_iter([(0, payload("value A"))]),
    );

    // The next flusher persists the rest
    storage.flusher()().unwrap();
    assert_eq!(
        get_on_disk(&path, 0..1),
        Values::from_iter([(0, payload("value B"))]),
    );
    assert_values_blocks_used(&storage);
}

/// A flusher dropped without running, or one that failed, doesn't overlap with the next one.
#[test]
fn test_dropped_flusher_does_not_overlap() {
    let (dir, mut storage) = empty_storage();
    let path = dir.path().to_path_buf();
    let _scope = ambient::test_guard();

    storage.put_value(0, &payload("value A"), WRITE).unwrap();
    drop(storage.flusher());

    storage.put_value(0, &payload("value B"), WRITE).unwrap();
    storage.flusher()().unwrap();
    assert_eq!(
        get_on_disk(&path, 0..1),
        Values::from_iter([(0, payload("value B"))]),
    );
    assert_values_blocks_used(&storage);
}

/// Deleting a value that was replaced since the last flush must free the persisted value too.
#[test]
fn test_delete_frees_replaced_persisted_value() {
    let (_dir, mut storage) = empty_storage();
    let _scope = ambient::test_guard();

    storage.put_value(0, &payload("value A"), WRITE).unwrap();
    storage.flusher()().unwrap();
    storage.put_value(0, &payload("value B"), WRITE).unwrap();
    storage.delete_value(0).unwrap();
    storage.flusher()().unwrap();

    let used_blocks = storage.as_gridstore().bitmask.read().used_blocks().unwrap();
    assert_eq!(used_blocks, 0, "all blocks must be free");
}

/// Randomly interleave updates with capturing, running and dropping a flusher. Compare against a
/// model in memory and on disk after every step.
#[test]
fn test_flushers_behave_like_hashmap() {
    // Without reopening, so no blocks leak and we can check that all are freed
    for seed in 0..16 {
        flushers_behave_like_hashmap(seed, 1_500, false);
    }
    for seed in 16..32 {
        flushers_behave_like_hashmap(seed, 1_500, true);
    }
}

fn flushers_behave_like_hashmap(seed: u64, operations: usize, reopen: bool) {
    // Few points and value lengths, so freed blocks are reused often, also by the same point with
    // an equal pointer
    const POINTS: PointOffset = 6;
    const VALUE_LENGTHS: [usize; 4] = [8, 100, 200, 400];

    let rng = &mut StdRng::seed_from_u64(seed);
    let (dir, mut storage) = empty_storage();
    let path = dir.path().to_path_buf();
    let _scope = ambient::test_guard();

    // Latest values
    let mut model = Values::new();
    // Values on disk, as captured by the last flusher that ran
    let mut disk_model = Values::new();
    // Flusher that didn't run yet, with the values it persists. Flushes are serialized, so there
    // is at most one
    let mut flusher: Option<(Flusher, Values)> = None;
    // Reopening with unflushed changes leaks blocks, the bitmask is persisted eagerly
    let mut may_leak = false;
    let mut next_value = 0;

    for operation in 0..operations {
        let context = format!("seed {seed}, operation {operation}");

        match rng.random_range(0..100) {
            // Put
            0..35 => {
                let point_offset = rng.random_range(0..POINTS);
                let length = VALUE_LENGTHS[rng.random_range(0..VALUE_LENGTHS.len())];
                let value = format!("{next_value:0length$}");
                next_value += 1;
                storage
                    .put_value(point_offset, &payload(&value), WRITE)
                    .unwrap();
                model.insert(point_offset, payload(&value));
            }
            // Delete
            35..50 => {
                let point_offset = rng.random_range(0..POINTS);
                let deleted = storage.delete_value(point_offset).unwrap();
                assert_eq!(deleted, model.remove(&point_offset), "{context}");
            }
            // Capture a flusher, updates may come in before it runs
            50..72 => {
                if flusher.is_none() {
                    flusher = Some((storage.flusher(), model.clone()));
                }
            }
            // Run the flusher
            72..95 => {
                let Some((run, values)) = flusher.take() else {
                    continue;
                };
                run().unwrap();
                disk_model = values;
                assert_eq!(
                    get_on_disk(&path, 0..POINTS),
                    disk_model,
                    "{context}: on disk",
                );
            }
            // Drop the flusher without running it
            95..98 => {
                flusher = None;
            }
            // Reopen, losing unflushed changes
            98..100 if reopen => {
                flusher = None;
                may_leak |= !storage
                    .as_gridstore()
                    .tracker
                    .read()
                    .pending_updates
                    .is_empty();
                drop(storage);
                storage = Blobstore::open(MmapFs, path.clone(), Populate::No).unwrap();
                model = disk_model.clone();
            }
            98..100 => {}
            _ => unreachable!(),
        }

        for point_offset in 0..POINTS {
            assert_eq!(
                get(&storage, point_offset).as_ref(),
                model.get(&point_offset),
                "{context}: point {point_offset}",
            );
        }
        assert_values_blocks_used(&storage);
    }

    // Run the remaining flusher, then flush everything
    if let Some((run, _)) = flusher.take() {
        run().unwrap();
    }
    storage.flusher()().unwrap();
    assert_eq!(get_on_disk(&path, 0..POINTS), model, "seed {seed}: on disk");
    assert_values_blocks_used(&storage);

    // All blocks of replaced and deleted values must be freed
    if !may_leak {
        let used_blocks = storage.as_gridstore().bitmask.read().used_blocks().unwrap();
        let value_blocks: u32 = (0..POINTS)
            .filter_map(|point_offset| storage.get_pointer(point_offset))
            .map(|pointer| blocks_of(&storage, pointer))
            .sum();
        assert_eq!(
            used_blocks, value_blocks as usize,
            "seed {seed}: leaked blocks"
        );
    }

    drop(storage);
    let storage = Blobstore::<Payload>::open(MmapFs, path, Populate::No).unwrap();
    for point_offset in 0..POINTS {
        assert_eq!(
            get(&storage, point_offset).as_ref(),
            model.get(&point_offset),
            "seed {seed}: point {point_offset} after reopen",
        );
    }
}
