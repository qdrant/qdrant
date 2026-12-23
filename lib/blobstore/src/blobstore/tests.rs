use std::io::{BufReader, Write as _};
use std::ops::Range;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use ahash::AHashMap;
use common::ambient;
use common::ambient::hw::HwMetric;
use common::generic_consts::{Random, Sequential};
use common::universal_io::{
    CachedFs, CachedReadFs, DiskCache, DiskCacheConfig, DiskCacheFs, DiskCacheFsContext, MmapFile,
    MmapFs, Populate, ReadOnly, UniversalRead, UniversalReadFs,
};
use fs_err as fs;
use fs_err::File;
use itertools::Itertools;
use rand::distr::Uniform;
use rand::prelude::Distribution;
use rand::seq::SliceRandom;
use rand::{Rng, RngExt};
use rstest::rstest;
use tempfile::{Builder, TempDir};

use super::*;
use crate::blob::Blob;
use crate::config::{
    Compression, CreateOptions, DEFAULT_BLOCK_SIZE_BYTES, DEFAULT_PAGE_SIZE_BYTES,
    DEFAULT_REGION_SIZE_BLOCKS, GridstoreConfig, LogstoreConfig, Mode, compress_lz4,
    decompress_lz4,
};
use crate::fixtures::{
    HM_FIELDS, Payload, default_config, empty_storage, empty_storage_mode, empty_storage_sized,
    minimal_payload, random_payload,
};

const READ: HwMetric = HwMetric::PayloadIoRead;
const WRITE: HwMetric = HwMetric::PayloadIoWrite;

#[rstest]
fn test_empty_payload_storage(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let (_dir, storage) = empty_storage_mode(mode);
    let payload = storage.get_value::<Random>(0, READ).unwrap();
    assert!(payload.is_none());
    assert_eq!(storage.get_storage_size_bytes().unwrap(), 0);
}

#[rstest]
fn test_put_single_empty_value(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let (_dir, mut storage) = empty_storage_mode(mode);

    let _scope = ambient::test_guard();

    // TODO: should we actually use the pages for empty values?
    let payload = Payload::default();
    storage.put_value(0, &payload, WRITE).unwrap();
    assert_eq!(storage.max_point_offset(), 1);
    if mode == Mode::Mutable {
        assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);
        assert_eq!(
            storage.as_gridstore().tracker.read().mapping_len().unwrap(),
            1
        );
    }

    let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
    assert!(stored_payload.is_some());
    assert_eq!(stored_payload.unwrap(), Payload::default());

    let size = storage.get_storage_size_bytes().unwrap();
    match mode {
        // Values occupy whole blocks
        Mode::Mutable => assert_eq!(size, DEFAULT_BLOCK_SIZE_BYTES),
        // Values are packed exactly, this is the compressed payload size
        Mode::AppendOnly => assert!(size > 0 && size < DEFAULT_BLOCK_SIZE_BYTES),
    }
}

#[rstest]
fn test_put_single_payload(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let (_dir, mut storage) = empty_storage_mode(mode);

    let mut payload = Payload::default();
    payload.0.insert(
        "key".to_string(),
        serde_json::Value::String("value".to_string()),
    );

    let _scope = ambient::test_guard();

    storage.put_value(0, &payload, WRITE).unwrap();
    assert_eq!(storage.max_point_offset(), 1);
    if mode == Mode::Mutable {
        assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);
        assert_eq!(
            storage.as_gridstore().tracker.read().mapping_len().unwrap(),
            1
        );
    }

    let page_mapping = storage.get_pointer(0).unwrap();
    assert_eq!(page_mapping.page_id, 0); // first page
    assert_eq!(page_mapping.block_offset, 0); // first cell

    let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
    assert!(stored_payload.is_some());
    assert_eq!(stored_payload.unwrap(), payload);

    let size = storage.get_storage_size_bytes().unwrap();
    match mode {
        // Values occupy whole blocks
        Mode::Mutable => assert_eq!(size, DEFAULT_BLOCK_SIZE_BYTES),
        // Values are packed exactly, this is the compressed payload size
        Mode::AppendOnly => assert!(size > 0 && size < DEFAULT_BLOCK_SIZE_BYTES),
    }
}

fn empty_storage_compression(
    mode: Mode,
    compression: Compression,
) -> (tempfile::TempDir, Blobstore<Payload>) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let config = match mode {
        Mode::Mutable => StorageConfig::Mutable(GridstoreConfig {
            compression,
            ..GridstoreConfig::DEFAULT
        }),
        Mode::AppendOnly => StorageConfig::AppendOnly(LogstoreConfig {
            compression,
            ..LogstoreConfig::DEFAULT
        }),
    };
    let storage = Blobstore::new(MmapFs, dir.path().to_path_buf(), config).unwrap();
    (dir, storage)
}

#[rstest]
fn test_put_get_value_bytes(
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let (_dir, mut storage) = empty_storage_compression(mode, compression);

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();
    let payload_0 = random_payload(rng, 2);
    let payload_1 = random_payload(rng, 2);

    // Serialized bytes put with `put_value_bytes` read back as the parsed value
    storage
        .put_value_bytes(0, payload_0.to_bytes(), hw_metric)
        .unwrap();
    assert_eq!(
        storage.get_value::<Random>(0, READ).unwrap(),
        Some(payload_0.clone()),
    );

    // Value put with `put_value` reads back with `get_value_bytes` as its `Blob` encoding
    storage.put_value(1, &payload_1, hw_metric).unwrap();
    assert_eq!(
        storage.get_value_bytes::<Random>(1, READ).unwrap(),
        Some(payload_1.to_bytes()),
    );
    assert_eq!(
        storage.get_value_bytes::<Random>(0, READ).unwrap(),
        Some(payload_0.to_bytes()),
    );

    // Missing point offset reads as None
    assert_eq!(storage.get_value_bytes::<Random>(2, READ).unwrap(), None);
}

#[rstest]
fn test_value_bytes_cross_compression(
    #[values(Mode::Mutable, Mode::AppendOnly)] source_mode: Mode,
    #[values(Mode::Mutable, Mode::AppendOnly)] target_mode: Mode,
) {
    let (_source_dir, mut source) = empty_storage_compression(source_mode, Compression::LZ4);
    let (_target_dir, mut target) = empty_storage_compression(target_mode, Compression::None);

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();
    let payloads = (0..10).map(|_| random_payload(rng, 2)).collect::<Vec<_>>();

    for (point_offset, payload) in payloads.iter().enumerate() {
        source
            .put_value(point_offset as PointOffset, payload, hw_metric)
            .unwrap();
    }

    // Transfer stored bytes as-is, without parsing
    for point_offset in 0..payloads.len() as PointOffset {
        let bytes = source
            .get_value_bytes::<Random>(point_offset, READ)
            .unwrap()
            .unwrap();
        target
            .put_value_bytes(point_offset, bytes, hw_metric)
            .unwrap();
    }

    for (point_offset, payload) in payloads.iter().enumerate() {
        assert_eq!(
            target
                .get_value::<Random>(point_offset as PointOffset, READ)
                .unwrap()
                .as_ref(),
            Some(payload),
        );
    }
}

#[rstest]
fn test_read_values_bytes(
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let (_dir, mut storage) = empty_storage_compression(mode, compression);

    let _scope = ambient::test_guard();

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();
    let payloads = (0..10).map(|_| random_payload(rng, 2)).collect::<Vec<_>>();

    for (point_offset, payload) in payloads.iter().enumerate() {
        storage
            .put_value(point_offset as PointOffset, payload, WRITE)
            .unwrap();
    }

    // Include offsets past the end: like `read_values`, they must not yield a value.
    let offsets: Vec<PointOffset> = (0..payloads.len() as PointOffset + 2).collect();

    // Slots are pre-filled with the expected absent value, so this does not rely on
    // the batched read invoking the callback for offsets that have no pointer at all
    // (it may skip them, exactly like `read_values`).
    let mut batch: Vec<Option<Vec<u8>>> = vec![None; offsets.len()];
    storage
        .read_values_bytes::<Random, _, BlobstoreError>(
            offsets.iter().copied().enumerate(),
            |idx, _, bytes| {
                batch[idx] = bytes.map(<[u8]>::to_vec);
                Ok(())
            },
            Some(READ),
        )
        .unwrap();

    for (idx, &point_offset) in offsets.iter().enumerate() {
        // Agrees with the single-value byte read, and with the values as they were stored.
        let single = storage
            .get_value_bytes::<Random>(point_offset, READ)
            .unwrap();
        assert_eq!(batch[idx], single, "mismatch at offset {point_offset}");
        assert_eq!(
            batch[idx],
            payloads.get(point_offset as usize).map(Blob::to_bytes),
            "mismatch at offset {point_offset}",
        );
    }
}

#[rstest]
fn test_iter_decoded(
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let (_dir, mut storage) = empty_storage_compression(mode, compression);

    let _scope = ambient::test_guard();

    // More than one batch, with holes
    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();
    let count = 2 * ITER_BATCH_SIZE + 10;
    for point_offset in (0..count).filter(|point_offset| point_offset % 7 != 0) {
        storage
            .put_value(point_offset, &random_payload(rng, 1), WRITE)
            .unwrap();
    }

    let mut expected = Vec::new();
    storage
        .iter::<_, BlobstoreError>(
            |point_offset, value| {
                expected.push((point_offset, value.to_bytes()));
                Ok(true)
            },
            READ,
        )
        .unwrap();

    for limit in [1, ITER_BATCH_SIZE as usize + 1, usize::MAX] {
        let mut decoded = Vec::new();
        storage
            .iter_decoded::<_, BlobstoreError>(
                |bytes| Ok(bytes.to_vec()),
                |point_offset, bytes| {
                    decoded.push((point_offset, bytes));
                    Ok(decoded.len() < limit)
                },
                READ,
            )
            .unwrap();
        assert_eq!(decoded, expected[..limit.min(expected.len())]);
    }
}

#[rstest]
fn test_read_value_lens(
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let (dir, mut storage) = empty_storage_compression(mode, compression);

    let _scope = ambient::test_guard();

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();
    let payloads = (0..10).map(|_| random_payload(rng, 2)).collect::<Vec<_>>();
    for (point_offset, payload) in payloads.iter().enumerate() {
        storage
            .put_value(
                point_offset as PointOffset,
                payload,
                HwMetric::PayloadIoWrite,
            )
            .unwrap();
    }
    storage.flusher()().unwrap();

    let reader =
        BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, dir.path().to_path_buf(), Populate::No)
            .unwrap();
    let offsets: Vec<PointOffset> = (0..payloads.len() as PointOffset + 2).collect();
    let mut lens: Vec<Option<usize>> = vec![None; offsets.len()];
    reader
        .view()
        .read_value_lens::<Random, _, BlobstoreError>(
            offsets.iter().copied().enumerate(),
            |idx, _, len| {
                lens[idx] = len;
                Ok(true)
            },
            None,
        )
        .unwrap();

    for (idx, &point_offset) in offsets.iter().enumerate() {
        let expected = payloads
            .get(point_offset as usize)
            .map(|payload| payload.to_bytes().len());
        assert_eq!(lens[idx], expected, "mismatch at offset {point_offset}");
    }
}

#[rstest]
fn test_storage_files(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let (dir, mut storage) = empty_storage_mode(mode);

    let mut payload = Payload::default();
    payload.0.insert(
        "key".to_string(),
        serde_json::Value::String("value".to_string()),
    );

    let _scope = ambient::test_guard();
    storage.put_value(0, &payload, WRITE).unwrap();

    let files = storage.files();
    let actual_files: Vec<_> = fs::read_dir(dir.path()).unwrap().try_collect().unwrap();
    assert_eq!(
        files.len(),
        actual_files.len(),
        "The directory has {} files, but we are reporting {}\nreported: {files:?}\n actual: {actual_files:?}",
        actual_files.len(),
        files.len()
    );

    let expected_files: &[&str] = match mode {
        Mode::Mutable => &[
            "tracker.dat",
            "page_0.dat",
            "config.json",
            "bitmask.dat",
            "gaps.dat",
        ],
        Mode::AppendOnly => &["log_tracker.dat", "log_page_0.dat", "config.json"],
    };
    assert_eq!(
        files.len(),
        expected_files.len(),
        "Expected {} files, got {files:?}",
        expected_files.len(),
    );
    for (file, expected_name) in files.iter().zip(expected_files) {
        assert_eq!(file.file_name().unwrap(), *expected_name);
    }
}

/// Many small payloads over several 4 MiB pages (~8 MB), and a few large ones.
#[rstest]
#[case(10_000, 2, 4 * 1024 * 1024)]
#[case(20, 2000, DEFAULT_PAGE_SIZE_BYTES)]
fn test_put_payload(
    #[case] num_payloads: u32,
    #[case] payload_size_factor: usize,
    #[case] page_size_bytes: usize,
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let config = CreateOptions {
        page_size_bytes,
        ..CreateOptions::DEFAULT
    }
    .into_config(mode == Mode::AppendOnly);
    let mut storage: Blobstore<Payload> =
        Blobstore::new(MmapFs, dir.path().to_path_buf(), config).unwrap();

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();

    let mut payloads = (0..num_payloads)
        .map(|point_offset| (point_offset, random_payload(rng, payload_size_factor)))
        .collect::<Vec<_>>();

    let _scope = ambient::test_guard();
    for (point_offset, payload) in &payloads {
        storage.put_value(*point_offset, payload, WRITE).unwrap();

        let stored_payload = storage.get_value::<Random>(*point_offset, READ).unwrap();
        assert!(stored_payload.is_some());
        assert_eq!(&stored_payload.unwrap(), payload);
    }

    // read randomly
    payloads.shuffle(rng);
    for (point_offset, payload) in &payloads {
        let stored_payload = storage.get_value::<Random>(*point_offset, READ).unwrap();
        assert!(stored_payload.is_some());
        assert_eq!(stored_payload.unwrap(), payload.clone());
    }
}

#[test]
fn test_delete_single_payload() {
    let (_dir, mut storage) = empty_storage();

    let mut payload = Payload::default();
    payload.0.insert(
        "key".to_string(),
        serde_json::Value::String("value".to_string()),
    );

    let _scope = ambient::test_guard();
    storage.put_value(0, &payload, WRITE).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    let page_mapping = storage.get_pointer(0).unwrap();
    assert_eq!(page_mapping.page_id, 0); // first page
    assert_eq!(page_mapping.block_offset, 0); // first cell

    let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
    assert_eq!(stored_payload, Some(payload));
    assert_eq!(
        storage.get_storage_size_bytes().unwrap(),
        DEFAULT_BLOCK_SIZE_BYTES
    );

    // delete payload
    assert!(storage.delete_value(0).unwrap());
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    // get payload again
    let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
    assert!(stored_payload.is_none());
    storage.flusher()().unwrap();
    assert_eq!(storage.get_storage_size_bytes().unwrap(), 0);
}

#[test]
fn test_update_single_payload() {
    let (_dir, mut storage) = empty_storage();

    let _scope = ambient::test_guard();
    let put_payload =
        |storage: &mut Blobstore<Payload>, payload_value: &str, expected_block_offset: u32| {
            let mut payload = Payload::default();
            payload.0.insert(
                "key".to_string(),
                serde_json::Value::String(payload_value.to_string()),
            );

            storage.put_value(0, &payload, WRITE).unwrap();
            assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);
            assert_eq!(
                storage.as_gridstore().tracker.read().mapping_len().unwrap(),
                1
            );

            let page_mapping = storage.get_pointer(0).unwrap();
            assert_eq!(page_mapping.page_id, 0); // first page
            assert_eq!(page_mapping.block_offset, expected_block_offset);

            let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
            assert!(stored_payload.is_some());
            assert_eq!(stored_payload.unwrap(), payload);
        };

    put_payload(&mut storage, "value", 0);

    put_payload(&mut storage, "updated", 1);

    put_payload(&mut storage, "updated again", 2);

    storage.flusher()().unwrap();

    // First block offset should be available again, so we can reuse it
    put_payload(&mut storage, "updated after flush", 0);
}

#[test]
fn test_write_across_pages() {
    let page_size = DEFAULT_BLOCK_SIZE_BYTES * DEFAULT_REGION_SIZE_BLOCKS;
    let (_dir, mut storage) = empty_storage_sized(page_size, Compression::None);
    let config = GridstoreConfig {
        page_size_bytes: page_size,
        block_size_bytes: DEFAULT_BLOCK_SIZE_BYTES,
        region_size_blocks: DEFAULT_REGION_SIZE_BLOCKS,
        compression: Compression::None,
    };

    storage.as_gridstore_mut().create_new_page(&MmapFs).unwrap();

    let value_len = 1000;

    // Value should span 8 blocks
    let value = (0..)
        .map(|i| (i % 24) as u8)
        .take(value_len)
        .collect::<Vec<_>>();

    // Let's write it near the end
    let block_offset = (DEFAULT_REGION_SIZE_BLOCKS - 10) as u32;
    let pointer = ValuePointer::new(0, block_offset, value_len as u32);

    storage
        .as_gridstore()
        .pages
        .write()
        .write_to_pages(pointer, &value, &config)
        .unwrap();

    let read_value = storage
        .as_gridstore()
        .with_view(|view| {
            view.read_from_pages::<Random>(pointer)
                .map(|val| val.into_owned())
        })
        .unwrap();

    assert_eq!(value, read_value);
}

enum Operation {
    // Insert point with payload
    Put(PointOffset, Payload),
    // Delete point by offset
    Delete(PointOffset),
    // Get point by offset
    Get(PointOffset),
    // Batched get of several offsets via `read_values`
    GetBatch(Vec<PointOffset>),
    // Flush after delay
    FlushDelay(Duration),
    // Clear storage
    Clear,
    // Iter up to limit
    Iter(PointOffset),
    // Warm the mmap cache (pages, tracker, bitmask)
    Populate,
    // Drop the disk cache
    ClearCache,
}

impl Operation {
    fn random(rng: &mut impl Rng, max_point_offset: u32) -> Self {
        let workload = rand::distr::weighted::WeightedIndex::new([
            max_point_offset,         // put
            max_point_offset / 100,   // delete
            max_point_offset,         // get
            max_point_offset / 500,   // flush
            max_point_offset / 5_000, // clear
            max_point_offset / 5_000, // iter
            max_point_offset / 10,    // get_batch
            max_point_offset / 1_000, // populate
            max_point_offset / 1_000, // clear_cache
        ])
        .unwrap();

        let operation = workload.sample(rng);
        match operation {
            0 => {
                let size_factor = rng.random_range(1..10);
                let payload = random_payload(rng, size_factor);
                let point_offset = rng.random_range(0..=max_point_offset);
                Operation::Put(point_offset, payload)
            }
            1 => {
                let point_offset = rng.random_range(0..=max_point_offset);
                Operation::Delete(point_offset)
            }
            2 => {
                let point_offset = rng.random_range(0..=max_point_offset);
                Operation::Get(point_offset)
            }
            3 => {
                let delay_ms = rng.random_range(0..=500);
                let delay = Duration::from_millis(delay_ms);
                Operation::FlushDelay(delay)
            }
            4 => Operation::Clear,
            5 => {
                let limit = rng.random_range(0..=10);
                Operation::Iter(limit)
            }
            6 => {
                let batch_size = rng.random_range(1..=16);
                let offsets = (0..batch_size)
                    .map(|_| rng.random_range(0..=max_point_offset))
                    .collect();
                Operation::GetBatch(offsets)
            }
            7 => Operation::Populate,
            8 => Operation::ClearCache,
            op => panic!("{op} out of range"),
        }
    }
}

#[rstest]
fn test_behave_like_hashmap(
    #[values(1_048_576, 2_097_152, DEFAULT_PAGE_SIZE_BYTES)] page_size: usize,
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let operation_count = 10_000;
    let max_point_offset = 10_000u32;

    let _ = env_logger::builder().is_test(true).try_init();

    let (dir, mut storage) = empty_storage_sized(page_size, compression);

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();

    let mut model_hashmap = AHashMap::with_capacity(max_point_offset as usize);

    let operations = (0..operation_count).map(|_| Operation::random(rng, max_point_offset));

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    // ensure no concurrent flushing & flusher instances
    let has_flusher_lock = Arc::new(parking_lot::Mutex::new(false));

    let mut flush_thread_handles = Vec::new();

    // apply operations to storage and model_hashmap
    for (i, operation) in operations.enumerate() {
        match operation {
            Operation::Clear => {
                log::debug!("op:{i} CLEAR");
                storage.clear().unwrap();
                assert_eq!(storage.max_point_offset(), 0, "storage should be empty");
                model_hashmap.clear();
            }
            Operation::Iter(limit) => {
                log::debug!("op:{i} ITER limit:{limit}");
                storage
                    .iter::<_, BlobstoreError>(
                        |point_offset, payload| {
                            if point_offset >= limit {
                                return Ok(false); // shortcut iteration
                            }
                            assert_eq!(
                                model_hashmap.get(&point_offset), Some(&payload),
                                "storage and model are different when using `iter` for offset:{point_offset}"
                            );
                            Ok(true) // no shortcutting
                        },
                        hw_metric,
                    )
                    .unwrap();
            }
            Operation::Put(point_offset, payload) => {
                log::debug!("op:{i} PUT offset:{point_offset}");
                let old1 = storage
                    .put_value(point_offset, &payload, hw_metric)
                    .unwrap();
                let old2 = model_hashmap.insert(point_offset, payload);
                assert_eq!(
                    old1,
                    old2.is_some(),
                    "put failed for point_offset: {point_offset} with {old1:?} vs {old2:?}",
                );
            }
            Operation::Delete(point_offset) => {
                log::debug!("op:{i} DELETE offset:{point_offset}");
                let old1 = storage.delete_value(point_offset).unwrap();
                let old2 = model_hashmap.remove(&point_offset);
                assert_eq!(
                    old1,
                    old2.is_some(),
                    "same deletion failed for point_offset: {point_offset} with {old1:?} vs {old2:?}",
                );
            }
            Operation::Get(point_offset) => {
                log::debug!("op:{i} GET offset:{point_offset}");
                let v1_seq = storage.get_value::<Sequential>(point_offset, READ).unwrap();
                let v1_rand = storage.get_value::<Random>(point_offset, READ).unwrap();
                let v2 = model_hashmap.get(&point_offset).cloned();
                assert_eq!(
                    v1_seq, v2,
                    "get sequential failed for point_offset: {point_offset} with {v1_seq:?} vs {v2:?}",
                );
                assert_eq!(
                    v1_rand, v2,
                    "get_rand sequential failed for point_offset: {point_offset} with {v1_rand:?} vs {v2:?}",
                );
            }
            Operation::GetBatch(point_offsets) => {
                log::debug!("op:{i} GET_BATCH size:{}", point_offsets.len());
                let mut batch_results: Vec<Option<Payload>> = vec![None; point_offsets.len()];
                storage
                    .read_values::<Random, _, BlobstoreError>(
                        point_offsets.iter().copied().enumerate(),
                        |idx, _, value| {
                            batch_results[idx] = value;
                            Ok(())
                        },
                        Some(READ),
                    )
                    .unwrap();
                for (idx, &point_offset) in point_offsets.iter().enumerate() {
                    let v_batch = &batch_results[idx];
                    let v_model = model_hashmap.get(&point_offset).cloned();
                    assert_eq!(
                        v_batch, &v_model,
                        "get_batch failed for point_offset: {point_offset} with {v_batch:?} vs {v_model:?}",
                    );
                }
            }
            Operation::Populate => {
                log::debug!("op:{i} POPULATE");
                storage.populate().unwrap();
            }
            Operation::ClearCache => {
                log::debug!("op:{i} CLEAR_CACHE");
                storage.clear_cache().unwrap();
            }
            Operation::FlushDelay(delay) => {
                let mut flush_lock_guard = has_flusher_lock.lock();
                if *flush_lock_guard {
                    log::debug!("op:{i} Skip flushing because a Flusher has already been created");
                } else {
                    log::debug!("op:{i} Scheduling flush in {delay:?}");
                    let flusher = storage.flusher();
                    *flush_lock_guard = true;
                    drop(flush_lock_guard);
                    let flush_lock = has_flusher_lock.clone();
                    let handle = std::thread::Builder::new()
                        .name("background_flush".to_string())
                        .spawn(move || {
                            thread::sleep(delay); // keep flusher alive while other operation are applied
                            let mut flush_lock_guard = flush_lock.lock();
                            assert!(*flush_lock_guard, "there must be a flusher marked as alive");
                            log::debug!("op:{i} STARTING FLUSH after waiting {delay:?}");
                            match flusher() {
                                Ok(_) => log::debug!("op:{i} FLUSH DONE"),
                                Err(err) => log::error!("op:{i} FLUSH failed {err:?}"),
                            }
                            *flush_lock_guard = false; // no flusher alive
                            drop(flush_lock_guard);
                        })
                        .unwrap();
                    flush_thread_handles.push(handle);
                }
            }
        }
    }

    log::debug!("All operations successfully applied - now checking consistency...");

    // wait for all background flushes to complete
    for handle in flush_thread_handles {
        handle.join().expect("flush thread should not panic");
    }

    // asset same length
    assert_eq!(
        storage.as_gridstore().tracker.read().mapping_len().unwrap(),
        model_hashmap.len(),
        "different number of points"
    );

    // validate storage and model_hashmap are the same
    for point_offset in 0..=max_point_offset {
        let stored_payload = storage.get_value::<Random>(point_offset, READ).unwrap();
        let model_payload = model_hashmap.get(&point_offset);
        assert_eq!(
            stored_payload.as_ref(),
            model_payload,
            "storage and model differ for offset:{point_offset} {stored_payload:?} vs {model_payload:?}"
        );
    }

    // flush data
    storage.flusher()().unwrap();

    let before_size = storage.get_storage_size_bytes().unwrap();
    // drop storage
    drop(storage);

    // reopen storage
    let storage =
        Blobstore::<Payload>::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    // assert same size
    assert_eq!(storage.get_storage_size_bytes().unwrap(), before_size);
    // assert same length
    assert_eq!(
        storage.as_gridstore().tracker.read().mapping_len().unwrap(),
        model_hashmap.len()
    );

    // validate storage and model_hashmap are the same
    for point_offset in 0..=max_point_offset {
        let stored_payload = storage.get_value::<Random>(point_offset, READ).unwrap();
        let model_payload = model_hashmap.get(&point_offset);
        assert_eq!(
            stored_payload.as_ref(),
            model_payload,
            "failed for point_offset: {point_offset}",
        );
    }

    // wipe storage
    storage.wipe().unwrap();

    // assert base folder is gone
    assert!(
        !dir.path().exists(),
        "base folder should be deleted by wipe"
    );
}

#[test]
fn test_handle_huge_payload() {
    let (_dir, mut storage) = empty_storage();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    let mut payload = Payload::default();

    let huge_payload_size = 1024 * 1024 * 50; // 50MB

    let distr = Uniform::new('a', 'z').unwrap();
    let rng = rand::make_rng::<rand::rngs::SmallRng>();

    let huge_value =
        serde_json::Value::String(distr.sample_iter(rng).take(huge_payload_size).collect());
    payload.0.insert("huge".to_string(), huge_value);

    let _scope = ambient::test_guard();
    storage.put_value(0, &payload, WRITE).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 2);

    let page_mapping = storage.get_pointer(0).unwrap();
    assert_eq!(page_mapping.page_id, 0); // first page
    assert_eq!(page_mapping.block_offset, 0); // first cell

    let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
    assert!(stored_payload.is_some());
    assert_eq!(stored_payload.unwrap(), payload);

    {
        // the fitting page should be 64MB, so we should still have about 14MB of free space
        let free_blocks = storage
            .as_gridstore()
            .bitmask
            .read()
            .free_blocks_for_page(1)
            .unwrap();
        let min_expected = 1024 * 1024 * 13 / DEFAULT_BLOCK_SIZE_BYTES;
        let max_expected = 1024 * 1024 * 15 / DEFAULT_BLOCK_SIZE_BYTES;
        assert!((min_expected..max_expected).contains(&free_blocks));
    }

    {
        // delete payload
        assert!(storage.delete_value(0).unwrap());
        assert_eq!(storage.as_gridstore().pages.read().num_pages(), 2);

        assert!(storage.get_value::<Random>(0, READ).unwrap().is_none());
    }
}

#[rstest]
fn test_storage_persistence_basic(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let mut payload = Payload::default();
    payload.0.insert(
        "key".to_string(),
        serde_json::Value::String("value".to_string()),
    );

    let _scope = ambient::test_guard();
    {
        let config = default_config(mode);
        let mut storage = Blobstore::<_>::new(MmapFs, path.clone(), config).unwrap();
        storage.put_value(0, &payload, WRITE).unwrap();

        let page_mapping = storage.get_pointer(0).unwrap();
        assert_eq!(page_mapping.page_id, 0); // first page
        assert_eq!(page_mapping.block_offset, 0); // first cell

        let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
        assert!(stored_payload.is_some());
        assert_eq!(stored_payload.unwrap(), payload);

        // flush storage before dropping
        storage.flusher()().unwrap();
    }

    // reopen storage, the mode is selected automatically
    let storage = Blobstore::<Payload>::open(MmapFs, path, Populate::No).unwrap();
    assert_eq!(storage.max_point_offset(), 1);

    let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
    assert!(stored_payload.is_some());
    assert_eq!(stored_payload.unwrap(), payload);
}

/// Configs written before the `mode` field existed must open in mutable mode.
#[test]
fn test_open_config_without_mode_as_mutable() {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let _scope = ambient::test_guard();
    {
        let mut storage =
            Blobstore::<_>::new(MmapFs, path.clone(), default_config(Mode::Mutable)).unwrap();
        storage.put_value(0, &minimal_payload(), WRITE).unwrap();
        storage.flusher()().unwrap();
    }

    // Strip the mode field from the config, like configs of older versions
    let config_path = path.join("config.json");
    let config_json = fs::read_to_string(&config_path).unwrap();
    let mut config: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&config_json).unwrap();
    assert_eq!(
        config.remove("mode"),
        Some(serde_json::Value::String("mutable".into())),
    );
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    // Both the storage and the reader open it in mutable mode
    let storage = Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).unwrap();
    storage.as_gridstore();
    assert_eq!(
        storage.get_value::<Random>(0, READ).unwrap(),
        Some(minimal_payload()),
    );

    let reader = BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path, Populate::No).unwrap();
    assert_eq!(
        reader.get_value::<Random>(0, READ).unwrap(),
        Some(minimal_payload()),
    );
}

/// A corrupt config with zero sized blocks must be rejected when opening, it would otherwise
/// break pointer arithmetic.
#[rstest]
fn test_open_rejects_corrupt_config(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        let config = default_config(mode);
        let storage = Blobstore::<Payload>::new(MmapFs, path.clone(), config).unwrap();
        storage.flusher()().unwrap();
    }

    // Corrupt the config by zeroing the page size, which both modes reject
    let config_path = path.join("config.json");
    let config_json = fs::read_to_string(&config_path).unwrap();
    let mut config: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&config_json).unwrap();
    config.insert("page_size_bytes".to_string(), 0.into());
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    assert!(Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).is_err());
    assert!(BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path, Populate::No).is_err());
}

#[test]
#[ignore = "this test is too slow for ci, and has similar coverage to the hashmap tests"]
fn test_with_real_hm_data() {
    const EXPECTED_LEN: usize = 105_542;

    fn write_data(storage: &mut Blobstore<Payload>, init_offset: u32) -> u32 {
        let csv_path = dataset::Dataset::HMArticles
            .download()
            .expect("download should succeed");

        let csv_file = BufReader::new(File::open(csv_path).expect("file should open"));

        let mut rdr = csv::Reader::from_reader(csv_file);
        let mut point_offset = init_offset;
        for result in rdr.records() {
            let record = result.unwrap();
            let mut payload = Payload::default();
            for (i, &field) in HM_FIELDS.iter().enumerate() {
                payload.0.insert(
                    field.to_string(),
                    serde_json::Value::String(record.get(i).unwrap().to_string()),
                );
            }
            storage.put_value(point_offset, &payload, WRITE).unwrap();
            point_offset += 1;
        }
        storage.flusher()().unwrap();
        point_offset
    }

    fn storage_double_pass_is_consistent(storage: &Blobstore<Payload>, right_shift_offset: u32) {
        let csv_path = dataset::Dataset::HMArticles
            .download()
            .expect("download should succeed");

        let csv_file = BufReader::new(File::open(csv_path).expect("file should open"));

        let mut rdr = csv::Reader::from_reader(csv_file);
        for (row_index, result) in rdr.records().enumerate() {
            let record = result.unwrap();
            let storage_index = row_index as u32 + right_shift_offset;
            let first = storage
                .get_value::<Random>(storage_index, READ)
                .unwrap()
                .unwrap();
            let second = storage
                .get_value::<Random>(storage_index + EXPECTED_LEN as u32, READ)
                .unwrap()
                .unwrap();
            assert_eq!(first, second);
            for (i, field) in HM_FIELDS.iter().enumerate() {
                assert_eq!(
                    first.0.get(*field).unwrap().as_str().unwrap(),
                    record.get(i).unwrap(),
                    "failed for id {row_index} with shift {right_shift_offset} for field: {field}",
                );
            }
        }
    }

    let (dir, mut storage) = empty_storage();
    let point_offset = write_data(&mut storage, 0);
    assert_eq!(point_offset, EXPECTED_LEN as u32);
    assert_eq!(
        storage.as_gridstore().tracker.read().mapping_len().unwrap(),
        EXPECTED_LEN
    );
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 2);

    let point_offset = write_data(&mut storage, point_offset);
    assert_eq!(point_offset, EXPECTED_LEN as u32 * 2);
    assert_eq!(
        storage.as_gridstore().tracker.read().mapping_len().unwrap(),
        EXPECTED_LEN * 2
    );
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 4);

    storage_double_pass_is_consistent(&storage, 0);

    storage.flusher()().unwrap();
    drop(storage);

    let mut storage = Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert_eq!(point_offset, EXPECTED_LEN as u32 * 2);
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 4);
    assert_eq!(
        storage.as_gridstore().tracker.read().mapping_len().unwrap(),
        EXPECTED_LEN * 2
    );

    storage_double_pass_is_consistent(&storage, 0);

    let hw_metric = WRITE;

    let offset: u32 = 1;
    for i in (0..EXPECTED_LEN).rev() {
        let payload = storage
            .get_value::<Random>(i as u32, READ)
            .unwrap()
            .unwrap();
        storage
            .put_value(i as u32 + offset, &payload, hw_metric)
            .unwrap();
        storage
            .put_value(i as u32 + offset + EXPECTED_LEN as u32, &payload, hw_metric)
            .unwrap();
    }
    storage_double_pass_is_consistent(&storage, offset);

    assert!(dir.path().exists());
    storage.wipe().unwrap();
    assert!(!dir.path().exists());
}

#[test]
fn test_payload_compression() {
    let payload = random_payload(&mut rand::make_rng::<rand::rngs::SmallRng>(), 2);
    let payload_bytes = payload.to_bytes();
    let compressed = compress_lz4(&payload_bytes);
    let decompressed = decompress_lz4(&compressed).unwrap();
    let decompressed_payload = <Payload as Blob>::from_bytes(&decompressed).unwrap();
    assert_eq!(payload, decompressed_payload);
}

#[rstest]
#[case(128)]
#[case(256)]
#[case(512)]
fn test_different_block_sizes(
    #[case] block_size_bytes: usize,
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    // Small pages keep the number of values needed to fill three pages low
    const PAGE_SIZE_BYTES: usize = 1024 * 1024;
    let blocks_per_page = PAGE_SIZE_BYTES / block_size_bytes;
    let config = match mode {
        Mode::Mutable => StorageConfig::Mutable(GridstoreConfig {
            page_size_bytes: PAGE_SIZE_BYTES,
            block_size_bytes,
            region_size_blocks: PAGE_SIZE_BYTES / 512,
            compression: Compression::LZ4,
        }),
        // Blocks are a mutable mode concept, the append-only mode packs values back to back
        Mode::AppendOnly => StorageConfig::AppendOnly(LogstoreConfig {
            page_capacity_bytes: PAGE_SIZE_BYTES,
            ..LogstoreConfig::DEFAULT
        }),
    };
    let mut storage = Blobstore::<_>::new(MmapFs, dir.path().to_path_buf(), config).unwrap();

    let _scope = ambient::test_guard();
    let payload = minimal_payload();
    let last_point_id = 3 * blocks_per_page as u32;
    for point_offset in 0..=last_point_id {
        storage.put_value(point_offset, &payload, WRITE).unwrap();
    }

    storage.flusher()().unwrap();
    println!("{last_point_id}");

    let last_pointer = storage.get_pointer(last_point_id).unwrap();
    match mode {
        // Each value occupies one block, spilling over into a new page every blocks_per_page
        Mode::Mutable => {
            assert_eq!(storage.as_gridstore().pages.read().num_pages(), 4);
            assert_eq!(last_pointer.block_offset, 0);
            assert_eq!(last_pointer.page_id, 3);
        }
        // Values are packed back to back in bytes, blocks don't apply; pages roll over at
        // the configured page size
        Mode::AppendOnly => {
            let value_len = u64::from(last_pointer.length);
            let values_per_page = PAGE_SIZE_BYTES as u64 / value_len;
            assert_eq!(
                u64::from(last_pointer.page_id),
                u64::from(last_point_id) / values_per_page,
            );
            assert_eq!(
                u64::from(last_pointer.block_offset),
                u64::from(last_point_id) % values_per_page * value_len,
            );
        }
    }

    let stored_payload = storage.get_value::<Random>(last_point_id, READ).unwrap();
    assert_eq!(stored_payload, Some(payload));
}

/// Test that data is only actually flushed when we invoke the flush closure
///
/// Specifically:
/// - version of data we write to disk is that of when the flusher was created
/// - data is only written to disk when closure is invoked
#[test]
fn test_deferred_flush() {
    let (dir, mut storage) = empty_storage();
    let path = dir.path().to_path_buf();

    let _scope = ambient::test_guard();
    let get_payload = |storage: &Blobstore<Payload>| {
        storage
            .get_value::<Random>(0, READ)
            .expect("no io error")
            .expect("offset exists")
            .0
            .get("key")
            .expect("key exists")
            .as_str()
            .expect("value is a string")
            .to_owned()
    };
    let put_payload =
        |storage: &mut Blobstore<Payload>, payload_value: &str, expected_block_offset: u32| {
            let mut payload = Payload::default();
            payload.0.insert(
                "key".to_string(),
                serde_json::Value::String(payload_value.to_string()),
            );

            storage.put_value(0, &payload, WRITE).unwrap();
            assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);
            assert_eq!(
                storage.as_gridstore().tracker.read().mapping_len().unwrap(),
                1
            );

            let page_mapping = storage.get_pointer(0).unwrap();
            assert_eq!(page_mapping.page_id, 0); // first page
            assert_eq!(page_mapping.block_offset, expected_block_offset);

            let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
            assert!(stored_payload.is_some());
            assert_eq!(stored_payload.unwrap(), payload);
        };

    put_payload(&mut storage, "value 1", 0);
    assert_eq!(get_payload(&storage), "value 1");

    put_payload(&mut storage, "value 2", 1);
    assert_eq!(get_payload(&storage), "value 2");

    let flusher = storage.flusher();

    put_payload(&mut storage, "value 3", 2);
    assert_eq!(get_payload(&storage), "value 3");

    // We drop the flusher so nothing happens
    drop(flusher);
    assert_eq!(get_payload(&storage), "value 3");

    let flusher = storage.flusher();

    put_payload(&mut storage, "value 4", 3);
    assert_eq!(get_payload(&storage), "value 4");

    // We flush and still expect to read latest data
    flusher().unwrap();
    assert_eq!(get_payload(&storage), "value 4");

    // We flushed and freed blocks 0 and 1, we expect to reuse block 0
    put_payload(&mut storage, "value 5", 0);
    assert_eq!(get_payload(&mut storage), "value 5");

    // Reopen gridstore
    drop(storage);
    let mut storage = Blobstore::<Payload>::open(MmapFs, path, Populate::No).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    // On reopen, we expect to read the data at the time the flusher was created
    assert_eq!(get_payload(&storage), "value 3");

    // Bitslice is not buffered and can be flushed by the kernel, expect to reuse block 1
    // It means that we might lose unoccupied storage, but it can only happen on crash and the
    // optimizer will eventually take care of this when building a fresh segment
    put_payload(&mut storage, "value 6", 1);
    assert_eq!(get_payload(&storage), "value 6");

    put_payload(&mut storage, "value 7", 4);
    assert_eq!(get_payload(&storage), "value 7");

    put_payload(&mut storage, "value 8", 5);
    assert_eq!(get_payload(&storage), "value 8");
}

/// Similar to [`test_deferred_flush`] but more complex, including multiple flushers and deletes
#[test]
fn test_deferred_flush_with_delete() {
    let (dir, mut storage) = empty_storage();
    let path = dir.path().to_path_buf();

    let _scope = ambient::test_guard();
    let get_payload = |storage: &Blobstore<Payload>| {
        Some(
            storage
                .get_value::<Random>(0, READ)
                .unwrap()?
                .0
                .get("key")
                .expect("key exists")
                .as_str()
                .expect("value is a string")
                .to_owned(),
        )
    };
    let put_payload =
        |storage: &mut Blobstore<Payload>, payload_value: &str, expected_block_offset: u32| {
            let mut payload = Payload::default();
            payload.0.insert(
                "key".to_string(),
                serde_json::Value::String(payload_value.to_string()),
            );

            storage.put_value(0, &payload, WRITE).unwrap();
            assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);
            assert_eq!(
                storage.as_gridstore().tracker.read().mapping_len().unwrap(),
                1
            );

            let page_mapping = storage.get_pointer(0).unwrap();
            assert_eq!(page_mapping.page_id, 0); // first page
            assert_eq!(page_mapping.block_offset, expected_block_offset);

            let stored_payload = storage.get_value::<Random>(0, READ).unwrap();
            assert!(stored_payload.is_some());
            assert_eq!(stored_payload.unwrap(), payload);
        };

    put_payload(&mut storage, "value 1", 0);
    assert_eq!(get_payload(&storage).unwrap(), "value 1");

    put_payload(&mut storage, "value 2", 1);
    assert_eq!(get_payload(&storage).unwrap(), "value 2");

    let flusher = storage.flusher();

    put_payload(&mut storage, "value 3", 2);
    assert_eq!(get_payload(&storage).unwrap(), "value 3");

    storage.delete_value(0).unwrap();
    assert!(get_payload(&storage).is_none());

    // Flush, storage is still open so we expect the point not to exist
    flusher().unwrap();
    assert!(get_payload(&storage).is_none());

    // Reopen gridstore
    drop(storage);
    let mut storage = Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    let flusher = storage.flusher();

    // On reopen, later updates and the delete were not flushed, expect to read value 2
    assert_eq!(get_payload(&storage).unwrap(), "value 2");

    flusher().unwrap();

    storage.delete_value(0).unwrap();
    assert!(get_payload(&storage).is_none());

    storage.flusher()().unwrap();
    storage.flusher()().unwrap();
    assert!(get_payload(&storage).is_none());

    // Reopen gridstore
    drop(storage);
    let mut storage = Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    // On reopen, delete was flushed this time, expect point to be missing
    assert!(get_payload(&storage).is_none());

    put_payload(&mut storage, "value 4", 0);
    assert_eq!(get_payload(&storage).unwrap(), "value 4");

    assert_eq!(
        storage.as_gridstore().tracker.read().pending_updates.len(),
        1,
        "expect 1 pending update",
    );

    storage.flusher()().unwrap();

    assert_eq!(
        storage.as_gridstore().tracker.read().pending_updates.len(),
        0,
        "expect 0 pending updates",
    );

    // Reopen gridstore
    drop(storage);
    let mut storage = Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    // On reopen, value 4 was flushed, expect to read it
    assert_eq!(get_payload(&storage).unwrap(), "value 4");

    put_payload(&mut storage, "value 5", 1);
    assert_eq!(get_payload(&storage).unwrap(), "value 5");

    // Read the payload from disk. Read-only, a writable open would replay and remove the journal
    // of the storage we keep open
    let get_disk_payload = || {
        let reader =
            BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path.clone(), Populate::No)
                .unwrap();
        let payload = reader.get_value::<Random>(0, READ).unwrap()?;
        Some(
            payload.0["key"]
                .as_str()
                .expect("value is a string")
                .to_owned(),
        )
    };

    // Flushes are serialized, each flusher runs before the next one is captured. Updates in
    // between capturing and running a flusher are not flushed by it
    let flusher_1_value_5 = storage.flusher();

    storage.delete_value(0).unwrap();
    assert!(get_payload(&storage).is_none());

    // Not flushed, still expect to read value 4
    assert_eq!(get_disk_payload().unwrap(), "value 4");

    // First flusher flushed, expect to read value 5 if we load from disk
    flusher_1_value_5().unwrap();
    assert_eq!(get_disk_payload().unwrap(), "value 5");

    let flusher_2_delete = storage.flusher();

    // Reuses the blocks of value 4, freed by the first flusher
    put_payload(&mut storage, "value 6", 0);
    assert_eq!(get_payload(&storage).unwrap(), "value 6");

    // Second flusher flushed, expect point to be missing if we load from disk
    flusher_2_delete().unwrap();
    assert!(get_disk_payload().is_none());

    let flusher_3_value_6 = storage.flusher();

    // Reuses the blocks of value 5, freed by the second flusher
    put_payload(&mut storage, "value 7", 1);
    assert_eq!(get_payload(&storage).unwrap(), "value 7");

    // Third flusher flushed, expect to read value 6 if we load from disk
    flusher_3_value_6().unwrap();
    assert_eq!(get_disk_payload().unwrap(), "value 6");

    // Main storage still isn't flushed, but has value 7
    assert_eq!(get_payload(&storage).unwrap(), "value 7");
    assert_eq!(
        storage.as_gridstore().tracker.read().pending_updates.len(),
        1,
        "expect 1 pending update",
    );
}

/// Test that `BlobstoreReader::live_reload` picks up new data written by a `Blobstore`.
///
/// Scenario:
/// 1. Create a writable Blobstore, write some data, flush.
/// 2. Open a BlobstoreReader on the same path.
/// 3. Verify reader sees initial data.
/// 4. Write more data via Blobstore, flush.
/// 5. Call `live_reload` on reader, verify it sees new data.
/// 6. Also test that live_reload is a no-op when nothing changed.
#[rstest]
fn test_live_reload(#[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    let make_payload = |key: &str, value: &str| -> Payload {
        let mut payload = Payload::default();
        payload.0.insert(
            key.to_string(),
            serde_json::Value::String(value.to_string()),
        );
        payload
    };

    // Step 1: Write initial data and flush
    let config = default_config(mode);
    let mut storage = Blobstore::<_>::new(MmapFs, path.clone(), config).unwrap();

    let payload_0 = make_payload("key", "value_0");
    let payload_1 = make_payload("key", "value_1");
    storage.put_value(0, &payload_0, hw_metric).unwrap();
    storage.put_value(1, &payload_1, hw_metric).unwrap();
    storage.flusher()().unwrap();

    // Step 2: Open a reader
    let mut reader =
        BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path.clone(), Populate::No).unwrap();
    assert_eq!(reader.max_point_offset().unwrap(), 2);

    // Step 3: Verify reader sees initial data
    let v0 = reader.get_value::<Random>(0, READ).unwrap();
    assert_eq!(v0.as_ref(), Some(&payload_0));
    let v1 = reader.get_value::<Random>(1, READ).unwrap();
    assert_eq!(v1.as_ref(), Some(&payload_1));

    // Step 4: live_reload when nothing changed must keep serving the same data
    reader.live_reload(&MmapFs).unwrap();
    let v0 = reader.get_value::<Random>(0, READ).unwrap();
    assert_eq!(v0.as_ref(), Some(&payload_0));

    // Step 5: Write more data via writable storage and flush
    let payload_2 = make_payload("key", "value_2");
    let payload_3 = make_payload("key", "value_3");
    storage.put_value(2, &payload_2, hw_metric).unwrap();
    storage.put_value(3, &payload_3, hw_metric).unwrap();
    storage.flusher()().unwrap();

    // Step 6: live_reload should make new data accessible
    reader.live_reload(&MmapFs).unwrap();
    assert_eq!(reader.max_point_offset().unwrap(), 4);
    let v2 = reader.get_value::<Random>(2, READ).unwrap();
    assert_eq!(v2.as_ref(), Some(&payload_2));
    let v3 = reader.get_value::<Random>(3, READ).unwrap();
    assert_eq!(v3.as_ref(), Some(&payload_3));

    // Original data should still be readable
    let v0 = reader.get_value::<Random>(0, READ).unwrap();
    assert_eq!(v0.as_ref(), Some(&payload_0));
    let v1 = reader.get_value::<Random>(1, READ).unwrap();
    assert_eq!(v1.as_ref(), Some(&payload_1));
}

/// Case-3 regression of the live-reload staleness audit: the reader goes
/// through a caching backend ([`DiskCacheFs`]) whose `reopen` assumes
/// append-only files. The tracker file is preallocated and mutated in place
/// (header rewrites, slot updates), so a held handle would serve the stale
/// pre-write state forever: the reader would keep reporting values as
/// missing after a live-reload. [`ReadOnlyTracker::live_reload`] opens a
/// fresh handle instead.
///
/// [`DiskCacheFs`]: common::universal_io::DiskCacheFs
/// [`ReadOnlyTracker::live_reload`]: crate::tracker::ReadOnlyTracker::live_reload
#[test]
fn test_live_reload_disk_cache() {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let remote_root = dir.path().join("remote");
    let local_root = dir.path().join("local");
    let path = remote_root.join("storage");
    fs::create_dir_all(&path).unwrap();
    fs::create_dir_all(&local_root).unwrap();

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    let make_payload = |key: &str, value: &str| -> Payload {
        let mut payload = Payload::default();
        payload.0.insert(
            key.to_string(),
            serde_json::Value::String(value.to_string()),
        );
        payload
    };

    // The writer works on the "remote" directly; the reader mirrors it into
    // `local_root` through the disk cache.
    let mut storage =
        Blobstore::<_>::new(MmapFs, path.clone(), default_config(Mode::Mutable)).unwrap();

    let payload_0 = make_payload("key", "value_0");
    storage.put_value(0, &payload_0, hw_metric).unwrap();
    storage.flusher()().unwrap();

    let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
        config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
        remote: Default::default(),
    })
    .unwrap();
    let mut reader = BlobstoreReader::<Payload, DiskCache<MmapFile>>::open(
        &cache_fs,
        path.clone(),
        Populate::No,
    )
    .unwrap();

    // Read through the cache so the tracker's header/slot blocks are mirrored
    // locally — the staleness this test guards against only occurs once the
    // pre-write state is cached.
    assert_eq!(reader.max_point_offset().unwrap(), 1);
    let v0 = reader.get_value::<Random>(0, READ).unwrap();
    assert_eq!(v0.as_ref(), Some(&payload_0));

    // Write another value; the tracker header (and slot block 0) are
    // rewritten in place, the pages grow.
    let payload_1 = make_payload("key", "value_1");
    storage.put_value(1, &payload_1, hw_metric).unwrap();
    storage.flusher()().unwrap();

    reader.live_reload(&cache_fs).unwrap();

    assert_eq!(reader.max_point_offset().unwrap(), 2);
    let v1 = reader.get_value::<Random>(1, READ).unwrap();
    assert_eq!(v1.as_ref(), Some(&payload_1));
    let v0 = reader.get_value::<Random>(0, READ).unwrap();
    assert_eq!(v0.as_ref(), Some(&payload_0));
}

/// Test that `live_reload` works across page boundaries.
///
/// Writes enough data to fill pages, then writes more data that creates new pages,
/// and verifies that live_reload picks up the new pages too.
#[test]
fn test_live_reload_across_pages() {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let path = dir.path().to_path_buf();

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    // Use small page size to force multiple pages
    let page_size = DEFAULT_BLOCK_SIZE_BYTES * DEFAULT_REGION_SIZE_BLOCKS;
    let config = StorageConfig::Mutable(GridstoreConfig {
        page_size_bytes: page_size,
        block_size_bytes: DEFAULT_BLOCK_SIZE_BYTES,
        region_size_blocks: DEFAULT_REGION_SIZE_BLOCKS,
        compression: Compression::LZ4,
    });
    let mut storage = Blobstore::<_>::new(MmapFs, path.clone(), config).unwrap();

    let payload = minimal_payload();

    // Fill one page
    let blocks_per_page = page_size / DEFAULT_BLOCK_SIZE_BYTES;
    let first_batch = blocks_per_page as u32;
    for i in 0..first_batch {
        storage.put_value(i, &payload, hw_metric).unwrap();
    }
    storage.flusher()().unwrap();

    let initial_pages = storage.as_gridstore().pages.read().num_pages();

    // Open reader
    let mut reader =
        BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path.clone(), Populate::No).unwrap();
    assert_eq!(reader.max_point_offset().unwrap(), first_batch);

    // Verify reader can read all initial data
    for i in 0..first_batch {
        let v = reader.get_value::<Random>(i, READ).unwrap();
        assert_eq!(v.as_ref(), Some(&payload), "missing point {i}");
    }

    // Write more data that should create new pages
    let second_batch = blocks_per_page as u32;
    for i in first_batch..(first_batch + second_batch) {
        storage.put_value(i, &payload, hw_metric).unwrap();
    }
    storage.flusher()().unwrap();

    let new_pages = storage.as_gridstore().pages.read().num_pages();
    assert!(
        new_pages > initial_pages,
        "expected more pages after second batch: {new_pages} vs {initial_pages}"
    );

    // NOTE: no read of the second batch before the reload — over a
    // read-through backend (mmap) the tracker already sees the new slots,
    // whose pointers reference pages the reader has not attached yet.
    // Reading them would panic on the page index rather than return None.

    // Live reload should pick up new pages and data
    reader.live_reload(&MmapFs).unwrap();
    assert_eq!(
        reader.max_point_offset().unwrap(),
        first_batch + second_batch
    );

    // Verify all data is readable
    for i in 0..(first_batch + second_batch) {
        let v = reader.get_value::<Random>(i, READ).unwrap();
        assert_eq!(v.as_ref(), Some(&payload), "missing point {i} after reload");
    }
}

/// Test that data is only actually flushed when the Blobstore instance is still valid
///
/// Specifically:
/// - ensure that 'late' flushers don't write any data if already invalidated by a clear or
///   something else
#[test]
fn test_skip_deferred_flush_after_clear() {
    let (dir, mut storage) = empty_storage();
    let path = dir.path().to_path_buf();

    let _scope = ambient::test_guard();
    let put_payload = |storage: &mut Blobstore<Payload>, point_offset: u32, payload_value: &str| {
        let mut payload = Payload::default();
        payload.0.insert(
            "key".to_string(),
            serde_json::Value::String(payload_value.to_string()),
        );

        storage.put_value(point_offset, &payload, WRITE).unwrap();
        assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

        let stored_payload = storage.get_value::<Random>(point_offset, READ).unwrap();
        assert!(stored_payload.is_some());
        assert_eq!(stored_payload.unwrap(), payload);
    };

    // Write enough new pointers so that they don't fit in the default tracker file size
    // On flush, the tracker file will be resized and reopened, significant for this test
    let file_size = storage
        .as_gridstore()
        .tracker
        .read()
        .mmap_file_size()
        .unwrap();
    const POINTER_SIZE: usize = size_of::<Option<ValuePointer>>();
    let last_point_offset = (file_size / POINTER_SIZE) as u32;
    for i in 0..=last_point_offset {
        put_payload(&mut storage, i, "value x");
    }

    let flusher = storage.flusher();

    // Clone arcs to keep storage alive after clear
    // Necessary for this test to allow the flusher task to still upgrade its weak arcs when we
    // call the flusher. This allows us to trigger broken flush behavior in old versions.
    // The same is possible without cloning these arcs, but it would require specific timing
    // conditions. Cloning arcs here is much more reliable for this test case.
    let storage_arcs = (
        Arc::clone(&storage.as_gridstore().pages),
        Arc::clone(&storage.as_gridstore().tracker),
        Arc::clone(&storage.as_gridstore().bitmask),
    );

    // We clear the storage, pending flusher must not write anything anymore
    storage.clear().unwrap();

    // Flusher is invalidated and does nothing
    // This was broken before <https://github.com/qdrant/qdrant/pull/7702>
    assert!(flusher().is_err_and(|err| matches!(err, BlobstoreError::FlushCancelled)));

    drop(storage_arcs);

    // We expect the storage to be empty
    assert!(storage.get_pointer(0).is_none(), "point must not exist");

    // If we reopen the storage it must still be empty
    drop(storage);
    let storage = Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);
    assert!(storage.get_pointer(0).is_none(), "point must not exist");
    assert_eq!(storage.max_point_offset(), 0, "must have zero points");
}

/// `Pages::read_batch_from_pages` must yield the same bytes as calling
/// `read_from_pages` for each pointer individually. Covers the small/multi-page mix
/// and synthetic zero-length pointers.
#[test]
fn test_read_batch_from_pages_congruent_with_read_from_pages() {
    // Use small pages so larger payloads span multiple pages.
    let page_size = DEFAULT_BLOCK_SIZE_BYTES * DEFAULT_REGION_SIZE_BLOCKS;
    let (_dir, mut storage) = empty_storage_sized(page_size, Compression::None);

    let _scope = ambient::test_guard();

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();

    // Mix of payload sizes so we exercise both single-page and multi-page reads.
    let num_payloads = 50u32;
    for point_offset in 0..num_payloads {
        let size_factor = (point_offset % 8) as usize + 1;
        let payload = random_payload(rng, size_factor);
        storage.put_value(point_offset, &payload, WRITE).unwrap();
    }

    let mut pointers: Vec<ValuePointer> = (0..num_payloads)
        .map(|i| storage.get_pointer(i).unwrap())
        .collect();

    // Synthetic zero-length pointer to exercise that branch.
    pointers.push(ValuePointer::new(0, 0, 0));

    pointers.shuffle(rng);

    let pages = storage.as_gridstore().pages.read();

    let single_results: Vec<Vec<u8>> = pointers
        .iter()
        .map(|ptr| {
            pages
                .read_from_pages::<Random>(*ptr, &storage.as_gridstore().config)
                .unwrap()
                .into_owned()
        })
        .collect();

    let mut batch_results: Vec<Option<Vec<u8>>> = vec![None; pointers.len()];

    pages
        .read_batch_from_pages::<Random, _, BlobstoreError>(
            &storage.as_gridstore().config,
            pointers.into_iter().enumerate(),
            |idx, bytes| {
                batch_results[idx] = Some(bytes.into_owned());
                Ok(true)
            },
        )
        .unwrap();

    for (i, single) in single_results.iter().enumerate() {
        assert_eq!(
            batch_results[i].as_ref(),
            Some(single),
            "batch read mismatch at idx {i}, len {}",
            single.len(),
        );
    }
}

/// `BlobstoreView::for_each_in_batch` must yield the same values as calling
/// `get_value` per offset, including missing/out-of-range offsets that should be
/// silently skipped (matching `get_value`'s `Ok(None)`).
#[rstest]
fn test_for_each_in_batch_congruent_with_get_value(
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
) {
    let (_dir, mut storage) = empty_storage_mode(mode);

    let _scope = ambient::test_guard();

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();

    // A few missing point offsets to create gaps
    let missing = [3u32, 17, 42, 88];

    let num_payloads = 100u32;
    for point_offset in 0..num_payloads {
        // In append-only mode deletes are unsupported, create the gaps by skipping puts instead
        if mode == Mode::AppendOnly && missing.contains(&point_offset) {
            continue;
        }

        let size_factor = (point_offset % 5) as usize + 1;
        let payload = random_payload(rng, size_factor);
        storage.put_value(point_offset, &payload, WRITE).unwrap();
    }

    // Delete a few values to create gaps.
    if mode == Mode::Mutable {
        for &id in &missing {
            storage.delete_value(id).unwrap();
        }
    }

    // Build offsets including deleted points and out-of-range ones.
    let mut offsets: Vec<u32> = (0..num_payloads).collect();
    offsets.push(num_payloads + 5);
    offsets.push(num_payloads + 100);
    offsets.shuffle(rng);

    let single_results: Vec<Option<Payload>> = offsets
        .iter()
        .map(|&o| storage.get_value::<Random>(o, READ).unwrap())
        .collect();

    let mut batch_results: Vec<Option<Payload>> = vec![None; offsets.len()];
    storage
        .read_values::<Random, _, BlobstoreError>(
            offsets.iter().copied().enumerate(),
            |idx, _, value| {
                batch_results[idx] = value;
                Ok(())
            },
            Some(READ),
        )
        .unwrap();

    for (i, (single, batch)) in single_results.iter().zip(&batch_results).enumerate() {
        assert_eq!(single, batch, "mismatch at idx {i} (offset {})", offsets[i]);
    }
}

/// Regression: a value that is persisted on disk and then deleted in memory (a pending
/// pointer-unset that hasn't been flushed) must read back as absent through *both* the single
/// `get_value` path and the batched `read_values` path. The batched tracker lookup used to skip
/// the `pending.current == None` case and fall through to the stale persisted pointer, so
/// `read_values` resurrected the old value while `get_value` correctly reported it gone.
#[test]
fn test_batch_read_honors_pending_unset_of_flushed_value() {
    let (_dir, mut storage) = empty_storage();

    let _scope = ambient::test_guard();
    let hw_write = WRITE;

    let rng = &mut rand::make_rng::<rand::rngs::SmallRng>();

    // Write and FLUSH so the pointer is persisted on disk.
    let payload = random_payload(rng, 3);
    storage.put_value(0, &payload, hw_write).unwrap();
    storage.flusher()().unwrap();

    // Delete WITHOUT flushing: leaves a pending pointer-unset (`current == None`) over a
    // persisted pointer — the exact precondition the batched read must respect.
    storage.delete_value(0).unwrap();

    let single = storage.get_value::<Random>(0, READ).unwrap();
    assert_eq!(single, None, "single get must see the pending delete");

    let mut batch = [Some(Payload::default())];
    storage
        .read_values::<Random, _, BlobstoreError>(
            std::iter::once((0usize, 0u32)),
            |idx, _, value| {
                batch[idx] = value;
                Ok(())
            },
            Some(READ),
        )
        .unwrap();
    assert_eq!(
        batch[0], None,
        "batched read must also see the pending delete, not the stale persisted value",
    );
}

/// Preopen must schedule every file `open` reads through the backend, in both operating modes.
///
/// Merely opening after a preopen proves nothing: `CachedFs` falls back to a regular open for
/// paths that were never scheduled. Instead, delete the backend-read files after the preopen —
/// the open can then only succeed if it is served from the prefetch pool.
#[tokio::test]
#[rstest]
async fn test_preopen_schedules_files_for_open(
    #[values(Mode::Mutable, Mode::AppendOnly)] mode: Mode,
) {
    let _scope = ambient::async_test_guard();

    // Build a storage, write one value, flush, then drop it.
    let (dir, mut storage) = empty_storage_mode(mode);
    let payload = minimal_payload();
    ambient::test(|| storage.put_value(0, &payload, WRITE)).unwrap();
    storage.flusher()().unwrap();
    drop(storage);

    // Same order as the segment open path: snapshot the file listing, preopen, then open.
    type RoFs = <ReadOnly<MmapFile> as UniversalRead>::Fs;
    let fs = RoFs::from_context(Default::default()).unwrap();
    let mut cached_fs = CachedFs::new(fs, dir.path()).unwrap();
    cached_fs.cache_file_info().unwrap();
    BlobstoreReader::<Payload, ReadOnly<MmapFile>>::preopen(
        &cached_fs,
        dir.path().to_path_buf(),
        Populate::No,
    )
    .unwrap();
    cached_fs.wait_all().await;

    // Delete everything `open` reads through the backend. The append-only tracker is read
    // directly from disk, not through the backend, so it must stay.
    let backend_read_files: &[&str] = match mode {
        Mode::Mutable => &["config.json", "tracker.dat", "page_0.dat"],
        Mode::AppendOnly => &["config.json", "log_page_0.dat"],
    };
    for file in backend_read_files {
        fs::remove_file(dir.path().join(file)).unwrap();
    }

    let reader = BlobstoreReader::<Payload, ReadOnly<MmapFile>>::open(
        &cached_fs,
        dir.path().to_path_buf(),
        Populate::No,
    )
    .unwrap();
    assert_eq!(
        ambient::test(|| reader.get_value::<Random>(0, READ)).unwrap(),
        Some(payload),
    );
}

/// Opening a [`BlobstoreReader`] must not require a writable backend: a reader
/// only reads. Backing it with the write-enforced `ReadOnly<MmapFile>` (which
/// `debug_assert!`s every open is non-writable) only succeeds if the reader
/// opens its pages and tracker read-only.
#[test]
fn read_only_reader_over_write_enforced_backend() {
    let _scope = ambient::test_guard();

    // Build a writable gridstore, write one value, flush, then drop it.
    let (dir, mut storage) = empty_storage();
    let mut payload = Payload::default();
    payload
        .0
        .insert("k".to_string(), serde_json::Value::String("v".to_string()));
    storage.put_value(0, &payload, WRITE).unwrap();
    storage.flusher()().unwrap();
    drop(storage);

    // Reopen read-only over the write-enforced backend.
    type RoFs = <ReadOnly<MmapFile> as UniversalRead>::Fs;
    let fs = RoFs::from_context(Default::default()).unwrap();
    let reader = BlobstoreReader::<Payload, ReadOnly<MmapFile>>::open(
        &fs,
        dir.path().to_path_buf(),
        Populate::No,
    )
    .unwrap();

    let stored = reader.get_value::<Random>(0, READ).unwrap();
    assert_eq!(stored, Some(payload));
}

/// Assert that every value reads back byte-for-byte from the storage.
fn assert_stored_bytes(storage: &Blobstore<Payload>, values: &[Vec<u8>]) {
    for (offset, expected) in values.iter().enumerate() {
        let stored = storage
            .get_value_bytes::<Random>(offset as u32, READ)
            .unwrap();
        assert_eq!(
            stored.as_deref(),
            Some(expected.as_slice()),
            "value {offset}"
        );
    }
}

/// Reproduces the state behind the `New page has just been created` panic seen on startup WAL
/// replay after an unclean shutdown (power loss / kernel crash), and checks that it is recovered
/// by rebuilding the gaps from the bitmask.
///
/// The region gaps (`gaps.dat`) are a persisted acceleration structure derived from the bitmask
/// (`bitmask.dat`). They live in two separately mmapped files with no write-ordering barrier
/// between them, so after a hard crash the OS may have written back one file's dirty pages but
/// not the other's. On reopen the gaps can then claim free space where the bitmask has the
/// blocks marked as used.
///
/// In that state:
/// - `find_available_blocks` only scans the first window `find_fitting_gap` proposes; a stale
///   all-free gap entry points it at a fully used region, so it comes up empty even though other
///   space is genuinely free further along.
/// - `trailing_free_blocks` (gaps-derived, accurate here) reports enough trailing space, so
///   `find_or_create_available_blocks` computes `missing_blocks == 0` and creates no page.
///
/// This used to hit `.expect("New page has just been created")`; now the inconsistency must be
/// detected, the gaps rebuilt, and the value allocated in the genuinely free space.
///
/// See: <github.com/qdrant/qdrant/pull/10364>
#[test]
fn test_put_value_rebuilds_stale_gaps() {
    // 1 MiB pages: exactly one region (8192 blocks * 128 B) per page.
    let page_size = DEFAULT_BLOCK_SIZE_BYTES * DEFAULT_REGION_SIZE_BLOCKS;
    let (dir, mut storage) = empty_storage_sized(page_size, Compression::None);

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    // Fill page 0 (= region 0) completely, then start page 1 (= region 1).
    let values = [
        vec![0xAB; page_size],
        vec![0xCD; DEFAULT_BLOCK_SIZE_BYTES],
        vec![0xEF; DEFAULT_BLOCK_SIZE_BYTES * 2],
        vec![0x42; DEFAULT_BLOCK_SIZE_BYTES],
    ];
    storage
        .put_value_bytes(0, values[0].clone(), hw_metric)
        .unwrap();
    storage
        .put_value_bytes(1, values[1].clone(), hw_metric)
        .unwrap();

    storage.flusher()().unwrap();
    drop(storage);

    // Simulate the crash-torn state: the bitmask.dat writeback reached the disk, the
    // corresponding gaps.dat page did not. Region 0's persisted gap entry still shows the region
    // as all-free (`RegionGaps { max, leading, trailing }`, all u16 = region size), while the
    // bitmask correctly has it fully used. Region 1's entry stays accurate, so the trailing free
    // blocks count still matches the bitmask.
    let all_free = (DEFAULT_REGION_SIZE_BLOCKS as u16).to_le_bytes();
    let stale_entry: Vec<u8> = [all_free; 3].concat();
    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("gaps.dat"))
        .unwrap();
    file.write_all(&stale_entry).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let mut storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();

    // Region 1 still has 8191 genuinely free blocks. This put used to panic with "New page has
    // just been created"; now it detects the inconsistency, rebuilds the gaps, and allocates.
    storage
        .put_value_bytes(2, values[2].clone(), hw_metric)
        .unwrap();

    // The value lands in the free space of the existing pages, right after the second value; no
    // new page is created.
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 2);
    let pointer = storage.get_pointer(2).unwrap();
    assert_eq!((pointer.page_id, pointer.block_offset), (1, 1));

    assert_stored_bytes(&storage, &values[..3]);

    storage.flusher()().unwrap();
    drop(storage);

    // The rebuilt gaps are persisted: region 0 is full again on disk (all gaps zero).
    let gaps_bytes = fs::read(dir.path().join("gaps.dat")).unwrap();
    assert_eq!(gaps_bytes.len(), 2 * 6, "one 6-byte entry per region");
    assert_eq!(gaps_bytes[..6], [0; 6], "region 0 must be full");

    // The storage keeps working normally across a clean reopen.
    let mut storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();

    storage
        .put_value_bytes(3, values[3].clone(), hw_metric)
        .unwrap();

    let pointer = storage.get_pointer(3).unwrap();
    assert_eq!((pointer.page_id, pointer.block_offset), (1, 3));

    assert_stored_bytes(&storage, &values);
}

/// Reproduces a gaps-file length divergence that the lazy gaps rebuild cannot recover from.
///
/// `BitmaskGaps::extend` grows the file (with zeroes) and then writes the new all-free entries
/// through the mmap. After an unclean shutdown the growth can have reached the disk while the
/// entry contents did not, leaving phantom all-zero entries beyond the bitmask — each claiming a
/// completely full region.
///
/// Phantom full entries are invisible to the gap search but force `trailing_free_blocks` to
/// report zero, so the next allocation always tries to create a new page. `cover_new_page` then
/// panics on its "Bitmask length mismatch" assertion — before the lazy rebuild in
/// `find_or_create_available_blocks` can detect anything.
///
/// Opening the storage must repair the length divergence up front (a cheap length comparison)
/// by rebuilding the gaps from the bitmask.
///
/// See: <github.com/qdrant/qdrant/pull/10364>
#[test]
fn test_open_repairs_gaps_length_mismatch() {
    // 1 MiB pages: exactly one region (8192 blocks * 128 B) per page.
    let page_size = DEFAULT_BLOCK_SIZE_BYTES * DEFAULT_REGION_SIZE_BLOCKS;
    let (dir, mut storage) = empty_storage_sized(page_size, Compression::None);

    let _scope = ambient::test_guard();
    let hw_metric = WRITE;

    // Fill page 0 (= region 0) completely.
    let values = [vec![0xAB; page_size], vec![0xCD; DEFAULT_BLOCK_SIZE_BYTES]];
    storage
        .put_value_bytes(0, values[0].clone(), hw_metric)
        .unwrap();

    storage.flusher()().unwrap();
    drop(storage);

    // Simulate the crash-torn state: append two phantom all-zero entries (6 bytes each) to the
    // gaps file, as a lost `extend` writeback leaves them.
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("gaps.dat"))
        .unwrap();
    file.write_all(&[0; 2 * 6]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    // Opening must detect the length mismatch and rebuild the gaps from the bitmask.
    let mut storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();

    // The repair immediately consumes the once-per-instance rebuild allowance.
    assert!(storage.as_gridstore().gaps_rebuilt);

    // Page 0 is full, so this put creates a new page. Without the repair at open, this panicked
    // in `cover_new_page` on the "Bitmask length mismatch" assertion.
    storage
        .put_value_bytes(1, values[1].clone(), hw_metric)
        .unwrap();

    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 2);
    let pointer = storage.get_pointer(1).unwrap();
    assert_eq!((pointer.page_id, pointer.block_offset), (1, 0));

    assert_stored_bytes(&storage, &values);

    storage.flusher()().unwrap();
    drop(storage);

    // The repaired gaps are persisted with the right length: one entry per region.
    let gaps_bytes = fs::read(dir.path().join("gaps.dat")).unwrap();
    assert_eq!(gaps_bytes.len(), 2 * 6, "one 6-byte entry per region");
}

/// Tracker file layout: a 4-byte header, then one 16-byte record per point offset holding
/// `[discriminant][page_id][block_offset][length]` as little-endian `u32`s.
const TRACKER_HEADER_BYTES: usize = 4;
const TRACKER_RECORD_BYTES: usize = 16;
const TRACKER_BLOCK_OFFSET_FIELD: usize = 8;
const TRACKER_LENGTH_FIELD: usize = 12;

/// Page size of the corrupt pointer tests: 1 MiB, exactly one region per page
const CORRUPT_POINTER_PAGE_SIZE: usize = DEFAULT_BLOCK_SIZE_BYTES * DEFAULT_REGION_SIZE_BLOCKS;

/// Journal of the pointer writes to the tracker, next to it
const TRACKER_JOURNAL_FILE: &str = "tracker_journal.dat";

/// Store three small payloads at point offsets 0, 1 and 2, flush and close the storage
fn stored_small_payloads(compression: Compression) -> (TempDir, Vec<Payload>) {
    let (dir, mut storage) = empty_storage_sized(CORRUPT_POINTER_PAGE_SIZE, compression);

    let _scope = ambient::test_guard();

    let payloads: Vec<Payload> = (0..3)
        .map(|i| {
            let mut map = serde_json::Map::new();
            map.insert("category".to_string(), format!("cat_{i}").into());
            Payload(map)
        })
        .collect();
    for (offset, payload) in payloads.iter().enumerate() {
        storage
            .put_value(offset as PointOffset, payload, WRITE)
            .unwrap();
    }

    storage.flusher()().unwrap();
    (dir, payloads)
}

/// Overwrite one field of the tracker record at `point_offset` on disk, returning its old value
///
/// The record must hold a `Some` pointer.
fn overwrite_tracker_field(dir: &TempDir, point_offset: usize, field: usize, value: u32) -> u32 {
    let tracker_path = dir.path().join("tracker.dat");
    let mut tracker_bytes = fs::read(&tracker_path).unwrap();

    let record_start = TRACKER_HEADER_BYTES + point_offset * TRACKER_RECORD_BYTES;
    let read_field = |bytes: &[u8], field: usize| {
        let start = record_start + field;
        u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap())
    };
    assert_eq!(
        read_field(&tracker_bytes, 0),
        1,
        "record must hold a Some pointer"
    );

    let old_value = read_field(&tracker_bytes, field);
    let start = record_start + field;
    tracker_bytes[start..start + 4].copy_from_slice(&value.to_le_bytes());
    fs::write(&tracker_path, &tracker_bytes).unwrap();

    old_value
}

/// Remove the tracker journal, as opening would repair the tracker from it
///
/// Simulates corruption the journal doesn't cover: a bit flip, or a torn write in a storage from
/// before the journal existed.
fn remove_tracker_journal(dir: &TempDir) {
    fs::remove_file(dir.path().join(TRACKER_JOURNAL_FILE)).unwrap();
}

/// Reading the corrupt pointer at `corrupt_offset` must return an error, the other values must be
/// unaffected. Iterating, as payload indices do when they are loaded, must return an error too.
fn assert_corrupt_pointer_errors(
    storage: &Blobstore<Payload>,
    payloads: &[Payload],
    corrupt_offset: usize,
) {
    let _scope = ambient::test_guard();

    for (offset, payload) in payloads.iter().enumerate() {
        let stored = storage.get_value::<Random>(offset as PointOffset, READ);
        if offset == corrupt_offset {
            assert!(
                stored.is_err(),
                "value {offset} must fail to read, got {stored:?}"
            );
        } else {
            assert_eq!(stored.unwrap().as_ref(), Some(payload), "value {offset}");
        }
    }

    let iterated = storage.iter::<_, BlobstoreError>(|_, _| Ok(true), WRITE);
    assert!(iterated.is_err(), "iterating must fail");
}

/// Reproduces a torn write of a pointer in the tracker, as left by a hard crash (power loss /
/// kernel crash) during a flush.
///
/// If the crash persists the first 12 bytes of a new pointer but not its length, a slot that was
/// empty before reads back as a `Some` pointer with a length of zero. No real write produces a
/// zero length, so such a pointer must read as no value. WAL replay rewrites the slot afterwards.
///
/// The tracker journal repairs such a write, see `test_journal_repairs_torn_pointer_write`, but a
/// storage from before the journal existed doesn't have one.
///
/// This used to panic when deserializing the empty value, which blocks loading the segment.
///
/// See: <github.com/qdrant/qdrant/issues/9857>
#[test]
fn test_torn_pointer_with_zero_length_reads_as_none() {
    // Payload indices store their values uncompressed
    let (dir, payloads) = stored_small_payloads(Compression::None);

    // Simulate the torn write: the length of the pointer at offset 1 never reached the disk
    let torn_offset = 1;
    let old_length = overwrite_tracker_field(&dir, torn_offset, TRACKER_LENGTH_FIELD, 0);
    assert_eq!(old_length as usize, payloads[torn_offset].to_bytes().len());
    remove_tracker_journal(&dir);

    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();

    let _scope = ambient::test_guard();

    // The torn pointer reads as no value, the other values are unaffected
    for (offset, payload) in payloads.iter().enumerate() {
        let stored = storage
            .get_value::<Random>(offset as PointOffset, READ)
            .unwrap();
        let expected = (offset != torn_offset).then_some(payload);
        assert_eq!(stored.as_ref(), expected, "value {offset}");
    }

    // Iterating, as payload indices do when they are loaded, skips the torn pointer
    let mut iterated = Vec::new();
    storage
        .iter::<_, BlobstoreError>(
            |offset, payload| {
                iterated.push((offset, payload));
                Ok(true)
            },
            WRITE,
        )
        .unwrap();
    assert_eq!(
        iterated,
        [(0, payloads[0].clone()), (2, payloads[2].clone())],
    );
}

/// A pointer whose length reaches far beyond the bytes that exist in the pages, for example
/// because of a bit flip in the length.
///
/// Unlike a zero length this cannot be told apart from real corruption, so it must not read as no
/// value. Reading it must return an error instead: this used to panic on indexing past the last
/// page.
#[test]
fn test_pointer_length_beyond_pages_returns_error() {
    let (dir, payloads) = stored_small_payloads(Compression::None);

    // All values fit in the first page, let the pointer at offset 1 claim 16 pages of bytes
    let corrupt_offset = 1;
    let length = (16 * CORRUPT_POINTER_PAGE_SIZE) as u32;
    overwrite_tracker_field(&dir, corrupt_offset, TRACKER_LENGTH_FIELD, length);
    remove_tracker_journal(&dir);

    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert_eq!(storage.as_gridstore().pages.read().num_pages(), 1);

    assert_corrupt_pointer_errors(&storage, &payloads, corrupt_offset);
}

/// A pointer to bytes in the pages that do not hold a value, for example because the storage
/// lost page writes the tracker already refers to, or because of a bit flip in the block offset.
///
/// Reading it must return an error instead: this used to panic on decompressing or deserializing
/// the bytes.
#[rstest]
fn test_pointer_to_invalid_bytes_returns_error(
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let (dir, payloads) = stored_small_payloads(compression);

    // The values occupy the first blocks of the page, point offset 1 at zeroed blocks far behind
    let corrupt_offset = 1;
    let old_block_offset =
        overwrite_tracker_field(&dir, corrupt_offset, TRACKER_BLOCK_OFFSET_FIELD, 100);
    assert!(old_block_offset < payloads.len() as u32);
    remove_tracker_journal(&dir);

    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();

    assert_corrupt_pointer_errors(&storage, &payloads, corrupt_offset);
}

/// A pointer whose block offset lies beyond the end of its page, for example because of a bit
/// flip in the block offset or a corrupt tracker in a snapshot.
///
/// Reading it must return an error instead: this used to panic on asserting the offset is within
/// the page.
#[rstest]
fn test_pointer_block_offset_beyond_page_returns_error(
    #[values(DEFAULT_REGION_SIZE_BLOCKS as u32, u32::MAX)] block_offset: u32,
) {
    let (dir, payloads) = stored_small_payloads(Compression::None);

    let corrupt_offset = 1;
    overwrite_tracker_field(
        &dir,
        corrupt_offset,
        TRACKER_BLOCK_OFFSET_FIELD,
        block_offset,
    );
    remove_tracker_journal(&dir);

    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();

    assert_corrupt_pointer_errors(&storage, &payloads, corrupt_offset);
}

/// Deleting a value only drops its pointer, it doesn't read the value. So deleting a value that
/// can't be read (see `test_pointer_to_invalid_bytes_returns_error`) must succeed, and the value
/// must read as absent afterwards, also once flushed and reopened. This is how a corrupt point gets
/// cleaned up: a failing delete would leave the segment in a failed state, as replaying the
/// operation fails again.
#[rstest]
fn test_delete_corrupt_value(
    #[values(Compression::None, Compression::LZ4)] compression: Compression,
) {
    let (dir, payloads) = stored_small_payloads(compression);

    // Point offset 1 at zeroed blocks that don't hold a value
    let corrupt_offset = 1;
    overwrite_tracker_field(&dir, corrupt_offset, TRACKER_BLOCK_OFFSET_FIELD, 100);
    remove_tracker_journal(&dir);

    let mut storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert_corrupt_pointer_errors(&storage, &payloads, corrupt_offset);

    let _scope = ambient::test_guard();

    // Deleting the corrupt value succeeds and reports that there was a value
    assert!(storage.delete_value(corrupt_offset as PointOffset).unwrap());

    let assert_deleted = |storage: &Blobstore<Payload>| {
        for (offset, payload) in payloads.iter().enumerate() {
            let stored = storage
                .get_value::<Random>(offset as PointOffset, READ)
                .unwrap();
            let expected = (offset != corrupt_offset).then_some(payload);
            assert_eq!(stored.as_ref(), expected, "value {offset}");
        }
    };
    assert_deleted(&storage);

    // Deleting it again finds no value
    assert!(!storage.delete_value(corrupt_offset as PointOffset).unwrap());

    // The delete persists
    storage.flusher()().unwrap();
    drop(storage);
    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert_deleted(&storage);

    // Iterating, as payload indices do when they are loaded, no longer fails
    let mut iterated = Vec::new();
    storage
        .iter::<_, BlobstoreError>(
            |offset, payload| {
                iterated.push((offset, payload));
                Ok(true)
            },
            WRITE,
        )
        .unwrap();
    assert_eq!(
        iterated,
        [(0, payloads[0].clone()), (2, payloads[2].clone())],
    );
}

/// All values must read back as stored
fn assert_payloads(storage: &Blobstore<Payload>, payloads: &[Payload]) {
    let _scope = ambient::test_guard();
    for (offset, payload) in payloads.iter().enumerate() {
        let stored = storage
            .get_value::<Random>(offset as PointOffset, READ)
            .unwrap();
        assert_eq!(stored.as_ref(), Some(payload), "value {offset}");
    }
}

/// A flush journals its pointer writes before writing them to the tracker. Opening repairs a
/// torn pointer write from the journal, and removes the journal.
///
/// A torn write of an updated pointer can mix the fields of its old and new version, pointing at
/// bytes that don't hold the value.
#[test]
fn test_journal_repairs_torn_pointer_write() {
    let (dir, mut payloads) = stored_small_payloads(Compression::None);
    let journal_path = dir.path().join(TRACKER_JOURNAL_FILE);
    let _scope = ambient::test_guard();

    let mut storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert!(!journal_path.exists(), "opening must remove the journal");

    // Update the value at offset 1, which stores it at a new block offset
    let torn_offset = 1;
    let old_pointer = storage.get_pointer(torn_offset as PointOffset).unwrap();
    payloads[torn_offset]
        .0
        .insert("category".to_string(), "updated".into());
    storage
        .put_value(torn_offset as PointOffset, &payloads[torn_offset], WRITE)
        .unwrap();
    storage.flusher()().unwrap();
    assert!(journal_path.exists(), "flush must journal pointer writes");
    drop(storage);

    // Simulate the torn write: the new length reached the disk, the new block offset did not
    let new_block_offset = overwrite_tracker_field(
        &dir,
        torn_offset,
        TRACKER_BLOCK_OFFSET_FIELD,
        old_pointer.block_offset,
    );
    assert_ne!(new_block_offset, old_pointer.block_offset);

    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert!(!journal_path.exists(), "opening must remove the journal");
    assert_payloads(&storage, &payloads);
}

/// A crash while appending to the journal leaves a torn entry at its end: incomplete, or with
/// bytes that never reached the disk. Opening ignores it, and still replays the entries before
/// it.
#[rstest]
#[case::incomplete(|entry: &[u8]| entry[..entry.len() / 2].to_vec())]
#[case::zeroed(|entry: &[u8]| [&entry[..8], &vec![0; entry.len() - 8]].concat())]
fn test_journal_ignores_torn_entry(#[case] tear: fn(&[u8]) -> Vec<u8>) {
    let (dir, payloads) = stored_small_payloads(Compression::None);
    let journal_path = dir.path().join(TRACKER_JOURNAL_FILE);

    // Append a torn copy of the single entry, as if a crash interrupted the next flush
    let journal = fs::read(&journal_path).unwrap();
    fs::write(
        &journal_path,
        [journal.as_slice(), &tear(&journal)].concat(),
    )
    .unwrap();

    // Tear a pointer the complete entry holds
    overwrite_tracker_field(&dir, 1, TRACKER_LENGTH_FIELD, 0);

    let storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    assert!(!journal_path.exists(), "opening must remove the journal");
    assert_payloads(&storage, &payloads);
}

/// Flushes append their pointer writes to the journal until it holds about 1k of them. The flush
/// that grows it past that removes it, the next flush creates it again. It is never listed as a
/// storage file, so snapshots don't include it.
#[test]
fn test_journal_removed_when_large() {
    let (dir, mut storage) = empty_storage();
    let journal_path = dir.path().join(TRACKER_JOURNAL_FILE);
    let _scope = ambient::test_guard();
    let payload = minimal_payload();

    // Put values at the given offsets and flush, return whether the journal exists afterwards
    let put_and_flush = |storage: &mut Blobstore<Payload>, point_offsets: Range<PointOffset>| {
        for point_offset in point_offsets {
            storage.put_value(point_offset, &payload, WRITE).unwrap();
        }
        storage.flusher()().unwrap();
        journal_path.exists()
    };

    // 1000 pointer writes are kept
    assert!(put_and_flush(&mut storage, 0..500));
    assert!(put_and_flush(&mut storage, 500..1000));
    assert!(!storage.files().contains(&journal_path));

    // Growing past 1024 pointer writes removes the journal
    assert!(!put_and_flush(&mut storage, 1000..1100));

    assert!(put_and_flush(&mut storage, 0..1));
}

/// A storage with its journal disabled flushes without one
#[test]
fn test_disable_journal() {
    let (dir, mut storage) = empty_storage();
    storage.disable_journal();

    let _scope = ambient::test_guard();
    storage.put_value(0, &minimal_payload(), WRITE).unwrap();
    storage.flusher()().unwrap();
    assert!(!dir.path().join(TRACKER_JOURNAL_FILE).exists());
}

#[test]
fn test_iter_batch_in_order() {
    let mut batch = Vec::new();
    let mut visited = Vec::new();

    // Reads completing out of order are passed on in ascending order
    let should_continue = iter_batch_in_order(
        &mut batch,
        |batch| -> std::result::Result<_, BlobstoreError> {
            batch.extend([(7, 'c'), (2, 'a'), (5, 'b')]);
            Ok(())
        },
        |point_offset, value| {
            visited.push((point_offset, value));
            Ok(true)
        },
    )
    .unwrap();
    assert!(should_continue);
    assert_eq!(visited, [(2, 'a'), (5, 'b'), (7, 'c')]);

    // Stopping early skips the rest of the batch
    visited.clear();
    let should_continue = iter_batch_in_order(
        &mut batch,
        |batch| -> std::result::Result<_, BlobstoreError> {
            batch.extend([(9, 'e'), (8, 'd')]);
            Ok(())
        },
        |point_offset, value| {
            visited.push((point_offset, value));
            Ok(false)
        },
    )
    .unwrap();
    assert!(!should_continue);
    assert_eq!(visited, [(8, 'd')]);
}

/// Flushes are serialized, overlapping Gridstore flushers are a bug.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "overlapping Gridstore flushers")]
fn test_overlapping_flushers_panic() {
    let (_dir, mut storage) = empty_storage();
    let _scope = ambient::test_guard();
    storage.put_value(0, &minimal_payload(), WRITE).unwrap();

    let _flusher_1 = storage.flusher();
    let _flusher_2 = storage.flusher();
}

/// Deleting a value that was replaced since the last flush must free the persisted value too.
#[test]
fn test_delete_frees_replaced_persisted_value() {
    let (_dir, mut storage) = empty_storage();
    let _scope = ambient::test_guard();

    storage.put_value(0, &minimal_payload(), WRITE).unwrap();
    storage.flusher()().unwrap();
    storage.put_value(0, &minimal_payload(), WRITE).unwrap();
    storage.delete_value(0).unwrap();
    storage.flusher()().unwrap();

    let used_blocks = storage.as_gridstore().bitmask.read().used_blocks().unwrap();
    assert_eq!(used_blocks, 0, "all blocks must be free");
}

/// Regions are read from the bitmask as whole 64 bit words, so opening a storage whose config has
/// another region size must fail, not panic.
#[rstest]
fn test_open_rejects_region_size_not_multiple_of_64(#[values(1, 32)] region_size_blocks: usize) {
    let dir = Builder::new().prefix("test-storage").tempdir().unwrap();
    let path = dir.path().to_path_buf();

    {
        let config = default_config(Mode::Mutable);
        let storage = Blobstore::<Payload>::new(MmapFs, path.clone(), config).unwrap();
        storage.flusher()().unwrap();
    }

    let config_path = path.join("config.json");
    let config_json = fs::read_to_string(&config_path).unwrap();
    let mut config: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&config_json).unwrap();
    config.insert("region_size_blocks".to_string(), region_size_blocks.into());
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    assert!(Blobstore::<Payload>::open(MmapFs, path.clone(), Populate::No).is_err());
    assert!(BlobstoreReader::<Payload, MmapFile>::open(&MmapFs, path, Populate::No).is_err());
}

/// Deleting a value whose corrupt pointer starts beyond its page must not free the blocks it
/// points at. They belong to a value on the next page, which the next write would overwrite.
#[test]
fn test_flush_keeps_blocks_of_pointer_beyond_page() {
    const TRACKER_PAGE_ID_FIELD: usize = 4;
    let blocks_per_page = (CORRUPT_POINTER_PAGE_SIZE / DEFAULT_BLOCK_SIZE_BYTES) as u32;

    // Values of 79 blocks, so 104 fill the first page and the rest go to the second
    let payload = |i: usize| {
        let mut map = serde_json::Map::new();
        map.insert("text".to_string(), format!("{i:0>10000}").into());
        Payload(map)
    };
    let count = 150;

    let (dir, mut storage) = empty_storage_sized(CORRUPT_POINTER_PAGE_SIZE, Compression::None);
    {
        let _scope = ambient::test_guard();
        for offset in 0..count {
            storage
                .put_value(offset as PointOffset, &payload(offset), WRITE)
                .unwrap();
        }
        storage.flusher()().unwrap();
    }
    drop(storage);

    // The value at the start of the second page
    let tracker_bytes = fs::read(dir.path().join("tracker.dat")).unwrap();
    let field = |offset: usize, field: usize| {
        let start = TRACKER_HEADER_BYTES + offset * TRACKER_RECORD_BYTES + field;
        u32::from_le_bytes(tracker_bytes[start..start + 4].try_into().unwrap())
    };
    let victim = (0..count)
        .filter(|&offset| field(offset, TRACKER_PAGE_ID_FIELD) == 1)
        .min_by_key(|&offset| field(offset, TRACKER_BLOCK_OFFSET_FIELD))
        .expect("values must continue on the second page");
    let victim_block = field(victim, TRACKER_BLOCK_OFFSET_FIELD);

    // Point a value of the first page at it, as seen from the first page
    let corrupt_offset = 0;
    assert_eq!(field(corrupt_offset, TRACKER_PAGE_ID_FIELD), 0);
    overwrite_tracker_field(
        &dir,
        corrupt_offset,
        TRACKER_BLOCK_OFFSET_FIELD,
        blocks_per_page + victim_block,
    );
    remove_tracker_journal(&dir);

    let mut storage: Blobstore<Payload> =
        Blobstore::open(MmapFs, dir.path().to_path_buf(), Populate::No).unwrap();
    let _scope = ambient::test_guard();

    assert!(storage.delete_value(corrupt_offset as PointOffset).unwrap());
    storage.flusher()().unwrap();

    // A value of the same size takes the first free blocks
    storage
        .put_value(count as PointOffset, &payload(count), WRITE)
        .unwrap();
    storage.flusher()().unwrap();

    assert_eq!(
        storage
            .get_value::<Random>(victim as PointOffset, READ)
            .unwrap(),
        Some(payload(victim)),
        "value at the start of the second page must be intact",
    );
    assert_eq!(
        storage
            .get_value::<Random>(count as PointOffset, READ)
            .unwrap(),
        Some(payload(count)),
    );
}
