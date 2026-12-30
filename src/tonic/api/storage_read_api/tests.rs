// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use api::grpc::internal_api_key::InternalApiKey;
use api::grpc::qdrant::ReadBatchRange;
use collection::common::snapshots_manager::SnapshotsConfig;
use collection::config::WalConfig;
use collection::optimizers_builder::OptimizersConfig;
use collection::shards::channel_service::ChannelService;
use common::budget::ResourceBudget;
use common::load_concurrency::LoadConcurrencyConfig;
use common::mmap;
use futures::StreamExt as _;
use segment::types::{HnswConfig, HnswGlobalConfig};
use storage::content_manager::toc::{COLLECTIONS_DIR, TableOfContent};
use storage::rbac::auth::Auth;
use storage::rbac::{
    Access, AuthType, CollectionAccess, CollectionAccessList, CollectionAccessMode,
};
use storage::types::{LimitsConfig, PerformanceConfig, StorageConfig};
use tempfile::TempDir;
use tonic::Code;

use super::limits::{MAX_READ_BATCH_RANGES, MAX_READ_BYTES_PER_REQUEST};
use super::*;

#[cfg(unix)]
const OTHER_COLLECTION_NAME: &str = "other-collection";
const TEST_COLLECTION_NAME: &str = "test-collection";
const TEST_SHARD_ID: u32 = 0;

fn test_storage_config(storage_path: &Path) -> StorageConfig {
    StorageConfig {
        storage_path: storage_path.to_path_buf(),
        snapshots_path: storage_path.join("snapshots"),
        snapshots_config: SnapshotsConfig::default(),
        temp_path: None,
        on_disk_payload: false,
        payload: None,
        optimizers: OptimizersConfig {
            deleted_threshold: 0.5,
            vacuum_min_vector_number: 100,
            default_segment_number: 2,
            max_segment_size: None,
            #[expect(deprecated)]
            memmap_threshold: Some(100),
            indexing_threshold: Some(100),
            flush_interval_sec: 2,
            max_optimization_threads: Some(2),
            prevent_unoptimized: None,
        },
        optimizers_overwrite: None,
        wal: WalConfig::default(),
        performance: PerformanceConfig {
            max_search_threads: 1,
            max_optimization_runtime_threads: 1,
            update_rate_limit: None,
            search_timeout_sec: None,
            optimizer_cpu_budget: 0,
            optimizer_io_budget: 0,
            incoming_shard_transfers_limit: Some(1),
            outgoing_shard_transfers_limit: Some(1),
            async_scorer: None,
            io_uring: None,
            load_concurrency: LoadConcurrencyConfig::default(),
            temp_segment_absorb_max_points: None,
        },
        hnsw_index: HnswConfig::default(),
        hnsw_global_config: HnswGlobalConfig::default(),
        mmap_advice: mmap::Advice::Random,
        low_memory_mode: Default::default(),
        node_type: Default::default(),
        update_queue_size: Default::default(),
        handle_collection_load_errors: false,
        recovery_mode: None,
        update_concurrency: Some(NonZeroUsize::new(2).unwrap()),
        shard_transfer_method: None,
        collection: None,
        max_collections: None,
        limits: LimitsConfig {
            max_shard_number: None,
            max_named_vectors: None,
        },
        quotas: Default::default(),
    }
}

/// Create service on a blocking thread to avoid nested-runtime panics.
/// `TableOfContent::new` internally calls `block_on`, and dropping the
/// `Runtime` instances it owns also requires a non-async context.
async fn create_service_async() -> (StorageReadService<MmapFile>, TempDir, PathBuf) {
    tokio::task::spawn_blocking(create_service).await.unwrap()
}

/// Drop service (and its `TempDir`) on a blocking thread so the `Runtime`
/// instances inside `TableOfContent` are not dropped from async context.
async fn drop_service(service: StorageReadService<MmapFile>, storage_dir: TempDir) {
    tokio::task::spawn_blocking(move || drop((service, storage_dir)))
        .await
        .unwrap();
}

/// Returns the shard directory for `TEST_SHARD_ID` inside the test collection.
fn create_service() -> (StorageReadService<MmapFile>, TempDir, PathBuf) {
    let storage_dir = tempfile::tempdir().unwrap();
    let config = test_storage_config(storage_dir.path());
    let toc = Arc::new(
        TableOfContent::new(
            &config,
            ResourceBudget::default(),
            ChannelService::new(6333, false, InternalApiKey::none()),
            0,
            None,
        )
        .unwrap(),
    );
    let shard_dir = storage_dir
        .path()
        .join(COLLECTIONS_DIR)
        .join(TEST_COLLECTION_NAME)
        .join(TEST_SHARD_ID.to_string());
    fs_err::create_dir_all(&shard_dir).unwrap();

    let dispatcher = Arc::new(Dispatcher::new(toc));
    let service = StorageReadService::new(dispatcher).unwrap();

    (service, storage_dir, shard_dir)
}

/// Create a request with auth restricted to a single collection.
fn request_with_access<T>(inner: T, allowed_collection: &str) -> Request<T> {
    #[expect(deprecated)]
    let access = Access::Collection(CollectionAccessList(vec![CollectionAccess {
        collection: allowed_collection.to_string(),
        access: CollectionAccessMode::Read,
        payload: None,
    }]));
    let auth = Auth::new(access, None, None, AuthType::None, None);
    let mut req = Request::new(inner);
    req.extensions_mut().insert(auth);
    req
}

fn write_shard_file(shard_dir: &Path, relative_path: &str, contents: &[u8]) -> PathBuf {
    let path = shard_dir.join(relative_path);
    fs_err::create_dir_all(path.parent().unwrap()).unwrap();
    fs_err::write(&path, contents).unwrap();
    path
}

#[tokio::test]
async fn file_exists_rejects_path_traversal() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;

    let err = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "nested/../secret.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message().contains("Invalid path component"),
        "unexpected error message: {}",
        err.message()
    );

    drop_service(service, storage_dir).await;
}

#[cfg(unix)]
#[tokio::test]
async fn file_exists_rejects_symlinked_shard_dir_escape() {
    use std::os::unix::fs::symlink;

    let (service, storage_dir, shard_dir) = create_service_async().await;
    let external_dir = tempfile::tempdir().unwrap();

    fs_err::remove_dir_all(&shard_dir).unwrap();
    fs_err::write(external_dir.path().join("escape.bin"), b"secret").unwrap();
    symlink(external_dir.path(), &shard_dir).unwrap();

    let err = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "escape.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::PermissionDenied);

    drop_service(service, storage_dir).await;
}

#[cfg(unix)]
#[tokio::test]
async fn file_exists_rejects_symlink_escape_to_other_collection() {
    use std::os::unix::fs::symlink;

    let (service, storage_dir, shard_dir) = create_service_async().await;
    let other_collection_dir = storage_dir
        .path()
        .join(COLLECTIONS_DIR)
        .join(OTHER_COLLECTION_NAME);
    fs_err::create_dir_all(&other_collection_dir).unwrap();
    fs_err::write(other_collection_dir.join("secret.bin"), b"secret").unwrap();
    symlink(&other_collection_dir, shard_dir.join("linked")).unwrap();

    let err = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "linked/secret.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::PermissionDenied);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn file_exists_reports_true_for_existing_and_false_for_missing_files() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "exists/present.bin", b"abc");

    let existing = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "exists/present.bin".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();

    let missing = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "exists/missing.bin".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();

    assert!(existing.exists);
    assert!(!missing.exists);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn list_files_returns_paths_relative_to_shard_dir() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "index/chunk_1.bin", b"123");
    write_shard_file(&shard_dir, "index/chunk_2.bin", b"456");
    write_shard_file(&shard_dir, "index/other.bin", b"789");

    let mut files = service
        .list_files(Request::new(ListFilesRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            prefix_path: "index/chunk_".to_string(),
        }))
        .await
        .unwrap()
        .into_inner()
        .files;

    files.sort_by(|a, b| a.path.cmp(&b.path));

    for entry in &files {
        assert!(
            entry.last_modified.is_some(),
            "local listing must carry a modification time",
        );
    }
    let paths_and_sizes: Vec<_> = files
        .iter()
        .map(|entry| (entry.path.as_str(), entry.size))
        .collect();
    assert_eq!(
        paths_and_sizes,
        [("index/chunk_1.bin", 3), ("index/chunk_2.bin", 3)]
    );

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn file_length_returns_file_size() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "length/data.bin", b"1234567");

    let response = service
        .file_length(Request::new(FileLengthRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "length/data.bin".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.length, 7);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn file_length_not_found_returns_error() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;

    let err = service
        .file_length(Request::new(FileLengthRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "nonexistent/file.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::NotFound);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_returns_requested_range() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "bytes/data.bin", b"abcdefghij");

    let response = service
        .read_bytes(Request::new(ReadBytesRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "bytes/data.bin".to_string(),
            byte_offset: 3,
            length: 4,
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.data, b"defg".to_vec());

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_out_of_bounds_returns_error() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "oob/data.bin", b"tiny");

    let err = service
        .read_bytes(Request::new(ReadBytesRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "oob/data.bin".to_string(),
            byte_offset: 0,
            length: 9999,
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::OutOfRange);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_stream_splits_large_reads_into_chunks() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    let total_len = STREAM_CHUNK_SIZE as usize + 17;
    let payload = (0..total_len)
        .map(|idx| (idx % 251) as u8)
        .collect::<Vec<_>>();
    write_shard_file(&shard_dir, "stream/data.bin", &payload);

    let mut stream = service
        .read_bytes_stream(Request::new(ReadBytesStreamRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "stream/data.bin".to_string(),
            byte_offset: 0,
            length: total_len as u64,
        }))
        .await
        .unwrap()
        .into_inner();

    let mut chunks = Vec::new();
    let mut reconstructed = Vec::new();
    while let Some(item) = stream.next().await {
        let chunk = item.unwrap().data;
        chunks.push(chunk.len());
        reconstructed.extend_from_slice(&chunk);
    }

    assert_eq!(
        chunks,
        vec![
            STREAM_CHUNK_SIZE as usize,
            total_len - STREAM_CHUNK_SIZE as usize
        ]
    );
    assert_eq!(reconstructed, payload);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_stream_returns_empty_stream_for_zero_length() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "stream/zero.bin", b"some data");

    let mut stream = service
        .read_bytes_stream(Request::new(ReadBytesStreamRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "stream/zero.bin".to_string(),
            byte_offset: 0,
            length: 0,
        }))
        .await
        .unwrap()
        .into_inner();

    assert!(stream.next().await.is_none());

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_stream_zero_length_checks_file_exists() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;

    let Err(err) = service
        .read_bytes_stream(Request::new(ReadBytesStreamRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "stream/missing.bin".to_string(),
            byte_offset: 0,
            length: 0,
        }))
        .await
    else {
        panic!("expected missing file to be reported");
    };

    assert_eq!(err.code(), Code::NotFound);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_stream_out_of_bounds_returns_error() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    let payload = b"short";
    write_shard_file(&shard_dir, "stream/clamp.bin", payload);

    let Err(err) = service
        .read_bytes_stream(Request::new(ReadBytesStreamRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "stream/clamp.bin".to_string(),
            byte_offset: 0,
            length: 999999,
        }))
        .await
    else {
        panic!("expected out-of-bounds stream request to fail");
    };

    assert_eq!(err.code(), Code::OutOfRange);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_whole_returns_entire_file() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    let payload = b"whole file contents";
    write_shard_file(&shard_dir, "whole/data.bin", payload);

    let response = service
        .read_whole(Request::new(ReadWholeRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "whole/data.bin".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.data, payload.to_vec());

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_batch_returns_each_requested_slice() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "batch/data.bin", b"0123456789");

    let response = service
        .read_batch(Request::new(ReadBatchRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "batch/data.bin".to_string(),
            ranges: vec![
                ReadBatchRange {
                    byte_offset: 0,
                    length: 2,
                },
                ReadBatchRange {
                    byte_offset: 4,
                    length: 3,
                },
                ReadBatchRange {
                    byte_offset: 9,
                    length: 1,
                },
            ],
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        response.data,
        vec![b"01".to_vec(), b"456".to_vec(), b"9".to_vec()]
    );

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_bytes_rejects_length_over_limit() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "limit/data.bin", b"tiny");

    let err = service
        .read_bytes(Request::new(ReadBytesRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "limit/data.bin".to_string(),
            byte_offset: 0,
            length: MAX_READ_BYTES_PER_REQUEST + 1,
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::ResourceExhausted);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_whole_rejects_file_over_limit() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    let path = write_shard_file(&shard_dir, "limit/large.bin", b"");
    // Sparse file, so the test doesn't write the whole limit to disk
    fs_err::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(MAX_READ_BYTES_PER_REQUEST + 1)
        .unwrap();

    let err = service
        .read_whole(Request::new(ReadWholeRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "limit/large.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(
        err.message().contains("ReadBytesStream"),
        "unexpected error message: {}",
        err.message(),
    );

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn read_batch_returns_slices_in_request_order() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "batch/data.bin", b"0123456789");

    let response = service
        .read_batch(Request::new(ReadBatchRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "batch/data.bin".to_string(),
            ranges: vec![
                ReadBatchRange {
                    byte_offset: 7,
                    length: 3,
                },
                ReadBatchRange {
                    byte_offset: 0,
                    length: 2,
                },
                ReadBatchRange {
                    byte_offset: 2,
                    length: 1,
                },
            ],
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        response.data,
        vec![b"789".to_vec(), b"01".to_vec(), b"2".to_vec()]
    );

    drop_service(service, storage_dir).await;
}

async fn read_batch_error(ranges: &[(u64, u64)]) -> Status {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "batch/data.bin", b"0123456789");

    let err = service
        .read_batch(Request::new(ReadBatchRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "batch/data.bin".to_string(),
            ranges: ranges
                .iter()
                .map(|&(byte_offset, length)| ReadBatchRange {
                    byte_offset,
                    length,
                })
                .collect(),
        }))
        .await
        .unwrap_err();

    drop_service(service, storage_dir).await;
    err
}

#[tokio::test]
async fn read_batch_rejects_duplicate_ranges() {
    let err = read_batch_error(&[(0, 4), (6, 2), (0, 4)]).await;
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn read_batch_rejects_overlapping_ranges() {
    let err = read_batch_error(&[(0, 4), (3, 2)]).await;
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn read_batch_rejects_too_many_ranges() {
    let ranges = (0..=MAX_READ_BATCH_RANGES as u64)
        .map(|byte_offset| (byte_offset, 0))
        .collect::<Vec<_>>();
    let err = read_batch_error(&ranges).await;
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[tokio::test]
async fn read_batch_rejects_too_many_bytes() {
    let err = read_batch_error(&[
        (0, MAX_READ_BYTES_PER_REQUEST),
        (MAX_READ_BYTES_PER_REQUEST, 1),
    ])
    .await;
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[tokio::test]
async fn access_denied_for_wrong_collection() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "secret.bin", b"data");

    let err = service
        .file_exists(request_with_access(
            FileExistsRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: "secret.bin".to_string(),
            },
            "some-other-collection",
        ))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::PermissionDenied);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn access_granted_for_matching_collection() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    write_shard_file(&shard_dir, "data.bin", b"hello");

    let response = service
        .file_exists(request_with_access(
            FileExistsRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: "data.bin".to_string(),
            },
            TEST_COLLECTION_NAME,
        ))
        .await
        .unwrap()
        .into_inner();

    assert!(response.exists);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn nonexistent_collection_returns_not_found() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;

    let err = service
        .file_length(Request::new(FileLengthRequest {
            collection_name: "no-such-collection".to_string(),
            shard_id: TEST_SHARD_ID,
            path: "file.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::NotFound);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn dot_path_is_rejected() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;

    let err = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: ".".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn dot_slash_path_is_rejected() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;

    let err = service
        .file_exists(Request::new(FileExistsRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: "./file.bin".to_string(),
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn shard_id_scopes_file_access_to_that_shard() {
    let (service, storage_dir, shard_dir) = create_service_async().await;

    write_shard_file(&shard_dir, "data.bin", b"shard-zero");

    let other_shard_dir = shard_dir.parent().unwrap().join("1");
    fs_err::create_dir_all(&other_shard_dir).unwrap();
    fs_err::write(other_shard_dir.join("data.bin"), b"shard-one").unwrap();

    let zero = service
        .read_whole(Request::new(ReadWholeRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: 0,
            path: "data.bin".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(zero.data, b"shard-zero".to_vec());

    let one = service
        .read_whole(Request::new(ReadWholeRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: 1,
            path: "data.bin".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(one.data, b"shard-one".to_vec());

    let err = service
        .read_whole(Request::new(ReadWholeRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: 99,
            path: "data.bin".to_string(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    drop_service(service, storage_dir).await;
}

/// Errors name the file relative to the storage directory, never by its absolute path.
fn assert_names_storage_relative_path(err: &Status, path: &str, storage_dir: &Path) {
    let message = err.message();
    let expected = format!("{COLLECTIONS_DIR}/{TEST_COLLECTION_NAME}/{TEST_SHARD_ID}/{path}");
    assert!(message.contains(&expected), "{message}");
    for server_path in [
        storage_dir.to_path_buf(),
        fs_err::canonicalize(storage_dir).unwrap(),
    ] {
        let server_path = server_path.to_str().unwrap();
        assert!(!message.contains(server_path), "{message}");
    }
}

#[tokio::test]
async fn missing_file_errors_do_not_disclose_server_path() {
    let (service, storage_dir, _shard_dir) = create_service_async().await;
    let path = "missing/file.bin";

    let errors = [
        service
            .file_length(Request::new(FileLengthRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: path.to_string(),
            }))
            .await
            .unwrap_err(),
        service
            .read_bytes(Request::new(ReadBytesRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: path.to_string(),
                byte_offset: 0,
                length: 1,
            }))
            .await
            .unwrap_err(),
        service
            .read_whole(Request::new(ReadWholeRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: path.to_string(),
            }))
            .await
            .unwrap_err(),
        service
            .read_batch(Request::new(ReadBatchRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: path.to_string(),
                ranges: vec![ReadBatchRange {
                    byte_offset: 0,
                    length: 1,
                }],
            }))
            .await
            .unwrap_err(),
        service
            .read_bytes_stream(Request::new(ReadBytesStreamRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                path: path.to_string(),
                byte_offset: 0,
                length: 1,
            }))
            .await
            .err()
            .unwrap(),
        service
            .list_files(Request::new(ListFilesRequest {
                collection_name: TEST_COLLECTION_NAME.to_string(),
                shard_id: TEST_SHARD_ID,
                prefix_path: path.to_string(),
            }))
            .await
            .unwrap_err(),
    ];

    for err in &errors {
        assert_eq!(err.code(), Code::NotFound, "{}", err.message());
        assert_names_storage_relative_path(err, path, storage_dir.path());
    }

    drop_service(service, storage_dir).await;
}

#[tokio::test]
async fn io_errors_do_not_disclose_server_path() {
    let (service, storage_dir, shard_dir) = create_service_async().await;
    // Reading a directory as a file fails with an I/O error
    write_shard_file(&shard_dir, "segments/data.bin", b"data");
    let path = "segments";

    let err = service
        .read_whole(Request::new(ReadWholeRequest {
            collection_name: TEST_COLLECTION_NAME.to_string(),
            shard_id: TEST_SHARD_ID,
            path: path.to_string(),
        }))
        .await
        .unwrap_err();

    // Windows refuses to open a directory as a file with access denied
    #[cfg(windows)]
    let expected_code = Code::PermissionDenied;
    #[cfg(not(windows))]
    let expected_code = Code::Internal;
    assert_eq!(err.code(), expected_code, "{}", err.message());
    assert_names_storage_relative_path(&err, path, storage_dir.path());

    drop_service(service, storage_dir).await;
}
