//! Backend-specific tests for local backends; the backend-generic
//! [`UniversalAppend`] battery lives in [`conformance`].

use std::alloc::Global;
use std::path::Path;

use super::conformance::{open_options, run_append_conformance};
use super::*;
use crate::ambient;
use crate::mmap::HugeAllocator;

/// Appending grows the underlying regular file itself, preserving existing
/// content — verified with plain fs reads, on both local backends.
#[test]
fn append_grows_regular_file() {
    fn check<Fs>(fs: &Fs, path: &Path)
    where
        Fs: UniversalWriteFs,
        Fs::File: UniversalAppend,
        Fs::OpenExtra: Default,
    {
        fs_err::write(path, b"existing ").unwrap();

        let mut file = fs
            .open(path, open_options(true), Fs::OpenExtra::default())
            .unwrap();
        file.append(9, b"appended".as_slice()).unwrap();

        assert_eq!(fs_err::read(path).unwrap(), b"existing appended".as_slice());
    }

    let dir = tempfile::tempdir().unwrap();
    check(&MmapFs, &dir.path().join("mmap.dat"));
    #[cfg(target_os = "linux")]
    check(
        &IoUringFs::from_context(Default::default()).unwrap(),
        &dir.path().join("uring.dat"),
    );
}

#[test]
fn mmap_append_conformance() {
    let dir = tempfile::tempdir().unwrap();
    run_append_conformance(&MmapFs, dir.path());
}

#[cfg(target_os = "linux")]
#[test]
fn io_uring_append_conformance() {
    let dir = tempfile::tempdir().unwrap();
    let fs = IoUringFs::from_context(Default::default()).unwrap();
    run_append_conformance(&fs, dir.path());
}

/// The durability flusher is reachable through `TypedStorage` for
/// append-only storages too (`S: UniversalFlush`, not just `UniversalWrite`).
#[test]
fn typed_storage_forwards_flusher_for_append_only_storages() {
    fn flusher_of<S: UniversalAppend>(storage: &TypedStorage<S, u8>) -> Flusher {
        storage.flusher()
    }
    // Compiling against the append-only bound is the assertion.
    let _ = flusher_of::<MmapFile>;
}

#[test]
fn mmap_append_requires_writeable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read_only.dat");
    MmapFs.create(&path, 0).unwrap();

    let mut file = MmapFs.open(&path, open_options(false), ()).unwrap();
    assert!(file.append(0, b"x".as_slice()).is_err());
}

#[test]
fn mmap_write_requires_writeable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read_only.dat");
    // Non-empty, so the writes below are in bounds and only the writeable
    // guard can reject them (an empty file would fail with `OutOfBounds`).
    fs_err::write(&path, b"abc").unwrap();

    fn assert_permission_denied(result: UioResult<()>) {
        match result {
            Err(UniversalIoError::Io(err)) => {
                assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
            }
            other => panic!("expected PermissionDenied, got {other:?}"),
        }
    }

    let mut file = MmapFs.open(&path, open_options(false), ()).unwrap();
    assert_permission_denied(file.write(0, b"x".as_slice()));
    assert_permission_denied(file.write_batch([(0u64, b"x".as_slice())]));
    drop(file);

    assert_eq!(fs_err::read(&path).unwrap(), b"abc");
}

/// Append is the only growth path: positioned writes beyond the end-of-file
/// keep failing with `OutOfBounds` after the file has grown via appends, on
/// both local backends.
#[test]
fn write_beyond_eof_still_errors() {
    fn check<Fs>(fs: &Fs, path: &Path)
    where
        Fs: UniversalWriteFs,
        Fs::File: UniversalAppend + UniversalWrite,
        Fs::OpenExtra: Default,
    {
        fs.create(path, 0).unwrap();
        let mut file = fs
            .open(path, open_options(true), Fs::OpenExtra::default())
            .unwrap();
        file.append(0, b"abc".as_slice()).unwrap();

        // Within bounds: fine.
        file.write(0, b"xyz".as_slice()).unwrap();
        // Straddling and past the end-of-file: rejected.
        let err = file.write(2, b"xy".as_slice()).unwrap_err();
        assert!(matches!(err, UniversalIoError::OutOfBounds { .. }));
        let err = file.write(3, b"x".as_slice()).unwrap_err();
        assert!(matches!(err, UniversalIoError::OutOfBounds { .. }));
        // Batched writes are bounds-checked too.
        let err = file.write_batch([(2u64, b"xy".as_slice())]).unwrap_err();
        assert!(matches!(err, UniversalIoError::OutOfBounds { .. }));
    }

    let dir = tempfile::tempdir().unwrap();
    check(&MmapFs, &dir.path().join("mmap.dat"));
    #[cfg(target_os = "linux")]
    check(
        &IoUringFs::from_context(Default::default()).unwrap(),
        &dir.path().join("uring.dat"),
    );
}

/// `O_DIRECT` handles have block-aligned I/O requirements that appends of
/// arbitrary sizes cannot satisfy.
#[cfg(target_os = "linux")]
#[test]
fn io_uring_append_rejects_direct_io() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("direct.dat");

    let fs = IoUringFs::from_context(Default::default()).unwrap();
    fs.create(&path, 0).unwrap();

    let extra = IoUringOpenExtra {
        prevent_caching: true,
    };
    // Some filesystems (e.g. tmpfs) reject `O_DIRECT` opens altogether;
    // nothing to test there.
    let Ok(mut file) = fs.open(&path, open_options(true), extra) else {
        return;
    };

    let err = file.append(0, b"x".as_slice()).unwrap_err();
    let UniversalIoError::Io(err) = err else {
        panic!("expected io error, got {err:?}");
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

#[tokio::test]
async fn mmap_select_files_async() {
    let dir = tempfile::tempdir().unwrap();
    let file1 = dir.path().join("a.dat");
    let file2 = dir.path().join("b.dat");
    let missing = dir.path().join("c.dat");

    fs_err::write(&file1, b"hello").unwrap();
    fs_err::write(&file2, b"world!").unwrap();

    let selected = MmapFs
        .select_files_async(&[file1.as_path(), file2.as_path(), missing.as_path()])
        .await
        .unwrap();

    assert_eq!(selected.len(), 2);
    assert_eq!(selected[0].path, file1);
    assert_eq!(selected[0].size, 5);
    assert_eq!(selected[1].path, file2);
    assert_eq!(selected[1].size, 6);

    let empty = MmapFs.select_files_async::<&Path>(&[]).await.unwrap();
    assert!(empty.is_empty());
}

#[tokio::test]
async fn cached_fs_select_files_async() {
    let dir = tempfile::tempdir().unwrap();
    let file1 = dir.path().join("f1.dat");
    let file2 = dir.path().join("f2.dat");
    let missing = dir.path().join("f3.dat");

    fs_err::write(&file1, b"123").unwrap();
    fs_err::write(&file2, b"4567").unwrap();

    let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();

    // Before caching file info: uncached pass-through
    let selected = cached_fs
        .select_files_async(&[file1.clone(), file2.clone(), missing.clone()])
        .await
        .unwrap();
    assert_eq!(selected.len(), 2);

    // Populate file info via select_cache_file_info_async
    cached_fs
        .select_cache_file_info_async(&[file1.clone(), missing.clone()])
        .await
        .unwrap();
    assert!(cached_fs.file_info(&file1).is_some());
    assert!(cached_fs.file_info(&file2).is_none());

    // After caching file info: answered from cache
    let selected = cached_fs
        .select_files_async(&[file1.clone(), file2.clone()])
        .await
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].path, file1);
    assert_eq!(selected[0].size, 3);
}

/// A failed prefetch of a listed file is reported until the pool is
/// discarded; a probe for an unlisted file is not a failure.
#[tokio::test]
async fn cached_fs_prefetch_error() {
    let _scope = ambient::async_test_guard();
    let dir = tempfile::tempdir().unwrap();
    let listed = dir.path().join("listed.dat");
    let unlisted = dir.path().join("unlisted.dat");
    fs_err::write(&listed, b"123").unwrap();

    let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();
    cached_fs.cache_file_info().unwrap();

    cached_fs.schedule_open(&unlisted, None, None);
    cached_fs.wait_all().await;
    cached_fs.prefetch_error().unwrap();

    // Vanishes between the listing and the open.
    fs_err::remove_file(&listed).unwrap();
    cached_fs.schedule_open(&listed, None, None);
    cached_fs.wait_all().await;
    assert!(cached_fs.prefetch_error().unwrap_err().is_not_found());

    cached_fs.discard_prefetched();
    cached_fs.prefetch_error().unwrap();
}

#[test]
fn list_files_vs_prefix_list_files() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("dir");
    let sub = dir.join("sub");
    let sibling_dir = root.path().join("dir_extra");
    fs_err::create_dir_all(&sub).unwrap();
    fs_err::create_dir_all(&sibling_dir).unwrap();

    let f_page0 = dir.join("page_0.dat");
    let f_page1 = dir.join("page_1.dat");
    let f_other = dir.join("other.dat");
    let f_nested = sub.join("nested.dat");
    let f_sibling_file = root.path().join("dir_file.dat");
    let f_sibling_dir_file = sibling_dir.join("extra.dat");

    for path in [
        &f_page0,
        &f_page1,
        &f_other,
        &f_nested,
        &f_sibling_file,
        &f_sibling_dir_file,
    ] {
        fs_err::write(path, b"x").unwrap();
    }

    let sorted_paths = |files: Vec<ListedFile>| {
        let mut paths: Vec<_> = files.into_iter().map(|f| f.path).collect();
        paths.sort();
        paths
    };

    // `list_files` lists only files under `dir` (recursively), excluding siblings.
    let mut expected_dir = vec![
        f_page0.clone(),
        f_page1.clone(),
        f_other.clone(),
        f_nested.clone(),
    ];
    expected_dir.sort();
    assert_eq!(sorted_paths(MmapFs.list_files(&dir).unwrap()), expected_dir);

    // `prefix_list_files` matches byte-prefix on the final component.
    let mut expected_prefix_dir = vec![
        f_page0.clone(),
        f_page1.clone(),
        f_other.clone(),
        f_nested.clone(),
        f_sibling_file.clone(),
        f_sibling_dir_file.clone(),
    ];
    expected_prefix_dir.sort();
    assert_eq!(
        sorted_paths(MmapFs.prefix_list_files(&dir).unwrap()),
        expected_prefix_dir
    );

    let mut expected_pages = vec![f_page0.clone(), f_page1.clone()];
    expected_pages.sort();
    assert_eq!(
        sorted_paths(MmapFs.prefix_list_files(&dir.join("page_")).unwrap()),
        expected_pages
    );

    // `CachedFs` over `root` matches the same contracts from its snapshot.
    let mut cached_fs = CachedFs::new(MmapFs, root.path()).unwrap();
    cached_fs.cache_file_info().unwrap();
    assert_eq!(
        sorted_paths(cached_fs.list_files(&dir).unwrap()),
        expected_dir
    );
    assert_eq!(
        sorted_paths(cached_fs.prefix_list_files(&dir).unwrap()),
        expected_prefix_dir
    );
    assert_eq!(
        sorted_paths(cached_fs.prefix_list_files(&dir.join("page_")).unwrap()),
        expected_pages
    );

    // `CachedFs` over `dir` only snapshots `dir`, not `dir_extra` or `dir_file.dat`.
    let mut dir_cached_fs = CachedFs::new(MmapFs, &dir).unwrap();
    dir_cached_fs.cache_file_info().unwrap();
    assert_eq!(
        sorted_paths(dir_cached_fs.list_files(&dir).unwrap()),
        expected_dir
    );
    assert!(dir_cached_fs.file_info(&f_sibling_file).is_none());
    assert!(dir_cached_fs.file_info(&f_sibling_dir_file).is_none());
}

/// Opening a stored struct from a file shorter than the struct, for example a truncated one, fails
/// instead of panicking.
#[test]
fn stored_struct_open_short_file_fails() {
    let dir = tempfile::tempdir().unwrap();

    for len in [0, 1, 15] {
        let path = dir.path().join(format!("short-{len}.dat"));
        fs_err::write(&path, vec![0xAB; len]).unwrap();

        let result =
            StoredStruct::<MmapFile, [u64; 2]>::open(&MmapFs, &path, open_options(true), ());
        assert!(
            matches!(result, Err(UniversalIoError::OutOfBounds { .. })),
            "file of {len} bytes: {result:?}",
        );
    }

    let path = dir.path().join("full.dat");
    fs_err::write(&path, [1u64, 2].map(u64::to_ne_bytes).concat()).unwrap();
    let stored =
        StoredStruct::<MmapFile, [u64; 2]>::open(&MmapFs, &path, open_options(true), ()).unwrap();
    assert_eq!(*stored, [1, 2]);
}

/// The default [`UniversalRead::read_whole_into`], through
/// [`UniversalRead::read_whole_in`], reads in 1 MiB chunks: cover
/// several chunks, a short last one, a sink above the 2 MiB `HugeAllocator`
/// mapping threshold, and an empty file.
#[test]
fn read_whole_into_local_backends() {
    fn check<S: UniversalRead>(file: &S, data: &[u8]) {
        let read = file.read_whole_in::<u8, _>(HugeAllocator).unwrap();
        assert!(read.as_slice() == data);

        let words = file.read_whole_in::<u32, _>(Global);
        match data.len() % size_of::<u32>() {
            0 => assert!(bytemuck::cast_slice::<u32, u8>(&words.unwrap()) == data),
            _ => assert!(matches!(
                words,
                Err(UniversalIoError::BytemuckCast(
                    bytemuck::PodCastError::OutputSliceWouldHaveSlop
                ))
            )),
        }
    }

    let data: Vec<u8> = (0..3 * 1024 * 1024 + 1337)
        .map(|i| (i % 251) as u8)
        .collect();

    for data in [data.as_slice(), &data[..data.len() - 1], &[]] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("whole.dat");
        fs_err::write(&path, data).unwrap();

        check(&MmapFs.open(&path, open_options(false), ()).unwrap(), data);

        #[cfg(target_os = "linux")]
        {
            let fs = IoUringFs::from_context(Default::default()).unwrap();
            let buffered = IoUringOpenExtra {
                prevent_caching: false,
            };
            check(
                &fs.open(&path, open_options(false), buffered).unwrap(),
                data,
            );

            let direct = IoUringOpenExtra {
                prevent_caching: true,
            };
            // Some filesystems (e.g. tmpfs) reject `O_DIRECT` opens altogether;
            // nothing to test there.
            if let Ok(file) = fs.open(&path, open_options(false), direct) {
                check(&file, data);
            }
        }
    }
}
