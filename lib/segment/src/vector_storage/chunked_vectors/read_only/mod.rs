//! Read-only view over a chunked-vectors directory.
//!
//! Guarantees:
//!
//! - nothing in the directory is created, written or resized;
//! - the vector count and the set of open chunk handles are fixed at open time
//!   and only change on [`live_reload`](crate::common::live_reload::LiveReload::live_reload);
//! - a failed reload leaves the view serving its pre-reload state.
//!
//! The impls are split across sibling modules:
//!
//! - [`lifecycle`]: prefetch, open, file listing and cache control.
//! - [`read_ops`]: the read path — single and batched vector reads, plus the
//!   chunk indexing they rest on.
//! - [`live_reload`]: picking up vectors appended by an external writer.

mod lifecycle;
pub(super) mod live_reload;
mod read_ops;

use std::path::PathBuf;

use common::mmap::AdviceSetting;
use common::universal_io::{Populate, TypedStorage, UniversalRead};
use parking_lot::Mutex;

use super::config::{ChunkLayout, ChunkedVectorsConfig};

/// Read-only view over a chunked-vectors directory.
///
/// Holds the indexing logic (chunks, config, vector count) and exposes only the
/// read-side API. Mutating storage uses [`ChunkedVectors`](super::ChunkedVectors)
/// which wraps this and adds a writable status mmap.
#[derive(Debug)]
pub struct ReadOnlyChunkedVectors<T: bytemuck::Pod + Send, S: UniversalRead> {
    pub(super) config: ChunkedVectorsConfig,
    /// Number of vectors currently stored. Snapshot for read-only mode; for
    /// [`ChunkedVectors`](super::ChunkedVectors) this is kept in sync with the
    /// writable status mmap.
    pub(super) len: usize,
    pub(super) chunks: Vec<TypedStorage<S, T>>,
    pub(super) directory: PathBuf,
    /// Open-time chunk settings, reused by live-reload to open new chunks.
    pub(super) advice: AdviceSetting,
    pub(super) populate: Populate,
    /// What live reloads carry from the preload to the apply, and across reloads.
    pub(super) reload: Mutex<ReloadState>,
}

/// State of [`ReadOnlyChunkedVectors`]' live reloads.
#[derive(Debug)]
pub(super) struct ReloadState {
    /// The chunk whose growth [`LiveReload::live_preload`] staged on its open handle, for the
    /// next reload to apply in place instead of reopening the chunk.
    ///
    /// [`LiveReload::live_preload`]: crate::common::live_reload::LiveReload::live_preload
    pub(super) grown_in_place: Option<usize>,
    /// The directory's layout as its config last read: a writer of the other layout opening the
    /// directory rewrites it, as the update-only writer does for an appendable segment built by
    /// the preallocating one.
    pub(super) layout: ChunkLayout,
    /// Fingerprint of the config file's listing (size, modification time, etag) when `layout`
    /// was read from it, `None` until a reload read it. Kept small: this storage sits inside the
    /// quantized storage enums.
    pub(super) config_listed: Option<u64>,
}

impl ReloadState {
    pub(super) fn new(layout: ChunkLayout) -> Self {
        Self {
            grown_in_place: None,
            layout,
            config_listed: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common::ambient;
    use common::generic_consts::Random;
    use common::sorted_slice::SortedSlice;
    use common::types::PointOffsetType;
    use common::universal_io::{
        CachedFs, CachedReadFs, DiskCache, DiskCacheConfig, DiskCacheFs, DiskCacheFsContext,
        MmapFile, MmapFs, UniversalReadFs,
    };
    use tempfile::Builder;

    use super::super::chunks::chunk_name;
    use super::super::config::{ChunkLayout, ensure_config};
    use super::super::test_utils::{append_range, make_vec};
    use super::super::update_only::UpdateOnlyChunkedVectors;
    use super::*;
    use crate::common::live_reload::LiveReload;

    /// The offsets an id tracker delta publishes for `range`.
    fn published(range: std::ops::Range<PointOffsetType>) -> Vec<PointOffsetType> {
        range.collect()
    }

    /// A read-only view picks up writer-appended vectors after `live_reload`.
    #[test]
    fn live_reload_picks_up_appended_vectors() {
        const DIM: usize = 32;
        let dir = Builder::new().prefix("chunked_reload").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 100);

        // Append more through the writer, then reload the read-only view.
        append_range(&mut writer, 100, 100..250, DIM);

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(100..250);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&MmapFs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 250);
        let got = reader.get::<Random>(100).unwrap();
        assert_eq!(got.as_ref(), make_vec(100, DIM).as_slice());
    }

    /// Preload must stage every file the reload opens: after the preload the
    /// backing files are deleted, so the reload can only succeed from the
    /// prefetch pool (parked mmap handles keep reading deleted files on unix).
    #[cfg(unix)]
    #[test]
    fn live_preload_then_reload_sees_appended_vectors() {
        use common::universal_io::{CachedFs, CachedReadFs};

        const DIM: usize = 32;
        let dir = Builder::new().prefix("chunked_preload").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 100);

        append_range(&mut writer, 100, 100..250, DIM);
        drop(writer);

        let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();
        cached_fs.cache_file_info().unwrap();
        LiveReload::live_preload(&reader, &cached_fs).unwrap();
        futures::executor::block_on(cached_fs.wait_all());

        for file in fs_err::read_dir(dir.path()).unwrap() {
            fs_err::remove_file(file.unwrap().path()).unwrap();
        }

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(100..250);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cached_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 250);
        let got = reader.get::<Random>(100).unwrap();
        assert_eq!(got.as_ref(), make_vec(100, DIM).as_slice());
    }

    /// Growth starting exactly at a chunk boundary leaves the last held chunk
    /// untouched while the length changed: it is fully committed, so preload
    /// and reload skip it, keeping the current handle and adopting only the
    /// new chunk.
    #[test]
    fn live_preload_unchanged_last_chunk_keeps_handle() {
        const DIM: usize = 32; // 4096 vectors per test chunk
        let dir = Builder::new().prefix("chunked_boundary").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..4096, DIM);

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 4096);

        let empty = SortedSlice::new(&[]).unwrap();
        let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();

        // First cycle: no previous snapshot, staging parks fresh handles.
        cached_fs.cache_file_info().unwrap();
        LiveReload::live_preload(&reader, &cached_fs).unwrap();
        reader.live_reload(&cached_fs, &empty, &empty).unwrap();

        // Growth lands entirely in a new chunk; chunk 0 stays untouched.
        append_range(&mut writer, 4096, 4096..4196, DIM);

        // Second cycle: chunk 0 is rescheduled and unchanged -> sentinel.
        cached_fs.cache_file_info().unwrap();
        LiveReload::live_preload(&reader, &cached_fs).unwrap();
        let new = published(4096..4196);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cached_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 4196);
        for offset in [0, 4095, 4096, 4195] {
            assert_eq!(
                reader.get::<Random>(offset).unwrap().as_ref(),
                make_vec(offset, DIM).as_slice(),
                "vector {offset} mismatch after reload",
            );
        }
    }

    /// Writer recovery (`ensure_chunk_lengths`) can remove uncommitted
    /// trailing chunk files: a reader that opened while such a file existed
    /// must drop its handle on reload instead of re-opening the deleted file,
    /// and refresh the chunk holding the watermark rather than the last held.
    #[cfg(unix)] // recovery deletes a chunk file the reader holds mapped
    #[test]
    fn live_reload_drops_chunks_removed_by_writer_recovery() {
        use common::universal_io::{CachedFs, CachedReadFs};

        const DIM: usize = 32;
        let dir = Builder::new().prefix("chunked_shrink").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        // Crash leftover: a chunk file past the committed watermark.
        fs_err::write(chunk_name(dir.path(), 1), vec![7u8; 128]).unwrap();

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 100);
        assert_eq!(reader.chunks.len(), 2, "leftover chunk is listed and held");

        // The next batch trusts the watermark: it removes the leftover chunk,
        // then lands in chunk 0.
        append_range(&mut writer, 100, 100..150, DIM);
        drop(writer);

        let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();
        cached_fs.cache_file_info().unwrap();
        LiveReload::live_preload(&reader, &cached_fs).unwrap();

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(100..150);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cached_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 150);
        assert_eq!(reader.chunks.len(), 1, "removed trailing chunk is dropped");
        for offset in [0, 99, 100, 149] {
            assert_eq!(
                reader.get::<Random>(offset).unwrap().as_ref(),
                make_vec(offset, DIM).as_slice(),
                "vector {offset} mismatch after reload",
            );
        }
    }

    /// Case-5 regression of the live-reload staleness audit: a reader over a
    /// caching backend that fetched a block straddling the old tail (any read
    /// near the tail pulls a 16KiB block covering space appended into later)
    /// would keep serving those stale bytes for vectors landing in that block —
    /// `live_reload` must re-open the last held chunk, not keep the handle.
    /// This drives it over `DiskCacheFs`, where the failure actually
    /// reproduces (mmap readers are read-through and can't catch it).
    #[test]
    fn live_reload_over_disk_cache_sees_in_place_appends() {
        const DIM: usize = 32;
        let tmp = Builder::new().prefix("chunked_reload").tempdir().unwrap();
        let remote_root = tmp.path().join("remote");
        let local_root = tmp.path().join("local");
        let dir = remote_root.join("vectors");
        fs_err::create_dir_all(&dir).unwrap();
        fs_err::create_dir_all(&local_root).unwrap();

        let _scope = ambient::test_guard();

        // The writer works on the "remote" directly; the reader mirrors it
        // into `local_root` through the disk cache.
        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, &dir, DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
            config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
            remote: Default::default(),
        })
        .unwrap();
        let mut reader = ReadOnlyChunkedVectors::<f32, DiskCache<MmapFile>>::open(
            &cache_fs,
            &dir,
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 100);

        // Read the tail vector: the fetched block ends at the old tail —
        // the stale bytes this test must escape are now in the reader's
        // local cache.
        let got = reader.get::<Random>(99).unwrap();
        assert_eq!(got.as_ref(), make_vec(99, DIM).as_slice());

        // Append into that same block region, then reload.
        append_range(&mut writer, 100, 100..150, DIM);

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(100..150);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cache_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 150);
        for offset in [0, 99, 100, 149] {
            assert_eq!(
                reader.get::<Random>(offset).unwrap().as_ref(),
                make_vec(offset, DIM).as_slice(),
                "vector {offset} mismatch after reload",
            );
        }
    }

    type CachedDiskCacheFs =
        common::universal_io::CachedFs<common::universal_io::DiskCacheFs<MmapFile>>;
    type DiskCacheReader = ReadOnlyChunkedVectors<f32, common::universal_io::DiskCache<MmapFile>>;

    /// A writer on a "remote" directory and a reader mirroring it through a
    /// disk cache behind `CachedFs`. The reader opens at 100 vectors, the
    /// listing snapshot is taken at 150, and the writer is at 200 by the time
    /// the reload runs: the status file reports 200, the listed chunk 150.
    fn status_newer_than_snapshot(
        dim: usize,
    ) -> (
        tempfile::TempDir,
        UpdateOnlyChunkedVectors<f32>,
        CachedDiskCacheFs,
        DiskCacheReader,
    ) {
        let tmp = Builder::new().prefix("chunked_race").tempdir().unwrap();
        let remote_root = tmp.path().join("remote");
        let local_root = tmp.path().join("local");
        let dir = remote_root.join("vectors");
        fs_err::create_dir_all(&dir).unwrap();
        fs_err::create_dir_all(&local_root).unwrap();

        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, &dir, dim).unwrap();
        append_range(&mut writer, 0, 0..100, dim);

        let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
            config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
            remote: Default::default(),
        })
        .unwrap();

        let mut cached_fs = CachedFs::new(cache_fs, &dir).unwrap();
        cached_fs.cache_file_info().unwrap();

        let reader = ReadOnlyChunkedVectors::open(
            &cached_fs,
            &dir,
            dim,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 100);

        append_range(&mut writer, 100, 100..150, dim);
        cached_fs.rotate_cache_file_info();
        cached_fs.cache_file_info().unwrap();
        append_range(&mut writer, 150, 150..200, dim);

        (tmp, writer, cached_fs, reader)
    }

    fn assert_vectors(reader: &DiskCacheReader, offsets: &[usize], dim: usize) {
        for &offset in offsets {
            assert_eq!(
                reader
                    .get::<Random>(offset)
                    .unwrap_or_else(|| panic!("vector should exist at offset {offset}"))
                    .as_ref(),
                make_vec(offset, dim).as_slice(),
                "vector {offset} mismatch after reload",
            );
        }
    }

    /// The slot-indexed reload sizes from the id tracker delta, which is capped
    /// at the same listing snapshot as the chunks, so a status file served
    /// newer than that snapshot cannot make the view claim vectors its chunk
    /// handles do not hold.
    #[test]
    fn live_reload_sizes_from_published_points_not_newer_status() {
        const DIM: usize = 32;
        let _scope = ambient::test_guard();
        let (_tmp, _writer, mut cached_fs, mut reader) = status_newer_than_snapshot(DIM);
        let empty = SortedSlice::new(&[]).unwrap();

        // The snapshot publishes up to 150.
        let futs = LiveReload::live_preload(&reader, &cached_fs).unwrap();
        futures::executor::block_on(futures::future::join(
            futures::future::join_all(futs),
            cached_fs.wait_all(),
        ));
        let new = published(100..150);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cached_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 150);
        assert_vectors(&reader, &[0, 99, 100, 149], DIM);

        // The next snapshot sees the rest.
        cached_fs.rotate_cache_file_info();
        cached_fs.cache_file_info().unwrap();
        let futs = LiveReload::live_preload(&reader, &cached_fs).unwrap();
        futures::executor::block_on(futures::future::join(
            futures::future::join_all(futs),
            cached_fs.wait_all(),
        ));
        let new = published(150..200);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cached_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 200);
        assert_vectors(&reader, &[149, 150, 199], DIM);
    }

    /// `open` caps the status file at the chunk lengths too.
    #[test]
    fn open_caps_newer_status_at_chunk_capacity() {
        const DIM: usize = 32;
        let tmp = Builder::new()
            .prefix("chunked_open_race")
            .tempdir()
            .unwrap();
        let remote_root = tmp.path().join("remote");
        let local_root = tmp.path().join("local");
        let dir = remote_root.join("vectors");
        fs_err::create_dir_all(&dir).unwrap();
        fs_err::create_dir_all(&local_root).unwrap();

        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, &dir, DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
            config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
            remote: Default::default(),
        })
        .unwrap();
        let mut cached_fs = CachedFs::new(cache_fs, &dir).unwrap();
        cached_fs.cache_file_info().unwrap();

        append_range(&mut writer, 100, 100..150, DIM);

        let reader =
            DiskCacheReader::open(&cached_fs, &dir, DIM, AdviceSetting::Global, Populate::No)
                .unwrap();

        assert_eq!(reader.len(), 100);
        assert_vectors(&reader, &[0, 99], DIM);
    }

    /// A published offset the chunks do not hold means the writer broke its
    /// ordering: the reload fails and the view keeps its previous state.
    #[test]
    fn live_reload_fails_when_published_points_exceed_chunks() {
        const DIM: usize = 32;
        let dir = Builder::new()
            .prefix("chunked_reload_short")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(100..150);
        let new = SortedSlice::new(&new).unwrap();
        assert!(reader.live_reload(&MmapFs, &empty, &new).is_err());

        assert_eq!(reader.len(), 100);
        assert_eq!(
            reader.get::<Random>(99).as_deref(),
            Some(make_vec(99, DIM).as_slice()),
        );
    }

    /// `live_reload` re-opens the last held chunk (the only one that can have
    /// gained vectors) and adopts chunk files created since the last load;
    /// fully-loaded earlier chunks are kept as-is.
    #[test]
    fn live_reload_adopts_only_new_chunks() {
        const DIM: usize = 32; // 4096 vectors per test chunk
        let dir = Builder::new()
            .prefix("chunked_reload_grow")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..4000, DIM);

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 4000);
        assert_eq!(reader.chunks.len(), 1);

        // Straddles two chunk boundaries: fills chunk 0, spans 1, starts 2.
        append_range(&mut writer, 4000, 4000..9000, DIM);

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(4000..9000);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&MmapFs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 9000);
        assert_eq!(reader.chunks.len(), 3, "two new chunk files adopted");

        // 4050 was appended into the already-open first chunk; 5000/8999 are new chunks.
        for offset in [3999, 4050, 5000, 8999] {
            assert_eq!(
                reader.get::<Random>(offset).unwrap().as_ref(),
                make_vec(offset, DIM).as_slice(),
            );
        }
    }

    /// A `live_reload` that fails mid-way (transient I/O error re-opening the
    /// last chunk) must leave the reader serving its pre-refresh state: the
    /// old chunk handle stays live, so no previously-readable vector vanishes.
    #[cfg(unix)]
    #[test]
    fn failed_live_reload_keeps_serving_pre_refresh_state() {
        use std::os::unix::fs::PermissionsExt;

        const DIM: usize = 32;
        let dir = Builder::new()
            .prefix("chunked_reload_err")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, dir.path(), DIM).unwrap();
        append_range(&mut writer, 0, 0..100, DIM);

        let mut reader = ReadOnlyChunkedVectors::<f32, MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.len(), 100);
        assert_eq!(
            reader.get::<Random>(99).unwrap().as_ref(),
            make_vec(99, DIM).as_slice(),
        );

        // Grow within the same chunk so the reload takes the slow path.
        append_range(&mut writer, 100, 100..150, DIM);

        // Inject a transient error: chunk 0 still exists but cannot be opened.
        let chunk_file = chunk_name(dir.path(), 0);
        fs_err::set_permissions(&chunk_file, std::fs::Permissions::from_mode(0o000)).unwrap();

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(100..150);
        let new = SortedSlice::new(&new).unwrap();
        let reloaded = reader.live_reload(&MmapFs, &empty, &new);

        // Restore before asserting, so a failure leaves the tempdir removable.
        fs_err::set_permissions(&chunk_file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            reloaded.is_err(),
            "reload must fail while chunk is unreadable"
        );

        // The failed reload must not have torn the pre-refresh state.
        assert_eq!(reader.len(), 100);
        assert_eq!(
            reader.get::<Random>(99).as_deref(),
            Some(make_vec(99, DIM).as_slice()),
            "vector 99 must survive a failed reload",
        );
    }

    /// Overwrite the vectors at `offsets` in the remote chunk file in place, keeping its
    /// length: a reader that still returns the original vectors served them from its mirror.
    fn scribble_remote(dir: &std::path::Path, offsets: std::ops::Range<usize>, dim: usize) {
        use std::io::{Seek, SeekFrom, Write};

        let vector_bytes = dim * size_of::<f32>();
        let mut file = fs_err::OpenOptions::new()
            .write(true)
            .open(chunk_name(dir, 0))
            .unwrap();
        file.seek(SeekFrom::Start((offsets.start * vector_bytes) as u64))
            .unwrap();
        file.write_all(&vec![0x7f; offsets.len() * vector_bytes])
            .unwrap();
    }

    /// A chunk the writer grew by appends keeps its handle across the reload: the blocks its
    /// mirror already held are not fetched again, and the appended vectors are fetched by the
    /// preload, so readers find them resident. The block that straddled the old tail is
    /// refreshed.
    #[test]
    fn live_reload_grows_appended_chunk_in_place() {
        const DIM: usize = 32; // 128 bytes per vector, 128 vectors per 16 KiB block
        let tmp = Builder::new().prefix("chunked_in_place").tempdir().unwrap();
        let remote_root = tmp.path().join("remote");
        let local_root = tmp.path().join("local");
        let dir = remote_root.join("vectors");
        fs_err::create_dir_all(&dir).unwrap();
        fs_err::create_dir_all(&local_root).unwrap();
        let _scope = ambient::test_guard();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, &dir, DIM).unwrap();
        append_range(&mut writer, 0, 0..1000, DIM);

        let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
            config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
            remote: Default::default(),
        })
        .unwrap();
        let mut cached_fs = CachedFs::new(cache_fs, &dir).unwrap();
        cached_fs.cache_file_info().unwrap();
        let mut reader =
            DiskCacheReader::open(&cached_fs, &dir, DIM, AdviceSetting::Global, Populate::No)
                .unwrap();

        // Fill the mirror, including the partial block the old tail ends in (896..1000).
        let all: Vec<usize> = (0..1000).collect();
        assert_vectors(&reader, &all, DIM);
        // From here on, only the mirror holds the original vectors of the full blocks.
        scribble_remote(&dir, 0..896, DIM);

        append_range(&mut writer, 1000, 1000..1500, DIM);
        cached_fs.rotate_cache_file_info();
        cached_fs.cache_file_info().unwrap();
        let futs = LiveReload::live_preload(&reader, &cached_fs).unwrap();
        futures::executor::block_on(futures::future::join(
            futures::future::join_all(futs),
            cached_fs.wait_all(),
        ));
        // From here on, only the preload's fetch holds the appended vectors.
        scribble_remote(&dir, 1024..1500, DIM);

        let empty = SortedSlice::new(&[]).unwrap();
        let new = published(1000..1500);
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&cached_fs, &empty, &new).unwrap();

        assert_eq!(reader.len(), 1500);
        let all: Vec<usize> = (0..1500).collect();
        assert_vectors(&reader, &all, DIM);
    }

    /// A disk-cached reader over a fresh update-only directory of 1000 vectors.
    fn disk_cached_reader(
        dim: usize,
    ) -> (
        tempfile::TempDir,
        std::path::PathBuf,
        UpdateOnlyChunkedVectors<f32>,
        CachedDiskCacheFs,
    ) {
        let tmp = Builder::new().prefix("chunked_layout").tempdir().unwrap();
        let remote_root = tmp.path().join("remote");
        let local_root = tmp.path().join("local");
        let dir = remote_root.join("vectors");
        fs_err::create_dir_all(&dir).unwrap();
        fs_err::create_dir_all(&local_root).unwrap();

        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, &dir, dim).unwrap();
        append_range(&mut writer, 0, 0..1000, dim);

        let cache_fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
            config: Arc::new(DiskCacheConfig::new(remote_root, local_root).unwrap()),
            remote: Default::default(),
        })
        .unwrap();
        let mut cached_fs = CachedFs::new(cache_fs, &dir).unwrap();
        cached_fs.cache_file_info().unwrap();
        (tmp, dir, writer, cached_fs)
    }

    /// Append `seeds`, take a new listing snapshot and run one preload and reload. Returns how
    /// many fetches the chunked vectors staged themselves.
    fn append_and_reload(
        writer: &mut UpdateOnlyChunkedVectors<f32>,
        cached_fs: &mut CachedDiskCacheFs,
        reader: &mut DiskCacheReader,
        seeds: std::ops::Range<usize>,
        dim: usize,
    ) -> usize {
        append_range(writer, seeds.start, seeds.clone(), dim);
        cached_fs.rotate_cache_file_info();
        cached_fs.cache_file_info().unwrap();
        let futs = LiveReload::live_preload(&*reader, &*cached_fs).unwrap();
        let staged = futs.len();
        futures::executor::block_on(futures::future::join(
            futures::future::join_all(futs),
            cached_fs.wait_all(),
        ));
        let empty = SortedSlice::new(&[]).unwrap();
        let new: Vec<PointOffsetType> = seeds.map(|seed| seed as PointOffsetType).collect();
        let new = SortedSlice::new(&new).unwrap();
        reader.live_reload(&*cached_fs, &empty, &new).unwrap();
        staged
    }

    /// A directory whose config records the preallocated layout, even if its chunks only grew,
    /// never has a chunk grown in place.
    #[test]
    fn live_reload_reopens_the_chunk_of_a_preallocated_layout() {
        const DIM: usize = 32;
        let _scope = ambient::test_guard();
        let (_tmp, dir, mut writer, mut cached_fs) = disk_cached_reader(DIM);
        // As a config written before the layout was recorded reads.
        ensure_config::<f32, _>(&MmapFs, &dir, DIM, ChunkLayout::Preallocated).unwrap();
        cached_fs.rotate_cache_file_info();
        cached_fs.cache_file_info().unwrap();
        let mut reader =
            DiskCacheReader::open(&cached_fs, &dir, DIM, AdviceSetting::Global, Populate::No)
                .unwrap();

        let staged = append_and_reload(&mut writer, &mut cached_fs, &mut reader, 1000..1500, DIM);

        assert_eq!(staged, 0, "a preallocated layout reopens the chunk");
        let all: Vec<usize> = (0..1500).collect();
        assert_vectors(&reader, &all, DIM);
    }

    /// Once a writer of the other layout takes the directory over, which rewrites its config, the
    /// reader stops growing chunks in place.
    #[test]
    fn live_reload_stops_growing_in_place_after_a_layout_takeover() {
        const DIM: usize = 32;
        let _scope = ambient::test_guard();
        let (_tmp, dir, mut writer, mut cached_fs) = disk_cached_reader(DIM);
        let mut reader =
            DiskCacheReader::open(&cached_fs, &dir, DIM, AdviceSetting::Global, Populate::No)
                .unwrap();

        let staged = append_and_reload(&mut writer, &mut cached_fs, &mut reader, 1000..1100, DIM);
        assert_eq!(staged, 1, "an append-only chunk grows in place");

        ensure_config::<f32, _>(&MmapFs, &dir, DIM, ChunkLayout::Preallocated).unwrap();
        for seeds in [1100..1200, 1200..1300] {
            let staged = append_and_reload(&mut writer, &mut cached_fs, &mut reader, seeds, DIM);
            assert_eq!(staged, 0, "the chunk is reopened after the takeover");
        }

        let all: Vec<usize> = (0..1300).collect();
        assert_vectors(&reader, &all, DIM);
    }

    /// An appendable segment is built by the preallocating writer and then opened by the
    /// update-only one, as serverless rolls them: a reader that loaded it before picks the new
    /// layout up at its next reload.
    #[test]
    fn live_reload_grows_in_place_once_the_update_only_writer_takes_over() {
        const DIM: usize = 32;
        let _scope = ambient::test_guard();
        let (_tmp, dir, writer, mut cached_fs) = disk_cached_reader(DIM);
        drop(writer);
        ensure_config::<f32, _>(&MmapFs, &dir, DIM, ChunkLayout::Preallocated).unwrap();
        cached_fs.rotate_cache_file_info();
        cached_fs.cache_file_info().unwrap();
        let mut reader =
            DiskCacheReader::open(&cached_fs, &dir, DIM, AdviceSetting::Global, Populate::No)
                .unwrap();

        // The update-only writer records its layout when it opens the directory.
        let mut writer = UpdateOnlyChunkedVectors::<f32>::open(&MmapFs, &dir, DIM).unwrap();
        let staged = append_and_reload(&mut writer, &mut cached_fs, &mut reader, 1000..1100, DIM);

        assert_eq!(staged, 1, "the append-only chunk grows in place");
        let all: Vec<usize> = (0..1100).collect();
        assert_vectors(&reader, &all, DIM);
    }
}
