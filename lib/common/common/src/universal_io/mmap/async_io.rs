//! Trivial async impls for the local mmap backend: local opens and reads
//! complete inline, so the returned futures are already resolved. They exist
//! so mmap-backed configurations satisfy async-bounded code — [`CachedFs`]
//! requires its inner filesystem to be [`UniversalReadFsAsync`], and mmap
//! files qualify as [`DiskCacheRemote`]s in tests.
//!
//! [`CachedFs`]: crate::universal_io::CachedFs
//! [`DiskCacheRemote`]: crate::universal_io::DiskCacheRemote

use std::future::ready;
use std::ops::Range;
use std::path::{Path, PathBuf};

use super::{MmapFile, MmapFs};
use crate::ext::aligned_vec::ACow;
use crate::generic_consts::AccessPattern;
use crate::universal_io::traits::read_from_via_read_bytes;
use crate::universal_io::{
    ListedFile, OpenOptions, UioResult, UniversalRead, UniversalReadAsync, UniversalReadFs,
    UniversalReadFsAsync, UniversalWriteFs, UniversalWriteFsAsync, local_file_ops,
};

impl UniversalReadFsAsync for MmapFs {
    fn open_async(
        &self,
        path: PathBuf,
        options: OpenOptions,
        extra: (),
    ) -> impl Future<Output = UioResult<MmapFile>> + '_ {
        ready(self.open(&path, options, extra))
    }

    fn list_files_async<'a>(
        &'a self,
        dir: &'a Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + use<'a> {
        ready(self.list_files(dir))
    }

    fn prefix_list_files_async<'a>(
        &'a self,
        prefix_path: &'a Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + use<'a> {
        ready(self.prefix_list_files(prefix_path))
    }

    fn select_files_async<'a, P: AsRef<Path> + Send + Sync>(
        &'a self,
        paths: &'a [P],
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + use<'a, P> {
        ready(local_file_ops::local_select_files(paths))
    }
}

impl UniversalReadAsync for MmapFile {
    fn read_bytes_async<P: AccessPattern>(
        &self,
        range: Range<u64>,
        access_pattern: P,
        align: usize,
    ) -> impl Future<Output = UioResult<ACow<'_>>> {
        ready(self.read_bytes(range, access_pattern, align))
    }
    fn read_from_into_async<Sink, I, W>(
        &self,
        from: u64,
        init: I,
        write: W,
    ) -> impl Future<Output = UioResult<Sink>> + Send
    where
        Sink: Send + 'static,
        I: FnOnce(u64) -> UioResult<Sink> + Send + 'static,
        W: FnMut(&mut Sink, u64, &[u8]) -> UioResult<()> + Send + 'static,
    {
        read_from_via_read_bytes(self, from, init, write)
    }

    fn populate_range_async(&self, _range: Range<u64>) -> impl Future<Output = UioResult<()>> {
        std::future::ready(Ok(()))
    }
}

/// Unlike the reads above, the writes are deferred to first poll, as
/// [`UniversalWriteFsAsync`] requires.
impl UniversalWriteFsAsync for MmapFs {
    async fn create_dir_async(&self, path: PathBuf) -> UioResult<()> {
        self.create_dir(&path)
    }

    async fn atomic_save_async(&self, path: PathBuf, bytes: Vec<u8>) -> UioResult<()> {
        self.atomic_save(&path, &bytes)
    }

    async fn remove_async(&self, path: PathBuf) -> UioResult<()> {
        self.remove(&path)
    }
}
