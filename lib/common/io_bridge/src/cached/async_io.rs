//! The async surface of the append-caching blob handle: both halves (the
//! disk-cache mirror and the raw remote) are opened/read through their own
//! async impls.

use std::ops::Range;
use std::path::{Path, PathBuf};

use common::ext::aligned_vec::ACow;
use common::generic_consts::AccessPattern;
use common::universal_io::{
    ListedFile, OpenOptions, UioResult, UniversalReadAsync, UniversalReadFsAsync,
    UniversalWriteFsAsync,
};

use super::CachedBlobFile;
use super::fs::CachedBlobFs;
use crate::write::AsyncAppend;

impl<A: AsyncAppend + Clone> UniversalReadFsAsync for CachedBlobFs<A>
where
    A::Config: Clone,
{
    async fn open_async(
        &self,
        path: PathBuf,
        options: OpenOptions,
        extra: Self::OpenExtra,
    ) -> UioResult<Self::File> {
        let mut cache_options = options;
        cache_options.writeable = false;

        let cache = self
            .cache_fs
            .open_async(path.clone(), cache_options, extra)
            .await?;

        let remote = self.blob_fs.open_async(path, options, ()).await?;

        Ok(CachedBlobFile::new(cache, remote, options.writeable))
    }

    fn list_files_async<'a>(
        &'a self,
        dir: &'a Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + use<'a, A> {
        // The remote is the source of truth; mirrors are ephemeral.
        self.blob_fs.list_files_async(dir)
    }

    fn prefix_list_files_async<'a>(
        &'a self,
        prefix_path: &'a Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + use<'a, A> {
        // The remote is the source of truth; mirrors are ephemeral.
        self.blob_fs.prefix_list_files_async(prefix_path)
    }

    fn select_files_async<'a, P: AsRef<Path> + Send + Sync>(
        &'a self,
        paths: &'a [P],
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + use<'a, A, P> {
        self.blob_fs.select_files_async(paths)
    }
}

impl<A: AsyncAppend + Clone> UniversalReadAsync for CachedBlobFile<A>
where
    A::Config: Clone,
{
    fn read_bytes_async<P: AccessPattern>(
        &self,
        range: Range<u64>,
        access_pattern: P,
        align: usize,
    ) -> impl Future<Output = UioResult<ACow<'_>>> {
        self.cache.read_bytes_async(range, access_pattern, align)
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
        self.cache.read_from_into_async(from, init, write)
    }

    #[inline]
    fn populate_range_async(&self, range: Range<u64>) -> impl Future<Output = UioResult<()>> {
        self.cache.populate_range_async(range)
    }
}

impl<A: AsyncAppend + Clone> UniversalWriteFsAsync for CachedBlobFs<A>
where
    A::Config: Clone,
{
    fn create_dir_async(&self, _path: PathBuf) -> impl Future<Output = UioResult<()>> + Send + '_ {
        // No materialized directories.
        std::future::ready(Ok(()))
    }

    fn atomic_save_async(
        &self,
        path: PathBuf,
        bytes: Vec<u8>,
    ) -> impl Future<Output = UioResult<()>> + Send + '_ {
        self.blob_fs.save_async(path, bytes)
    }

    fn remove_async(&self, path: PathBuf) -> impl Future<Output = UioResult<()>> + Send + '_ {
        self.blob_fs.remove_async(path)
    }
}
