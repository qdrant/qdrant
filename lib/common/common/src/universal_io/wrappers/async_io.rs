//! Conditional async impls for the read-only wrapper: `ReadOnly<S>` /
//! `ReadOnlyFs<F>` are async-capable exactly when the wrapped backend is.

use std::ops::Range;
use std::path::{Path, PathBuf};

use super::read_only::{ReadOnly, ReadOnlyFs};
use crate::ext::aligned_vec::ACow;
use crate::generic_consts::AccessPattern;
use crate::universal_io::{
    ListedFile, OpenOptions, UioResult, UniversalReadAsync, UniversalReadFsAsync,
};

impl<F: UniversalReadFsAsync> UniversalReadFsAsync for ReadOnlyFs<F> {
    async fn open_async(
        &self,
        path: PathBuf,
        options: OpenOptions,
        extra: Self::OpenExtra,
    ) -> UioResult<Self::File> {
        debug_assert!(!options.writeable);
        Ok(ReadOnly(self.0.open_async(path, options, extra).await?))
    }

    async fn list_files_async(&self, dir: &Path) -> UioResult<Vec<ListedFile>> {
        self.0.list_files_async(dir).await
    }

    async fn prefix_list_files_async(&self, prefix_path: &Path) -> UioResult<Vec<ListedFile>> {
        self.0.prefix_list_files_async(prefix_path).await
    }

    async fn select_files_async<P: AsRef<Path> + Send + Sync>(
        &self,
        paths: &[P],
    ) -> UioResult<Vec<ListedFile>> {
        self.0.select_files_async(paths).await
    }
}

impl<S> UniversalReadAsync for ReadOnly<S>
where
    S: UniversalReadAsync,
{
    #[inline]
    fn read_bytes_async<P: AccessPattern>(
        &self,
        range: Range<u64>,
        access_pattern: P,
        align: usize,
    ) -> impl Future<Output = UioResult<ACow<'_>>> {
        self.0.read_bytes_async(range, access_pattern, align)
    }

    #[inline]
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
        self.0.read_from_into_async(from, init, write)
    }

    #[inline]
    fn populate_range_async(&self, range: Range<u64>) -> impl Future<Output = UioResult<()>> {
        self.0.populate_range_async(range)
    }
}
