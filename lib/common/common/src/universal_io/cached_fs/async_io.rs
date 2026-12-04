//! The [`UniversalReadFsAsync`] impl for [`CachedFs`]: prefetch-pool-aware
//! async opens, delegating to the inner filesystem's `open_async`.

use std::path::{Path, PathBuf};

use super::{CachedFs, ScheduledFile};
use crate::universal_io::{
    ListedFile, OpenExtra, OpenOptions, UioResult, UniversalIoError, UniversalReadFsAsync,
};

impl<Fs: UniversalReadFsAsync> UniversalReadFsAsync for CachedFs<Fs> {
    async fn open_async(
        &self,
        path: PathBuf,
        options: OpenOptions,
        extra: Self::OpenExtra,
    ) -> UioResult<Self::File> {
        if options.writeable {
            return Err(UniversalIoError::Uninitialized {
                description:
                    "CachedReadFs only supports read-only files, writeable option is not allowed"
                        .to_string(),
            });
        }

        let scheduled_file = self.files_prefetched.lock().remove(&path);
        if let Some(file) = scheduled_file {
            return match file {
                ScheduledFile::Future(future) => future.await,
                ScheduledFile::Ready(result) => result,
                ScheduledFile::Unchanged => Err(UniversalIoError::UnchangedOpen {
                    since: self.file_info(&path).and_then(|info| info.last_modified),
                    path,
                }),
            };
        }

        // With a snapshot, unlisted paths fail locally — probing for
        // optional files never reaches the inner filesystem.
        if let Some(files_info) = &self.files_info
            && !files_info.contains_key(&path)
        {
            return Err(UniversalIoError::NotFound { path });
        }

        // The path was never scheduled for prefetch. If a snapshot was taken it
        // still carries the file's size and etag, so thread them into the open as a known
        // length and etag — this lets the backend skip a remote `len`/HEAD round-trip
        // (e.g. `DiskCacheFs` opens straight into `State::Ready`). Without a
        // snapshot this is a plain cache-bypass open.
        let extra = match self.file_info(&path) {
            Some(info) => extra
                .with_known_len(info.size)
                .with_known_etag(info.etag.clone()),
            None => extra,
        };
        self.fs.open_async(path, options, extra).await
    }

    async fn list_files_async(&self, dir: &Path) -> UioResult<Vec<ListedFile>> {
        match &self.files_info {
            Some(_) => Ok(self.cached_list_files(dir)),
            None => self.fs.list_files_async(dir).await,
        }
    }

    async fn prefix_list_files_async(&self, prefix_path: &Path) -> UioResult<Vec<ListedFile>> {
        match &self.files_info {
            Some(_) => Ok(self.cached_prefix_list_files(prefix_path)),
            None => self.fs.prefix_list_files_async(prefix_path).await,
        }
    }

    async fn select_files_async<P: AsRef<Path> + Send + Sync>(
        &self,
        paths: &[P],
    ) -> UioResult<Vec<ListedFile>> {
        match &self.files_info {
            Some(_) => Ok(self.cached_select_files(paths)),
            None => self.fs.select_files_async(paths).await,
        }
    }
}
