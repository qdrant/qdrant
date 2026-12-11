//! The async surface of the simple disk cache: async opens with async
//! prefill ([`UniversalReadFsAsync`] for [`DiskCacheFs`]) and async
//! miss-fetching reads ([`UniversalReadAsync`] for [`DiskCache`]). Both fetch
//! from the remote via [`UniversalReadAsync::read_bytes_async`], guaranteed
//! by the [`DiskCacheRemote`] bundle.

use std::ops::Range;
use std::path::{Path, PathBuf};

use tempfile::TempPath;

use super::file::{DiskCache, State};
use super::fs::{DiskCacheFs, PreparedMirror};
use super::local_state::LocalState;
use super::pipeline::{REMOTE_READ_ALIGNMENT, Source, pick_source, read_local};
use super::{DiskCacheRemote, missing_fetch};
use crate::ext::aligned_vec::ACow;
use crate::generic_consts::{AccessPattern, Sequential};
use crate::universal_io::traits::read_from_via_read_bytes;
use crate::universal_io::{
    ListedFile, OpenExtra, OpenOptions, Populate, UioResult, UniversalReadAsync,
    UniversalReadFsAsync,
};

impl<R> UniversalReadFsAsync for DiskCacheFs<R>
where
    R: DiskCacheRemote,
{
    async fn open_async(
        &self,
        path: PathBuf,
        options: OpenOptions,
        extra: Self::OpenExtra,
    ) -> UioResult<Self::File> {
        let populate = if crate::low_memory::low_memory_mode().skip_populate() {
            Populate::No
        } else {
            options.populate
        };

        let PreparedMirror {
            local_path,
            kept,
            reused,
        } = self.prepare_mirror(&path, &extra, options)?;

        let remote_extra = extra.remote_extra.clone().with_prevent_caching(true);

        let state = match populate {
            Populate::Auto | Populate::No => match extra.known_len {
                Some(len) => State::ready(
                    self.open_remote(&path, remote_extra.clone())?,
                    match reused {
                        Some(local) => local,
                        None => LocalState::new(&local_path, len, options)?,
                    },
                ),
                None => State::Uninit,
            },
            Populate::PreferBackground | Populate::Blocking => {
                let remote = self.open_remote(&path, remote_extra.clone())?;
                let local = if let (Some(local), Some(len)) = (reused, extra.known_len) {
                    // A reused mirror streams the tail from its first missing block, like a
                    // fresh one streams the whole file, and keeps the blocks it already has.
                    match local.first_unfetched_byte() {
                        Some(from) => {
                            let ReusedMirror(local) = remote
                                .read_from_into_async(
                                    from,
                                    move |remote_len| {
                                        if remote_len != len {
                                            return Err(std::io::Error::other(format!(
                                                "remote length {remote_len} differs from the kept mirror's {len}"
                                            ))
                                            .into());
                                        }
                                        Ok(ReusedMirror(local))
                                    },
                                    |mirror, offset, bytes| mirror.0.write_unfetched_at(offset, bytes),
                                )
                                .await?;
                            local
                        }
                        None => local,
                    }
                } else if extra.known_len == Some(0) {
                    LocalState::new(&local_path, 0, options)?
                } else {
                    // The mirror is created at the length of the file as read, which differs
                    // from `known_len` when the file was replaced since it was observed.
                    let mirror_path = local_path.clone();
                    let MirrorWriter(local, mut file) = remote
                        .read_from_into_async(
                            0,
                            move |len| {
                                let file = TempPath::try_from_path(mirror_path)?;
                                Ok(MirrorWriter(LocalState::new(&file, len, options)?, file))
                            },
                            |mirror, offset, bytes| mirror.0.write_at(offset, bytes),
                        )
                        .await?;
                    // The `DiskCache` removes the mirror from here on.
                    file.disable_cleanup(true);
                    local
                };
                local.mark_fully_fetched();
                State::ready(remote, local)
            }
            Populate::Partial(read_range) => {
                let remote = self.open_remote(&path, remote_extra.clone())?;
                let file_len = match extra.known_len {
                    Some(len) => len,
                    None => remote.len::<u8>()?,
                };
                let byte_range = read_range.into_byte_range::<u8>();
                let fetched = match missing_fetch(reused.as_ref(), byte_range, file_len) {
                    Some((block_range, fetch_range)) => {
                        let content = remote
                            .read_bytes_async(fetch_range, Sequential, REMOTE_READ_ALIGNMENT)
                            .await?;
                        Some((block_range, content))
                    }
                    None => None,
                };
                // Created only once the fetch succeeded, so a failed open leaves no mirror.
                let local = match reused {
                    Some(local) => local,
                    None => LocalState::new(&local_path, file_len, options)?,
                };
                if let Some((block_range, content)) = fetched {
                    unsafe { local.write_mmap_bytes(&content, block_range) };
                }
                State::ready(remote, local)
            }
        };

        Ok(DiskCache::new(
            self,
            remote_extra,
            path,
            local_path,
            options,
            state,
            extra.known_etag,
            kept,
        ))
    }

    async fn list_files_async(&self, dir: &Path) -> UioResult<Vec<ListedFile>> {
        self.remote_fs.list_files_async(dir).await
    }

    async fn prefix_list_files_async(&self, prefix_path: &Path) -> UioResult<Vec<ListedFile>> {
        self.remote_fs.prefix_list_files_async(prefix_path).await
    }

    async fn select_files_async<P: AsRef<Path> + Send + Sync>(
        &self,
        paths: &[P],
    ) -> UioResult<Vec<ListedFile>> {
        self.remote_fs.select_files_async(paths).await
    }
}

/// Fills a fresh mirror from a whole-file read, owning it until the read completes. Dropped
/// before that, on a failed or abandoned read, it removes the mirror file. The fields drop in
/// order, so the mirror is unmapped before its file is removed, as Windows requires.
struct MirrorWriter(LocalState, TempPath);

/// Fills the blocks a reused mirror lacks from a tail read.
struct ReusedMirror(LocalState);

impl<R> UniversalReadAsync for DiskCache<R>
where
    R: DiskCacheRemote,
{
    async fn read_bytes_async<P: AccessPattern>(
        &self,
        range: Range<u64>,
        access_pattern: P,
        _align: usize,
    ) -> UioResult<ACow<'_>> {
        self.ensure_local_async(range.clone(), access_pattern)
            .await?;
        // SAFETY: `ensure_local_async` made `range` local.
        let bytes = unsafe { read_local::<R>(self, range, P::IS_SEQUENTIAL)? };
        Ok(ACow::Borrowed(bytes))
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

    async fn populate_range_async(&self, range: Range<u64>) -> UioResult<()> {
        // Fetch will mirror the block locally.
        self.ensure_local_async(range, Sequential).await
    }
}

impl<R: DiskCacheRemote> DiskCache<R> {
    /// Fetch the blocks covering `range` into the local mirror, unless already there.
    async fn ensure_local_async<P: AccessPattern>(
        &self,
        range: Range<u64>,
        access_pattern: P,
    ) -> UioResult<()> {
        // warn: first-touch init (`state()`) still does blocking I/O; only the
        // block fetch itself is async.
        //
        // TODO(uio): This is a targeted use of async, but maybe later we'd want
        // a proper async pipeline
        let state = self.state()?;
        match pick_source::<P>(state.local, range)? {
            Source::Local {
                range: _,
                is_sequential: _,
            } => Ok(()),
            Source::Remote {
                blocks_range,
                blocks_byte_range,
            } => {
                let bytes = state
                    .remote
                    .read_bytes_async(blocks_byte_range, access_pattern, REMOTE_READ_ALIGNMENT)
                    .await?;
                // SAFETY: `bytes` is the remote content of `blocks_range`
                // (clamped to EOF), which covers `range`.
                unsafe { state.local.write_mmap_bytes(&bytes, blocks_range) };
                Ok(())
            }
        }
    }
}
