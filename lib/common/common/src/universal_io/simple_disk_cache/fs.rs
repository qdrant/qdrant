use std::fmt::Debug;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rand::RngExt as _;

use super::config::{DiskCacheConfig, MirrorMode};
use super::file::{DiskCache, KeptMirror, State};
use super::meta::MirrorMeta;
use super::pipeline::REMOTE_READ_ALIGNMENT;
use super::{BlockSize, DiskCacheRemote, meta};
use crate::generic_consts::Sequential;
use crate::universal_io::simple_disk_cache::REMOTE_OPEN_OPTIONS;
use crate::universal_io::simple_disk_cache::local_state::LocalState;
use crate::universal_io::{
    CacheBlockSize, ListedFile, OpenExtra, OpenOptions, OwnedPipeline, Populate, UioResult,
    UniversalIoError, UniversalRead, UniversalReadFs,
};

/// Construction context for [`DiskCacheFs`]: carries the
/// remote/local-mirror layout config alongside the remote filesystem's own
/// construction context. Always constructed explicitly — there is no
/// global / default lookup.
pub struct DiskCacheFsContext<C> {
    pub config: Arc<DiskCacheConfig>,
    pub remote: C,
}

#[derive(Default, Debug)]
pub struct DiskCacheFsOpenExtra<RemoteExtra: OpenExtra> {
    /// Extra options passed to the remote
    pub(super) remote_extra: RemoteExtra,
    /// The length of the file, if known
    pub(super) known_len: Option<u64>,
    /// Entity tag of the remote object, if known
    pub(super) known_etag: Option<String>,
    /// Block size of the local mirror
    pub(super) block_size: CacheBlockSize,
}

impl<RemoteExtra: OpenExtra> OpenExtra for DiskCacheFsOpenExtra<RemoteExtra> {
    fn with_prevent_caching(self, _prevent_caching: bool) -> Self {
        self
    }

    fn with_known_len(self, known_len: u64) -> Self {
        Self {
            remote_extra: self.remote_extra,
            known_len: Some(known_len),
            known_etag: self.known_etag,
            block_size: self.block_size,
        }
    }

    fn with_known_etag(self, known_etag: Option<String>) -> Self {
        Self {
            remote_extra: self.remote_extra,
            known_len: self.known_len,
            known_etag,
            block_size: self.block_size,
        }
    }

    fn with_cache_block_size(self, block_size: CacheBlockSize) -> Self {
        Self {
            remote_extra: self.remote_extra,
            known_len: self.known_len,
            known_etag: self.known_etag,
            block_size,
        }
    }
}

/// Filesystem handle for the simple disk cache. Carries the remote-side
/// filesystem used to fetch missing blocks plus the shared
/// [`DiskCacheConfig`] that maps remote paths to local mirror paths.
///
/// `DiskCacheFs` is parameterized by the remote *file* type `R`; the
/// underlying remote filesystem is `R::Fs`. This indirection lets the
/// `UniversalRead::Fs = DiskCacheFs<R>` constraint on
/// [`DiskCache<R>`] line up without an extra generic parameter on the
/// file type.
pub struct DiskCacheFs<R>
where
    R: UniversalRead,
{
    pub(super) config: Arc<DiskCacheConfig>,
    pub(super) remote_fs: R::Fs,
}

impl<R> Clone for DiskCacheFs<R>
where
    R: UniversalRead,
    R::Fs: Clone,
{
    fn clone(&self) -> Self {
        let Self { config, remote_fs } = self;
        Self {
            config: config.clone(),
            remote_fs: remote_fs.clone(),
        }
    }
}

impl<R> Debug for DiskCacheFs<R>
where
    R: UniversalRead,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { config, remote_fs } = self;
        f.debug_struct("DiskCacheFs")
            .field("config", config)
            .field("remote_fs", remote_fs)
            .finish()
    }
}

impl<R: UniversalRead> DiskCacheFs<R> {
    /// Wrap an already-built remote filesystem handle. The config-driven
    /// path is [`UniversalReadFs::from_context`].
    pub fn new(config: Arc<DiskCacheConfig>, remote_fs: R::Fs) -> Self {
        Self { config, remote_fs }
    }

    /// The remote filesystem missing blocks are fetched from.
    pub fn remote_fs(&self) -> &R::Fs {
        &self.remote_fs
    }

    pub(super) fn open_remote(
        &self,
        path: impl AsRef<Path>,
        extra: <R::Fs as UniversalReadFs>::OpenExtra,
    ) -> UioResult<R> {
        self.remote_fs
            .open(path.as_ref(), REMOTE_OPEN_OPTIONS, extra)
    }
}

/// Where an open mirrors its file, and what a previous instance left there.
pub(super) struct PreparedMirror {
    pub local_path: PathBuf,
    pub kept: Option<KeptMirror>,
    /// The blocks of a [`MirrorMode::Persistent`] mirror whose meta matches the
    /// remote's etag and length.
    pub reused: Option<LocalState>,
}

impl<R: UniversalRead> DiskCacheFs<R> {
    pub(super) fn prepare_mirror<E: OpenExtra>(
        &self,
        path: &Path,
        extra: &DiskCacheFsOpenExtra<E>,
        options: OpenOptions,
    ) -> UioResult<PreparedMirror> {
        let base = self.config.local_path_for(path)?;
        let fresh = |kept| PreparedMirror {
            local_path: unique_local_path(&base),
            kept,
            reused: None,
        };
        match self.config.mirror_mode() {
            MirrorMode::PerOpen => return Ok(fresh(None)),
            MirrorMode::Persistent => {}
        }
        let kept = Some(KeptMirror::new(base.clone(), extra.known_etag.clone()));

        // A second live instance finds no meta, since the first one has not
        // dropped yet, and gets a fresh mirror like any other open.
        let meta = match meta::take(&base) {
            Ok(Some(meta)) => meta,
            Ok(None) => return Ok(fresh(kept)),
            Err(err) => {
                log::warn!("Cannot take the meta of {}: {err}", base.display());
                return Ok(fresh(kept));
            }
        };
        let MirrorMeta {
            mirror,
            etag: meta_etag,
            len: meta_len,
            block_size: meta_block_size,
            fetched,
        } = meta;

        let block_size = BlockSize::from(extra.block_size);
        let reused = match (extra.known_len, &extra.known_etag) {
            (Some(len), Some(etag))
                if meta_len == len
                    && meta_etag == *etag
                    && meta_block_size == block_size.bytes() =>
            {
                LocalState::reuse(&mirror, len, fetched, options, block_size)?
            }
            (Some(_) | None, Some(_) | None) => None,
        };
        match reused {
            Some(reused) => Ok(PreparedMirror {
                local_path: mirror,
                kept,
                reused: Some(reused),
            }),
            None => {
                // The taken meta made this open the owner of a mirror it cannot use.
                let _ = fs_err::remove_file(&mirror);
                Ok(fresh(kept))
            }
        }
    }
}

/// Schedule the blocks of `byte_range` that `reused` lacks; a fresh mirror lacks them all.
fn prefill_missing<R: DiskCacheRemote>(
    remote: R,
    reused: Option<LocalState>,
    byte_range: Range<u64>,
    file_len: u64,
    local_path: &Path,
    options: OpenOptions,
    block_size: BlockSize,
) -> UioResult<State<R>> {
    match (
        block_size.missing_fetch(reused.as_ref(), byte_range, file_len),
        reused,
    ) {
        (Some((blocks_range, byte_range)), local) => {
            let mut pipeline = OwnedPipeline::new(remote)?;

            // FIXME: check `can_schedule` in a loop first
            pipeline.schedule::<Sequential>(blocks_range, byte_range, REMOTE_READ_ALIGNMENT)?;

            Ok(State::PartialPrefill {
                pipeline,
                len: file_len,
                local,
            })
        }
        (None, Some(local)) => Ok(State::ready(remote, local)),
        // empty byte range, just initialize with length.
        (None, None) => {
            let local = LocalState::new(local_path, file_len, options, block_size)?;
            Ok(State::ready(remote, local))
        }
    }
}

// Deliberately no `UniversalWriteFs` impl: the disk cache is strictly
// read-only, at the filesystem level as much as at the file level (see the
// `assert_not_impl_any!` on `DiskCache`). Mutations — creating, removing and
// appending to files — go straight to the backing storage, whose handle the
// caller holds anyway to build this one.

/// Length of the random name [`unique_local_path`] appends to a mirror base.
const MIRROR_SUFFIX_LEN: usize = 8;
const MIRROR_SUFFIX_CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";

/// A random mirror name, unique across opens and across process restarts, so a
/// fresh mirror never truncates one a meta still names.
pub(super) fn random_suffix() -> String {
    let mut rng = rand::rng();
    (0..MIRROR_SUFFIX_LEN)
        .map(|_| char::from(MIRROR_SUFFIX_CHARS[rng.random_range(0..MIRROR_SUFFIX_CHARS.len())]))
        .collect()
}

/// Whether `suffix` is a name [`random_suffix`] could have made.
pub(super) fn is_random_suffix(suffix: &str) -> bool {
    suffix.len() == MIRROR_SUFFIX_LEN && suffix.bytes().all(|b| MIRROR_SUFFIX_CHARS.contains(&b))
}

/// Make the mirror path unique per open, `<base>.<random>`, so
/// concurrently-alive [`DiskCache`] instances for the same remote path never
/// share (and truncate) each other's local mirror. This lets callers refresh a
/// file by opening a fresh handle while the old one is still alive.
///
/// A mirror is truncated when its [`LocalState`] materializes, and removed when
/// its `DiskCache` is dropped unless a [`MirrorMode::Persistent`] meta names it.
pub(super) fn unique_local_path(base: &Path) -> PathBuf {
    loop {
        let mut path = base.to_path_buf();
        path.as_mut_os_string()
            .push(format!(".{}", random_suffix()));
        // Best effort: a name is only taken for real once its mirror materializes.
        if !fs_err::exists(&path).unwrap_or(false) {
            return path;
        }
    }
}

impl<R> UniversalReadFs for DiskCacheFs<R>
where
    R: DiskCacheRemote,
{
    type File = DiskCache<R>;
    type OpenExtra = DiskCacheFsOpenExtra<<R::Fs as UniversalReadFs>::OpenExtra>;
    type ContextConfig = DiskCacheFsContext<<R::Fs as UniversalReadFs>::ContextConfig>;

    fn from_context(ctx: Self::ContextConfig) -> UioResult<Self> {
        let DiskCacheFsContext { config, remote } = ctx;
        Ok(Self {
            config,
            remote_fs: R::Fs::from_context(remote)?,
        })
    }

    fn list_files(&self, dir: &Path) -> UioResult<Vec<ListedFile>> {
        self.remote_fs.list_files(dir)
    }

    fn prefix_list_files(&self, prefix_path: &Path) -> UioResult<Vec<ListedFile>> {
        self.remote_fs.prefix_list_files(prefix_path)
    }

    fn exists(&self, path: &Path) -> UioResult<bool> {
        self.remote_fs.exists(path)
    }

    fn open(
        &self,
        path: impl AsRef<Path>,
        options: OpenOptions,
        extra: Self::OpenExtra,
    ) -> UioResult<DiskCache<R>> {
        // The cache is strictly read-only: appends (and any other writes)
        // must go directly to the backing storage, not through the cache.
        if options.writeable {
            return Err(UniversalIoError::Uninitialized {
                description:
                    "DiskCache only supports immutable files, writeable option is not allowed"
                        .to_string(),
            });
        }

        let PreparedMirror {
            local_path,
            kept,
            reused,
        } = self.prepare_mirror(path.as_ref(), &extra, options)?;
        let block_size = BlockSize::from(extra.block_size);
        let remote_extra = extra.remote_extra.with_prevent_caching(true);

        let populate = if crate::low_memory::low_memory_mode().skip_populate() {
            Populate::No
        } else {
            options.populate
        };

        let state = match (extra.known_len, populate) {
            (None, Populate::Auto | Populate::No) => State::Uninit,
            // We know file length, initialize local state.
            (Some(len), Populate::Auto | Populate::No) => {
                let remote = self.open_remote(path.as_ref(), remote_extra.clone())?;

                let local = match reused {
                    Some(local) => local,
                    None => LocalState::new(&local_path, len, options, block_size)?,
                };

                State::ready(remote, local)
            }
            (Some(len), Populate::Blocking | Populate::PreferBackground) if reused.is_some() => {
                let remote = self.open_remote(path.as_ref(), remote_extra.clone())?;
                prefill_missing(
                    remote,
                    reused,
                    0..len,
                    len,
                    &local_path,
                    options,
                    block_size,
                )?
            }
            // Even if we know length, we don't need it to do `schedule_whole`.
            (None | Some(_), Populate::Blocking | Populate::PreferBackground) => {
                let remote = self.open_remote(path.as_ref(), remote_extra.clone())?;
                let mut pipeline = OwnedPipeline::new(remote)?;

                // FIXME: check `can_schedule` in a loop first
                pipeline.schedule_whole((), 0)?;

                State::OpenPrefill { pipeline }
            }
            // Special case of no known length and empty range. Don't initialize.
            (None, Populate::Partial(range)) if range.into_byte_range::<u8>().is_empty() => {
                State::Uninit
            }
            // Schedule a partial block-aligned read.
            (known_len, Populate::Partial(range)) => {
                let remote = self.open_remote(path.as_ref(), remote_extra.clone())?;

                // `Partial` must create the local file, so we need the length up front.
                let file_len = match known_len {
                    Some(len) => len,
                    None => remote.len::<u8>()?,
                };

                let requested_byte_range = range.into_byte_range::<u8>();
                prefill_missing(
                    remote,
                    reused,
                    requested_byte_range,
                    file_len,
                    &local_path,
                    options,
                    block_size,
                )?
            }
        };

        let cache = DiskCache::new(
            self,
            remote_extra,
            path.as_ref(),
            local_path,
            options,
            state,
            extra.known_etag,
            kept,
            block_size,
        );

        if matches!(populate, Populate::Blocking) {
            // Force the prefill to resolve before returning.
            cache.state()?;
        }

        Ok(cache)
    }
}
