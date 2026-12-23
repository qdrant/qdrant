//! Local files read as an object store, with the requests accounted per file.

use std::collections::BTreeMap;
use std::io::{Read as _, Seek as _, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use bytes::Bytes;
use common::ambient::AmbientContext;
use common::ambient::hw::HwMetric;
use common::universal_io::{
    DiskCache, DiskCacheConfig, DiskCacheFs, ListedFile, MmapFs, UioResult, UniversalIoError,
    UniversalKind, UniversalReadFs as _,
};
use fs_err as fs;
use futures::stream::{BoxStream, StreamExt as _};
use io_bridge::{AsyncRead, BlobFile, BlobFs, BridgeRuntime, OffsetByteStream, RemoteIoStats};
use segment::fixtures::cold_fs_fixtures::RemoteIoCost;
use tempfile::TempDir;

/// Requests to one file (or directory) since the last [`take_file_io`].
#[derive(Clone, Copy, Debug, Default)]
pub struct FileIo {
    /// Ranged or whole reads.
    pub reads: u64,
    /// Bytes those reads returned.
    pub bytes: u64,
    /// Listings, existence and length probes.
    pub probes: u64,
}

static FILE_IO: LazyLock<Mutex<BTreeMap<PathBuf, FileIo>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

fn note(path: &Path, update: impl FnOnce(&mut FileIo)) {
    update(
        FILE_IO
            .lock()
            .unwrap()
            .entry(path.to_path_buf())
            .or_default(),
    );
}

/// The requests per path since the last call, and a reset.
pub fn take_file_io() -> BTreeMap<PathBuf, FileIo> {
    std::mem::take(&mut *FILE_IO.lock().unwrap())
}

/// Local files behind `BlobFile`, like `io_bridge::LocalSource`, which also notes every
/// request under its path.
#[derive(Clone)]
pub struct TracedSource;

impl AsyncRead for TracedSource {
    type Config = ();

    fn open(_config: &()) -> UioResult<Self> {
        Ok(Self)
    }

    fn list_files(
        &self,
        dir: &Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + 'static {
        note(dir, |io| io.probes += 1);
        std::future::ready(MmapFs.list_files(dir))
    }

    fn prefix_list_files(
        &self,
        prefix: &Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + 'static {
        note(prefix, |io| io.probes += 1);
        std::future::ready(MmapFs.prefix_list_files(prefix))
    }

    fn exists(&self, path: &Path) -> impl Future<Output = UioResult<bool>> + Send + 'static {
        note(path, |io| io.probes += 1);
        std::future::ready(MmapFs.exists(path))
    }

    fn read_range(
        &self,
        path: &Path,
        range: Range<u64>,
    ) -> impl Future<Output = UioResult<BoxStream<'static, UioResult<Bytes>>>> + Send + 'static
    {
        let bytes = read_local(path, range).map(|(_, bytes)| bytes);
        std::future::ready(bytes.map(|bytes| futures::stream::iter([Ok(bytes)]).boxed()))
    }

    fn read_from(
        &self,
        path: &Path,
        from: u64,
    ) -> impl Future<Output = UioResult<(u64, OffsetByteStream)>> + Send + 'static {
        let tail = read_local(path, from..u64::MAX)
            .map(|(total, tail)| (total, futures::stream::iter([Ok((0, tail))]).boxed()));
        std::future::ready(tail)
    }

    fn len(&self, path: &Path) -> impl Future<Output = UioResult<u64>> + Send + 'static {
        note(path, |io| io.probes += 1);
        let len = fs::metadata(path)
            .map(|meta| meta.len())
            .map_err(|err| UniversalIoError::extract_not_found(err, path));
        std::future::ready(len)
    }

    fn kind() -> UniversalKind {
        UniversalKind::S3
    }
}

/// File length and `range` clamped to it, as an object store serves a ranged GET.
fn read_local(path: &Path, range: Range<u64>) -> UioResult<(u64, Bytes)> {
    let read = || {
        let mut file = fs::File::open(path)?;
        let total = file.metadata()?.len();
        let mut buf = vec![0; range.end.min(total).saturating_sub(range.start) as usize];
        file.seek(SeekFrom::Start(range.start))?;
        file.read_exact(&mut buf)?;
        Ok((total, Bytes::from(buf)))
    };
    let result = read().map_err(|err| UniversalIoError::extract_not_found(err, path));
    match &result {
        Ok((_, bytes)) => note(path, |io| {
            io.reads += 1;
            io.bytes += bytes.len() as u64;
        }),
        Err(_) => note(path, |io| io.probes += 1),
    }
    result
}

pub type RemoteFile = BlobFile<TracedSource>;
pub type ColdFile = DiskCache<RemoteFile>;

/// The remote without a cache: every read is a request.
pub fn remote_fs() -> (BlobFs<TracedSource>, RemoteIoStats) {
    let stats = RemoteIoStats::default();
    let fs = BlobFs::new(TracedSource, BridgeRuntime::global()).with_stats(stats.clone());
    (fs, stats)
}

/// The remote through a fresh, empty local disk cache.
pub struct ColdEnv {
    pub fs: DiskCacheFs<RemoteFile>,
    pub stats: RemoteIoStats,
    _cache_dir: TempDir,
}

impl ColdEnv {
    pub fn new(remote_root: &Path) -> Self {
        let cache_dir = tempfile::Builder::new()
            .prefix("cold_cache")
            .tempdir()
            .unwrap();
        let config =
            DiskCacheConfig::new(remote_root.to_path_buf(), cache_dir.path().to_path_buf())
                .unwrap();
        let (blob_fs, stats) = remote_fs();
        Self {
            fs: DiskCacheFs::new(Arc::new(config), blob_fs),
            stats,
            _cache_dir: cache_dir,
        }
    }
}

/// Runs `f` on this thread, with the remote IO it caused.
pub fn measure<T>(stats: &RemoteIoStats, f: impl FnOnce() -> T) -> (T, RemoteIoCost) {
    let ctx = AmbientContext::new();
    let before = stats.snapshot();
    let result = ctx.measure(f);
    let cost = RemoteIoCost {
        rounds: ctx.hw_data()[HwMetric::RemoteIoRounds],
        requests: stats.snapshot().delta_since(&before),
    };
    (result, cost)
}
