//! Files read as from an object store, through a disk cache: the cold
//! read-only setup, with local files as the remote.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use common::ambient::AmbientContext;
use common::ambient::hw::HwMetric;
use common::universal_io::{DiskCache, DiskCacheConfig, DiskCacheFs};
use io_bridge::{
    BlobFile, BlobFs, BridgeRuntime, LocalSource, RemoteIoStats, RemoteIoStatsSnapshot,
};
use tempfile::TempDir;

pub type ColdFile = DiskCache<BlobFile<LocalSource>>;

pub struct ColdFs {
    pub fs: DiskCacheFs<BlobFile<LocalSource>>,
    stats: RemoteIoStats,
    _cache_dir: TempDir,
}

impl ColdFs {
    /// Files under `remote_root`, through a fresh, empty local cache.
    pub fn new(remote_root: &Path) -> Self {
        let cache_dir = tempfile::Builder::new()
            .prefix("cold_cache")
            .tempdir()
            .unwrap();
        let config =
            DiskCacheConfig::new(remote_root.to_path_buf(), cache_dir.path().to_path_buf())
                .unwrap();
        let stats = RemoteIoStats::default();
        let blob_fs = BlobFs::new(LocalSource, BridgeRuntime::global()).with_stats(stats.clone());
        Self {
            fs: DiskCacheFs::new(Arc::new(config), blob_fs),
            stats,
            _cache_dir: cache_dir,
        }
    }

    /// Run `f` on this thread, with the remote IO it caused.
    pub fn measure<T>(&self, f: impl FnOnce() -> T) -> (T, RemoteIoCost) {
        let ctx = AmbientContext::new();
        let before = self.stats.snapshot();
        let result = ctx.measure(f);
        let cost = RemoteIoCost {
            rounds: ctx.hw_data()[HwMetric::RemoteIoRounds],
            requests: self.stats.snapshot().delta_since(&before),
        };
        (result, cost)
    }
}

pub struct RemoteIoCost {
    pub rounds: usize,
    pub requests: RemoteIoStatsSnapshot,
}

/// E.g. `3 rounds; list 1; read 5 = 81920 B`.
impl fmt::Display for RemoteIoCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} rounds", self.rounds)?;
        for (op, stats) in self.requests.iter().filter(|(_, stats)| !stats.is_empty()) {
            write!(f, "; {} {}", <&str>::from(op), stats.started)?;
            if stats.bytes > 0 {
                write!(f, " = {} B", stats.bytes)?;
            }
        }
        Ok(())
    }
}
