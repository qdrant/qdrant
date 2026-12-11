//! A local file source behind [`BlobFile`][io_bridge_object_store::BlobFile],
//! like an object store, with a switch that makes every data read fail. Tests
//! use it to check that a failed remote read reaches the caller as an error.

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use common::universal_io::{
    ListedFile, MmapFs, UioResult, UniversalIoError, UniversalKind, UniversalReadFs,
};
use fs_err as fs;
use futures::stream::{BoxStream, StreamExt as _};
use io_bridge_object_store::AsyncRead;

use crate::common::operation_error::OperationResult;

pub(crate) const INJECTED: &str = "injected remote read failure";

/// Local files behind [`BlobFile`], like an object store, with a switch that
/// makes every data read fail.
#[derive(Clone)]
pub(crate) struct FlakyLocalSource {
    fail_reads: Arc<AtomicBool>,
}

impl FlakyLocalSource {
    fn read(&self, path: &Path) -> UioResult<Bytes> {
        if self.fail_reads.load(Ordering::Relaxed) {
            return Err(UniversalIoError::Io(std::io::Error::other(INJECTED)));
        }
        fs::read(path)
            .map(Bytes::from)
            .map_err(|err| UniversalIoError::extract_not_found(err, path))
    }
}

impl AsyncRead for FlakyLocalSource {
    type Config = Arc<AtomicBool>;

    fn open(config: &Self::Config) -> UioResult<Self> {
        Ok(Self {
            fail_reads: Arc::clone(config),
        })
    }

    fn list_files(
        &self,
        dir: &Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + 'static {
        std::future::ready(MmapFs.list_files(dir))
    }

    fn prefix_list_files(
        &self,
        prefix: &Path,
    ) -> impl Future<Output = UioResult<Vec<ListedFile>>> + Send + 'static {
        std::future::ready(MmapFs.prefix_list_files(prefix))
    }

    fn exists(&self, path: &Path) -> impl Future<Output = UioResult<bool>> + Send + 'static {
        std::future::ready(MmapFs.exists(path))
    }

    fn read_range(
        &self,
        path: &Path,
        range: Range<u64>,
    ) -> impl Future<Output = UioResult<BoxStream<'static, UioResult<Bytes>>>> + Send + 'static
    {
        let bytes = self
            .read(path)
            .map(|bytes| bytes.slice(range.start as usize..range.end as usize));
        std::future::ready(bytes.map(|bytes| futures::stream::iter([Ok(bytes)]).boxed()))
    }

    fn read_from(
        &self,
        path: &Path,
        from: u64,
    ) -> impl Future<Output = UioResult<(u64, BoxStream<'static, UioResult<(u64, Bytes)>>)>>
    + Send
    + 'static {
        let tail = self.read(path).map(|bytes| {
            let total = bytes.len() as u64;
            let tail = bytes.slice(from as usize..);
            (total, futures::stream::iter([Ok((0, tail))]).boxed())
        });
        std::future::ready(tail)
    }

    fn len(&self, path: &Path) -> impl Future<Output = UioResult<u64>> + Send + 'static {
        let len = fs::metadata(path)
            .map(|meta| meta.len())
            .map_err(|err| UniversalIoError::extract_not_found(err, path));
        std::future::ready(len)
    }

    fn kind() -> UniversalKind {
        UniversalKind::S3
    }
}

#[track_caller]
pub(crate) fn assert_injected<T>(result: OperationResult<T>, what: &str) {
    match result {
        Ok(_) => panic!("{what}: the injected read failure was swallowed"),
        Err(err) => assert!(
            err.to_string().contains(INJECTED),
            "{what}: unexpected error {err}",
        ),
    }
}
