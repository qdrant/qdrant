use std::io::{Read as _, Seek as _, SeekFrom};
use std::ops::Range;
use std::path::Path;

use bytes::Bytes;
use common::universal_io::{
    ListedFile, MmapFs, UioResult, UniversalIoError, UniversalKind, UniversalReadFs as _,
};
use fs_err as fs;
use futures::stream::{BoxStream, StreamExt as _};

use crate::read::{AsyncRead, OffsetByteStream};

/// Local files behind `BlobFile`, which, like an object store, opens without touching the file,
/// so a missing one surfaces as `NotFound` only from `len` or a read.
#[derive(Clone)]
pub struct LocalSource;

impl AsyncRead for LocalSource {
    type Config = ();

    fn open(_config: &()) -> UioResult<Self> {
        Ok(Self)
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
    read().map_err(|err| UniversalIoError::extract_not_found(err, path))
}
