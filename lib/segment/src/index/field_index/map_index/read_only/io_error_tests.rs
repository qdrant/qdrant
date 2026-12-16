//! A remote read that fails under a cold on-disk map index must reach the
//! caller as an error. Before, the lookup logged it and answered "value
//! absent", so filters silently dropped points and estimations became exact 0.

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use common::ambient;
use common::bitvec::BitVec;
use common::types::PointOffsetType;
use common::universal_io::{
    ListedFile, MmapFs, UioResult, UniversalIoError, UniversalKind, UniversalReadFs,
};
use fs_err as fs;
use futures::stream::{BoxStream, StreamExt as _};
use indexmap::IndexSet;
use io_bridge_object_store::{AsyncRead, BlobFile, BlobFs, BridgeRuntime};
use itertools::Itertools as _;
use serde_json::Value;
use tempfile::Builder;

use super::super::MapIndex;
use super::ReadOnlyMapIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::{FieldIndexBuilderTrait, PayloadFieldIndexRead};
use crate::json_path::JsonPath;
use crate::types::{AnyVariants, FieldCondition, IntPayloadType, Match, Memory};

const INJECTED: &str = "injected remote read failure";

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

fn filter_ids(
    index: &ReadOnlyMapIndex<IntPayloadType, BlobFile<FlakyLocalSource>>,
    condition: &FieldCondition,
) -> Vec<PointOffsetType> {
    index.filter(condition).unwrap().unwrap().sorted().collect()
}

fn payload_block_count(
    index: &ReadOnlyMapIndex<IntPayloadType, BlobFile<FlakyLocalSource>>,
    key: &JsonPath,
) -> OperationResult<usize> {
    let mut blocks = 0;
    index.for_each_payload_block(1, key.clone(), &mut |_block| {
        blocks += 1;
        Ok(())
    })?;
    Ok(blocks)
}

#[test]
fn test_on_disk_map_index_propagates_read_errors() {
    let _scope = ambient::test_guard();
    let dir = Builder::new()
        .prefix("map_index_io_errors")
        .tempdir()
        .unwrap();
    let deleted = BitVec::repeat(false, 64);

    // Values of points 0..5.
    let data: &[&[IntPayloadType]] = &[&[1, 2], &[2], &[3], &[1], &[]];
    {
        let mut builder = MapIndex::<IntPayloadType>::builder_immutable(
            dir.path(),
            Memory::Cold,
            &deleted,
            false,
        );
        builder.init().unwrap();
        for (idx, values) in data.iter().enumerate() {
            let values = values.iter().map(|&v| Value::from(v)).collect_vec();
            let values = values.iter().collect_vec();
            builder.add_point(idx as PointOffsetType, &values).unwrap();
        }
        builder.finalize().unwrap();
    }

    let fail_reads = Arc::new(AtomicBool::new(false));
    let fs = BlobFs::new(
        FlakyLocalSource::open(&fail_reads).unwrap(),
        BridgeRuntime::global(),
    );
    let index = ReadOnlyMapIndex::<IntPayloadType, BlobFile<FlakyLocalSource>>::open_immutable(
        &fs,
        dir.path(),
        Memory::Cold,
        &deleted,
    )
    .unwrap()
    .unwrap();
    let ReadOnlyMapIndex::OnDisk(_) = &index else {
        panic!("a cold immutable map index must be served from storage");
    };

    let key = JsonPath::new("num");
    let match_value = FieldCondition::new_match(key.clone(), Match::from(1 as IntPayloadType));
    let match_any = FieldCondition::new_match(key.clone(), Match::from(vec![1, 3]));
    let match_except = FieldCondition::new_match(
        key.clone(),
        Match::new_except(AnyVariants::Integers(IndexSet::from_iter([1]))),
    );

    let check_healthy = || {
        assert_eq!(filter_ids(&index, &match_value), vec![0, 3]);
        assert_eq!(filter_ids(&index, &match_any), vec![0, 2, 3]);
        assert_eq!(filter_ids(&index, &match_except), vec![0, 1, 2]);

        let estimation = index.estimate_cardinality(&match_value).unwrap().unwrap();
        assert_eq!((estimation.min, estimation.exp, estimation.max), (2, 2, 2));
        let estimation = index.estimate_cardinality(&match_any).unwrap().unwrap();
        assert!(estimation.max >= 3, "{estimation:?}");
        assert!(index.estimate_cardinality(&match_except).unwrap().is_some());

        assert_eq!(payload_block_count(&index, &key).unwrap(), 3);
    };

    check_healthy();

    fail_reads.store(true, Ordering::Relaxed);

    // `get_iterator`
    assert_injected(index.filter(&match_value), "filter MatchValue");
    // `iter_for_values` (batched)
    assert_injected(index.filter(&match_any), "filter MatchAny");
    // `except_set`
    assert_injected(index.filter(&match_except), "filter MatchExcept");
    // `match_cardinality` -> `get_count_for_value`
    assert_injected(
        index.estimate_cardinality(&match_value),
        "estimate MatchValue",
    );
    assert_injected(index.estimate_cardinality(&match_any), "estimate MatchAny");
    // `except_cardinality`
    assert_injected(
        index.estimate_cardinality(&match_except),
        "estimate MatchExcept",
    );
    assert_injected(payload_block_count(&index, &key), "payload blocks");

    // The failure was transient: nothing was cached as "absent".
    fail_reads.store(false, Ordering::Relaxed);
    check_healthy();
}
