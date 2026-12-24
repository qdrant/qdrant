//! A remote read that fails under a cold on-disk map index must reach the
//! caller as an error. Before, the lookup logged it and answered "value
//! absent", so filters silently dropped points and estimations became exact 0.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ahash::AHashSet;
use common::ambient;
use common::bitvec::BitVec;
use common::types::PointOffsetType;
use indexmap::IndexSet;
use io_bridge_object_store::{AsyncRead, BlobFile, BlobFs, BridgeRuntime};
use itertools::Itertools as _;
use serde_json::Value;
use tempfile::Builder;

use super::super::MapIndex;
use super::ReadOnlyMapIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::tests::flaky_source::{FlakyLocalSource, assert_injected};
use crate::index::field_index::{FieldIndexBuilderTrait, PayloadFieldIndexRead};
use crate::json_path::JsonPath;
use crate::types::{AnyVariants, FieldCondition, IntPayloadType, Match, Memory};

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
    let retriever = || index.value_retriever(&AHashSet::from([0]));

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

        assert_eq!(
            retriever().unwrap()(0).unwrap(),
            [Value::from(1), Value::from(2)].into()
        );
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
    // `for_points_values`
    assert_injected(retriever().map(|_| ()), "formula variable");

    // The failure was transient: nothing was cached as "absent".
    fail_reads.store(false, Ordering::Relaxed);
    check_healthy();
}
