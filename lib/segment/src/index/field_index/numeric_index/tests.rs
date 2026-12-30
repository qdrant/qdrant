use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use blobstore::Blob;
use common::ambient;
use common::bitvec::{BitSlice, BitVec};
use common::stored_bitmask::save_bitmask;
use common::types::PointOffsetType;
use common::universal_io::{
    CachedFs, CachedReadFs as _, MmapFile, MmapFs, ReadOnly, UniversalReadFs as _,
};
use io_bridge_object_store::{AsyncRead, BlobFile, BlobFs, BridgeRuntime};
use itertools::Itertools;
use ordered_float::OrderedFloat;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use roaring::RoaringBitmap;
use rstest::rstest;
use serde_json::Value;
use tempfile::{Builder, TempDir};

use super::on_disk_numeric_index::OnDiskNumericIndex;
use super::*;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::deleted_mask::{DELETED_MASK_FILE, deleted_mask_path};
use crate::index::field_index::tests::flaky_source::{FlakyLocalSource, assert_injected};
use crate::index::field_index::{
    CardinalityEstimation, FieldIndexBuilderTrait, PayloadFieldIndexRead, ValueIndexer,
};
use crate::index::query_optimization::rescore_formula::FormulaScorer;
use crate::index::query_optimization::rescore_formula::parsed_formula::{
    ParsedExpression, VariableId,
};
use crate::json_path::JsonPath;
use crate::types::{
    FieldCondition, FloatPayloadType, IntPayloadType, Memory, Range, RangeInterface,
};

/// Generous default size for the deleted-points bitslice used in tests.
///
/// Must be larger than the stored mmap deletion bitslice for any test in this
/// file (which is sized to the highest point id, rounded up to a `u64`
/// boundary). 4096 bits comfortably covers all current tests.
const TEST_DELETED_BITS: usize = 4096;

/// All-zero deletion bitslice for tests that don't care about deletions.
fn empty_deleted() -> BitVec {
    BitVec::repeat(false, TEST_DELETED_BITS)
}

/// Deletion bitslice with specific points marked as deleted.
pub(super) fn deleted_with(points: &[PointOffsetType]) -> BitVec {
    let mut v = empty_deleted();
    for &p in points {
        v.set(p as usize, true);
    }
    v
}

#[derive(Clone, Copy)]
pub(super) enum IndexType {
    MutableGridstore,
    Mmap,
    RamMmap,
}

#[expect(clippy::large_enum_variant)]
enum IndexBuilder {
    MutableGridstore(NumericIndexGridstoreBuilder<FloatPayloadType, FloatPayloadType>),
    Mmap(NumericIndexMmapBuilder<FloatPayloadType, FloatPayloadType>),
}

impl IndexBuilder {
    fn finalize(self) -> OperationResult<NumericIndex<FloatPayloadType, FloatPayloadType>> {
        match self {
            IndexBuilder::MutableGridstore(builder) => builder.finalize(),
            IndexBuilder::Mmap(builder) => builder.finalize(),
        }
    }

    fn add_point(&mut self, id: PointOffsetType, payload: &[&Value]) -> OperationResult<bool> {
        match self {
            IndexBuilder::MutableGridstore(builder) => builder.add_point(id, payload),
            IndexBuilder::Mmap(builder) => builder.add_point(id, payload),
        }
    }
}

fn get_index_builder(index_type: IndexType) -> (TempDir, IndexBuilder) {
    let temp_dir = Builder::new()
        .prefix("test_numeric_index")
        .tempdir()
        .unwrap();
    let mut builder = match index_type {
        IndexType::MutableGridstore => IndexBuilder::MutableGridstore(NumericIndex::<
            FloatPayloadType,
            FloatPayloadType,
        >::builder_gridstore(
            temp_dir.path().to_path_buf(),
        )),
        IndexType::Mmap | IndexType::RamMmap => IndexBuilder::Mmap(NumericIndex::<
            FloatPayloadType,
            FloatPayloadType,
        >::builder_mmap(
            temp_dir.path(),
            Memory::Pinned,
            &empty_deleted(),
        )),
    };
    match &mut builder {
        IndexBuilder::MutableGridstore(builder) => builder.init().unwrap(),
        IndexBuilder::Mmap(builder) => builder.init().unwrap(),
    }
    (temp_dir, builder)
}

pub(super) fn open_index_from_disk(
    temp_dir: &Path,
    index_type: IndexType,
    deleted: &BitSlice,
) -> NumericIndex<FloatPayloadType, FloatPayloadType> {
    match index_type {
        IndexType::MutableGridstore => NumericIndex::new_mutable(temp_dir.to_path_buf(), true)
            .unwrap()
            .unwrap(),
        IndexType::Mmap => NumericIndex::new_immutable(temp_dir, Memory::Cold, deleted)
            .unwrap()
            .unwrap(),
        IndexType::RamMmap => NumericIndex::new_immutable(temp_dir, Memory::Pinned, deleted)
            .unwrap()
            .unwrap(),
    }
}

pub(super) fn random_index(
    num_points: usize,
    values_per_point: usize,
    index_type: IndexType,
) -> (TempDir, NumericIndex<FloatPayloadType, FloatPayloadType>) {
    let mut rng = StdRng::seed_from_u64(42);
    let (temp_dir, mut index_builder) = get_index_builder(index_type);

    let _scope = ambient::test_guard();

    for i in 0..num_points {
        let values = (0..values_per_point)
            .map(|_| Value::from(rng.random_range(0.0..100.0)))
            .collect_vec();
        let values = values.iter().collect_vec();
        index_builder
            .add_point(i as PointOffsetType, &values)
            .unwrap();
    }
    let index = index_builder.finalize().unwrap();

    (temp_dir, index)
}

fn cardinality_request(
    index: &NumericIndex<FloatPayloadType, FloatPayloadType>,
    query: Range<FloatPayloadType>,
) -> CardinalityEstimation {
    let ordered_range = query.map(OrderedFloat::from);

    let estimation =
        query::range_cardinality(index.inner(), &RangeInterface::Float(ordered_range)).unwrap();

    let result = index
        .inner()
        .filter(&FieldCondition::new_range(
            JsonPath::new("unused"),
            ordered_range,
        ))
        .unwrap()
        .unwrap()
        .unique()
        .collect_vec();

    eprintln!("estimation = {estimation:#?}");
    eprintln!("result.len() = {:#?}", result.len());
    assert!(
        estimation.min <= result.len(),
        "{estimation:#?} should be less than or equal to {:#?}",
        result.len()
    );
    assert!(estimation.max >= result.len());
    estimation
}

#[test]
fn test_set_empty_payload() {
    let (_temp_dir, mut index) = random_index(1000, 1, IndexType::MutableGridstore);

    let point_id = 42;

    let values_count = index.inner().get_values(point_id).unwrap().unwrap().count();

    assert_ne!(values_count, 0);

    let payload = serde_json::json!(null);
    index.add_point(point_id, &[&payload]).unwrap();

    let values_count = index.inner().get_values(point_id).unwrap().unwrap().count();

    assert_eq!(values_count, 0);
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_cardinality_exp(#[case] index_type: IndexType) {
    let (_temp_dir, index) = random_index(1000, 1, index_type);

    cardinality_request(&index, Range::from_bounds(10.0..20.0));
    cardinality_request(&index, Range::from_bounds(10.0..60.0));

    let (_temp_dir, index) = random_index(1000, 2, index_type);
    cardinality_request(&index, Range::from_bounds(10.0..20.0));
    cardinality_request(&index, Range::from_bounds(10.0..60.0));

    cardinality_request(&index, Range::from_bounds(10.0..));

    cardinality_request(&index, Range::from_bounds(110.0..));
}

/// A stop raised while values are read ends the read at the next point, in RAM and on disk.
#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_for_each_value_stops(#[case] index_type: IndexType) {
    let (_temp_dir, index) = random_index(100, 2, index_type);
    let _scope = ambient::test_guard();

    let is_stopped = AtomicBool::new(false);
    let mut points = Vec::new();
    let items = (0..100).map(|idx| (idx, idx));
    let result = index.inner().for_each_value(items, &is_stopped, |idx, _| {
        points.push(idx);
        is_stopped.store(true, Ordering::Relaxed);
    });
    assert!(matches!(result, Err(OperationError::Cancelled { .. })));
    points.dedup();
    assert_eq!(points.len(), 1);
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_payload_blocks(#[case] index_type: IndexType) {
    let (_temp_dir, index) = random_index(1000, 2, index_type);
    let collect_blocks = |index: &NumericIndexInner<_>, threshold| {
        let mut blocks = Vec::new();
        index
            .for_each_payload_block(threshold, JsonPath::new("test"), &mut |block| {
                blocks.push(block);
                Ok(())
            })
            .unwrap();
        blocks
    };

    let threshold = 100;
    let blocks = collect_blocks(index.inner(), threshold);
    assert!(!blocks.is_empty());
    eprintln!("threshold {threshold}, blocks.len() = {:#?}", blocks.len());

    let threshold = 500;
    let blocks = collect_blocks(index.inner(), threshold);
    assert!(!blocks.is_empty());
    eprintln!("threshold {threshold}, blocks.len() = {:#?}", blocks.len());

    let threshold = 1000;
    let blocks = collect_blocks(index.inner(), threshold);
    assert!(!blocks.is_empty());
    eprintln!("threshold {threshold}, blocks.len() = {:#?}", blocks.len());

    let threshold = 10000;
    let blocks = collect_blocks(index.inner(), threshold);
    assert!(!blocks.is_empty());
    eprintln!("threshold {threshold}, blocks.len() = {:#?}", blocks.len());
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_payload_blocks_small(#[case] index_type: IndexType) {
    let (_temp_dir, mut index_builder) = get_index_builder(index_type);
    let threshold = 4;
    let values = vec![
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![2.0],
        vec![2.0],
        vec![2.0],
        vec![2.0],
    ];

    let _scope = ambient::test_guard();

    values.into_iter().enumerate().for_each(|(idx, values)| {
        let values = values.iter().map(|v| Value::from(*v)).collect_vec();
        let values = values.iter().collect_vec();
        let new_id = idx as PointOffsetType + 1;
        index_builder.add_point(new_id, &values).unwrap();
    });
    let index = index_builder.finalize().unwrap();

    let mut blocks = Vec::new();
    index
        .inner()
        .for_each_payload_block(threshold, JsonPath::new("test"), &mut |block| {
            blocks.push(block);
            Ok(())
        })
        .unwrap();
    assert!(!blocks.is_empty());
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_numeric_index_load_from_disk(#[case] index_type: IndexType) {
    let (temp_dir, mut index_builder) = get_index_builder(index_type);

    let values = vec![
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![2.0],
        vec![2.5],
        vec![2.6],
        vec![3.0],
    ];

    let _scope = ambient::test_guard();

    values.into_iter().enumerate().for_each(|(idx, values)| {
        let values = values.iter().map(|v| Value::from(*v)).collect_vec();
        let values = values.iter().collect_vec();
        let new_idx = idx as PointOffsetType + 1;
        index_builder.add_point(new_idx, &values).unwrap();
    });
    let index = index_builder.finalize().unwrap();

    drop(index);

    let deleted = empty_deleted();
    let new_index = match index_type {
        IndexType::MutableGridstore => NumericIndexInner::<FloatPayloadType>::new_gridstore(
            temp_dir.path().to_path_buf(),
            true,
        )
        .unwrap()
        .unwrap(),
        IndexType::Mmap => {
            NumericIndexInner::<FloatPayloadType>::new_mmap(temp_dir.path(), Memory::Cold, &deleted)
                .unwrap()
                .unwrap()
        }
        IndexType::RamMmap => NumericIndexInner::<FloatPayloadType>::new_mmap(
            temp_dir.path(),
            Memory::Pinned,
            &deleted,
        )
        .unwrap()
        .unwrap(),
    };

    test_cond(
        &new_index,
        Range::from_bounds(..=2.6),
        vec![1, 2, 3, 4, 5, 6, 7, 8],
    );
}

/// Loading a pinned index reads every point's values from `point_to_values.bin`.
/// A read that fails must fail the load, not produce an index without those points.
#[test]
fn test_pinned_numeric_index_load_fails_on_unreadable_values() {
    let (temp_dir, mut index_builder) = get_index_builder(IndexType::RamMmap);

    let _scope = ambient::test_guard();

    for idx in 0..10u32 {
        let value = Value::from(f64::from(idx));
        index_builder.add_point(idx, &[&value]).unwrap();
    }
    drop(index_builder.finalize().unwrap());

    // Keep the header but cut off the per-point ranges and values, so every
    // per-point read runs past the end of the file.
    let point_to_values = temp_dir.path().join("point_to_values.bin");
    fs_err::OpenOptions::new()
        .write(true)
        .open(&point_to_values)
        .unwrap()
        .set_len(4096)
        .unwrap();

    let result = NumericIndex::<FloatPayloadType, FloatPayloadType>::new_immutable(
        temp_dir.path(),
        Memory::Pinned,
        &empty_deleted(),
    );
    assert!(
        result.is_err(),
        "a pinned index must not load when its values can't be read",
    );
}

/// Per-point reads of an on-disk index happen at query time. A read that
/// fails must surface as an error, not as a point without values.
#[test]
fn test_on_disk_numeric_index_reports_unreadable_values() {
    let (temp_dir, mut index_builder) = get_index_builder(IndexType::Mmap);

    let _scope = ambient::test_guard();

    for idx in 0..10u32 {
        let value = Value::from(f64::from(idx));
        index_builder.add_point(idx, &[&value]).unwrap();
    }
    drop(index_builder.finalize().unwrap());

    let fail_reads = Arc::new(AtomicBool::new(false));
    let fs = BlobFs::new(
        FlakyLocalSource::open(&fail_reads).unwrap(),
        BridgeRuntime::global(),
    );
    let deleted = empty_deleted();
    let index = ReadOnlyNumericIndex::<
        FloatPayloadType,
        FloatPayloadType,
        BlobFile<FlakyLocalSource>,
    >::open_immutable(&fs, temp_dir.path(), Memory::Cold, &deleted)
    .unwrap()
    .unwrap();

    let check_healthy = || {
        let values = index.get_values(3).unwrap().unwrap().collect_vec();
        assert_eq!(values, vec![3.0]);
        assert_eq!(index.values_count(3).unwrap(), Some(1));
        assert!(!index.values_is_empty(3).unwrap());
    };

    check_healthy();

    fail_reads.store(true, Ordering::Relaxed);
    assert_injected(index.get_values(3).map(|_| ()), "get_values");
    assert_injected(index.values_count(3), "values_count");
    assert_injected(index.values_is_empty(3), "values_is_empty");

    // The failure was transient: nothing was cached as "no values".
    fail_reads.store(false, Ordering::Relaxed);
    check_healthy();
}

/// A formula reading a variable from a cold numeric index must fail when the
/// read fails: neither score the point with the variable's default, nor
/// report the value as missing.
#[rstest]
#[case::without_default(None)]
#[case::with_default(Some(-1.0))]
fn test_formula_reports_unreadable_numeric_values(#[case] default: Option<f64>) {
    let (temp_dir, mut index_builder) = get_index_builder(IndexType::Mmap);

    let _scope = ambient::test_guard();

    for idx in 0..10u32 {
        let value = Value::from(f64::from(idx));
        index_builder.add_point(idx, &[&value]).unwrap();
    }
    drop(index_builder.finalize().unwrap());

    let fail_reads = Arc::new(AtomicBool::new(false));
    let fs = BlobFs::new(
        FlakyLocalSource::open(&fail_reads).unwrap(),
        BridgeRuntime::global(),
    );
    let deleted = empty_deleted();
    let index = ReadOnlyNumericIndex::<
        FloatPayloadType,
        FloatPayloadType,
        BlobFile<FlakyLocalSource>,
    >::open_immutable(&fs, temp_dir.path(), Memory::Cold, &deleted)
    .unwrap()
    .unwrap();

    let path = JsonPath::new("value");
    let defaults = default
        .map(|default| (VariableId::Payload(path.clone()), Value::from(default)))
        .into_iter()
        .collect();
    let scorer = FormulaScorer::new(
        ParsedExpression::new_payload_id(path.clone()),
        &[],
        HashMap::from([(path, index.value_retriever())]),
        Vec::new(),
        defaults,
    );

    assert_eq!(scorer.score(3).unwrap(), 3.0);

    fail_reads.store(true, Ordering::Relaxed);
    assert_injected(scorer.score(3), "formula score");

    // The failure was transient: nothing was cached as "no values".
    fail_reads.store(false, Ordering::Relaxed);
    assert_eq!(scorer.score(3).unwrap(), 3.0);
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_numeric_index(#[case] index_type: IndexType) {
    let (_temp_dir, mut index_builder) = get_index_builder(index_type);

    let values = vec![
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![2.0],
        vec![2.5],
        vec![2.6],
        vec![3.0],
    ];

    let _scope = ambient::test_guard();

    values.into_iter().enumerate().for_each(|(idx, values)| {
        let values = values.iter().map(|v| Value::from(*v)).collect_vec();
        let values = values.iter().collect_vec();
        let new_idx = idx as PointOffsetType + 1;
        index_builder.add_point(new_idx, &values).unwrap();
    });
    let mut index = index_builder.finalize().unwrap();

    test_cond(
        index.inner(),
        Range {
            gt: Some(1.0),
            gte: None,
            lt: None,
            lte: None,
        },
        vec![6, 7, 8, 9],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(1.0..),
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(..2.6),
        vec![1, 2, 3, 4, 5, 6, 7],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(..=2.6),
        vec![1, 2, 3, 4, 5, 6, 7, 8],
    );

    test_cond(index.inner(), Range::from_bounds(2.0..=2.6), vec![6, 7, 8]);

    // Remove some points
    index.remove_point(1).unwrap();
    index.remove_point(2).unwrap();
    index.remove_point(5).unwrap();

    test_cond(
        index.inner(),
        Range {
            gt: Some(1.0),
            gte: None,
            lt: None,
            lte: None,
        },
        vec![6, 7, 8, 9],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(1.0..),
        vec![3, 4, 6, 7, 8, 9],
    );

    test_cond(index.inner(), Range::from_bounds(..2.6), vec![3, 4, 6, 7]);

    test_cond(
        index.inner(),
        Range::from_bounds(..=2.6),
        vec![3, 4, 6, 7, 8],
    );

    test_cond(index.inner(), Range::from_bounds(2.0..=2.6), vec![6, 7, 8]);
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_numeric_index_reload(#[case] index_type: IndexType) {
    let (temp_dir, mut index_builder) = get_index_builder(index_type);

    let values = vec![
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![2.0],
        vec![2.5],
        vec![2.6],
        vec![3.0],
    ];

    let _scope = ambient::test_guard();

    values.into_iter().enumerate().for_each(|(idx, values)| {
        let values = values.iter().map(|v| Value::from(*v)).collect_vec();
        let values = values.iter().collect_vec();
        let new_idx = idx as PointOffsetType + 1;
        index_builder.add_point(new_idx, &values).unwrap();
    });
    let mut index = index_builder.finalize().unwrap();

    test_cond(
        index.inner(),
        Range {
            gt: Some(1.0),
            gte: None,
            lt: None,
            lte: None,
        },
        vec![6, 7, 8, 9],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(1.0..),
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(..2.6),
        vec![1, 2, 3, 4, 5, 6, 7],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(..=2.6),
        vec![1, 2, 3, 4, 5, 6, 7, 8],
    );

    test_cond(index.inner(), Range::from_bounds(2.0..=2.6), vec![6, 7, 8]);

    // Remove some points
    index.remove_point(1).unwrap();
    index.remove_point(2).unwrap();
    index.remove_point(5).unwrap();
    index.inner().flusher()().unwrap();

    // Reload!
    //
    // Note: `UniversalNumericIndex::remove_point` is in-memory only — it doesn't
    // persist to the on-disk deletion bitslice. The reload path picks up
    // deletions from the `&BitSlice` argument, so for this test we have to
    // re-supply the same set of removed points here.
    drop(index);
    let deleted = deleted_with(&[1, 2, 5]);
    let index = open_index_from_disk(temp_dir.path(), index_type, &deleted);

    test_cond(
        index.inner(),
        Range {
            gt: Some(1.0),
            gte: None,
            lt: None,
            lte: None,
        },
        vec![6, 7, 8, 9],
    );

    test_cond(
        index.inner(),
        Range::from_bounds(1.0..),
        vec![3, 4, 6, 7, 8, 9],
    );

    test_cond(index.inner(), Range::from_bounds(..2.6), vec![3, 4, 6, 7]);

    test_cond(
        index.inner(),
        Range::from_bounds(..=2.6),
        vec![3, 4, 6, 7, 8],
    );

    test_cond(index.inner(), Range::from_bounds(2.0..=2.6), vec![6, 7, 8]);

    assert_eq!(index.inner().get_points_count(), 6);
}

/// Regression test: when reloading an mmap numeric index with a `deleted_points`
/// bitslice shorter than `point_to_values.len()`, missing entries must default
/// to live, not deleted. Empty-payload bits from the on-disk `deleted.bin` and
/// any deletions encoded inside the short bitslice must still be honored.
#[rstest]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_numeric_index_reload_short_deleted_bitslice(#[case] index_type: IndexType) {
    let (temp_dir, mut index_builder) = get_index_builder(index_type);

    // 9 points with ids 1..=9 → point_to_values.len() == 10.
    // Point 4 has an empty payload, so build-time `deleted.bin` will mark it.
    let values: Vec<Vec<f64>> = vec![
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![], // empty payload at id 4
        vec![1.0],
        vec![2.0],
        vec![2.5],
        vec![2.6],
        vec![3.0],
    ];

    let _scope = ambient::test_guard();
    values.into_iter().enumerate().for_each(|(idx, values)| {
        let values = values.iter().map(|v| Value::from(*v)).collect_vec();
        let values = values.iter().collect_vec();
        let new_idx = idx as PointOffsetType + 1;
        index_builder.add_point(new_idx, &values).unwrap();
    });
    let index = index_builder.finalize().unwrap();
    drop(index);

    // Reload with a bitslice shorter than `point_to_values.len()` that still
    // marks point 1 as deleted. Models an id-tracker whose internal range
    // hasn't yet caught up to the index's highest internal id.
    let mut short_deleted = BitVec::repeat(false, 3);
    short_deleted.set(1, true);
    let index = open_index_from_disk(temp_dir.path(), index_type, &short_deleted);

    // Expect: id 1 deleted (from short bitslice), id 4 deleted (from build-time
    // empty payload), every other id live including those beyond the bitslice.
    test_cond(
        index.inner(),
        Range::from_bounds(1.0..),
        vec![2, 3, 5, 6, 7, 8, 9],
    );
    assert_eq!(index.inner().get_points_count(), 7);
}

/// An index whose "no values" mask is stored in the compact `StoredBitmask`
/// format (written when the `compact_bitmask` feature flag is on) must open
/// and filter identically to one with the legacy dense bitslice.
///
/// Tests run with default feature flags, so the build above writes the legacy
/// file; convert it to the compact format by hand and reopen.
#[rstest]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_numeric_index_open_compact_deleted_mask(#[case] index_type: IndexType) {
    let (temp_dir, mut index_builder) = get_index_builder(index_type);

    // Same setup as `test_numeric_index_reload_short_deleted_bitslice`:
    // point 4 has an empty payload, so the build marks it in the mask.
    let values: Vec<Vec<f64>> = vec![
        vec![1.0],
        vec![1.0],
        vec![1.0],
        vec![], // empty payload at id 4
        vec![1.0],
        vec![2.0],
        vec![2.5],
        vec![2.6],
        vec![3.0],
    ];

    let _scope = ambient::test_guard();
    values.into_iter().enumerate().for_each(|(idx, values)| {
        let values = values.iter().map(|v| Value::from(*v)).collect_vec();
        let values = values.iter().collect_vec();
        let new_idx = idx as PointOffsetType + 1;
        index_builder.add_point(new_idx, &values).unwrap();
    });
    let index = index_builder.finalize().unwrap();
    drop(index);

    // Convert the legacy dense mask into the compact format: same bits
    // (offset 0 = no point at internal id 0, offset 4 = the empty-payload
    // point), 10 logical flags.
    // The legacy file only exists when the build ran with `compact_bitmask`
    // off (the default in tests); tolerate either so a future flag-default
    // change doesn't break the test.
    let legacy_path = temp_dir.path().join("deleted.bin");
    if legacy_path.exists() {
        fs_err::remove_file(&legacy_path).unwrap();
    }
    let ones = RoaringBitmap::from_sorted_iter([0u32, 4]).unwrap();
    save_bitmask(&MmapFs, &deleted_mask_path(temp_dir.path()), 10, ones).unwrap();
    assert!(temp_dir.path().join(DELETED_MASK_FILE).exists());

    let mut short_deleted = BitVec::repeat(false, 3);
    short_deleted.set(1, true);
    let index = open_index_from_disk(temp_dir.path(), index_type, &short_deleted);

    // Same expectations as the legacy-format test.
    test_cond(
        index.inner(),
        Range::from_bounds(1.0..),
        vec![2, 3, 5, 6, 7, 8, 9],
    );
    assert_eq!(index.inner().get_points_count(), 7);
}

fn test_cond<T: NumericIndexValue + PartialOrd + Clone + 'static>(
    index: &NumericIndexInner<T>,
    rng: Range<FloatPayloadType>,
    result: Vec<u32>,
) where
    Vec<T>: Blob,
{
    let ordered_range = rng.map(OrderedFloat::from);

    let condition = FieldCondition::new_range(JsonPath::new("unused"), ordered_range);
    let _scope = ambient::test_guard();
    let offsets = index.filter(&condition).unwrap().unwrap().collect_vec();
    assert_eq!(offsets, result);
}

// Regression: a numeric range filter that carries both `gt` and `gte` (or both
// `lt` and `lte`) must scan the intersection of all bounds, exactly like
// `Range::check_range`. Previously the indexed path kept only the first-listed
// bound, so e.g. `gt: 1.0, gte: 2.5` leaked values in `(1.0, 2.5)` that the
// filter should have excluded.
#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_numeric_index_combined_range_bounds(#[case] index_type: IndexType) {
    let (temp_dir, mut index_builder) = get_index_builder(index_type);

    let values = [1.0, 1.0, 1.0, 1.0, 1.0, 2.0, 2.5, 2.6, 3.0];

    let _scope = ambient::test_guard();

    for (idx, value) in values.iter().enumerate() {
        let value = Value::from(*value);
        index_builder
            .add_point(idx as PointOffsetType + 1, &[&value])
            .unwrap();
    }
    // Reopen from disk so `Mmap` and `RamMmap` run against their own memory
    // modes instead of the builder's.
    let index = index_builder.finalize().unwrap();
    drop(index);
    let index = open_index_from_disk(temp_dir.path(), index_type, &empty_deleted());

    // v > 1.0 AND v >= 2.5  ==  v >= 2.5. The looser `gt` bound must not
    // re-admit 2.0 (point 6).
    test_cond(
        index.inner(),
        Range {
            gt: Some(1.0),
            gte: Some(2.5),
            lt: None,
            lte: None,
        },
        vec![7, 8, 9],
    );

    // v < 3.0 AND v <= 2.5  ==  v <= 2.5. The looser `lt` bound must not
    // re-admit 2.6 (point 8).
    test_cond(
        index.inner(),
        Range {
            gt: None,
            gte: None,
            lt: Some(3.0),
            lte: Some(2.5),
        },
        vec![1, 2, 3, 4, 5, 6, 7],
    );

    // Contradictory bounds from opposite sides collapse to the empty set.
    test_cond(
        index.inner(),
        Range {
            gt: Some(2.5),
            gte: None,
            lt: None,
            lte: Some(2.5),
        },
        vec![],
    );

    // Equal bounds: the strict one wins, so the boundary value itself is out.
    test_cond(
        index.inner(),
        Range {
            gt: Some(2.5),
            gte: Some(2.5),
            lt: None,
            lte: None,
        },
        vec![8, 9],
    );
    test_cond(
        index.inner(),
        Range {
            gt: None,
            gte: None,
            lt: Some(2.5),
            lte: Some(2.5),
        },
        vec![1, 2, 3, 4, 5, 6],
    );

    // Two bounds on one side must estimate the same as the tighter bound alone.
    let estimate = |range: Range<FloatPayloadType>| {
        let range = RangeInterface::Float(range.map(OrderedFloat::from));
        query::range_cardinality(index.inner(), &range).unwrap()
    };
    let lower = |gt, gte| {
        estimate(Range {
            gt,
            gte,
            lt: None,
            lte: None,
        })
    };
    assert_ne!(lower(Some(1.0), None), lower(None, Some(2.5)));
    assert_eq!(lower(Some(1.0), Some(2.5)), lower(None, Some(2.5)));
    assert_eq!(lower(Some(2.5), Some(1.0)), lower(Some(2.5), None));
    assert_eq!(lower(Some(1.0), Some(1.0)), lower(Some(1.0), None));

    let upper = |lt, lte| {
        estimate(Range {
            gt: None,
            gte: None,
            lt,
            lte,
        })
    };
    assert_ne!(upper(Some(3.0), None), upper(None, Some(2.5)));
    assert_eq!(upper(Some(3.0), Some(2.5)), upper(None, Some(2.5)));
    assert_eq!(upper(Some(2.5), Some(3.0)), upper(Some(2.5), None));
    assert_eq!(upper(Some(2.5), Some(2.5)), upper(Some(2.5), None));
}

// Check we don't panic on an empty index. See <https://github.com/qdrant/qdrant/pull/2933>.
#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_empty_cardinality(#[case] index_type: IndexType) {
    let (_temp_dir, index) = random_index(0, 1, index_type);
    cardinality_request(&index, Range::from_bounds(10.0..20.0));

    let (_temp_dir, index) = random_index(0, 0, index_type);
    cardinality_request(&index, Range::from_bounds(10.0..20.0));
}

/// Reopen an immutable numeric index with an id-tracker deletion bitslice and
/// verify the deleted points are excluded from counts and queries. Locks the
/// open-time deletion path that the milestone-49 fix exposed in the map index
/// loader (see `immutable_map_index.rs:99-102`); cf. the integration test in
/// `lib/segment/src/segment/tests/test_immutable_payload_index_files.rs`.
#[test]
fn test_remove_reopen() {
    let _scope = ambient::test_guard();
    let (temp_dir, mut builder) = get_index_builder(IndexType::Mmap);
    let values = [10.0_f64, 20.0, 30.0, 40.0];
    for (idx, val) in values.iter().enumerate() {
        builder
            .add_point(idx as PointOffsetType, &[&Value::from(*val)])
            .unwrap();
    }
    // Persist on-disk state, then drop so the upcoming reopen sees only the
    // files (no in-memory state holding handles).
    let built = builder.finalize().unwrap();
    drop(built);

    // Reopen as immutable (RamMmap) with points 1 and 3 marked deleted by
    // the id-tracker. The immutable open path must observe these deletions
    // through the deleted bitslice argument.
    let deleted = deleted_with(&[1, 3]);
    let index = open_index_from_disk(temp_dir.path(), IndexType::RamMmap, &deleted);

    // Deletions reflected in the indexed-point count.
    assert_eq!(index.inner().count_indexed_points().unwrap(), 2);

    // Range query covering all four original values returns only the live
    // ones; deleted points must be filtered out by the immutable index.
    let range = Range::from_bounds_float(0.0..=100.0);
    let mut hits: Vec<_> = index
        .inner()
        .filter(&FieldCondition::new_range(JsonPath::new("unused"), range))
        .unwrap()
        .unwrap()
        .collect();
    hits.sort();
    assert_eq!(hits, vec![0, 2]);

    // Per-point queries: deleted points report no values; live points still
    // see their original value.
    assert_eq!(index.values_count(0).unwrap(), 1);
    assert_eq!(index.values_count(1).unwrap(), 0);
    assert_eq!(index.values_count(2).unwrap(), 1);
    assert_eq!(index.values_count(3).unwrap(), 0);
}

/// Regression test for #9049: fractional `f64` range bounds were truncated
/// toward zero when converted to the integer index's storage type, so a
/// `gte: 1.5` predicate (meaning `>= 1.5`) wrongly matched the integer
/// value `1`. The indexed path must agree with the documented
/// `f64`-comparison semantics for every fractional bound.
#[test]
fn test_integer_index_fractional_range_bounds() {
    let temp_dir = Builder::new()
        .prefix("test_integer_index_fractional_range_bounds")
        .tempdir()
        .unwrap();

    let mut builder = NumericIndex::<IntPayloadType, IntPayloadType>::builder_gridstore(
        temp_dir.path().to_path_buf(),
    );
    builder.init().unwrap();

    let _scope = ambient::test_guard();
    let v1 = Value::from(1_i64);
    let v2 = Value::from(2_i64);
    builder.add_point(0, &[&v1]).unwrap();
    builder.add_point(1, &[&v2]).unwrap();
    let index = builder.finalize().unwrap();

    let run = |range: Range<FloatPayloadType>| -> Vec<PointOffsetType> {
        let cond = FieldCondition::new_range(JsonPath::new("price"), range.map(OrderedFloat::from));
        let mut ids: Vec<_> = index.inner().filter(&cond).unwrap().unwrap().collect();
        ids.sort();
        ids
    };

    // `gte: 1.5` ⇒ `>= 1.5` ⇒ integer 1 must NOT match, integer 2 must match.
    assert_eq!(
        run(Range::from_bounds(1.5..)),
        vec![1],
        "gte: 1.5 must exclude integer 1",
    );

    // `gt: 1.5` ⇒ `> 1.5` ⇒ integer 1 must NOT match, integer 2 must match.
    assert_eq!(
        run(Range {
            gt: Some(1.5),
            ..Default::default()
        }),
        vec![1],
        "gt: 1.5 must exclude integer 1",
    );

    // `lt: 1.5` ⇒ `< 1.5` ⇒ integer 1 must match, integer 2 must NOT.
    assert_eq!(
        run(Range::from_bounds(..1.5)),
        vec![0],
        "lt: 1.5 must include integer 1 and exclude 2",
    );

    // `lte: 1.5` ⇒ `<= 1.5` ⇒ integer 1 must match, integer 2 must NOT.
    assert_eq!(
        run(Range::from_bounds(..=1.5)),
        vec![0],
        "lte: 1.5 must include integer 1 and exclude 2",
    );
}

/// The optional block-index sidecar over the sorted pairs must be a pure
/// accelerator: cardinality estimates and filter results must be identical
/// with the sidecar present and after deleting it (which falls back to plain
/// binary search over the storage).
#[test]
fn test_block_index_fallback_equivalence() {
    fn collect_results(
        index: &NumericIndex<FloatPayloadType, FloatPayloadType>,
        queries: &[Range<OrderedFloat<FloatPayloadType>>],
    ) -> Vec<(usize, usize, usize, Vec<PointOffsetType>)> {
        let _scope = ambient::test_guard();
        queries
            .iter()
            .map(|query| {
                let estimation =
                    query::range_cardinality(index.inner(), &RangeInterface::Float(*query))
                        .unwrap();
                let points = index
                    .inner()
                    .filter(&FieldCondition::new_range(JsonPath::new("unused"), *query))
                    .unwrap()
                    .unwrap()
                    .collect_vec();
                (estimation.min, estimation.exp, estimation.max, points)
            })
            .collect()
    }

    // 3000 points x 2 values = 6000 pairs, several 16KiB blocks.
    let (temp_dir, index) = random_index(3000, 2, IndexType::Mmap);
    // Stored values, so that some bounds fall exactly on a pair, including
    // pairs at the edges of a block.
    let stored_values = (0..3000)
        .step_by(97)
        .flat_map(|idx| index.get_values(idx).unwrap().into_iter().flatten())
        .collect_vec();
    drop(index);

    let block_index_path = temp_dir
        .path()
        .join(on_disk_numeric_index::PAIRS_BLOCK_INDEX_PATH);
    assert!(block_index_path.exists());

    // Random ranges (values live in 0..100), exact-value probes, and bounds
    // outside the value domain.
    let mut rng = StdRng::seed_from_u64(7);
    let mut queries = Vec::new();
    for _ in 0..100 {
        let a: FloatPayloadType = rng.random_range(-10.0..110.0);
        let b: FloatPayloadType = rng.random_range(-10.0..110.0);
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        let (lo, hi) = (OrderedFloat(lo), OrderedFloat(hi));
        queries.push(Range::from_bounds(lo..=hi));
        queries.push(Range {
            lt: Some(hi),
            gt: Some(lo),
            gte: None,
            lte: None,
        });
        queries.push(Range::from_bounds(lo..=lo));
        // One-sided ranges
        queries.push(Range {
            lt: None,
            gt: Some(lo),
            gte: None,
            lte: None,
        });
        queries.push(Range::from_bounds(..=hi));
    }
    for &value in &stored_values {
        let value = OrderedFloat(value);
        for (lt, gt, gte, lte) in [
            (None, None, Some(value), Some(value)),
            (Some(value), None, None, None),
            (None, Some(value), None, None),
            (None, None, Some(value), None),
            (None, None, None, Some(value)),
        ] {
            queries.push(Range { lt, gt, gte, lte });
        }
    }

    let deleted = empty_deleted();

    let with_block_index = open_index_from_disk(temp_dir.path(), IndexType::Mmap, &deleted);
    let with_results = collect_results(&with_block_index, &queries);
    drop(with_block_index);

    fs_err::remove_file(&block_index_path).unwrap();
    let without_block_index = open_index_from_disk(temp_dir.path(), IndexType::Mmap, &deleted);
    let without_results = collect_results(&without_block_index, &queries);

    assert_eq!(with_results, without_results);
    // Sanity: the query mix actually matches points.
    assert!(
        with_results
            .iter()
            .any(|(_, _, _, points)| !points.is_empty())
    );
}

/// The block-index sidecar must be covered by `preopen`: after
/// `schedule_prefetch`, `open` must be served from the prefetch pool without
/// touching the filesystem again. Conversely, an absent sidecar (old segment)
/// must not fail `preopen` and must open in fallback mode.
#[test]
fn test_block_index_preopen() {
    let _scope = ambient::test_guard();
    type Storage = ReadOnly<MmapFile>;
    type RoFs = <Storage as common::universal_io::UniversalRead>::Fs;

    let (temp_dir, index) = random_index(3000, 2, IndexType::Mmap);
    drop(index);
    let block_index_path = temp_dir
        .path()
        .join(on_disk_numeric_index::PAIRS_BLOCK_INDEX_PATH);
    let deleted = empty_deleted();

    // Same order as the segment open path: snapshot, then preopen, then open.
    let fs = RoFs::from_context(Default::default()).unwrap();
    let mut cached_fs = CachedFs::new(fs.clone(), temp_dir.path()).unwrap();
    cached_fs.cache_file_info().unwrap();
    assert!(
        OnDiskNumericIndex::<FloatPayloadType, Storage>::preopen(
            &cached_fs,
            temp_dir.path(),
            Memory::Cached,
        )
        .unwrap()
    );
    futures::executor::block_on(cached_fs.wait_all());

    // The sidecar read of `open` must now come from the prefetch pool.
    fs_err::remove_file(&block_index_path).unwrap();

    let index = OnDiskNumericIndex::<FloatPayloadType, Storage>::open(
        &cached_fs,
        temp_dir.path(),
        Memory::Cached,
        &deleted,
    )
    .unwrap()
    .unwrap();
    assert!(index.storage.pairs_block_index.is_some());
    drop(index);

    // An absent sidecar (segment built before it was introduced): `preopen`
    // must not fail on the missing file and `open` must fall back.
    let mut cached_fs = CachedFs::new(fs, temp_dir.path()).unwrap();
    cached_fs.cache_file_info().unwrap();
    assert!(
        OnDiskNumericIndex::<FloatPayloadType, Storage>::preopen(
            &cached_fs,
            temp_dir.path(),
            Memory::Cached,
        )
        .unwrap()
    );
    let index = OnDiskNumericIndex::<FloatPayloadType, Storage>::open(
        &cached_fs,
        temp_dir.path(),
        Memory::Cached,
        &deleted,
    )
    .unwrap()
    .unwrap();
    assert!(index.storage.pairs_block_index.is_none());
}

/// Regression test for #11379: a float bound past the `i64` range was
/// saturated by `as i64`, so `lt: 1e20` became `< i64::MAX` and dropped
/// `i64::MAX`, while `gte: 1e20` became `>= i64::MAX` and matched it. The
/// indexed path must agree with the plain `f64` comparison for such bounds.
#[test]
fn test_integer_index_range_bounds_past_i64() {
    use crate::types::IntPayloadType;

    let temp_dir = Builder::new()
        .prefix("test_integer_index_range_bounds_past_i64")
        .tempdir()
        .unwrap();

    let mut builder = NumericIndex::<IntPayloadType, IntPayloadType>::builder_gridstore(
        temp_dir.path().to_path_buf(),
    );
    builder.init().unwrap();

    let _scope = ambient::test_guard();
    let values = [
        Value::from(i64::MIN),
        Value::from(1_i64),
        Value::from(i64::MAX),
    ];
    for (id, value) in values.iter().enumerate() {
        builder.add_point(id as PointOffsetType, &[value]).unwrap();
    }
    let index = builder.finalize().unwrap();

    let run = |range: Range<FloatPayloadType>| -> Vec<PointOffsetType> {
        let cond = FieldCondition::new_range(JsonPath::new("price"), range.map(OrderedFloat::from));
        let mut ids: Vec<_> = index.inner().filter(&cond).unwrap().unwrap().collect();
        ids.sort();
        ids
    };

    assert_eq!(
        run(Range {
            gt: Some(-1e20),
            ..Default::default()
        }),
        vec![0, 1, 2],
        "gt: -1e20 must match every value, including i64::MIN",
    );
    assert_eq!(
        run(Range {
            lt: Some(1e20),
            ..Default::default()
        }),
        vec![0, 1, 2],
        "lt: 1e20 must match every value, including i64::MAX",
    );
    assert_eq!(
        run(Range {
            gte: Some(1e20),
            ..Default::default()
        }),
        Vec::<PointOffsetType>::new(),
        "gte: 1e20 must match nothing",
    );
    assert_eq!(
        run(Range {
            lte: Some(-1e20),
            ..Default::default()
        }),
        Vec::<PointOffsetType>::new(),
        "lte: -1e20 must match nothing",
    );
}
