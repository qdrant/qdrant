use std::borrow::Borrow;
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsStr;
use std::hint::black_box;
use std::path::Path;

use blobstore::Blob;
use common::ambient;
use common::ambient::hw::{self, HwMetric};
use common::bitvec::BitVec;
use common::condition_checker::ConditionChecker as _;
use common::types::PointOffsetType;
use ecow::EcoString;
use indexmap::IndexSet;
use rstest::rstest;
use serde_json::Value;
use tempfile::Builder;
use uuid::Uuid;

use super::MapIndex;
use super::key::MapIndexKey;
use super::prefix_index::PREFIX_INDEX_PATH;
use super::read_ops::MapIndexRead;
use crate::index::field_index::{
    CardinalityEstimation, FieldIndex, FieldIndexBuilderTrait, PayloadFieldIndex,
    PayloadFieldIndexRead, ValueIndexer,
};
use crate::json_path::JsonPath;
use crate::types::{
    AnyVariants, FieldCondition, IntPayloadType, Match, Memory, PayloadKeyType, UuidIntType,
};

/// Generous default size for the deleted-points bitslice used in tests.
///
/// Must be larger than the stored mmap deletion bitslice for any test in
/// this file (which is sized to the highest point id, rounded up to a
/// `usize` boundary). 4096 bits comfortably covers all current tests.
const TEST_DELETED_BITS: usize = 4096;

/// All-zero deletion bitslice for tests that don't care about deletions.
fn empty_deleted() -> BitVec {
    BitVec::repeat(false, TEST_DELETED_BITS)
}

/// Deletion bitslice with specific points marked as deleted.
fn deleted_with(points: &[PointOffsetType]) -> BitVec {
    let mut v = empty_deleted();
    for &p in points {
        v.set(p as usize, true);
    }
    v
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum IndexType {
    MutableGridstore,
    Mmap,
    RamMmap,
}

fn save_map_index<N>(
    data: &[Vec<<N as MapIndexKey>::Owned>],
    path: &Path,
    index_type: IndexType,
    into_value: impl Fn(&<N as MapIndexKey>::Owned) -> Value,
) where
    N: MapIndexKey + ?Sized,
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
    MapIndex<N>: PayloadFieldIndex + ValueIndexer,
    <MapIndex<N> as ValueIndexer>::ValueType: Into<<N as MapIndexKey>::Owned>,
{
    save_map_index_with::<N>(data, path, index_type, into_value, true)
}

/// [`save_map_index`] with the `prefix` index option under test.
fn save_map_index_with<N>(
    data: &[Vec<<N as MapIndexKey>::Owned>],
    path: &Path,
    index_type: IndexType,
    into_value: impl Fn(&<N as MapIndexKey>::Owned) -> Value,
    prefix_index: bool,
) where
    N: MapIndexKey + ?Sized,
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
    MapIndex<N>: PayloadFieldIndex + ValueIndexer,
    <MapIndex<N> as ValueIndexer>::ValueType: Into<<N as MapIndexKey>::Owned>,
{
    let _scope = ambient::test_guard();

    match index_type {
        IndexType::MutableGridstore => {
            let mut builder = MapIndex::<N>::builder_mutable(path.to_path_buf(), prefix_index);
            builder.init().unwrap();
            for (idx, values) in data.iter().enumerate() {
                let values: Vec<Value> = values.iter().map(&into_value).collect();
                let values: Vec<_> = values.iter().collect();
                builder.add_point(idx as PointOffsetType, &values).unwrap();
            }
            builder.finalize().unwrap();
        }
        IndexType::Mmap | IndexType::RamMmap => {
            let mut builder = MapIndex::<N>::builder_immutable(
                path,
                Memory::Pinned,
                &empty_deleted(),
                prefix_index,
            );
            builder.init().unwrap();
            for (idx, values) in data.iter().enumerate() {
                let values: Vec<Value> = values.iter().map(&into_value).collect();
                let values: Vec<_> = values.iter().collect();
                builder.add_point(idx as PointOffsetType, &values).unwrap();
            }
            builder.finalize().unwrap();
        }
    }
}

fn load_map_index<N: MapIndexKey + ?Sized>(
    data: &[Vec<<N as MapIndexKey>::Owned>],
    path: &Path,
    index_type: IndexType,
) -> MapIndex<N>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    load_map_index_with(data, path, index_type, true)
}

/// [`load_map_index`] with the `prefix` index option under test. Only the
/// mutable variant takes it at load time; the others read the prefix index
/// file written at build time.
fn load_map_index_with<N: MapIndexKey + ?Sized>(
    data: &[Vec<<N as MapIndexKey>::Owned>],
    path: &Path,
    index_type: IndexType,
    prefix_index: bool,
) -> MapIndex<N>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    let index = match index_type {
        IndexType::MutableGridstore => {
            MapIndex::<N>::new_mutable(path.to_path_buf(), true, prefix_index)
                .unwrap()
                .unwrap()
        }
        IndexType::Mmap => MapIndex::<N>::new_immutable(path, Memory::Cold, &empty_deleted())
            .unwrap()
            .unwrap(),
        IndexType::RamMmap => MapIndex::<N>::new_immutable(path, Memory::Pinned, &empty_deleted())
            .unwrap()
            .unwrap(),
    };
    let _scope = ambient::test_guard();
    for (idx, values) in data.iter().enumerate() {
        let index_values: HashSet<<N as MapIndexKey>::Owned> = index
            .get_values(idx as PointOffsetType)
            .unwrap()
            .unwrap()
            .map(|v| MapIndexKey::to_owned(v.as_ref()))
            .collect();
        let index_values: HashSet<&N> = index_values.iter().map(|v| v.borrow()).collect();
        let check_values: HashSet<&N> = values.iter().map(|v| v.borrow()).collect();
        assert_eq!(index_values, check_values);
    }

    index
}

#[test]
fn test_uuid_payload_index() {
    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    let mut builder = MapIndex::<UuidIntType>::builder_immutable(
        temp_dir.path(),
        Memory::Pinned,
        &empty_deleted(),
        false,
    );

    builder.init().unwrap();

    let _scope = ambient::test_guard();

    let uuid: Value = Value::String("baa56dfc-e746-4ec1-bf50-94822535a46c".to_string());

    for idx in 0..100 {
        builder.add_point(idx as PointOffsetType, &[&uuid]).unwrap();
    }

    let index = builder.finalize().unwrap();

    index
        .for_each_payload_block(50, PayloadKeyType::new("test_uuid"), &mut |block| {
            black_box(block);
            Ok(())
        })
        .unwrap();
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_index_non_ascending_insertion(#[case] on_disk: bool) {
    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    let mut builder = MapIndex::<IntPayloadType>::builder_immutable(
        temp_dir.path(),
        Memory::from_on_disk_heap(on_disk),
        &empty_deleted(),
        false,
    );
    builder.init().unwrap();

    let data = [vec![1, 2, 3, 4, 5, 6], vec![25], vec![10, 11]];

    let _scope = ambient::test_guard();

    for (idx, values) in data.iter().enumerate().rev() {
        let values: Vec<Value> = values.iter().map(|i| (*i).into()).collect();
        let values: Vec<_> = values.iter().collect();
        builder.add_point(idx as PointOffsetType, &values).unwrap();
    }

    let index = builder.finalize().unwrap();
    for (idx, values) in data.into_iter().enumerate().rev() {
        // values themselves don't promise any particular order
        // so we only compare the set of values.
        let values = HashSet::from_iter(values);
        let res: HashSet<_> = index
            .get_values(idx as u32)
            .unwrap()
            .unwrap()
            .map(|i| *i as i32)
            .collect();
        assert_eq!(res, values);
    }
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_int_disk_map_index(#[case] index_type: IndexType) {
    let data = vec![
        vec![1, 2, 3, 4, 5, 6],
        vec![1, 2, 3, 4, 5, 6],
        vec![13, 14, 15, 16, 17, 18],
        vec![19, 20, 21, 22, 23, 24],
        vec![25],
    ];

    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    save_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type, |v| (*v).into());
    let index = load_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type);

    assert!(
        !index
            .except_cardinality(&IndexSet::<IntPayloadType>::new())
            .unwrap()
            .equals_min_exp_max(&CardinalityEstimation::exact(0))
    );
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_string_disk_map_index(#[case] index_type: IndexType) {
    let data = vec![
        vec![
            EcoString::from("AABB"),
            EcoString::from("UUFF"),
            EcoString::from("IIBB"),
        ],
        vec![
            EcoString::from("PPMM"),
            EcoString::from("QQXX"),
            EcoString::from("YYBB"),
        ],
        vec![
            EcoString::from("FFMM"),
            EcoString::from("IICC"),
            EcoString::from("IIBB"),
        ],
        vec![
            EcoString::from("AABB"),
            EcoString::from("UUFF"),
            EcoString::from("IIBB"),
        ],
        vec![EcoString::from("PPGG")],
    ];

    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| v.to_string().into());
    let index = load_map_index::<str>(&data, temp_dir.path(), index_type);

    assert!(
        !index
            .except_cardinality(&IndexSet::<String>::new())
            .unwrap()
            .equals_min_exp_max(&CardinalityEstimation::exact(0))
    );
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_empty_index(#[case] index_type: IndexType) {
    let data: Vec<Vec<EcoString>> = vec![];

    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| v.to_string().into());
    let index = load_map_index::<str>(&data, temp_dir.path(), index_type);

    assert!(
        index
            .except_cardinality(&IndexSet::<String>::new())
            .unwrap()
            .equals_min_exp_max(&CardinalityEstimation::exact(0))
    );
}

/// Test that `get_values` on an on-disk mmap index actually increments the hardware counter.
#[test]
fn test_mmap_get_values_hw_counter() {
    let _scope = ambient::test_guard();
    let data = vec![vec![1i64, 2, 3], vec![4, 5], vec![6]];

    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    save_map_index::<IntPayloadType>(&data, temp_dir.path(), IndexType::Mmap, |v| (*v).into());
    let index = load_map_index::<IntPayloadType>(&data, temp_dir.path(), IndexType::Mmap);

    for idx in 0..data.len() {
        let _values: Vec<_> = index
            .get_values(idx as PointOffsetType)
            .unwrap()
            .unwrap()
            .collect();
    }

    assert!(
        hw::pending()[HwMetric::PayloadIndexIoRead] > 0,
        "Expected on-disk mmap get_values to track payload index IO reads, but counter was 0"
    );

    let temp_dir2 = Builder::new().prefix("store_dir").tempdir().unwrap();
    save_map_index::<IntPayloadType>(&data, temp_dir2.path(), IndexType::RamMmap, |v| (*v).into());
    let index2 = load_map_index::<IntPayloadType>(&data, temp_dir2.path(), IndexType::RamMmap);

    let _scope2 = ambient::test_guard();
    for idx in 0..data.len() {
        let _values: Vec<_> = index2
            .get_values(idx as PointOffsetType)
            .unwrap()
            .unwrap()
            .collect();
    }

    assert_eq!(
        hw::pending()[HwMetric::PayloadIndexIoRead],
        0,
        "Expected RAM mmap get_values NOT to track IO reads, but counter was non-zero"
    );
}

/// Reload contract: runtime deletions are not persisted by the mmap map
/// index. Callers must re-supply the deletion bitslice on reload.
///
/// Test data is chosen so that every value retains at least one live
/// point after deletions — otherwise `ImmutableMapIndex::open_mmap` hits a
/// pre-existing debug-only assertion when a value's slice becomes empty.
#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_map_index_reload(#[case] index_type: IndexType) {
    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    let data: Vec<Vec<IntPayloadType>> = vec![
        vec![1, 2], // id 0
        vec![1],    // id 1
        vec![2],    // id 2
        vec![1, 3], // id 3
        vec![2, 3], // id 4
        vec![3],    // id 5
    ];

    {
        save_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type, |v| (*v).into());
        let mut index = load_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type);
        index.remove_point(1).unwrap();
        index.remove_point(2).unwrap();
        index.remove_point(5).unwrap();
        index.flusher()().unwrap();
        assert_eq!(index.get_indexed_points(), 3);
        drop(index);
    }

    let deleted = deleted_with(&[1, 2, 5]);
    let new_index = match index_type {
        IndexType::MutableGridstore => {
            MapIndex::<IntPayloadType>::new_mutable(temp_dir.path().to_path_buf(), true, false)
                .unwrap()
                .unwrap()
        }
        IndexType::Mmap => {
            MapIndex::<IntPayloadType>::new_immutable(temp_dir.path(), Memory::Cold, &deleted)
                .unwrap()
                .unwrap()
        }
        IndexType::RamMmap => {
            MapIndex::<IntPayloadType>::new_immutable(temp_dir.path(), Memory::Pinned, &deleted)
                .unwrap()
                .unwrap()
        }
    };

    assert_eq!(new_index.get_indexed_points(), 3);

    let _scope = ambient::test_guard();
    for id in [1u32, 2, 5] {
        assert_eq!(
            new_index.values_count(id).unwrap(),
            0,
            "deleted point {id} should have no values after reload",
        );
    }
    for id in [0u32, 3, 4] {
        assert!(
            new_index.values_count(id).unwrap() > 0,
            "live point {id} should have values after reload",
        );
    }

    let mut hits: Vec<PointOffsetType> = new_index.get_iterator(&1).unwrap().collect();
    hits.sort();
    assert_eq!(hits, vec![0, 3]);

    let mut hits: Vec<PointOffsetType> = new_index.get_iterator(&2).unwrap().collect();
    hits.sort();
    assert_eq!(hits, vec![0, 4]);

    let mut hits: Vec<PointOffsetType> = new_index.get_iterator(&3).unwrap().collect();
    hits.sort();
    assert_eq!(hits, vec![3, 4]);
}

/// Regression test: when reloading an mmap map index with a `deleted_points`
/// bitslice shorter than `point_to_values.len()`, missing entries must
/// default to live, not deleted. Empty-payload bits from the on-disk
/// `deleted.bin` and any deletions encoded inside the short bitslice must
/// still be honored.
#[rstest]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_map_index_reload_short_deleted_bitslice(#[case] index_type: IndexType) {
    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();

    let data: Vec<Vec<IntPayloadType>> = vec![
        vec![1],    // id 0
        vec![1, 2], // id 1
        vec![],     // id 2 — empty payload
        vec![2, 3], // id 3
        vec![3],    // id 4
    ];

    save_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type, |v| (*v).into());

    let mut short_deleted = BitVec::repeat(false, 2);
    short_deleted.set(1, true);

    let new_index = match index_type {
        IndexType::Mmap => {
            MapIndex::<IntPayloadType>::new_immutable(temp_dir.path(), Memory::Cold, &short_deleted)
                .unwrap()
                .unwrap()
        }
        IndexType::RamMmap => MapIndex::<IntPayloadType>::new_immutable(
            temp_dir.path(),
            Memory::Pinned,
            &short_deleted,
        )
        .unwrap()
        .unwrap(),
        IndexType::MutableGridstore => unreachable!(),
    };

    let _scope = ambient::test_guard();

    assert!(
        new_index.values_count(0).unwrap() > 0,
        "id 0 should be live"
    );
    assert_eq!(
        new_index.values_count(1).unwrap(),
        0,
        "id 1 deleted via bitslice"
    );
    assert_eq!(
        new_index.values_count(2).unwrap(),
        0,
        "id 2 deleted via build-time empty"
    );
    assert!(
        new_index.values_count(3).unwrap() > 0,
        "id 3 should be live (beyond bitslice)"
    );
    assert!(
        new_index.values_count(4).unwrap() > 0,
        "id 4 should be live (beyond bitslice)"
    );

    let mut hits: Vec<PointOffsetType> = new_index.get_iterator(&2).unwrap().collect();
    hits.sort();
    assert_eq!(hits, vec![3]);
}

/// Run `for_values_map` for the given keys and collect `value -> sorted ids`.
/// Batched reads (the on-disk variant) may invoke the callback out of order, so
/// we sort each posting and key by a `BTreeMap`.
fn collect_for_values_map(
    index: &MapIndex<IntPayloadType>,
    keys: &[IntPayloadType],
) -> BTreeMap<IntPayloadType, Vec<PointOffsetType>> {
    let _scope = ambient::test_guard();
    let mut out = BTreeMap::new();
    MapIndexRead::for_values_map(index, keys.iter(), |key, ids| {
        let mut ids: Vec<PointOffsetType> = ids.collect();
        ids.sort_unstable();
        out.insert(*key, ids);
        Ok(())
    })
    .unwrap();
    out
}

/// The on-disk variant overrides `for_values_map` with a batched read; assert it
/// agrees with the in-memory variants (which use the default per-key impl) and
/// with the directly-computed expectation.
#[test]
fn test_for_values_map_congruence() {
    // Points 0..5; value 3 spans three points, value 6 only one.
    #[rustfmt::skip]
    let data = vec![
        vec![1, 2, 3],
        vec![2, 3, 4],
        vec![3],
        vec![6],
        vec![1, 5],
    ];
    // Present values (multi- and single-point) plus an absent one (99), which
    // must still be reported with an empty posting.
    let query = [1, 2, 3, 4, 5, 99];

    let expected: BTreeMap<IntPayloadType, Vec<PointOffsetType>> = query
        .iter()
        .map(|&q| {
            let ids = data
                .iter()
                .enumerate()
                .filter(|(_, vals)| vals.contains(&q))
                .map(|(i, _)| i as PointOffsetType)
                .collect();
            (q, ids)
        })
        .collect();

    for index_type in [
        IndexType::MutableGridstore,
        IndexType::Mmap,
        IndexType::RamMmap,
    ] {
        let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
        save_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type, |v| (*v).into());
        let index = load_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type);

        let result = collect_for_values_map(&index, &query);
        assert_eq!(result, expected, "mismatch for {index_type:?}");
    }
}

/// The batched on-disk `for_values_map` must drop deleted points from postings,
/// mirroring `get_iterator`.
#[test]
fn test_for_values_map_on_disk_deleted() {
    let data = vec![vec![1, 2, 3], vec![2, 3, 4], vec![3], vec![1, 5]];

    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    save_map_index::<IntPayloadType>(&data, temp_dir.path(), IndexType::Mmap, |v| (*v).into());

    // Load the on-disk variant with points 0 and 2 marked deleted.
    let deleted = deleted_with(&[0, 2]);
    let index = MapIndex::<IntPayloadType>::new_immutable(temp_dir.path(), Memory::Cold, &deleted)
        .unwrap()
        .unwrap();
    assert!(matches!(index, MapIndex::OnDisk(_)));

    let result = collect_for_values_map(&index, &[1, 2, 3, 4, 5]);

    // Postings with deleted points {0, 2} removed.
    let expected: BTreeMap<IntPayloadType, Vec<PointOffsetType>> = [
        (1, vec![3]),
        (2, vec![1]),
        (3, vec![1]),
        (4, vec![1]),
        (5, vec![3]),
    ]
    .into_iter()
    .collect();
    assert_eq!(result, expected);
}

// --- Prefix matching ---

/// Ground truth for a prefix match: points with at least one value starting
/// with the prefix.
fn naive_prefix_points(data: &[Vec<EcoString>], prefix: &str) -> Vec<PointOffsetType> {
    data.iter()
        .enumerate()
        .filter(|(_, values)| values.iter().any(|value| value.starts_with(prefix)))
        .map(|(idx, _)| idx as PointOffsetType)
        .collect()
}

fn prefix_test_data() -> Vec<Vec<EcoString>> {
    [
        vec!["https://qdrant.tech", "https://qdrant.tech/docs"],
        vec!["https://qdrant.tech"],
        vec!["https://example.com"],
        vec!["http://example.com", "tag"],
        vec!["tags"],
        vec!["αβγ", "αβδ"],
        vec!["tag"],
    ]
    .into_iter()
    .map(|values| values.into_iter().map(EcoString::from).collect())
    .collect()
}

const PREFIX_PROBES: &[&str] = &[
    "",
    "h",
    "http",
    "http://",
    "https://",
    "https://qdrant.",
    "https://qdrant.tech",
    "https://qdrant.tech/docs/deep",
    "tag",
    "tags",
    "tagz",
    "α",
    "αβ",
    "αβγ",
    "nonexistent",
];

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_str_prefix_match(#[case] index_type: IndexType) {
    let temp_dir = Builder::new().prefix("prefix_index_dir").tempdir().unwrap();
    let data = prefix_test_data();
    let _scope = ambient::test_guard();

    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| v.to_string().into());
    let index: MapIndex<str> = load_map_index(&data, temp_dir.path(), index_type);

    for prefix in PREFIX_PROBES {
        let expected = naive_prefix_points(&data, prefix);
        let condition = FieldCondition::new_match(JsonPath::new("test"), Match::new_prefix(prefix));

        // Filter iterator parity with the naive scan.
        let mut result: Vec<PointOffsetType> = index
            .filter(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("prefix {prefix:?} must be served by the index"))
            .collect();
        result.sort_unstable();
        assert_eq!(result, expected, "prefix {prefix:?}");

        // Cardinality bounds contain the true count (no deletions here, so
        // even on-disk counts are accurate).
        let estimation = index
            .estimate_cardinality(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("prefix {prefix:?} must be estimated by the index"));
        assert!(
            estimation.min <= expected.len() && expected.len() <= estimation.max,
            "prefix {prefix:?}: {} not in [{}, {}]",
            expected.len(),
            estimation.min,
            estimation.max,
        );

        // Condition checker parity (forward index path).
        let checker = index.condition_checker(&condition).unwrap().unwrap();
        for idx in 0..data.len() as PointOffsetType {
            assert_eq!(
                checker.check(idx).unwrap(),
                expected.contains(&idx),
                "prefix {prefix:?}, point {idx}",
            );
        }
    }
}

// --- Substring matching ---

/// Ground truth for a substring match: points with at least one value
/// containing the substring.
fn naive_substring_points(data: &[Vec<EcoString>], substring: &str) -> Vec<PointOffsetType> {
    data.iter()
        .enumerate()
        .filter(|(_, values)| values.iter().any(|value| value.contains(substring)))
        .map(|(idx, _)| idx as PointOffsetType)
        .collect()
}

const SUBSTRING_PROBES: &[&str] = &[
    "",
    "qdrant",
    "example.com",
    "://",
    "tech/docs",
    "ag",
    "tags",
    "TAG",
    "β",
    "βδ",
    "nonexistent",
];

/// Substring matching is served by every keyword index variant carrying a
/// key dictionary, through a full scan of it.
#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_str_substring_match(#[case] index_type: IndexType) {
    let temp_dir = Builder::new()
        .prefix("substring_index_dir")
        .tempdir()
        .unwrap();
    let data = prefix_test_data();
    let _scope = ambient::test_guard();

    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| v.to_string().into());
    let index: MapIndex<str> = load_map_index(&data, temp_dir.path(), index_type);

    for substring in SUBSTRING_PROBES {
        let expected = naive_substring_points(&data, substring);
        let condition =
            FieldCondition::new_match(JsonPath::new("test"), Match::new_substring(substring));

        let mut result: Vec<PointOffsetType> = index
            .filter(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("substring {substring:?} must be served by the index"))
            .collect();
        result.sort_unstable();
        assert_eq!(result, expected, "substring {substring:?}");

        // Counting the matching keys would cost the scan itself, so a
        // substring condition reports the uninformed estimate — it only
        // claims to be able to produce the points, not how many.
        let estimation = index
            .estimate_cardinality(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("substring {substring:?} must be estimated by the index"));
        assert_eq!(
            (estimation.min, estimation.max),
            (0, data.len()),
            "substring {substring:?}",
        );
        assert!(
            !estimation.primary_clauses.is_empty(),
            "substring {substring:?} must stay usable as a primary clause",
        );

        let checker = index.condition_checker(&condition).unwrap().unwrap();
        for idx in 0..data.len() as PointOffsetType {
            assert_eq!(
                checker.check(idx).unwrap(),
                expected.contains(&idx),
                "substring {substring:?}, point {idx}",
            );
        }
    }
}

/// An index built *without* the prefix option has no key dictionary. A prefix
/// condition is then declined by the index outright, while a substring
/// condition — which scans the whole dictionary anyway — is served by
/// enumerating the keys of the map index itself. Both keep the per-point
/// condition checker.
#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_str_match_without_dictionary(#[case] index_type: IndexType) {
    let temp_dir = Builder::new().prefix("no_prefix_index").tempdir().unwrap();
    let data = prefix_test_data();
    let _scope = ambient::test_guard();

    save_map_index_with::<str>(
        &data,
        temp_dir.path(),
        index_type,
        |v| v.to_string().into(),
        false, // no key dictionary
    );
    let index: MapIndex<str> = load_map_index_with(&data, temp_dir.path(), index_type, false);

    // Prefix matching is declined without a dictionary: no filter iterator, no
    // estimate, only the per-point checker.
    for prefix in PREFIX_PROBES {
        let condition = FieldCondition::new_match(JsonPath::new("test"), Match::new_prefix(prefix));
        assert!(
            index.filter(&condition).unwrap().is_none(),
            "prefix {prefix:?}",
        );
        assert!(
            index.estimate_cardinality(&condition).unwrap().is_none(),
            "prefix {prefix:?}",
        );

        let expected = naive_prefix_points(&data, prefix);
        let checker = index.condition_checker(&condition).unwrap().unwrap();
        for idx in 0..data.len() as PointOffsetType {
            assert_eq!(
                checker.check(idx).unwrap(),
                expected.contains(&idx),
                "prefix {prefix:?}, point {idx}",
            );
        }
    }

    // Substring matching falls back to a scan of the map index keys, which must
    // agree with the dictionary-backed path.
    for substring in SUBSTRING_PROBES {
        let expected = naive_substring_points(&data, substring);
        let condition =
            FieldCondition::new_match(JsonPath::new("test"), Match::new_substring(substring));

        let mut result: Vec<PointOffsetType> = index
            .filter(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("substring {substring:?} must be served by the index"))
            .collect();
        result.sort_unstable();
        assert_eq!(result, expected, "substring {substring:?}");

        // Counting the matching keys would cost the scan itself, so a
        // substring condition reports the uninformed estimate — it only
        // claims to be able to produce the points, not how many.
        let estimation = index
            .estimate_cardinality(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("substring {substring:?} must be estimated by the index"));
        assert_eq!(
            (estimation.min, estimation.max),
            (0, data.len()),
            "substring {substring:?}",
        );
        assert!(
            !estimation.primary_clauses.is_empty(),
            "substring {substring:?} must stay usable as a primary clause",
        );

        let checker = index.condition_checker(&condition).unwrap().unwrap();
        for idx in 0..data.len() as PointOffsetType {
            assert_eq!(
                checker.check(idx).unwrap(),
                expected.contains(&idx),
                "substring {substring:?}, point {idx}",
            );
        }
    }
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_str_prefix_match_after_deletion(#[case] index_type: IndexType) {
    let temp_dir = Builder::new().prefix("prefix_index_dir").tempdir().unwrap();
    let mut data = prefix_test_data();
    let _scope = ambient::test_guard();

    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| v.to_string().into());
    let mut index: MapIndex<str> = load_map_index(&data, temp_dir.path(), index_type);

    // Delete two points, one of which held the only "http://" value.
    for deleted in [1, 3] {
        index.remove_point(deleted).unwrap();
        data[deleted as usize].clear();
    }

    for prefix in PREFIX_PROBES {
        let expected = naive_prefix_points(&data, prefix);
        let condition = FieldCondition::new_match(JsonPath::new("test"), Match::new_prefix(prefix));
        let mut result: Vec<PointOffsetType> = index
            .filter(&condition)
            .unwrap()
            .unwrap_or_else(|| panic!("prefix {prefix:?} must be served by the index"))
            .collect();
        result.sort_unstable();
        assert_eq!(result, expected, "prefix {prefix:?}");
    }
}

/// Prefix payload blocks follow the geo index principle (`large_hashes`):
/// only the *smallest* heavy subsets produce blocks, so prefix blocks are
/// disjoint from each other and from the exact-value blocks.
#[test]
fn test_str_prefix_payload_blocks() {
    let _scope = ambient::test_guard();
    let temp_dir = Builder::new().prefix("prefix_index_dir").tempdir().unwrap();
    // 4 points per qdrant url (8 under "https://qdrant.tech" total, sharing
    // "https://" with 4 more), 4 under "tag*".
    let data: Vec<Vec<EcoString>> = [
        ["https://qdrant.tech/docs"; 4].as_slice(),
        ["https://qdrant.tech/blog"; 4].as_slice(),
        ["https://example.com"; 4].as_slice(),
        ["tag"; 2].as_slice(),
        ["tags"; 2].as_slice(),
    ]
    .into_iter()
    .flatten()
    .map(|value| vec![EcoString::from(*value)])
    .collect();

    save_map_index::<str>(&data, temp_dir.path(), IndexType::Mmap, |v| {
        v.to_string().into()
    });
    let index: MapIndex<str> = load_map_index(&data, temp_dir.path(), IndexType::Mmap);

    let mut prefix_blocks = Vec::new();
    let mut value_blocks = Vec::new();
    index
        .for_each_payload_block(3, JsonPath::new("test"), &mut |block| {
            match block.condition.r#match.as_ref().unwrap() {
                Match::Prefix(prefix) => {
                    prefix_blocks.push((prefix.prefix.clone(), block.cardinality));
                }
                Match::Value(_)
                | Match::Text(_)
                | Match::TextAny(_)
                | Match::Phrase(_)
                | Match::Substring(_)
                | Match::Any(_)
                | Match::Except(_) => value_blocks.push(block.cardinality),
            }
            Ok(())
        })
        .unwrap();

    // Heavy branching nodes are "https://" (12), "https://qdrant.tech/" (8)
    // and "tag" (4), but the first two contain heavy exact values (each url
    // has 4 > 3 postings and gets its own exact-value block), so they are
    // suppressed — only the smallest heavy subset produces a block. "tag"
    // covers only light values (2 postings each) and is emitted.
    assert_eq!(prefix_blocks, vec![("tag".to_string(), 4)]);
    // Exact-value blocks are unaffected: the three urls with 4 postings each.
    assert_eq!(value_blocks, vec![4, 4, 4]);
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_str_prefix_payload_blocks_utf8(#[case] index_type: IndexType) {
    let _scope = ambient::test_guard();
    let temp_dir = Builder::new().prefix("prefix_index_dir").tempdir().unwrap();
    let data: Vec<Vec<EcoString>> = ["az", "az", "aé", "aê", "bz", "bé", "bê", "céa", "céb"]
        .into_iter()
        .map(|value| vec![EcoString::from(value)])
        .collect();

    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| v.to_string().into());
    let index = FieldIndex::KeywordIndex(load_map_index(&data, temp_dir.path(), index_type));
    let key = JsonPath::new("test");

    let mut prefix_blocks = Vec::new();
    let mut value_blocks = Vec::new();
    index
        .for_each_payload_block(1, key.clone(), &mut |block| {
            if let Some(Match::Prefix(prefix)) = &block.condition.r#match {
                let points = index.filter(&block.condition)?.unwrap().count();
                prefix_blocks.push((prefix.prefix.clone(), block.cardinality, points));
            } else {
                value_blocks.push((block.condition, block.cardinality));
            }
            Ok(())
        })
        .unwrap();

    // The heavy exact value suppresses the whole "a" prefix. All three "b"
    // values belong to one block, and "cé" ends at a valid character boundary.
    assert_eq!(
        value_blocks,
        vec![(FieldCondition::new_match(key, "az".to_string().into()), 2)]
    );
    assert_eq!(
        prefix_blocks,
        vec![("b".to_string(), 3, 3), ("cé".to_string(), 2, 2)]
    );
}

/// `prefix_index.bin` must be tracked by `files()` / `immutable_files()`
/// (snapshot manifest) exactly when the index is built with the prefix
/// option.
#[rstest]
#[case(false)]
#[case(true)]
fn test_prefix_index_file_tracking(#[case] with_prefix: bool) {
    let temp_dir = Builder::new().prefix("prefix_index_dir").tempdir().unwrap();
    let data = prefix_test_data();
    let _scope = ambient::test_guard();

    let mut builder = MapIndex::<str>::builder_immutable(
        temp_dir.path(),
        Memory::Pinned,
        &empty_deleted(),
        with_prefix,
    );
    builder.init().unwrap();
    for (idx, values) in data.iter().enumerate() {
        let values: Vec<Value> = values.iter().map(|v| v.to_string().into()).collect();
        let values: Vec<_> = values.iter().collect();
        builder.add_point(idx as PointOffsetType, &values).unwrap();
    }
    let index = builder.finalize().unwrap();

    let tracks_file = |files: &[std::path::PathBuf]| {
        files
            .iter()
            .any(|file| file.file_name() == Some(OsStr::new(PREFIX_INDEX_PATH)))
    };

    assert_eq!(tracks_file(&index.files()), with_prefix);
    assert_eq!(tracks_file(&index.immutable_files()), with_prefix);
    // The file must actually exist on disk to be snapshottable.
    assert_eq!(
        temp_dir.path().join(PREFIX_INDEX_PATH).exists(),
        with_prefix
    );
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_except_cardinality_with_absent_and_deleted_values(#[case] index_type: IndexType) {
    let _scope = ambient::test_guard();
    // Segment only contains keys 10 and 20 (plus key 30 whose only point is deleted),
    // while the `except` filter includes keys absent from this segment (1..=5).
    let data = vec![vec![10i64], vec![10], vec![20], vec![30]];

    let temp_dir = Builder::new()
        .prefix("except_absent_dir")
        .tempdir()
        .unwrap();
    save_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type, |v| (*v).into());
    let mut index = load_map_index::<IntPayloadType>(&data, temp_dir.path(), index_type);
    index.remove_point(3).unwrap();

    // Excluding absent values + 1 present value (10) leaves point 2 (value 20) matching.
    let excluded = IndexSet::from([1i64, 2, 3, 4, 5, 10]);
    let est = index.except_cardinality(&excluded).unwrap();
    assert_eq!(est.min, 1);
    if index_type != IndexType::Mmap {
        assert_eq!(est.max, 1);
    } else {
        assert!(est.min <= est.exp && est.exp <= est.max);
    }

    // Excluding all keys in the segment (10, 20, 30) yields exact 0 across all storage types.
    let excluded_all = IndexSet::from([10i64, 20, 30]);
    let est_zero = index.except_cardinality(&excluded_all).unwrap();
    assert!(est_zero.equals_min_exp_max(&CardinalityEstimation::exact(0)));

    // Excluding only the live keys (10, 20) while deleted key 30 remains in the index
    // must not panic; MutableGridstore and RamMmap decrement `values_count` on delete so
    // they return exact 0 immediately.
    let excluded_live = IndexSet::from([10i64, 20]);
    let est_live = index.except_cardinality(&excluded_live).unwrap();
    if index_type != IndexType::Mmap {
        assert!(est_live.equals_min_exp_max(&CardinalityEstimation::exact(0)));
    } else {
        assert!(est_live.min <= est_live.exp && est_live.exp <= est_live.max);
    }

    // Multi-valued point [10, 20] with excluded [1, 2, 10] still matches via 20.
    let multi_data = vec![vec![10i64, 20]];
    let multi_dir = Builder::new().prefix("except_multi_dir").tempdir().unwrap();
    save_map_index::<IntPayloadType>(&multi_data, multi_dir.path(), index_type, |v| (*v).into());
    let multi_index = load_map_index::<IntPayloadType>(&multi_data, multi_dir.path(), index_type);
    let est_multi = multi_index
        .except_cardinality(&IndexSet::from([1i64, 2, 10]))
        .unwrap();
    assert_eq!(est_multi.min, 1);
    assert_eq!(est_multi.exp, 1);
    assert_eq!(est_multi.max, 1);
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_uuid_except_filter(#[case] index_type: IndexType) {
    let _scope = ambient::test_guard();
    let uuids: Vec<UuidIntType> = (1..=4).map(|i| i * 1_000_000_007).collect();
    // Enough points for the on-disk walk over the values to skip the postings.
    let data: Vec<Vec<UuidIntType>> = (0..10_000)
        .map(|point| match point % 4 {
            0 => vec![uuids[0]],
            1 => vec![uuids[0], uuids[1]],
            2 => vec![uuids[1], uuids[2], uuids[3]],
            _ => vec![uuids[2], uuids[3]],
        })
        .collect();
    let temp_dir = Builder::new().prefix("uuid_except_dir").tempdir().unwrap();
    let into_value = |uuid: &UuidIntType| Value::String(Uuid::from_u128(*uuid).to_string());
    save_map_index::<UuidIntType>(&data, temp_dir.path(), index_type, into_value);
    let mut index = load_map_index::<UuidIntType>(&data, temp_dir.path(), index_type);
    // Point 2 would match; a deleted point must not be returned.
    index.remove_point(2).unwrap();
    assert!(index.for_each_value_skips_postings());

    // The second set excludes most postings.
    for excluded in [vec![uuids[0]], vec![uuids[0], uuids[2], uuids[3]]] {
        let condition = FieldCondition::new_match(
            PayloadKeyType::new("test"),
            Match::new_except(AnyVariants::Strings(
                excluded
                    .iter()
                    .map(|uuid| Uuid::from_u128(*uuid).to_string())
                    .collect(),
            )),
        );
        let points: Vec<PointOffsetType> = index.filter(&condition).unwrap().unwrap().collect();

        let unique: HashSet<PointOffsetType> = points.iter().copied().collect();
        assert_eq!(unique.len(), points.len(), "a point is returned twice");
        let expected: HashSet<PointOffsetType> = (0..data.len() as PointOffsetType)
            .filter(|&point| {
                point != 2
                    && data[point as usize]
                        .iter()
                        .any(|uuid| !excluded.contains(uuid))
            })
            .collect();
        assert_eq!(unique, expected);
    }
}

#[rstest]
#[case(Memory::Cold)]
#[case(Memory::Cached)]
fn test_on_disk_count_per_value(#[case] memory: Memory) {
    let _scope = ambient::test_guard();
    let temp_dir = Builder::new().prefix("store_dir").tempdir().unwrap();
    let mut builder = MapIndex::<IntPayloadType>::builder_immutable(
        temp_dir.path(),
        memory,
        &deleted_with(&[5]),
        false,
    );
    builder.init().unwrap();
    // Value 1 gets [1, 3, 3, 5], with a repeated point. Value 2 gets [2], value 3 gets [0, 4].
    for (id, value) in [(0, 3), (1, 1), (2, 2), (3, 1), (3, 1), (4, 3), (5, 1)] {
        builder.add_point(id, &[&Value::from(value)]).unwrap();
    }
    let index = builder.finalize().unwrap();
    assert!(matches!(index, MapIndex::OnDisk(_)));

    let counts = |deferred_internal_id| {
        let mut counts = BTreeMap::new();
        MapIndexRead::for_each_count_per_value(&index, deferred_internal_id, |value, count| {
            counts.insert(*value, count);
            Ok(())
        })
        .unwrap();
        counts
    };
    assert_eq!(counts(None), BTreeMap::from([(1, 2), (2, 1), (3, 2)]));
    assert_eq!(counts(Some(3)), BTreeMap::from([(1, 1), (2, 1), (3, 1)]));
}

#[rstest]
#[case(IndexType::MutableGridstore)]
#[case(IndexType::Mmap)]
#[case(IndexType::RamMmap)]
fn test_except_filter_few_matches_at_high_offsets(#[case] index_type: IndexType) {
    let _scope = ambient::test_guard();
    let uuids: Vec<UuidIntType> = (1..=3).map(|i| i * 1_000_000_007).collect();
    let num_points = 10_000;
    let data: Vec<Vec<UuidIntType>> = (0..num_points)
        .map(|point| match num_points - point {
            1 | 3 => vec![uuids[0], uuids[1], uuids[2]],
            _ => vec![uuids[0]],
        })
        .collect();
    let temp_dir = Builder::new()
        .prefix("except_sparse_dir")
        .tempdir()
        .unwrap();
    let into_value = |uuid: &UuidIntType| Value::String(Uuid::from_u128(*uuid).to_string());
    save_map_index::<UuidIntType>(&data, temp_dir.path(), index_type, into_value);
    let index = load_map_index::<UuidIntType>(&data, temp_dir.path(), index_type);

    let excluded = Uuid::from_u128(uuids[0]).to_string();
    let condition = FieldCondition::new_match(
        PayloadKeyType::new("test"),
        Match::new_except(AnyVariants::Strings([excluded].into_iter().collect())),
    );
    let mut points: Vec<PointOffsetType> = index.filter(&condition).unwrap().unwrap().collect();
    points.sort_unstable();

    let last = num_points as PointOffsetType - 1;
    assert_eq!(points, vec![last - 2, last]);
}

#[test]
fn test_mutable_values_count_ignores_duplicate_values() {
    use super::mutable_map_index::in_memory::InMemoryMapIndex;

    let mut index = InMemoryMapIndex::<IntPayloadType>::empty(false);
    index.add_many_to_map(0, vec![1, 1, 2]);
    assert_eq!(index.get_values_count(), 2);

    index.remove_point(0);
    assert_eq!(index.get_values_count(), 0);
}

/// `except` checked against its excluded points read up front agrees with the plain
/// per-point checker, in every variant, for single- and multi-valued fields, with points
/// without values and a deleted point, and for both set representations.
#[rstest]
#[case(IndexType::MutableGridstore, false)]
#[case(IndexType::MutableGridstore, true)]
#[case(IndexType::Mmap, false)]
#[case(IndexType::Mmap, true)]
#[case(IndexType::RamMmap, false)]
#[case(IndexType::RamMmap, true)]
fn test_except_checker_reads_excluded(#[case] index_type: IndexType, #[case] multi_valued: bool) {
    use common::condition_checker::{ConditionChecker, assert_congruence};
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use crate::index::query_optimization::point_set::PointSetContext;
    use crate::types::{AnyVariants, Match};

    let _scope = ambient::test_guard();
    let keys = ["a", "b", "c", "d", "e"];
    let data: Vec<Vec<EcoString>> = (0..1000usize)
        .map(|point| {
            if point % 7 == 0 {
                return vec![];
            }
            let first = keys[point % keys.len()];
            if multi_valued && point % 3 == 0 {
                // Any other key than the first.
                let second = keys[(point + 1 + (point / 3) % (keys.len() - 1)) % keys.len()];
                vec![first.into(), second.into()]
            } else {
                vec![first.into()]
            }
        })
        .collect();
    let temp_dir = Builder::new().prefix("except_excluded").tempdir().unwrap();
    save_map_index::<str>(&data, temp_dir.path(), index_type, |v| {
        Value::String(v.to_string())
    });
    // Not `load_map_index`: its sanity check expects values for every point.
    let mut index = match index_type {
        IndexType::MutableGridstore => {
            MapIndex::<str>::new_mutable(temp_dir.path().to_path_buf(), true, false)
        }
        IndexType::Mmap => {
            MapIndex::<str>::new_immutable(temp_dir.path(), Memory::Cold, &empty_deleted())
        }
        IndexType::RamMmap => {
            MapIndex::<str>::new_immutable(temp_dir.path(), Memory::Pinned, &empty_deleted())
        }
    }
    .unwrap()
    .unwrap();
    // Point 1 holds "b" and matches every exclusion below that keeps "b".
    index.remove_point(1).unwrap();

    // Only the on-disk variant knows; the others answer from memory anyway.
    if index_type == IndexType::Mmap {
        assert_eq!(MapIndexRead::is_single_valued(&index), !multi_valued);
    }

    let total_points = data.len() + 10;
    let exclusions: [&[&str]; 5] = [&["a"], &["a", "b"], &["a", "b", "c", "d"], &[], &["zzz"]];
    for excluded in exclusions {
        let condition = FieldCondition::new_match(
            PayloadKeyType::new("test"),
            Match::new_except(AnyVariants::Strings(
                excluded.iter().map(|key| key.to_string()).collect(),
            )),
        );
        let plain = index.condition_checker(&condition).unwrap().unwrap();
        // Few checks: a sorted list; many: a bitset.
        for expected_checks in [0, 1_000_000] {
            let mut sizes = None;
            let mut plan = |found| {
                sizes = Some(found);
                Some(PointSetContext {
                    total_points,
                    expected_checks,
                })
            };
            let checker = index
                .except_checker(&condition, &mut plan)
                .unwrap()
                .expect("an except condition is served");
            let sizes = sizes.expect("plan consulted");
            let excluded_postings: usize = data
                .iter()
                .flatten()
                .filter(|value| excluded.contains(&value.as_str()))
                .count();
            // On-disk counts are from build time and still include the deleted point.
            let deleted_postings = usize::from(excluded.contains(&"b"));
            assert!(
                (excluded_postings - deleted_postings..=excluded_postings)
                    .contains(&sizes.excluded_postings),
                "{excluded:?}: {sizes:?}",
            );

            for point in 0..total_points as PointOffsetType {
                assert_eq!(
                    checker.check(point).unwrap(),
                    plain.check(point).unwrap(),
                    "point {point}, except {excluded:?}",
                );
            }
            assert!(!checker.check(1).unwrap(), "a deleted point never matches");
            let mut rng = StdRng::seed_from_u64(42);
            assert_congruence(&checker, total_points, &mut rng);
        }
    }

    // Any other condition is left to the other paths.
    let condition = FieldCondition::new_match(PayloadKeyType::new("test"), "a".to_string().into());
    let mut plan = |_| -> Option<PointSetContext> { panic!("not an except condition") };
    assert!(
        index
            .except_checker(&condition, &mut plan)
            .unwrap()
            .is_none()
    );
}
