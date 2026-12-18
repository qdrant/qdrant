// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use anyhow::{Context, Result, bail};
use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::condition_checker::ConditionChecker;
use common::flags::FeatureFlags;
use common::types::{DeferredBehavior, PointOffsetType};
use fnv::FnvBuildHasher;
use fs_err as fs;
use indexmap::IndexSet;
use itertools::Itertools;
use ordered_float::OrderedFloat;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::facets::{FacetParams, FacetValue};
use segment::data_types::index::{
    FloatIndexParams, FloatIndexType, GeoIndexParams, GeoIndexType, IntegerIndexParams,
    IntegerIndexType, KeywordIndexParams, KeywordIndexType, TextIndexParams, TextIndexType,
};
use segment::data_types::order_by::{Direction, OrderBy, StartFrom};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_vector};
use segment::entry::entry_point::{
    NonAppendableSegmentEntry, ReadSegmentEntry, SegmentEntry, StorageSegmentEntry,
};
use segment::fixtures::payload_context_fixture::create_id_tracker_fixture;
use segment::fixtures::payload_fixtures::{
    FLICKING_KEY, FLT_KEY, GEO_KEY, INT_KEY, INT_KEY_2, INT_KEY_3, LAT_RANGE, LON_RANGE, STR_KEY,
    STR_PROJ_KEY, STR_ROOT_PROJ_KEY, TEXT_KEY, generate_diverse_nested_payload,
    generate_diverse_payload, random_filter, random_nested_filter, random_vector,
};
use segment::id_tracker::IdTrackerRead;
use segment::index::field_index::{
    FieldIndex, FieldIndexRead, PayloadFieldIndexRead, PrimaryCondition,
};
use segment::index::struct_payload_index::{IndexLoadMode, StorageType, StructPayloadIndex};
use segment::index::{PayloadIndex, PayloadIndexRead};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::payload_storage::PayloadStorage;
use segment::payload_storage::in_memory_payload_storage::InMemoryPayloadStorage;
use segment::segment::{Segment, StreamRead};
use segment::segment_constructor::build_segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::PayloadFieldSchema::{FieldParams, FieldType};
use segment::types::PayloadSchemaType::{Integer, Keyword};
use segment::types::{
    AnyVariants, Condition, Distance, FieldCondition, Filter, GeoBoundingBox, GeoLineString,
    GeoPoint, GeoPolygon, GeoRadius, HnswConfig, HnswGlobalConfig, Indexes, IsEmptyCondition,
    Match, Memory, MinShould, Payload, PayloadField, PayloadFieldSchema, PayloadSchemaParams,
    PayloadSchemaType, Range, SegmentConfig, ValueVariants, VectorDataConfig, VectorStorageType,
    WithPayload,
};
use segment::utils::scored_point_ties::ScoredPointTies;
use tempfile::{Builder, TempDir};

macro_rules! here {
    () => {
        format!("at {}:{}", file!(), line!())
    };
}

/// `anyhow::ensure!` but with location, as what `assert!` would do
macro_rules! ensure {
    ($($arg:tt)*) => {
        (|| Ok(anyhow::ensure!($($arg)*)))().map_err(|e| {
            e.context(here!())
        })?
    };
}

const DIM: usize = 5;
const ATTEMPTS: usize = 20;

struct TestSegments {
    _base_dir: TempDir,
    struct_segment: Segment,
    plain_segment: Segment,
    mmap_segment: Segment,
}

impl TestSegments {
    fn new() -> Self {
        let base_dir = Builder::new().prefix("test_segments").tempdir().unwrap();

        let _scope = ambient::test_guard();

        let mut rng = StdRng::seed_from_u64(42);

        let config = Self::make_simple_config(true);

        let (mut plain_segment, _) =
            build_segment(&base_dir.path().join("plain"), &config, None, true).unwrap();
        let (mut struct_segment, _) =
            build_segment(&base_dir.path().join("struct"), &config, None, true).unwrap();

        let num_points = 3000;
        let points_to_delete = 500;
        let points_to_clear = 500;

        let mut opnum = 0;
        struct_segment
            .create_field_index(opnum, &JsonPath::new(INT_KEY_2), Some(&Integer.into()))
            .unwrap();

        opnum += 1;
        for n in 0..num_points {
            let idx = n.into();
            let vector = random_vector(&mut rng, DIM);
            let payload: Payload = generate_diverse_payload(&mut rng);

            plain_segment
                .upsert_point(opnum, idx, only_default_vector(&vector))
                .unwrap();
            struct_segment
                .upsert_point(opnum, idx, only_default_vector(&vector))
                .unwrap();
            plain_segment
                .set_full_payload(opnum, idx, &payload)
                .unwrap();
            struct_segment
                .set_full_payload(opnum, idx, &payload)
                .unwrap();

            opnum += 1;
        }

        struct_segment
            .create_field_index(
                opnum,
                &JsonPath::new(STR_KEY),
                Some(&FieldParams(PayloadSchemaParams::Keyword(
                    KeywordIndexParams {
                        memory: None,
                        r#type: KeywordIndexType::Keyword,
                        is_tenant: None,
                        on_disk: None,
                        enable_hnsw: None,
                        prefix: Some(true),
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        let int_payload_schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Integer);
        struct_segment
            .create_field_index(opnum, &JsonPath::new(INT_KEY), Some(&int_payload_schema))
            .unwrap();
        struct_segment
            .create_field_index(
                opnum,
                &JsonPath::new(INT_KEY_2),
                Some(&FieldParams(PayloadSchemaParams::Integer(
                    IntegerIndexParams {
                        memory: None,
                        r#type: IntegerIndexType::Integer,
                        lookup: Some(true),
                        range: Some(false),
                        is_principal: None,
                        on_disk: None,
                        enable_hnsw: None,
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        struct_segment
            .create_field_index(
                opnum,
                &JsonPath::new(INT_KEY_3),
                Some(&FieldParams(PayloadSchemaParams::Integer(
                    IntegerIndexParams {
                        memory: None,
                        r#type: IntegerIndexType::Integer,
                        lookup: Some(false),
                        range: Some(true),
                        is_principal: None,
                        on_disk: None,
                        enable_hnsw: None,
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        struct_segment
            .create_field_index(
                opnum,
                &JsonPath::new(GEO_KEY),
                Some(&PayloadSchemaType::Geo.into()),
            )
            .unwrap();
        struct_segment
            .create_field_index(
                opnum,
                &JsonPath::new(TEXT_KEY),
                Some(&PayloadSchemaType::Text.into()),
            )
            .unwrap();
        struct_segment
            .create_field_index(opnum, &JsonPath::new(FLICKING_KEY), Some(&Integer.into()))
            .unwrap();

        // Make mmap segment after inserting the points, but before deleting some of them
        let mut mmap_segment =
            Self::make_mmap_segment(&base_dir.path().join("mmap"), &plain_segment);

        for _ in 0..points_to_clear {
            opnum += 1;
            let idx_to_remove = rng.random_range(0..num_points);
            plain_segment
                .clear_payload(opnum, idx_to_remove.into())
                .unwrap();
            struct_segment
                .clear_payload(opnum, idx_to_remove.into())
                .unwrap();
            mmap_segment
                .clear_payload(opnum, idx_to_remove.into())
                .unwrap();
        }

        for _ in 0..points_to_delete {
            opnum += 1;
            let idx_to_remove = rng.random_range(0..num_points);
            plain_segment
                .delete_point(opnum, idx_to_remove.into())
                .unwrap();
            struct_segment
                .delete_point(opnum, idx_to_remove.into())
                .unwrap();
            mmap_segment
                .delete_point(opnum, idx_to_remove.into())
                .unwrap();
        }

        for (field, indexes) in struct_segment.payload_index.borrow().field_indexes.iter() {
            for index in indexes {
                assert!(index.count_indexed_points().unwrap() <= num_points as usize);
                if field.to_string() != FLICKING_KEY {
                    assert!(
                        index.count_indexed_points().unwrap()
                            >= (num_points as usize - points_to_delete - points_to_clear)
                    );
                }
            }
        }

        Self {
            _base_dir: base_dir,
            struct_segment,
            plain_segment,
            mmap_segment,
        }
    }

    fn make_simple_config(appendable: bool) -> SegmentConfig {
        let conf = SegmentConfig {
            vector_data: HashMap::from([(
                DEFAULT_VECTOR_NAME.to_owned(),
                VectorDataConfig {
                    size: DIM,
                    distance: Distance::Dot,
                    storage_type: VectorStorageType::default(),
                    index: if appendable {
                        Indexes::Plain {}
                    } else {
                        Indexes::Hnsw(HnswConfig::default())
                    },
                    quantization_config: None,
                    multivector_config: None,
                    datatype: None,
                },
            )]),
            sparse_vector_data: Default::default(),
            payload_storage_type: Default::default(),
            id_tracker_memory: None,
        };
        assert_eq!(conf.is_appendable(), appendable);
        conf
    }

    fn make_mmap_segment(path: &Path, plain_segment: &Segment) -> Segment {
        let stopped = AtomicBool::new(false);
        fs::create_dir(path).unwrap();

        let mut builder = SegmentBuilder::new(
            &path.with_extension("tmp"),
            &Self::make_simple_config(false),
            &HnswGlobalConfig::default(),
            FeatureFlags::default(),
        )
        .unwrap();

        builder.update(&[plain_segment], &stopped).unwrap();

        let mut segment = builder.build_for_test(path);
        let opnum = segment.version() + 1;

        segment
            .create_field_index(
                opnum,
                &JsonPath::new(STR_KEY),
                Some(&FieldParams(PayloadSchemaParams::Keyword(
                    KeywordIndexParams {
                        memory: None,
                        r#type: KeywordIndexType::Keyword,
                        is_tenant: None,
                        on_disk: Some(true),
                        enable_hnsw: None,
                        prefix: Some(true),
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        segment
            .create_field_index(
                opnum,
                &JsonPath::new(INT_KEY),
                Some(&FieldParams(PayloadSchemaParams::Integer(
                    IntegerIndexParams {
                        memory: None,
                        r#type: IntegerIndexType::Integer,
                        lookup: Some(true),
                        range: Some(true),
                        is_principal: None,
                        on_disk: Some(true),
                        enable_hnsw: None,
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        segment
            .create_field_index(
                opnum,
                &JsonPath::new(INT_KEY_2),
                Some(&FieldParams(PayloadSchemaParams::Integer(
                    IntegerIndexParams {
                        memory: None,
                        r#type: IntegerIndexType::Integer,
                        lookup: Some(true),
                        range: Some(false),
                        is_principal: None,
                        on_disk: Some(true),
                        enable_hnsw: None,
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        segment
            .create_field_index(
                opnum,
                &JsonPath::new(INT_KEY_3),
                Some(&FieldParams(PayloadSchemaParams::Integer(
                    IntegerIndexParams {
                        memory: None,
                        r#type: IntegerIndexType::Integer,
                        lookup: Some(false),
                        range: Some(true),
                        is_principal: None,
                        on_disk: Some(true),
                        enable_hnsw: None,
                        nested: None,
                    },
                ))),
            )
            .unwrap();
        segment
            .create_field_index(
                opnum,
                &JsonPath::new(FLT_KEY),
                Some(&FieldParams(PayloadSchemaParams::Float(FloatIndexParams {
                    memory: None,
                    r#type: FloatIndexType::Float,
                    is_principal: None,
                    on_disk: Some(true),
                    enable_hnsw: None,
                    nested: None,
                }))),
            )
            .unwrap();
        segment
            .create_field_index(
                opnum,
                &JsonPath::new(GEO_KEY),
                Some(&FieldParams(PayloadSchemaParams::Geo(GeoIndexParams {
                    r#type: GeoIndexType::Geo,
                    memory: Some(Memory::Cold),
                    ..Default::default()
                }))),
            )
            .unwrap();
        segment
            .create_field_index(
                opnum,
                &JsonPath::new(TEXT_KEY),
                Some(&FieldParams(PayloadSchemaParams::Text(TextIndexParams {
                    r#type: TextIndexType::Text,
                    on_disk: Some(true),
                    ..Default::default()
                }))),
            )
            .unwrap();

        segment
    }
}

fn build_test_segments_nested_payload(path_struct: &Path, path_plain: &Path) -> (Segment, Segment) {
    let mut rng = StdRng::seed_from_u64(42);

    let mut plain_segment = build_simple_segment(path_plain, DIM, Distance::Dot).unwrap();
    let mut struct_segment = build_simple_segment(path_struct, DIM, Distance::Dot).unwrap();

    let num_points = 3000;
    let points_to_delete = 500;
    let points_to_clear = 500;

    // Nested payload keys
    let nested_str_key = JsonPath::new(&format!("{}.{}.{}", STR_KEY, "nested_1", "nested_2"));
    let nested_str_proj_key =
        JsonPath::new(&format!("{}.{}[].{}", STR_PROJ_KEY, "nested_1", "nested_2"));
    let deep_nested_str_proj_key = JsonPath::new(&format!(
        "{}[].{}[].{}",
        STR_ROOT_PROJ_KEY, "nested_1", "nested_2"
    ));

    let _scope = ambient::test_guard();

    let mut opnum = 0;
    struct_segment
        .create_field_index(opnum, &nested_str_key, Some(&Keyword.into()))
        .unwrap();

    struct_segment
        .create_field_index(opnum, &nested_str_proj_key, Some(&Keyword.into()))
        .unwrap();

    struct_segment
        .create_field_index(opnum, &deep_nested_str_proj_key, Some(&Keyword.into()))
        .unwrap();

    eprintln!("{deep_nested_str_proj_key}");

    opnum += 1;
    for n in 0..num_points {
        let idx = n.into();
        let vector = random_vector(&mut rng, DIM);
        let payload: Payload = generate_diverse_nested_payload(&mut rng);

        plain_segment
            .upsert_point(opnum, idx, only_default_vector(&vector))
            .unwrap();
        struct_segment
            .upsert_point(opnum, idx, only_default_vector(&vector))
            .unwrap();
        plain_segment
            .set_full_payload(opnum, idx, &payload)
            .unwrap();
        struct_segment
            .set_full_payload(opnum, idx, &payload)
            .unwrap();

        opnum += 1;
    }

    for _ in 0..points_to_clear {
        opnum += 1;
        let idx_to_remove = rng.random_range(0..num_points);
        plain_segment
            .clear_payload(opnum, idx_to_remove.into())
            .unwrap();
        struct_segment
            .clear_payload(opnum, idx_to_remove.into())
            .unwrap();
    }

    for _ in 0..points_to_delete {
        opnum += 1;
        let idx_to_remove = rng.random_range(0..num_points);
        plain_segment
            .delete_point(opnum, idx_to_remove.into())
            .unwrap();
        struct_segment
            .delete_point(opnum, idx_to_remove.into())
            .unwrap();
    }

    for indexes in struct_segment.payload_index.borrow().field_indexes.values() {
        for index in indexes {
            assert!(index.count_indexed_points().unwrap() <= num_points as usize);
            assert!(
                index.count_indexed_points().unwrap()
                    > (num_points as usize - points_to_delete - points_to_clear)
            );
        }
    }

    (struct_segment, plain_segment)
}

fn validate_geo_filter(test_segments: &TestSegments, query_filter: Filter) -> Result<()> {
    let mut rng = rand::rng();

    for _i in 0..ATTEMPTS {
        let query = random_vector(&mut rng, DIM).into();
        let plain_result = test_segments
            .plain_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query,
                &WithPayload::default(),
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();

        let estimation = test_segments
            .plain_segment
            .payload_index
            .borrow()
            .with_view(|v| v.estimate_cardinality(&query_filter))
            .unwrap();

        ensure!(estimation.min <= estimation.exp, "{estimation:#?}");
        ensure!(estimation.exp <= estimation.max, "{estimation:#?}");
        ensure!(
            estimation.max
                <= test_segments
                    .struct_segment
                    .id_tracker
                    .borrow()
                    .available_point_count(),
            "{estimation:#?}",
        );

        let struct_result = test_segments
            .struct_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query,
                &WithPayload::default(),
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();

        let estimation = test_segments
            .struct_segment
            .payload_index
            .borrow()
            .with_view(|v| v.estimate_cardinality(&query_filter))
            .unwrap();

        ensure!(estimation.min <= estimation.exp, "{estimation:#?}");
        ensure!(estimation.exp <= estimation.max, "{estimation:#?}");
        ensure!(
            estimation.max
                <= test_segments
                    .struct_segment
                    .id_tracker
                    .borrow()
                    .available_point_count(),
            "{estimation:#?}",
        );

        for (r1, r2) in plain_result.iter().zip(struct_result.iter()) {
            ensure!(r1.id == r2.id);
            ensure!((r1.score - r2.score) < 0.0001)
        }
    }

    // Cold geo primary clause of a draining read, served by `filter_into`.
    let _scope = ambient::test_guard();
    let mmap_payload_index = test_segments.mmap_segment.payload_index.borrow();
    ensure!(
        mmap_payload_index.field_indexes[&JsonPath::new(GEO_KEY)]
            .iter()
            .any(|index| index.is_cold())
    );
    let is_stopped = AtomicBool::new(false);
    let matched_ids = |segment: &Segment| {
        let offsets = segment
            .payload_index
            .borrow()
            .with_view(|v| v.query_points(&query_filter, &is_stopped))
            .unwrap();
        let id_tracker = segment.id_tracker.borrow();
        let mut ids = offsets
            .into_iter()
            .map(|offset| id_tracker.external_id(offset).unwrap())
            .collect_vec();
        ids.sort_unstable();
        ids
    };
    ensure!(matched_ids(&test_segments.mmap_segment) == matched_ids(&test_segments.plain_segment));

    // A random sample checks the cold geo index in batches
    let matched = matched_ids(&test_segments.plain_segment);
    let read = test_segments.mmap_segment.with_view(|view| {
        view.filtered_read_by_random_stream_with_fallback(10, &query_filter, 10, None, &is_stopped)
    })?;
    let StreamRead::Complete(mut sample) = read else {
        bail!("abandoned without a fallback");
    };
    sample.sort_unstable();
    ensure!(sample.len() == matched.len().min(10));
    ensure!(sample.iter().all(|id| matched.binary_search(id).is_ok()));
    ensure!(sample.iter().tuple_windows().all(|(a, b)| a != b));

    Ok(())
}

/// Test read operations on segments.
/// The segments fixtures are created only once to improve test speed.
#[test]
fn test_read_operations() -> Result<()> {
    let test_segments = Arc::new(TestSegments::new());
    let mut handles = vec![];

    for test_fn in [
        test_is_empty_conditions,
        test_empty_min_should,
        test_integer_index_types,
        test_cardinality_estimation,
        test_struct_payload_index,
        test_struct_payload_geo_boundingbox_index,
        test_struct_payload_geo_boundingbox_antimeridian,
        test_struct_payload_geo_radius_index,
        test_struct_payload_geo_polygon_index,
        test_any_matcher_cardinality_estimation,
        test_prefix_match,
        test_struct_keyword_facet,
        test_mmap_keyword_facet,
        test_struct_keyword_facet_filtered,
        test_mmap_keyword_facet_filtered,
        test_mmap_order_by_value_stream,
    ] {
        let segments = Arc::clone(&test_segments);
        handles.push(std::thread::spawn(move || test_fn(&segments)));
    }

    for handle in handles {
        handle.join().unwrap()?;
    }

    Ok(())
}

fn test_is_empty_conditions(test_segments: &TestSegments) -> Result<()> {
    let filter = Filter::new_must(Condition::IsEmpty(IsEmptyCondition {
        is_empty: PayloadField {
            key: JsonPath::new(FLICKING_KEY),
        },
    }));

    let _scope = ambient::test_guard();
    let is_stopped = AtomicBool::new(false);

    let estimation_struct = test_segments
        .struct_segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();

    let estimation_plain = test_segments
        .plain_segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();

    let plain_result = test_segments
        .plain_segment
        .payload_index
        .borrow()
        .with_view(|v| v.query_points(&filter, &is_stopped))
        .unwrap();

    let real_number = plain_result.len();

    let id_tracker = test_segments.struct_segment.id_tracker.borrow();
    let struct_result = test_segments
        .struct_segment
        .payload_index
        .borrow()
        .with_view(|v| v.query_points(&filter, &is_stopped))
        .unwrap()
        .into_iter()
        // null index does not track deleted points, so we need to filter them out here. In callsites,
        // the deleted check is done externally anyway
        .filter(|id| !id_tracker.is_deleted_point(*id))
        .collect::<Vec<_>>();

    ensure!(plain_result == struct_result);

    eprintln!("estimation_plain = {estimation_plain:#?}");
    eprintln!("estimation_struct = {estimation_struct:#?}");
    eprintln!("real_number = {real_number:#?}");

    ensure!(estimation_plain.max >= real_number);
    ensure!(estimation_plain.min <= real_number);

    ensure!(estimation_struct.max >= real_number);
    ensure!(estimation_struct.min <= real_number);

    // Do not assert struct `exp` is closer to `real_number` than plain: NullIndex
    // complement estimates may include soft-deleted offsets, and plain is only
    // `available/2`. Neither side promises a better point estimate here.

    Ok(())
}

/// Regression test for <https://github.com/qdrant/qdrant/issues/9369>.
///
/// `min_should` matches points satisfying at least `min_count` of the given
/// conditions. With an empty condition list this means:
///
/// * `min_count == 0` is trivially satisfied -> match all points.
/// * `min_count > 0` is impossible to satisfy -> match no points.
///
/// The optimized (indexed) filter path used to drop an empty `min_should`
/// clause entirely, turning the unsatisfiable case into a match-all. Verify the
/// optimized (`struct`/`mmap`) paths agree with the non-optimized (`plain`) one.
fn test_empty_min_should(test_segments: &TestSegments) -> Result<()> {
    let is_stopped = AtomicBool::new(false);

    let query = |segment: &Segment, filter: &Filter| {
        segment
            .payload_index
            .borrow()
            .with_view(|v| v.query_points(filter, &is_stopped))
            .unwrap()
    };

    let segments = [
        ("plain", &test_segments.plain_segment),
        ("struct", &test_segments.struct_segment),
        ("mmap", &test_segments.mmap_segment),
    ];

    // Empty conditions with `min_count > 0` is unsatisfiable: match nothing.
    let unsatisfiable = Filter::new_min_should(MinShould {
        conditions: vec![],
        min_count: 1,
    });
    for (name, segment) in segments {
        let result = query(segment, &unsatisfiable);
        ensure!(
            result.is_empty(),
            "{name} segment matched {} points for unsatisfiable min_should",
            result.len(),
        );
    }

    // Empty conditions with `min_count == 0` is trivially satisfied: match all,
    // exactly like an empty filter would.
    let match_all = Filter::new_min_should(MinShould {
        conditions: vec![],
        min_count: 0,
    });
    for (name, segment) in segments {
        let result = query(segment, &match_all);
        let unfiltered = query(segment, &Filter::default());
        ensure!(
            !unfiltered.is_empty(),
            "{name} segment has no points to match",
        );
        ensure!(
            result == unfiltered,
            "{name} segment match-all min_should disagrees with empty filter",
        );
    }

    Ok(())
}

fn test_integer_index_types(test_segments: &TestSegments) -> Result<()> {
    for (kind, indexes) in [
        (
            "struct",
            &test_segments.struct_segment.payload_index.borrow(),
        ),
        ("mmap", &test_segments.mmap_segment.payload_index.borrow()),
    ] {
        eprintln!("Checking {kind}_segment");
        let field_indexes = indexes.field_indexes.get(&JsonPath::new(INT_KEY)).unwrap();

        let has_map_index = field_indexes
            .iter()
            .any(|index| matches!(index, FieldIndex::IntMapIndex(_)));
        let has_int_index = field_indexes
            .iter()
            .any(|index| matches!(index, FieldIndex::IntIndex(_)));

        ensure!(has_map_index);
        ensure!(has_int_index);

        let field_indexes = indexes
            .field_indexes
            .get(&JsonPath::new(INT_KEY_2))
            .unwrap();

        let has_map_index = field_indexes
            .iter()
            .any(|index| matches!(index, FieldIndex::IntMapIndex(_)));
        let has_int_index = field_indexes
            .iter()
            .any(|index| matches!(index, FieldIndex::IntIndex(_)));

        ensure!(has_map_index);
        ensure!(!has_int_index);

        let field_indexes = indexes
            .field_indexes
            .get(&JsonPath::new(INT_KEY_3))
            .unwrap();

        let has_map_index = field_indexes
            .iter()
            .any(|index| matches!(index, FieldIndex::IntMapIndex(_)));
        let has_int_index = field_indexes
            .iter()
            .any(|index| matches!(index, FieldIndex::IntIndex(_)));

        ensure!(!has_map_index);
        ensure!(has_int_index);
    }
    Ok(())
}

fn test_cardinality_estimation(test_segments: &TestSegments) -> Result<()> {
    let filter = Filter::new_must(Condition::Field(FieldCondition::new_range(
        JsonPath::new(INT_KEY),
        Range::from_bounds_float(50.0..=100.0),
    )));

    let estimation = test_segments
        .struct_segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();

    let payload_index = test_segments.struct_segment.payload_index.borrow();
    let exact = payload_index.with_view(|v| {
        let filter_context = v.filter_context(&filter).unwrap();
        test_segments
            .struct_segment
            .id_tracker
            .borrow()
            .point_mappings()
            .iter_internal()
            .filter(|x| filter_context.check(*x).unwrap())
            .collect_vec()
            .len()
    });

    eprintln!("exact = {exact:#?}");
    eprintln!("estimation = {estimation:#?}");

    ensure!(exact <= estimation.max);
    ensure!(exact >= estimation.min);

    Ok(())
}

#[test]
fn test_root_nested_array_filter_cardinality_estimation() {
    let dir1 = Builder::new().prefix("segment1_dir").tempdir().unwrap();
    let dir2 = Builder::new().prefix("segment2_dir").tempdir().unwrap();

    let (struct_segment, _) = build_test_segments_nested_payload(dir1.path(), dir2.path());

    // rely on test data from `build_test_segments_nested_payload`
    let nested_key = "nested_1[].nested_2";
    let nested_match =
        FieldCondition::new_match(JsonPath::new(nested_key), "some value".to_owned().into());
    let filter = Filter::new_must(Condition::new_nested(
        JsonPath::new(STR_ROOT_PROJ_KEY),
        Filter::new_must(Condition::Field(nested_match)),
    ));

    let _scope = ambient::test_guard();

    let estimation = struct_segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();

    // not empty primary clauses
    assert_eq!(estimation.primary_clauses.len(), 1);
    eprintln!("primary_clauses = {:#?}", estimation.primary_clauses);
    let primary_clause = estimation.primary_clauses.first().unwrap();

    let expected_primary_clause = FieldCondition::new_match(
        JsonPath::new(&format!("{STR_ROOT_PROJ_KEY}[].{nested_key}")), // full key expected
        "some value".to_owned().into(),
    );

    match &primary_clause.condition {
        PrimaryCondition::Condition(field_condition) => {
            assert_eq!(**field_condition, expected_primary_clause);
        }
        o => panic!("unexpected primary clause: {o:?}"),
    }

    let payload_index = struct_segment.payload_index.borrow();
    let exact = payload_index.with_view(|v| {
        let filter_context = v.filter_context(&filter).unwrap();
        struct_segment
            .id_tracker
            .borrow()
            .point_mappings()
            .iter_internal()
            .filter(|x| filter_context.check(*x).unwrap())
            .collect_vec()
            .len()
    });

    eprintln!("exact = {exact:#?}");
    eprintln!("estimation = {estimation:#?}");

    assert!(exact <= estimation.max);
    assert!(exact >= estimation.min);
}

#[test]
fn test_nesting_nested_array_filter_cardinality_estimation() {
    let dir1 = Builder::new().prefix("segment1_dir").tempdir().unwrap();
    let dir2 = Builder::new().prefix("segment2_dir").tempdir().unwrap();

    let (struct_segment, _) = build_test_segments_nested_payload(dir1.path(), dir2.path());

    // rely on test data from `build_test_segments_nested_payload`
    let nested_match_key = "nested_2";
    let nested_match = FieldCondition::new_match(
        JsonPath::new(nested_match_key),
        "some value".to_owned().into(),
    );
    let filter = Filter::new_must(Condition::new_nested(
        JsonPath::new(STR_ROOT_PROJ_KEY),
        Filter::new_must(Condition::new_nested(
            JsonPath::new("nested_1"),
            Filter::new_must(Condition::Field(nested_match)),
        )),
    ));

    let _scope = ambient::test_guard();

    let estimation = struct_segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();

    // not empty primary clauses
    assert_eq!(estimation.primary_clauses.len(), 1);
    eprintln!("primary_clauses = {:#?}", estimation.primary_clauses);
    let primary_clause = estimation.primary_clauses.first().unwrap();

    let expected_primary_clause = FieldCondition::new_match(
        // full key expected
        JsonPath::new(&format!(
            "{STR_ROOT_PROJ_KEY}[].nested_1[].{nested_match_key}"
        )),
        "some value".to_owned().into(),
    );

    match &primary_clause.condition {
        PrimaryCondition::Condition(field_condition) => {
            assert_eq!(**field_condition, expected_primary_clause);
        }
        o => panic!("unexpected primary clause: {o:?}"),
    }

    let payload_index = struct_segment.payload_index.borrow();
    let exact = payload_index.with_view(|v| {
        let filter_context = v.filter_context(&filter).unwrap();
        struct_segment
            .id_tracker
            .borrow()
            .point_mappings()
            .iter_internal()
            .filter(|x| filter_context.check(*x).unwrap())
            .collect_vec()
            .len()
    });

    eprintln!("exact = {exact:#?}");
    eprintln!("estimation = {estimation:#?}");

    assert!(exact <= estimation.max);
    assert!(exact >= estimation.min);
}

/// Compare search with plain, struct, and mmap indices.
fn test_struct_payload_index(test_segments: &TestSegments) -> Result<()> {
    let mut rng = rand::rng();

    for _i in 0..ATTEMPTS {
        let query_vector = random_vector(&mut rng, DIM).into();
        let query_filter = random_filter(&mut rng, 3);

        let plain_result = test_segments
            .plain_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query_vector,
                &WithPayload::default(),
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();
        let struct_result = test_segments
            .struct_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query_vector,
                &WithPayload::default(),
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();
        let mmap_result = test_segments
            .mmap_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query_vector,
                &WithPayload::default(),
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();

        let estimation = test_segments
            .struct_segment
            .payload_index
            .borrow()
            .with_view(|v| v.estimate_cardinality(&query_filter))
            .unwrap();

        ensure!(estimation.min <= estimation.exp, "{estimation:#?}");
        ensure!(estimation.exp <= estimation.max, "{estimation:#?}");
        ensure!(
            estimation.max
                <= test_segments
                    .struct_segment
                    .id_tracker
                    .borrow()
                    .available_point_count(),
            "{estimation:#?}",
        );

        // Perform additional sort to break ties by score
        let mut plain_result_sorted_ties: Vec<ScoredPointTies> =
            plain_result.iter().map(Into::into).collect_vec();
        plain_result_sorted_ties.sort();

        let mut struct_result_sorted_ties: Vec<ScoredPointTies> =
            struct_result.iter().map(Into::into).collect_vec();
        struct_result_sorted_ties.sort();

        let mut mmap_result_sorted_ties: Vec<ScoredPointTies> =
            mmap_result.iter().map(Into::into).collect_vec();
        mmap_result_sorted_ties.sort();

        ensure!(
            plain_result_sorted_ties.len() == struct_result_sorted_ties.len(),
            "query vector {query_vector:?}\n\
            query filter {query_filter:?}\n\
            plain result {plain_result:?}\n\
            struct result{struct_result:?}",
        );
        ensure!(
            plain_result_sorted_ties.len() == mmap_result_sorted_ties.len(),
            "query vector {query_vector:?}\n\
            query filter {query_filter:?}\n\
            plain result {plain_result:?}\n\
            mmap result  {mmap_result:?}",
        );

        for (r1, r2, r3) in itertools::izip!(
            plain_result_sorted_ties,
            struct_result_sorted_ties,
            mmap_result_sorted_ties,
        )
        .map(|(r1, r2, r3)| (r1.0, r2.0, r3.0))
        {
            ensure!(
                r1.id == r2.id,
                "got different ScoredPoint {r1:?} and {r2:?} for\n\
                query vector {query_vector:?}\n\
                query filter {query_filter:?}\n\
                plain result {plain_result:?}\n\
                struct result{struct_result:?}"
            );
            ensure!((r1.score - r2.score) < 0.0001);
            ensure!(
                r1.id == r3.id,
                "got different ScoredPoint {r1:?} and {r3:?} for\n\
                query vector {query_vector:?}\n\
                query filter {query_filter:?}\n\
                plain result {plain_result:?}\n\
                mmap result  {mmap_result:?}",
            );
            ensure!((r1.score - r3.score) < 0.0001);
        }
    }
    Ok(())
}

fn test_struct_payload_geo_boundingbox_index(test_segments: &TestSegments) -> Result<()> {
    let mut rng = rand::rng();

    let geo_bbox = GeoBoundingBox {
        top_left: GeoPoint::new_unchecked(rng.random_range(LON_RANGE), rng.random_range(LAT_RANGE)),
        bottom_right: GeoPoint::new_unchecked(
            rng.random_range(LON_RANGE),
            rng.random_range(LAT_RANGE),
        ),
    };

    let condition = Condition::Field(FieldCondition::new_geo_bounding_box(
        JsonPath::new(GEO_KEY),
        geo_bbox,
    ));

    let query_filter = Filter::new_must(condition);

    validate_geo_filter(test_segments, query_filter).context(here!())
}

/// Regression test for <https://github.com/qdrant/qdrant/issues/11925>.
fn test_struct_payload_geo_boundingbox_antimeridian(test_segments: &TestSegments) -> Result<()> {
    let geo_bbox = GeoBoundingBox {
        top_left: GeoPoint::new_unchecked(-0.1585271095280234, -72.68231617923877),
        bottom_right: GeoPoint::new_unchecked(-33.90022915278294, -78.55463156518043),
    };
    let query_filter = Filter::new_must(Condition::Field(FieldCondition::new_geo_bounding_box(
        JsonPath::new(GEO_KEY),
        geo_bbox,
    )));

    let _scope = ambient::test_guard();
    let is_stopped = AtomicBool::new(false);
    let plain_index = test_segments.plain_segment.payload_index.borrow();
    ensure!(
        !plain_index
            .with_view(|v| v.query_points(&query_filter, &is_stopped))?
            .is_empty()
    );

    validate_geo_filter(test_segments, query_filter).context(here!())
}

fn test_struct_payload_geo_radius_index(test_segments: &TestSegments) -> Result<()> {
    let mut rng = rand::rng();

    let r_meters = rng.random_range(1.0..10000.0);
    let geo_radius = GeoRadius {
        center: GeoPoint::new_unchecked(rng.random_range(LON_RANGE), rng.random_range(LAT_RANGE)),
        radius: OrderedFloat(r_meters),
    };

    let condition = Condition::Field(FieldCondition::new_geo_radius(
        JsonPath::new(GEO_KEY),
        geo_radius,
    ));

    let query_filter = Filter::new_must(condition);

    validate_geo_filter(test_segments, query_filter).context(here!())
}

fn test_struct_payload_geo_polygon_index(test_segments: &TestSegments) -> Result<()> {
    let polygon_edge = 5;
    let interiors_num = 3;

    fn generate_ring(polygon_edge: i32) -> GeoLineString {
        let mut rng = rand::rng();
        let mut line = GeoLineString {
            points: (0..polygon_edge)
                .map(|_| {
                    GeoPoint::new_unchecked(
                        rng.random_range(LON_RANGE),
                        rng.random_range(LAT_RANGE),
                    )
                })
                .collect(),
        };
        line.points.push(line.points[0]); // add last point that is identical to the first
        line
    }

    let exterior = generate_ring(polygon_edge);
    let interiors = Some(
        std::iter::repeat_with(|| generate_ring(polygon_edge))
            .take(interiors_num)
            .collect(),
    );

    let geo_polygon = GeoPolygon {
        exterior,
        interiors,
    };

    let condition = Condition::Field(FieldCondition::new_geo_polygon(
        JsonPath::new(GEO_KEY),
        geo_polygon,
    ));

    let query_filter = Filter::new_must(condition);

    validate_geo_filter(test_segments, query_filter).context(here!())
}

#[test]
#[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
fn test_struct_payload_index_nested_fields() {
    // Compare search with plain and struct indexes
    let dir1 = Builder::new().prefix("segment1_dir").tempdir().unwrap();
    let dir2 = Builder::new().prefix("segment2_dir").tempdir().unwrap();

    let mut rng = rand::rng();

    let (struct_segment, plain_segment) =
        build_test_segments_nested_payload(dir1.path(), dir2.path());

    let attempts = 100;
    for _i in 0..attempts {
        let query_vector = random_vector(&mut rng, DIM).into();
        let query_filter = random_nested_filter(&mut rng);
        let plain_result = plain_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query_vector,
                &WithPayload {
                    enable: true,
                    payload_selector: None,
                },
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();
        let struct_result = struct_segment
            .search(
                DEFAULT_VECTOR_NAME,
                &query_vector,
                &WithPayload {
                    enable: true,
                    payload_selector: None,
                },
                &false.into(),
                Some(&query_filter),
                5,
                None,
            )
            .unwrap();

        let estimation = struct_segment
            .payload_index
            .borrow()
            .with_view(|v| v.estimate_cardinality(&query_filter))
            .unwrap();

        assert!(estimation.min <= estimation.exp, "{estimation:#?}");
        assert!(estimation.exp <= estimation.max, "{estimation:#?}");
        assert!(
            estimation.max <= struct_segment.id_tracker.borrow().available_point_count(),
            "{estimation:#?}",
        );

        // warning: report flakiness at https://github.com/qdrant/qdrant/issues/534
        plain_result
            .iter()
            .zip(struct_result.iter())
            .for_each(|(r1, r2)| {
                assert_eq!(
                    r1.id, r2.id,
                    "got different ScoredPoint {r1:?} and {r2:?} for\n\
                    query vector {query_vector:?}\n\
                    query filter {query_filter:?}\n\
                    plain result {plain_result:?}\n\
                    struct result{struct_result:?}"
                );
                assert!((r1.score - r2.score) < 0.0001)
            });
    }
}

#[test]
fn test_update_payload_index_type() {
    let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
    let mut payload_storage = InMemoryPayloadStorage::default();

    let payloads: Vec<_> = (0..10).map(|i| payload_json! {"field": 100 + i}).collect();
    let point_num = payloads.len();
    let _scope = ambient::test_guard();
    let is_stopped = AtomicBool::new(false);

    for (idx, payload) in payloads.iter().enumerate() {
        payload_storage
            .set(idx as PointOffsetType, payload)
            .unwrap();
    }

    let wrapped_payload_storage = Arc::new(AtomicRefCell::new(payload_storage.into()));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(point_num)));

    let mut index = StructPayloadIndex::open(
        wrapped_payload_storage,
        id_tracker,
        HashMap::new(),
        dir.path(),
        StorageType::Appendable,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();

    let field = JsonPath::new("field");

    for schema in [Integer, Keyword, Integer] {
        index.set_indexed(&field, schema).unwrap();
        let field_index = index.field_indexes.get(&field).unwrap();
        if schema == Integer {
            assert_eq!(field_index[0].count_indexed_points().unwrap(), point_num);
            assert_eq!(field_index[1].count_indexed_points().unwrap(), point_num);
        } else {
            assert_eq!(field_index[0].count_indexed_points().unwrap(), 0);
        }

        index.with_view(|v| {
            assert_eq!(v.indexed_fields().get(&field), Some(&FieldType(schema)));
            for (idx, payload) in payloads.iter().enumerate() {
                let id = idx as PointOffsetType;
                assert_eq!(
                    &v.get_payload(id).unwrap(),
                    payload,
                    "{schema:?}, point {id}"
                );
                if schema == Integer {
                    let value = payload.0["field"].as_i64().unwrap();
                    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
                        field.clone(),
                        value.into(),
                    )));
                    assert_eq!(v.query_points(&filter, &is_stopped).unwrap(), [id]);
                }
            }
        });
    }
}

/// An appendable segment with a bool payload index must still accept updates
/// after being reopened from disk.
#[test]
fn test_bool_index_appendable_reopen_accepts_updates() {
    let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
    let field = JsonPath::new("flag");
    let _scope = ambient::test_guard();

    {
        let mut payload_storage = InMemoryPayloadStorage::default();
        payload_storage
            .set(0, &payload_json! {"flag": true})
            .unwrap();

        let payload_storage = Arc::new(AtomicRefCell::new(payload_storage.into()));
        let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(2)));

        let mut index = StructPayloadIndex::open(
            payload_storage,
            id_tracker,
            HashMap::new(),
            dir.path(),
            StorageType::Appendable,
            IndexLoadMode::CreateIfMissing,
        )
        .unwrap();

        index
            .set_indexed(&field, FieldType(PayloadSchemaType::Bool))
            .unwrap();

        for field_index in index.field_indexes.get(&field).unwrap() {
            field_index.flusher()().unwrap();
        }
    }

    let payload_storage = Arc::new(AtomicRefCell::new(InMemoryPayloadStorage::default().into()));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(2)));
    let mut index = StructPayloadIndex::open(
        payload_storage,
        id_tracker,
        HashMap::new(),
        dir.path(),
        StorageType::Appendable,
        IndexLoadMode::LoadExisting,
    )
    .unwrap();

    index
        .set_payload(1, &payload_json! {"flag": false}, &None)
        .expect("update on reopened bool index must succeed");

    let field_indexes = index.field_indexes.get(&field).unwrap();
    let bool_index = field_indexes
        .iter()
        .find(|fi| matches!(fi, FieldIndex::BoolIndex(_)))
        .expect("bool index present after reopen");
    assert_eq!(bool_index.count_indexed_points().unwrap(), 2);
}

/// An appendable segment with a payload field index carries a companion null
/// index in its persisted `types`. On reopen that null index must be loaded
/// from disk (not silently rebuilt from payload storage) and must accept
/// subsequent updates.
#[test]
fn test_null_index_appendable_reopen_loads_and_accepts_updates() {
    let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
    let field = JsonPath::new("name");
    let _scope = ambient::test_guard();

    {
        let mut payload_storage = InMemoryPayloadStorage::default();
        payload_storage
            .set(0, &payload_json! {"name": "foo"})
            .unwrap();

        let payload_storage = Arc::new(AtomicRefCell::new(payload_storage.into()));
        let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(2)));

        let mut index = StructPayloadIndex::open(
            payload_storage,
            id_tracker,
            HashMap::new(),
            dir.path(),
            StorageType::Appendable,
            IndexLoadMode::CreateIfMissing,
        )
        .unwrap();

        index.set_indexed(&field, FieldType(Keyword)).unwrap();

        for field_index in index.field_indexes.get(&field).unwrap() {
            field_index.flusher()().unwrap();
        }
    }

    // Reopen with a fresh (empty) payload storage — same pattern as the bool
    // test above.
    let payload_storage = Arc::new(AtomicRefCell::new(InMemoryPayloadStorage::default().into()));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(2)));
    let mut index = StructPayloadIndex::open(
        payload_storage,
        id_tracker,
        HashMap::new(),
        dir.path(),
        StorageType::Appendable,
        IndexLoadMode::LoadExisting,
    )
    .unwrap();

    // The null index is persisted with `{ mutability: Mutable, storage_type:
    // Mmap }` because `MutableNullIndex` and `ImmutableNullIndex` share the
    // same on-disk format. If the reload dispatched on storage_type alone, it
    // would open `ImmutableNullIndex` and this write would fail with "Can't
    // add values to immutable null index" (same class of bug as #8785 for the
    // bool index).
    index
        .set_payload(1, &payload_json! {"name": "bar"}, &None)
        .expect("update on reopened null index must succeed");

    let field_indexes = index.field_indexes.get(&field).unwrap();
    let null_index = field_indexes
        .iter()
        .find(|fi| matches!(fi, FieldIndex::NullIndex(_)))
        .expect("null index present after reopen");

    let not_empty = FieldCondition::new_is_empty(field.clone(), false);
    let with_values: Vec<_> = null_index
        .filter(&not_empty)
        .unwrap()
        .expect("null index must answer is_empty filter")
        .collect();
    assert_eq!(
        with_values,
        vec![0, 1],
        "null index must retain point 0 from before reopen and include point 1 from after",
    );
}

fn test_any_matcher_cardinality_estimation(test_segments: &TestSegments) -> Result<()> {
    let keywords: IndexSet<String, FnvBuildHasher> = ["value1", "value2"]
        .iter()
        .map(|&i| i.to_string())
        .collect();
    let any_match = FieldCondition::new_match(
        JsonPath::new(STR_KEY),
        Match::new_any(AnyVariants::Strings(keywords)),
    );

    let filter = Filter::new_must(Condition::Field(any_match.clone()));

    let estimation = test_segments
        .struct_segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();

    ensure!(estimation.primary_clauses.len() == 1);
    for clause in estimation.primary_clauses.iter() {
        let expected_primary_clause = any_match.clone();

        match &clause.condition {
            PrimaryCondition::Condition(field_condition) => {
                ensure!(**field_condition == expected_primary_clause);
            }
            o => panic!("unexpected primary clause: {o:?}"),
        }
    }

    let payload_index = test_segments.struct_segment.payload_index.borrow();
    let exact = payload_index.with_view(|v| {
        let filter_context = v.filter_context(&filter).unwrap();
        test_segments
            .struct_segment
            .id_tracker
            .borrow()
            .point_mappings()
            .iter_internal()
            .filter(|x| filter_context.check(*x).unwrap())
            .collect_vec()
            .len()
    });

    eprintln!("exact = {exact:#?}");
    eprintln!("estimation = {estimation:#?}");

    ensure!(exact <= estimation.max);
    ensure!(exact >= estimation.min);

    Ok(())
}

/// Prefix match must return identical results on the plain segment (payload
/// fallback), the appendable struct segment (mutable prefix structure) and
/// the mmap segment (on-disk prefix index).
fn test_prefix_match(test_segments: &TestSegments) -> Result<()> {
    let _scope = ambient::test_guard();

    let read_with_prefix = |segment: &Segment, prefix: &str| {
        let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
            JsonPath::new(STR_KEY),
            Match::new_prefix(prefix),
        )));
        let mut points = segment
            .read_filtered(
                None,
                None,
                Some(&filter),
                &Default::default(),
                DeferredBehavior::VisibleOnly,
            )
            .unwrap();
        points.sort_unstable();
        points
    };

    let mut matched_something = false;
    for prefix in ["", "b", "bl", "re", "sol", "solid", "nonexistent-prefix"] {
        let plain_result = read_with_prefix(&test_segments.plain_segment, prefix);
        let struct_result = read_with_prefix(&test_segments.struct_segment, prefix);
        let mmap_result = read_with_prefix(&test_segments.mmap_segment, prefix);

        ensure!(
            plain_result == struct_result,
            "prefix {prefix:?}: plain vs struct mismatch",
        );
        ensure!(
            plain_result == mmap_result,
            "prefix {prefix:?}: plain vs mmap mismatch",
        );
        matched_something |= !plain_result.is_empty();
    }
    ensure!(matched_something, "test probes never matched anything");

    Ok(())
}

/// FacetParams fixture without a filter
fn keyword_facet_request() -> FacetParams {
    let limit = 1000;
    let key: JsonPath = STR_KEY.try_into().unwrap();
    let exact = false; // This is only used at local shard level

    // *** Without filter ***
    FacetParams {
        key: key.clone(),
        limit,
        filter: None,
        exact,
    }
}

/// Checks that the counts are the same as counting each value exactly.
fn validate_facet_result(
    segment: &Segment,
    facet_hits: HashMap<FacetValue, usize>,
    filter: Option<Filter>,
) -> Result<()> {
    let _scope = ambient::test_guard();

    for (value, count) in facet_hits.iter() {
        // Compare against exact count
        let value = ValueVariants::from(value.clone());

        let count_filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
            JsonPath::new(STR_KEY),
            Match::from(value.clone()),
        )));
        let count_filter = Filter::merge_opts(Some(count_filter), filter.clone());

        let exact = segment
            .read_filtered(
                None,
                None,
                count_filter.as_ref(),
                &Default::default(),
                DeferredBehavior::VisibleOnly,
            )
            .unwrap()
            .len();

        ensure!(*count == exact, "Facet value: {value:?}");
    }

    Ok(())
}

fn test_struct_keyword_facet(test_segments: &TestSegments) -> Result<()> {
    let _scope = ambient::test_guard();
    let request = keyword_facet_request();

    // Plain segment should fail, as it does not have a keyword index
    assert!(
        test_segments
            .plain_segment
            .facet(&request, &Default::default())
            .is_err(),
    );

    // Struct segment
    let facet_hits = test_segments
        .struct_segment
        .facet(&request, &Default::default())
        .unwrap();

    validate_facet_result(&test_segments.struct_segment, facet_hits, None).context(here!())
}

fn test_mmap_keyword_facet(test_segments: &TestSegments) -> Result<()> {
    let _scope = ambient::test_guard();
    let request = keyword_facet_request();

    let facet_hits = test_segments
        .mmap_segment
        .facet(&request, &Default::default())
        .unwrap();

    validate_facet_result(&test_segments.mmap_segment, facet_hits, None).context(here!())
}

fn test_struct_keyword_facet_filtered(test_segments: &TestSegments) -> Result<()> {
    let mut request = keyword_facet_request();

    for _ in 0..ATTEMPTS {
        let filter = random_filter(&mut rand::rng(), 3);
        request.filter = Some(filter.clone());

        let facet_hits = ambient::test(|| {
            test_segments
                .struct_segment
                .facet(&request, &Default::default())
        })
        .unwrap();

        validate_facet_result(&test_segments.struct_segment, facet_hits, Some(filter))
            .context(here!())?
    }
    Ok(())
}

fn test_mmap_keyword_facet_filtered(test_segments: &TestSegments) -> Result<()> {
    let mut request = keyword_facet_request();

    for _ in 0..ATTEMPTS {
        let filter = random_filter(&mut rand::rng(), 3);
        request.filter = Some(filter.clone());

        let facet_hits = ambient::test(|| {
            test_segments
                .mmap_segment
                .facet(&request, &Default::default())
        })
        .unwrap();

        validate_facet_result(&test_segments.mmap_segment, facet_hits, Some(filter))
            .context(here!())?
    }
    Ok(())
}

fn test_mmap_order_by_value_stream(test_segments: &TestSegments) -> Result<()> {
    let _scope = ambient::test_guard();
    let segment = &test_segments.mmap_segment;
    let is_stopped = AtomicBool::new(false);
    let visible = DeferredBehavior::VisibleOnly;
    let mut rng = StdRng::seed_from_u64(42);
    let orders = [
        (INT_KEY, Direction::Asc, None),
        (INT_KEY, Direction::Desc, Some(StartFrom::Integer(250))),
        (FLT_KEY, Direction::Desc, None),
        (FLT_KEY, Direction::Asc, Some(StartFrom::Float(5.0))),
    ];
    for _ in 0..ATTEMPTS {
        let geo_radius = GeoRadius {
            center: GeoPoint::new_unchecked(
                rng.random_range(LON_RANGE),
                rng.random_range(LAT_RANGE),
            ),
            radius: OrderedFloat(rng.random_range(1.0..1_000_000.0)),
        };
        let filter =
            random_filter(&mut rng, 2).merge_owned(Filter::new_must_not(Condition::Field(
                FieldCondition::new_geo_radius(JsonPath::new(GEO_KEY), geo_radius),
            )));
        let reads_cold_index = segment.payload_index.borrow().with_view(|view| {
            Ok::<_, anyhow::Error>(view.filter_context(&filter)?.reads_cold_index())
        })?;
        ensure!(reads_cold_index, "{filter:?}");
        let passing: HashSet<_> = segment
            .read_filtered(None, None, Some(&filter), &is_stopped, visible)?
            .into_iter()
            .collect();

        for (key, direction, start_from) in &orders {
            let order_by = OrderBy {
                key: JsonPath::new(key),
                direction: Some(*direction),
                start_from: *start_from,
            };
            let stream = |limit, filter| {
                segment.with_view(|view| {
                    view.filtered_read_by_value_stream(
                        &order_by,
                        limit,
                        filter,
                        &is_stopped,
                        visible,
                    )
                })
            };
            let unfiltered = stream(None, None)?;
            for (limit, expected_checks) in
                [(Some(1), 1), (Some(10), 3), (Some(100), 5000), (None, 0)]
            {
                let expected = unfiltered
                    .iter()
                    .filter(|(_, id)| passing.contains(id))
                    .take(limit.unwrap_or(usize::MAX))
                    .copied()
                    .collect_vec();
                let page = stream(limit, Some((&filter, expected_checks)))?;
                ensure!(page == expected, "{order_by:?} {limit:?} {filter:?}");
            }
        }
    }
    Ok(())
}
