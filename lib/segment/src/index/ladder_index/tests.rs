use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::ambient;
use common::flags::FeatureFlags;
use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng};
use serde_json::json;
use tempfile::Builder;
use uuid::Uuid;

use super::config::{LadderConfig, PointMap};
use super::env::{
    CellTableKnobs, LadderFilterKnobs, LadderSearchKnobs, RestOfCodes, WideAnswers,
    cell_table_knobs, filter_knobs, search_knobs, set_cell_table_knobs_for_test,
    set_filter_knobs_for_test, set_search_knobs_for_test, with_ladder_enabled,
};
use super::search::{FilterPlanKind, filter_plan_counts};
use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::query_context::QueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use crate::entry::entry_point::{
    NonAppendableSegmentEntry as _, ReadSegmentEntry, SegmentEntry as _, StorageSegmentEntry as _,
};
use crate::fixtures::cold_fs_fixtures::{ColdFile, ColdFs};
use crate::index::VectorIndexEnum;
use crate::json_path::JsonPath;
use crate::segment::Segment;
use crate::segment::read_only::ReadOnlySegment;
use crate::segment_constructor::build_segment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::types::{
    Condition, Distance, FieldCondition, Filter, HasIdCondition, HnswConfig, HnswGlobalConfig,
    Indexes, Payload, PayloadFieldSchema, PointIdType, Range, SearchParams, SegmentConfig,
    SeqNumberType, VectorDataConfig, VectorStorageType, WithPayload,
};
use crate::vector_storage::query::RecoQuery;

const DIM: usize = 128;
const POINTS: usize = 3_000;
const CENTERS: usize = 30;
const TOP: usize = 10;
/// Values of the `group` payload field, each on an equal share of the points.
const GROUPS: usize = 5;
/// Values of the first of the `parts` of a point.
const KINDS: usize = 300;
/// The only row without a `score`.
const NO_SCORE: usize = 13;

/// The knobs are those of the process: held by a test that sets them.
static KNOBS: Mutex<()> = Mutex::new(());

mod places;

/// Points around `CENTERS` random centers.
fn clustered(rng: &mut StdRng, count: usize, centers: &[Vec<f32>]) -> Vec<Vec<f32>> {
    (0..count)
        .map(|_| {
            let center = &centers[rng.random_range(0..centers.len())];
            center
                .iter()
                .map(|&c| c + rng.random_range(-0.3..0.3))
                .collect()
        })
        .collect()
}

fn build(vectors: &[Vec<f32>], segments_path: &Path) -> Segment {
    build_with(vectors, segments_path, Tenants::None)
}

/// Whether the `owner` of a point is a tenant.
enum Tenants {
    None,
    /// Its points are stored together, as the optimizer does.
    Owners,
}

/// Two thirds of the points have one owner, ten others share the rest.
fn owner(row: usize) -> String {
    if row.is_multiple_of(3) {
        format!("o{}", row % 30)
    } else {
        "large".to_owned()
    }
}

fn build_with(vectors: &[Vec<f32>], segments_path: &Path, tenants: Tenants) -> Segment {
    let segment_config = |storage_type, index| SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Dot,
                storage_type,
                index,
                quantization_config: None,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };

    let source_dir = Builder::new().prefix("ladder_source").tempdir().unwrap();
    let (mut source, _) = build_segment(
        source_dir.path(),
        &segment_config(VectorStorageType::default(), Indexes::Plain {}),
        None,
        true,
    )
    .unwrap();
    for (row, vector) in vectors.iter().enumerate() {
        let vectors = NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vector.as_slice().into());
        let op_num = row as u64 + 1;
        source.upsert_point(op_num, point_id(row), vectors).unwrap();
        let payload = json!({
            "group": format!("g{}", row % GROUPS),
            "rank": row,
            "place": {"lon": longitude(row), "lat": 0.0},
            "parts": [{"kind": row % KINDS}, {"kind": KINDS + row % 2}],
            "color": row % 7,
            "owner": owner(row),
        });
        let mut payload: Payload = serde_json::from_value(payload).unwrap();
        if row != NO_SCORE {
            payload.0.insert("score".to_owned(), json!(row));
        }
        source
            .set_full_payload(op_num, point_id(row), &payload)
            .unwrap();
    }

    let temp_dir = Builder::new().prefix("ladder_builder").tempdir().unwrap();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &segment_config(
            VectorStorageType::Mmap,
            Indexes::Hnsw(HnswConfig::default()),
        ),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    // Field indexes read from their files on demand, as on an object store
    for (field, schema) in [
        ("group", json!({"type": "keyword", "memory": "cold"})),
        (
            "rank",
            json!({"type": "integer", "lookup": false, "range": true, "memory": "cold"}),
        ),
        ("place", json!({"type": "geo", "memory": "cold"})),
        ("parts[].kind", json!({"type": "integer", "memory": "cold"})),
        (
            "score",
            json!({"type": "integer", "lookup": false, "range": true, "memory": "cold"}),
        ),
    ] {
        builder.add_indexed_field(
            JsonPath::new(field),
            PayloadFieldSchema::FieldParams(serde_json::from_value(schema).unwrap()),
        );
    }
    match tenants {
        Tenants::None => (),
        Tenants::Owners => {
            let field = JsonPath::new("owner");
            let schema = json!({"type": "keyword", "is_tenant": true, "memory": "cold"});
            let schema = PayloadFieldSchema::FieldParams(serde_json::from_value(schema).unwrap());
            source
                .create_field_index(vectors.len() as u64 + 1, &field, Some(&schema))
                .unwrap();
            builder.add_indexed_field(field.clone(), schema);
            builder.set_defragment_keys(vec![field]);
        }
    }
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(segments_path);
    segment.flush(true).unwrap();
    segment
}

/// The longitude of a row: spread evenly over the globe, in an order of its own.
fn longitude(row: usize) -> f64 {
    (row * 7 % POINTS) as f64 / POINTS as f64 * 360.0 - 180.0
}

/// A filter on the points in this share of the longitudes. Its index is asked point by point.
fn west_of(share: f64) -> Filter {
    let bounds = json!({
        "top_left": {"lon": -180.0, "lat": 80.0},
        "bottom_right": {"lon": share * 360.0 - 180.0, "lat": -80.0},
    });
    serde_json::from_value(json!({"must": [{"key": "place", "geo_bounding_box": bounds}]})).unwrap()
}

/// The external id of a row: unlike its offset, a UUID for every third row.
fn point_id(row: usize) -> PointIdType {
    if row.is_multiple_of(3) {
        PointIdType::Uuid(Uuid::from_u128(0xabcd_0000_0000_0000 + row as u128))
    } else {
        PointIdType::NumId(1_000_000 + 7 * row as u64)
    }
}

fn search(
    segment: &impl ReadSegmentEntry,
    query: &[f32],
    filter: Option<&Filter>,
    params: Option<&SearchParams>,
) -> Vec<(PointIdType, SeqNumberType)> {
    let query = QueryVector::Nearest(VectorInternal::Dense(query.to_vec()));
    let query_context = QueryContext::new(usize::MAX, ambient::current());
    let found = segment
        .search_batch(
            DEFAULT_VECTOR_NAME,
            &[&query],
            &WithPayload::from(false),
            &false.into(),
            filter,
            TOP,
            params,
            &query_context.get_segment_query_context(),
        )
        .unwrap()
        .pop()
        .unwrap();
    found
        .into_iter()
        .map(|point| (point.id, point.version))
        .collect()
}

#[test]
fn ladder_replaces_hnsw_behind_the_switch() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 20, &centers);

    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    let path = segment.data_path();
    assert!(LadderConfig::get_config_path(&path.join("vector_index")).exists());
    match &*segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_index
        .borrow()
    {
        VectorIndexEnum::Ladder(index) => {
            assert_eq!(index.config().indexed_vector_count, POINTS);
            assert!(index.config().record_count > POINTS, "no copies");
            assert!(index.config().cell_count > index.config().leaf_count);
        }
        other @ (VectorIndexEnum::Plain(_)
        | VectorIndexEnum::Hnsw(_)
        | VectorIndexEnum::SparseRam(_)
        | VectorIndexEnum::SparseCompressedImmutableRamF32(_)
        | VectorIndexEnum::SparseCompressedImmutableRamF16(_)
        | VectorIndexEnum::SparseCompressedImmutableRamU8(_)
        | VectorIndexEnum::SparseCompressedMmapF32(_)
        | VectorIndexEnum::SparseCompressedMmapF16(_)
        | VectorIndexEnum::SparseCompressedMmapU8(_)) => {
            panic!("expected a ladder index, got {other:?}")
        }
    }

    // Close to the exact search, which goes through the plain scan
    let exact = SearchParams {
        exact: true,
        ..Default::default()
    };
    let mut hits = 0;
    let mut found_by_query = Vec::new();
    for query in &queries {
        let expected = search(&segment, query, None, Some(&exact));
        let found = search(&segment, query, None, None);
        assert_eq!(found.len(), TOP);
        // The version of a point is the operation that wrote it
        for (id, version) in &found {
            let row = (0..POINTS).find(|&row| point_id(row) == *id).unwrap();
            assert_eq!(*version, row as u64 + 1);
        }
        hits += found.iter().filter(|id| expected.contains(id)).count();
        found_by_query.push(found);
    }

    // `hnsw_ef` of a request is the number of leaves to probe: with all the leaves the answer is
    // that of the default width, which is wider than this index
    let all_leaves = SearchParams {
        hnsw_ef: Some(POINTS),
        ..Default::default()
    };
    let one_leaf = SearchParams {
        hnsw_ef: Some(1),
        ..Default::default()
    };
    for (query, expected) in queries.iter().zip(&found_by_query) {
        assert_eq!(&search(&segment, query, None, Some(&all_leaves)), expected);
        assert_eq!(search(&segment, query, None, Some(&one_leaf)).len(), TOP);
    }
    let recall = hits as f64 / (queries.len() * TOP) as f64;
    assert!(recall >= 0.9, "recall {recall}");

    // A filter on a few points: their final records are read, whatever their leaves
    let allowed: AHashSet<PointIdType> = (0..50).map(point_id).collect();
    let has_id = Filter::new_must(Condition::HasId(HasIdCondition::from(allowed.clone())));
    let found = search(&segment, &queries[0], Some(&has_id), None);
    assert_eq!(found.len(), TOP);
    assert!(found.iter().all(|(id, _)| allowed.contains(id)));

    // Filters on a fifth of the points and on a tenth, once narrow and once sent through
    // the leaves by a budget no filter fits in
    let group = Filter::new_must(Condition::Field(FieldCondition::new_match(
        JsonPath::new("group"),
        "g3".to_owned().into(),
    )));
    let rank = Filter::new_must(Condition::Field(FieldCondition::new_range(
        JsonPath::new("rank"),
        Range {
            lt: Some(((POINTS / 10) as f64).into()),
            gt: None,
            gte: None,
            lte: None,
        },
    )));
    // Every plan of a filter: the group by the records of its points, for they are scattered, and
    // the range narrow, then with no narrow budget (the range goes by its stage codes), then with no budget at all (through the
    // leaves, the filter asked as the payload index gives it), then the last two without cells
    let default_knobs = filter_knobs();
    let default_search = search_knobs();
    let whole_leaves = LadderSearchKnobs {
        probe_leaves: default_search.probe_leaves,
        stage2_factor: default_search.stage2_factor,
        rescore_factor: default_search.rescore_factor,
        cell_pool: 0,
        coverage: default_search.coverage,
    };
    let no_narrow = LadderFilterKnobs {
        narrow_bytes: 0,
        leaf_bytes: default_knobs.leaf_bytes,
        point_requests: default_knobs.point_requests,
        coverage: default_knobs.coverage,
        wide_answers: default_knobs.wide_answers,
    };
    let no_budget = LadderFilterKnobs {
        narrow_bytes: 0,
        leaf_bytes: 0,
        point_requests: default_knobs.point_requests,
        coverage: default_knobs.coverage,
        wide_answers: default_knobs.wide_answers,
    };
    let plans = [
        (default_knobs, default_search),
        (no_narrow, default_search),
        (no_budget, default_search),
        (no_narrow, whole_leaves),
        (no_budget, whole_leaves),
    ];
    let queries_by = |kind: FilterPlanKind| {
        filter_plan_counts()
            .into_iter()
            .find(|&(counted, _)| counted == kind)
            .map_or(0, |(_, count)| count)
    };
    let by_records = queries_by(FilterPlanKind::Records);
    let mut filtered_by_plan = Vec::new();
    for (knobs, search_knobs) in plans {
        set_filter_knobs_for_test(knobs);
        set_search_knobs_for_test(search_knobs);
        let mut filtered = Vec::new();
        for filter in [&group, &rank] {
            let mut hits = 0;
            for query in &queries {
                let expected = search(&segment, query, Some(filter), Some(&exact));
                let found = search(&segment, query, Some(filter), None);
                assert_eq!(found.len(), TOP);
                hits += found.iter().filter(|id| expected.contains(id)).count();
                filtered.push(found);
            }
            let recall = hits as f64 / (queries.len() * TOP) as f64;
            assert!(recall >= 0.9, "filtered recall {recall} with {knobs:?}");
        }
        filtered_by_plan.push(filtered);
    }
    set_search_knobs_for_test(default_search);
    assert_eq!(
        queries_by(FilterPlanKind::Records) - by_records,
        2 * queries.len() as u64
    );

    // Most of the points: the stage codes of all are read at once
    set_filter_knobs_for_test(no_narrow);
    let by_codes = queries_by(FilterPlanKind::PointCodes);
    let most = west_of(0.6);
    let mut hits = 0;
    for query in &queries {
        let expected = search(&segment, query, Some(&most), Some(&exact));
        let found = search(&segment, query, Some(&most), None);
        hits += found.iter().filter(|id| expected.contains(id)).count();
    }
    let recall = hits as f64 / (queries.len() * TOP) as f64;
    assert!(recall >= 0.9, "recall {recall} by stage codes");
    assert_eq!(
        queries_by(FilterPlanKind::PointCodes) - by_codes,
        queries.len() as u64
    );

    // Filters whose index is asked about every point: the answers come back in another order. On
    // their own and as one of two conditions
    set_filter_knobs_for_test(no_budget);
    for share in [0.3, 0.6, 0.9] {
        let place = west_of(share);
        let mut either = west_of(share);
        either.should = either.must.take();
        either
            .should
            .as_mut()
            .unwrap()
            .extend(group.must.clone().unwrap());
        for filter in [&place, &either] {
            let mut hits = 0;
            for query in &queries {
                let expected = search(&segment, query, Some(filter), Some(&exact));
                let found = search(&segment, query, Some(filter), None);
                hits += found.iter().filter(|id| expected.contains(id)).count();
            }
            let recall = hits as f64 / (queries.len() * TOP) as f64;
            assert!(
                recall >= 0.9,
                "recall {recall} with {share} of the longitudes"
            );
        }
    }

    // The same answers from a read-only segment read as from an object store: the records of
    // the leaves in one round, the final records of the candidates in another. Ids and
    // versions come with the final records, so the id tracker adds no round.
    let cold = ColdFs::new(&path);
    let read_only =
        ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
    for (index, (query, expected)) in queries.iter().zip(&found_by_query).enumerate() {
        let (found, cost) = cold.measure(|| search(&read_only, query, None, None));
        assert_eq!(&found, expected);
        if index == 0 {
            assert_eq!(cost.rounds, 2, "{cost}");
        }
    }

    // The cells of the leaves are picked in RAM: a search narrower than the index reads parts of the
    // leaves in the same two rounds
    let few_leaves = SearchParams {
        hnsw_ef: Some(4),
        ..Default::default()
    };
    let cold = ColdFs::new(&path);
    let read_only =
        ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
    for (index, query) in queries.iter().enumerate() {
        let expected = search(&segment, query, None, Some(&few_leaves));
        let (found, cost) = cold.measure(|| search(&read_only, query, None, Some(&few_leaves)));
        assert_eq!(found, expected);
        // Later queries find some of their blocks read already
        if index == 0 {
            assert_eq!(cost.rounds, 2, "{cost}");
        }
    }

    // Filtered, every plan again
    for ((knobs, search_knobs), expected) in plans.into_iter().zip(&filtered_by_plan) {
        set_filter_knobs_for_test(knobs);
        set_search_knobs_for_test(search_knobs);
        let cold = ColdFs::new(&path);
        let read_only =
            ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
        let mut expected = expected.iter();
        for filter in [&group, &rank] {
            for (index, query) in queries.iter().enumerate() {
                let (found, cost) = cold.measure(|| search(&read_only, query, Some(filter), None));
                assert_eq!(Some(&found), expected.next());
                if index == 0 {
                    println!("{knobs:?}: first filtered query {cost}");
                }
            }
        }
    }

    // Without cells, a scattered filter whose leaves do not fit the budget: the points of the best
    // leaves are read by offset, half of the points of the filter here
    set_search_knobs_for_test(LadderSearchKnobs {
        probe_leaves: 2,
        stage2_factor: default_search.stage2_factor,
        rescore_factor: default_search.rescore_factor,
        cell_pool: 0,
        coverage: default_search.coverage,
    });
    set_filter_knobs_for_test(LadderFilterKnobs {
        narrow_bytes: 0,
        leaf_bytes: 100_000,
        point_requests: POINTS / 10,
        coverage: default_knobs.coverage,
        wide_answers: default_knobs.wide_answers,
    });
    let ranked_before = queries_by(FilterPlanKind::RankedPoints);
    let cold = ColdFs::new(&path);
    let read_only =
        ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
    let mut hits = 0;
    for (index, query) in queries.iter().enumerate() {
        let expected = search(&segment, query, Some(&group), Some(&exact));
        let found = search(&segment, query, Some(&group), None);
        assert_eq!(found.len(), TOP);
        hits += found.iter().filter(|id| expected.contains(id)).count();
        let (cold_found, cost) = cold.measure(|| search(&read_only, query, Some(&group), None));
        assert_eq!(cold_found, found);
        if index == 0 {
            println!("ranked points: first filtered query {cost}");
        }
    }
    assert_eq!(
        queries_by(FilterPlanKind::RankedPoints) - ranked_before,
        2 * queries.len() as u64
    );
    let recall = hits as f64 / (queries.len() * TOP) as f64;
    println!("ranked points: recall {recall}");
    assert!(
        recall >= 0.8,
        "filtered recall {recall} of the ranked points"
    );

    // An index built when the map of points told only their leaves: it is searched as one without
    // cells, by the same leaves
    let index_path = path.join("vector_index");
    let mut config = LadderConfig::load_universal(
        &common::universal_io::MmapFs,
        &index_path.join("ladder_config.json"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(config.point_map, PointMap::Records);
    let u32s = |file: &str| -> Vec<u32> {
        let bytes = fs_err::read(index_path.join(file)).unwrap();
        let values = bytes.as_chunks::<4>().0.iter();
        values.map(|x| u32::from_le_bytes(*x)).collect()
    };
    let leaf_offsets = u32s("ladder_leaves.bin");
    let leaves: Vec<u8> = u32s(PointMap::Records.file())
        .into_iter()
        .flat_map(|record| {
            let leaf = leaf_offsets.partition_point(|&first| first <= record) - 1;
            (leaf as u32).to_le_bytes()
        })
        .collect();
    fs_err::write(index_path.join(PointMap::Leaves.file()), leaves).unwrap();
    config.point_map = PointMap::Leaves;
    config
        .save(&LadderConfig::get_config_path(&index_path))
        .unwrap();
    set_search_knobs_for_test(default_search);
    set_filter_knobs_for_test(no_narrow);
    let cold = ColdFs::new(&path);
    let read_only =
        ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
    for (query, expected) in queries.iter().zip(&filtered_by_plan[3]) {
        assert_eq!(&search(&read_only, query, Some(&group), None), expected);
    }
    set_filter_knobs_for_test(default_knobs);
}

/// Filters of several conditions. Whichever of them are listed and whichever the payload index is
/// asked about, the points found pass all and are the nearest.
/// The codes of the cells are read whole at open, or in parts by the searches: they find the same.
#[test]
fn codes_of_cells_are_read_at_open_or_by_searches() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let default_knobs = cell_table_knobs();
    let default_filter = filter_knobs();
    let mut rng = StdRng::seed_from_u64(78);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 10, &centers);
    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    let path = segment.data_path();
    // By the records of the points of a filter too
    set_filter_knobs_for_test(LadderFilterKnobs {
        narrow_bytes: 0,
        ..default_filter
    });
    let group = serde_json::from_value::<Filter>(
        json!({"must": [{"key": "group", "match": {"value": "g1"}}]}),
    )
    .unwrap();
    let few_leaves = SearchParams {
        hnsw_ef: Some(1),
        ..Default::default()
    };
    let requests = [
        (None, None),
        (None, Some(&few_leaves)),
        (Some(&group), None),
        (Some(&group), Some(&few_leaves)),
        (Some(&west_of(0.7)), Some(&few_leaves)),
    ];
    let expected: Vec<_> = requests
        .iter()
        .flat_map(|&(filter, params)| queries.iter().map(move |query| (query, filter, params)))
        .map(|(query, filter, params)| search(&segment, query, filter, params))
        .collect();

    for (gap_bytes, leaves_at_once, rest) in [
        (0, 1, RestOfCodes::Never),
        (0, 1, RestOfCodes::InBackground),
        (
            default_knobs.gap_bytes,
            default_knobs.leaves_at_once,
            RestOfCodes::Never,
        ),
    ] {
        set_cell_table_knobs_for_test(CellTableKnobs {
            at_open_bytes: 0,
            gap_bytes,
            leaves_at_once,
            rest,
        });
        let cold = ColdFs::new(&path);
        let read_only =
            ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
        let mut expected = expected.iter();
        for (filter, params) in requests {
            for (index, query) in queries.iter().enumerate() {
                let (found, cost) = cold.measure(|| search(&read_only, query, filter, params));
                assert_eq!(Some(&found), expected.next());
                if index == 0 {
                    println!("{rest:?}, {leaves_at_once} leaves at once: first query {cost}");
                }
            }
        }
    }
    set_cell_table_knobs_for_test(default_knobs);
    set_filter_knobs_for_test(default_filter);
}

#[test]
fn conditions_are_listed_or_asked_about() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let default_knobs = filter_knobs();
    let mut rng = StdRng::seed_from_u64(77);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 20, &centers);
    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    let path = segment.data_path();
    let cold = ColdFs::new(&path);
    let read_only =
        ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();

    let group = json!({"key": "group", "match": {"value": "g1"}});
    let west = |share: f64| {
        json!({"key": "place", "geo_bounding_box": {
            "top_left": {"lon": -180.0, "lat": 80.0},
            "bottom_right": {"lon": share * 360.0 - 180.0, "lat": -80.0},
        }})
    };
    let is_west = |row: usize, share: f64| longitude(row) < share * 360.0 - 180.0;
    let rank = json!({"key": "rank", "range": {"lt": 2000}});
    type Passes<'a> = Box<dyn Fn(usize) -> bool + 'a>;
    let filters: [(serde_json::Value, Passes<'_>); 6] = [
        (
            json!({"must": [group, west(0.5)]}),
            Box::new(|row| row % GROUPS == 1 && is_west(row, 0.5)),
        ),
        (
            json!({"must": [group, rank], "must_not": [west(0.3)]}),
            Box::new(|row| row % GROUPS == 1 && row < 2000 && !is_west(row, 0.3)),
        ),
        (
            json!({"must": [group, {"should": [west(0.2), rank]}]}),
            Box::new(|row| row % GROUPS == 1 && (row < 2000 || is_west(row, 0.2))),
        ),
        (
            json!({"must": [rank], "should": [group, west(0.4)]}),
            Box::new(|row| row < 2000 && (row % GROUPS == 1 || is_west(row, 0.4))),
        ),
        // A condition without a list
        (
            json!({"must": [group, {"key": "group", "values_count": {"gte": 1}}, west(0.6)]}),
            Box::new(|row| row % GROUPS == 1 && is_west(row, 0.6)),
        ),
        // Many more points are expected to pass than do
        (
            json!({"must": [group, west(0.05)]}),
            Box::new(|row| row % GROUPS == 1 && is_west(row, 0.05)),
        ),
    ];
    let rows: HashMap<PointIdType, usize> = (0..POINTS).map(|row| (point_id(row), row)).collect();
    let exact = SearchParams {
        exact: true,
        ..Default::default()
    };
    let queries_by = |kind: FilterPlanKind| {
        let counts = filter_plan_counts();
        counts.iter().find(|(other, _)| *other == kind).unwrap().1
    };
    let kinds = [FilterPlanKind::AskedOfListed, FilterPlanKind::AskedAgain];
    for answers in [
        WideAnswers::Cheapest,
        WideAnswers::Listed,
        WideAnswers::Shortest,
        WideAnswers::Asked,
    ] {
        // With final records of all points of a filter, and without
        for narrow_bytes in [default_knobs.narrow_bytes, 0] {
            let mut knobs = default_knobs;
            knobs.wide_answers = answers;
            knobs.narrow_bytes = narrow_bytes;
            set_filter_knobs_for_test(knobs);
            let before = kinds.map(queries_by);
            for (filter, passes) in &filters {
                let json = filter;
                let filter: Filter = serde_json::from_value(filter.clone()).unwrap();
                let mut hits = 0;
                let mut asked = 0;
                for query in &queries {
                    let expected = search(&segment, query, Some(&filter), Some(&exact));
                    let found = search(&read_only, query, Some(&filter), None);
                    assert!(found.iter().all(|(id, _)| passes(rows[id])), "{json}");
                    asked += expected.len();
                    hits += found.iter().filter(|id| expected.contains(id)).count();
                }
                let recall = hits as f64 / asked as f64;
                println!("{answers:?}, {narrow_bytes} B, {json}: recall {recall}");
                assert!(
                    recall >= 0.9,
                    "{answers:?}, {narrow_bytes} B, {json}: {recall}"
                );
            }
            let counts = kinds.map(queries_by);
            println!("{answers:?}, {narrow_bytes} B: {before:?} and {counts:?} queries asked");
            match answers {
                WideAnswers::Shortest => assert!(counts[0] > before[0]),
                WideAnswers::Asked => assert!(counts[1] > before[1]),
                WideAnswers::Cheapest | WideAnswers::Listed => {}
            }
        }
    }

    // Several queries at once: the lists one of them had to read serve the others
    for answers in [WideAnswers::Shortest, WideAnswers::Asked] {
        let mut knobs = default_knobs;
        knobs.wide_answers = answers;
        knobs.narrow_bytes = 0;
        set_filter_knobs_for_test(knobs);
        for (filter, passes) in &filters {
            let filter: Filter = serde_json::from_value(filter.clone()).unwrap();
            let vectors: Vec<QueryVector> = queries
                .iter()
                .map(|query| QueryVector::Nearest(VectorInternal::Dense(query.clone())))
                .collect();
            let query_context = QueryContext::new(usize::MAX, ambient::current());
            let found = read_only
                .search_batch(
                    DEFAULT_VECTOR_NAME,
                    &vectors.iter().collect::<Vec<_>>(),
                    &WithPayload::from(false),
                    &false.into(),
                    Some(&filter),
                    TOP,
                    None,
                    &query_context.get_segment_query_context(),
                )
                .unwrap();
            assert_eq!(found.len(), queries.len());
            let (mut hits, mut asked) = (0, 0);
            for (query, found) in queries.iter().zip(found) {
                let expected = search(&segment, query, Some(&filter), Some(&exact));
                assert!(found.iter().all(|point| passes(rows[&point.id])));
                asked += expected.len();
                let is_expected = |id| expected.iter().any(|(other, _)| *other == id);
                hits += found.iter().filter(|point| is_expected(point.id)).count();
            }
            assert!(hits as f64 >= 0.9 * asked as f64, "{hits} of {asked}");
        }
    }
    set_filter_knobs_for_test(default_knobs);
}

/// Filters that say nothing, that have no list of points of their own, or that an index of another
/// kind cannot list, and queries that do not go through the ladder.
#[test]
fn filters_without_lists_are_honoured() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let default_knobs = filter_knobs();
    let mut rng = StdRng::seed_from_u64(78);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 20, &centers);
    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let mut segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    let path = segment.data_path();
    let cold = ColdFs::new(&path);
    let read_only =
        ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
    let rows: HashMap<PointIdType, usize> = (0..POINTS).map(|row| (point_id(row), row)).collect();
    let exact = SearchParams {
        exact: true,
        ..Default::default()
    };

    let kind = |kind: usize| {
        let of_part = json!({"must": [{"key": "kind", "match": {"value": kind}}]});
        json!({"nested": {"key": "parts", "filter": of_part}})
    };
    type Passes = fn(usize) -> bool;
    let filters: [(serde_json::Value, Passes); 9] = [
        (json!({}), |_| true),
        (json!({"must": [], "should": []}), |_| true),
        // Only what is not wanted
        (
            json!({"must_not": [{"key": "rank", "range": {"lt": POINTS - 25}}]}),
            |row| row >= POINTS - 25,
        ),
        // The index of the field only knows ranges
        (
            json!({"must": [{"key": "rank", "match": {"value": 77}}]}),
            |row| row == 77,
        ),
        (json!({"must": [kind(5)]}), |row| row % KINDS == 5),
        (json!({"must": [kind(KINDS + 1)]}), |row| row % 2 == 1),
        (
            json!({"must": [{"should": [
                {"key": "group", "match": {"value": "g1"}},
                {"key": "group", "match": {"value": "g2"}},
            ]}]}),
            |row| [1, 2].contains(&(row % GROUPS)),
        ),
        // A field without an index, alone and with one that has it
        (
            json!({"must": [{"key": "color", "match": {"value": 3}}]}),
            |row| row % 7 == 3,
        ),
        (
            json!({"must": [
                {"key": "group", "match": {"value": "g1"}},
                {"key": "color", "match": {"value": 3}},
            ]}),
            |row| row % GROUPS == 1 && row % 7 == 3,
        ),
    ];
    // Narrow filters have their points listed, and none is narrow without bytes to read
    for leaf_bytes in [default_knobs.leaf_bytes, 0] {
        let mut knobs = default_knobs;
        knobs.leaf_bytes = leaf_bytes;
        set_filter_knobs_for_test(knobs);
        for (json, passes) in &filters {
            let filter: Filter = serde_json::from_value(json.clone()).unwrap();
            let (mut hits, mut asked) = (0, 0);
            for query in &queries {
                let expected = search(&segment, query, Some(&filter), Some(&exact));
                let found = search(&read_only, query, Some(&filter), None);
                assert!(found.iter().all(|(id, _)| passes(rows[id])), "{json}");
                asked += expected.len();
                hits += found.iter().filter(|id| expected.contains(id)).count();
            }
            println!("{leaf_bytes} B, {json}: {hits} of {asked}");
            let is_narrow = (0..POINTS).filter(|&row| passes(row)).count() < 100;
            if leaf_bytes > 0 || !is_narrow {
                assert!(
                    hits as f64 >= 0.9 * asked as f64,
                    "{json}: {hits} of {asked}"
                );
            }
        }
    }
    set_filter_knobs_for_test(default_knobs);

    // Other queries are answered by a plain scan, that has a filter too
    let filter: Filter = serde_json::from_value(filters[4].0.clone()).unwrap();
    let nearest = QueryVector::Nearest(VectorInternal::Dense(queries[0].clone()));
    let recommended = QueryVector::RecommendBestScore(RecoQuery::new(
        vec![VectorInternal::Dense(queries[0].clone())],
        vec![],
    ));
    let query_context = QueryContext::new(usize::MAX, ambient::current());
    for batch in [&[&recommended][..], &[&nearest, &recommended]] {
        let found = read_only
            .search_batch(
                DEFAULT_VECTOR_NAME,
                batch,
                &WithPayload::from(false),
                &false.into(),
                Some(&filter),
                TOP,
                None,
                &query_context.get_segment_query_context(),
            )
            .unwrap();
        assert_eq!(found.len(), batch.len());
        for found in found {
            assert_eq!(found.len(), POINTS / KINDS);
            let mut found = found.iter().map(|point| rows[&point.id]);
            assert!(found.all(filters[4].1));
        }
    }

    // The index of the field still counts a point deleted since, and so as many points as there are.
    // One of them has no value
    segment.append_only_mutations = true;
    segment
        .delete_point(POINTS as u64 + 10, point_id(NO_SCORE + 1))
        .unwrap();
    let filter = json!({"must": [{"key": "score", "range": {"gte": 0}}]});
    let filter: Filter = serde_json::from_value(filter).unwrap();
    for answers in [WideAnswers::Listed, WideAnswers::Asked] {
        let mut knobs = default_knobs;
        knobs.wide_answers = answers;
        // The points of a narrow filter are taken from the list of the condition as it is
        knobs.leaf_bytes = 0;
        set_filter_knobs_for_test(knobs);
        let found = search(&segment, &vectors[NO_SCORE], Some(&filter), None);
        assert_eq!(found.len(), TOP);
        let mut found = found.iter().map(|(id, _)| rows[id]);
        assert!(found.all(|row| row != NO_SCORE && row != NO_SCORE + 1));
    }
    set_filter_knobs_for_test(default_knobs);
}

/// A filter whose points are known as bits finds what the same filter does when it is checked point
/// by point, with deleted points too.
#[test]
fn bits_find_what_checks_of_points_do() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let default_knobs = filter_knobs();
    let mut rng = StdRng::seed_from_u64(79);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 20, &centers);
    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let mut segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    let is_deleted = |row: usize| row.is_multiple_of(4);
    for row in (0..POINTS).filter(|&row| is_deleted(row)) {
        let op_num = (POINTS + row) as u64 + 1;
        segment.delete_point(op_num, point_id(row)).unwrap();
    }
    let rows: HashMap<PointIdType, usize> = (0..POINTS).map(|row| (point_id(row), row)).collect();

    let groups = json!({"key": "group", "match": {"any": ["g1", "g2"]}});
    let rank = json!({"key": "rank", "range": {"lt": 1000}});
    let west = serde_json::to_value(west_of(0.4)).unwrap();
    type Passes = fn(usize) -> bool;
    let conditions: [(Vec<serde_json::Value>, Passes); 3] = [
        (vec![groups.clone()], |row| [1, 2].contains(&(row % GROUPS))),
        (vec![groups.clone(), rank], |row| {
            [1, 2].contains(&(row % GROUPS)) || row < 1000
        }),
        (vec![groups, west], |row| {
            [1, 2].contains(&(row % GROUPS)) || longitude(row) < 0.4 * 360.0 - 180.0
        }),
    ];
    for answers in [WideAnswers::Listed, WideAnswers::Asked] {
        let mut knobs = default_knobs;
        knobs.wide_answers = answers;
        knobs.narrow_bytes = 0;
        knobs.leaf_bytes = 0;
        set_filter_knobs_for_test(knobs);
        for (conditions, passes) in &conditions {
            // How many conditions a point passes is counted for each point on its own
            let bits: Filter = serde_json::from_value(json!({"should": conditions})).unwrap();
            let checks = json!({"min_should": {"conditions": conditions, "min_count": 1}});
            let checks: Filter = serde_json::from_value(checks).unwrap();
            for query in &queries {
                let found = search(&segment, query, Some(&bits), None);
                assert_eq!(found.len(), TOP);
                assert!(found.iter().all(|(id, _)| {
                    let row = rows[id];
                    passes(row) && !is_deleted(row)
                }));
                assert_eq!(found, search(&segment, query, Some(&checks), None));
            }
        }
    }
    set_filter_knobs_for_test(default_knobs);
}
