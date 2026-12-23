use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::ambient;
use common::flags::FeatureFlags;
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng};
use serde_json::json;
use tempfile::Builder;
use uuid::Uuid;

use super::config::{
    LADDER_CENTROIDS_FILE, LADDER_LEAVES_FILE, LADDER_POINT_CODES_FILE, LADDER_ROUTER_FILE,
    LadderConfig, ladder_files,
};
use super::env::{LadderFilterKnobs, filter_knobs, set_filter_knobs_for_test, with_ladder_enabled};
use super::upgrade::upgrade_ladder_index;
use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::query_context::QueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use crate::entry::entry_point::{ReadSegmentEntry, SegmentEntry as _, StorageSegmentEntry as _};
use crate::fixtures::cold_fs_fixtures::{ColdFile, ColdFs};
use crate::index::VectorIndexEnum;
use crate::json_path::JsonPath;
use crate::segment::Segment;
use crate::segment::read_only::ReadOnlySegment;
use crate::segment_constructor::build_segment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::types::{
    Condition, Distance, FieldCondition, Filter, HasIdCondition, HnswConfig, HnswGlobalConfig,
    Indexes, PayloadFieldSchema, PointIdType, Range, SearchParams, SegmentConfig, SeqNumberType,
    VectorDataConfig, VectorStorageType, WithPayload,
};

const DIM: usize = 128;
const POINTS: usize = 3_000;
const CENTERS: usize = 30;
const TOP: usize = 10;
/// Values of the `group` payload field, each on an equal share of the points.
const GROUPS: usize = 5;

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
        let payload = json!({"group": format!("g{}", row % GROUPS), "rank": row});
        let payload = serde_json::from_value(payload).unwrap();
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
    ] {
        builder.add_indexed_field(
            JsonPath::new(field),
            PayloadFieldSchema::FieldParams(serde_json::from_value(schema).unwrap()),
        );
    }
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(segments_path);
    segment.flush(true).unwrap();
    segment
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
        }
        other => panic!("expected a ladder index, got {other:?}"),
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
    // Every plan of a filter: narrow, then with no narrow budget (the range goes by its stage
    // codes, the group through the leaves as a list of points), then with no budget at all
    // (through the leaves, the filter asked as the payload index gives it)
    let default_knobs = filter_knobs();
    let plans = [
        default_knobs,
        LadderFilterKnobs {
            narrow_bytes: 0,
            leaf_bytes: default_knobs.leaf_bytes,
        },
        LadderFilterKnobs {
            narrow_bytes: 0,
            leaf_bytes: 0,
        },
    ];
    let mut filtered_by_plan = Vec::new();
    for knobs in plans {
        set_filter_knobs_for_test(knobs);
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

    // Filtered, every plan again
    for (knobs, expected) in plans.into_iter().zip(&filtered_by_plan) {
        set_filter_knobs_for_test(knobs);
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
    set_filter_knobs_for_test(default_knobs);

    // The upgrade tool derives the files a newer format added from those of format version 4:
    // put the index back in that format and compare what the tool writes with the build
    let built = path.join("vector_index");
    let old = Builder::new().prefix("ladder_upgrade").tempdir().unwrap();
    let derived = [
        LADDER_ROUTER_FILE,
        LADDER_CENTROIDS_FILE,
        LADDER_POINT_CODES_FILE,
    ];
    for file in fs_err::read_dir(&built).unwrap() {
        let file = file.unwrap().file_name();
        if !derived.iter().any(|derived| file == *derived) {
            fs_err::copy(built.join(&file), old.path().join(&file)).unwrap();
        }
    }
    let mut leaves = fs_err::read(built.join(LADDER_LEAVES_FILE)).unwrap();
    leaves.extend(fs_err::read(built.join(LADDER_CENTROIDS_FILE)).unwrap());
    fs_err::write(old.path().join(LADDER_LEAVES_FILE), leaves).unwrap();
    let config_path = LadderConfig::get_config_path(old.path());
    let mut config: LadderConfig =
        serde_json::from_slice(&fs_err::read(&config_path).unwrap()).unwrap();
    config.version = 4;
    fs_err::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    upgrade_ladder_index(old.path()).unwrap();
    for file in ladder_files(&built) {
        let name = file.file_name().unwrap();
        assert_eq!(
            fs_err::read(old.path().join(name)).unwrap(),
            fs_err::read(&file).unwrap(),
            "{name:?}",
        );
    }
}
