use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::ambient;
use common::flags::FeatureFlags;
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng};
use tempfile::Builder;
use uuid::Uuid;

use super::config::LadderConfig;
use super::env::with_ladder_enabled;
use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::query_context::QueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use crate::entry::entry_point::{ReadSegmentEntry, SegmentEntry as _, StorageSegmentEntry as _};
use crate::fixtures::cold_fs_fixtures::{ColdFile, ColdFs};
use crate::index::VectorIndexEnum;
use crate::segment::Segment;
use crate::segment::read_only::ReadOnlySegment;
use crate::segment_constructor::build_segment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::types::{
    Condition, Distance, Filter, HasIdCondition, HnswConfig, HnswGlobalConfig, Indexes,
    PointIdType, SearchParams, SegmentConfig, SeqNumberType, VectorDataConfig, VectorStorageType,
    WithPayload,
};

const DIM: usize = 128;
const POINTS: usize = 3_000;
const CENTERS: usize = 30;
const TOP: usize = 10;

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
        source
            .upsert_point(row as u64 + 1, point_id(row), vectors)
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

    // A filtered query is served by the plain scan
    let allowed: AHashSet<PointIdType> = (0..50).map(point_id).collect();
    let filter = Filter::new_must(Condition::HasId(HasIdCondition::from(allowed.clone())));
    let found = search(&segment, &queries[0], Some(&filter), None);
    assert_eq!(found.len(), TOP);
    assert!(found.iter().all(|(id, _)| allowed.contains(id)));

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
}
