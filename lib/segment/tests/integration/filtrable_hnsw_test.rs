// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::{PointOffsetType, TelemetryDetail};
use ordered_float::OrderedFloat;
use rand::prelude::StdRng;
use rand::{Rng, RngExt, SeedableRng};
use rstest::rstest;
use segment::data_types::query_context::QueryContext;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use segment::entry::entry_point::{ReadSegmentEntry as _, SegmentEntry};
use segment::fixtures::payload_fixtures::{random_int_payload, random_vector};
use segment::fixtures::query_fixtures::QueryVariant;
use segment::id_tracker::IdTrackerRead as _;
use segment::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs};
use segment::index::{PayloadIndex, PayloadIndexRead, VectorIndexRead};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::segment_constructor::VectorIndexBuildArgs;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    AcornSearchParams, Condition, Distance, FieldCondition, Filter, HasIdCondition, HnswConfig,
    HnswGlobalConfig, Indexes, Memory, PayloadSchemaType, Range, SearchParams, SeqNumberType,
    WithPayload, WithVector,
};
use tempfile::Builder;

fn random_query<R: Rng + ?Sized>(variant: &QueryVariant, rng: &mut R, dim: usize) -> QueryVector {
    segment::fixtures::query_fixtures::random_query(variant, rng, move |rng| {
        random_vector(rng, dim).into()
    })
}

/// One index for all query variants, each with the same queries.
#[test]
fn test_filterable_hnsw() {
    // (name, variant, ef, max failures out of 100)
    let variants = [
        ("nearest", QueryVariant::Nearest, 32, 5),
        // tests that check better precision are in `hnsw_discover_test.rs`
        ("discover", QueryVariant::Discover, 128, 10),
        ("reco_best_score", QueryVariant::RecoBestScore, 64, 10),
        ("reco_sum_scores", QueryVariant::RecoSumScores, 64, 10),
    ];

    let stopped = AtomicBool::new(false);

    let dim = 8;
    let m = 8;
    let num_vectors: u64 = 5_000;
    let ef_construct = 16;
    let distance = Distance::Cosine;
    let full_scan_threshold = 16; // KB
    let indexing_threshold = 500; // num vectors
    let num_payload_values = 2;

    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();

    let int_key = "int";

    let _scope = ambient::test_guard();
    let mut segment = build_simple_segment(dir.path(), dim, distance).unwrap();
    for n in 0..num_vectors {
        let idx = n.into();
        let vector = random_vector(&mut rng, dim);

        let int_payload = random_int_payload(&mut rng, num_payload_values..=num_payload_values);
        let payload = payload_json! {int_key: int_payload};

        segment
            .upsert_point(n as SeqNumberType, idx, only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(n as SeqNumberType, idx, &payload)
            .unwrap();
    }

    let payload_index_ptr = segment.payload_index.clone();

    let hnsw_config = HnswConfig {
        memory: None,
        m,
        ef_construct: Some(ef_construct),
        full_scan_threshold,
        max_indexing_threads: 2,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    let vector_storage = &segment.vector_data[DEFAULT_VECTOR_NAME].vector_storage;
    let quantized_vectors = &segment.vector_data[DEFAULT_VECTOR_NAME].quantized_vectors;

    payload_index_ptr
        .borrow_mut()
        .set_indexed(&JsonPath::new(int_key), PayloadSchemaType::Integer)
        .unwrap();
    let borrowed_payload_index = payload_index_ptr.borrow();
    let mut blocks = Vec::new();
    borrowed_payload_index
        .with_view(|v| {
            v.for_each_payload_block(&JsonPath::new(int_key), indexing_threshold, &mut |block| {
                blocks.push(block);
                Ok(())
            })
        })
        .unwrap();
    for block in &blocks {
        assert!(
            block.condition.range.is_some(),
            "only range conditions should be generated for this type of payload"
        );
    }

    let mut coverage: HashMap<PointOffsetType, usize> = Default::default();
    let px = payload_index_ptr.borrow();
    for block in &blocks {
        let filter = Filter::new_must(Condition::Field(block.condition.clone()));
        let points = px.with_view(|v| v.query_points(&filter, &stopped)).unwrap();
        for point in points {
            coverage.insert(point, coverage.get(&point).unwrap_or(&0) + 1);
        }
    }
    let expected_blocks = num_vectors as usize / indexing_threshold * 2;

    eprintln!("blocks.len() = {:#?}", blocks.len());
    assert!(
        (blocks.len() as i64 - expected_blocks as i64).abs() <= 3,
        "real number of payload blocks is too far from expected"
    );

    assert_eq!(
        coverage.len(),
        num_vectors as usize,
        "not all points are covered by payload blocks"
    );

    let permit_cpu_count = 1; // single-threaded for deterministic build
    let permit = Arc::new(ResourcePermit::dummy(permit_cpu_count as u32));
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: vector_storage.clone(),
            quantized_vectors: quantized_vectors.clone(),
            payload_index: payload_index_ptr.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit,
            old_indices: &[],
            gpu_device: None,
            rng: &mut rng,
            stopped: &stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default(),
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )
    .unwrap();

    let top = 3;
    let attempts = 100;
    let query_seed: u64 = rng.random();
    let mut searches = 0;
    for (name, query_variant, ef, max_failures) in variants {
        let mut rng = StdRng::seed_from_u64(query_seed);
        let mut hits = 0;
        for _ in 0..attempts {
            let query = random_query(&query_variant, &mut rng, dim);

            let range_size = 40;
            let left_range = rng.random_range(0..400);
            let right_range = left_range + range_size;

            let filter = Filter::new_must(Condition::Field(FieldCondition::new_range(
                JsonPath::new(int_key),
                Range {
                    lt: None,
                    gt: None,
                    gte: Some(OrderedFloat(f64::from(left_range))),
                    lte: Some(OrderedFloat(f64::from(right_range))),
                },
            )));

            let filter_query = Some(&filter);

            let index_result = hnsw_index
                .search(
                    &[&query],
                    filter_query,
                    top,
                    Some(&SearchParams {
                        hnsw_ef: Some(ef),
                        ..Default::default()
                    }),
                    &Default::default(),
                )
                .unwrap();

            // check that search was performed using HNSW index
            searches += 1;
            assert_eq!(
                hnsw_index
                    .get_telemetry_data(TelemetryDetail::default())
                    .filtered_large_cardinality
                    .count,
                searches
            );

            let plain_result = segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_index
                .borrow()
                .search(&[&query], filter_query, top, None, &Default::default())
                .unwrap();

            if plain_result == index_result {
                hits += 1;
            }
        }
        eprintln!("{name}: hits = {hits} out of {attempts}");
        assert!(
            attempts - hits <= max_failures,
            "{name}: hits {hits} of {attempts}"
        ); // Not more than X% failures
    }
}

#[rstest]
#[case::plain(50, 16 * 1024)]
#[case::index(1_000, 1)]
fn test_hnsw_search_top_zero(#[case] num_vectors: u64, #[case] full_scan_threshold_kb: usize) {
    let stopped = AtomicBool::new(false);

    let dim = 8;
    let m = 8;
    let ef_construct = 16;
    let distance = Distance::Cosine;
    let indexing_threshold = 500; // num vectors
    let num_payload_values = 2;

    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();

    let int_key = "int";

    let _scope = ambient::test_guard();
    let mut segment = build_simple_segment(dir.path(), dim, distance).unwrap();
    for n in 0..num_vectors {
        let idx = n.into();
        let vector = random_vector(&mut rng, dim);

        let int_payload = random_int_payload(&mut rng, num_payload_values..=num_payload_values);
        let payload = payload_json! {int_key: int_payload};

        segment
            .upsert_point(n as SeqNumberType, idx, only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(n as SeqNumberType, idx, &payload)
            .unwrap();
    }

    let payload_index_ptr = segment.payload_index.clone();

    let hnsw_config = HnswConfig {
        memory: None,
        m,
        ef_construct: Some(ef_construct),
        full_scan_threshold: full_scan_threshold_kb,
        max_indexing_threads: 2,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    let vector_storage = &segment.vector_data[DEFAULT_VECTOR_NAME].vector_storage;
    let quantized_vectors = &segment.vector_data[DEFAULT_VECTOR_NAME].quantized_vectors;

    payload_index_ptr
        .borrow_mut()
        .set_indexed(&JsonPath::new(int_key), PayloadSchemaType::Integer)
        .unwrap();
    let borrowed_payload_index = payload_index_ptr.borrow();
    let mut blocks = Vec::new();
    borrowed_payload_index
        .with_view(|v| {
            v.for_each_payload_block(&JsonPath::new(int_key), indexing_threshold, &mut |block| {
                blocks.push(block);
                Ok(())
            })
        })
        .unwrap();
    for block in &blocks {
        assert!(
            block.condition.range.is_some(),
            "only range conditions should be generated for this type of payload"
        );
    }

    let permit_cpu_count = 1; // single-threaded for deterministic build
    let permit = Arc::new(ResourcePermit::dummy(permit_cpu_count as u32));
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: vector_storage.clone(),
            quantized_vectors: quantized_vectors.clone(),
            payload_index: payload_index_ptr.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit,
            old_indices: &[],
            gpu_device: None,
            rng: &mut rng,
            stopped: &stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default(),
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )
    .unwrap();

    let top = 0;
    let query = random_query(&QueryVariant::Nearest, &mut rng, dim);

    hnsw_index
        .search(
            &[&query],
            None,
            top,
            Some(&Default::default()),
            &Default::default(),
        )
        .unwrap();
}

/// A filtered graph search is counted under the algorithm it ran: ACORN searches under
/// `filtered_acorn`, HNSW ones under `filtered_large_cardinality`, never both.
#[test]
fn acorn_searches_are_counted_separately() {
    let stopped = AtomicBool::new(false);

    let dim = 8;
    let num_vectors: u64 = 2_000;
    // 16 KB over 8 float dimensions: a filter must keep more than 512 points to take the graph.
    let full_scan_threshold = 16;
    let matching_points = 1_000;

    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let int_key = "int";
    let _scope = ambient::test_guard();

    let mut segment = build_simple_segment(dir.path(), dim, Distance::Cosine).unwrap();
    for n in 0..num_vectors {
        let vector = random_vector(&mut rng, dim);
        // The payload is the point's own id, so a range filter keeps a known share of them.
        segment
            .upsert_point(n as SeqNumberType, n.into(), only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(
                n as SeqNumberType,
                n.into(),
                &payload_json! {int_key: n as i64},
            )
            .unwrap();
    }

    let payload_index_ptr = segment.payload_index.clone();
    payload_index_ptr
        .borrow_mut()
        .set_indexed(&JsonPath::new(int_key), PayloadSchemaType::Integer)
        .unwrap();

    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_storage
                .clone(),
            quantized_vectors: segment.vector_data[DEFAULT_VECTOR_NAME]
                .quantized_vectors
                .clone(),
            payload_index: payload_index_ptr.clone(),
            hnsw_config: HnswConfig {
                memory: None,
                m: 8,
                ef_construct: Some(16),
                full_scan_threshold,
                max_indexing_threads: 2,
                on_disk: Some(false),
                payload_m: None,
                inline_storage: None,
                indexing_algorithm: None,
                indexing_effort: None,
            },
        },
        VectorIndexBuildArgs {
            permit: Arc::new(ResourcePermit::dummy(1)),
            old_indices: &[],
            gpu_device: None,
            rng: &mut rng,
            stopped: &stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default(),
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )
    .unwrap();

    let query = random_query(&QueryVariant::Nearest, &mut rng, dim);
    let filter = Filter::new_must(Condition::Field(FieldCondition::new_range(
        JsonPath::new(int_key),
        Range {
            lt: None,
            gt: None,
            gte: Some(OrderedFloat(0.0)),
            lte: Some(OrderedFloat(f64::from(matching_points - 1))),
        },
    )));

    let search = |vectors: &[&QueryVector], acorn: Option<AcornSearchParams>| {
        hnsw_index
            .search(
                vectors,
                Some(&filter),
                3,
                Some(&SearchParams {
                    hnsw_ef: Some(32),
                    acorn,
                    ..Default::default()
                }),
                &Default::default(),
            )
            .unwrap();
        let telemetry = hnsw_index.get_telemetry_data(TelemetryDetail::default());
        (
            telemetry.filtered_large_cardinality.count,
            telemetry.filtered_acorn.count,
        )
    };

    let allow_acorn = Some(AcornSearchParams {
        enable: true,
        max_selectivity: Some(OrderedFloat(1.0)),
    });

    // Half the points match, so the search takes the graph and ACORN is within its threshold.
    let allowed = search(&[&query], allow_acorn);
    assert_eq!(
        allowed,
        (0, 1),
        "an allowed ACORN search counts only as ACORN"
    );

    // Same search, but no selectivity is low enough to let ACORN run.
    let refused = search(
        &[&query],
        Some(AcornSearchParams {
            enable: true,
            max_selectivity: Some(OrderedFloat(0.0)),
        }),
    );
    assert_eq!(
        refused,
        (1, 1),
        "a refused ACORN search counts only as HNSW"
    );

    let without = search(&[&query], None);
    assert_eq!(
        without,
        (2, 1),
        "a search that never asked for ACORN leaves it alone"
    );

    // The HNSW counter counts one search per batch, and so must the ACORN one.
    let batch: Vec<_> = (0..4)
        .map(|_| random_query(&QueryVariant::Nearest, &mut rng, dim))
        .collect();
    let batched = search(&batch.iter().collect::<Vec<_>>(), allow_acorn);
    assert_eq!(
        batched,
        (2, 2),
        "a batch of four vectors is one search, not four"
    );

    // Discover searches the graph twice per query; that is still one search.
    let discover = random_query(&QueryVariant::Discover, &mut rng, dim);
    let discovered = search(&[&discover], allow_acorn);
    assert_eq!(
        discovered,
        (2, 3),
        "discover's two graph passes are one search"
    );
}

/// A graph search with a `has_id` filter checks its ids through the offsets the search's own
/// estimation resolved, instead of resolving them again. It must find the same points as the
/// same ids checked the usual way, which a `has_id` inside a nested filter still is.
#[rstest]
#[case::small_id_set(300)]
#[case::shared_id_set(1_500)]
fn test_hnsw_search_has_id_resolved_once(#[case] id_count: usize) {
    let stopped = AtomicBool::new(false);

    let dim = 8;
    let num_vectors: u64 = 3_000;
    let distance = Distance::Cosine;

    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();

    let _scope = ambient::test_guard();
    let mut segment = build_simple_segment(dir.path(), dim, distance).unwrap();
    for n in 0..num_vectors {
        let vector = random_vector(&mut rng, dim);
        segment
            .upsert_point(n as SeqNumberType, n.into(), only_default_vector(&vector))
            .unwrap();
    }

    let hnsw_config = HnswConfig {
        memory: None,
        m: 8,
        ef_construct: Some(16),
        full_scan_threshold: 1, // KB: every filter below takes the graph
        max_indexing_threads: 1,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_storage
                .clone(),
            quantized_vectors: segment.vector_data[DEFAULT_VECTOR_NAME]
                .quantized_vectors
                .clone(),
            payload_index: segment.payload_index.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit: Arc::new(ResourcePermit::dummy(1)),
            old_indices: &[],
            gpu_device: None,
            rng: &mut rng,
            stopped: &stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default(),
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )
    .unwrap();

    // Some ids are not in the segment, and resolve to nothing.
    let ids: HasIdCondition = (0..id_count)
        .map(|_| rng.random_range(0..num_vectors + 100).into())
        .collect();
    let ids_set: std::collections::HashSet<_> = ids.has_id.iter().copied().collect();
    let direct = Filter::new_must(Condition::HasId(ids.clone()));
    let nested = Filter::new_must(Condition::Filter(Filter::new_must(Condition::HasId(ids))));

    let params = SearchParams {
        hnsw_ef: Some(32),
        ..Default::default()
    };
    let search = |vectors: &[&QueryVector], filter: &Filter| {
        hnsw_index
            .search(
                vectors,
                Some(filter),
                10,
                Some(&params),
                &Default::default(),
            )
            .unwrap()
    };
    for _ in 0..20 {
        let query: QueryVector = random_vector(&mut rng, dim).into();
        let other: QueryVector = random_vector(&mut rng, dim).into();
        // One query vector, and two, which may resolve the whole filter instead
        for vectors in [vec![&query], vec![&query, &other]] {
            let found = search(&vectors, &direct);
            assert_eq!(found, search(&vectors, &nested));
            for point in found.iter().flatten() {
                let external = segment.id_tracker.borrow().external_id(point.idx).unwrap();
                assert!(
                    ids_set.contains(&external),
                    "{external} is not in the filter"
                );
            }
            assert!(found.iter().all(|points| !points.is_empty()));
        }
    }
    assert!(
        hnsw_index
            .get_telemetry_data(TelemetryDetail::default())
            .filtered_large_cardinality
            .count
            > 0
    );
}

/// As [`test_hnsw_search_has_id_resolved_once`], on segments built for search, whose id
/// trackers resolve ids their own ways: compressed in RAM, or read from disk.
#[rstest]
#[case::immutable_tracker(Memory::Pinned, 300)]
#[case::immutable_tracker_shared_ids(Memory::Pinned, 1_500)]
#[case::disk_tracker(Memory::Cached, 300)]
#[case::disk_tracker_shared_ids(Memory::Cached, 1_500)]
fn test_built_segment_search_has_id_resolved_once(
    #[case] id_tracker_memory: Memory,
    #[case] id_count: usize,
) {
    let dim = 8;
    let num_vectors: u64 = 3_000;
    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();

    let _scope = ambient::test_guard();
    let mut plain = build_simple_segment(dir.path(), dim, Distance::Cosine).unwrap();
    for n in 0..num_vectors {
        let vector = random_vector(&mut rng, dim);
        plain
            .upsert_point(n as SeqNumberType, n.into(), only_default_vector(&vector))
            .unwrap();
    }

    let mut config = plain.segment_config.clone();
    config.id_tracker_memory = Some(id_tracker_memory);
    for vector_config in config.vector_data.values_mut() {
        vector_config.index = Indexes::Hnsw(HnswConfig {
            memory: None,
            m: 8,
            ef_construct: Some(16),
            full_scan_threshold: 1, // KB: every filter below takes the graph
            max_indexing_threads: 1,
            on_disk: None,
            payload_m: None,
            inline_storage: None,
            indexing_algorithm: None,
            indexing_effort: None,
        });
    }
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&plain], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(dir.path());

    let ids: HasIdCondition = (0..id_count)
        .map(|_| rng.random_range(0..num_vectors + 100).into())
        .collect();
    let ids_set: std::collections::HashSet<_> = ids.has_id.iter().copied().collect();
    let direct = Filter::new_must(Condition::HasId(ids.clone()));
    let nested = Filter::new_must(Condition::Filter(Filter::new_must(Condition::HasId(ids))));

    let params = SearchParams {
        hnsw_ef: Some(32),
        ..Default::default()
    };
    let query_context = QueryContext::default();
    let search = |vectors: &[&QueryVector], filter: &Filter| {
        segment
            .search_batch(
                DEFAULT_VECTOR_NAME,
                vectors,
                &WithPayload::default(),
                &WithVector::Bool(false),
                Some(filter),
                10,
                Some(&params),
                &query_context.get_segment_query_context(),
            )
            .unwrap()
    };
    for _ in 0..20 {
        let query: QueryVector = random_vector(&mut rng, dim).into();
        let other: QueryVector = random_vector(&mut rng, dim).into();
        for vectors in [vec![&query], vec![&query, &other]] {
            let found = search(&vectors, &direct);
            assert_eq!(found, search(&vectors, &nested));
            for point in found.iter().flatten() {
                assert!(
                    ids_set.contains(&point.id),
                    "{} is not in the filter",
                    point.id
                );
            }
            assert!(found.iter().all(|points| !points.is_empty()));
        }
    }
}
