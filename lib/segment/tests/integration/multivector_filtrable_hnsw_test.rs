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
use common::types::TelemetryDetail;
use ordered_float::OrderedFloat;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use rstest::rstest;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_multi_vector};
use segment::entry::entry_point::SegmentEntry;
use segment::fixtures::payload_fixtures::{random_int_payload, random_multi_vector};
use segment::fixtures::query_fixtures::{QueryVariant, random_multi_vec_query};
use segment::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs};
use segment::index::{PayloadIndex, VectorIndexRead};
use segment::segment_constructor::build_segment;
use segment::types::{
    Condition, Distance, FieldCondition, Filter, HnswConfig, Indexes, MultiVectorConfig,
    PayloadSchemaType, Range, SearchParams, SegmentConfig, SeqNumberType, VectorDataConfig,
    VectorStorageType,
};
use segment::vector_storage::VectorStorageRead;
use tempfile::Builder;

/// Check all cases with single vector per multi and several vectors per multi. Query variants
/// with the same vectors per point share one index and the same queries.
#[rstest]
// `test_attr(ignore = ...)` (not just `ignore = ...`) is required for rstest
// to forward the attribute to each generated per-case test function. See
// `byte_storage_quantization_test.rs` for another use of this pattern.
#[cfg_attr(
    target_os = "windows",
    test_attr(ignore = "slow on Windows, not OS-specific")
)]
// Variants as (name, variant, ef, max failures out of 100)
#[case::eq(1, vec![
    ("nearest", QueryVariant::Nearest, 32, 5),
    ("discover", QueryVariant::Discover, 128, 5),
    ("recobestscore", QueryVariant::RecoBestScore, 64, 10),
    ("recosumscores", QueryVariant::RecoSumScores, 64, 5),
])]
#[case::multi_3(3, vec![
    ("nearest", QueryVariant::Nearest, 64, 20),
    ("discover", QueryVariant::Discover, 128, 20),
])]
#[case::multi_2(2, vec![
    ("recobestscore", QueryVariant::RecoBestScore, 64, 10),
    ("recosumscores", QueryVariant::RecoSumScores, 64, 20),
])]
fn test_multi_filterable_hnsw(
    #[case] max_num_vector_per_points: usize,
    #[case] variants: Vec<(&str, QueryVariant, usize, usize)>,
) {
    use segment::json_path::JsonPath;
    use segment::payload_json;
    use segment::segment_constructor::VectorIndexBuildArgs;
    use segment::types::HnswGlobalConfig;

    let stopped = AtomicBool::new(false);

    let vector_dim = 8;
    let m = 8;
    let num_points: u64 = 2_000;
    let ef_construct = 16;
    let distance = Distance::Cosine;
    let full_scan_threshold = 8; // KB
    let num_payload_values = 2;

    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();

    let config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: vector_dim,
                distance,
                storage_type: VectorStorageType::default(),
                index: Indexes::Plain {}, // uses plain index for comparison
                quantization_config: None,
                multivector_config: Some(MultiVectorConfig::default()), // uses multivec config
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };

    let int_key = "int";

    let _scope = ambient::test_guard();

    let (mut segment, _) = build_segment(dir.path(), &config, None, true).unwrap();
    for n in 0..num_points {
        let idx = n.into();
        // Random number of vectors per multivec point
        let num_vector_for_point = rng.random_range(1..=max_num_vector_per_points);
        let multi_vec = random_multi_vector(&mut rng, vector_dim, num_vector_for_point);

        let int_payload = random_int_payload(&mut rng, num_payload_values..=num_payload_values);
        let payload = payload_json! {int_key: int_payload};

        let named_vectors = only_default_multi_vector(&multi_vec);
        segment
            .upsert_point(n as SeqNumberType, idx, named_vectors)
            .unwrap();
        segment
            .set_full_payload(n as SeqNumberType, idx, &payload)
            .unwrap();
    }
    assert_eq!(
        segment.vector_data[DEFAULT_VECTOR_NAME]
            .vector_storage
            .borrow()
            .total_vector_count(),
        num_points as usize
    );

    let payload_index_ptr = segment.payload_index.clone();
    payload_index_ptr
        .borrow_mut()
        .set_indexed(&JsonPath::new(int_key), PayloadSchemaType::Integer)
        .unwrap();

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
        build_datatype: None,
    };

    let permit_cpu_count = 1; // single-threaded for deterministic build
    let permit = Arc::new(ResourcePermit::dummy(permit_cpu_count as u32));

    let vector_storage = &segment.vector_data[DEFAULT_VECTOR_NAME].vector_storage;
    let quantized_vectors = &segment.vector_data[DEFAULT_VECTOR_NAME].quantized_vectors;
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: vector_storage.clone(),
            quantized_vectors: quantized_vectors.clone(),
            payload_index: payload_index_ptr,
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
        for i in 0..attempts {
            // Random number of vectors per multivec query
            let num_vector_for_query = rng.random_range(1..=max_num_vector_per_points);
            let query =
                random_multi_vec_query(&query_variant, &mut rng, vector_dim, num_vector_for_query);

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

            // segment uses a plain index by configuration
            let plain_result = segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_index
                .borrow()
                .search(&[&query], filter_query, top, None, &Default::default())
                .unwrap();

            if plain_result == index_result {
                hits += 1;
            } else {
                eprintln!("{name}: attempt {i}/{attempts}");
                eprintln!("Different results for query {query:?}");
                eprintln!("plain_result = {plain_result:#?}");
                eprintln!("index_result = {index_result:#?}");
            }
        }
        eprintln!("{name}: hits = {hits} out of {attempts}");
        assert!(
            attempts - hits <= max_failures,
            "{name}: hits {hits}/{attempts} (expected less than {max_failures} failures)"
        ); // Not more than X% failures
    }
}
