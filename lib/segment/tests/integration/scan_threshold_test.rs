//! A filtered search scores all matches instead of searching the graph where that is cheaper, also
//! above `full_scan_threshold`.

// `on_disk` and `always_ram` are still handled along with the `memory` parameter
#![allow(deprecated)]

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::{DetailsLevel, TelemetryDetail};
use ordered_float::OrderedFloat;
use rand::SeedableRng;
use rand::prelude::StdRng;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use segment::entry::entry_point::SegmentEntry;
use segment::fixtures::payload_fixtures::random_vector;
use segment::fixtures::query_fixtures::{QueryVariant, random_query};
use segment::index::query_optimization::filter_checks::FilterChecks;
use segment::index::{PayloadIndex, PayloadIndexRead, VectorIndexRead};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::{build_segment, load_segment};
use segment::types::{
    AcornSearchParams, Condition, Distance, FieldCondition, Filter, HnswConfig, HnswGlobalConfig,
    Indexes, MultiVectorConfig, PayloadSchemaType, QuantizationConfig, QuantizationSearchParams,
    Range, ScalarQuantization, ScalarQuantizationConfig, ScalarType, SearchParams, SegmentConfig,
    SeqNumberType, VectorDataConfig, VectorStorageType,
};
use tempfile::{Builder, TempDir};
use uuid::Uuid;

const DIM: usize = 8;
const NUM_POINTS: u64 = 20_000;
/// 16 KB of 8-dim f32 vectors
const FULL_SCAN_THRESHOLD: usize = 512;
const KEY: &str = "int";

/// Segments with the same points, one per vector storage config. With `multivector_config`, each
/// vector is the only one of its multivector.
fn build_segments<const N: usize>(
    multivector_config: Option<MultiVectorConfig>,
    configs: [(VectorStorageType, Option<QuantizationConfig>); N],
) -> (TempDir, [Segment; N]) {
    let stopped = AtomicBool::new(false);
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("scan_threshold").tempdir().unwrap();
    let source_dir = dir.path().join("source");
    let temp_dir = dir.path().join("temp");
    fs_err::create_dir_all(&source_dir).unwrap();
    fs_err::create_dir_all(&temp_dir).unwrap();

    let source_config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Cosine,
                storage_type: VectorStorageType::default(),
                index: Indexes::Plain {},
                quantization_config: None,
                multivector_config,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let mut source = build_segment(&source_dir, &source_config, None, true)
        .unwrap()
        .0;
    for n in 0..NUM_POINTS {
        let vector = random_vector(&mut rng, DIM);
        let op_num = n as SeqNumberType;
        source
            .upsert_point(op_num, n.into(), only_default_vector(&vector))
            .unwrap();
        source
            .set_full_payload(op_num, n.into(), &payload_json! {KEY: n as i64})
            .unwrap();
    }
    source
        .payload_index
        .borrow_mut()
        .set_indexed(&JsonPath::new(KEY), PayloadSchemaType::Integer)
        .unwrap();

    let segments = configs.map(|(storage_type, quantization_config)| {
        let config = SegmentConfig {
            vector_data: HashMap::from([(
                DEFAULT_VECTOR_NAME.to_owned(),
                VectorDataConfig {
                    size: DIM,
                    distance: Distance::Cosine,
                    storage_type,
                    index: Indexes::Hnsw(HnswConfig {
                        memory: None,
                        m: 4,
                        ef_construct: Some(16),
                        full_scan_threshold: 16,
                        max_indexing_threads: 4,
                        on_disk: Some(false),
                        payload_m: None,
                        inline_storage: None,
                        indexing_algorithm: None,
                        indexing_effort: None,
                    }),
                    quantization_config,
                    multivector_config,
                    datatype: None,
                },
            )]),
            sparse_vector_data: Default::default(),
            payload_storage_type: Default::default(),
            id_tracker_memory: None,
        };
        let segment_dir = dir.path().join(Uuid::new_v4().to_string());
        fs_err::create_dir_all(&segment_dir).unwrap();
        let mut builder = SegmentBuilder::new(
            &temp_dir,
            &config,
            &HnswGlobalConfig::default(),
            FeatureFlags::default(),
        )
        .unwrap();
        builder.update(&[&source], &stopped).unwrap();
        builder
            .build(
                &segment_dir,
                Uuid::new_v4(),
                None,
                true,
                ResourcePermit::dummy(4),
                &stopped,
                &mut rng,
                ProgressTracker::new_for_test(),
            )
            .unwrap();
        let path = fs_err::read_dir(&segment_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        load_segment(&path, Uuid::new_v4(), None, &stopped, false).unwrap()
    });
    (dir, segments)
}

fn first_points(matches: usize) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_range(
        JsonPath::new(KEY),
        Range::from_bounds_float(0.0..=(matches - 1) as f64),
    )))
}

fn params(ef: usize) -> SearchParams {
    SearchParams {
        hnsw_ef: Some(ef),
        ..Default::default()
    }
}

/// Whether the search scores all matches. Checks that `filter_checks` tells the same.
fn is_scan(segment: &Segment, query: &QueryVector, matches: usize, params: &SearchParams) -> bool {
    let index = segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_index
        .borrow();
    let counts = || {
        let telemetry = index.get_telemetry_data(TelemetryDetail::default());
        (
            telemetry.filtered_small_cardinality.count,
            telemetry.filtered_large_cardinality.count + telemetry.filtered_acorn.count,
        )
    };

    let filter = first_points(matches);
    let (scans, graph_searches) = counts();
    let result = index
        .search(
            &[query],
            Some(&filter),
            10,
            Some(params),
            &Default::default(),
        )
        .unwrap();
    assert_eq!(result[0].len(), 10);
    let scan = match counts() {
        (s, g) if (s, g) == (scans + 1, graph_searches) => true,
        (s, g) if (s, g) == (scans, graph_searches + 1) => false,
        counts => panic!(
            "one search, but {counts:?} after {:?}",
            (scans, graph_searches)
        ),
    };

    let cardinality = segment
        .payload_index
        .borrow()
        .with_view(|view| view.estimate_cardinality(&filter))
        .unwrap();
    let checks = index
        .filter_checks(std::slice::from_ref(query), &cardinality, 10, Some(params))
        .unwrap();
    match checks {
        FilterChecks::Full => assert!(scan, "{checks:?}"),
        FilterChecks::Lazy { .. } => assert!(!scan, "{checks:?}"),
    }
    scan
}

/// Number of scans, HNSW and ACORN searches the cost model estimated.
fn estimated_searches(segment: &Segment) -> [usize; 3] {
    let telemetry = segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_index
        .borrow()
        .get_telemetry_data(TelemetryDetail::new(DetailsLevel::Level4, false))
        .scan_estimates;
    [telemetry.scan, telemetry.hnsw, telemetry.acorn].map(|cost| {
        assert_eq!(cost.count > 0, cost.estimated_micros > 0, "{cost:?}");
        assert_eq!(cost.count > 0, cost.actual_micros > 0, "{cost:?}");
        cost.count
    })
}

#[test]
fn scan_where_cheaper_than_graph_search() {
    let _scope = ambient::test_guard();
    let sq8 = |always_ram| {
        Some(QuantizationConfig::Scalar(ScalarQuantization {
            scalar: ScalarQuantizationConfig {
                r#type: ScalarType::Int8,
                quantile: None,
                always_ram: Some(always_ram),
                memory: None,
            },
        }))
    };
    let (_dir, [original, cold, quantized, cold_quantized]) = build_segments(
        None,
        [
            (VectorStorageType::InRamMmap, None),
            (VectorStorageType::Mmap, None),
            (VectorStorageType::Mmap, sq8(true)),
            (VectorStorageType::Mmap, sq8(false)),
        ],
    );
    let (_multi_dir, [multi]) = build_segments(
        Some(MultiVectorConfig::default()),
        [(VectorStorageType::InRamChunkedMmap, None)],
    );

    let mut rng = StdRng::seed_from_u64(7);
    let nearest = QueryVector::from(random_vector(&mut rng, DIM));
    let discover = random_query(&QueryVariant::Discover, &mut rng, |rng| {
        random_vector(rng, DIM).into()
    });
    let few = 3_000;
    assert!(few > FULL_SCAN_THRESHOLD);

    // Original vectors: only a large `ef` makes the graph search expensive enough
    assert!(!is_scan(&original, &nearest, few, &params(64)));
    assert!(is_scan(&original, &nearest, few, &params(512)));
    // Nearly every point matches
    let most = NUM_POINTS as usize - 100;
    assert!(!is_scan(&original, &nearest, most, &params(256)));

    // ACORN: at any `ef`
    let acorn = SearchParams {
        acorn: Some(AcornSearchParams {
            enable: true,
            max_selectivity: Some(OrderedFloat(1.0)),
        }),
        ..params(64)
    };
    assert!(is_scan(&original, &nearest, few, &acorn));

    // Quantized vectors: from a smaller `ef`, unless the search ignores them
    assert!(!is_scan(&quantized, &nearest, few, &params(16)));
    assert!(is_scan(&quantized, &nearest, few, &params(160)));
    let ignore_quantization = SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: true,
            rescore: None,
            oversampling: None,
        }),
        ..params(160)
    };
    assert!(!is_scan(&quantized, &nearest, few, &ignore_quantization));

    // A scan reads more vectors, which it must not do from the disk. Only the vectors it scores
    // matter: the original ones of `quantized` are on disk.
    assert!(!is_scan(&cold, &nearest, few, &params(512)));
    assert!(!is_scan(&cold, &nearest, few, &acorn));
    assert!(!is_scan(&cold_quantized, &nearest, few, &params(512)));

    // Searches that compute several distances per point aren't covered by the model
    assert!(!is_scan(&original, &discover, few, &params(512)));
    assert!(!is_scan(&multi, &nearest, few, &params(512)));

    // Too few points to search the graph for, in any case
    let below = FULL_SCAN_THRESHOLD / 4;
    for segment in [&original, &quantized, &cold, &cold_quantized] {
        assert!(is_scan(segment, &nearest, below, &params(16)));
        assert!(is_scan(segment, &discover, below, &params(16)));
    }

    // Only the searches the model estimated are in its telemetry
    assert_eq!(estimated_searches(&original), [2, 1, 0]);
    assert_eq!(estimated_searches(&quantized), [1, 1, 0]);
    for segment in [&cold, &cold_quantized, &multi] {
        assert_eq!(estimated_searches(segment), [0, 0, 0]);
    }
}
