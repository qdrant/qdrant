#![allow(deprecated)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::TelemetryDetail;
use rand::SeedableRng;
use rand::prelude::StdRng;
use rstest::rstest;
use segment::data_types::index::{KeywordIndexParams, KeywordIndexType};
use segment::data_types::vectors::{
    DEFAULT_VECTOR_NAME, QueryVector, only_default_multi_vector, only_default_vector,
};
use segment::entry::entry_point::{NonAppendableSegmentEntry, SegmentEntry};
use segment::fixtures::payload_fixtures::{random_multi_vector, random_vector};
use segment::fixtures::query_fixtures::{QueryVariant, random_multi_vec_query};
use segment::index::VectorIndexRead;
use segment::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::segment_constructor::{VectorIndexBuildArgs, build_segment};
use segment::types::{
    AcornSearchParams, BinaryQuantizationConfig, Condition, Distance, FieldCondition, Filter,
    HnswConfig, HnswGlobalConfig, Indexes, Match, MultiVectorConfig, PayloadFieldSchema,
    PayloadSchemaParams, SearchParams, SegmentConfig, SeqNumberType, VectorDataConfig,
    VectorStorageType,
};
use segment::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use tempfile::Builder;

/// `production`: multivector on disk with binary quantization and an on-disk graph, as in the reported setup.
#[rstest]
#[case::graph(false, false)]
#[case::acorn(true, false)]
#[case::graph_production(false, true)]
fn test_tenant_graph_with_second_condition(#[case] acorn: bool, #[case] production: bool) {
    let stopped = AtomicBool::new(false);
    let dim = 8;
    // The production shape builds slower; 1,000 points still give 20 rare ones.
    let num_vectors = if production { 1_000 } else { 4_000 };
    let rare_every = 50;
    let top = 10;
    let attempts = 20;

    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let quantized_dir = Builder::new().prefix("quantized_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut segment = if production {
        let config = SegmentConfig {
            vector_data: HashMap::from([(
                DEFAULT_VECTOR_NAME.to_owned(),
                VectorDataConfig {
                    size: dim,
                    distance: Distance::Cosine,
                    storage_type: VectorStorageType::ChunkedMmap,
                    index: Indexes::Plain {},
                    quantization_config: None,
                    multivector_config: Some(MultiVectorConfig::default()),
                    datatype: None,
                },
            )]),
            sparse_vector_data: Default::default(),
            payload_storage_type: Default::default(),
            id_tracker_memory: None,
        };
        build_segment(dir.path(), &config, None, true).unwrap().0
    } else {
        build_simple_segment(dir.path(), dim, Distance::Cosine).unwrap()
    };
    for n in 0..num_vectors {
        let product = if n % rare_every == 1 {
            "rare"
        } else {
            "common"
        };
        let vectors = if production {
            let multi = random_multi_vector(&mut rng, dim, 2);
            segment.upsert_point(n, n.into(), only_default_multi_vector(&multi))
        } else {
            let vector = random_vector(&mut rng, dim);
            segment.upsert_point(n, n.into(), only_default_vector(&vector))
        };
        vectors.unwrap();
        let payload = payload_json! {"tenant": "A", "product": product};
        segment.set_full_payload(n, n.into(), &payload).unwrap();
    }
    for (seq, field, is_tenant) in [
        (num_vectors, "tenant", true),
        (num_vectors + 1, "product", false),
    ] {
        let schema =
            PayloadFieldSchema::FieldParams(PayloadSchemaParams::Keyword(KeywordIndexParams {
                r#type: KeywordIndexType::Keyword,
                is_tenant: Some(is_tenant),
                on_disk: None,
                memory: None,
                enable_hnsw: Some(is_tenant),
                prefix: None,
                nested: None,
            }));
        segment
            .create_field_index(seq as SeqNumberType, &JsonPath::new(field), Some(&schema))
            .unwrap();
    }

    if production {
        let bq: segment::types::QuantizationConfig = BinaryQuantizationConfig {
            always_ram: None,
            memory: None,
            encoding: None,
            query_encoding: None,
        }
        .into();
        let vector_data = segment.vector_data.get_mut(DEFAULT_VECTOR_NAME).unwrap();
        let quantized = QuantizedVectors::create(
            &vector_data.vector_storage.borrow(),
            &bq,
            QuantizedVectorsStorageType::Immutable,
            quantized_dir.path(),
            1,
            &stopped,
        )
        .unwrap();
        vector_data.quantized_vectors = Arc::new(AtomicRefCell::new(Some(quantized)));
    }

    let vector_data = &segment.vector_data[DEFAULT_VECTOR_NAME];
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: vector_data.vector_storage.clone(),
            quantized_vectors: vector_data.quantized_vectors.clone(),
            payload_index: segment.payload_index.clone(),
            hnsw_config: HnswConfig {
                memory: None,
                m: 0,
                ef_construct: Some(32),
                full_scan_threshold: 0,
                max_indexing_threads: 1,
                on_disk: Some(production),
                payload_m: Some(8),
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

    let filter = Filter {
        must: Some(
            [("tenant", "A"), ("product", "rare")]
                .map(|(key, value)| {
                    Condition::Field(FieldCondition::new_match(
                        JsonPath::new(key),
                        Match::from(value.to_string()),
                    ))
                })
                .to_vec(),
        ),
        ..Default::default()
    };
    let params = SearchParams {
        hnsw_ef: Some(64),
        acorn: Some(AcornSearchParams {
            enable: acorn,
            max_selectivity: None,
        }),
        ..Default::default()
    };
    for _ in 0..attempts {
        let query = if production {
            random_multi_vec_query(&QueryVariant::Nearest, &mut rng, dim, 2)
        } else {
            QueryVector::from(random_vector(&mut rng, dim))
        };
        let result = hnsw_index
            .search(
                &[&query],
                Some(&filter),
                top,
                Some(&params),
                &Default::default(),
            )
            .unwrap();
        assert_eq!(result[0].len(), top);
    }

    let telemetry = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    let routes = (
        telemetry.filtered_large_cardinality.count,
        telemetry.filtered_acorn.count,
    );
    let expected = if acorn { (0, attempts) } else { (attempts, 0) };
    assert_eq!(routes, expected);
}
