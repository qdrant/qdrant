// Deprecated storage placement params (`on_disk`) are still handled here for backward compatibility
#![allow(deprecated)]

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use rand::SeedableRng;
use rand::prelude::StdRng;
use rstest::rstest;
use segment::data_types::vectors::{
    DEFAULT_VECTOR_NAME, MultiDenseVectorInternal, QueryVector, only_default_multi_vector,
    only_default_vector,
};
use segment::entry::entry_point::SegmentEntry;
use segment::fixtures::payload_fixtures::random_dense_byte_vector;
use segment::index::VectorIndexRead;
use segment::segment::Segment;
use segment::segment_constructor::build_segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::types::{
    Distance, HnswConfig, HnswGlobalConfig, Indexes, MultiVectorConfig, SegmentConfig,
    VectorDataConfig, VectorStorageDatatype, VectorStorageType,
};
use tempfile::Builder;

/// Fails to compile when a datatype is added, until it is handled here and listed in `#[values]` below.
const _: fn(VectorStorageDatatype) = |datatype| match datatype {
    VectorStorageDatatype::Float32
    | VectorStorageDatatype::Float16
    | VectorStorageDatatype::Uint8
    | VectorStorageDatatype::Turbo1
    | VectorStorageDatatype::Turbo2
    | VectorStorageDatatype::Turbo4
    | VectorStorageDatatype::Turbo8
    | VectorStorageDatatype::Turbo16 => {}
};

/// Every datatype the API accepts must store, build an indexed segment and search, dense and multivector.
#[rstest]
fn test_every_datatype_builds_and_searches(
    #[values(
        VectorStorageDatatype::Float32,
        VectorStorageDatatype::Float16,
        VectorStorageDatatype::Uint8,
        VectorStorageDatatype::Turbo1,
        VectorStorageDatatype::Turbo2,
        VectorStorageDatatype::Turbo4,
        VectorStorageDatatype::Turbo8,
        VectorStorageDatatype::Turbo16
    )]
    datatype: VectorStorageDatatype,
    #[values(false, true)] multi: bool,
) {
    let dim = 8;
    let num_points = 32;
    let top = 5;
    let stopped = AtomicBool::new(false);
    let mut rng = StdRng::seed_from_u64(42);

    let config = |index, storage_type| SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: dim,
                distance: Distance::Cosine,
                storage_type,
                index,
                quantization_config: None,
                multivector_config: multi.then(MultiVectorConfig::default),
                datatype: Some(datatype),
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let hnsw = Indexes::Hnsw(HnswConfig {
        memory: None,
        m: 4,
        ef_construct: Some(8),
        full_scan_threshold: 0,
        max_indexing_threads: 1,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    });

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let (mut appendable, _) = build_segment(
        dir.path(),
        &config(Indexes::Plain {}, VectorStorageType::default()),
        None,
        true,
    )
    .unwrap();
    for n in 0..num_points {
        let vector = random_dense_byte_vector(&mut rng, dim);
        let upserted = if multi {
            let multi_vector = MultiDenseVectorInternal::new(vector, dim);
            appendable.upsert_point(n, n.into(), only_default_multi_vector(&multi_vector))
        } else {
            appendable.upsert_point(n, n.into(), only_default_vector(&vector))
        };
        upserted.unwrap();
    }
    let vector = random_dense_byte_vector(&mut rng, dim);
    let query = if multi {
        QueryVector::from(MultiDenseVectorInternal::new(vector, dim))
    } else {
        QueryVector::from(vector)
    };

    // The optimizer's path: an immutable segment with this datatype's storage and an HNSW index.
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config(hnsw, VectorStorageType::Mmap),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&appendable], &stopped).unwrap();
    let built: Segment = builder.build_for_test(dir.path());

    let result = built.vector_data[DEFAULT_VECTOR_NAME]
        .vector_index
        .borrow()
        .search(&[&query], None, top, None, &Default::default())
        .unwrap();
    assert_eq!(result[0].len(), top);
}
