use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use tempfile::Builder;

use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::vectors::DEFAULT_VECTOR_NAME;
use crate::entry::entry_point::{SegmentEntry, StorageSegmentEntry as _};
use crate::fixtures::index_fixtures::random_vector;
use crate::fixtures::payload_fixtures::generate_diverse_payload;
use crate::json_path::JsonPath;
use crate::segment::Segment;
use crate::segment_constructor::build_segment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    Distance, HnswGlobalConfig, Indexes, PayloadFieldSchema, PayloadSchemaParams, PointIdType,
    SegmentConfig, VectorDataConfig, VectorStorageType,
};

pub fn random_segment(path: &Path, num_points: usize) -> Segment {
    let dim = 4;
    let distance = Distance::Dot;

    let mut rnd_gen = rand::rng();

    let mut segment = build_simple_segment(path, dim, distance).unwrap();

    let _scope = ambient::test_guard();

    for point_id in 0..num_points {
        let vector = random_vector(&mut rnd_gen, dim);
        let payload = generate_diverse_payload(&mut rnd_gen);

        segment
            .upsert_point(
                100,
                (point_id as u64).into(),
                NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vector.as_slice().into()),
            )
            .unwrap();
        segment
            .set_payload(100, (point_id as u64).into(), &payload, &None)
            .unwrap();
    }

    segment
}

/// Immutable segment of `points`, each an id, a vector of `dim` elements and a payload.
/// Temporary files go to `segments_path`: the build ends with a rename.
pub fn build_immutable_segment<'a>(
    segments_path: &Path,
    index: Indexes,
    dim: usize,
    distance: Distance,
    points: impl IntoIterator<Item = (PointIdType, &'a [f32], serde_json::Value)>,
    schemas: impl IntoIterator<Item = (&'static str, PayloadSchemaParams)>,
) -> Segment {
    let segment_config = |storage_type, index| SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: dim,
                distance,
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

    let source_dir = Builder::new()
        .prefix("source")
        .tempdir_in(segments_path)
        .unwrap();
    let (mut source, _) = build_segment(
        source_dir.path(),
        &segment_config(VectorStorageType::default(), Indexes::Plain {}),
        None,
        true,
    )
    .unwrap();
    for (i, (point_id, vector, payload)) in points.into_iter().enumerate() {
        let op_num = i as u64 + 1;
        let vectors = NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vector.into());
        source.upsert_point(op_num, point_id, vectors).unwrap();
        let payload = serde_json::from_value(payload).unwrap();
        source.set_full_payload(op_num, point_id, &payload).unwrap();
    }

    let temp_dir = Builder::new()
        .prefix("builder")
        .tempdir_in(segments_path)
        .unwrap();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &segment_config(VectorStorageType::Mmap, index),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    for (field, params) in schemas {
        builder.add_indexed_field(
            JsonPath::new(field),
            PayloadFieldSchema::FieldParams(params),
        );
    }
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(segments_path);
    segment.flush(true).unwrap();
    segment
}
