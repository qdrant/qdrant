//! A sparse vector configured with `datatype: float16` keeps its values as f16
//! through every way a segment opens or rebuilds its storage.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use common::types::DeferredBehavior;
use common::universal_io::{MmapFile, MmapFs};
use sparse::common::sparse_vector::SparseVector;
use tempfile::Builder;

use crate::data_types::named_vectors::NamedVectors;
use crate::data_types::vectors::{QueryVector, VectorInternal};
use crate::entry::entry_point::{ReadSegmentEntry, SegmentEntry as _, StorageSegmentEntry as _};
use crate::index::sparse_index::sparse_index_config::{SparseIndexConfig, SparseIndexType};
use crate::segment::Segment;
use crate::segment::read_only::ReadOnlySegment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::segment_constructor::{build_segment, load_segment};
use crate::types::{
    ExtendedPointId, HnswGlobalConfig, PointIdType, SearchParams, SegmentConfig,
    SparseVectorDataConfig, SparseVectorStorageType, VectorStorageDatatype, WithPayload,
    WithVector,
};
use crate::vector_storage::VectorStorageRead as _;

const SPARSE: &str = "sparse";
const NUM_POINTS: u64 = 20;

fn config(datatype: Option<VectorStorageDatatype>, index_type: SparseIndexType) -> SegmentConfig {
    SegmentConfig {
        vector_data: HashMap::new(),
        sparse_vector_data: HashMap::from([(
            SPARSE.to_owned(),
            SparseVectorDataConfig {
                index: SparseIndexConfig::new(None, index_type, None, None),
                storage_type: SparseVectorStorageType::Mmap,
                modifier: None,
                datatype,
            },
        )]),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    }
}

/// Values that f16 can't represent exactly, so rounding is visible.
fn vector(id: u64) -> SparseVector {
    let base = id as f32;
    SparseVector::new(vec![1, 5, 9], vec![base + 0.1, base + 0.2, base + 0.3]).unwrap()
}

fn rounded_through_f16(vector: &SparseVector) -> SparseVector {
    let values = vector
        .values
        .iter()
        .map(|&v| half::f16::from_f32(v).to_f32())
        .collect();
    SparseVector::new(vector.indices.clone(), values).unwrap()
}

fn assert_float16_points(segment: &impl ReadSegmentEntry) {
    for id in 0..NUM_POINTS {
        assert_eq!(
            segment.vector(SPARSE, PointIdType::from(id)).unwrap(),
            Some(VectorInternal::Sparse(rounded_through_f16(&vector(id)))),
            "point {id}",
        );
    }
}

fn storage_datatype(segment: &Segment) -> VectorStorageDatatype {
    segment.vector_data[SPARSE]
        .vector_storage
        .borrow()
        .datatype()
}

fn retrieve_raw(segment: &Segment, id: u64) -> Vec<u8> {
    let raw = segment
        .retrieve_raw(
            &[PointIdType::from(id)],
            &true.into(),
            &AtomicBool::new(false),
            DeferredBehavior::VisibleOnly,
        )
        .unwrap();
    let record = &raw[&PointIdType::from(id)];
    let vectors = record.vectors.as_ref().unwrap();
    vectors
        .iter()
        .find(|(name, _)| name == SPARSE)
        .map(|(_, bytes)| bytes.clone())
        .unwrap()
}

#[test]
fn float16_sparse_storage_survives_reopen_read_only_and_rebuild() {
    let dir = Builder::new()
        .prefix("sparse_f16_segment")
        .tempdir()
        .unwrap();
    let segment_config = config(
        Some(VectorStorageDatatype::Float16),
        SparseIndexType::MutableRam,
    );
    let (mut segment, _) = build_segment(dir.path(), &segment_config, None, true).unwrap();
    let _scope = ambient::test_guard();

    for id in 0..NUM_POINTS {
        let mut vectors = NamedVectors::default();
        vectors.insert(SPARSE.to_owned(), VectorInternal::Sparse(vector(id)));
        segment.upsert_point(id, id.into(), vectors).unwrap();
    }
    segment.flush(true).unwrap();

    assert_eq!(storage_datatype(&segment), VectorStorageDatatype::Float16);
    assert_float16_points(&segment);

    // Reopened: the segment config, not the default, picks the format
    let segment_path = segment.data_path();
    let uuid = segment.uuid;
    drop(segment);
    let segment = load_segment(&segment_path, uuid, None, &AtomicBool::new(false), false).unwrap();
    assert_eq!(storage_datatype(&segment), VectorStorageDatatype::Float16);
    assert_float16_points(&segment);

    // Read-only open of the same directory
    let read_only = ReadOnlySegment::<MmapFile>::open(&MmapFs, &segment_path, uuid, None, None)
        .expect("read-only open");
    assert_float16_points(&read_only);

    // Optimizer rebuild into an immutable segment keeps float16
    let segments_dir = Builder::new().prefix("sparse_f16_built").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("sparse_f16_temp").tempdir().unwrap();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config(Some(VectorStorageDatatype::Float16), SparseIndexType::Mmap),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder
        .update(&[&segment], &AtomicBool::new(false))
        .unwrap();
    let built = builder.build_for_test(segments_dir.path());
    assert_eq!(storage_datatype(&built), VectorStorageDatatype::Float16);
    assert_float16_points(&built);

    // Raw bytes move between float16 segments unchanged
    let target_dir = Builder::new()
        .prefix("sparse_f16_target")
        .tempdir()
        .unwrap();
    let (mut target, _) = build_segment(target_dir.path(), &segment_config, None, true).unwrap();
    let bytes = retrieve_raw(&built, 3);
    target
        .upsert_point_raw(1, 3.into(), &[(SPARSE.to_owned(), bytes.clone())])
        .unwrap();
    assert_eq!(
        target.vector(SPARSE, 3.into()).unwrap(),
        Some(VectorInternal::Sparse(rounded_through_f16(&vector(3)))),
    );
    assert_eq!(retrieve_raw(&target, 3), bytes);

    // A float32 segment refuses them
    let f32_dir = Builder::new()
        .prefix("sparse_f32_target")
        .tempdir()
        .unwrap();
    let (mut f32_target, _) = build_segment(
        f32_dir.path(),
        &config(None, SparseIndexType::MutableRam),
        None,
        true,
    )
    .unwrap();
    assert!(
        f32_target
            .upsert_point_raw(1, 3.into(), &[(SPARSE.to_owned(), bytes)])
            .is_err()
    );
}

/// Each point's score for a query of ones on all its indices: the sum of the
/// values the float16 storage keeps.
fn assert_scores_use_stored_values(segment: &Segment) {
    let query = QueryVector::Nearest(VectorInternal::Sparse(
        SparseVector::new(vec![1, 5, 9], vec![1.0; 3]).unwrap(),
    ));
    for exact in [false, true] {
        let params = SearchParams {
            exact,
            ..Default::default()
        };
        let results = segment
            .search(
                SPARSE,
                &query,
                &WithPayload::default(),
                &WithVector::Bool(false),
                None,
                NUM_POINTS as usize,
                Some(&params),
            )
            .unwrap();
        assert_eq!(results.len(), NUM_POINTS as usize);
        for point in results {
            let ExtendedPointId::NumId(id) = point.id else {
                panic!("unexpected id {:?}", point.id);
            };
            let expected: f32 = rounded_through_f16(&vector(id)).values.iter().sum();
            assert!(
                (point.score - expected).abs() <= 1e-6 * expected.max(1.0),
                "exact={exact} point {id}: score {} != {expected}",
                point.score,
            );
        }
    }
}

/// The appendable index is fed the vectors being upserted, while a reopened
/// segment rebuilds it from storage. Both must score with the rounded values.
#[test]
fn float16_index_scores_match_stored_values() {
    let dir = Builder::new()
        .prefix("sparse_f16_scores")
        .tempdir()
        .unwrap();
    let segment_config = config(
        Some(VectorStorageDatatype::Float16),
        SparseIndexType::MutableRam,
    );
    let (mut segment, _) = build_segment(dir.path(), &segment_config, None, true).unwrap();
    let _scope = ambient::test_guard();

    for id in 0..NUM_POINTS {
        let mut vectors = NamedVectors::default();
        vectors.insert(SPARSE.to_owned(), VectorInternal::Sparse(vector(id)));
        segment.upsert_point(id, id.into(), vectors).unwrap();
    }
    // Overwrite one point, so the index replaces a vector it already holds
    let mut vectors = NamedVectors::default();
    vectors.insert(SPARSE.to_owned(), VectorInternal::Sparse(vector(7)));
    segment.upsert_point(NUM_POINTS, 7.into(), vectors).unwrap();
    segment.flush(true).unwrap();
    assert_scores_use_stored_values(&segment);

    let segment_path = segment.data_path();
    let uuid = segment.uuid;
    drop(segment);
    let segment = load_segment(&segment_path, uuid, None, &AtomicBool::new(false), false).unwrap();
    assert_scores_use_stored_values(&segment);
}

#[test]
fn unsupported_sparse_storage_datatype_is_rejected() {
    let dir = Builder::new()
        .prefix("sparse_u8_segment")
        .tempdir()
        .unwrap();
    let result = build_segment(
        dir.path(),
        &config(
            Some(VectorStorageDatatype::Uint8),
            SparseIndexType::MutableRam,
        ),
        None,
        true,
    );
    assert!(result.is_err());
}

/// Configs written before the field existed read as float32, and float32
/// configs are written without it, so older versions can still read them.
#[test]
fn sparse_datatype_config_is_backward_compatible() {
    let old =
        r#"{"index":{"full_scan_threshold":null,"index_type":"MutableRam"},"storage_type":"mmap"}"#;
    let config: SparseVectorDataConfig = serde_json::from_str(old).unwrap();
    assert_eq!(config.datatype, None);
    assert_eq!(
        config.storage_datatype().unwrap(),
        crate::vector_storage::sparse::SparseStorageDatatype::Float32,
    );
    assert!(
        !serde_json::to_string(&config)
            .unwrap()
            .contains("datatype\":\"float")
    );

    let float16 = SparseVectorDataConfig {
        datatype: Some(VectorStorageDatatype::Float16),
        ..config
    };
    let json = serde_json::to_string(&float16).unwrap();
    assert_eq!(
        serde_json::from_str::<SparseVectorDataConfig>(&json).unwrap(),
        float16
    );
}

/// Raw bytes only move between segments of the same storage datatype.
#[test]
fn sparse_storage_datatype_affects_compatibility() {
    let sparse =
        |datatype| config(datatype, SparseIndexType::MutableRam).sparse_vector_data[SPARSE];
    let float16 = sparse(Some(VectorStorageDatatype::Float16));

    assert!(
        sparse(None)
            .check_compatible(&sparse(Some(VectorStorageDatatype::Float32)))
            .is_ok()
    );
    assert!(float16.check_compatible(&float16).is_ok());
    assert!(float16.check_compatible(&sparse(None)).is_err());
    assert!(sparse(None).check_compatible(&float16).is_err());
}
