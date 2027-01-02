#![allow(deprecated)]

use std::collections::HashSet;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::PointOffsetType;
use rand::SeedableRng;
use rand::rngs::StdRng;
use tempfile::Builder;

use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use crate::entry::entry_point::{NonAppendableSegmentEntry, SegmentEntry};
use crate::fixtures::index_fixtures::random_vector;
use crate::index::VectorIndexRead;
use crate::index::hnsw_index::get_num_indexing_threads;
use crate::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs};
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{Distance, HnswConfig, HnswGlobalConfig, SearchParams, SeqNumberType};

#[test]
fn test_heavily_deleted_hnsw_missing_point_exact_vs_hnsw() {
    let stopped = AtomicBool::new(false);
    let dim = 8;
    let m = 8;
    let num_vectors: u64 = 200;
    let ef_construct = 64;
    let distance = Distance::Euclid;

    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();

    let _scope = ambient::test_guard();

    let mut segment = build_simple_segment(dir.path(), dim, distance).unwrap();
    let mut target_vec = Vec::new();
    for n in 0..num_vectors {
        let idx = n.into();
        let vector = random_vector(&mut rng, dim);
        if n == num_vectors - 1 {
            target_vec = vector.clone();
        }
        segment
            .upsert_point(n as SeqNumberType, idx, only_default_vector(&vector))
            .unwrap();
    }

    let hnsw_config = HnswConfig {
        memory: None,
        m,
        ef_construct: Some(ef_construct),
        full_scan_threshold: 0, // force HNSW even when few points remain
        max_indexing_threads: 1,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    let permit_cpu_count = get_num_indexing_threads(hnsw_config.max_indexing_threads);
    let mut permit = ResourcePermit::dummy(permit_cpu_count as u32);

    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_storage
                .clone(),
            quantized_vectors: Default::default(),
            payload_index: segment.payload_index.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit: &mut permit,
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

    // Collect entry points + neighbors of target point, then delete everything except target_id
    let target_offset = (num_vectors - 1) as PointOffsetType;
    let entry_points = &hnsw_index.graph().entry_points;
    let mut to_keep = HashSet::new();
    to_keep.insert(target_offset);
    // Keep one non-entry point so available_vector_count >= 2, while deleting all entry points
    for candidate in 0..target_offset {
        let is_ep = entry_points
            .main_points()
            .iter()
            .chain(entry_points.extra_points().iter())
            .any(|ep| ep.point_id == candidate);
        if !is_ep {
            to_keep.insert(candidate);
            if to_keep.len() >= 5 {
                break;
            }
        }
    }

    for n in 0..num_vectors {
        if !to_keep.contains(&(n as PointOffsetType)) {
            segment.delete_point(num_vectors + n, n.into()).unwrap();
        }
    }

    let query: QueryVector = target_vec.into();
    let ctx = VectorQueryContext::default();

    let exact_res = hnsw_index
        .search(
            &[&query],
            None,
            10,
            Some(&SearchParams {
                exact: true,
                ..Default::default()
            }),
            &ctx,
        )
        .unwrap();

    let hnsw_res = hnsw_index
        .search(
            &[&query],
            None,
            10,
            Some(&SearchParams {
                exact: false,
                hnsw_ef: Some(4096),
                ..Default::default()
            }),
            &ctx,
        )
        .unwrap();

    eprintln!(
        "exact_res len={}, ids={:?}",
        exact_res[0].len(),
        exact_res[0]
    );
    eprintln!("hnsw_res  len={}, ids={:?}", hnsw_res[0].len(), hnsw_res[0]);

    assert!(
        exact_res[0].iter().any(|p| p.idx == target_offset),
        "exact search must find target"
    );
    assert!(
        hnsw_res[0].iter().any(|p| p.idx == target_offset),
        "HNSW search missed target while exact search found it!"
    );
}

#[test]
fn test_heavily_deleted_hnsw_on_disk_quantized_exact_vs_hnsw() {
    use common::budget::ResourcePermit;
    use std::sync::Arc;

    use crate::types::{
        QuantizationConfig, QuantizationSearchParams, ScalarQuantization,
        ScalarQuantizationConfig, ScalarType,
    };
    use crate::vector_storage::quantized::quantized_vectors::{
        QuantizedVectors, QuantizedVectorsStorageType,
    };

    let stopped = AtomicBool::new(false);
    let dim = 16;
    let num_vectors: u64 = 150;
    let mut rng = StdRng::seed_from_u64(123);

    let dir = Builder::new().prefix("segment_q_dir").tempdir().unwrap();
    let hnsw_dir = Builder::new().prefix("hnsw_q_dir").tempdir().unwrap();
    let quant_dir = Builder::new().prefix("quant_q_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut segment = build_simple_segment(dir.path(), dim, Distance::Cosine).unwrap();
    let mut vectors = Vec::with_capacity(num_vectors as usize);
    for n in 0..num_vectors {
        let idx = n.into();
        let vector = random_vector(&mut rng, dim);
        vectors.push(vector.clone());
        segment
            .upsert_point(n as SeqNumberType, idx, only_default_vector(&vector))
            .unwrap();
    }

    let quant_config = QuantizationConfig::Scalar(ScalarQuantization {
        scalar: ScalarQuantizationConfig {
            memory: None,
            r#type: ScalarType::Int8,
            quantile: Some(0.99),
            always_ram: Some(false),
        },
    });
    let vector_storage = segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_storage
        .clone();
    let quantized = QuantizedVectors::create(
        &vector_storage.borrow(),
        &quant_config,
        QuantizedVectorsStorageType::Immutable,
        quant_dir.path(),
        1,
        &stopped,
    )
    .unwrap();

    let hnsw_config = HnswConfig {
        memory: None,
        m: 8,
        ef_construct: Some(64),
        full_scan_threshold: 0,
        max_indexing_threads: 1,
        on_disk: Some(true),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    let mut permit = ResourcePermit::dummy(1);
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage,
            quantized_vectors: Arc::new(atomic_refcell::AtomicRefCell::new(Some(quantized))),
            payload_index: segment.payload_index.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit: &mut permit,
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

    let entry_points = &hnsw_index.graph().entry_points;
    let is_ep = |offset: PointOffsetType| {
        entry_points
            .main_points()
            .iter()
            .chain(entry_points.extra_points().iter())
            .any(|ep| ep.point_id == offset)
    };
    let probe_offset = (0..num_vectors as PointOffsetType)
        .rev()
        .find(|&id| !is_ep(id))
        .unwrap();

    // Delete all points except probe_offset (removing every entry point)
    for n in 0..num_vectors {
        if n as PointOffsetType != probe_offset {
            segment.delete_point(num_vectors + n, n.into()).unwrap();
        }
    }

    let query: QueryVector = vectors[probe_offset as usize].clone().into();
    let ctx = VectorQueryContext::default();

    for ignore_quant in [false, true] {
        let res = hnsw_index
            .search(
                &[&query],
                None,
                10,
                Some(&SearchParams {
                    exact: false,
                    hnsw_ef: Some(4096),
                    quantization: Some(QuantizationSearchParams {
                        ignore: ignore_quant,
                        rescore: Some(true),
                        oversampling: Some(2.0),
                    }),
                    ..Default::default()
                }),
                &ctx,
            )
            .unwrap();
        assert!(
            res[0].iter().any(|p| p.idx == probe_offset),
            "HNSW search (ignore_quant={ignore_quant}) missed live point {probe_offset}"
        );
    }
}
