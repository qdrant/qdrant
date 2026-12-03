// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::{ProgressTracker, ProgressTree, new_progress_tracker};
use common::types::{PointOffsetType, ScoredPointOffset};
use ordered_float::OrderedFloat;
use parking_lot::Mutex;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use rand_distr::StandardNormal;
use rstest::rstest;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use segment::entry::entry_point::SegmentEntry;
use segment::fixtures::payload_fixtures::{random_int_payload, random_vector};
use segment::index::hnsw_index::get_num_indexing_threads;
use segment::index::hnsw_index::gpu::gpu_devices_manager::LockedGpuDevice;
use segment::index::hnsw_index::gpu::set_gpu_groups_count;
use segment::index::hnsw_index::hnsw::{
    HNSWIndex, HnswIndexOpenArgs, gpu_pipnn_builds, with_gpu_pipnn_share_bytes,
    with_pipnn_min_points,
};
use segment::index::{PayloadIndex, VectorIndexRead};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::VectorIndexBuildArgs;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    Condition, Distance, FieldCondition, Filter, HnswConfig, HnswGlobalConfig, IndexingEffort,
    PayloadSchemaType, QuantizationConfig, Range, ScalarQuantizationConfig, ScalarType,
    SearchParams, SeqNumberType,
};
use segment::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use tempfile::Builder;

fn build_hnsw(
    path: &Path,
    segment: &Segment,
    hnsw_config: HnswConfig,
    gpu_device: Option<&LockedGpuDevice>,
    stopped: &AtomicBool,
) -> HNSWIndex {
    build_hnsw_with_progress(
        path,
        segment,
        hnsw_config,
        gpu_device,
        stopped,
        ProgressTracker::new_for_test(),
    )
}

fn build_hnsw_with_progress(
    path: &Path,
    segment: &Segment,
    hnsw_config: HnswConfig,
    gpu_device: Option<&LockedGpuDevice>,
    stopped: &AtomicBool,
    progress: ProgressTracker,
) -> HNSWIndex {
    let permit_cpu_count = get_num_indexing_threads(hnsw_config.max_indexing_threads);
    let permit = Arc::new(ResourcePermit::dummy(permit_cpu_count as u32));
    let mut build_rng = StdRng::seed_from_u64(100);

    let vector_storage = &segment.vector_data[DEFAULT_VECTOR_NAME].vector_storage;
    let quantized_vectors = &segment.vector_data[DEFAULT_VECTOR_NAME].quantized_vectors;

    HNSWIndex::build(
        HnswIndexOpenArgs {
            path,
            id_tracker: segment.id_tracker.clone(),
            vector_storage: vector_storage.clone(),
            quantized_vectors: quantized_vectors.clone(),
            payload_index: segment.payload_index.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit,
            old_indices: &[],
            gpu_device,
            rng: &mut build_rng,
            stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default(),
            inline_vectors: false,
            progress,
        },
    )
    .unwrap()
}

fn measure_accuracy(
    hnsw_index: &HNSWIndex,
    queries: &[(QueryVector, Filter)],
    ground_truth: &[Vec<Vec<ScoredPointOffset>>],
    ef: usize,
    top: usize,
) -> usize {
    let search_params = SearchParams {
        hnsw_ef: Some(ef),
        ..Default::default()
    };

    queries
        .iter()
        .zip(ground_truth)
        .filter(|((query, filter), truth)| {
            let result = hnsw_index
                .search(
                    &[query],
                    Some(filter),
                    top,
                    Some(&search_params),
                    &Default::default(),
                )
                .unwrap();
            // Compare by point IDs only, ignoring score differences and ordering
            let result_ids: HashSet<_> = result[0].iter().map(|s| s.idx).collect();
            let truth_ids: HashSet<_> = truth[0].iter().map(|s| s.idx).collect();
            result_ids == truth_ids
        })
        .count()
}

fn create_test_segment(
    dir: &Path,
    dim: usize,
    distance: Distance,
    num_vectors: u64,
    int_key: &str,
    num_payload_values: usize,
    with_payload_index: bool,
) -> Segment {
    let mut rng = StdRng::seed_from_u64(42);

    let mut segment = build_simple_segment(dir, dim, distance).unwrap();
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

    if with_payload_index {
        segment
            .payload_index
            .borrow_mut()
            .set_indexed(&JsonPath::new(int_key), PayloadSchemaType::Integer)
            .unwrap();
    }

    segment
}

#[test]
fn test_gpu_filterable_hnsw() {
    let _scope = ambient::test_guard();
    let _ = env_logger::builder()
        .is_test(true)
        .filter_level(log::LevelFilter::Trace)
        .try_init();

    let stopped = AtomicBool::new(false);
    let dim = 8;
    let m = 8;
    let num_vectors: u64 = 10_000;
    let ef = 32;
    let ef_construct = 16;
    let distance = Distance::Cosine;
    let full_scan_threshold = 32; // KB
    let num_payload_values = 2;
    let int_key = "int";
    let gpu_groups = 64; // limit gpu parallelism for small data

    let hnsw_config = HnswConfig {
        m,
        ef_construct: Some(ef_construct),
        full_scan_threshold,
        max_indexing_threads: 2,
        on_disk: Some(false),
        memory: None,
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    // Pre-generate queries
    let top = 3;
    let attempts = 100;
    let mut query_rng = StdRng::seed_from_u64(12345);
    let queries: Vec<(QueryVector, Filter)> = (0..attempts)
        .map(|_| {
            let query: QueryVector = random_vector(&mut query_rng, dim).into();
            let range_size = 40;
            let left_range = query_rng.random_range(0..400);
            let right_range = left_range + range_size;
            let filter = Filter::new_must(Condition::Field(FieldCondition::new_range(
                JsonPath::new(int_key),
                Range {
                    lt: None,
                    gt: None,
                    gte: Some(OrderedFloat::from(f64::from(left_range))),
                    lte: Some(OrderedFloat::from(f64::from(right_range))),
                },
            )));
            (query, filter)
        })
        .collect();

    // GPU device setup (shared across GPU builds)
    let gpu_instance = gpu::GPU_TEST_INSTANCE.clone();
    let gpu_device = Mutex::new(
        gpu::Device::new(gpu_instance.clone(), &gpu_instance.physical_devices()[0]).unwrap(),
    );

    set_gpu_groups_count(Some(gpu_groups));

    // == Build without payload index (fresh segment) ==

    let seg_dir_no_idx = Builder::new().prefix("seg_no_idx").tempdir().unwrap();
    let segment_no_idx = create_test_segment(
        seg_dir_no_idx.path(),
        dim,
        distance,
        num_vectors,
        int_key,
        num_payload_values,
        false,
    );

    // Compute ground truth using exact (plain) search
    let ground_truth: Vec<_> = queries
        .iter()
        .map(|(query, filter)| {
            segment_no_idx.vector_data[DEFAULT_VECTOR_NAME]
                .vector_index
                .borrow()
                .search(&[query], Some(filter), top, None, &Default::default())
                .unwrap()
        })
        .collect();

    let hnsw_dir_cpu_no_idx = Builder::new().prefix("hnsw_cpu_no_idx").tempdir().unwrap();
    let hnsw_cpu_no_idx = build_hnsw(
        hnsw_dir_cpu_no_idx.path(),
        &segment_no_idx,
        hnsw_config,
        None,
        &stopped,
    );

    let hnsw_dir_gpu_no_idx = Builder::new().prefix("hnsw_gpu_no_idx").tempdir().unwrap();
    let hnsw_gpu_no_idx = {
        let locked = LockedGpuDevice::new(gpu_device.lock());
        build_hnsw(
            hnsw_dir_gpu_no_idx.path(),
            &segment_no_idx,
            hnsw_config,
            Some(&locked),
            &stopped,
        )
    };

    // == Build with payload index (fresh segment) ==

    let seg_dir_idx = Builder::new().prefix("seg_idx").tempdir().unwrap();
    let segment_idx = create_test_segment(
        seg_dir_idx.path(),
        dim,
        distance,
        num_vectors,
        int_key,
        num_payload_values,
        true,
    );

    let hnsw_dir_cpu_idx = Builder::new().prefix("hnsw_cpu_idx").tempdir().unwrap();
    let hnsw_cpu_idx = build_hnsw(
        hnsw_dir_cpu_idx.path(),
        &segment_idx,
        hnsw_config,
        None,
        &stopped,
    );

    let hnsw_dir_gpu_idx = Builder::new().prefix("hnsw_gpu_idx").tempdir().unwrap();
    let hnsw_gpu_idx = {
        let locked = LockedGpuDevice::new(gpu_device.lock());
        build_hnsw(
            hnsw_dir_gpu_idx.path(),
            &segment_idx,
            hnsw_config,
            Some(&locked),
            &stopped,
        )
    };

    // == Measure accuracies ==

    let hits_cpu_no_idx = measure_accuracy(&hnsw_cpu_no_idx, &queries, &ground_truth, ef, top);
    let hits_cpu_idx = measure_accuracy(&hnsw_cpu_idx, &queries, &ground_truth, ef, top);
    let hits_gpu_no_idx = measure_accuracy(&hnsw_gpu_no_idx, &queries, &ground_truth, ef, top);
    let hits_gpu_idx = measure_accuracy(&hnsw_gpu_idx, &queries, &ground_truth, ef, top);

    eprintln!("CPU without payload index: {hits_cpu_no_idx}/{attempts}");
    eprintln!("CPU with payload index:    {hits_cpu_idx}/{attempts}");
    eprintln!("GPU without payload index: {hits_gpu_no_idx}/{attempts}");
    eprintln!("GPU with payload index:    {hits_gpu_idx}/{attempts}");

    let min_diff = 5;
    assert!(
        hits_cpu_idx >= hits_cpu_no_idx + min_diff,
        "Payload index should improve accuracy: cpu_idx={hits_cpu_idx} < cpu_no_idx={hits_cpu_no_idx} + {min_diff}"
    );

    assert!(
        hits_gpu_idx >= hits_gpu_no_idx + min_diff,
        "Payload index should improve accuracy: gpu_idx={hits_gpu_idx} < gpu_no_idx={hits_gpu_no_idx} + {min_diff}"
    );

    // GPU accuracy should be roughly the same as CPU
    let max_diff = 5;
    let diff_no_idx = (hits_cpu_no_idx as i64 - hits_gpu_no_idx as i64).unsigned_abs();
    let diff_idx = (hits_cpu_idx as i64 - hits_gpu_idx as i64).unsigned_abs();

    assert!(
        diff_no_idx <= max_diff,
        "GPU accuracy should be close to CPU (no index): cpu={hits_cpu_no_idx}, gpu={hits_gpu_no_idx}, diff={diff_no_idx}"
    );
    assert!(
        diff_idx <= max_diff,
        "GPU accuracy should be close to CPU (with index): cpu={hits_cpu_idx}, gpu={hits_gpu_idx}, diff={diff_idx}"
    );

    // Reset global GPU groups state to avoid leaking to other tests
    set_gpu_groups_count(None);
}

fn find_progress<'a>(tree: &'a ProgressTree, name: &str) -> Option<&'a ProgressTree> {
    if tree.name == name {
        return Some(tree);
    }
    tree.children
        .iter()
        .find_map(|child| find_progress(child, name))
}

/// Where PiPNN applies, a GPU builds its main graph: PiPNN with the GPU scorer and the GPU prune,
/// not GPU HNSW.
/// Payload blocks are built on the CPU. The graph finds the exact top 3 at ef 32 for at least 90
/// of 100 random queries.
#[test]
fn test_gpu_pipnn_where_pipnn_applies() {
    let _scope = ambient::test_guard();
    let stopped = AtomicBool::new(false);
    let dim = 8;
    let num_vectors: u64 = 10_000;
    let int_key = "int";
    let hnsw_config = HnswConfig {
        m: 8,
        ef_construct: Some(16),
        full_scan_threshold: 32, // KB
        max_indexing_threads: 2,
        on_disk: Some(false),
        memory: None,
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    let gpu_instance = gpu::GPU_TEST_INSTANCE.clone();
    let gpu_device = Mutex::new(
        gpu::Device::new(gpu_instance.clone(), &gpu_instance.physical_devices()[0]).unwrap(),
    );

    let seg_dir = Builder::new().prefix("seg_idx").tempdir().unwrap();
    let segment = create_test_segment(
        seg_dir.path(),
        dim,
        Distance::Cosine,
        num_vectors,
        int_key,
        2,
        true,
    );
    let hnsw_dir = Builder::new().prefix("hnsw_gpu").tempdir().unwrap();
    let builds = gpu_pipnn_builds();
    let hnsw = with_pipnn_min_points(0, || {
        let locked = LockedGpuDevice::new(gpu_device.lock());
        build_hnsw(
            hnsw_dir.path(),
            &segment,
            hnsw_config,
            Some(&locked),
            &stopped,
        )
    });
    assert_eq!(gpu_pipnn_builds(), builds + 1, "not built by GPU PiPNN");

    let mut query_rng = StdRng::seed_from_u64(12345);
    let top = 3;
    let attempts = 100;
    let hits = (0..attempts)
        .filter(|_| {
            let query: QueryVector = random_vector(&mut query_rng, dim).into();
            let search = |params: Option<&SearchParams>| {
                hnsw.search(&[&query], None, top, params, &Default::default())
                    .unwrap()[0]
                    .iter()
                    .map(|scored| scored.idx)
                    .collect::<HashSet<_>>()
            };
            let exact = search(Some(&SearchParams {
                exact: true,
                ..Default::default()
            }));
            let graph = search(Some(&SearchParams {
                hnsw_ef: Some(32),
                ..Default::default()
            }));
            exact == graph
        })
        .count();
    assert!(hits >= 90, "hits: {hits} of {attempts}");
}

/// `count` vectors of `dim` floats, each drawn from the standard normal distribution.
fn normal_vectors(rng: &mut StdRng, count: usize, dim: usize) -> Vec<Vec<f32>> {
    (0..count)
        .map(|_| {
            (0..dim)
                .map(|_| rng.sample::<f32, _>(StandardNormal))
                .collect()
        })
        .collect()
}

/// A segment of `vectors`, with their positions as ids, and no payload.
fn create_vectors_segment(dir: &Path, distance: Distance, vectors: &[Vec<f32>]) -> Segment {
    let mut segment = build_simple_segment(dir, vectors[0].len(), distance).unwrap();
    for (n, vector) in vectors.iter().enumerate() {
        segment
            .upsert_point(
                n as SeqNumberType,
                (n as u64).into(),
                only_default_vector(vector),
            )
            .unwrap();
    }
    segment
}

/// Quantizes the vectors of `segment` with `config`, into `dir`.
fn quantize(segment: &mut Segment, config: &QuantizationConfig, dir: &Path) {
    for vector_data in segment.vector_data.values_mut() {
        let quantized = QuantizedVectors::create(
            &vector_data.vector_storage.borrow(),
            config,
            QuantizedVectorsStorageType::Immutable,
            dir,
            4,
            &AtomicBool::new(false),
        )
        .unwrap();
        vector_data.quantized_vectors = Arc::new(AtomicRefCell::new(Some(quantized)));
    }
}

/// The `top` points of `segment` nearest to `query` by `distance`, by brute force over
/// `vectors`, the vectors `segment` was made of.
fn exact_top(
    segment: &Segment,
    vectors: &[Vec<f32>],
    query: &[f32],
    distance: Distance,
    top: usize,
) -> HashSet<PointOffsetType> {
    let score = |vector: &[f32]| {
        let dot: f32 = std::iter::zip(vector, query).map(|(a, b)| a * b).sum();
        match distance {
            Distance::Cosine => dot / vector.iter().map(|x| x * x).sum::<f32>().sqrt(),
            Distance::Dot => dot,
            Distance::Euclid | Distance::Manhattan => unimplemented!("not used by the tests"),
        }
    };
    let mut scored: Vec<(f32, usize)> = vectors.iter().map(|v| score(v)).zip(0..).collect();
    scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
    scored[..top]
        .iter()
        .map(|&(_, n)| segment.get_internal_id((n as u64).into()).unwrap())
        .collect()
}

/// Recall@`top` of `index` searched at `ef` for `queries`, against `truth`, the exact `top` of
/// each query.
fn recall(
    index: &HNSWIndex,
    queries: &[Vec<f32>],
    truth: &[HashSet<PointOffsetType>],
    top: usize,
    ef: usize,
) -> f64 {
    let params = SearchParams {
        hnsw_ef: Some(ef),
        ..Default::default()
    };
    let found: usize = std::iter::zip(queries, truth)
        .map(|(query, truth)| {
            let query = QueryVector::from(query.clone());
            index
                .search(&[&query], None, top, Some(&params), &Default::default())
                .unwrap()[0]
                .iter()
                .filter(|scored| truth.contains(&scored.idx))
                .count()
        })
        .sum();
    found as f64 / (top * queries.len()) as f64
}

fn int8_quantization() -> QuantizationConfig {
    ScalarQuantizationConfig {
        r#type: ScalarType::Int8,
        quantile: None,
        always_ram: None,
        memory: None,
    }
    .into()
}

/// GPU PiPNN builds main graphs as good as CPU PiPNN's, from the original vectors and from
/// quantized ones: recall@10 at most `bound` below CPU PiPNN's.
///
/// `bound` is twice the spread of CPU PiPNN's recall over the build seeds 100, 101 and 102
/// (2,000 neighbors each), at least 0.01. Measured: f32 Cosine 0.6865, 0.6810, 0.6845 (spread
/// 0.0055), SQ Dot 0.7440, 0.7585, 0.7395 (spread 0.0190). GPU PiPNN had the same for f32
/// Cosine, and 0.7440, 0.7575, 0.7405 for SQ Dot.
#[rstest]
#[case::f32_cosine(Distance::Cosine, None, 0.011)]
#[case::sq_dot(Distance::Dot, Some(int8_quantization()), 0.038)]
fn gpu_pipnn_recall_matches_cpu(
    #[case] distance: Distance,
    #[case] quantization: Option<QuantizationConfig>,
    #[case] bound: f64,
) {
    let _scope = ambient::test_guard();
    let stopped = AtomicBool::new(false);
    let (points, dim, queries, top, ef) = (20_000, 64, 200, 10, 64);
    let hnsw_config = HnswConfig {
        m: 16,
        ef_construct: Some(100),
        full_scan_threshold: 10, // KB
        max_indexing_threads: 4,
        on_disk: Some(false),
        memory: None,
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: Some(IndexingEffort::Medium),
    };

    let mut rng = StdRng::seed_from_u64(42);
    let vectors = normal_vectors(&mut rng, points + queries, dim);
    // Held out: not in the segment
    let (vectors, queries) = vectors.split_at(points);
    let seg_dir = Builder::new().prefix("seg").tempdir().unwrap();
    let quantized_dir = Builder::new().prefix("quantized").tempdir().unwrap();
    let mut segment = create_vectors_segment(seg_dir.path(), distance, vectors);
    if let Some(quantization) = &quantization {
        quantize(&mut segment, quantization, quantized_dir.path());
    }
    let truth: Vec<_> = queries
        .iter()
        .map(|query| exact_top(&segment, vectors, query, distance, top))
        .collect();

    let gpu_instance = gpu::GPU_TEST_INSTANCE.clone();
    let gpu_device = Mutex::new(
        gpu::Device::new(gpu_instance.clone(), &gpu_instance.physical_devices()[0]).unwrap(),
    );

    let builds = gpu_pipnn_builds();
    let cpu_dir = Builder::new().prefix("hnsw_cpu").tempdir().unwrap();
    let cpu = with_pipnn_min_points(0, || {
        build_hnsw(cpu_dir.path(), &segment, hnsw_config, None, &stopped)
    });
    assert_eq!(
        gpu_pipnn_builds(),
        builds,
        "a CPU build counted as GPU PiPNN"
    );
    let gpu_dir = Builder::new().prefix("hnsw_gpu").tempdir().unwrap();
    let gpu = with_pipnn_min_points(0, || {
        let locked = LockedGpuDevice::new(gpu_device.lock());
        build_hnsw(
            gpu_dir.path(),
            &segment,
            hnsw_config,
            Some(&locked),
            &stopped,
        )
    });
    assert_eq!(gpu_pipnn_builds(), builds + 1, "not built by GPU PiPNN");

    let cpu_recall = recall(&cpu, queries, &truth, top, ef);
    let gpu_recall = recall(&gpu, queries, &truth, top, ef);
    assert!(
        gpu_recall >= cpu_recall - bound,
        "GPU PiPNN recall {gpu_recall}, CPU PiPNN recall {cpu_recall}, bound {bound}",
    );
}

/// A GPU without room for the vectors leaves the main graph to CPU PiPNN, not to GPU HNSW.
#[test]
fn too_little_vram_keeps_cpu_pipnn() {
    let _scope = ambient::test_guard();
    let stopped = AtomicBool::new(false);
    let hnsw_config = HnswConfig {
        m: 16,
        ef_construct: Some(100),
        full_scan_threshold: 10, // KB
        max_indexing_threads: 2,
        on_disk: Some(false),
        memory: None,
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };
    let mut rng = StdRng::seed_from_u64(42);
    let seg_dir = Builder::new().prefix("seg").tempdir().unwrap();
    let segment = create_vectors_segment(
        seg_dir.path(),
        Distance::Cosine,
        &normal_vectors(&mut rng, 5_000, 16),
    );

    let gpu_instance = gpu::GPU_TEST_INSTANCE.clone();
    let gpu_device = Mutex::new(
        gpu::Device::new(gpu_instance.clone(), &gpu_instance.physical_devices()[0]).unwrap(),
    );

    let builds = gpu_pipnn_builds();
    let hnsw_dir = Builder::new().prefix("hnsw_gpu").tempdir().unwrap();
    let (progress_view, progress) = new_progress_tracker();
    with_gpu_pipnn_share_bytes(1, || {
        with_pipnn_min_points(0, || {
            let locked = LockedGpuDevice::new(gpu_device.lock());
            build_hnsw_with_progress(
                hnsw_dir.path(),
                &segment,
                hnsw_config,
                Some(&locked),
                &stopped,
                progress,
            )
        })
    });
    assert_eq!(gpu_pipnn_builds(), builds, "built by GPU PiPNN");
    let progress = progress_view.snapshot("index");
    assert!(
        find_progress(&progress, "leaf_knn").is_some(),
        "the main graph wasn't built by PiPNN: {progress:?}",
    );
}
