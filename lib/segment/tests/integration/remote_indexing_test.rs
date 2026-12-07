// `on_disk` is deprecated, but still the way to pin the graph in RAM in tests
#![allow(deprecated)]

//! Remote indexing through the in-process loopback indexer: quality, failures, retries,
//! lease expiry, cancellation, and the CPU permit.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::budget::{ResourceBudget, ResourcePermit};
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::vectors::{
    DEFAULT_VECTOR_NAME, QueryVector, only_default_multi_vector, only_default_vector,
};
use segment::entry::entry_point::{NonAppendableSegmentEntry as _, SegmentEntry};
use segment::fixtures::payload_fixtures::{random_int_payload, random_multi_vector, random_vector};
use segment::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs, with_pipnn_min_points};
use segment::index::hnsw_index::remote::executor::RunOutcome;
use segment::index::hnsw_index::remote::loopback::{LoopbackBehavior, LoopbackIndexer};
use segment::index::hnsw_index::remote::wire::RemoteIndexParams;
use segment::index::hnsw_index::remote::{
    OnFailure, RemoteIndexer, RemoteIndexingConfig, with_thread_remote_indexer,
};
use segment::index::{PayloadIndex, VectorIndexEnum, VectorIndexRead};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::{VectorIndexBuildArgs, build_segment};
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, CompressionRatio, Condition, Distance,
    FieldCondition, Filter, HnswConfig, HnswGlobalConfig, Indexes, MultiVectorConfig,
    PayloadSchemaType, ProductQuantization, ProductQuantizationConfig, QuantizationConfig, Range,
    ScalarQuantization, ScalarQuantizationConfig, ScalarType, SearchParams, SegmentConfig,
    SeqNumberType, TurboQuantBitSize, TurboQuantQuantizationConfig, TurboQuantization,
    VectorDataConfig, VectorStorageDatatype, VectorStorageType,
};
use segment::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use tempfile::{Builder, TempDir};

const DIM: usize = 16;
const NUM_VECTORS: u64 = 1_500;
const INT_KEY: &str = "int";

fn config(on_failure: OnFailure, heartbeat_timeout: Duration) -> RemoteIndexingConfig {
    RemoteIndexingConfig {
        min_index_size_bytes: 0,
        min_healing_coverage: 0.5,
        heartbeat_timeout,
        queue_timeout: heartbeat_timeout,
        on_failure,
        max_retries: 3,
        max_block_wait: Duration::from_secs(30),
    }
}

/// A segment with random vectors, an indexed integer payload, and every 10th point deleted.
fn segment(rng: &mut StdRng) -> (TempDir, Segment) {
    segment_with(rng, None, None)
}

/// Like [`segment`], with vectors of `datatype`, and `quantization` built.
fn segment_with(
    rng: &mut StdRng,
    datatype: Option<VectorStorageDatatype>,
    quantization: Option<QuantizationConfig>,
) -> (TempDir, Segment) {
    segment_of(rng, NUM_VECTORS, datatype, quantization)
}

/// Like [`segment_with`], with `num_vectors` points. With the same seed, the points of a
/// smaller segment are the first ones of a larger one, with the same versions.
fn segment_of(
    rng: &mut StdRng,
    num_vectors: u64,
    datatype: Option<VectorStorageDatatype>,
    quantization: Option<QuantizationConfig>,
) -> (TempDir, Segment) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Cosine,
                storage_type: VectorStorageType::InRamChunkedMmap,
                index: Indexes::Plain {},
                quantization_config: None,
                multivector_config: None,
                datatype,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let (mut segment, _token) = build_segment(dir.path(), &config, None, true).unwrap();
    for n in 0..num_vectors {
        let vector = random_vector(rng, DIM);
        let payload = payload_json! {INT_KEY: random_int_payload(rng, 1..=1)};
        segment
            .upsert_point(n as SeqNumberType, n.into(), only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(n as SeqNumberType, n.into(), &payload)
            .unwrap();
    }
    for n in (0..num_vectors).step_by(10) {
        segment.delete_point(NUM_VECTORS + n, n.into()).unwrap();
    }
    segment
        .payload_index
        .borrow_mut()
        .set_indexed(&JsonPath::new(INT_KEY), PayloadSchemaType::Integer)
        .unwrap();
    if let Some(quantization) = quantization {
        let data = segment.vector_data.get_mut(DEFAULT_VECTOR_NAME).unwrap();
        let quantized = QuantizedVectors::create(
            &data.vector_storage.borrow(),
            &quantization,
            QuantizedVectorsStorageType::Immutable,
            &dir.path().join("quantized"),
            2,
            &AtomicBool::new(false),
        )
        .unwrap();
        data.quantized_vectors = Arc::new(AtomicRefCell::new(Some(quantized)));
    }
    (dir, segment)
}

fn build(
    segment: &Segment,
    permit: &mut ResourcePermit,
    stopped: &AtomicBool,
    rng: &mut StdRng,
) -> OperationResult<(TempDir, HNSWIndex)> {
    build_m(segment, permit, stopped, rng, 16, None)
}

/// Like [`build`], with main graph `m` and `payload_m`.
fn build_m(
    segment: &Segment,
    permit: &mut ResourcePermit,
    stopped: &AtomicBool,
    rng: &mut StdRng,
    m: usize,
    payload_m: Option<usize>,
) -> OperationResult<(TempDir, HNSWIndex)> {
    build_healing(
        segment,
        permit,
        stopped,
        rng,
        m,
        payload_m,
        &[],
        FeatureFlags::default(),
    )
}

/// Like [`build_m`], with the graphs of `old_indices` to heal, with `feature_flags`.
#[allow(clippy::too_many_arguments)]
fn build_healing(
    segment: &Segment,
    permit: &mut ResourcePermit,
    stopped: &AtomicBool,
    rng: &mut StdRng,
    m: usize,
    payload_m: Option<usize>,
    old_indices: &[Arc<AtomicRefCell<VectorIndexEnum>>],
    feature_flags: FeatureFlags,
) -> OperationResult<(TempDir, HNSWIndex)> {
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let data = &segment.vector_data[DEFAULT_VECTOR_NAME];
    let index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: data.vector_storage.clone(),
            quantized_vectors: data.quantized_vectors.clone(),
            payload_index: segment.payload_index.clone(),
            hnsw_config: HnswConfig {
                memory: None,
                m,
                ef_construct: Some(64),
                full_scan_threshold: 8, // KB: payload blocks of ~125 points
                max_indexing_threads: 2,
                on_disk: Some(false),
                payload_m,
                inline_storage: None,
                indexing_algorithm: None,
                indexing_effort: None,
            },
        },
        VectorIndexBuildArgs {
            permit,
            old_indices,
            gpu_device: None,
            rng,
            stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags,
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )?;
    Ok((hnsw_dir, index))
}

fn build_with(
    indexer: &Arc<LoopbackIndexer>,
    segment: &Segment,
    stopped: &AtomicBool,
    rng: &mut StdRng,
) -> OperationResult<(TempDir, HNSWIndex)> {
    build_with_flags(indexer, segment, stopped, rng, FeatureFlags::default())
}

/// Like [`build_with`], with `feature_flags`.
fn build_with_flags(
    indexer: &Arc<LoopbackIndexer>,
    segment: &Segment,
    stopped: &AtomicBool,
    rng: &mut StdRng,
    feature_flags: FeatureFlags,
) -> OperationResult<(TempDir, HNSWIndex)> {
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    with_thread_remote_indexer(dyn_indexer, || {
        build_healing(
            segment,
            &mut ResourcePermit::dummy(2),
            stopped,
            rng,
            16,
            None,
            &[],
            feature_flags,
        )
    })
}

/// Ids shared with exact search, out of 500 (100 queries, top 5): unfiltered, and with a
/// narrow range filter, which needs the payload block links. Ids, not scores: quantized
/// indexes score differently.
fn accuracy(segment: &Segment, index: &HNSWIndex, rng: &mut StdRng) -> (usize, usize) {
    let plain = segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_index
        .borrow();
    let params = SearchParams {
        hnsw_ef: Some(64),
        ..Default::default()
    };
    let mut hits = 0;
    let mut filtered_hits = 0;
    for _ in 0..100 {
        let query = QueryVector::from(random_vector(rng, DIM));
        let exact = plain
            .search(&[&query], None, 5, None, &Default::default())
            .unwrap();
        let found = index
            .search(&[&query], None, 5, Some(&params), &Default::default())
            .unwrap();
        hits += overlap(&exact[0], &found[0]);

        let left = rng.random_range(0..90);
        let filter = Filter::new_must(Condition::Field(FieldCondition::new_range(
            JsonPath::new(INT_KEY),
            Range::from_bounds_float(f64::from(left)..=f64::from(left + 4)),
        )));
        let exact = plain
            .search(&[&query], Some(&filter), 5, None, &Default::default())
            .unwrap();
        let found = index
            .search(
                &[&query],
                Some(&filter),
                5,
                Some(&params),
                &Default::default(),
            )
            .unwrap();
        filtered_hits += overlap(&exact[0], &found[0]);
    }
    (hits, filtered_hits)
}

fn overlap(
    exact: &[common::types::ScoredPointOffset],
    found: &[common::types::ScoredPointOffset],
) -> usize {
    exact
        .iter()
        .filter(|e| found.iter().any(|f| f.idx == e.idx))
        .count()
}

#[test]
fn remote_build_matches_local_quality() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);

    let (_local_dir, local) =
        build(&segment, &mut ResourcePermit::dummy(2), &stopped, &mut rng).unwrap();
    let local_accuracy = accuracy(&segment, &local, &mut StdRng::seed_from_u64(1));

    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    ));
    let (_remote_dir, remote) = build_with(&indexer, &segment, &stopped, &mut rng).unwrap();
    assert_eq!(indexer.submissions.load(Ordering::SeqCst), 1);
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Uploaded]
    );
    let remote_accuracy = accuracy(&segment, &remote, &mut StdRng::seed_from_u64(1));
    eprintln!("local {local_accuracy:?}, remote {remote_accuracy:?}");

    assert!(remote_accuracy.0 >= 450, "remote {remote_accuracy:?}");
    assert!(remote_accuracy.1 >= 450, "remote {remote_accuracy:?}");
    assert!(remote_accuracy.0 + 25 >= local_accuracy.0);
    assert!(remote_accuracy.1 + 25 >= local_accuracy.1);
}

/// Real remote builds are large enough for PiPNN, which the indexer then picks (D1). Its graph
/// must pass core's validation and search as well as a local build.
#[test]
fn remote_pipnn_graph_is_accepted() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(43);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);

    let (_local_dir, local) =
        build(&segment, &mut ResourcePermit::dummy(2), &stopped, &mut rng).unwrap();
    let local_accuracy = accuracy(&segment, &local, &mut StdRng::seed_from_u64(1));

    let indexer = Arc::new(
        LoopbackIndexer::new(
            config(OnFailure::Local, Duration::from_secs(10)),
            vec![LoopbackBehavior::Build],
        )
        .with_pipnn_min_points(1000),
    );
    // PiPNN is off by default: core asks the indexer for it only where it is enabled
    let (_remote_dir, remote) =
        with_pipnn_min_points(1000, || build_with(&indexer, &segment, &stopped, &mut rng)).unwrap();
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Uploaded],
        "PiPNN graph rejected"
    );
    let remote_accuracy = accuracy(&segment, &remote, &mut StdRng::seed_from_u64(1));
    eprintln!("local {local_accuracy:?}, remote PiPNN {remote_accuracy:?}");
    assert!(
        remote_accuracy.0 + 25 >= local_accuracy.0,
        "{remote_accuracy:?}"
    );
    assert!(
        remote_accuracy.1 + 25 >= local_accuracy.1,
        "{remote_accuracy:?}"
    );
}

/// `m = 0`: no main graph, only payload blocks. The indexer starts by waiting for them.
#[test]
fn payload_blocks_only_graph_is_built_remotely() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(9);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    ));
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    let (_hnsw_dir, index) = with_thread_remote_indexer(dyn_indexer, || {
        build_m(
            &segment,
            &mut ResourcePermit::dummy(2),
            &stopped,
            &mut rng,
            0,
            Some(16),
        )
    })
    .unwrap();
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Uploaded]
    );
    let (_hits, filtered_hits) = accuracy(&segment, &index, &mut rng);
    assert!(filtered_hits >= 450, "{filtered_hits}");
}

/// `m = 0` with a field whose payload blocks hold more points than its budget: the build gets
/// a main graph after all, and the task is submitted with it. The indexer builds what it is
/// sent, so this is decided before the submission.
#[test]
fn field_over_budget_is_submitted_with_a_main_graph() {
    const TAGS_KEY: &str = "tags";
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(11);
    let (_dir, mut segment) = segment(&mut rng);
    // 12 of 60 tags per point: about 270 points per tag, and 10.8 times the points of the
    // segment in all the blocks of the field, above its budget of 8 times
    for n in (0..NUM_VECTORS).filter(|n| n % 10 != 0) {
        let tags: Vec<String> = rand::seq::index::sample(&mut rng, 60, 12)
            .iter()
            .map(|tag| format!("t{tag}"))
            .collect();
        segment
            .set_payload(
                2 * NUM_VECTORS + n,
                n.into(),
                &payload_json! {TAGS_KEY: tags},
                &None,
            )
            .unwrap();
    }
    segment
        .payload_index
        .borrow_mut()
        .set_indexed(&JsonPath::new(TAGS_KEY), PayloadSchemaType::Keyword)
        .unwrap();

    let stopped = AtomicBool::new(false);
    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    ));
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    let (_hnsw_dir, index) = with_thread_remote_indexer(dyn_indexer, || {
        build_m(
            &segment,
            &mut ResourcePermit::dummy(2),
            &stopped,
            &mut rng,
            0,
            Some(16),
        )
    })
    .unwrap();
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Uploaded]
    );
    let submitted = indexer.submitted_indexes.lock().clone();
    let main_graphs: Vec<(usize, usize)> = submitted
        .iter()
        .map(|index| match index {
            RemoteIndexParams::Hnsw(hnsw) => (hnsw.m, hnsw.m0),
        })
        .collect();
    assert_eq!(main_graphs, vec![(16, 32)]);
    let (hits, filtered_hits) = accuracy(&segment, &index, &mut rng);
    assert!(hits >= 450, "{hits}");
    assert!(filtered_hits >= 450, "{filtered_hits}");
}

/// The payload indexes whose blocks a graph links, as sent with the task: the indexed integer
/// field with `payload_m` set, none with `payload_m == 0`.
#[test]
fn submission_counts_payload_indexes() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(10);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    for (payload_m, expected) in [(Some(16), 1), (Some(0), 0)] {
        let indexer = Arc::new(LoopbackIndexer::new(
            config(OnFailure::Local, Duration::from_secs(10)),
            vec![LoopbackBehavior::Build],
        ));
        let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
        with_thread_remote_indexer(dyn_indexer, || {
            build_m(
                &segment,
                &mut ResourcePermit::dummy(2),
                &stopped,
                &mut rng,
                16,
                payload_m,
            )
        })
        .unwrap();
        let submitted = indexer.submitted_indexes.lock().clone();
        let counts: Vec<usize> = submitted
            .iter()
            .map(|index| match index {
                RemoteIndexParams::Hnsw(hnsw) => hnsw.payload_indexes,
            })
            .collect();
        assert_eq!(counts, vec![expected], "payload_m {payload_m:?}");
    }
}

/// Runs a build where the indexer misbehaves per `behaviors`. Returns the indexer and whether
/// the index searches well, i.e. the build fell back or succeeded correctly.
/// A segment whose first `old_points` points have a graph already, as after merging an indexed
/// segment with unindexed ones: built remotely or by healing that graph locally.
/// Returns the number of submissions to the indexer.
fn submissions_with_old_graph(old_points: u64) -> usize {
    let stopped = AtomicBool::new(false);
    let (_old_dir, old_segment) =
        segment_of(&mut StdRng::seed_from_u64(44), old_points, None, None);
    let (_old_hnsw_dir, old_index) = build(
        &old_segment,
        &mut ResourcePermit::dummy(2),
        &stopped,
        &mut StdRng::seed_from_u64(1),
    )
    .unwrap();
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(
        old_index,
    )))];

    let (_dir, segment) = segment_of(&mut StdRng::seed_from_u64(44), NUM_VECTORS, None, None);
    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    ));
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    let (_hnsw_dir, index) = with_thread_remote_indexer(dyn_indexer, || {
        build_healing(
            &segment,
            &mut ResourcePermit::dummy(2),
            &stopped,
            &mut StdRng::seed_from_u64(2),
            16,
            None,
            &old_indices,
            FeatureFlags::default(),
        )
    })
    .unwrap();

    let (hits, filtered_hits) = accuracy(&segment, &index, &mut StdRng::seed_from_u64(1));
    assert!(hits >= 450, "{hits}");
    assert!(filtered_hits >= 450, "{filtered_hits}");
    indexer.submissions.load(Ordering::SeqCst)
}

/// An old graph with 30% of the points, below `min_healing_coverage`: built remotely.
#[test]
fn old_graph_covering_few_points_is_built_remotely() {
    let _scope = ambient::test_guard();
    assert_eq!(submissions_with_old_graph(NUM_VECTORS * 3 / 10), 1);
}

/// An old graph with 80% of the points: healed locally (D12).
#[test]
fn old_graph_covering_most_points_is_healed_locally() {
    let _scope = ambient::test_guard();
    assert_eq!(submissions_with_old_graph(NUM_VECTORS * 8 / 10), 0);
}

fn check_recovers(
    on_failure: OnFailure,
    behaviors: Vec<LoopbackBehavior>,
    heartbeat_timeout: Duration,
) -> Arc<LoopbackIndexer> {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(7);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    let indexer = Arc::new(LoopbackIndexer::new(
        config(on_failure, heartbeat_timeout),
        behaviors,
    ));
    let (_hnsw_dir, index) = build_with(&indexer, &segment, &stopped, &mut rng).unwrap();
    let (hits, filtered_hits) = accuracy(&segment, &index, &mut rng);
    assert!(
        hits >= 450 && filtered_hits >= 450,
        "{hits} {filtered_hits}"
    );
    indexer
}

#[test]
fn rejected_graph_is_not_retried() {
    // Every attempt would upload the same invalid graph
    let indexer = check_recovers(
        OnFailure::Retry,
        vec![LoopbackBehavior::Corrupt],
        Duration::from_secs(10),
    );
    assert_eq!(indexer.submissions.load(Ordering::SeqCst), 1);
}

#[test]
fn corrupted_graph_is_rejected() {
    let indexer = check_recovers(
        OnFailure::Local,
        vec![LoopbackBehavior::Corrupt],
        Duration::from_secs(10),
    );
    assert_eq!(indexer.submissions.load(Ordering::SeqCst), 1);
    let outcomes = indexer.wait_outcomes(1, Duration::from_secs(5));
    assert!(
        matches!(&outcomes[0], RunOutcome::Failed(reason) if reason.starts_with("upload")),
        "{outcomes:?}"
    );
}

#[test]
fn queued_task_outlives_heartbeat_timeout() {
    // Waits 1s in the indexer's queue: longer than the 300ms heartbeat lease, within the
    // queue lease
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(11);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    let mut config = config(OnFailure::Local, Duration::from_millis(300));
    config.queue_timeout = Duration::from_secs(10);
    let indexer = Arc::new(LoopbackIndexer::new(
        config,
        vec![LoopbackBehavior::Queue(Duration::from_secs(1))],
    ));
    build_with(&indexer, &segment, &stopped, &mut rng).unwrap();
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Uploaded]
    );
}

#[test]
fn task_not_fetched_in_time_is_cancelled() {
    // Accepted, never fetched: core gives it up at the queue timeout, tells the entry point
    // so that a queue drops it, and builds locally
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(12);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_millis(300)),
        vec![LoopbackBehavior::Ignore],
    ));
    build_with(&indexer, &segment, &stopped, &mut rng).unwrap();
    assert_eq!(indexer.submissions.load(Ordering::SeqCst), 1);
    assert_eq!(indexer.cancellations.load(Ordering::SeqCst), 1);
}

#[test]
fn heartbeats_keep_a_slow_task_alive() {
    // The stalled indexer heartbeats every 100ms: with a 300ms lease, the task stays alive
    // until the optimization is stopped
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(3);
    let (_dir, segment) = segment(&mut rng);
    let stopped = Arc::new(AtomicBool::new(false));
    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_millis(300)),
        vec![LoopbackBehavior::Stall],
    ));

    let stopper = {
        let stopped = stopped.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1500));
            stopped.store(true, Ordering::Relaxed);
        })
    };
    let result = build_with(&indexer, &segment, &stopped, &mut rng);
    stopper.join().unwrap();
    assert!(
        matches!(result, Err(OperationError::Cancelled { .. })),
        "expected cancellation, got {:?}",
        result.map(|_| ())
    );
    assert_eq!(indexer.submissions.load(Ordering::SeqCst), 1);
    // The next heartbeat answers CANCEL (D6)
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Dropped("cancelled by core".to_string())]
    );
}

/// Build with `behaviors` and a permit for all 4 CPUs of a budget. Returns the budget, the
/// permit as the build left it, and whether 3 CPUs were available at some point of the build.
fn build_with_budget(
    config: RemoteIndexingConfig,
    behaviors: Vec<LoopbackBehavior>,
) -> (ResourceBudget, ResourcePermit, bool) {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(9);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    let budget = ResourceBudget::new(4, 4);
    let mut permit = budget.try_acquire(4, 0).unwrap();
    assert!(!budget.has_budget_exact(1, 0));

    let indexer = Arc::new(LoopbackIndexer::new(config, behaviors));
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    let done = AtomicBool::new(false);
    // The build starts once the watcher runs: it must not miss the whole build
    let watching = std::sync::Barrier::new(2);
    let lent = std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            watching.wait();
            let mut lent = false;
            while !done.load(Ordering::Relaxed) {
                lent |= budget.has_budget_exact(3, 0);
                std::thread::yield_now();
            }
            lent
        });
        watching.wait();
        let result = with_thread_remote_indexer(dyn_indexer, || {
            build(&segment, &mut permit, &stopped, &mut rng)
        });
        done.store(true, Ordering::Relaxed);
        result.unwrap();
        watcher.join().unwrap()
    });
    (budget, permit, lent)
}

/// While the indexer builds, the build keeps one CPU and the budget has the others. A build
/// that needed no thread of its own keeps it that way: the next vector index of the segment
/// takes the CPUs back if it builds locally.
#[test]
fn cpus_are_lent_while_the_indexer_builds() {
    let (budget, permit, lent) = build_with_budget(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    );
    assert!(lent, "CPUs were not lent");
    assert_eq!((permit.num_cpus, permit.full_cpus()), (1, 4));
    assert!(budget.has_budget_exact(3, 0));
    drop(permit);
    assert!(budget.has_budget_exact(4, 0), "budget accounting broken");
}

/// The local build after a failed remote one takes the CPUs back.
#[test]
fn fallback_takes_the_cpus_back() {
    // The indexer never fetches the task: core lends the CPUs for the 300ms lease, long enough
    // for the watcher to see it, then builds locally. An indexer that fails right away would
    // lend them for a moment only, which a slow runner misses.
    let (budget, permit, lent) = build_with_budget(
        config(OnFailure::Local, Duration::from_millis(300)),
        vec![LoopbackBehavior::Ignore],
    );
    assert!(lent, "CPUs were not lent");
    assert_eq!((permit.num_cpus, permit.full_cpus()), (4, 4));
    assert!(!budget.has_budget_exact(1, 0));
    drop(permit);
    assert!(budget.has_budget_exact(4, 0), "budget accounting broken");
}

/// A submission that is refused lends nothing: there is nothing to wait for.
#[test]
fn refused_submission_keeps_the_cpus() {
    let (_budget, permit, lent) = build_with_budget(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::RefusePermanently],
    );
    assert!(!lent, "CPUs were lent");
    assert_eq!((permit.num_cpus, permit.full_cpus()), (4, 4));
}

/// Local and remote build of the same segment, both with `feature_flags`: the remote one must
/// be as good, and must have read `expected_bytes` (within 10%).
fn check_remote_matches_local(
    datatype: Option<VectorStorageDatatype>,
    quantization: Option<QuantizationConfig>,
    feature_flags: FeatureFlags,
    expected_bytes: usize,
) {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(21);
    let (_dir, segment) = segment_with(&mut rng, datatype, quantization);
    let stopped = AtomicBool::new(false);

    let (_local_dir, local) = build_healing(
        &segment,
        &mut ResourcePermit::dummy(2),
        &stopped,
        &mut rng,
        16,
        None,
        &[],
        feature_flags,
    )
    .unwrap();
    let local_accuracy = accuracy(&segment, &local, &mut StdRng::seed_from_u64(1));

    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    ));
    let (_remote_dir, remote) =
        build_with_flags(&indexer, &segment, &stopped, &mut rng, feature_flags).unwrap();
    assert_eq!(
        indexer.wait_outcomes(1, Duration::from_secs(5)),
        vec![RunOutcome::Uploaded]
    );
    let read = indexer.reports.lock()[0].vector_bytes_read as usize;
    let remote_accuracy = accuracy(&segment, &remote, &mut StdRng::seed_from_u64(1));
    eprintln!(
        "{datatype:?}: read {read} bytes (expected ~{expected_bytes}), \
         local {local_accuracy:?}, remote {remote_accuracy:?}"
    );
    assert!(
        read.abs_diff(expected_bytes) * 10 <= expected_bytes,
        "read {read} bytes, expected ~{expected_bytes}"
    );
    assert!(remote_accuracy.0 + 25 >= local_accuracy.0);
    assert!(remote_accuracy.1 + 25 >= local_accuracy.1);
}

/// Points not deleted by `segment_with`
const LIVE_POINTS: usize = (NUM_VECTORS - NUM_VECTORS / 10) as usize;

#[test]
fn scalar_quantization_sends_quantized_vectors_only() {
    // One byte per dimension instead of four, plus a 4-byte correction per vector, for the
    // points to index only
    check_remote_matches_local(
        None,
        Some(QuantizationConfig::Scalar(ScalarQuantization {
            scalar: ScalarQuantizationConfig {
                r#type: ScalarType::Int8,
                quantile: None,
                always_ram: Some(true),
                memory: None,
            },
        })),
        FeatureFlags::default(),
        LIVE_POINTS * (DIM + 4),
    );
}

fn binary_quantization() -> QuantizationConfig {
    QuantizationConfig::Binary(BinaryQuantization {
        binary: BinaryQuantizationConfig {
            always_ram: Some(true),
            memory: None,
            encoding: None,
            query_encoding: None,
        },
    })
}

#[test]
fn binary_quantization_sends_quantized_vectors_only() {
    // One bit per dimension, padded to 128 bits: 16 bytes for these 16 dimensions
    check_remote_matches_local(
        None,
        Some(binary_quantization()),
        FeatureFlags::default(),
        LIVE_POINTS * 16,
    );
}

#[test]
fn quantized_codes_do_not_depend_on_how_core_stores_them() {
    // Mmap-backed quantized vectors on core: the same codes, the same build
    check_remote_matches_local(
        None,
        Some(QuantizationConfig::Scalar(ScalarQuantization {
            scalar: ScalarQuantizationConfig {
                r#type: ScalarType::Int8,
                quantile: Some(0.99),
                always_ram: Some(false),
                memory: None,
            },
        })),
        FeatureFlags::default(),
        LIVE_POINTS * (DIM + 4),
    );
}

#[test]
fn turbo_quantization_sends_quantized_vectors_only() {
    // 8 bits per dimension plus a 4-byte trailer, for the points to index. The indexer scores
    // the codes alone, as the local build does
    check_remote_matches_local(
        None,
        Some(QuantizationConfig::Turbo(TurboQuantization {
            turbo: TurboQuantQuantizationConfig {
                always_ram: Some(true),
                memory: None,
                bits: Some(TurboQuantBitSize::Bits8),
            },
        })),
        FeatureFlags::default(),
        LIVE_POINTS * (DIM + 4),
    );
}

#[test]
fn product_quantization_sends_storage_vectors() {
    // PQ encodes queries from the original vectors, which are sent; the indexer builds with
    // them alone, without PQ
    check_remote_matches_local(
        None,
        Some(QuantizationConfig::Product(ProductQuantization {
            product: ProductQuantizationConfig {
                compression: CompressionRatio::X4,
                always_ram: Some(true),
                memory: None,
            },
        })),
        FeatureFlags::default(),
        LIVE_POINTS * DIM * 4,
    );
}

#[test]
fn turbo_storage_is_built_remotely() {
    // Storage-native bytes of a TurboQuant storage are already encoded: 8 bits per
    // dimension, plus a 4-byte header per vector
    check_remote_matches_local(
        Some(VectorStorageDatatype::Turbo8),
        None,
        FeatureFlags::default(),
        LIVE_POINTS * (DIM + 4),
    );
}

/// Feature flags with `turbo8_graph_building` on.
fn turbo8_graph_building() -> FeatureFlags {
    FeatureFlags {
        turbo8_graph_building: true,
        ..FeatureFlags::default()
    }
}

#[test]
fn turbo8_graph_building_sends_turbo8_codes() {
    // Encoded as the indexer reads them: 16 bytes of codes plus 4 for Cosine, instead of 64
    // bytes of float32
    check_remote_matches_local(None, None, turbo8_graph_building(), LIVE_POINTS * (DIM + 4));
}

#[test]
fn quantized_vectors_send_their_codes_with_turbo8_graph_building() {
    // Turbo8 graph building doesn't apply to quantized vectors: their binary codes are sent, 16
    // bytes per vector, not Turbo8's 20
    check_remote_matches_local(
        None,
        Some(binary_quantization()),
        turbo8_graph_building(),
        LIVE_POINTS * 16,
    );
}

/// Multivector graphs are always built locally: nothing is submitted, however large.
#[test]
fn multivector_storage_is_built_locally() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(45);
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment_config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Cosine,
                storage_type: VectorStorageType::InRamChunkedMmap,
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
    let (mut segment, _token) = build_segment(dir.path(), &segment_config, None, true).unwrap();
    for n in 0..NUM_VECTORS {
        let vector = random_multi_vector(&mut rng, DIM, 3);
        segment
            .upsert_point(
                n as SeqNumberType,
                n.into(),
                only_default_multi_vector(&vector),
            )
            .unwrap();
    }

    let indexer = Arc::new(LoopbackIndexer::new(
        config(OnFailure::Local, Duration::from_secs(10)),
        vec![LoopbackBehavior::Build],
    ));
    let (_hnsw_dir, index) =
        build_with(&indexer, &segment, &AtomicBool::new(false), &mut rng).unwrap();

    assert_eq!(indexer.submissions.load(Ordering::SeqCst), 0);
    assert_eq!(index.indexed_vector_count(), NUM_VECTORS as usize);
}

fn probe_free(budget: &ResourceBudget) -> usize {
    (0..=64)
        .rev()
        .find(|&k| budget.has_budget_exact(k, 0))
        .unwrap()
}

fn probe_run(
    name: &str,
    config: RemoteIndexingConfig,
    behaviors: Vec<LoopbackBehavior>,
    stop_after: Option<Duration>,
    contended: bool,
) {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(9);
    let (_dir, segment) = segment(&mut rng);
    let stopped = AtomicBool::new(false);
    let budget = ResourceBudget::new(8, 8);
    let mut permit = budget.try_acquire(4, 0).unwrap();
    let other = contended.then(|| budget.try_acquire(4, 0).unwrap());
    let start_free = probe_free(&budget);

    let indexer = Arc::new(LoopbackIndexer::new(config, behaviors));
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    let done = AtomicBool::new(false);
    let watching = std::sync::Barrier::new(2);
    let (min_free, max_free, ok) = std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            watching.wait();
            let (mut min_free, mut max_free) = (usize::MAX, 0);
            while !done.load(Ordering::Relaxed) {
                let free = probe_free(&budget);
                min_free = min_free.min(free);
                max_free = max_free.max(free);
                std::thread::yield_now();
            }
            (min_free, max_free)
        });
        if let Some(after) = stop_after {
            let stopped = &stopped;
            scope.spawn(move || {
                std::thread::sleep(after);
                stopped.store(true, Ordering::Relaxed);
            });
        }
        watching.wait();
        let result = with_thread_remote_indexer(dyn_indexer, || {
            build_healing(
                &segment,
                &mut permit,
                &stopped,
                &mut rng,
                16,
                None,
                &[],
                turbo8_graph_building(),
            )
        });
        done.store(true, Ordering::Relaxed);
        let (min_free, max_free) = watcher.join().unwrap();
        (min_free, max_free, result.is_ok())
    });
    let end_free = probe_free(&budget);
    eprintln!(
        "PROBE {name}: contended={contended} ok={ok} permit=({},{}) start_free={start_free} min_free={min_free} max_free={max_free} end_free={end_free} submissions={}",
        permit.num_cpus,
        permit.full_cpus(),
        indexer.submissions.load(Ordering::SeqCst),
    );
    drop(permit);
    drop(other);
    // Late indexer threads may still hold a state: give them a moment
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while probe_free(&budget) != 8 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    eprintln!("PROBE {name}: after drop free={}", probe_free(&budget));
    assert_eq!(probe_free(&budget), 8, "leak in {name}");
}

#[test]
fn probe_turbo8_budget_end_to_end() {
    for contended in [false, true] {
        probe_run(
            "build",
            config(OnFailure::Local, Duration::from_secs(10)),
            vec![LoopbackBehavior::Build],
            None,
            contended,
        );
        probe_run(
            "fail",
            config(OnFailure::Local, Duration::from_secs(10)),
            vec![LoopbackBehavior::Fail],
            None,
            contended,
        );
        probe_run(
            "corrupt",
            config(OnFailure::Local, Duration::from_secs(10)),
            vec![LoopbackBehavior::Corrupt],
            None,
            contended,
        );
        probe_run(
            "ignore",
            config(OnFailure::Local, Duration::from_millis(300)),
            vec![LoopbackBehavior::Ignore],
            None,
            contended,
        );
        probe_run(
            "retry",
            config(OnFailure::Retry, Duration::from_secs(10)),
            vec![LoopbackBehavior::Fail, LoopbackBehavior::Build],
            None,
            contended,
        );
        probe_run(
            "stall+stop",
            config(OnFailure::Local, Duration::from_secs(10)),
            vec![LoopbackBehavior::Stall],
            Some(Duration::from_millis(700)),
            contended,
        );
    }
}
