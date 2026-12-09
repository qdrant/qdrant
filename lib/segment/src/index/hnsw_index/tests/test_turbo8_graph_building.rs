//! Builds through `HNSWIndex::build` with the `turbo8_graph_building` feature flag.

// Deprecated storage placement params (`on_disk`, `always_ram`) are still part of the configs
#![allow(deprecated)]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::PointOffsetType;
use rand::SeedableRng as _;
use rand::rngs::StdRng;
use rstest::rstest;
use tempfile::{Builder, TempDir};

use super::test_pipnn_build::{ANY_SIZE, NEVER, POINTS, graph_links, make_segment_dim, recall_dim};
use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::DEFAULT_VECTOR_NAME;
use crate::entry::entry_point::NonAppendableSegmentEntry as _;
use crate::index::VectorIndexEnum;
use crate::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs, with_pipnn_min_points};
use crate::segment::Segment;
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    Distance, HnswConfig, HnswGlobalConfig, IndexingEffort, Memory, QuantizationConfig,
    ScalarQuantization, ScalarQuantizationConfig, ScalarType, SeqNumberType,
};
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};

/// The fewest dimensions Turbo8 applies to.
const DIM: usize = 301;

type SharedQuantized = Arc<AtomicRefCell<Option<QuantizedVectors>>>;

/// Feature flags with `turbo8_graph_building` on.
fn turbo8() -> FeatureFlags {
    FeatureFlags {
        turbo8_graph_building: true,
        ..FeatureFlags::default()
    }
}

/// Builds the index of `segment` at `<parent>/index` on 4 threads with seed 1, PiPNN's minimum
/// size at `min_points`, and returns the parent directory with the result.
fn build(
    segment: &Segment,
    quantized: &SharedQuantized,
    feature_flags: FeatureFlags,
    min_points: usize,
    stopped: &AtomicBool,
) -> (TempDir, OperationResult<HNSWIndex>) {
    build_with(
        segment,
        quantized,
        feature_flags,
        min_points,
        stopped,
        &[],
        4,
        None,
    )
}

/// As [`build`], on `threads` threads, healing one of `old_indices` if one qualifies, with
/// `indexing_effort`.
#[expect(clippy::too_many_arguments)]
fn build_with(
    segment: &Segment,
    quantized: &SharedQuantized,
    feature_flags: FeatureFlags,
    min_points: usize,
    stopped: &AtomicBool,
    old_indices: &[Arc<AtomicRefCell<VectorIndexEnum>>],
    threads: usize,
    indexing_effort: Option<IndexingEffort>,
) -> (TempDir, OperationResult<HNSWIndex>) {
    let parent = Builder::new().prefix("turbo8_build").tempdir().unwrap();
    let path = parent.path().join("index");
    let hnsw_config = HnswConfig {
        m: 16,
        ef_construct: Some(100),
        // In KB: about 8 vectors of dimension 301, so that searches use the graph
        full_scan_threshold: 10,
        max_indexing_threads: threads,
        on_disk: Some(false),
        indexing_effort,
        ..HnswConfig::default()
    };
    let mut rng = StdRng::seed_from_u64(1);
    let index = with_pipnn_min_points(min_points, || {
        HNSWIndex::build(
            HnswIndexOpenArgs {
                path: &path,
                id_tracker: segment.id_tracker.clone(),
                vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
                    .vector_storage
                    .clone(),
                quantized_vectors: quantized.clone(),
                payload_index: segment.payload_index.clone(),
                hnsw_config,
            },
            VectorIndexBuildArgs {
                permit: &mut ResourcePermit::dummy(threads as u32),
                old_indices,
                gpu_device: None,
                rng: &mut rng,
                stopped,
                hnsw_global_config: &HnswGlobalConfig::default(),
                feature_flags,
                inline_vectors: false,
                progress: ProgressTracker::new_for_test(),
            },
        )
    });
    (parent, index)
}

/// Nothing but the index directory is left next to the index: no temporary build vectors.
fn only_index_left(parent: &TempDir) -> bool {
    fs_err::read_dir(parent.path())
        .unwrap()
        .all(|entry| entry.unwrap().file_name() == "index")
}

/// The graph is built from the Turbo8 copy (PiPNN is deterministic, so its graph differs from
/// the float32 one), searches as well, and nothing temporary is left.
#[rstest]
fn builds_from_turbo8(#[values(ANY_SIZE, NEVER)] min_points: usize) {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM);
    let no_stop = AtomicBool::new(false);
    let none = SharedQuantized::default();

    let (_float32_parent, float32) = build(
        &segment,
        &none,
        FeatureFlags::default(),
        min_points,
        &no_stop,
    );
    let float32 = float32.unwrap();
    let (parent, index) = build(&segment, &none, turbo8(), min_points, &no_stop);
    let index = index.unwrap();

    assert!(only_index_left(&parent));
    let (float32_recall, index_recall) = (recall_dim(&float32, DIM, 7), recall_dim(&index, DIM, 7));
    assert!(
        index_recall >= float32_recall - 0.05,
        "Turbo8 recall {index_recall}, float32 {float32_recall}",
    );
    if min_points == ANY_SIZE {
        assert!(
            graph_links(&index) != graph_links(&float32),
            "Turbo8 built the float32 graph",
        );
    }
}

/// At 300 dimensions the flag builds from float32: the same graph as without it.
#[test]
fn float32_at_300_dims() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM - 1);
    let no_stop = AtomicBool::new(false);
    let none = SharedQuantized::default();

    let (_float32_parent, float32) =
        build(&segment, &none, FeatureFlags::default(), ANY_SIZE, &no_stop);
    let (_parent, with_flag) = build(&segment, &none, turbo8(), ANY_SIZE, &no_stop);
    assert!(graph_links(&with_flag.unwrap()) == graph_links(&float32.unwrap()));
}

/// `low` and `medium` effort build from Turbo8, `high` and `xhigh` from float32.
#[rstest]
fn effort_selects_turbo8(
    #[values(IndexingEffort::Low, IndexingEffort::High, IndexingEffort::XHigh)]
    effort: IndexingEffort,
) {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM);
    let no_stop = AtomicBool::new(false);
    let none = SharedQuantized::default();

    let links = |feature_flags| {
        let (_parent, index) = build_with(
            &segment,
            &none,
            feature_flags,
            ANY_SIZE,
            &no_stop,
            &[],
            4,
            Some(effort),
        );
        graph_links(&index.unwrap())
    };
    assert_eq!(
        links(turbo8()) != links(FeatureFlags::default()),
        effort == IndexingEffort::Low,
    );
}

/// With quantization the build scores the quantized vectors as without the flag: the same PiPNN
/// graph.
#[test]
fn ignored_with_quantization() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM);
    let no_stop = AtomicBool::new(false);

    let quantized_dir = Builder::new().prefix("quantized").tempdir().unwrap();
    let config = QuantizationConfig::Scalar(ScalarQuantization {
        scalar: ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: None,
            always_ram: None,
            memory: Some(Memory::Pinned),
        },
    });
    let quantized = QuantizedVectors::create(
        &segment.vector_data[DEFAULT_VECTOR_NAME]
            .vector_storage
            .borrow(),
        &config,
        QuantizedVectorsStorageType::Immutable,
        quantized_dir.path(),
        4,
        &no_stop,
    )
    .unwrap();
    let quantized = SharedQuantized::new(AtomicRefCell::new(Some(quantized)));

    let (parent, with_turbo8) = build(&segment, &quantized, turbo8(), ANY_SIZE, &no_stop);
    let (_float32_parent, float32) = build(
        &segment,
        &quantized,
        FeatureFlags::default(),
        ANY_SIZE,
        &no_stop,
    );
    assert!(only_index_left(&parent));
    assert!(graph_links(&with_turbo8.unwrap()) == graph_links(&float32.unwrap()));
}

/// Healing builds from the segment's own vectors: it keeps most of an old graph, and must not
/// encode every vector for the points it inserts. On one thread healing is deterministic, so
/// the graph healed with the flag on is the float32 one.
#[test]
fn healing_ignores_turbo8() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    // The old graph has the first 5/6 of the points; healing inserts the rest
    let old_segment = make_segment_dim(
        &dir.path().join("old"),
        Distance::Cosine,
        42,
        POINTS * 5 / 6,
        DIM,
    );
    let segment = make_segment_dim(&dir.path().join("new"), Distance::Cosine, 42, POINTS, DIM);
    let none = SharedQuantized::default();
    let no_stop = AtomicBool::new(false);
    let (_old_parent, old) = build(
        &old_segment,
        &none,
        FeatureFlags::default(),
        NEVER,
        &no_stop,
    );
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(
        old.unwrap(),
    )))];

    let heal = |feature_flags| {
        let (_parent, index) = build_with(
            &segment,
            &none,
            feature_flags,
            NEVER,
            &no_stop,
            &old_indices,
            1,
            None,
        );
        graph_links(&index.unwrap())
    };
    assert!(heal(turbo8()) == heal(FeatureFlags::default()));
}

/// Deleted points get no links and nobody links to them.
#[test]
fn deleted_points_unlinked_with_turbo8() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM);
    let deleted_ids = 0..300;
    let deleted: Vec<PointOffsetType> = deleted_ids
        .clone()
        .map(|id| segment.get_internal_id(id.into()).unwrap())
        .collect();
    for id in deleted_ids {
        segment
            .delete_point(10_000 as SeqNumberType, id.into())
            .unwrap();
    }

    let (_parent, index) = build(
        &segment,
        &SharedQuantized::default(),
        turbo8(),
        ANY_SIZE,
        &AtomicBool::new(false),
    );
    let index = index.unwrap();
    let graph = index.graph();
    for point in 0..graph.links.num_points() as PointOffsetType {
        let links: Vec<_> = graph.links.links(point, 0).collect();
        if deleted.contains(&point) {
            assert!(links.is_empty(), "deleted point {point} has links");
        }
        for link in links {
            assert!(!deleted.contains(&link), "{point} links to deleted {link}");
        }
    }
}

#[test]
fn empty_segment_with_turbo8() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = build_simple_segment(dir.path(), DIM, Distance::Cosine).unwrap();
    let (parent, index) = build(
        &segment,
        &SharedQuantized::default(),
        turbo8(),
        NEVER,
        &AtomicBool::new(false),
    );
    index.unwrap();
    assert!(only_index_left(&parent));
}

#[test]
fn stopped_build_leaves_no_build_vectors() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM);
    let (parent, index) = build(
        &segment,
        &SharedQuantized::default(),
        turbo8(),
        ANY_SIZE,
        &AtomicBool::new(true),
    );
    assert!(index.is_err(), "a stopped build must fail");
    assert!(only_index_left(&parent));
}

/// A remote build that gives up falls back to a local build from the Turbo8 copy: the graph of
/// a local build with the flag, on one thread, by HNSW and by PiPNN (which takes its scorer from
/// the vectors when it is created). The copy is deleted afterwards.
#[cfg(feature = "remote-indexing")]
#[rstest]
fn remote_fallback_builds_from_turbo8(#[values(ANY_SIZE, NEVER)] min_points: usize) {
    use std::time::Duration;

    use crate::index::hnsw_index::remote::loopback::{LoopbackBehavior, LoopbackIndexer};
    use crate::index::hnsw_index::remote::{
        OnFailure, RemoteIndexer, RemoteIndexingConfig, with_thread_remote_indexer,
    };

    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment_dim(dir.path(), Distance::Cosine, 42, POINTS, DIM);
    let none = SharedQuantized::default();
    let no_stop = AtomicBool::new(false);
    let build = || {
        let (parent, index) = build_with(
            &segment,
            &none,
            turbo8(),
            min_points,
            &no_stop,
            &[],
            1,
            None,
        );
        (parent, graph_links(&index.unwrap()))
    };
    let (_local_parent, local) = build();

    // Fetches the task, then reports a failure: the build goes local right away
    let indexer = Arc::new(LoopbackIndexer::new(
        RemoteIndexingConfig {
            min_index_size_bytes: 0,
            min_healing_coverage: 0.5,
            heartbeat_timeout: Duration::from_secs(10),
            queue_timeout: Duration::from_secs(10),
            on_failure: OnFailure::Local,
            max_retries: 0,
            max_block_wait: Duration::from_secs(10),
        },
        vec![LoopbackBehavior::Fail],
    ));
    let dyn_indexer: Arc<dyn RemoteIndexer> = Arc::new(indexer.clone());
    let (parent, fallback) = with_thread_remote_indexer(dyn_indexer, build);
    assert_eq!(
        indexer
            .submissions
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(fallback == local);
    assert!(only_index_left(&parent));
}
