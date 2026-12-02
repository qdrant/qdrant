//! Builds through `HNSWIndex::build` with `hnsw_config.build_datatype` set.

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

use super::test_pipnn_build::{
    ANY_SIZE, DIM, NEVER, POINTS, graph_links, make_segment, make_segment_of, recall,
};
use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::DEFAULT_VECTOR_NAME;
use crate::entry::entry_point::NonAppendableSegmentEntry as _;
use crate::index::VectorIndexEnum;
use crate::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs, with_pipnn_min_points};
use crate::segment::Segment;
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    Distance, HnswBuildDatatype, HnswConfig, HnswGlobalConfig, Memory, QuantizationConfig,
    ScalarQuantization, ScalarQuantizationConfig, ScalarType, SeqNumberType,
};
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};

type SharedQuantized = Arc<AtomicRefCell<Option<QuantizedVectors>>>;

/// Builds the index of `segment` at `<parent>/index` on 4 threads with seed 1, PiPNN's minimum
/// size at `min_points`, and returns the parent directory with the result.
fn build(
    segment: &Segment,
    quantized: &SharedQuantized,
    build_datatype: Option<HnswBuildDatatype>,
    min_points: usize,
    stopped: &AtomicBool,
) -> (TempDir, OperationResult<HNSWIndex>) {
    build_with(
        segment,
        quantized,
        build_datatype,
        min_points,
        stopped,
        &[],
        4,
    )
}

/// As [`build`], on `threads` threads, healing one of `old_indices` if one qualifies.
fn build_with(
    segment: &Segment,
    quantized: &SharedQuantized,
    build_datatype: Option<HnswBuildDatatype>,
    min_points: usize,
    stopped: &AtomicBool,
    old_indices: &[Arc<AtomicRefCell<VectorIndexEnum>>],
    threads: usize,
) -> (TempDir, OperationResult<HNSWIndex>) {
    let parent = Builder::new().prefix("build_datatype").tempdir().unwrap();
    let path = parent.path().join("index");
    let hnsw_config = HnswConfig {
        build_datatype,
        m: 16,
        ef_construct: Some(100),
        // In KB: about 160 vectors of dimension 16, so that searches use the graph
        full_scan_threshold: 10,
        max_indexing_threads: threads,
        on_disk: Some(false),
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
                permit: Arc::new(ResourcePermit::dummy(threads as u32)),
                old_indices,
                gpu_device: None,
                rng: &mut rng,
                stopped,
                hnsw_global_config: &HnswGlobalConfig::default(),
                feature_flags: FeatureFlags::default(),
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

/// The graph is built from the build datatype (PiPNN is deterministic, so its graph differs
/// from the float32 one), searches as well, and nothing temporary is left.
#[rstest]
fn builds_from_build_datatype(
    #[values(HnswBuildDatatype::Turbo8, HnswBuildDatatype::Int8)] build_datatype: HnswBuildDatatype,
    #[values(ANY_SIZE, NEVER)] min_points: usize,
) {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), Distance::Cosine, 42);
    let no_stop = AtomicBool::new(false);
    let none = SharedQuantized::default();

    let (_float32_parent, float32) = build(
        &segment,
        &none,
        Some(HnswBuildDatatype::Float32),
        min_points,
        &no_stop,
    );
    let float32 = float32.unwrap();
    let (parent, index) = build(&segment, &none, Some(build_datatype), min_points, &no_stop);
    let index = index.unwrap();

    assert!(only_index_left(&parent));
    let (float32_recall, index_recall) = (recall(&float32, 7), recall(&index, 7));
    assert!(
        index_recall >= float32_recall - 0.05,
        "{build_datatype:?} recall {index_recall}, float32 {float32_recall}",
    );
    if min_points == ANY_SIZE {
        assert!(
            graph_links(&index) != graph_links(&float32),
            "{build_datatype:?} built the float32 graph",
        );
    }
}

/// With quantization the build scores the quantized vectors as without the setting: the same
/// PiPNN graph.
#[test]
fn ignored_with_quantization() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), Distance::Cosine, 42);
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

    let (parent, turbo8) = build(
        &segment,
        &quantized,
        Some(HnswBuildDatatype::Turbo8),
        ANY_SIZE,
        &no_stop,
    );
    let (_float32_parent, float32) = build(&segment, &quantized, None, ANY_SIZE, &no_stop);
    assert!(only_index_left(&parent));
    assert!(graph_links(&turbo8.unwrap()) == graph_links(&float32.unwrap()));
}

/// Healing builds from the segment's own vectors: it keeps most of an old graph, and must not
/// encode every vector for the points it inserts. On one thread healing is deterministic, so
/// the graph healed with `turbo8` is the float32 one.
#[test]
fn healing_ignores_build_datatype() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    // The old graph has the first 5/6 of the points; healing inserts the rest
    let old_segment = make_segment_of(
        &dir.path().join("old"),
        Distance::Cosine,
        42,
        POINTS * 5 / 6,
    );
    let segment = make_segment(&dir.path().join("new"), Distance::Cosine, 42);
    let none = SharedQuantized::default();
    let no_stop = AtomicBool::new(false);
    let (_old_parent, old) = build(&old_segment, &none, None, NEVER, &no_stop);
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(
        old.unwrap(),
    )))];

    let heal = |build_datatype| {
        let (_parent, index) = build_with(
            &segment,
            &none,
            Some(build_datatype),
            NEVER,
            &no_stop,
            &old_indices,
            1,
        );
        graph_links(&index.unwrap())
    };
    assert!(heal(HnswBuildDatatype::Turbo8) == heal(HnswBuildDatatype::Float32));
}

/// Deleted points get no links and nobody links to them.
#[test]
fn deleted_points_unlinked_with_build_datatype() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = make_segment(dir.path(), Distance::Cosine, 42);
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
        Some(HnswBuildDatatype::Turbo8),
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
fn empty_segment_with_build_datatype() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = build_simple_segment(dir.path(), DIM, Distance::Cosine).unwrap();
    let (parent, index) = build(
        &segment,
        &SharedQuantized::default(),
        Some(HnswBuildDatatype::Turbo8),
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
    let segment = make_segment(dir.path(), Distance::Cosine, 42);
    let (parent, index) = build(
        &segment,
        &SharedQuantized::default(),
        Some(HnswBuildDatatype::Turbo8),
        ANY_SIZE,
        &AtomicBool::new(true),
    );
    assert!(index.is_err(), "a stopped build must fail");
    assert!(only_index_left(&parent));
}
