//! Builds through `HNSWIndex::build` with PiPNN selected for the main graph.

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
use common::progress_tracker::{ProgressTree, new_progress_tracker};
use common::types::PointOffsetType;
use rand::SeedableRng as _;
use rand::rngs::StdRng;
use rand::seq::SliceRandom as _;
use rstest::rstest;
use tempfile::Builder;

use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use crate::entry::entry_point::{NonAppendableSegmentEntry as _, SegmentEntry};
use crate::fixtures::index_fixtures::random_vector;
use crate::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs, with_pipnn_min_points};
use crate::index::{PayloadIndex as _, VectorIndexEnum, VectorIndexRead as _};
use crate::json_path::JsonPath;
use crate::payload_json;
use crate::segment::Segment;
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    Condition, Distance, FieldCondition, Filter, HnswConfig, HnswGlobalConfig, IndexingAlgorithm,
    IndexingEffort, Match, PayloadSchemaType, SearchParams, SeqNumberType, ValueVariants,
};

const DIM: usize = 16;
/// Enough for several PiPNN leaves of 256–1024 points.
const POINTS: usize = 3_000;
const M: usize = 16;

/// PiPNN counts each point of level 0 once per phase, of which there are 3, HNSW once.
const PIPNN_UNITS_PER_POINT: u64 = 3;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Method {
    Pipnn,
    Hnsw,
}

/// PiPNN's minimum size for a build that selects PiPNN for any main graph.
const ANY_SIZE: usize = 0;
/// PiPNN's minimum size for a build that keeps HNSW.
const NEVER: usize = usize::MAX;

fn make_segment(path: &Path, distance: Distance, seed: u64) -> Segment {
    make_segment_of(path, distance, seed, POINTS)
}

fn make_segment_of(path: &Path, distance: Distance, seed: u64, points: usize) -> Segment {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut segment = build_simple_segment(path, DIM, distance).unwrap();
    for n in 0..points as u64 {
        let vector = random_vector(&mut rng, DIM);
        segment
            .upsert_point(n as SeqNumberType, n.into(), only_default_vector(&vector))
            .unwrap();
    }
    segment
}

/// Builds the index of `segment` with PiPNN's minimum size at `min_points`, on `threads`
/// threads, and returns it with the progress of its main graph.
fn build_index(
    segment: &Segment,
    path: &Path,
    min_points: usize,
    threads: u32,
    seed: u64,
) -> (HNSWIndex, ProgressTree) {
    let (index, progress) = build_index_from(segment, path, min_points, threads, seed, &[]);
    let main_graph = find_progress(&progress, "main_graph")
        .expect("main graph progress")
        .clone();
    (index, main_graph)
}

/// As [`build_index`], healing one of `old_indices` if one qualifies, and with the progress
/// of the whole build.
fn build_index_from(
    segment: &Segment,
    path: &Path,
    min_points: usize,
    threads: u32,
    seed: u64,
    old_indices: &[Arc<AtomicRefCell<VectorIndexEnum>>],
) -> (HNSWIndex, ProgressTree) {
    build_index_with(
        segment,
        path,
        min_points,
        threads,
        seed,
        old_indices,
        None,
        None,
    )
}

/// As [`build_index_from`], with the indexing algorithm and effort of the HNSW config.
#[expect(clippy::too_many_arguments)]
fn build_index_with(
    segment: &Segment,
    path: &Path,
    min_points: usize,
    threads: u32,
    seed: u64,
    old_indices: &[Arc<AtomicRefCell<VectorIndexEnum>>],
    indexing_algorithm: Option<IndexingAlgorithm>,
    indexing_effort: Option<IndexingEffort>,
) -> (HNSWIndex, ProgressTree) {
    let open_args = open_args(segment, path, threads, indexing_algorithm, indexing_effort);
    let (progress_view, progress) = new_progress_tracker();
    let mut rng = StdRng::seed_from_u64(seed);
    let index = with_pipnn_min_points(min_points, || {
        HNSWIndex::build(
            open_args,
            VectorIndexBuildArgs {
                permit: &mut ResourcePermit::dummy(threads),
                old_indices,
                gpu_device: None,
                rng: &mut rng,
                stopped: &AtomicBool::new(false),
                hnsw_global_config: &HnswGlobalConfig::default(),
                feature_flags: FeatureFlags {
                    incremental_hnsw_building: true,
                    ..FeatureFlags::default()
                },
                inline_vectors: false,
                progress,
            },
        )
        .unwrap()
    });
    (index, progress_view.snapshot("index"))
}

/// The index of `segment` at `path`, to build or to open.
fn open_args<'a>(
    segment: &Segment,
    path: &'a Path,
    threads: u32,
    indexing_algorithm: Option<IndexingAlgorithm>,
    indexing_effort: Option<IndexingEffort>,
) -> HnswIndexOpenArgs<'a> {
    let hnsw_config = HnswConfig {
        memory: None,
        m: M,
        ef_construct: Some(100),
        // In KB: about 160 vectors of dimension 16, so that searches use the graph
        full_scan_threshold: 10,
        max_indexing_threads: threads as usize,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm,
        indexing_effort,
    };
    HnswIndexOpenArgs {
        path,
        id_tracker: segment.id_tracker.clone(),
        vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
            .vector_storage
            .clone(),
        quantized_vectors: Default::default(),
        payload_index: segment.payload_index.clone(),
        hnsw_config,
    }
}

fn find_progress<'a>(tree: &'a ProgressTree, name: &str) -> Option<&'a ProgressTree> {
    if tree.name == name {
        return Some(tree);
    }
    tree.children
        .iter()
        .find_map(|child| find_progress(child, name))
}

/// Which method built the main graph, from its progress: PiPNN counts points per phase, HNSW
/// points.
fn method_of(main_graph: &ProgressTree, points: usize) -> Method {
    let total = main_graph.total.expect("main graph total");
    assert_eq!(main_graph.done, Some(total), "main graph ends at its total");
    if total >= PIPNN_UNITS_PER_POINT * points as u64 {
        Method::Pipnn
    } else {
        assert_eq!(total, points as u64);
        Method::Hnsw
    }
}

/// Share of the exact top 10 that a search at ef 64 finds.
fn recall(index: &HNSWIndex, seed: u64) -> f64 {
    filtered_recall(index, None, seed)
}

/// Share of the exact top 10 within `filter` that a search at ef 64 finds.
fn filtered_recall(index: &HNSWIndex, filter: Option<&Filter>, seed: u64) -> f64 {
    let mut rng = StdRng::seed_from_u64(seed);
    let queries = 100;
    let top = 10;
    let mut found = 0;
    for _ in 0..queries {
        let query = QueryVector::Nearest(random_vector(&mut rng, DIM).into());
        let search = |params: SearchParams| {
            index
                .search(&[&query], filter, top, Some(&params), &Default::default())
                .unwrap()
                .remove(0)
                .into_iter()
                .map(|scored| scored.idx)
                .collect::<HashSet<_>>()
        };
        let exact = search(SearchParams {
            exact: true,
            ..Default::default()
        });
        let graph = search(SearchParams {
            hnsw_ef: Some(64),
            ..Default::default()
        });
        found += exact.intersection(&graph).count();
    }
    found as f64 / (queries * top) as f64
}

#[rstest]
fn builds_and_searches(
    #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
) {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), distance, 42);

    let pipnn_dir = Builder::new().prefix("pipnn_dir").tempdir().unwrap();
    let (pipnn, main_graph) = build_index(&segment, pipnn_dir.path(), ANY_SIZE, 4, 1);
    assert_eq!(method_of(&main_graph, POINTS), Method::Pipnn);
    for point in 0..POINTS as PointOffsetType {
        assert!(
            pipnn.graph().links.links(point, 0).next().is_some(),
            "point {point} has no level 0 links",
        );
    }

    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let (hnsw, main_graph) = build_index(&segment, hnsw_dir.path(), NEVER, 4, 1);
    assert_eq!(method_of(&main_graph, POINTS), Method::Hnsw);

    let pipnn_recall = recall(&pipnn, 7);
    let hnsw_recall = recall(&hnsw, 7);
    assert!(
        pipnn_recall >= hnsw_recall - 0.05,
        "PiPNN recall {pipnn_recall}, HNSW {hnsw_recall}",
    );
}

/// Below its minimum size, PiPNN refuses and HNSW builds the main graph.
#[test]
fn small_segments_stay_on_hnsw() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let points = 500;
    let segment = make_segment_of(dir.path(), Distance::Cosine, 42, points);
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let (_, main_graph) = build_index(&segment, hnsw_dir.path(), points + 1, 4, 1);
    assert_eq!(method_of(&main_graph, points), Method::Hnsw);
}

/// The `hnsw` algorithm keeps HNSW for a main graph that PiPNN would build.
#[test]
fn hnsw_algorithm_keeps_hnsw() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), Distance::Cosine, 42);
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let (_, progress) = build_index_with(
        &segment,
        hnsw_dir.path(),
        ANY_SIZE,
        4,
        1,
        &[],
        Some(IndexingAlgorithm::Hnsw),
        None,
    );
    let main_graph = find_progress(&progress, "main_graph").expect("main graph progress");
    assert_eq!(method_of(main_graph, POINTS), Method::Hnsw);
}

/// Each effort reaches the PiPNN build: the same seed builds different graphs, and a higher
/// effort doesn't lose recall.
#[test]
fn effort_changes_pipnn_graph() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), Distance::Cosine, 42);

    let builds: Vec<_> = [
        IndexingEffort::Low,
        IndexingEffort::Medium,
        IndexingEffort::High,
        IndexingEffort::XHigh,
    ]
    .into_iter()
    .map(|effort| {
        let index_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
        let (index, progress) = build_index_with(
            &segment,
            index_dir.path(),
            ANY_SIZE,
            4,
            1,
            &[],
            None,
            Some(effort),
        );
        let main_graph = find_progress(&progress, "main_graph").expect("main graph progress");
        assert_eq!(method_of(main_graph, POINTS), Method::Pipnn);
        (graph_links(&index), recall(&index, 7))
    })
    .collect();

    for pair in builds.windows(2) {
        let [(lower_links, lower_recall), (higher_links, higher_recall)] = pair else {
            unreachable!()
        };
        assert!(lower_links != higher_links, "efforts built the same graph");
        assert!(
            *higher_recall >= lower_recall - 0.01,
            "recall {higher_recall} with more effort, {lower_recall} with less",
        );
    }
}

/// The same seed builds the same graph on any number of threads, entry points included.
#[test]
fn deterministic_across_threads() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), Distance::Cosine, 42);

    let graphs: Vec<_> = [1, 4]
        .into_iter()
        .map(|threads| {
            let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
            let (index, main_graph) = build_index(&segment, hnsw_dir.path(), ANY_SIZE, threads, 3);
            assert_eq!(method_of(&main_graph, POINTS), Method::Pipnn);
            graph_links(&index)
        })
        .collect();
    assert!(
        graphs[0] == graphs[1],
        "the graph depends on the thread count"
    );
}

/// Links of every point on every level, and the main entry point.
fn graph_links(
    index: &HNSWIndex,
) -> (
    Vec<Vec<Vec<PointOffsetType>>>,
    Option<crate::index::hnsw_index::entry_points::EntryPoint>,
) {
    let graph = index.graph();
    let links = (0..graph.links.num_points() as PointOffsetType)
        .map(|point| {
            (0..=graph.links.point_level(point))
                .map(|level| graph.links.links(point, level).collect())
                .collect()
        })
        .collect();
    (links, graph.entry_points.get_entry_point(|_| true))
}

/// Deleted points and points without a vector get no links and aren't linked to.
#[test]
fn deleted_points_unlinked() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = make_segment(dir.path(), Distance::Cosine, 42);

    let mut rng = StdRng::seed_from_u64(5);
    let mut ids: Vec<u64> = (0..POINTS as u64).collect();
    ids.shuffle(&mut rng);
    let (deleted, rest) = ids.split_at(POINTS / 10);
    let without_vector = &rest[..POINTS / 20];
    let removed: HashSet<PointOffsetType> = deleted
        .iter()
        .chain(without_vector)
        .map(|&id| segment.get_internal_id(id.into()).unwrap())
        .collect();
    let op = POINTS as SeqNumberType;
    for &id in deleted {
        segment.delete_point(op, id.into()).unwrap();
    }
    for &id in without_vector {
        segment
            .delete_vector(op, id.into(), DEFAULT_VECTOR_NAME)
            .unwrap();
    }

    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let (index, main_graph) = build_index(&segment, hnsw_dir.path(), ANY_SIZE, 4, 1);
    let live = POINTS - removed.len();
    assert_eq!(method_of(&main_graph, live), Method::Pipnn);

    let graph = index.graph();
    for point in 0..graph.links.num_points() as PointOffsetType {
        for level in 0..=graph.links.point_level(point) {
            let links: Vec<_> = graph.links.links(point, level).collect();
            if removed.contains(&point) {
                assert!(links.is_empty(), "removed point {point} has links");
            }
            for link in links {
                assert!(!removed.contains(&link), "{point} links to removed {link}");
            }
        }
    }
}

/// A PiPNN graph is healed like any other, if it lost few points: after deleting a twentieth of
/// the points, the next build heals it instead of building a new one, and keeps its recall.
/// After deleting a fifth, it builds a new one with PiPNN: replacing the links to that many
/// points takes longer.
#[rstest]
#[case::a_twentieth_deleted(20, true)]
#[case::a_fifth_deleted(5, false)]
fn heals_a_pipnn_graph_that_lost_few_points(#[case] delete_every: usize, #[case] heals: bool) {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = make_segment(dir.path(), Distance::Cosine, 42);

    let pipnn_dir = Builder::new().prefix("pipnn_dir").tempdir().unwrap();
    let (pipnn, main_graph) = build_index(&segment, pipnn_dir.path(), ANY_SIZE, 4, 1);
    assert_eq!(method_of(&main_graph, POINTS), Method::Pipnn);
    let pipnn_recall = recall(&pipnn, 7);

    for id in (0..POINTS as u64).step_by(delete_every) {
        segment
            .delete_point(POINTS as SeqNumberType, id.into())
            .unwrap();
    }
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(pipnn)))];
    let next_dir = Builder::new().prefix("next_dir").tempdir().unwrap();
    let (next, progress) =
        build_index_from(&segment, next_dir.path(), ANY_SIZE, 4, 1, &old_indices);
    let remaining = POINTS - POINTS.div_ceil(delete_every);
    assert_eq!(healed(&progress, remaining), heals, "{progress:?}");

    let next_recall = recall(&next, 7);
    assert!(
        next_recall >= pipnn_recall - 0.05,
        "recall {next_recall} after the next build, PiPNN {pipnn_recall}",
    );
}

/// After a merge, an old graph is healed only if it holds most of the points: healing one that
/// lacks many of them takes longer than building a new one with PiPNN. Payload blocks don't
/// change that: PiPNN starts them from the links of the old graph too.
#[rstest]
#[case::half_of_the_points(POINTS / 2, false, false)]
#[case::almost_all_points(POINTS - POINTS / 20, false, true)]
#[case::most_points_with_payload_blocks(POINTS * 3 / 5, true, false)]
#[case::almost_all_points_with_payload_blocks(POINTS - POINTS / 20, true, true)]
fn heals_only_an_old_graph_holding_most_points(
    #[case] old_points: usize,
    #[case] payload_blocks: bool,
    #[case] heals: bool,
) {
    let _scope = ambient::test_guard();
    // The first points of the new segment, as an indexed segment it was merged from
    let old_dir = Builder::new().prefix("old_segment_dir").tempdir().unwrap();
    let mut old_segment = make_segment_of(old_dir.path(), Distance::Cosine, 42, old_points);
    if payload_blocks {
        index_colors(&mut old_segment, old_points);
    }
    let old_hnsw_dir = Builder::new().prefix("old_hnsw_dir").tempdir().unwrap();
    let (old_index, _) = build_index(&old_segment, old_hnsw_dir.path(), ANY_SIZE, 4, 1);
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(
        old_index,
    )))];

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = make_segment(dir.path(), Distance::Cosine, 42);
    if payload_blocks {
        index_colors(&mut segment, POINTS);
    }
    let hnsw_dir = Builder::new().prefix("hnsw_dir").tempdir().unwrap();
    let (index, progress) =
        build_index_from(&segment, hnsw_dir.path(), ANY_SIZE, 4, 1, &old_indices);

    assert_eq!(healed(&progress, POINTS), heals, "{progress:?}");
    assert!(recall(&index, 7) >= 0.9);
}

/// An old graph is healed only if the main graph would be built the same way now, even with the
/// same `ef_construct`, which PiPNN does not read. The segment is the same, so healing would
/// keep the old graph as it is.
#[rstest]
// Unset is the default
#[case::same((None, None), (Some(IndexingAlgorithm::Auto), Some(IndexingEffort::Medium)), None)]
#[case::higher_effort((None, None), (None, Some(IndexingEffort::XHigh)), Some(Method::Pipnn))]
#[case::lower_effort(
    (None, Some(IndexingEffort::High)),
    (None, Some(IndexingEffort::Low)),
    Some(Method::Pipnn)
)]
#[case::pipnn_to_hnsw((None, None), (Some(IndexingAlgorithm::Hnsw), None), Some(Method::Hnsw))]
#[case::hnsw_to_pipnn((Some(IndexingAlgorithm::Hnsw), None), (None, None), Some(Method::Pipnn))]
// The effort changes nothing for HNSW with an explicit `ef_construct`
#[case::hnsw_effort(
    (Some(IndexingAlgorithm::Hnsw), None),
    (Some(IndexingAlgorithm::Hnsw), Some(IndexingEffort::XHigh)),
    None
)]
fn heals_only_a_graph_built_the_same_way(
    #[case] old: (Option<IndexingAlgorithm>, Option<IndexingEffort>),
    #[case] new: (Option<IndexingAlgorithm>, Option<IndexingEffort>),
    // `None` if the old graph is healed
    #[case] rebuilt_with: Option<Method>,
) {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = make_segment(dir.path(), Distance::Cosine, 42);
    let build = |path: &Path, (algorithm, effort), old_indices: &[_]| {
        build_index_with(
            &segment,
            path,
            ANY_SIZE,
            4,
            1,
            old_indices,
            algorithm,
            effort,
        )
    };

    let old_dir = Builder::new().prefix("old_dir").tempdir().unwrap();
    build(old_dir.path(), old, &[]);
    // Opened from disk with the config of its segment, as in an optimization
    let (algorithm, effort) = old;
    let old_index =
        HNSWIndex::open(open_args(&segment, old_dir.path(), 4, algorithm, effort)).unwrap();
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(
        old_index,
    )))];
    let new_dir = Builder::new().prefix("new_dir").tempdir().unwrap();
    let (_, progress) = build(new_dir.path(), new, &old_indices);

    let migrate = find_progress(&progress, "migrate").expect("migrate progress");
    let built_with = migrate.total.is_none().then(|| {
        let main_graph = find_progress(&progress, "main_graph").expect("main graph progress");
        method_of(main_graph, POINTS)
    });
    assert_eq!(built_with, rebuilt_with, "{progress:?}");
}

/// Whether a build of `points` points healed an old graph, from its progress: healing counts
/// the points it heals, and a build that doesn't heal drops the phase unused. Otherwise, PiPNN
/// built the main graph.
fn healed(progress: &ProgressTree, points: usize) -> bool {
    let migrate = find_progress(progress, "migrate").expect("migrate progress");
    let healed = migrate.total.is_some();
    if !healed {
        let main_graph = find_progress(progress, "main_graph").expect("main graph progress");
        assert_eq!(method_of(main_graph, points), Method::Pipnn);
    }
    healed
}

/// Gives the first `points` points of `segment` one of 8 colors, and indexes them: blocks of at
/// least 187 points, above the full scan threshold, for up to [`POINTS`] points.
fn index_colors(segment: &mut Segment, points: usize) {
    for n in 0..points as u64 {
        let payload = payload_json! {"color": format!("c{}", n % 8)};
        segment
            .set_full_payload(n as SeqNumberType, n.into(), &payload)
            .unwrap();
    }
    segment
        .payload_index
        .borrow_mut()
        .set_indexed(&JsonPath::new("color"), PayloadSchemaType::Keyword)
        .unwrap();
}

/// A PiPNN build that replaces an old graph instead of healing it starts the payload blocks
/// from the old links: points the old graph holds keep many more of their old links than in a
/// build without it, and filtered search keeps its recall.
#[test]
fn pipnn_seeds_payload_blocks_from_an_old_graph() {
    let _scope = ambient::test_guard();
    // Lacks 30% of the points: not worth healing
    let old_points = POINTS * 7 / 10;
    let old_dir = Builder::new().prefix("old_segment_dir").tempdir().unwrap();
    let mut old_segment = make_segment_of(old_dir.path(), Distance::Cosine, 42, old_points);
    index_colors(&mut old_segment, old_points);
    let old_hnsw_dir = Builder::new().prefix("old_hnsw_dir").tempdir().unwrap();
    let (old_index, _) = build_index(&old_segment, old_hnsw_dir.path(), ANY_SIZE, 4, 1);
    let (old_links, _) = graph_links(&old_index);
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(
        old_index,
    )))];

    // The old segment's points come first, at the same offsets
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut segment = make_segment(dir.path(), Distance::Cosine, 42);
    index_colors(&mut segment, POINTS);
    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        JsonPath::new("color"),
        Match::from("c3".to_string()),
    )));

    // Share of the level 0 links of the old graph's points that the old graph has too
    let kept_old_links = |index: &HNSWIndex| {
        let (links, _) = graph_links(index);
        let (mut kept, mut total) = (0usize, 0usize);
        for (point, old) in old_links.iter().enumerate().take(old_points) {
            for link in &links[point][0] {
                total += 1;
                kept += usize::from(old[0].contains(link));
            }
        }
        kept as f64 / total as f64
    };

    let seeded_dir = Builder::new().prefix("seeded_dir").tempdir().unwrap();
    let (seeded, progress) =
        build_index_from(&segment, seeded_dir.path(), ANY_SIZE, 4, 1, &old_indices);
    assert!(!healed(&progress, POINTS), "{progress:?}");

    let fresh_dir = Builder::new().prefix("fresh_dir").tempdir().unwrap();
    let (fresh, progress) = build_index_from(&segment, fresh_dir.path(), ANY_SIZE, 4, 1, &[]);
    let main_graph = find_progress(&progress, "main_graph").unwrap();
    assert_eq!(method_of(main_graph, POINTS), Method::Pipnn);

    let (seeded_kept, fresh_kept) = (kept_old_links(&seeded), kept_old_links(&fresh));
    let (seeded_recall, fresh_recall) = (
        filtered_recall(&seeded, Some(&filter), 11),
        filtered_recall(&fresh, Some(&filter), 11),
    );
    println!(
        "old links kept: seeded {seeded_kept:.3}, fresh {fresh_kept:.3}; \
         filtered recall: seeded {seeded_recall:.3}, fresh {fresh_recall:.3}"
    );
    assert!(
        seeded_kept >= fresh_kept + 0.1,
        "old links kept: seeded {seeded_kept}, fresh {fresh_kept}",
    );
    assert!(
        seeded_recall >= fresh_recall - 0.05,
        "filtered recall: seeded {seeded_recall}, fresh {fresh_recall}",
    );
}

/// Payload blocks over a PiPNN main graph: blocks of a keyword and an integer field are built
/// with HNSW, their phases end at their totals, and filtered search keeps its recall.
#[test]
fn payload_blocks_over_pipnn() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    // Fewer points than the other tests: the blocks are what is tested, and HNSW builds
    // them for both main graphs
    let points = 2_500;
    let mut segment = make_segment_of(dir.path(), Distance::Cosine, 42, points);
    // 8 colors of about 312 points and 4 sizes of 625, all above the full scan threshold
    for n in 0..points as u64 {
        let payload = payload_json! {"color": format!("c{}", n % 8), "size": (n % 4) as i64};
        segment
            .set_full_payload(n as SeqNumberType, n.into(), &payload)
            .unwrap();
    }
    for (field, schema) in [
        ("color", PayloadSchemaType::Keyword),
        ("size", PayloadSchemaType::Integer),
    ] {
        segment
            .payload_index
            .borrow_mut()
            .set_indexed(&JsonPath::new(field), schema)
            .unwrap();
    }
    let filters = [
        Filter::new_must(Condition::Field(FieldCondition::new_match(
            JsonPath::new("color"),
            Match::from("c3".to_string()),
        ))),
        Filter::new_must(Condition::Field(FieldCondition::new_match(
            JsonPath::new("size"),
            Match::from(ValueVariants::Integer(1)),
        ))),
    ];

    let mut filtered_recalls = Vec::new();
    for min_points in [ANY_SIZE, NEVER] {
        let index_dir = Builder::new().prefix("index_dir").tempdir().unwrap();
        let (index, progress) = build_index_from(&segment, index_dir.path(), min_points, 4, 1, &[]);
        let main_graph = find_progress(&progress, "main_graph").unwrap();
        let method = method_of(main_graph, points);
        let additional_links = find_progress(&progress, "additional_links").unwrap();
        assert_eq!(additional_links.children.len(), 2, "{additional_links:?}");
        // Without a total: blocks are only counted once they are built
        for field in &additional_links.children {
            assert!(field.finished_at.is_some(), "{field:?}");
        }
        let linked: Vec<_> = additional_links
            .children
            .iter()
            .map(|field| (field.name.clone(), field.done))
            .collect();
        let recalls: Vec<f64> = filters
            .iter()
            .map(|filter| filtered_recall(&index, Some(filter), 11))
            .collect();
        println!("{method:?}: filtered recall {recalls:?}, points linked per field {linked:?}");
        filtered_recalls.push(recalls);
    }
    for (pipnn, hnsw) in std::iter::zip(&filtered_recalls[0], &filtered_recalls[1]) {
        assert!(
            *pipnn >= hnsw - 0.05,
            "filtered recall: PiPNN {pipnn}, HNSW {hnsw}"
        );
    }
}
