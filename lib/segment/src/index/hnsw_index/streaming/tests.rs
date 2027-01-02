use common::ambient;
use common::bitvec::BitVec;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::{MmapFs, UniversalKind, UniversalRead};
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng};
use tempfile::Builder;

use super::*;
use crate::data_types::vectors::VectorElementType;
use crate::fixtures::cold_fs_fixtures::{ColdFile, ColdFs};
use crate::fixtures::index_fixtures::{TestRawScorerProducer, random_vector};
use crate::index::hnsw_index::graph_layers::{SearchAlgorithm, SearchEntry};
use crate::index::hnsw_index::graph_links::{GraphLinksFormat, GraphLinksResidency};
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::index::hnsw_index::tests::{
    SecondHopFixture, assert_over_budget, create_graph_layer_builder_fixture,
    create_over_budget_graph_fixture, create_second_hop_fixture, odd_points_filters,
};
use crate::types::Distance;
use crate::vector_storage::{DEFAULT_STOPPED, RawScorerBuilder};

const DIM: usize = 8;
const TOP: usize = 5;
const EF: usize = 64;
const DISTANCE: Distance = Distance::Cosine;

/// The streaming search finds the exact top on a small graph, from an entry
/// point and from seeds, for windows
/// smaller and larger than the pipeline queue of the backend: local mmap, and
/// a disk cache over a blob store (the cold read-only setup).
#[test]
fn test_streaming_with_vectors_finds_exact_top() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();
    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(1000, 8, DIM, false, true, DISTANCE, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    graph_layers_builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();

    let graph = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();
    check_exact_top(&graph, &vector_holder, &mut rng);

    assert!(is_used_for(ColdFile::kind(), SearchAlgorithm::Hnsw));
    let cold = ColdFs::new(dir.path());
    let graph = GraphLayersBatched::open(&cold.fs, dir.path(), GraphLinksResidency::Cold).unwrap();
    check_exact_top(&graph, &vector_holder, &mut rng);
}

fn check_exact_top<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    vector_holder: &TestRawScorerProducer,
    rng: &mut StdRng,
) {
    let entry = graph.entry_points.get_entry_point(|_| true).unwrap();
    assert!(entry.level > 0, "test needs an upper-level descent");

    for _ in 0..10 {
        let query = random_vector(rng, DIM);
        let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
        let links_scorer = vector_holder.scorer(query.clone());
        let links_scorer_bytes = links_scorer.scorer_bytes().unwrap();
        let base_scorer = vector_holder
            .storage()
            .build_raw_scorer(query.clone().into())
            .unwrap();
        let scorers = GraphWithVectorsScorers {
            links: &links_scorer,
            links_bytes: &links_scorer_bytes,
            base: base_scorer.scorer_bytes().unwrap(),
        };

        let mut reference_top = FixedLengthPriorityQueue::new(TOP);
        for idx in 0..graph.num_points() as PointOffsetType {
            reference_top.push(ScoredPointOffset {
                idx,
                score: base_scorer.score_point(idx).unwrap(),
            });
        }
        let reference = reference_top.into_sorted_vec();

        // Seeds, as `HnswGraph::get_entry_point` makes them from filtered
        // points: a few arbitrary points, scored by the links scorer.
        let seeds = (0..3)
            .map(|_| {
                let idx = rng.random_range(0..graph.num_points() as PointOffsetType);
                let score = links_scorer.score_point(idx).unwrap();
                ScoredPointOffset { idx, score }
            })
            .collect();

        for entry in [SearchEntry::Point(entry), SearchEntry::Seeds(seeds)] {
            for window in [1, 4, 16, 64] {
                let result = search_with_vectors(
                    graph,
                    TOP,
                    EF,
                    SearchAlgorithm::Hnsw,
                    scorers,
                    &entry,
                    window,
                    &DEFAULT_STOPPED,
                )
                .unwrap();
                assert_eq!(result, reference, "entry={entry:?}, window={window}");
            }
        }
    }
}

/// Streaming ACORN on filtered searches: every result passes the filter, and
/// the recall is high and not worse than the batched ACORN search, from an
/// entry point and from seeds, for windows smaller and larger than the
/// pipeline queue, on mmap and on a disk cache over a blob store.
#[test]
fn test_streaming_acorn_with_vectors() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();
    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(1000, 8, DIM, false, true, DISTANCE, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    graph_layers_builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();

    let graph = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();
    check_acorn(&graph, &vector_holder, &mut rng);

    assert!(is_used_for(ColdFile::kind(), SearchAlgorithm::Acorn));
    let cold = ColdFs::new(dir.path());
    let graph = GraphLayersBatched::open(&cold.fs, dir.path(), GraphLinksResidency::Cold).unwrap();
    check_acorn(&graph, &vector_holder, &mut rng);
}

fn check_acorn<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    vector_holder: &TestRawScorerProducer,
    rng: &mut StdRng,
) {
    const QUERIES: usize = 20;
    const WINDOWS: [usize; 4] = [1, 4, 16, 64];
    // Small enough that 2-hop neighbors matter for the recall.
    const EF: usize = 10;
    let acorn = SearchAlgorithm::Acorn;
    let stop = &DEFAULT_STOPPED;
    let num_points = graph.num_points();
    // "Deleted" points stand for points that don't match a filter.
    let filters: [(&str, BitVec); 4] = [
        ("none", BitVec::repeat(false, num_points)),
        ("1/3", (0..num_points).map(|idx| idx % 3 == 0).collect()),
        ("3/4", (0..num_points).map(|idx| idx % 4 != 0).collect()),
        ("7/8", (0..num_points).map(|idx| idx % 8 != 0).collect()),
    ];
    for (name, deleted) in &filters {
        let mut batched_found = 0;
        // Per entry kind (point, seeds) and window.
        let mut streaming_found = [[0; WINDOWS.len()]; 2];
        for _ in 0..QUERIES {
            let query = random_vector(rng, DIM);
            let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
            let links_scorer = FilteredScorer::new(
                query.clone().into(),
                vector_holder.storage(),
                vector_holder.quantized_vectors(),
                None,
                deleted,
            )
            .unwrap();
            let links_scorer_bytes = links_scorer.scorer_bytes().unwrap();
            let base_scorer = vector_holder
                .storage()
                .build_raw_scorer(query.clone().into())
                .unwrap();
            let scorers = GraphWithVectorsScorers {
                links: &links_scorer,
                links_bytes: &links_scorer_bytes,
                base: base_scorer.scorer_bytes().unwrap(),
            };

            let mut reference_top = FixedLengthPriorityQueue::new(TOP);
            for idx in (0..num_points as PointOffsetType).filter(|&i| !deleted[i as usize]) {
                reference_top.push(ScoredPointOffset {
                    idx,
                    score: base_scorer.score_point(idx).unwrap(),
                });
            }
            let reference = reference_top.into_sorted_vec();

            let entry_point = graph
                .entry_points
                .get_entry_point(|idx| !deleted[idx as usize])
                .unwrap();
            // Seeds, as `HnswGraph::get_entry_point` makes them from filtered
            // points: a few arbitrary matching points.
            let seeds = (0..3)
                .map(|_| {
                    loop {
                        let idx = rng.random_range(0..num_points as PointOffsetType);
                        if !deleted[idx as usize] {
                            let score = links_scorer.score_point(idx).unwrap();
                            break ScoredPointOffset { idx, score };
                        }
                    }
                })
                .collect();
            let entries = [SearchEntry::Point(entry_point), SearchEntry::Seeds(seeds)];

            let batched = graph
                .search_with_vectors(TOP, EF, acorn, scorers, &entries[0], 16, stop)
                .unwrap();
            batched_found += batched.iter().filter(|p| reference.contains(p)).count();

            for (entry, found) in entries.iter().zip(&mut streaming_found) {
                for (&window, found) in WINDOWS.iter().zip(found) {
                    let result =
                        search_with_vectors(graph, TOP, EF, acorn, scorers, entry, window, stop)
                            .unwrap();
                    let ctx = format!("{name}: entry={entry:?}, window={window}");
                    assert_eq!(result.len(), reference.len(), "{ctx}");
                    assert!(
                        result.iter().all(|p| !deleted[p.idx as usize]),
                        "{ctx}: result doesn't pass the filter",
                    );
                    assert!(
                        result.windows(2).all(|w| w[0].score >= w[1].score),
                        "{ctx}: results not sorted",
                    );
                    *found += result.iter().filter(|p| reference.contains(p)).count();
                }
            }
        }
        let total = QUERIES * TOP;
        eprintln!(
            "{name}: batched ACORN found {batched_found}/{total}, \
             streaming (point, seeds) x {WINDOWS:?}: {streaming_found:?}",
        );
        for (kind, found) in ["point", "seeds"].iter().zip(&streaming_found) {
            for (window, &found) in WINDOWS.iter().zip(found) {
                assert!(
                    found * 10 >= total * 9,
                    "{name}: {kind}, window={window}: recall too low: {found}/{total}",
                );
                // Completion order changes the path: allow a small margin.
                assert!(
                    found + total / 50 >= batched_found,
                    "{name}: {kind}, window={window}: recall {found} worse than batched {batched_found}",
                );
            }
        }
    }
}

/// A node can hold more matching links than the search takes from it. Which ones it takes must
/// not depend on the order the filter returns them in.
#[test]
fn test_streaming_ignores_filter_order() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) =
        create_over_budget_graph_fixture(1000, 8, DIM, true, DISTANCE, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    let graph = graph_layers_builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();
    assert_over_budget(&graph, 1000, 8);
    let graph = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();

    let num_points = graph.num_points();
    let none_deleted = BitVec::repeat(false, num_points);
    let entry = SearchEntry::Point(
        graph
            .entry_points
            .get_entry_point(|idx| idx % 2 == 1)
            .unwrap(),
    );
    // Small, so that the links taken from each node matter.
    let ef = 16;
    // One read at a time, so that the order reads complete in doesn't change the result.
    let window = 1;
    for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
        for _ in 0..100 {
            let query = random_vector(&mut rng, DIM);
            let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
            let base_scorer = vector_holder
                .storage()
                .build_raw_scorer(query.clone().into())
                .unwrap();
            let [ordered, reversed] = odd_points_filters(num_points).map(|filter| {
                let links_scorer = FilteredScorer::new(
                    query.clone().into(),
                    vector_holder.storage(),
                    vector_holder.quantized_vectors(),
                    Some(filter),
                    &none_deleted,
                )
                .unwrap();
                let scorers = GraphWithVectorsScorers {
                    links: &links_scorer,
                    links_bytes: &links_scorer.scorer_bytes().unwrap(),
                    base: base_scorer.scorer_bytes().unwrap(),
                };
                search_with_vectors(
                    &graph,
                    ef, // All the walk found, not only the best of it
                    ef,
                    algorithm,
                    scorers,
                    &entry,
                    window,
                    &DEFAULT_STOPPED,
                )
                .unwrap()
            });
            assert_eq!(ordered, reversed, "{algorithm:?}");
        }
    }
}

/// Same as [`test_streaming_ignores_filter_order`], for the second hop of ACORN.
#[test]
fn test_streaming_acorn_second_hop_ignores_filter_order() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let SecondHopFixture {
        vector_holder,
        graph_layers_builder,
        entry,
        expected,
    } = create_second_hop_fixture(DIM, true, DISTANCE, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    graph_layers_builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();
    let graph = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();

    let num_points = graph.num_points();
    let none_deleted = BitVec::repeat(false, num_points);
    let query = random_vector(&mut rng, DIM);
    let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
    let base_scorer = vector_holder
        .storage()
        .build_raw_scorer(query.clone().into())
        .unwrap();
    for filter in odd_points_filters(num_points) {
        let links_scorer = FilteredScorer::new(
            query.clone().into(),
            vector_holder.storage(),
            vector_holder.quantized_vectors(),
            Some(filter),
            &none_deleted,
        )
        .unwrap();
        let scorers = GraphWithVectorsScorers {
            links: &links_scorer,
            links_bytes: &links_scorer.scorer_bytes().unwrap(),
            base: base_scorer.scorer_bytes().unwrap(),
        };
        let result = search_with_vectors(
            &graph,
            num_points,
            num_points,
            SearchAlgorithm::Acorn,
            scorers,
            &entry,
            1,
            &DEFAULT_STOPPED,
        )
        .unwrap();
        let mut found: Vec<_> = result.into_iter().map(|point| point.idx).collect();
        found.sort_unstable();
        assert_eq!(found, expected);
    }
}

#[test]
fn test_streaming_only_for_network_backends() {
    for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
        assert!(!is_used_for(UniversalKind::Mmap, algorithm));
        assert!(!is_used_for(UniversalKind::IoUring, algorithm));
        assert!(is_used_for(UniversalKind::CachedBlob, algorithm));
        assert!(is_used_for(UniversalKind::S3, algorithm));
    }
}
