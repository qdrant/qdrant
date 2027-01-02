use common::ambient;
use common::bitvec::BitVec;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::PointOffsetType;
use common::universal_io::MmapFs;
use rand::SeedableRng;
use rand::rngs::StdRng;
use tempfile::Builder;

use super::*;
use crate::data_types::vectors::VectorElementType;
use crate::fixtures::index_fixtures::{TestRawScorerProducer, random_vector};
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::graph_links::{
    GraphLinksFormat, GraphLinksFormatParam, UpperReindexSource,
};
use crate::index::hnsw_index::tests::{
    SecondHopFixture, assert_over_budget, create_graph_layer_builder_fixture,
    create_over_budget_graph_fixture, create_second_hop_fixture, odd_points_filters,
};
use crate::types::Distance;
use crate::vector_storage::{DEFAULT_STOPPED, RawScorerBuilder};

const DIM: usize = 8;
const TOP: usize = 5;
const EF: usize = 16;
const DISTANCE: Distance = Distance::Cosine;

#[test]
fn test_batched_search_matches_in_ram() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(1000, 8, DIM, false, false, DISTANCE, &mut rng);
    let graph = graph_layers_builder
        .into_graph_layers(dir.path(), GraphLinksFormatParam::Compressed, true)
        .unwrap();

    check_matches(
        &graph,
        GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap(),
        &vector_holder,
        &mut rng,
    );
    #[cfg(target_os = "linux")]
    check_matches(
        &graph,
        GraphLayersBatched::open(
            &common::universal_io::IoUringFs,
            dir.path(),
            GraphLinksResidency::Cold,
        )
        .unwrap(),
        &vector_holder,
        &mut rng,
    );
}

/// In serverless-compatible deployments the build writes the upper
/// reindex sidecar, and the batched reader loads it instead of the full
/// reindex table.
#[test]
fn test_batched_search_with_upper_reindex_sidecar() {
    if !common::testing::is_process_isolated() {
        return; // Feature flags are process-global
    }
    // The field is private, set through the same route a config file takes.
    let flags: common::flags::FeatureFlags =
        serde_json::from_str(r#"{ "serverless_compatible": true }"#).unwrap();
    common::flags::init_feature_flags(flags);

    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(1000, 8, DIM, false, false, DISTANCE, &mut rng);
    let graph = graph_layers_builder
        .into_graph_layers(dir.path(), GraphLinksFormatParam::Compressed, true)
        .unwrap();
    let sidecar = upper_reindex_path(dir.path());
    assert!(sidecar.exists());
    assert!(graph.files(dir.path()).contains(&sidecar));

    let batched = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();
    assert_eq!(
        batched.links.upper_reindex_source(),
        UpperReindexSource::Sidecar,
    );
    for point_id in 0..1000 {
        assert_eq!(
            batched.links.point_level(point_id).unwrap(),
            graph.links.point_level(point_id),
        );
    }
    check_matches(&graph, batched, &vector_holder, &mut rng);
}

#[test]
fn test_batched_search_matches_in_ram_extra_links() {
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let num_points = 1000;
    let hnsw_m = HnswM::new2(8);
    let (vector_holder, mut graph_layers_builder) =
        create_graph_layer_builder_fixture(num_points, 8, DIM, false, false, DISTANCE, &mut rng);

    let _scope = ambient::test_guard();
    let mut additional = GraphLayersBuilder::new(num_points, hnsw_m, 16, 10, false);
    for idx in (0..num_points as PointOffsetType).step_by(2) {
        additional.set_levels(idx, 0);
        additional.link_new_point(idx, vector_holder.internal_scorer(idx));
    }
    graph_layers_builder.merge_from_other(additional);

    let graph = graph_layers_builder
        .into_graph_layers(dir.path(), GraphLinksFormatParam::Compressed, true)
        .unwrap();
    assert!(
        (0..num_points as PointOffsetType)
            .any(|point_id| graph.links.links(point_id, 0).count() > hnsw_m.m0),
        "expected some nodes to exceed m0 links",
    );

    let batched = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();
    let stop = &DEFAULT_STOPPED;
    let none_deleted = BitVec::repeat(false, batched.num_points());
    let some_deleted: BitVec = (0..batched.num_points()).map(|idx| idx % 3 == 0).collect();
    let most_deleted: BitVec = (0..batched.num_points()).map(|idx| idx % 4 != 0).collect();
    for _ in 0..10 {
        let query = random_vector(&mut rng, DIM);
        let entry = graph.unfiltered_entry_point();
        for deleted in [&none_deleted, &some_deleted, &most_deleted] {
            let mut scorer = FilteredScorer::new(
                query.clone().into(),
                vector_holder.storage(),
                vector_holder.quantized_vectors(),
                None,
                deleted,
            )
            .unwrap();
            for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
                let reference = graph
                    .search(TOP, EF, algorithm, &mut scorer, &entry, stop)
                    .unwrap();
                let result = batched
                    .search(TOP, EF, algorithm, &mut scorer, &entry, 1, stop)
                    .unwrap();
                assert_eq!(result, reference, "{algorithm:?}");
                for batch_size in [2, 16, 128] {
                    let result = batched
                        .search(TOP, EF, algorithm, &mut scorer, &entry, batch_size, stop)
                        .unwrap();
                    assert_eq!(result.len(), reference.len(), "{algorithm:?}");
                }
            }
        }
    }
}

/// A node can hold more matching links than the search takes from it. Which ones it takes must
/// not depend on the order the filter returns them in.
#[test]
fn test_batched_search_ignores_filter_order() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) =
        create_over_budget_graph_fixture(1000, 8, DIM, false, DISTANCE, &mut rng);
    let graph = graph_layers_builder
        .into_graph_layers(dir.path(), GraphLinksFormatParam::Compressed, true)
        .unwrap();
    assert_over_budget(&graph, 1000, 8);
    let batched = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();

    let num_points = batched.num_points();
    let none_deleted = BitVec::repeat(false, num_points);
    let entry = SearchEntry::Point(
        batched
            .entry_points
            .get_entry_point(|idx| idx % 2 == 1)
            .unwrap(),
    );
    for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
        for batch_size in [1, 4, 16] {
            for _ in 0..50 {
                let query = random_vector(&mut rng, DIM);
                let [ordered, reversed] = odd_points_filters(num_points).map(|filter| {
                    let mut scorer = FilteredScorer::new(
                        query.clone().into(),
                        vector_holder.storage(),
                        vector_holder.quantized_vectors(),
                        Some(filter),
                        &none_deleted,
                    )
                    .unwrap();
                    batched
                        .search(
                            EF, // All the walk found, not only the best of it
                            EF,
                            algorithm,
                            &mut scorer,
                            &entry,
                            batch_size,
                            &DEFAULT_STOPPED,
                        )
                        .unwrap()
                });
                assert_eq!(ordered, reversed, "{algorithm:?}, batch_size={batch_size}");
            }
        }
    }
}

/// Same as [`test_batched_search_ignores_filter_order`], for graphs with inline vectors.
#[test]
fn test_batched_with_vectors_ignores_filter_order() {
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
    let batched = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();

    let num_points = batched.num_points();
    let none_deleted = BitVec::repeat(false, num_points);
    let entry = SearchEntry::Point(
        batched
            .entry_points
            .get_entry_point(|idx| idx % 2 == 1)
            .unwrap(),
    );
    for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
        for batch_size in [1, 4, 16] {
            for _ in 0..50 {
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
                    batched
                        .search_with_vectors(
                            EF, // All the walk found, not only the best of it
                            EF,
                            algorithm,
                            scorers,
                            &entry,
                            batch_size,
                            &DEFAULT_STOPPED,
                        )
                        .unwrap()
                });
                assert_eq!(ordered, reversed, "{algorithm:?}, batch_size={batch_size}");
            }
        }
    }
}

/// Same as [`test_batched_search_ignores_filter_order`], for the second hop of ACORN.
#[test]
fn test_batched_acorn_second_hop_ignores_filter_order() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let SecondHopFixture {
        vector_holder,
        graph_layers_builder,
        entry,
        expected,
    } = create_second_hop_fixture(DIM, false, DISTANCE, &mut rng);
    graph_layers_builder
        .into_graph_layers(dir.path(), GraphLinksFormatParam::Compressed, true)
        .unwrap();
    let graph = GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap();

    let num_points = graph.num_points();
    let none_deleted = BitVec::repeat(false, num_points);
    let query = random_vector(&mut rng, DIM);
    let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
    for filter in odd_points_filters(num_points) {
        let mut scorer = FilteredScorer::new(
            query.clone().into(),
            vector_holder.storage(),
            vector_holder.quantized_vectors(),
            Some(filter),
            &none_deleted,
        )
        .unwrap();
        let result = graph
            .search(
                num_points,
                num_points,
                SearchAlgorithm::Acorn,
                &mut scorer,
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

/// Same as [`test_batched_with_vectors_ignores_filter_order`], for the second hop of ACORN.
#[test]
fn test_batched_acorn_with_vectors_second_hop_ignores_filter_order() {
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
        let result = graph
            .search_with_vectors(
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
fn test_batched_with_vectors() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(1000, 8, DIM, false, true, DISTANCE, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    let graph = graph_layers_builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();

    check_with_vectors_matches(
        &graph,
        GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap(),
        &vector_holder,
        &mut rng,
    );
    #[cfg(target_os = "linux")]
    check_with_vectors_matches(
        &graph,
        GraphLayersBatched::open(
            &common::universal_io::IoUringFs,
            dir.path(),
            GraphLinksResidency::Cold,
        )
        .unwrap(),
        &vector_holder,
        &mut rng,
    );
}

/// ACORN on graphs with inline vectors: the batched search matches the
/// in-RAM one, every result passes the filter, and the recall on
/// selective filters is high.
#[test]
fn test_batched_acorn_with_vectors() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(1000, 8, DIM, false, true, DISTANCE, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    let graph = graph_layers_builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();

    check_acorn_with_vectors(
        &graph,
        GraphLayersBatched::open(&MmapFs, dir.path(), GraphLinksResidency::Cold).unwrap(),
        &vector_holder,
        &mut rng,
    );
    #[cfg(target_os = "linux")]
    check_acorn_with_vectors(
        &graph,
        GraphLayersBatched::open(
            &common::universal_io::IoUringFs,
            dir.path(),
            GraphLinksResidency::Cold,
        )
        .unwrap(),
        &vector_holder,
        &mut rng,
    );
}

fn check_acorn_with_vectors<S: UniversalRead>(
    graph: &GraphLayers,
    batched: GraphLayersBatched<S>,
    vector_holder: &TestRawScorerProducer,
    rng: &mut StdRng,
) {
    let ef = 64;
    let queries = 10;
    assert!(batched.links.is_with_vectors());
    let stop = &DEFAULT_STOPPED;
    let num_points = batched.num_points();
    // "Deleted" points stand for points that don't match a filter.
    let filters: [(&str, BitVec); 4] = [
        ("none", BitVec::repeat(false, num_points)),
        ("1/3", (0..num_points).map(|idx| idx % 3 == 0).collect()),
        ("3/4", (0..num_points).map(|idx| idx % 4 != 0).collect()),
        ("7/8", (0..num_points).map(|idx| idx % 8 != 0).collect()),
    ];
    for (name, deleted) in &filters {
        let (mut acorn_found, mut hnsw_found) = (0, 0);
        for _ in 0..queries {
            let query = random_vector(rng, DIM);
            let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
            let _scope = ambient::test_guard();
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
            let entry = SearchEntry::Point(
                batched
                    .entry_points
                    .get_entry_point(|idx| !deleted[idx as usize])
                    .unwrap(),
            );

            let mut reference_top = FixedLengthPriorityQueue::new(TOP);
            for idx in (0..num_points as PointOffsetType).filter(|&i| !deleted[i as usize]) {
                reference_top.push(ScoredPointOffset {
                    idx,
                    score: base_scorer.score_point(idx).unwrap(),
                });
            }
            let reference = reference_top.into_sorted_vec();

            let acorn = SearchAlgorithm::Acorn;
            let in_ram = graph
                .search_with_vectors(TOP, ef, acorn, scorers, &entry, stop)
                .unwrap();
            assert!(
                in_ram.iter().all(|p| !deleted[p.idx as usize]),
                "{name}: in-RAM result doesn't pass the filter",
            );
            acorn_found += in_ram.iter().filter(|p| reference.contains(p)).count();

            let hnsw = graph
                .search_with_vectors(TOP, ef, SearchAlgorithm::Hnsw, scorers, &entry, stop)
                .unwrap();
            hnsw_found += hnsw.iter().filter(|p| reference.contains(p)).count();

            let result = batched
                .search_with_vectors(TOP, ef, acorn, scorers, &entry, 1, stop)
                .unwrap();
            assert_eq!(result, in_ram, "{name}: batch_size=1");
            for batch_size in [2, 16, 128] {
                let result = batched
                    .search_with_vectors(TOP, ef, acorn, scorers, &entry, batch_size, stop)
                    .unwrap();
                assert_eq!(result.len(), reference.len(), "{name}: bs={batch_size}");
                assert!(
                    result.iter().all(|p| !deleted[p.idx as usize]),
                    "{name}: bs={batch_size}: result doesn't pass the filter",
                );
            }
        }
        let total = queries * TOP;
        eprintln!("{name}: ACORN found {acorn_found}/{total}, HNSW found {hnsw_found}/{total}");
        assert!(
            acorn_found * 10 >= total * 9,
            "{name}: ACORN recall too low: {acorn_found}/{total}",
        );
        assert!(
            acorn_found >= hnsw_found,
            "{name}: ACORN recall {acorn_found} is worse than HNSW {hnsw_found}",
        );
    }
}

fn check_with_vectors_matches<S: UniversalRead>(
    graph: &GraphLayers,
    batched: GraphLayersBatched<S>,
    vector_holder: &TestRawScorerProducer,
    rng: &mut StdRng,
) {
    let ef = 64;
    assert!(batched.links.is_with_vectors());
    let stop = &DEFAULT_STOPPED;
    for _ in 0..10 {
        let query = random_vector(rng, DIM);
        let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
        let _scope = ambient::test_guard();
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
        let entry = SearchEntry::Point(batched.entry_points.get_entry_point(|_| true).unwrap());

        let mut reference_top = FixedLengthPriorityQueue::new(TOP);
        for idx in 0..batched.num_points() as PointOffsetType {
            reference_top.push(ScoredPointOffset {
                idx,
                score: base_scorer.score_point(idx).unwrap(),
            });
        }
        let reference = reference_top.into_sorted_vec();

        let in_ram = graph
            .search_with_vectors(TOP, ef, SearchAlgorithm::Hnsw, scorers, &entry, stop)
            .unwrap();
        assert_eq!(in_ram, reference, "in-RAM");

        for batch_size in [1, 2, 16, 128, 512, 4096] {
            let result = batched
                .search_with_vectors(
                    TOP,
                    ef,
                    SearchAlgorithm::Hnsw,
                    scorers,
                    &entry,
                    batch_size,
                    stop,
                )
                .unwrap();
            assert_eq!(result, reference, "batch_size={batch_size}");
        }
    }
}

fn check_matches<S: UniversalRead>(
    graph: &GraphLayers,
    batched: GraphLayersBatched<S>,
    vector_holder: &TestRawScorerProducer,
    rng: &mut StdRng,
) {
    let stop = &DEFAULT_STOPPED;
    let none_deleted = BitVec::repeat(false, batched.num_points());
    let some_deleted: BitVec = (0..batched.num_points()).map(|idx| idx % 3 == 0).collect();
    for _ in 0..10 {
        let query = random_vector(rng, DIM);
        let entry = graph.unfiltered_entry_point();
        for deleted in [&none_deleted, &some_deleted] {
            let _scope = ambient::test_guard();
            let mut scorer = FilteredScorer::new(
                query.clone().into(),
                vector_holder.storage(),
                vector_holder.quantized_vectors(),
                None,
                deleted,
            )
            .unwrap();
            let deleted_count = deleted.count_ones();
            for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
                let reference = graph
                    .search(TOP, EF, algorithm, &mut scorer, &entry, stop)
                    .unwrap();
                for batch_size in [1, 2, 16, 128] {
                    let result = batched
                        .search(TOP, EF, algorithm, &mut scorer, &entry, batch_size, stop)
                        .unwrap();
                    assert_eq!(
                        result, reference,
                        "{algorithm:?}, batch_size={batch_size}, deleted={deleted_count}",
                    );
                }
            }
        }
    }
}
