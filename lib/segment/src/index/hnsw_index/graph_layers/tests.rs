use common::ambient;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::universal_io::{MmapFile, MmapFs};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rstest::rstest;
use tempfile::Builder;

use super::*;
use crate::data_types::vectors::VectorElementType;
use crate::fixtures::index_fixtures::{TestRawScorerProducer, random_vector};
use crate::index::hnsw_index::graph::HnswGraph;
use crate::index::hnsw_index::graph_links::GraphLinksFormatParam;
use crate::index::hnsw_index::tests::{
    create_graph_layer_builder_fixture, create_graph_layer_fixture,
};
use crate::spaces::metric::Metric;
use crate::spaces::simple::CosineMetric;
use crate::types::Distance;
use crate::vector_storage::{DEFAULT_STOPPED, VectorStorageRead};

#[test]
fn test_evenly_spaced() {
    assert_eq!(evenly_spaced(b"", 4).collect_vec(), b"");
    assert_eq!(evenly_spaced(b"012", 0).collect_vec(), b"");
    assert_eq!(evenly_spaced(b"012", 4).collect_vec(), b"012");
    assert_eq!(evenly_spaced(b"01234567", 4).collect_vec(), b"0246");
    assert_eq!(evenly_spaced(b"0123456789", 4).collect_vec(), b"0257");
}

/// `preopen_universal` must schedule exactly the files `load_universal`
/// goes on to consume.
///
/// Merely loading after a `preopen_universal` proves nothing: `CachedFs`
/// falls back to a plain inner open for any path that was never scheduled.
/// To make the prefetch pool the *only* possible source, the graph
/// directory is emptied between the two calls: the already-open handles
/// parked in the pool stay readable, while any fallback open hits
/// `NotFound`.
#[rstest]
#[case::uncompressed(GraphLinksFormat::Plain, GraphLinksResidency::Cold)]
#[case::compressed(GraphLinksFormat::Compressed, GraphLinksResidency::Cold)]
#[case::compressed_cached(GraphLinksFormat::Compressed, GraphLinksResidency::Cached)]
fn preopen_then_load_through_cached_fs(
    #[case] format: GraphLinksFormat,
    #[case] residency: GraphLinksResidency,
) {
    let _scope = ambient::test_guard();
    use common::universal_io::{CachedFs, CachedReadFs};

    let num_vectors = 100;
    let dim = 8;
    let top = 5;

    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_preopen").tempdir().unwrap();

    let (vector_holder, graph_layers_builder) = create_graph_layer_builder_fixture(
        num_vectors,
        M,
        dim,
        false,
        false,
        Distance::Cosine,
        &mut rng,
    );
    let graph_links_vectors = vector_holder.graph_links_vectors();
    let graph = graph_layers_builder
        .into_graph_layers(
            dir.path(),
            format.with_param_for_tests(graph_links_vectors.as_ref()),
            false,
        )
        .unwrap();

    let query = random_vector(&mut rng, dim);
    let expected = search_in_graph(&query, top, &vector_holder, &graph);
    drop(graph);

    // Same order as the segment open path: snapshot, then preopen, then load.
    let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();
    cached_fs.cache_file_info().unwrap();
    HnswGraph::<MmapFile>::preopen_universal(&cached_fs, dir.path(), residency).unwrap();
    futures::executor::block_on(cached_fs.wait_all());

    // Everything `load_universal` reads must now come from the prefetch pool.
    for entry in fs_err::read_dir(dir.path()).unwrap() {
        fs_err::remove_file(entry.unwrap().path()).unwrap();
    }

    let graph = GraphLayers::load_universal(&cached_fs, dir.path(), residency).unwrap();
    assert_eq!(
        search_in_graph(&query, top, &vector_holder, &graph),
        expected
    );
}

fn search_in_graph(
    query: &[VectorElementType],
    top: usize,
    vector_storage: &TestRawScorerProducer,
    graph: &GraphLayers,
) -> Vec<ScoredPointOffset> {
    let _scope = ambient::test_guard();
    let mut scorer = vector_storage.scorer(query.to_owned());

    let ef = 16;
    graph
        .search(
            top,
            ef,
            SearchAlgorithm::Hnsw,
            &mut scorer,
            &graph.unfiltered_entry_point(),
            &DEFAULT_STOPPED,
        )
        .unwrap()
}

const M: usize = 8;

#[rstest]
#[case::deleted_chain(254, 1, 129)]
#[case::wide_live_boundary(1, 1024, 514)]
fn unfiltered_acorn_bounds_graph_reads_through_deleted_region(
    #[case] deleted_bridges: u64,
    #[case] live_boundary: u64,
    #[case] max_reads: usize,
) {
    use std::cell::Cell;

    use crate::data_types::vectors::only_default_vector;
    use crate::entry::entry_point::{NonAppendableSegmentEntry, SegmentEntry};
    use crate::id_tracker::IdTrackerRead;
    use crate::segment_constructor::simple_segment_constructor::build_simple_segment;

    struct CountingGraph<'a> {
        graph: &'a GraphLayers,
        reads: Cell<usize>,
    }

    impl GraphLayersBase for CountingGraph<'_> {
        fn get_visited_list_from_pool(&self) -> VisitedListHandle<'_> {
            self.graph.get_visited_list_from_pool()
        }

        fn for_each_link<F>(&self, point: PointOffsetType, level: usize, mut f: F)
        where
            F: FnMut(PointOffsetType),
        {
            self.graph.for_each_link(point, level, |link| {
                self.reads.set(self.reads.get() + 1);
                f(link);
            });
        }

        fn try_for_each_link<F>(
            &self,
            point: PointOffsetType,
            level: usize,
            mut f: F,
        ) -> ControlFlow<(), ()>
        where
            F: FnMut(PointOffsetType) -> ControlFlow<(), ()>,
        {
            self.graph.try_for_each_link(point, level, |link| {
                self.reads.set(self.reads.get() + 1);
                f(link)
            })
        }

        fn get_m(&self, level: usize) -> usize {
            self.graph.get_m(level)
        }
    }

    let _scope = ambient::test_guard();
    let dir = tempfile::tempdir().unwrap();
    let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
    let count = 1 + deleted_bridges + live_boundary;
    for point in 0..count {
        segment
            .upsert_point(point, point.into(), only_default_vector(&[1.0, 0.0]))
            .unwrap();
        if point != 0 && point <= deleted_bridges {
            segment.delete_point(point, point.into()).unwrap();
        }
    }
    let hnsw_m = HnswM::new2(2);
    let links = (0..count)
        .map(|point| {
            vec![if point < deleted_bridges {
                vec![(point + 1) as PointOffsetType]
            } else if point == deleted_bridges {
                (point + 1..count).map(|id| id as PointOffsetType).collect()
            } else {
                vec![]
            }]
        })
        .collect();
    let graph = GraphLayers {
        hnsw_m,
        links: GraphLinks::new_from_edges(links, GraphLinksFormatParam::Compressed, hnsw_m)
            .unwrap(),
        entry_points: EntryPoints::new(1),
        visited_pool: VisitedPool::new(),
        residency: GraphLinksResidency::Pinned,
        upper_reindex_file: UpperReindexFile::Absent,
    };
    let counted = CountingGraph {
        graph: &graph,
        reads: Cell::new(0),
    };
    let storage = segment.vector_data[crate::data_types::vectors::DEFAULT_VECTOR_NAME]
        .vector_storage
        .borrow();
    let ids = segment.id_tracker.borrow();
    let mut scorer = FilteredScorer::new_for_test(
        vec![1.0, 0.0].into(),
        &storage,
        ids.deleted_point_bitslice(),
    );
    let ef = 8;
    let result = counted.search_on_level_acorn(
        &[ScoredPointOffset { idx: 0, score: 1.0 }],
        0,
        ef,
        &mut scorer,
        &DEFAULT_STOPPED,
    );
    assert!(
        counted.reads.get() <= max_reads,
        "read {} graph links before scoring live vectors",
        counted.reads.get()
    );
    assert!(matches!(result, Err(GraphSearchError::AcornTraversalLimit)));

    common::fs::atomic_save_bin(
        &GraphLayers::get_path(dir.path()),
        &GraphLayerData {
            m: hnsw_m.m,
            m0: hnsw_m.m0,
            ef_construct: ef,
            entry_points: Cow::Borrowed(&graph.entry_points),
        },
    )
    .unwrap();
    fs_err::write(
        GraphLayers::get_links_path(dir.path(), graph.links.format()),
        graph.links.as_bytes().unwrap(),
    )
    .unwrap();
    let batched = crate::index::hnsw_index::graph_layers_batched::GraphLayersBatched::open(
        &MmapFs,
        dir.path(),
        GraphLinksResidency::Cold,
    )
    .unwrap();
    assert!(matches!(
        batched.search(
            1,
            ef,
            SearchAlgorithm::Acorn,
            &mut scorer,
            &SearchEntry::Seeds(vec![ScoredPointOffset { idx: 0, score: 1.0 }]),
            4,
            &DEFAULT_STOPPED,
        ),
        Err(GraphSearchError::AcornTraversalLimit)
    ));
}

#[rstest]
#[case::uncompressed(GraphLinksFormat::Plain)]
#[case::compressed(GraphLinksFormat::Compressed)]
#[case::compressed_with_vectors(GraphLinksFormat::CompressedWithVectors)]
fn test_search_on_level(#[case] format: GraphLinksFormat) {
    let dim = 8;
    let hnsw_m = HnswM::new2(8);
    let entry_points_num = 10;
    let num_vectors = 10;

    let mut rng = StdRng::seed_from_u64(42);

    let vector_holder = TestRawScorerProducer::new(
        dim,
        Distance::Dot,
        num_vectors,
        format.is_with_vectors(),
        &mut rng,
    );

    let mut graph_links = vec![vec![Vec::new()]; num_vectors];
    graph_links[0][0] = vec![1, 2, 3, 4, 5, 6];

    let graph_links_vectors = vector_holder.graph_links_vectors();
    let format_param = format.with_param_for_tests(graph_links_vectors.as_ref());
    let graph_layers = GraphLayers {
        hnsw_m,
        links: GraphLinks::new_from_edges(graph_links.clone(), format_param, hnsw_m).unwrap(),
        entry_points: EntryPoints::new(entry_points_num),
        visited_pool: VisitedPool::new(),
        residency: GraphLinksResidency::Pinned,
        upper_reindex_file: UpperReindexFile::Absent,
    };

    let linking_idx: PointOffsetType = 7;

    let _scope = ambient::test_guard();
    let mut scorer = vector_holder.internal_scorer(linking_idx);

    let nearest_on_level = graph_layers
        .search_on_level(
            &[ScoredPointOffset {
                idx: 0,
                score: scorer.score_point(0).unwrap(),
            }],
            0,
            32,
            &mut scorer,
            &DEFAULT_STOPPED,
        )
        .unwrap();

    assert_eq!(nearest_on_level.len(), graph_links[0][0].len() + 1);

    for nearest in nearest_on_level.iter_unsorted() {
        // eprintln!("nearest = {:#?}", nearest);
        assert_eq!(
            nearest.score,
            scorer.score_internal(linking_idx, nearest.idx)
        )
    }
}

#[rstest]
#[case::uncompressed((GraphLinksFormat::Plain, false))]
#[case::converted((GraphLinksFormat::Plain, true))]
#[case::compressed((GraphLinksFormat::Compressed, false))]
#[case::recompressed((GraphLinksFormat::Compressed, true))]
#[case::compressed_with_vectors((GraphLinksFormat::CompressedWithVectors, false))]
fn test_save_and_load(#[case] (initial_format, compress): (GraphLinksFormat, bool)) {
    let distance = Distance::Cosine;
    let num_vectors = 100;
    let dim = 8;
    let top = 5;

    let mut rng = StdRng::seed_from_u64(42);

    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let query = random_vector(&mut rng, dim);

    let (vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(num_vectors, M, dim, false, true, distance, &mut rng);
    let graph_links_vectors = vector_holder.graph_links_vectors();
    let graph1 = graph_layers_builder
        .into_graph_layers(
            dir.path(),
            initial_format.with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();
    assert_eq!(graph1.links.format(), initial_format);
    // The built graph must be mmap-backed, not pinned in heap.
    assert_eq!(graph1.links.heap_size_bytes(), 0);
    let res1 = search_in_graph(&query, top, &vector_holder, &graph1);
    drop(graph1);

    let graph2 = GraphLayers::load(dir.path(), GraphLinksResidency::Cached, compress).unwrap();
    if compress {
        assert_eq!(graph2.links.format(), GraphLinksFormat::Compressed);
    } else {
        assert_eq!(graph2.links.format(), initial_format);
    }
    // `Cached` residency keeps the links in the page cache, not in heap.
    assert_eq!(graph2.links.heap_size_bytes(), 0);
    let res2 = search_in_graph(&query, top, &vector_holder, &graph2);

    assert_eq!(res1, res2)
}

/// A freshly built graph must have the same, single-copy residency as one
/// loaded from disk: mmap-backed for both `on_disk` values, never pinned
/// in heap.
#[rstest]
fn test_built_graph_is_not_pinned(#[values(false, true)] on_disk: bool) {
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();

    let (_vector_holder, graph_layers_builder) =
        create_graph_layer_builder_fixture(100, M, 8, false, true, Distance::Cosine, &mut rng);
    let graph = graph_layers_builder
        .into_graph_layers(dir.path(), GraphLinksFormatParam::Compressed, on_disk)
        .unwrap();
    assert_eq!(graph.links.heap_size_bytes(), 0);
}

#[rstest]
#[case::uncompressed(GraphLinksFormat::Plain)]
#[case::compressed(GraphLinksFormat::Compressed)]
#[case::compressed_with_vectors(GraphLinksFormat::CompressedWithVectors)]
fn test_add_points(#[case] format: GraphLinksFormat) {
    type M = CosineMetric;
    let distance = <M as Metric<VectorElementType>>::distance();
    let num_vectors = 1000;
    let dim = 8;

    let mut rng = StdRng::seed_from_u64(42);

    let (vector_holder, graph_layers) = create_graph_layer_fixture(
        num_vectors,
        M,
        dim,
        format,
        false,
        format.is_with_vectors(),
        distance,
        &mut rng,
    );

    let main_entry = graph_layers
        .entry_points
        .get_entry_point(|_x| true)
        .expect("Expect entry point to exists");

    assert!(main_entry.level > 0);

    let num_levels = (0..num_vectors)
        .map(|i| graph_layers.links.point_level(i as PointOffsetType))
        .max()
        .unwrap();
    assert_eq!(main_entry.level, num_levels);

    let total_links_0 = (0..num_vectors)
        .map(|i| graph_layers.links.links(i as PointOffsetType, 0).len())
        .sum::<usize>();

    eprintln!("total_links_0 = {total_links_0:#?}");
    eprintln!("num_vectors = {num_vectors:#?}");
    assert!(total_links_0 > 0);
    assert!(total_links_0 as f64 / num_vectors as f64 > M as f64);

    let top = 5;
    let query = random_vector(&mut rng, dim);
    let processed_query = distance.preprocess_vector::<VectorElementType>(query.clone());
    let scorer = vector_holder.scorer(processed_query);
    let _scope = ambient::test_guard();
    let mut reference_top = FixedLengthPriorityQueue::new(top);
    for idx in 0..vector_holder.storage().total_vector_count() as PointOffsetType {
        let score = scorer.score_point(idx).unwrap();
        reference_top.push(ScoredPointOffset { idx, score });
    }

    let graph_search = search_in_graph(&query, top, &vector_holder, &graph_layers);

    assert_eq!(reference_top.into_sorted_vec(), graph_search);
}
