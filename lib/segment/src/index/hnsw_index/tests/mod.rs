mod test_compact_graph_layer;
mod test_graph_connectivity;
mod test_heal_payload_links;
mod test_main_graph_over_budget;
mod test_pipnn_build;
mod test_pipnn_duplicates;
mod test_search_coherence;

use std::sync::Arc;

use common::ambient;
use common::types::PointOffsetType;
use rand::Rng;
use rand::rngs::StdRng;

use super::graph_links::GraphLinksFormat;
use crate::fixtures::index_fixtures::TestRawScorerProducer;
use crate::index::condition_checker::{ConditionCheckerEnum, TestBitOfId};
use crate::index::hnsw_index::HnswM;
use crate::index::hnsw_index::entry_points::EntryPoint;
use crate::index::hnsw_index::graph_layers::{GraphLayers, SearchEntry};
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::query_optimization::point_set::{PointSet, PointSetContext};
use crate::types::Distance;

pub(crate) fn create_graph_layer_builder_fixture<R: Rng + ?Sized>(
    num_vectors: usize,
    m: usize,
    dim: usize,
    use_heuristic: bool,
    use_quantization: bool,
    distance: Distance,
    rng: &mut R,
) -> (TestRawScorerProducer, GraphLayersBuilder) {
    let ef_construct = 16;
    let entry_points_num = 10;

    let vector_holder =
        TestRawScorerProducer::new(dim, distance, num_vectors, use_quantization, rng);

    let mut graph_layers_builder = GraphLayersBuilder::new(
        num_vectors,
        HnswM::new2(m),
        ef_construct,
        entry_points_num,
        use_heuristic,
    );

    let _scope = ambient::test_guard();
    for idx in 0..(num_vectors as PointOffsetType) {
        let level = graph_layers_builder.get_random_layer(rng);
        graph_layers_builder.set_levels(idx, level);
        graph_layers_builder.link_new_point(idx, vector_holder.internal_scorer(idx));
    }
    (vector_holder, graph_layers_builder)
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn create_graph_layer_fixture<R: Rng + ?Sized>(
    num_vectors: usize,
    m: usize,
    dim: usize,
    format: GraphLinksFormat,
    use_heuristic: bool,
    use_quantization: bool,
    distance: Distance,
    rng: &mut R,
) -> (TestRawScorerProducer, GraphLayers) {
    let (vector_holder, graph_layers_builder) = create_graph_layer_builder_fixture(
        num_vectors,
        m,
        dim,
        use_heuristic,
        use_quantization,
        distance,
        rng,
    );
    let graph_layers = graph_layers_builder.into_graph_layers_ram(
        format.with_param_for_tests(vector_holder.graph_links_vectors().as_ref()),
    );
    (vector_holder, graph_layers)
}

/// A graph with the extra links of payload blocks that overlap, all among the points of an odd id,
/// so that nodes hold more links that match [`odd_points_filters`] than a search takes from a node
/// (see [`assert_over_budget`]).
pub(crate) fn create_over_budget_graph_fixture(
    num_points: usize,
    m: usize,
    dim: usize,
    use_quantization: bool,
    distance: Distance,
    rng: &mut StdRng,
) -> (TestRawScorerProducer, GraphLayersBuilder) {
    let (vector_holder, mut graph_layers_builder) = create_graph_layer_builder_fixture(
        num_points,
        m,
        dim,
        false,
        use_quantization,
        distance,
        rng,
    );
    for (first_id, step) in [(1, 2), (1, 4), (3, 4)] {
        let mut block = GraphLayersBuilder::new(num_points, HnswM::new2(m), 16, 10, false);
        for idx in (first_id..num_points as PointOffsetType).step_by(step) {
            block.set_levels(idx, 0);
            block.link_new_point(idx, vector_holder.internal_scorer(idx));
        }
        graph_layers_builder.merge_from_other(block);
    }
    (vector_holder, graph_layers_builder)
}

/// Checks that `graph` has nodes with more links to points of an odd id than a search takes.
pub(crate) fn assert_over_budget(graph: &GraphLayers, num_points: usize, m: usize) {
    let over_budget = (0..num_points as PointOffsetType)
        .filter(|&idx| {
            graph
                .links
                .links(idx, 0)
                .filter(|link| link % 2 == 1)
                .count()
                > 2 * m
        })
        .count();
    assert!(over_budget > num_points / 10, "only {over_budget} nodes");
}

/// A graph that ACORN can only search through its second hop, for [`odd_points_filters`].
pub(crate) struct SecondHopFixture {
    pub vector_holder: TestRawScorerProducer,
    pub graph_layers_builder: GraphLayersBuilder,
    pub entry: SearchEntry,
    /// The ids of all points that a search from `entry` finds, sorted.
    pub expected: Vec<PointOffsetType>,
}

/// The entry point matches the filter, and only links to a bridge that doesn't. The bridge links to
/// twice as many matching points as a search takes from a node, and those have no links. So a
/// search finds the entry point and the first half of them.
pub(crate) fn create_second_hop_fixture(
    dim: usize,
    use_quantization: bool,
    distance: Distance,
    rng: &mut StdRng,
) -> SecondHopFixture {
    let hnsw_m = HnswM::new2(4);
    let (entry, bridge) = (1, 2);
    let leaves: Vec<PointOffsetType> = (3..).step_by(2).take(2 * hnsw_m.m0).collect();
    let num_points = *leaves.last().unwrap() as usize + 1;

    let graph_layers_builder = GraphLayersBuilder::new(num_points, hnsw_m, 16, 10, false);
    for (point, links) in [(entry, &[bridge][..]), (bridge, &leaves)] {
        let mut point_links = graph_layers_builder.links_mut(point, 0);
        point_links.fill_from(links.iter().copied());
    }

    let mut expected = vec![entry];
    expected.extend(&leaves[..hnsw_m.m0]);
    SecondHopFixture {
        vector_holder: TestRawScorerProducer::new(dim, distance, num_points, use_quantization, rng),
        graph_layers_builder,
        entry: SearchEntry::Point(EntryPoint {
            point_id: entry,
            level: 0,
        }),
        expected,
    }
}

/// Two filters that match the points of an odd id. A batched check returns the matches of the
/// first in their original order, and those of the second reversed.
pub(crate) fn odd_points_filters(num_points: usize) -> [OptimizedFilter<'static>; 2] {
    let odd_points = PointSet::from_points(
        (1..num_points as PointOffsetType).step_by(2),
        num_points / 2,
        PointSetContext::by_density(num_points),
    );
    [
        ConditionCheckerEnum::Points(Arc::new(odd_points)),
        ConditionCheckerEnum::TestBitOfId(TestBitOfId(0)),
    ]
    .map(OptimizedFilter::from_checker)
}
