//! The leaves of a query run as parallel tasks on the shard's pool: the vector groups of each
//! segment, and the searches next to the scrolls and BM25 leaves. On a single-threaded pool the
//! same code runs them one after the other, which is the reference these tests compare against.

use std::collections::HashMap;

use common::universal_io::MmapFile;
use ordered_float::OrderedFloat;
use segment::types::{Condition, Distance, ExtendedPointId, Filter, HasIdCondition, ScoredPoint};
use shard::operations::CollectionUpdateOperations::PointOperation;
use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
use shard::operations::point_ops::{PointStructPersisted, VectorPersisted, VectorStructPersisted};
use shard::query::FusionInternal;
use sparse::common::sparse_vector::SparseVector;

use super::*;
use crate::PointOperations::UpsertPoints;
use crate::read_only::tests::{init_serverless_feature_flags, open_follower};
use crate::read_view::build_segment_pool;
use crate::{
    EdgeConfigBuilder, EdgeOptimizersConfig, EdgeShard, EdgeSparseVectorParamsBuilder,
    EdgeVectorParamsBuilder, NamedQuery, PrefetchBuilder, QueryEnum, QueryRequestBuilder,
    ReadOnlyEdgeShard, ScoringQuery, VectorInternal,
};

const DENSE: &str = "dense";
const SPARSE: &str = "sparse";
const SEGMENTS: u64 = 3;
const POINTS_PER_SEGMENT: u64 = 100;
/// Above the number of candidates the prefetches can contribute, so no tie straddles the cutoff.
const FUSED_LIMIT: usize = 100;

fn point(id: u64) -> PointStructPersisted {
    let sparse = SparseVector::new(
        vec![(id % 13) as u32, 13 + (id % 5) as u32],
        vec![1.0, (id % 3 + 1) as f32],
    )
    .unwrap();
    PointStructPersisted {
        id: ExtendedPointId::NumId(id),
        vector: VectorStructPersisted::Named(HashMap::from([
            (
                DENSE.to_string(),
                VectorPersisted::Dense(vec![id as f32, (id % 7) as f32]),
            ),
            (SPARSE.to_string(), VectorPersisted::Sparse(sparse)),
        ])),
        payload: None,
    }
}

/// A follower over `SEGMENTS` indexed segments (plus the empty appendable one).
fn follower(dir: &tempfile::TempDir) -> ReadOnlyEdgeShard<MmapFile> {
    init_serverless_feature_flags();
    let config = EdgeConfigBuilder::new()
        .vector(
            DENSE,
            EdgeVectorParamsBuilder::new(2, Distance::Dot).build(),
        )
        .sparse_vector(SPARSE, EdgeSparseVectorParamsBuilder::new().build())
        .optimizers(EdgeOptimizersConfig {
            indexing_threshold: Some(1),
            default_segment_number: Some(SEGMENTS as usize + 1),
            ..Default::default()
        })
        .build();
    let leader = EdgeShard::new(dir.path(), config).unwrap();
    for segment in 0..SEGMENTS {
        let ids = segment * POINTS_PER_SEGMENT + 1..=(segment + 1) * POINTS_PER_SEGMENT;
        leader
            .update(PointOperation(UpsertPoints(PointsList(
                ids.map(point).collect(),
            ))))
            .unwrap();
        leader.optimize().unwrap();
    }
    leader.flush().unwrap();
    let follower = open_follower(dir.path());
    assert!(follower.segments_count() > SEGMENTS as usize);
    follower
}

fn view(
    shard: &ReadOnlyEdgeShard<MmapFile>,
    threads: usize,
) -> EdgeReadView<<ReadOnlyEdgeShard<MmapFile> as ReadViewProvider>::Handle> {
    EdgeReadView::new(
        ReadViewProvider::read_segments(shard),
        ReadViewProvider::config_snapshot(shard),
        build_segment_pool("parallel-leaves-test", threads, None).unwrap(),
        &EdgeScope::new(),
    )
}

fn dense() -> ScoringQuery {
    ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
        VectorInternal::from(vec![1.0, 0.5]),
        DENSE.to_string(),
    )))
}

fn sparse() -> ScoringQuery {
    let vector = SparseVector::new(vec![3, 15], vec![1.0, 1.0]).unwrap();
    ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
        VectorInternal::Sparse(vector),
        SPARSE.to_string(),
    )))
}

fn rrf() -> ScoringQuery {
    ScoringQuery::Fusion(FusionInternal::Rrf {
        k: 60,
        weights: None,
    })
}

fn even_ids() -> Filter {
    let ids: ahash::AHashSet<_> = (1..=SEGMENTS * POINTS_PER_SEGMENT)
        .filter(|id| id % 2 == 0)
        .map(ExtendedPointId::NumId)
        .collect();
    Filter::new_must(Condition::HasId(HasIdCondition::from(ids)))
}

/// Dense + sparse fused, as a hybrid query sends them.
fn hybrid() -> QueryRequest {
    QueryRequestBuilder::new(FUSED_LIMIT)
        .add_prefetch(PrefetchBuilder::new(20).query(dense()).build())
        .add_prefetch(PrefetchBuilder::new(20).query(sparse()).build())
        .query(rrf())
        .build()
}

/// Both leaves under the same filter: the groups share it, resolved once per segment.
fn hybrid_filtered() -> QueryRequest {
    QueryRequestBuilder::new(FUSED_LIMIT)
        .add_prefetch(
            PrefetchBuilder::new(20)
                .query(dense())
                .filter(even_ids())
                .build(),
        )
        .add_prefetch(
            PrefetchBuilder::new(20)
                .query(sparse())
                .filter(even_ids())
                .build(),
        )
        .query(rrf())
        .build()
}

/// A scroll leaf next to the vector leaves: the scrolls run concurrently with the searches.
fn hybrid_with_scroll() -> QueryRequest {
    QueryRequestBuilder::new(FUSED_LIMIT)
        .add_prefetch(PrefetchBuilder::new(20).query(dense()).build())
        .add_prefetch(PrefetchBuilder::new(20).query(sparse()).build())
        .add_prefetch(PrefetchBuilder::new(20).filter(even_ids()).build())
        .query(rrf())
        .build()
}

fn requests() -> Vec<QueryRequest> {
    vec![hybrid(), hybrid_filtered(), hybrid_with_scroll()]
}

/// `(score, id)` of every result, sorted: fusion breaks ties between equal scores in no
/// particular order, independently of how the leaves ran.
fn normalized(batch: Vec<Vec<ScoredPoint>>) -> Vec<Vec<(OrderedFloat<f32>, ExtendedPointId)>> {
    batch
        .into_iter()
        .map(|points| {
            let mut points: Vec<_> = points
                .into_iter()
                .map(|point| (OrderedFloat(point.score), point.id))
                .collect();
            points.sort();
            points
        })
        .collect()
}

/// What `run` does around every read: enter the view's measurement scope.
fn query<H: ReadSegmentHandle>(
    view: &EdgeReadView<H>,
    requests: Vec<QueryRequest>,
) -> Vec<Vec<(OrderedFloat<f32>, ExtendedPointId)>> {
    let _scope = view.handoff.enter_guard();
    normalized(
        view.query_batch(requests.into_iter().map(Into::into).collect())
            .unwrap(),
    )
}

#[test]
fn parallel_leaves_match_sequential_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let shard = follower(&dir);
    let sequential = view(&shard, 1);
    let parallel = view(&shard, 4);

    for request in requests() {
        let expected = query(&sequential, vec![request.clone()]);
        assert!(expected[0].len() > 20, "both leaves contribute");
        // Repeated: a scheduling-dependent difference would show up only on some runs.
        for _ in 0..20 {
            assert_eq!(query(&parallel, vec![request.clone()]), expected);
        }
    }
    assert_eq!(query(&parallel, requests()), query(&sequential, requests()));
}

#[test]
fn parallel_leaves_match_one_by_one_queries() {
    let dir = tempfile::tempdir().unwrap();
    let shard = follower(&dir);

    let one_by_one = normalized(
        requests()
            .into_iter()
            .map(|request| shard.query(request).unwrap())
            .collect(),
    );
    let batched = normalized(
        shard
            .query_batch(QueryBatchRequest::new(requests()))
            .unwrap(),
    );
    assert_eq!(batched, one_by_one);
}

fn leaf(query: ScoringQuery, filter: Option<Filter>) -> QueryRequest {
    let builder = QueryRequestBuilder::new(20).query(query);
    match filter {
        Some(filter) => builder.filter(filter).build(),
        None => builder.build(),
    }
}

/// Leaves on different vectors become separate groups of one batch search, run in parallel per
/// segment, the filtered ones sharing their filter: each must get exactly the result it gets
/// alone, where it is the only group.
#[test]
fn grouped_leaves_match_single_leaf_queries() {
    let dir = tempfile::tempdir().unwrap();
    let shard = follower(&dir);
    let parallel = view(&shard, 4);
    let leaves = vec![
        leaf(dense(), None),
        leaf(sparse(), None),
        leaf(dense(), Some(even_ids())),
        leaf(sparse(), Some(even_ids())),
    ];

    let alone: Vec<_> = leaves
        .iter()
        .flat_map(|leaf| query(&parallel, vec![leaf.clone()]))
        .collect();
    assert_ne!(alone[0], alone[1], "dense and sparse leaves must differ");
    assert_ne!(alone[0], alone[2], "the filter must change the result");
    for _ in 0..20 {
        assert_eq!(query(&parallel, leaves.clone()), alone);
    }
}
