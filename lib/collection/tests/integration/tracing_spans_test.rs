//! Stage spans of a query: `collection.query` > `shard.local.query_batch` > `segments.search`,
//! and `segment.search` as a child of `segments.search` across the `spawn_blocking` hop.
//!
//! Installs a process-global subscriber, so it runs only under process-per-test isolation.

#![cfg(feature = "tracing")]

use api::rest::BatchErrorMode;
use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::universal_query::collection_query::{
    CollectionQueryRequest, Query, VectorInputInternal, VectorQuery,
};
use common::ambient::{AmbientContext, AmbientFutureExt};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, NamedQuery, VectorInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::types::{PointIdType, SearchParams, WithPayloadInterface, WithVector};
use shard::query::query_enum::QueryEnum;
use shard::query::{ScoringQuery, ShardQueryRequest};
use tempfile::Builder;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::common::{N_SHARDS, simple_collection_fixture};

#[tokio::test(flavor = "multi_thread")]
async fn query_emits_stage_spans_with_parent_links() {
    if !common::testing::is_process_isolated() {
        return; // Installs a global subscriber.
    }

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), N_SHARDS).await;
    let points: Vec<Vec<f32>> = (0..10u32).map(|i| vec![i as f32, 1.0, 0.5, 0.25]).collect();
    let batch = BatchPersisted {
        ids: (0..points.len() as u64).map(PointIdType::from).collect(),
        vectors: BatchVectorStructPersisted::Single(points),
        payloads: None,
    };
    collection
        .update_from_client_simple(
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::from(batch),
            )),
            true,
            None,
            WriteOrdering::default(),
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    let request = ShardQueryRequest {
        prefetches: vec![],
        query: Some(ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
            VectorInternal::from(vec![1.0, 1.0, 0.5, 0.25]),
            DEFAULT_VECTOR_NAME,
        )))),
        filter: None,
        score_threshold: None,
        limit: 3,
        offset: 0,
        params: Some(SearchParams::default()),
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        with_prefetch_scores: WithPrefetchScores::from(false),
    };
    collection
        .query(request, None, None, ShardSelectorInternal::All, None)
        .measured(AmbientContext::new())
        .await
        .unwrap();

    let spans = exporter.get_finished_spans().unwrap();
    let names: Vec<String> = spans.iter().map(|span| span.name.to_string()).collect();
    for expected in ["collection.query", "segments.search", "segment.search"] {
        assert!(
            names.iter().any(|name| name == expected),
            "missing span {expected}; got {names:?}",
        );
    }

    // The REST and gRPC query paths enter through the batch entry point, which does not call
    // `query`. It must emit the same collection-stage span.
    let batch_request = CollectionQueryRequest {
        prefetch: vec![],
        query: Some(Query::Vector(VectorQuery::Nearest(
            VectorInputInternal::Vector(VectorInternal::from(vec![1.0, 1.0, 0.5, 0.25])),
        ))),
        using: DEFAULT_VECTOR_NAME.into(),
        filter: None,
        score_threshold: None,
        limit: 3,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        lookup_from: None,
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    };
    collection
        .query_batch_with_error_mode(
            vec![(batch_request, ShardSelectorInternal::All)],
            |_name| async { unreachable!("collection lookup is not used in this test") },
            None,
            None,
            None,
            BatchErrorMode::FailBatch,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    let spans = exporter.get_finished_spans().unwrap();
    let collection_query_spans = spans
        .iter()
        .filter(|span| span.name == "collection.query")
        .count();
    assert_eq!(
        collection_query_spans, 2,
        "query and query_batch_with_error_mode must each emit one collection.query span",
    );

    // Shards are searched concurrently, so each segment.search belongs to one of several
    // segments.search spans. Check that every segment.search has one of them as its parent.
    let segments_ids: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "segments.search")
        .map(|span| span.span_context.span_id())
        .collect();
    for segment in spans.iter().filter(|span| span.name == "segment.search") {
        assert!(
            segments_ids.contains(&segment.parent_span_id),
            "segment.search must be a child of segments.search across the spawn_blocking hop",
        );
    }
}
