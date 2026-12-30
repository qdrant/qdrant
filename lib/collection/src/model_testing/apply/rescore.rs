//! Searches that rescore quantized results, checked by score, and the config changes that move
//! them between rescoring strategies and quantization configs. See [`super::super::rescore`].

use std::collections::BTreeMap;

use ahash::AHashSet;
use common::ambient::{AmbientContext, AmbientFutureExt};
use segment::data_types::vectors::{NamedQuery, VectorStructInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::types::{
    Order, QuantizationConfig, ScoredPoint, SearchParams, VectorNameBuf, WithPayloadInterface,
    WithVector,
};
use shard::query::query_enum::QueryEnum;
use shard::query::{ScoringQuery, ShardQueryRequest};
use shard::search::CoreSearchRequestBatch;

use super::super::op::{RescoreApi, RescoreRequest, optional_read_filter};
use super::super::rescore::{QuantizationHistory, RescoreState, exact_score, score_matches};
use super::super::{Model, QuantizationKind, VectorValue, candidate_of, fixture};
use super::reads::{
    assert_named_vectors_match, assert_nearest_results_valid, nearest_candidates,
    nearest_internal_query,
};
use crate::collection::Collection;
use crate::config::RescoringStrategy;
use crate::operations::config_diff::QuantizationConfigDiff;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::{CoreSearchRequest, VectorParamsDiff, VectorsConfigDiff};

pub(super) async fn apply_search_rescore(
    collection: &Collection,
    model: &Model,
    state: &mut RescoreState,
    requests: &[RescoreRequest],
    api: RescoreApi,
) {
    let results = match api {
        RescoreApi::SearchBatch => search_batch(collection, requests).await,
        RescoreApi::Query => {
            let mut results = Vec::with_capacity(requests.len());
            for request in requests {
                results.push(query(collection, request).await);
            }
            results
        }
    };
    assert_eq!(
        results.len(),
        requests.len(),
        "SearchRescore({api:?}): one result per request",
    );
    for (index, (request, points)) in requests.iter().zip(&results).enumerate() {
        let ctx = format!(
            "SearchRescore({api:?}) request {index} of {}",
            requests.len()
        );
        state.stats.requests += 1;
        if state
            .history
            .returns_exact_scores(&request.vector_name, &request.quantization)
        {
            state.stats.exact_requests += 1;
            state.stats.exact_points += points.len();
        }
        check_result(collection, model, &state.history, request, points, &ctx).await;
    }
}

fn search_params(request: &RescoreRequest) -> SearchParams {
    SearchParams {
        hnsw_ef: None,
        exact: false,
        quantization: Some(request.quantization),
        indexed_only: false,
        acorn: None,
        idf: None,
        max_sparse_dims: None,
    }
}

async fn search_batch(
    collection: &Collection,
    requests: &[RescoreRequest],
) -> Vec<Vec<ScoredPoint>> {
    let searches = requests
        .iter()
        .map(|request| CoreSearchRequest {
            query: QueryEnum::Nearest(NamedQuery::new(
                nearest_internal_query(&request.query),
                &request.vector_name,
            )),
            filter: optional_read_filter(request.filter_num, None),
            params: Some(search_params(request)),
            limit: request.limit,
            offset: request.offset,
            with_payload: Some(WithPayloadInterface::Bool(request.with_payload)),
            with_vector: Some(WithVector::Bool(request.with_vector)),
            score_threshold: None,
        })
        .collect();
    collection
        .core_search_batch(
            CoreSearchRequestBatch { searches },
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("SearchRescore(SearchBatch) failed: {e:?}"))
}

async fn query(collection: &Collection, request: &RescoreRequest) -> Vec<ScoredPoint> {
    let named_query = NamedQuery::new(nearest_internal_query(&request.query), &request.vector_name);
    collection
        .query(
            ShardQueryRequest {
                prefetches: vec![],
                query: Some(ScoringQuery::Vector(QueryEnum::Nearest(named_query))),
                filter: optional_read_filter(request.filter_num, None),
                score_threshold: None,
                limit: request.limit,
                offset: request.offset,
                params: Some(search_params(request)),
                with_vector: WithVector::Bool(request.with_vector),
                with_payload: WithPayloadInterface::Bool(request.with_payload),
                payload_from_index: false,
                with_prefetch_scores: WithPrefetchScores::DISABLED,
            },
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("SearchRescore(Query) failed: {e:?}"))
}

async fn check_result(
    collection: &Collection,
    model: &Model,
    history: &QuantizationHistory,
    request: &RescoreRequest,
    points: &[ScoredPoint],
    ctx: &str,
) {
    let RescoreRequest {
        vector_name,
        query,
        limit,
        offset,
        filter_num,
        quantization,
        with_payload,
        with_vector,
    } = request;

    // Size and membership, as for `Search`
    let (candidates, _) = nearest_candidates(model, vector_name, *filter_num, None, *limit);
    let at_most = (*limit).min(candidates.len().saturating_sub(*offset));
    assert!(
        points.len() <= at_most,
        "{ctx}: returned {} points, expected at most {at_most} (limit {limit}, offset {offset}, \
         {} candidates)",
        points.len(),
        candidates.len(),
    );
    let mut seen = AHashSet::with_capacity(points.len());
    for point in points {
        assert!(
            seen.insert(point.id),
            "{ctx}: point {:?} returned twice",
            point.id
        );
    }
    assert_nearest_results_valid(
        points.iter().map(|point| point.id),
        model,
        vector_name,
        *filter_num,
        None,
        ctx,
    );

    // Order by the returned scores, whatever they approximate
    let candidate = candidate_of(vector_name);
    let order = candidate.distance.distance_order();
    for pair in points.windows(2) {
        let (a, b) = (pair[0].score, pair[1].score);
        let ordered = match order {
            Order::LargeBetter => a >= b,
            Order::SmallBetter => a <= b,
        };
        assert!(
            ordered,
            "{ctx}: results out of order: {:?} scores {a}, then {:?} scores {b}",
            pair[0].id, pair[1].id,
        );
    }

    // Exact scores, when every segment scores with or rescores by the original vectors
    if history.returns_exact_scores(vector_name, quantization) {
        let VectorValue::Dense(query) = query else {
            unreachable!("score-checkable names are dense");
        };
        let mismatches: Vec<_> = points
            .iter()
            .filter_map(|point| {
                let Some(VectorValue::Dense(stored)) = model
                    .get(&point.id)
                    .and_then(|e| e.vectors.get(vector_name))
                else {
                    unreachable!("membership checked above");
                };
                let exact = exact_score(candidate.distance, query, stored);
                (!score_matches(point.score, exact)).then_some((point.id, point.score, exact))
            })
            .collect();
        if !mismatches.is_empty() {
            let strategy = collection.collection_config.read().await.rescoring_strategy;
            panic!(
                "{ctx}: scores are not the exact scores (name={vector_name}, \
                 quantization params {quantization:?}, configs so far {:?}, strategy \
                 {strategy:?}, limit {limit}, offset {offset}, filter_num {filter_num:?}); \
                 (id, engine score, exact score): {mismatches:?}",
                history.configs(vector_name),
            );
        }
    }

    // Payload and vectors read with the results
    for point in points {
        let entry = &model[&point.id];
        if *with_payload {
            let payload = point.payload.clone().unwrap_or_default();
            assert_eq!(
                payload, entry.payload,
                "{ctx}: payload of {:?} differs from the model",
                point.id,
            );
        }
        if *with_vector {
            match &point.vector {
                Some(VectorStructInternal::Named(named)) => {
                    assert_named_vectors_match(named, &entry.vectors, point.id, ctx);
                }
                None => assert!(
                    entry.vectors.is_empty(),
                    "{ctx}: {:?} returned without vectors, the model has {:?}",
                    point.id,
                    entry.vectors.keys().collect::<Vec<_>>(),
                ),
                Some(other) => panic!("{ctx}: expected named vectors, got {other:?}"),
            }
        }
    }
}

/// Change the quantization config of `name`, then recreate the optimizers so that they rebuild
/// the segments under it. Recorded in the history first: from here on, segments of either config
/// may serve a search.
pub(super) async fn apply_set_quantization(
    collection: &Collection,
    state: &mut RescoreState,
    name: &VectorNameBuf,
    kind: Option<QuantizationKind>,
) {
    state.history.record(name, kind);
    state.stats.config_changes += 1;
    let quantization_config = match kind.map(fixture::quantization_config) {
        None => QuantizationConfigDiff::new_disabled(),
        Some(QuantizationConfig::Scalar(scalar)) => QuantizationConfigDiff::Scalar(scalar),
        Some(QuantizationConfig::Product(product)) => QuantizationConfigDiff::Product(product),
        Some(QuantizationConfig::Binary(binary)) => QuantizationConfigDiff::Binary(binary),
        Some(QuantizationConfig::Turbo(turbo)) => QuantizationConfigDiff::Turbo(turbo),
    };
    #[expect(deprecated)]
    let params = VectorParamsDiff {
        hnsw_config: None,
        quantization_config: Some(quantization_config),
        on_disk: None,
        memory: None,
    };
    collection
        .update_vectors_from_diff(&VectorsConfigDiff(BTreeMap::from([(name.clone(), params)])))
        .await
        .unwrap_or_else(|e| panic!("SetQuantization({name}, {kind:?}) failed: {e:?}"));
    collection.recreate_optimizers_background();
}

pub(super) async fn apply_set_rescoring_strategy(
    collection: &Collection,
    state: &mut RescoreState,
    strategy: RescoringStrategy,
) {
    state.stats.config_changes += 1;
    collection
        .update_rescoring_strategy(strategy)
        .await
        .unwrap_or_else(|e| panic!("SetRescoringStrategy({strategy:?}) failed: {e:?}"));
}
