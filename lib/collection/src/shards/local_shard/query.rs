use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashSet;
use common::types::DeferredBehavior;
use futures::FutureExt;
use futures::future::BoxFuture;
use ordered_float::OrderedFloat;
use parking_lot::Mutex;
use segment::common::reciprocal_rank_fusion::rrf_scoring;
use segment::common::score_fusion::{ScoreFusion, score_fusion};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::types::{Filter, HasIdCondition, ScoredPoint, WithPayloadInterface, WithVector};
use shard::query::planned_query::RescoreStages;
use shard::query::prefetch_results::{PrefetchResultsCollector, SourceScore};
use shard::query::text::TextSearchRequestInternal;
use shard::search::CoreSearchRequestBatch;

use super::LocalShard;
use crate::collection::mmr::mmr_from_points_with_vector;
use crate::collection_manager::segments_searcher::SegmentsSearcher;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::types::{
    CollectionError, CollectionResult, CoreSearchRequest, QueryScrollRequestInternal, ScrollOrder,
};
use crate::operations::universal_query::planned_query::{
    MergePlan, PlannedQuery, RescoreParams, RootPlan, Source,
};
use crate::operations::universal_query::shard_query::{
    FusionInternal, MmrInternal, SampleInternal, ScoringQuery, ShardQueryResponse,
};

pub enum FetchedSource {
    Search(usize),
    Scroll(usize),
    Text(usize),
}

struct PrefetchResults {
    search_results: Mutex<Vec<Vec<ScoredPoint>>>,
    scroll_results: Mutex<Vec<Vec<ScoredPoint>>>,
    text_results: Mutex<Vec<Vec<ScoredPoint>>>,
}

impl PrefetchResults {
    fn new(
        search_results: Vec<Vec<ScoredPoint>>,
        scroll_results: Vec<Vec<ScoredPoint>>,
        text_results: Vec<Vec<ScoredPoint>>,
    ) -> Self {
        Self {
            scroll_results: Mutex::new(scroll_results),
            search_results: Mutex::new(search_results),
            text_results: Mutex::new(text_results),
        }
    }

    fn get(&self, element: FetchedSource) -> CollectionResult<Vec<ScoredPoint>> {
        match element {
            FetchedSource::Search(idx) => self.search_results.lock().get_mut(idx).map(mem::take),
            FetchedSource::Scroll(idx) => self.scroll_results.lock().get_mut(idx).map(mem::take),
            FetchedSource::Text(idx) => self.text_results.lock().get_mut(idx).map(mem::take),
        }
        .ok_or_else(|| CollectionError::service_error("Expected a prefetched source to exist"))
    }
}

impl LocalShard {
    pub async fn do_planned_query(
        &self,
        request: PlannedQuery,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        let start_time = std::time::Instant::now();
        let searches_f = self.do_search(
            Arc::new(CoreSearchRequestBatch {
                searches: request.searches,
            }),
            search_runtime_handle,
            timeout,
        );

        let scrolls_f =
            self.query_scroll_batch(Arc::new(request.scrolls), search_runtime_handle, timeout);

        let texts_f = self.do_text_searches(request.texts, timeout);

        // execute searches, scrolls and BM25 queries concurrently
        let (search_results, scroll_results, text_results) =
            tokio::try_join!(searches_f, scrolls_f, texts_f)?;
        let prefetch_holder = PrefetchResults::new(search_results, scroll_results, text_results);

        // decrease timeout by the time spent so far
        let timeout = timeout.saturating_sub(start_time.elapsed());

        let plans_futures = request.root_plans.into_iter().map(|root_plan| {
            self.resolve_plan(root_plan, &prefetch_holder, search_runtime_handle, timeout)
        });

        let batched_scored_points = futures::future::try_join_all(plans_futures).await?;

        Ok(batched_scored_points)
    }

    /// Fetches the payload and/or vector if required. This will filter out points if they are deleted between search and retrieve.
    ///
    /// This function always filters out deferred points.
    async fn fill_with_payload_or_vectors(
        &self,
        query_response: ShardQueryResponse,
        with_payload: WithPayloadInterface,
        with_vector: WithVector,
        timeout: Duration,
    ) -> CollectionResult<ShardQueryResponse> {
        if !with_payload.is_required() && !with_vector.is_enabled() {
            return Ok(query_response);
        }

        // ids to retrieve (deduplication happens in the searcher)
        let point_ids: Vec<_> = query_response
            .iter()
            .flatten()
            .map(|scored_point| scored_point.id)
            .collect();

        // Collect retrieved records into a hashmap for fast lookup
        let records_map = tokio::time::timeout(
            timeout,
            SegmentsSearcher::retrieve(
                self.segments.clone(),
                &point_ids,
                &(&with_payload).into(),
                &with_vector,
                &self.search_runtime,
                timeout,
                DeferredBehavior::VisibleOnly,
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "retrieve"))??;

        // It might be possible, that we won't find all records,
        // so we need to re-collect the results
        let query_response: ShardQueryResponse = query_response
            .into_iter()
            .map(|points| {
                points
                    .into_iter()
                    .filter_map(|mut point| {
                        records_map.get(&point.id).map(|record| {
                            point.payload.clone_from(&record.payload);
                            point.vector.clone_from(&record.vector);
                            point
                        })
                    })
                    .collect()
            })
            .collect();

        Ok(query_response)
    }

    async fn resolve_plan(
        &self,
        root_plan: RootPlan,
        prefetch_holder: &PrefetchResults,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let RootPlan {
            merge_plan,
            with_payload,
            with_vector,
            with_prefetch_scores,
        } = root_plan;

        // resolve merging plan
        let results = self
            .recurse_prefetch(
                merge_plan,
                prefetch_holder,
                search_runtime_handle,
                timeout,
                0,
                with_prefetch_scores,
            )
            .await?;

        // fetch payloads and vectors if required
        self.fill_with_payload_or_vectors(results, with_payload, with_vector, timeout)
            .await
    }

    fn recurse_prefetch<'a>(
        &'a self,
        merge_plan: MergePlan,
        prefetch_holder: &'a PrefetchResults,
        search_runtime_handle: &'a AdaptiveSearchHandle,
        timeout: Duration,
        depth: usize,
        with_prefetch_scores: WithPrefetchScores,
    ) -> BoxFuture<'a, CollectionResult<Vec<Vec<ScoredPoint>>>> {
        async move {
            let MergePlan {
                sources: plan_sources,
                rescore_stages,
            } = merge_plan;

            let start_time = std::time::Instant::now();
            let max_len = plan_sources.len();
            let mut sources = Vec::with_capacity(max_len);

            let sources_score: Vec<SourceScore> = if with_prefetch_scores.is_enabled() {
                plan_sources.iter().map(Source::source_score).collect()
            } else {
                Vec::new()
            };

            // We need to preserve the order of the sources for some fusion strategies
            for source in plan_sources {
                match source {
                    Source::SearchesIdx(idx) => {
                        sources.push(prefetch_holder.get(FetchedSource::Search(idx))?)
                    }
                    Source::ScrollsIdx(idx) => {
                        sources.push(prefetch_holder.get(FetchedSource::Scroll(idx))?)
                    }
                    Source::TextsIdx(idx) => {
                        sources.push(prefetch_holder.get(FetchedSource::Text(idx))?)
                    }
                    Source::Prefetch(prefetch) => {
                        let merged = self
                            .recurse_prefetch(
                                *prefetch,
                                prefetch_holder,
                                search_runtime_handle,
                                timeout,
                                depth + 1,
                                with_prefetch_scores.clone(),
                            )
                            .await?
                            .into_iter();
                        sources.extend(merged);
                    }
                }
            }

            // decrease timeout by the time spent so far (recursive calls)
            let timeout = timeout.saturating_sub(start_time.elapsed());

            if let Some(rescore_stages) = rescore_stages {
                let RescoreStages {
                    shard_level,
                    collection_level: _, // We can ignore collection level here
                } = rescore_stages;

                let rescored = if let Some(rescore_params) = shard_level {
                    // Record the results of the points in each source before rescoring them
                    let prefetch_results = with_prefetch_scores
                        .is_enabled()
                        .then(|| PrefetchResultsCollector::collect(&mut sources, &sources_score));

                    let mut rescored = self
                        .rescore(sources, rescore_params, search_runtime_handle, timeout)
                        .await?;

                    if let Some(prefetch_results) = prefetch_results {
                        prefetch_results.attach(&mut rescored);
                    }

                    vec![rescored]
                } else {
                    // This re-scoring method requires full knowledge of all sources across all shards,
                    // so we just pass the sources up to the collection level.
                    // Prefetch results of these sources are attached at the collection level too.
                    debug_assert_eq!(depth, 0);
                    sources
                };
                Ok(rescored)
            } else {
                // The sources here are passed to the next layer without any extra processing.
                // It should be a query without prefetches.
                debug_assert_eq!(depth, 0);
                debug_assert_eq!(sources.len(), 1);
                Ok(sources)
            }
        }
        .boxed()
    }

    /// Rescore list of scored points
    async fn rescore(
        &self,
        sources: Vec<Vec<ScoredPoint>>,
        rescore_params: RescoreParams,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        let RescoreParams {
            rescore,
            score_threshold,
            limit,
            params,
        } = rescore_params;

        match rescore {
            ScoringQuery::Fusion(fusion) => Self::fusion_rescore(
                sources,
                fusion,
                score_threshold.map(OrderedFloat::into_inner),
                limit,
            ),
            ScoringQuery::OrderBy(order_by) => {
                // create single scroll request for rescoring query
                let filter = filter_with_sources_ids(sources.into_iter());

                // Note: score_threshold is not used in this case, as all results will have same score,
                // but different order_value
                let scroll_request = QueryScrollRequestInternal {
                    limit,
                    filter: Some(filter),
                    with_payload: false.into(),
                    with_vector: false.into(),
                    scroll_order: ScrollOrder::ByField(order_by),
                };

                self.query_scroll_batch(
                    Arc::new(vec![scroll_request]),
                    search_runtime_handle,
                    timeout,
                )
                .await?
                .pop()
                .ok_or_else(|| {
                    CollectionError::service_error(
                        "Rescoring with order-by query didn't return expected batch of results",
                    )
                })
            }
            ScoringQuery::Vector(query_enum) => {
                // create single search request for rescoring query
                let filter = filter_with_sources_ids(sources.into_iter());

                let search_request = CoreSearchRequest {
                    query: query_enum,
                    filter: Some(filter),
                    params,
                    limit,
                    offset: 0,
                    with_payload: None,
                    with_vector: None,
                    score_threshold: score_threshold.map(OrderedFloat::into_inner),
                };
                let rescoring_core_search_request = CoreSearchRequestBatch {
                    searches: vec![search_request],
                };

                self.do_search(
                    Arc::new(rescoring_core_search_request),
                    search_runtime_handle,
                    timeout,
                )
                .await?
                // One search request is sent. We expect only one result
                .pop()
                .ok_or_else(|| {
                    CollectionError::service_error(
                        "Rescoring with vector(s) query didn't return expected batch of results",
                    )
                })
            }
            ScoringQuery::Formula(formula) => {
                self.rescore_with_formula(
                    formula,
                    sources,
                    limit,
                    score_threshold.map(OrderedFloat::into_inner),
                    timeout,
                )
                .await
            }
            ScoringQuery::Sample(sample) => match sample {
                SampleInternal::Random => {
                    // create single scroll request for rescoring query
                    let filter = filter_with_sources_ids(sources.into_iter());

                    // Note: score_threshold is not used in this case, as all results will have same score and order_value
                    let scroll_request = QueryScrollRequestInternal {
                        limit,
                        filter: Some(filter),
                        with_payload: false.into(),
                        with_vector: false.into(),
                        scroll_order: ScrollOrder::Random,
                    };

                    self.query_scroll_batch(
                        Arc::new(vec![scroll_request]),
                        search_runtime_handle,
                        timeout,
                    )
                    .await?
                    .pop()
                    .ok_or_else(|| {
                        CollectionError::service_error(
                            "Rescoring with order-by query didn't return expected batch of results",
                        )
                    })
                }
            },
            ScoringQuery::Mmr(mmr) => {
                self.mmr_rescore(sources, mmr, limit, search_runtime_handle, timeout)
                    .await
            }
            ScoringQuery::Text(query) => {
                // Same shape as the vector rescore: a filter on the prefetched ids
                let filter = filter_with_sources_ids(sources.into_iter());
                let idf_corpus = params
                    .and_then(|params| params.idf)
                    .and_then(|idf| idf.corpus().cloned());

                let text_request = TextSearchRequestInternal {
                    query,
                    filter: Some(filter),
                    idf_corpus,
                    limit,
                    score_threshold: score_threshold.map(OrderedFloat::into_inner),
                    with_vector: false.into(),
                    with_payload: false.into(),
                };

                self.do_text_searches(vec![text_request], timeout)
                    .await?
                    // One text request is sent. We expect only one result
                    .pop()
                    .ok_or_else(|| {
                        CollectionError::service_error(
                            "Rescoring with text query didn't return expected batch of results",
                        )
                    })
            }
        }
    }

    fn fusion_rescore(
        sources: Vec<Vec<ScoredPoint>>,
        fusion: FusionInternal,
        score_threshold: Option<f32>,
        limit: usize,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        let fused = match fusion {
            FusionInternal::Rrf { k, ref weights } => {
                let weights_slice = weights
                    .as_ref()
                    .map(|w| w.iter().map(|f| f.into_inner()).collect::<Vec<_>>());
                rrf_scoring(sources, k, weights_slice.as_deref())?
            }
            FusionInternal::Dbsf { ref weights } => {
                let weights = weights
                    .iter()
                    .flatten()
                    .map(|w| w.into_inner())
                    .collect::<Vec<_>>();
                score_fusion(sources, ScoreFusion::dbsf_weighted(weights))
            }
        };

        let top_fused: Vec<_> = if let Some(score_threshold) = score_threshold {
            fused
                .into_iter()
                .filter(|point| point.score > score_threshold)
                .take(limit)
                .collect()
        } else {
            fused.into_iter().take(limit).collect()
        };

        Ok(top_fused)
    }

    /// Maximal Marginal Relevance rescoring
    async fn mmr_rescore(
        &self,
        sources: Vec<Vec<ScoredPoint>>,
        mmr: MmrInternal,
        limit: usize,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        let start = Instant::now();

        let points_with_vector = self
            .fill_with_payload_or_vectors(
                sources,
                false.into(),
                WithVector::from(mmr.using.clone()),
                timeout,
            )
            .await?
            .into_iter()
            .flatten();

        let timeout = timeout.saturating_sub(start.elapsed());

        let collection_params = &self.collection_config.read().await.params;

        // Even if we have fewer points than requested, still calculate MMR.
        let mut top_mmr = mmr_from_points_with_vector(
            collection_params,
            points_with_vector,
            mmr,
            limit,
            search_runtime_handle,
            timeout,
        )
        .await?;

        // strip mmr vector. We will handle user-requested vectors at root level of request.
        for p in &mut top_mmr {
            p.vector = None;
        }

        Ok(top_mmr)
    }
}

/// Extracts point ids from sources, and creates a filter to only include those ids.
fn filter_with_sources_ids(sources: impl Iterator<Item = Vec<ScoredPoint>>) -> Filter {
    let mut point_ids = AHashSet::new();

    for source in sources {
        for point in source.iter() {
            point_ids.insert(point.id);
        }
    }

    // create filter for target point ids
    Filter::new_must(segment::types::Condition::HasId(HasIdCondition::from(
        point_ids,
    )))
}

#[cfg(test)]
mod tests {
    use segment::types::{PointIdType, ScoredPoint};

    use super::*;

    fn scored_point(id: u64, score: f32) -> ScoredPoint {
        ScoredPoint {
            id: PointIdType::NumId(id),
            version: 0,
            score,
            payload: None,
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        }
    }

    #[test]
    fn fusion_rescore_rrf_score_threshold_is_strict() {
        // With k=2 (default), rank 0 gets RRF score 1/(0+2) = 0.5 and rank 1 gets 1/(1+2) = 1/3.
        let sources = vec![vec![scored_point(1, 1.0), scored_point(2, 0.5)]];
        let fusion = FusionInternal::Rrf {
            k: 2,
            weights: None,
        };

        let all = LocalShard::fusion_rescore(sources.clone(), fusion.clone(), None, 10).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].score, 0.5);

        let at_exact_threshold =
            LocalShard::fusion_rescore(sources.clone(), fusion.clone(), Some(0.5), 10).unwrap();
        assert!(at_exact_threshold.is_empty());

        let below_threshold = LocalShard::fusion_rescore(sources, fusion, Some(0.49), 10).unwrap();
        assert_eq!(below_threshold.len(), 1);
        assert_eq!(below_threshold[0].id, PointIdType::NumId(1));
    }

    #[test]
    fn fusion_rescore_dbsf_score_threshold_is_strict() {
        let sources = vec![vec![scored_point(1, 1.0), scored_point(2, 0.5)]];
        let fusion = FusionInternal::Dbsf { weights: None };

        let all = LocalShard::fusion_rescore(sources.clone(), fusion.clone(), None, 10).unwrap();
        assert_eq!(all.len(), 2);
        let top_score = all[0].score;
        let second_score = all[1].score;
        assert!(top_score > second_score);

        let at_second_score =
            LocalShard::fusion_rescore(sources, fusion, Some(second_score), 10).unwrap();
        assert_eq!(at_second_score.len(), 1);
        assert_eq!(at_second_score[0].id, all[0].id);
    }

    #[test]
    fn fusion_rescore_dbsf_with_order_by_keeps_later_points_above_threshold() {
        use segment::data_types::order_by::OrderValue;

        // Order-by prefetches carry `order_value` and a constant score of 1.0, which DBSF
        // normalizes to 0.5. Because `ScoredPoint::cmp` sorts points with `order_value` ahead
        // of points without one, filtering must not stop early at the first failing point.
        let mut order_by_point = scored_point(1, 1.0);
        order_by_point.order_value = Some(OrderValue::Int(10));

        let sources = vec![
            vec![order_by_point],
            vec![scored_point(2, 1.0), scored_point(3, 0.5)],
        ];
        let fusion = FusionInternal::Dbsf { weights: None };

        let all = LocalShard::fusion_rescore(sources.clone(), fusion.clone(), None, 10).unwrap();
        assert_eq!(all[0].id, PointIdType::NumId(1));
        assert_eq!(all[0].score, 0.5);

        let above_half = LocalShard::fusion_rescore(sources, fusion, Some(0.5), 10).unwrap();
        assert_eq!(above_half.len(), 1);
        assert_eq!(above_half[0].id, PointIdType::NumId(2));
        assert!(above_half[0].score > 0.5);
    }
}
