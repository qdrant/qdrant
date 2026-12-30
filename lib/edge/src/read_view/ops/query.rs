use std::mem;
use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use common::types::{DeferredBehavior, ScoreType};
use ordered_float::OrderedFloat;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::common::reciprocal_rank_fusion::rrf_scoring;
use segment::common::score_fusion::{ScoreFusion, score_fusion};
use segment::data_types::query_context::FormulaContext;
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::entry::ReadSegmentEntry;
use segment::index::query_optimization::rescore_formula::parsed_formula::ParsedFormula;
use segment::types::{
    Filter, HasIdCondition, Order, PointAtOffset, PointIdType, ScoredPoint, WithPayload,
    WithPayloadInterface, WithVector,
};
use shard::query::mmr::mmr_from_points_with_vector;
use shard::query::planned_query::*;
use shard::query::prefetch_results::{PrefetchResultsCollector, SourceScore};
use shard::query::scroll::{QueryScrollRequestInternal, ScrollOrder};
use shard::query::*;
use shard::retrieve::record_internal::RecordInternal;
use shard::retrieve::retrieve_blocking::retrieve_over;
use shard::search::CoreSearchRequest;
use shard::search_result_aggregator::BatchResultAggregator;

use crate::read_view::{EdgeReadView, ReadSegmentHandle};

impl<H: ReadSegmentHandle> EdgeReadView<H> {
    pub(crate) fn query(&self, request: ShardQueryRequest) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let [points] =
            self.query_batch(vec![request])?
                .try_into()
                .map_err(|unconverted: Vec<_>| {
                    OperationError::service_error(format!(
                        "unexpected query batch size: expected 1, received {}",
                        unconverted.len(),
                    ))
                })?;

        Ok(points)
    }

    /// Execute several queries as one planned batch.
    ///
    /// Planning the whole batch at once puts every request's leaf searches into a single
    /// [`search_batch`](Self::search_batch): the segments are visited once for the batch, and
    /// leaves that differ only in their query vector are pushed down to each segment as one
    /// multi-vector search. Only the plan resolution on top of those leaves — fusion, rescoring,
    /// payload fetching — stays per request.
    ///
    /// Returns one result list per request, in request order.
    pub(crate) fn query_batch(
        &self,
        requests: Vec<ShardQueryRequest>,
    ) -> OperationResult<Vec<Vec<ScoredPoint>>> {
        self.check_stopped()?;
        // The planner fetches `limit + offset` points; the offset is cut off here.
        let offsets: Vec<_> = requests.iter().map(|request| request.offset).collect();
        let planned_query = PlannedQuery::try_from(requests)?;

        let PlannedQuery {
            root_plans,
            searches,
            scrolls,
            texts,
        } = planned_query;

        // The leaves are independent: the vector searches, the scrolls and the BM25 searches run
        // concurrently, so a leaf waiting on cold storage does not hold back the others.
        let run_searches = || self.search_batch(&searches);
        let run_scrolls = || self.par_map(&scrolls, |scroll| self.query_scroll(scroll));
        let run_texts = || self.text_search_batch(&texts);
        let (search_results, (scroll_results, text_results)) =
            if scrolls.is_empty() && texts.is_empty() {
                (run_searches(), (Ok(Vec::new()), Ok(Vec::new())))
            } else {
                self.par_join(run_searches, || self.par_join(run_scrolls, run_texts))
            };
        let mut search_results = search_results?;
        let mut scroll_results = scroll_results?;
        let mut text_results = text_results?;

        let mut scored_points_batch = Vec::with_capacity(root_plans.len());
        for (root_plan, offset) in root_plans.into_iter().zip(offsets) {
            self.check_stopped()?;
            let scored_points = self.resolve_plan(
                root_plan,
                offset,
                &searches,
                &mut search_results,
                &mut scroll_results,
                &mut text_results,
            )?;

            scored_points_batch.push(scored_points)
        }

        Ok(scored_points_batch)
    }

    fn resolve_plan(
        &self,
        root_plan: RootPlan,
        offset: usize,
        searches: &[CoreSearchRequest],
        search_results: &mut Vec<Vec<ScoredPoint>>,
        scroll_results: &mut Vec<Vec<ScoredPoint>>,
        text_results: &mut Vec<Vec<ScoredPoint>>,
    ) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let RootPlan {
            merge_plan,
            with_payload,
            with_vector,
            with_prefetch_scores,
        } = root_plan;

        let mut results = self.recurse_prefetch(
            merge_plan,
            searches,
            search_results,
            scroll_results,
            text_results,
            0,
            with_prefetch_scores,
        )?;
        results.drain(..offset.min(results.len()));

        let [result] = self
            .fill_with_payload_or_vectors(vec![results], with_payload, with_vector)?
            .try_into()
            .map_err(|unconverted: Vec<_>| {
                OperationError::service_error(format!(
                    "expected single result after filling payload/vectors, got {}",
                    unconverted.len(),
                ))
            })?;
        Ok(result)
    }

    #[expect(clippy::too_many_arguments)]
    fn recurse_prefetch(
        &self,
        merge_plan: MergePlan,
        searches: &[CoreSearchRequest],
        search_results: &mut Vec<Vec<ScoredPoint>>,
        scroll_results: &mut Vec<Vec<ScoredPoint>>,
        text_results: &mut Vec<Vec<ScoredPoint>>,
        depth: usize,
        with_prefetch_scores: WithPrefetchScores,
    ) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let MergePlan {
            sources: merge_plan_sources,
            rescore_stages,
        } = merge_plan;

        let max_len = merge_plan_sources.len();
        let mut sources = Vec::with_capacity(max_len);

        let sources_score: Vec<SourceScore> = if with_prefetch_scores.is_enabled() {
            merge_plan_sources
                .iter()
                .map(Source::source_score)
                .collect()
        } else {
            Vec::new()
        };

        // A fusion by score needs to know which sources rank smaller scores first
        let fuses_by_score = rescore_stages.as_ref().is_some_and(|stages| {
            [&stages.shard_level, &stages.collection_level]
                .into_iter()
                .flatten()
                .any(|params| {
                    matches!(
                        params.rescore,
                        ScoringQuery::Fusion(FusionInternal::Dbsf { .. })
                    )
                })
        });
        let source_orders: Vec<Order> = if fuses_by_score {
            merge_plan_sources
                .iter()
                .map(|source| self.source_order(source, searches))
                .collect::<OperationResult<_>>()?
        } else {
            Vec::new()
        };

        // We need to preserve the order of the sources for some fusion strategies
        for source in merge_plan_sources {
            self.check_stopped()?;
            match source {
                Source::SearchesIdx(idx) => {
                    sources.push(take_prefetched_source(search_results, idx)?)
                }

                Source::ScrollsIdx(idx) => {
                    sources.push(take_prefetched_source(scroll_results, idx)?)
                }

                Source::TextsIdx(idx) => sources.push(take_prefetched_source(text_results, idx)?),

                Source::Prefetch(merge_plan) => {
                    let merged = self.recurse_prefetch(
                        *merge_plan,
                        searches,
                        search_results,
                        scroll_results,
                        text_results,
                        depth + 1,
                        with_prefetch_scores.clone(),
                    )?;

                    sources.push(merged);
                }
            }
        }

        if let Some(rescore_stages) = rescore_stages {
            let RescoreStages {
                shard_level,
                collection_level,
            } = rescore_stages;

            // Record the results of the points in each source before the first stage
            // rescores them. A collection-level stage after a shard-level one (root MMR)
            // rescores a single list that already carries the results.
            let mut prefetch_results = with_prefetch_scores
                .is_enabled()
                .then(|| PrefetchResultsCollector::collect(&mut sources, &sources_score));

            // The orders describe the sources, so they go to the first stage that rescores them
            let (shard_stage_result, source_orders) = if let Some(rescore_params) = shard_level {
                let mut rescored = self.rescore(sources, source_orders, rescore_params)?;
                if let Some(prefetch_results) = prefetch_results.take() {
                    prefetch_results.attach(&mut rescored);
                }
                (vec![rescored], Vec::new())
            } else {
                (sources, source_orders)
            };

            let collection_result = if let Some(rescore_params) = collection_level {
                let mut rescored =
                    self.rescore(shard_stage_result, source_orders, rescore_params)?;
                if let Some(prefetch_results) = prefetch_results.take() {
                    prefetch_results.attach(&mut rescored);
                }
                rescored
            } else {
                // Only one shard result is expected at this point.
                shard_stage_result.into_iter().next().unwrap_or_default()
            };

            // In Edge, both shard-level and collection-level rescoring are handled the same way.
            Ok(collection_result)
        } else {
            // The sources here are passed to the next layer without any extra processing.
            // It should be a query without prefetches.
            debug_assert_eq!(depth, 0);
            debug_assert_eq!(sources.len(), 1);
            let [result] = sources.try_into().map_err(|unconverted: Vec<_>| {
                OperationError::service_error(format!(
                    "expected single source without rescore stages, got {}",
                    unconverted.len(),
                ))
            })?;

            Ok(result)
        }
    }

    /// The order of the scores of `source`: smaller first for a source scored by a distance.
    fn source_order(
        &self,
        source: &Source,
        searches: &[CoreSearchRequest],
    ) -> OperationResult<Order> {
        let order = match source {
            Source::SearchesIdx(idx) => match searches.get(*idx) {
                Some(search) if search.query.is_distance_scored() => self
                    .config
                    .get_distance(search.query.get_vector_name())?
                    .distance_order(),
                _ => Order::LargeBetter,
            },
            Source::ScrollsIdx(_) | Source::TextsIdx(_) => Order::LargeBetter,
            Source::Prefetch(merge_plan) => match &merge_plan.rescore_stages {
                Some(RescoreStages {
                    shard_level: Some(params),
                    collection_level: _,
                }) => query_result_order(Some(&params.rescore), |vector_name| {
                    self.config.get_distance(vector_name)
                })?
                .unwrap_or(Order::LargeBetter),
                _ => Order::LargeBetter,
            },
        };
        Ok(order)
    }

    fn rescore(
        &self,
        sources: Vec<Vec<ScoredPoint>>,
        source_orders: Vec<Order>,
        rescore_params: RescoreParams,
    ) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let RescoreParams {
            rescore,
            score_threshold,
            limit,
            params,
        } = rescore_params;

        match rescore {
            ScoringQuery::Fusion(fusion) => {
                let top_fused = Self::fusion_rescore(
                    sources,
                    source_orders,
                    fusion,
                    score_threshold.map(OrderedFloat::into_inner),
                    limit,
                )?;
                Ok(top_fused)
            }

            ScoringQuery::OrderBy(order_by) => {
                // create single scroll request for rescoring query
                let filter = filter_by_point_ids(&sources);

                // Note: score_threshold is not used in this case, as all results will have same score,
                // but different order_value
                let scroll_request = QueryScrollRequestInternal {
                    limit,
                    filter: Some(filter),
                    with_payload: false.into(),
                    with_vector: false.into(),
                    scroll_order: ScrollOrder::ByField(order_by),
                };

                self.query_scroll(&scroll_request)
            }

            ScoringQuery::Vector(query_enum) => {
                // create single search request for rescoring query
                let filter = filter_by_point_ids(&sources);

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

                self.search(search_request)
            }

            ScoringQuery::Formula(formula) => self.rescore_with_formula(
                formula,
                sources,
                limit,
                score_threshold.map(OrderedFloat::into_inner),
            ),

            ScoringQuery::Sample(sample) => match sample {
                SampleInternal::Random => {
                    // create single scroll request for rescoring query
                    let filter = filter_by_point_ids(&sources);

                    // Note: score_threshold is not used in this case, as all results will have same score and order_value
                    let scroll_request = QueryScrollRequestInternal {
                        limit,
                        filter: Some(filter),
                        with_payload: false.into(),
                        with_vector: false.into(),
                        scroll_order: ScrollOrder::Random,
                    };

                    self.query_scroll(&scroll_request)
                }
            },

            ScoringQuery::Mmr(mmr) => self.mmr_rescore(sources, mmr, limit),
            // Refused when the query is planned, see `MergePlan::validate`.
            ScoringQuery::Text(_) => Err(OperationError::service_error(
                "BM25 over a text index cannot rescore prefetches",
            )),
        }
    }

    fn fusion_rescore(
        sources: Vec<Vec<ScoredPoint>>,
        source_orders: Vec<Order>,
        fusion: FusionInternal,
        score_threshold: Option<f32>,
        limit: usize,
    ) -> OperationResult<Vec<ScoredPoint>> {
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
                score_fusion(
                    sources,
                    ScoreFusion::dbsf_weighted(weights).with_source_orders(source_orders),
                )
            }
        };

        let top_fused: Vec<_> = if let Some(score_threshold) = score_threshold {
            fused
                .into_iter()
                .take_while(|point| point.score > score_threshold)
                .take(limit)
                .collect()
        } else {
            fused.into_iter().take(limit).collect()
        };

        Ok(top_fused)
    }

    pub(crate) fn rescore_with_formula(
        &self,
        formula: ParsedFormula,
        prefetches_results: Vec<Vec<ScoredPoint>>,
        limit: usize,
        score_threshold: Option<ScoreType>,
    ) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let ctx = FormulaContext {
            formula,
            prefetches_results,
            limit,
            score_threshold,
            is_stopped: self.is_stopped.clone(),
        };

        let ctx = Arc::new(ctx);

        let rescored_results = self
            .par_map_segments(|segment| segment.read_segment().rescore_with_formula(ctx.clone()))?;

        // use aggregator with only one "batch"
        let mut aggregator = BatchResultAggregator::new(std::iter::once(limit));
        aggregator.update_point_versions(rescored_results.iter().flatten());
        aggregator.update_batch_results(0, rescored_results.into_iter().flatten());

        let top =
            aggregator.into_topk().into_iter().next().ok_or_else(|| {
                OperationError::service_error("expected first result of aggregator")
            })?;

        Ok(top)
    }

    /// Maximal Marginal Relevance rescoring
    fn mmr_rescore(
        &self,
        sources: Vec<Vec<ScoredPoint>>,
        mmr: MmrInternal,
        limit: usize,
    ) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let points_with_vector = self
            .fill_with_payload_or_vectors(
                sources,
                false.into(),
                WithVector::from(mmr.using.clone()),
            )?
            .into_iter()
            .flatten();

        let vector_data_config = self.config.vector_data_config(&mmr.using).ok_or_else(|| {
            OperationError::service_error(format!(
                "vector data config for vector {} not found",
                mmr.using,
            ))
        })?;

        // Even if we have fewer points than requested, still calculate MMR.
        let mut top_mmr = mmr_from_points_with_vector(
            points_with_vector,
            mmr,
            vector_data_config.distance,
            vector_data_config.multivector_config,
            limit,
        )?;

        // strip mmr vector. We will handle user-requested vectors at root level of request.
        for point in &mut top_mmr {
            point.vector = None;
        }

        Ok(top_mmr)
    }

    /// This function always filters deferred points.
    ///
    /// A point a search of this view located is read by offset from the segment
    /// that holds it (see [`ScoredPoint::location`]); the rest are looked up by id.
    pub(super) fn fill_with_payload_or_vectors(
        &self,
        query_response: ShardQueryResponse,
        with_payload: WithPayloadInterface,
        with_vector: WithVector,
    ) -> OperationResult<ShardQueryResponse> {
        self.check_stopped()?;
        if !with_payload.is_required() && !with_vector.is_enabled() {
            return Ok(query_response);
        }
        let with_payload = WithPayload::from(with_payload);

        let mut records_map =
            self.retrieve_located(&query_response, &with_payload, &with_vector)?;

        // Points no search of this view located, or whose location went stale:
        // read by id (deduplication happens in the searcher)
        let unlocated_point_ids: Vec<_> = query_response
            .iter()
            .flatten()
            .map(|scored_point| scored_point.id)
            .filter(|point_id| !records_map.contains_key(point_id))
            .collect();
        if !unlocated_point_ids.is_empty() {
            records_map.extend(retrieve_over(
                self.segment_arcs(),
                &unlocated_point_ids,
                &with_payload,
                &with_vector,
                &self.is_stopped,
                DeferredBehavior::VisibleOnly,
            )?);
            self.check_stopped()?;
        }

        // A point can be in several results, otherwise take the records without cloning
        let points_count: usize = query_response.iter().map(Vec::len).sum();
        let may_repeat = records_map.len() < points_count;

        // It might be possible, that we won't find all records,
        // so we need to re-collect the results
        let query_response: ShardQueryResponse = query_response
            .into_iter()
            .map(|points| {
                points
                    .into_iter()
                    .filter_map(|mut point| {
                        let record = if may_repeat {
                            records_map.get(&point.id).cloned()
                        } else {
                            records_map.remove(&point.id)
                        }?;
                        point.payload = record.payload;
                        point.vector = record.vector;
                        Some(point)
                    })
                    .collect()
            })
            .collect();

        Ok(query_response)
    }

    /// The records of the points in `query_response` that a search of this view
    /// located, read by offset from each segment. A point left out is for the
    /// caller to read by id.
    fn retrieve_located(
        &self,
        query_response: &ShardQueryResponse,
        with_payload: &WithPayload,
        with_vector: &WithVector,
    ) -> OperationResult<AHashMap<PointIdType, RecordInternal>> {
        let records_by_segment = self.par_map_segments(|segment| {
            let segment = segment.read_segment();
            let uuid = segment.segment_uuid();
            let points: Vec<_> = query_response
                .iter()
                .flatten()
                .filter_map(|point| {
                    let location = point.location.filter(|location| location.segment == uuid)?;
                    Some(PointAtOffset {
                        id: point.id,
                        offset: location.offset,
                        version: point.version,
                    })
                })
                .collect();
            if points.is_empty() {
                return Ok(AHashMap::new());
            }
            segment.retrieve_at(
                &points,
                with_payload,
                with_vector,
                &self.is_stopped,
                DeferredBehavior::VisibleOnly,
            )
        })?;
        Ok(records_by_segment
            .into_iter()
            .flatten()
            .map(|(point_id, record)| (point_id, RecordInternal::from(record)))
            .collect())
    }
}

fn take_prefetched_source<T: Default>(items: &mut [T], index: usize) -> OperationResult<T> {
    let source = items.get_mut(index).ok_or_else(|| {
        OperationError::service_error(format!("prefetched source at index {index} does not exist"))
    })?;

    Ok(mem::take(source))
}

/// Extracts point ids from sources, and creates a filter to only include those ids.
fn filter_by_point_ids(points: &[Vec<ScoredPoint>]) -> Filter {
    let point_ids: AHashSet<_> = points.iter().flatten().map(|point| point.id).collect();

    // create filter for target point ids
    Filter::new_must(segment::types::Condition::HasId(HasIdCondition::from(
        point_ids,
    )))
}

#[cfg(test)]
mod tests {
    use segment::data_types::vectors::{NamedQuery, VectorInternal};
    use segment::types::{Condition, PointIdType, SearchParams, WithPayloadInterface, WithVector};
    use shard::query::query_enum::QueryEnum;

    use super::*;
    use crate::test_helpers::{VECTOR_NAME, point, point_with_group, test_config, upsert};
    use crate::{
        EdgeConfig, EdgeOptimizersConfig, EdgeShard, PrefetchBuilder, QueryRequest,
        QueryRequestBuilder, RetrieveRequest,
    };

    fn nearest_query(value: f32) -> ScoringQuery {
        ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
            VectorInternal::from(vec![value]),
            VECTOR_NAME.to_string(),
        )))
    }

    fn nearest(limit: usize) -> QueryRequest {
        QueryRequestBuilder::new(limit)
            .query(nearest_query(1.0))
            .build()
    }

    /// Points 1..=n, dot-product scored against `[1.0]`, so ids rank highest-first.
    fn shard_with_points(dir: &tempfile::TempDir, n: u64) -> EdgeShard {
        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        upsert(&shard, (1..=n).map(point).collect());
        shard
    }

    /// The whole point of the batch: it must return exactly what the same requests return one by
    /// one, however the requests are grouped when pushed down to the segments.
    fn assert_matches_one_by_one(shard: &EdgeShard, requests: Vec<QueryRequest>) {
        let one_by_one: Vec<_> = requests
            .iter()
            .map(|request| shard.query(request.clone()).unwrap())
            .collect();

        let batched = shard
            .query_batch(crate::QueryBatchRequest::new(requests))
            .unwrap();

        assert_eq!(batched, one_by_one);
    }

    #[test]
    fn query_batch_returns_one_list_per_request() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 3);

        let batches = shard
            .query_batch(crate::QueryBatchRequest::new(vec![
                nearest(1),
                nearest(2),
                nearest(3),
            ]))
            .unwrap();

        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].len(), 1);
        assert_eq!(batches[1].len(), 2);
        assert_eq!(batches[2].len(), 3);
        // Dot product with [1.0] ranks by vector value, so highest ids first.
        assert_eq!(batches[0][0].id, 3.into());
        assert_eq!(batches[1][0].id, 3.into());
        assert_eq!(batches[1][1].id, 2.into());
    }

    #[test]
    fn query_skips_offset() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 4);

        let request = QueryRequestBuilder::new(1)
            .query(nearest_query(1.0))
            .offset(2)
            .build();
        let ids: Vec<_> = shard
            .query(request)
            .unwrap()
            .into_iter()
            .map(|point| point.id)
            .collect();

        assert_eq!(ids, vec![2.into()]);
    }

    fn max_sparse_dims_params(max_sparse_dims: usize) -> SearchParams {
        SearchParams {
            max_sparse_dims: Some(max_sparse_dims),
            ..Default::default()
        }
    }

    /// `max_sparse_dims = 0` must be rejected at the top level and inside a prefetch, as the server does.
    #[test]
    fn query_rejects_zero_max_sparse_dims() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 4);

        let top_level = QueryRequestBuilder::new(2)
            .query(nearest_query(1.0))
            .params(max_sparse_dims_params(0))
            .build();
        let prefetch = QueryRequestBuilder::new(2)
            .query(nearest_query(1.0))
            .prefetches(vec![
                PrefetchBuilder::new(2)
                    .query(nearest_query(1.0))
                    .params(max_sparse_dims_params(0))
                    .build(),
            ])
            .build();

        for request in [top_level, prefetch] {
            let error = shard.query(request).unwrap_err();
            assert!(error.to_string().contains("max_sparse_dims"), "{error}");
        }

        // A valid cut passes validation: it is a no-op on a dense query.
        let valid = QueryRequestBuilder::new(2)
            .query(nearest_query(1.0))
            .params(max_sparse_dims_params(1))
            .build();
        shard.query(valid).unwrap();
    }

    /// `exact` together with `max_sparse_dims` must be rejected at the top level and inside a
    /// prefetch, as the server does.
    #[test]
    fn query_rejects_exact_with_max_sparse_dims() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 4);

        let conflicting = || SearchParams {
            exact: true,
            max_sparse_dims: Some(1),
            ..Default::default()
        };
        let top_level = QueryRequestBuilder::new(2)
            .query(nearest_query(1.0))
            .params(conflicting())
            .build();
        let prefetch = QueryRequestBuilder::new(2)
            .query(nearest_query(1.0))
            .prefetches(vec![
                PrefetchBuilder::new(2)
                    .query(nearest_query(1.0))
                    .params(conflicting())
                    .build(),
            ])
            .build();

        for request in [top_level, prefetch] {
            let error = shard.query(request).unwrap_err();
            assert!(error.to_string().contains("max_sparse_dims"), "{error}");
        }

        // `exact` alone stays valid.
        let exact_only = QueryRequestBuilder::new(2)
            .query(nearest_query(1.0))
            .params(SearchParams {
                exact: true,
                ..Default::default()
            })
            .build();
        shard.query(exact_only).unwrap();
    }

    #[test]
    fn query_batch_empty_returns_empty() {
        let dir = tempfile::tempdir().unwrap();
        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let batches = shard
            .query_batch(crate::QueryBatchRequest::new(Vec::new()))
            .unwrap();

        assert!(batches.is_empty());
    }

    /// Requests that agree on everything but the query vector collapse into one segment call;
    /// results must still be per request.
    #[test]
    fn query_batch_groups_identical_params() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 5);

        let requests: Vec<_> = [1.0, -1.0, 3.0]
            .into_iter()
            .map(|value| {
                QueryRequestBuilder::new(2)
                    .query(nearest_query(value))
                    .build()
            })
            .collect();

        assert_matches_one_by_one(&shard, requests);
    }

    /// Requests whose params differ split into several segment calls; the results must still line
    /// up with the requests, including for a param that only differs in the middle of the batch.
    #[test]
    fn query_batch_preserves_order_across_groups() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 5);

        let only_odd_ids = Filter::new_must(Condition::HasId(HasIdCondition::from(
            [1, 3, 5]
                .map(Into::into)
                .into_iter()
                .collect::<AHashSet<_>>(),
        )));

        let requests = vec![
            // Same params as the next one: grouped together.
            QueryRequestBuilder::new(3)
                .query(nearest_query(1.0))
                .build(),
            QueryRequestBuilder::new(3)
                .query(nearest_query(2.0))
                .build(),
            // Filter, limit and offset are pushed down, so each of these starts a new group.
            QueryRequestBuilder::new(3)
                .query(nearest_query(1.0))
                .filter(only_odd_ids)
                .build(),
            QueryRequestBuilder::new(1)
                .query(nearest_query(1.0))
                .build(),
            QueryRequestBuilder::new(2)
                .query(nearest_query(1.0))
                .offset(2)
                .build(),
            // The threshold is applied to the merged result instead, so this one shares a group
            // with the request above only if the pushed-down params match — either way it must
            // be cut off for this request alone.
            QueryRequestBuilder::new(5)
                .query(nearest_query(1.0))
                .score_threshold(3.5)
                .build(),
            // Back to the params of the first group, but not adjacent to it.
            QueryRequestBuilder::new(3)
                .query(nearest_query(4.0))
                .build(),
        ];

        assert_matches_one_by_one(&shard, requests);
    }

    /// A batch of multi-leaf requests: each request contributes several searches to the same
    /// batched pass, and every root plan must pick up its own leaves.
    #[test]
    fn query_batch_resolves_prefetches_per_request() {
        let dir = tempfile::tempdir().unwrap();
        let shard = shard_with_points(&dir, 6);

        // Weighted RRF rather than DBSF: with these points DBSF produces tied fused scores, whose
        // relative order is not defined (`score_fusion` sorts the values of an `AHashMap`).
        let fusion = |limit: usize, first: f32, second: f32| {
            QueryRequestBuilder::new(limit)
                .add_prefetch(PrefetchBuilder::new(4).query(nearest_query(first)).build())
                .add_prefetch(PrefetchBuilder::new(4).query(nearest_query(second)).build())
                .query(ScoringQuery::Fusion(FusionInternal::Rrf {
                    k: 2,
                    weights: Some(vec![OrderedFloat(1.0), OrderedFloat(0.5)]),
                }))
                .build()
        };

        let requests = vec![
            fusion(3, 1.0, -1.0),
            nearest(3),
            fusion(2, 2.0, 5.0),
            // A rescore that runs its own search on top of a prefetch.
            QueryRequestBuilder::new(2)
                .add_prefetch(PrefetchBuilder::new(4).query(nearest_query(1.0)).build())
                .query(nearest_query(-1.0))
                .build(),
        ];

        assert_matches_one_by_one(&shard, requests);
    }

    /// Payload and vector fetching happens per root plan, after the shared search pass.
    #[test]
    fn query_batch_fills_payload_and_vectors_per_request() {
        let dir = tempfile::tempdir().unwrap();
        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        upsert(
            &shard,
            vec![point_with_group(1, "a"), point_with_group(2, "b")],
        );

        let requests = vec![
            QueryRequestBuilder::new(2)
                .query(nearest_query(1.0))
                .build(),
            QueryRequestBuilder::new(2)
                .query(nearest_query(1.0))
                .with_payload(WithPayloadInterface::Bool(true))
                .build(),
            QueryRequestBuilder::new(2)
                .query(nearest_query(1.0))
                .with_vector(WithVector::Bool(true))
                .build(),
        ];

        let batches = shard
            .query_batch(crate::QueryBatchRequest::new(requests))
            .unwrap();

        assert!(batches[0].iter().all(|point| point.payload.is_none()));
        assert!(batches[1].iter().all(|point| point.payload.is_some()));
        assert!(batches[2].iter().all(|point| point.vector.is_some()));
    }

    /// Payloads and vectors are read from the copy each point was scored at, by the offset its
    /// search located it at, and match a retrieve by id: across an immutable segment and the
    /// appendable one, for a point rewritten after the optimizer moved it, and through
    /// fusion and MMR.
    #[test]
    fn query_payloads_match_retrieve() {
        let dir = tempfile::tempdir().unwrap();
        let config = EdgeConfig {
            optimizers: Some(EdgeOptimizersConfig {
                indexing_threshold: Some(1),
                ..EdgeOptimizersConfig::default()
            }),
            ..test_config()
        };
        let shard = EdgeShard::new(dir.path(), config).unwrap();
        upsert(
            &shard,
            (1..=6).map(|id| point_with_group(id, "original")).collect(),
        );
        upsert(&shard, (1000..1300).map(point).collect());
        assert!(shard.optimize().unwrap(), "expected an optimization to run");
        upsert(&shard, vec![point_with_group(1, "rewritten")]);

        let with_all = |builder: QueryRequestBuilder| {
            builder
                .with_payload(WithPayloadInterface::Bool(true))
                .with_vector(WithVector::Bool(true))
                .build()
        };
        // The rewritten point 1 ranks first against `-1.0`.
        let requests = [
            with_all(QueryRequestBuilder::new(10).query(nearest_query(1.0))),
            with_all(QueryRequestBuilder::new(3).query(nearest_query(-1.0))),
            with_all(
                QueryRequestBuilder::new(5)
                    .add_prefetch(PrefetchBuilder::new(8).query(nearest_query(1.0)).build())
                    .add_prefetch(PrefetchBuilder::new(8).query(nearest_query(-1.0)).build())
                    .query(ScoringQuery::Fusion(FusionInternal::Rrf {
                        k: 2,
                        weights: None,
                    })),
            ),
            with_all(
                QueryRequestBuilder::new(4)
                    .add_prefetch(PrefetchBuilder::new(8).query(nearest_query(1.0)).build())
                    .query(ScoringQuery::Mmr(MmrInternal {
                        vector: VectorInternal::from(vec![1.0]),
                        using: VECTOR_NAME.to_string(),
                        lambda: OrderedFloat(0.5),
                        candidates_limit: 8,
                    })),
            ),
        ];

        let mut saw_rewritten = false;
        for request in requests {
            let points = shard.query(request).unwrap();
            assert!(!points.is_empty());
            let ids: Vec<PointIdType> = points.iter().map(|point| point.id).collect();
            let records = shard
                .retrieve(RetrieveRequest {
                    point_ids: ids,
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: Some(WithVector::Bool(true)),
                })
                .unwrap();
            for point in &points {
                let record = records
                    .iter()
                    .find(|record| record.id == point.id)
                    .expect("every result is retrievable");
                assert_eq!(point.payload, record.payload, "point {}", point.id);
                assert_eq!(point.vector, record.vector, "point {}", point.id);
                saw_rewritten |= point.id == PointIdType::from(1)
                    && point.payload.as_ref().is_some_and(|payload| {
                        payload.0.get("group") == Some(&serde_json::json!("rewritten"))
                    });
            }
        }
        assert!(saw_rewritten, "the rewritten point is in the results");
    }

    /// An empty shard has no segments to search, so every request gets an empty list — not a
    /// short batch.
    #[test]
    fn query_batch_without_segments_returns_a_list_per_request() {
        let dir = tempfile::tempdir().unwrap();
        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();

        let batches = shard
            .query_batch(crate::QueryBatchRequest::new(vec![nearest(1), nearest(2)]))
            .unwrap();

        assert_eq!(batches, vec![vec![], vec![]]);
    }
}
