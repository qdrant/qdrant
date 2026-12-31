use std::sync::Arc;
use std::time::Duration;

use segment::types::{Distance, ScoredPoint};
use shard::common::stopping_guard::StoppingGuard;
use shard::query::query_enum::QueryEnum;
use shard::search::{CoreSearchRequest, CoreSearchRequestBatch};

use super::LocalShard;
use crate::collection_manager::segments_searcher::SegmentsSearcher;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::CollectionParams;
use crate::operations::types::{CollectionError, CollectionResult};

/// Distances for each search, in request order.
///
/// A vector name that is not in the collection config is a client error.
/// Returning it keeps a query for that name from panicking the request handler
/// when segment data still has the vector (for example after a sparse snapshot
/// was recovered into a collection created without it).
fn search_distances(
    params: &CollectionParams,
    searches: &[CoreSearchRequest],
) -> CollectionResult<Vec<Distance>> {
    searches
        .iter()
        .map(|req| params.get_distance(req.query.get_vector_name()))
        .collect()
}

// Chunk requests for parallelism in certain scenarios
//
// Deeper down, each segment gets its own dedicated search thread. If this shard has just
// one segment, all requests will be executed on a single thread.
//
// To prevent this from being a bottleneck if we have a lot of requests, we can chunk the
// requests into multiple searches to allow more parallelism.
//
// For simplicity, we use a fixed chunk size. Using chunks helps to ensure our 'filter
// reuse optimization' is still properly utilized.
// See: <https://github.com/qdrant/qdrant/pull/813>
// See: <https://github.com/qdrant/qdrant/pull/6326>
const CHUNK_SIZE: usize = 16;

impl LocalShard {
    pub async fn do_search(
        &self,
        core_request: Arc<CoreSearchRequestBatch>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        if core_request.searches.is_empty() {
            return Ok(vec![]);
        }

        let skip_batching = if core_request.searches.len() <= CHUNK_SIZE {
            // Don't batch if we have few searches, prevents cloning request
            true
        } else if self.segments.read().len() > self.shared_storage_config.search_thread_count {
            // Don't batch if we have more segments than search threads
            // Not a perfect condition, but it helps to prevent consuming a lot of search threads
            // if the number of segments is large
            // Note: search threads are shared with all other search threads on this Qdrant
            // instance, and other shards also have segments. For simplicity this only considers
            // the global search thread count and local segment count.
            // See: <https://github.com/qdrant/qdrant/pull/6478>
            true
        } else {
            false
        };

        let is_stopped_guard = StoppingGuard::new();

        if skip_batching {
            return self
                .do_search_impl(
                    core_request,
                    search_runtime_handle,
                    timeout,
                    &is_stopped_guard,
                )
                .await;
        }

        // Batch if we have many searches, allows for more parallelism
        let CoreSearchRequestBatch { searches } = core_request.as_ref();

        let chunk_futures = searches
            .chunks(CHUNK_SIZE)
            .map(|chunk| {
                let core_request = CoreSearchRequestBatch {
                    searches: chunk.to_vec(),
                };
                self.do_search_impl(
                    Arc::new(core_request),
                    search_runtime_handle,
                    timeout,
                    &is_stopped_guard,
                )
            })
            .collect::<Vec<_>>();

        let results = futures::future::try_join_all(chunk_futures)
            .await?
            .into_iter()
            .flatten()
            .collect();

        Ok(results)
    }

    async fn do_search_impl(
        &self,
        core_request: Arc<CoreSearchRequestBatch>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
        is_stopped_guard: &StoppingGuard,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let start = std::time::Instant::now();
        let (query_context, distances, rescoring_strategy) = {
            let collection_config = self.collection_config.read().await;
            let query_context_opt = SegmentsSearcher::prepare_query_context(
                self.segments.clone(),
                &core_request,
                &collection_config,
                timeout,
                search_runtime_handle,
                is_stopped_guard,
            )
            .await?;

            let Some(query_context) = query_context_opt else {
                // No segments to search
                return Ok(vec![]);
            };

            // Resolve the per-request distances now, rather than cloning all collection params.
            // An unknown vector name is returned to the client instead of unwrapped later.
            let distances = search_distances(&collection_config.params, &core_request.searches)?;

            (
                query_context,
                distances,
                collection_config.rescoring_strategy,
            )
        };

        // update timeout
        let timeout = timeout.saturating_sub(start.elapsed());

        let search_request = SegmentsSearcher::search(
            self.segments.clone(),
            core_request.clone(),
            search_runtime_handle,
            true,
            rescoring_strategy,
            query_context,
            timeout,
        );

        let res = tokio::time::timeout(timeout, search_request)
            .await
            .map_err(|_| {
                log::debug!("Search timeout reached: {timeout:?}");
                // StoppingGuard takes care of setting is_stopped to true
                CollectionError::timeout(timeout, "Search")
            })??;

        let top_results = res
            .into_iter()
            .zip(core_request.searches.iter())
            .zip(distances)
            .map(|((vector_res, req), distance)| {
                let processed_res = vector_res.into_iter().map(|mut scored_point| {
                    match req.query {
                        QueryEnum::Nearest(_) => {
                            scored_point.score = distance.postprocess_score(scored_point.score);
                        }
                        // Don't post-process if we are dealing with custom scoring
                        QueryEnum::RecommendBestScore(_)
                        | QueryEnum::RecommendSumScores(_)
                        | QueryEnum::Discover(_)
                        | QueryEnum::Context(_)
                        | QueryEnum::FeedbackNaive(_) => {}
                    };
                    scored_point
                });

                if let Some(threshold) = req.score_threshold {
                    let order = req.query.score_order(distance);
                    processed_res
                        .take_while(|scored_point| {
                            order.check_threshold(scored_point.score, threshold)
                        })
                        .collect()
                } else {
                    processed_res.collect()
                }
            })
            .collect();
        Ok(top_results)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use segment::data_types::vectors::{NamedQuery, VectorInternal};
    use segment::types::Distance;
    use shard::query::query_enum::QueryEnum;
    use shard::search::CoreSearchRequest;

    use super::search_distances;
    use crate::config::CollectionParams;
    use crate::operations::types::{CollectionError, SparseVectorParams, VectorsConfig};
    use crate::operations::vector_params_builder::VectorParamsBuilder;

    fn dense_only(name: &str) -> CollectionParams {
        let mut params = CollectionParams::empty();
        params.vectors = VectorsConfig::Multi(BTreeMap::from([(
            name.to_string(),
            VectorParamsBuilder::new(2, Distance::Dot).build(),
        )]));
        params
    }

    fn request_using(name: &str) -> CoreSearchRequest {
        CoreSearchRequest {
            query: QueryEnum::Nearest(NamedQuery::new(VectorInternal::Dense(vec![1.0, 0.0]), name)),
            filter: None,
            params: None,
            limit: 10,
            offset: 0,
            with_payload: None,
            with_vector: None,
            score_threshold: None,
        }
    }

    #[test]
    fn unconfigured_vector_name_is_a_client_error() {
        let params = dense_only("d");
        let err = search_distances(&params, &[request_using("s")]).unwrap_err();
        let CollectionError::BadInput { description } = err else {
            panic!("expected bad input, got {err:?}");
        };
        assert!(
            description.contains("`s`"),
            "error should name the missing vector: {description}"
        );
        assert!(
            description.contains('d'),
            "error should name the configured vector: {description}"
        );
    }

    #[test]
    fn configured_dense_and_sparse_names_resolve() {
        let mut params = dense_only("d");
        params.sparse_vectors = Some(BTreeMap::from([(
            "s".to_string(),
            SparseVectorParams {
                index: None,
                modifier: None,
            },
        )]));

        let distances =
            search_distances(&params, &[request_using("d"), request_using("s")]).unwrap();
        assert_eq!(distances, vec![Distance::Dot, Distance::Dot]);
    }
}
