use std::sync::Arc;
use std::time::{Duration, Instant};

use segment::types::{ScoredPoint, WithPayload, WithPayloadInterface, WithVector};
use shard::search::{CoreSearchRequest, CoreSearchRequestBatch};

use super::LocalShard;
use crate::collection_manager::segments_searcher::SegmentsSearcher;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::types::{CollectionError, CollectionResult};

impl LocalShard {
    /// Fetches the payload and/or vectors of `points`, the results of `search`, if required.
    ///
    /// The search does not read them itself, as each segment would do so for points that don't
    /// make it to the final result. But then a point can be updated after it was scored, and its
    /// score must not be returned with the payload and vectors of another version. So only the
    /// copies that were scored are read. If some of them are gone, the search runs again and
    /// reads payload and vectors under the same segment lock as it scores the points.
    ///
    /// The whole search is repeated, not only for the points that changed: with their new scores
    /// other points may belong to the result instead.
    pub(crate) async fn fill_search_result(
        &self,
        search: &CoreSearchRequest,
        points: Vec<ScoredPoint>,
        with_payload: WithPayloadInterface,
        with_vector: WithVector,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        if points.is_empty() || (!with_payload.is_required() && !with_vector.is_enabled()) {
            return Ok(points);
        }

        let start = Instant::now();
        let points = Arc::new(points);
        let mut records = tokio::time::timeout(
            timeout,
            SegmentsSearcher::retrieve_scored(
                self.segments.clone(),
                points.clone(),
                WithPayload::from(&with_payload),
                with_vector.clone(),
                search_runtime_handle,
                timeout,
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "retrieve"))??;

        let filled: Option<Vec<_>> = Arc::unwrap_or_clone(points)
            .into_iter()
            .map(|mut point| {
                let record = records.remove(&point.id)?;
                point.payload = record.payload;
                point.vector = record.vector;
                Some(point)
            })
            .collect();
        if let Some(filled) = filled {
            return Ok(filled);
        }

        let CoreSearchRequest {
            query,
            filter,
            params,
            limit,
            offset,
            with_payload: _,
            with_vector: _,
            score_threshold,
        } = search.clone();
        let search = CoreSearchRequest {
            query,
            filter,
            params,
            limit,
            offset,
            with_payload: Some(with_payload),
            with_vector: Some(with_vector),
            score_threshold,
        };
        self.do_search(
            Arc::new(CoreSearchRequestBatch {
                searches: vec![search],
            }),
            search_runtime_handle,
            timeout.saturating_sub(start.elapsed()),
        )
        .await?
        .pop()
        .ok_or_else(|| {
            CollectionError::service_error(
                "Repeated search didn't return expected batch of results",
            )
        })
    }
}
