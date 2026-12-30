use std::time::Duration;

use ahash::{AHashMap, AHashSet};
use api::rest::{
    SearchMatrixOffsetsResponse, SearchMatrixPair, SearchMatrixPairsResponse,
    SearchMatrixRequestInternal,
};
use common::types::ScoreType;
use segment::data_types::vectors::DEFAULT_VECTOR_NAME;
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::types::{
    Condition, Filter, HasIdCondition, HasVectorCondition, PointIdType, VectorNameBuf,
    WithPayloadInterface, WithVector,
};

use crate::collection::Collection;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::{CollectionError, CollectionResult};
use crate::operations::universal_query::collection_query::{
    CollectionQueryRequest, Query, VectorInputInternal, VectorQuery,
};
use crate::operations::universal_query::shard_query::{
    SampleInternal, ScoringQuery, ShardQueryRequest,
};

/// Most search results to hold at once as full `ScoredPoint`s, before compacting them.
const MAX_RESULTS_PER_QUERY_BATCH: usize = 100_000;

#[derive(Debug, Default)]
pub struct CollectionSearchMatrixResponse {
    pub sample_ids: Vec<PointIdType>,       // sampled point ids
    pub nearests: Vec<Vec<MatrixNeighbor>>, // nearest sampled points for each sampled point
}

/// One of the nearest sampled points of a sampled point.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MatrixNeighbor {
    /// Offset of the neighbor in `sample_ids`
    pub offset: u32,
    pub score: ScoreType,
}

/// Internal representation of the distance matrix request, used to convert from REST and gRPC.
pub struct CollectionSearchMatrixRequest {
    pub sample_size: usize,
    pub limit_per_sample: usize,
    pub filter: Option<Filter>,
    pub using: VectorNameBuf,
}

impl CollectionSearchMatrixRequest {
    pub const DEFAULT_LIMIT_PER_SAMPLE: usize = 3;
    pub const DEFAULT_SAMPLE: usize = 10;
}

impl From<SearchMatrixRequestInternal> for CollectionSearchMatrixRequest {
    fn from(request: SearchMatrixRequestInternal) -> Self {
        let SearchMatrixRequestInternal {
            sample,
            limit,
            filter,
            using,
        } = request;
        Self {
            sample_size: sample.unwrap_or(CollectionSearchMatrixRequest::DEFAULT_SAMPLE),
            limit_per_sample: limit
                .unwrap_or(CollectionSearchMatrixRequest::DEFAULT_LIMIT_PER_SAMPLE),
            filter,
            using: using.unwrap_or_else(|| DEFAULT_VECTOR_NAME.to_owned()),
        }
    }
}

impl From<CollectionSearchMatrixResponse> for SearchMatrixOffsetsResponse {
    fn from(response: CollectionSearchMatrixResponse) -> Self {
        let CollectionSearchMatrixResponse {
            sample_ids,
            nearests,
        } = response;
        let pairs_len = nearests.iter().map(Vec::len).sum();
        let mut offsets_row = Vec::with_capacity(pairs_len);
        let mut offsets_col = Vec::with_capacity(pairs_len);
        let mut scores = Vec::with_capacity(pairs_len);
        for (row_offset, neighbors) in nearests.into_iter().enumerate() {
            for MatrixNeighbor { offset, score } in neighbors {
                offsets_row.push(row_offset as u64);
                offsets_col.push(u64::from(offset));
                scores.push(score);
            }
        }
        Self {
            offsets_row,
            offsets_col,
            scores,
            ids: sample_ids,
        }
    }
}

impl From<CollectionSearchMatrixResponse> for SearchMatrixPairsResponse {
    fn from(response: CollectionSearchMatrixResponse) -> Self {
        let CollectionSearchMatrixResponse {
            sample_ids,
            nearests,
        } = response;

        let pairs_len = nearests.iter().map(|n| n.len()).sum();
        let mut pairs = Vec::with_capacity(pairs_len);

        for (a, neighbors) in sample_ids.iter().zip(nearests) {
            for MatrixNeighbor { offset, score } in neighbors {
                pairs.push(SearchMatrixPair {
                    a: *a,
                    b: sample_ids[offset as usize],
                    score,
                });
            }
        }

        Self { pairs }
    }
}

impl From<CollectionSearchMatrixResponse> for api::grpc::qdrant::SearchMatrixPairs {
    fn from(response: CollectionSearchMatrixResponse) -> Self {
        let rest_result = SearchMatrixPairsResponse::from(response);
        let pairs = rest_result.pairs.into_iter().map(From::from).collect();
        Self { pairs }
    }
}

impl From<CollectionSearchMatrixResponse> for api::grpc::qdrant::SearchMatrixOffsets {
    fn from(response: CollectionSearchMatrixResponse) -> Self {
        let rest_result = SearchMatrixOffsetsResponse::from(response);
        Self {
            offsets_row: rest_result.offsets_row,
            offsets_col: rest_result.offsets_col,
            scores: rest_result.scores,
            ids: rest_result.ids.into_iter().map(From::from).collect(),
        }
    }
}

impl Collection {
    pub async fn search_points_matrix(
        &self,
        request: CollectionSearchMatrixRequest,
        shard_selection: ShardSelectorInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
    ) -> CollectionResult<CollectionSearchMatrixResponse> {
        let start = std::time::Instant::now();
        let CollectionSearchMatrixRequest {
            sample_size,
            limit_per_sample,
            filter,
            using,
        } = request;
        if limit_per_sample == 0 || sample_size == 0 {
            return Ok(Default::default());
        }

        self.collection_config
            .read()
            .await
            .params
            .check_vector_exists(&using)?;

        // make sure the vector is present in the point
        let has_vector = Filter::new_must(Condition::HasVector(HasVectorCondition::from(
            using.clone(),
        )));

        // merge user's filter with the has_vector filter
        let filter = Some(
            filter
                .map(|filter| filter.merge(&has_vector))
                .unwrap_or(has_vector),
        );

        // sample random points
        let sampling_query = ShardQueryRequest {
            prefetches: vec![],
            query: Some(ScoringQuery::Sample(SampleInternal::Random)),
            filter,
            score_threshold: None,
            limit: sample_size,
            offset: 0,
            params: None,
            with_vector: WithVector::Selector(vec![using.clone()]), // retrieve the vector
            with_payload: Default::default(),
            with_prefetch_scores: WithPrefetchScores::DISABLED,
        };

        let mut sampled_points = self
            .query(
                sampling_query,
                read_consistency,
                routing_token,
                shard_selection.clone(),
                timeout,
            )
            .await?;

        // if we have less than 2 points, we can't build a matrix
        if sampled_points.len() < 2 {
            return Ok(CollectionSearchMatrixResponse::default());
        }

        sampled_points.truncate(sample_size);
        // sort by id for a deterministic order
        sampled_points.sort_unstable_by_key(|p| p.id);

        // collect the sampled point ids in the same order
        let sampled_point_ids: Vec<_> = sampled_points.iter().map(|p| p.id).collect();

        // the searches only look within the sample, so there are no more neighbors than this
        let limit_per_sample = limit_per_sample.min(sampled_point_ids.len() - 1);

        let offset_by_id: AHashMap<PointIdType, u32> = sampled_point_ids
            .iter()
            .enumerate()
            .map(|(offset, id)| {
                let offset = u32::try_from(offset).map_err(|_| {
                    CollectionError::bad_request("distance matrix sample is too large")
                })?;
                Ok((*id, offset))
            })
            .collect::<CollectionResult<_>>()?;

        // filter to only include the sampled points in the search
        // use the same filter for all requests to leverage batch search
        let filter = Filter::new_must(Condition::HasId(HasIdCondition::from(
            sampled_point_ids.iter().copied().collect::<AHashSet<_>>(),
        )));

        // We know by construction that lookup_from is not used in the queries
        // so can use placeholder closure here
        let collection_by_name = |_name: String| async move { None };

        // Perform nearest neighbor search for each sampled point, in batches. Keep only the
        // offset and score of each result: a `ScoredPoint` is many times larger, and there can be
        // `sample * limit` of them.
        let queries_per_batch = (MAX_RESULTS_PER_QUERY_BATCH / (limit_per_sample + 1)).max(1);
        let mut nearests = Vec::with_capacity(sampled_points.len());

        for batch in sampled_points.chunks(queries_per_batch) {
            let queries = batch
                .iter()
                .map(|point| {
                    let vector = point
                        .vector
                        .as_ref()
                        .and_then(|v| v.get(&using))
                        .map(|v| v.to_owned())
                        .expect("Vector not found in the point");

                    // nearest query on the sample vector
                    let query =
                        Query::Vector(VectorQuery::Nearest(VectorInputInternal::Vector(vector)));

                    let query_request = CollectionQueryRequest {
                        prefetch: vec![],
                        query: Some(query),
                        using: using.clone(),
                        filter: Some(filter.clone()),
                        score_threshold: None,
                        limit: limit_per_sample + 1, // +1 to exclude the point itself afterward
                        offset: 0,
                        params: None,
                        with_vector: WithVector::Bool(false),
                        with_payload: WithPayloadInterface::Bool(false),
                        lookup_from: None,
                        filter_from: None,
                        with_prefetch_scores: WithPrefetchScores::DISABLED,
                    };

                    (query_request, shard_selection.clone())
                })
                .collect();

            // update timeout
            let timeout = timeout.map(|timeout| timeout.saturating_sub(start.elapsed()));

            let results = self
                .query_batch(
                    queries,
                    collection_by_name,
                    read_consistency,
                    routing_token,
                    timeout,
                )
                .await?;

            for scored_points in results {
                let row = nearests.len();
                let mut neighbors = Vec::with_capacity(scored_points.len());
                for scored_point in scored_points {
                    let offset = *offset_by_id.get(&scored_point.id).ok_or_else(|| {
                        CollectionError::service_error("nearest point is not in the sample")
                    })?;
                    // skip the sampled point itself
                    if offset as usize != row {
                        neighbors.push(MatrixNeighbor {
                            offset,
                            score: scored_point.score,
                        });
                    }
                }
                // if the point itself was not found, drop the lowest score
                neighbors.truncate(limit_per_sample);
                nearests.push(neighbors);
            }
        }

        Ok(CollectionSearchMatrixResponse {
            sample_ids: sampled_point_ids,
            nearests,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn neighbor(offset: u32, score: f32) -> MatrixNeighbor {
        MatrixNeighbor { offset, score }
    }

    // 3 samples, 2 results per sample
    fn fixture_response() -> CollectionSearchMatrixResponse {
        CollectionSearchMatrixResponse {
            sample_ids: vec![1.into(), 2.into(), 3.into()],
            nearests: vec![
                vec![neighbor(0, 0.2), neighbor(1, 0.1)],
                vec![neighbor(1, 0.4), neighbor(2, 0.3)],
                vec![neighbor(0, 0.6), neighbor(2, 0.5)],
            ],
        }
    }

    #[test]
    fn test_matrix_pairs_response_conversion() {
        let response = fixture_response();
        let expected = SearchMatrixPairsResponse {
            pairs: vec![
                SearchMatrixPair::new(1, 1, 0.2),
                SearchMatrixPair::new(1, 2, 0.1),
                SearchMatrixPair::new(2, 2, 0.4),
                SearchMatrixPair::new(2, 3, 0.3),
                SearchMatrixPair::new(3, 1, 0.6),
                SearchMatrixPair::new(3, 3, 0.5),
            ],
        };

        let actual = SearchMatrixPairsResponse::from(response);
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_matrix_offsets_response_conversion() {
        let response = fixture_response();
        let expected = SearchMatrixOffsetsResponse {
            offsets_row: vec![0, 0, 1, 1, 2, 2],
            offsets_col: vec![0, 1, 1, 2, 0, 2],
            scores: vec![0.2, 0.1, 0.4, 0.3, 0.6, 0.5],
            ids: vec![1.into(), 2.into(), 3.into()],
        };

        let actual = SearchMatrixOffsetsResponse::from(response);
        assert_eq!(actual, expected);
    }
}
