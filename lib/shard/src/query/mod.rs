#[cfg(feature = "api")]
mod conversions;
pub mod formula;
pub mod mmr;
pub mod planned_query;
pub mod prefetch_results;
pub mod query_enum;
pub mod scroll;
pub mod text;
mod validation;

pub mod query_context;
#[cfg(test)]
mod tests;

use common::types::ScoreType;
use ordered_float::OrderedFloat;
use segment::data_types::order_by::OrderBy;
use segment::data_types::vectors::VectorInternal;
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::index::query_optimization::rescore_formula::parsed_formula::ParsedFormula;
use segment::types::*;
use serde::Serialize;

use self::query_enum::*;
use self::text::TextScoringQuery;
use crate::search::CoreSearchRequest;

/// Internal response type for a universal query request.
///
/// Capable of returning multiple intermediate results if needed, like the case of RRF (Reciprocal Rank Fusion)
pub type ShardQueryResponse = Vec<Vec<ScoredPoint>>;

/// Internal representation of a universal query request.
///
/// Direct translation of the user-facing request, but with all point ids substituted with their corresponding vectors.
///
/// For the case of formula queries, it collects conditions and variables too.
#[derive(Clone, Debug, Hash, Serialize)]
pub struct ShardQueryRequest {
    pub prefetches: Vec<ShardPrefetch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<ScoringQuery>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<Filter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score_threshold: Option<OrderedFloat<ScoreType>>,
    pub limit: usize,
    pub offset: usize,
    /// Search params for when there is no prefetch
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<SearchParams>,
    pub with_vector: WithVector,
    pub with_payload: WithPayloadInterface,
    /// Return the results of each point in every prefetch of the request
    pub with_prefetch_scores: WithPrefetchScores,
}

impl ShardQueryRequest {
    /// Results to fetch before the offset is skipped. Saturates: `limit` and `offset` come
    /// from the client unbounded.
    #[must_use]
    pub fn limit_with_offset(&self) -> usize {
        self.limit.saturating_add(self.offset)
    }

    pub fn prefetches_depth(&self) -> usize {
        self.prefetches
            .iter()
            .map(ShardPrefetch::depth)
            .max()
            .unwrap_or(0)
    }

    pub fn filter_refs(&self) -> Vec<Option<&Filter>> {
        let mut filters = vec![];
        filters.push(self.filter.as_ref());

        for prefetch in &self.prefetches {
            filters.extend(prefetch.filter_refs())
        }

        filters
    }
}

#[derive(Clone, Debug, Hash, Serialize)]
pub struct ShardPrefetch {
    pub prefetches: Vec<ShardPrefetch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<ScoringQuery>,
    pub limit: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<SearchParams>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<Filter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score_threshold: Option<OrderedFloat<ScoreType>>,
}

impl ShardPrefetch {
    pub fn depth(&self) -> usize {
        let mut depth = 1;
        for prefetch in &self.prefetches {
            depth = depth.max(prefetch.depth() + 1);
        }
        depth
    }

    fn filter_refs(&self) -> Vec<Option<&Filter>> {
        let mut filters = vec![];

        filters.push(self.filter.as_ref());

        for prefetch in &self.prefetches {
            filters.extend(prefetch.filter_refs())
        }

        filters
    }
}

/// Same as `Query`, but with the resolved vector references.
#[derive(Clone, Debug, PartialEq, Hash, Serialize)]
pub enum ScoringQuery {
    /// Score points against some vector(s)
    Vector(QueryEnum),

    /// Reciprocal rank fusion
    Fusion(FusionInternal),

    /// Order by a payload field
    OrderBy(OrderBy),

    /// Score boosting via an arbitrary formula
    Formula(ParsedFormula),

    /// Sample points
    Sample(SampleInternal),

    /// Maximal Marginal Relevance
    ///
    /// This one behaves a little differently than the other scorings, since it is two parts.
    /// It will create one nearest neighbor search in segment space and then try to resolve MMR algorithm higher up.
    ///
    /// E.g. If it is the root query of a request:
    ///   1. Performs search all the way down to segments.
    ///   2. MMR gets calculated once results reach collection level.
    Mmr(MmrInternal),

    /// BM25 over the text index of a payload field
    ///
    /// Scores the points of each shard against statistics gathered over that
    /// shard, as a leaf or as a rescore of prefetched points.
    Text(TextScoringQuery),
}

impl ScoringQuery {
    /// Get the vector name if it is scored against a vector
    pub fn get_vector_name(&self) -> Option<&VectorName> {
        match self {
            ScoringQuery::Vector(query) => Some(query.get_vector_name()),
            ScoringQuery::Mmr(mmr) => Some(&mmr.using),
            ScoringQuery::Fusion(_)
            | ScoringQuery::OrderBy(_)
            | ScoringQuery::Formula(_)
            | ScoringQuery::Sample(_)
            | ScoringQuery::Text(_) => None,
        }
    }
}

/// Returns the expected order of results, depending on the type of query.
///
/// `get_distance` resolves the distance of a named vector, for queries scored by raw vector
/// distance.
pub fn query_result_order<E>(
    query: Option<&ScoringQuery>,
    get_distance: impl FnOnce(&VectorName) -> Result<Distance, E>,
) -> Result<Option<Order>, E> {
    let order = match query {
        Some(scoring_query) => match scoring_query {
            ScoringQuery::Vector(query_enum) => {
                if query_enum.is_distance_scored() {
                    Some(get_distance(query_enum.get_vector_name())?.distance_order())
                } else {
                    Some(Order::LargeBetter)
                }
            }
            ScoringQuery::Fusion(fusion) => match fusion {
                FusionInternal::Rrf { k: _, weights: _ } | FusionInternal::Dbsf { weights: _ } => {
                    Some(Order::LargeBetter)
                }
            },
            // Score boosting formulas are always have descending order,
            // Euclidean scores can be negated within the formula
            ScoringQuery::Formula(_formula) => Some(Order::LargeBetter),
            ScoringQuery::OrderBy(order_by) => Some(Order::from(order_by.direction())),
            // Random sample does not require ordering
            ScoringQuery::Sample(SampleInternal::Random) => None,
            // MMR candidates are ordered by vector distance at shard level
            ScoringQuery::Mmr(mmr) => Some(get_distance(&mmr.using)?.distance_order()),
            ScoringQuery::Text(_) => Some(Order::LargeBetter),
        },
        None => {
            // Order by ID
            Some(Order::SmallBetter)
        }
    };
    Ok(order)
}

#[derive(Clone, Debug, PartialEq, Hash, Serialize)]
pub enum FusionInternal {
    /// Reciprocal Rank Fusion with optional weights per prefetch
    Rrf {
        k: usize,
        /// Weights for each prefetch source. Higher weight = more influence on final ranking.
        /// If None, all sources are weighted equally.
        weights: Option<Vec<ordered_float::OrderedFloat<f32>>>,
    },
    /// Distribution-based score fusion with optional weights per prefetch
    Dbsf {
        /// Weights for each prefetch source. Each source's normalized scores are multiplied
        /// by its weight before summing. If None, all sources are weighted equally.
        weights: Option<Vec<ordered_float::OrderedFloat<f32>>>,
    },
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize)]
pub enum SampleInternal {
    Random,
}

/// Maximal Marginal Relevance configuration
#[derive(Clone, Debug, PartialEq, Hash, Serialize)]
pub struct MmrInternal {
    /// Query vector, used to get the relevance of each point.
    pub vector: VectorInternal,
    /// Vector name to use for similarity computation, defaults to empty string (default vector)
    pub using: VectorNameBuf,
    /// Lambda parameter controlling diversity vs relevance trade-off (0.0 = full diversity, 1.0 = full relevance)
    pub lambda: OrderedFloat<f32>,
    /// Maximum number of candidates to preselect using nearest neighbors.
    pub candidates_limit: usize,
}

impl From<CoreSearchRequest> for ShardQueryRequest {
    fn from(value: CoreSearchRequest) -> Self {
        let CoreSearchRequest {
            query,
            filter,
            score_threshold,
            limit,
            offset,
            params,
            with_vector,
            with_payload,
        } = value;

        Self {
            prefetches: vec![],
            query: Some(ScoringQuery::Vector(query)),
            filter,
            score_threshold: score_threshold.map(OrderedFloat),
            limit,
            offset,
            params,
            with_vector: with_vector.unwrap_or_default(),
            with_payload: with_payload.unwrap_or_default(),
            with_prefetch_scores: WithPrefetchScores::DISABLED,
        }
    }
}
