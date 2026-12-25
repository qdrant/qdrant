use api::conversions::json::json_path_from_proto;
use api::{grpc, rest};
use itertools::Itertools;
use ordered_float::OrderedFloat;
use segment::common::operation_error::OperationError;
use segment::common::reciprocal_rank_fusion::DEFAULT_RRF_K;
use segment::data_types::order_by::OrderBy;
use segment::data_types::vectors::{
    DEFAULT_VECTOR_NAME, NamedQuery, NamedVectorStruct, VectorInternal,
};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::index::field_index::full_text_index::Bm25Params;
use segment::index::query_optimization::rescore_formula::parsed_formula::{
    DecayKind, ParsedFormula,
};
use segment::types::{Filter, SearchParams, VectorNameBuf, WithPayloadInterface, WithVector};
use segment::vector_storage::query::{
    ContextQuery, DiscoverQuery, FeedbackItem, NaiveFeedbackCoefficients, NaiveFeedbackQuery,
    RecoQuery,
};

use crate::query::formula::*;
use crate::query::query_enum::*;
use crate::query::text::TextScoringQuery;
use crate::query::{
    FusionInternal, MmrInternal, SampleInternal, ScoringQuery, ShardPrefetch, ShardQueryRequest,
};

impl From<rest::schema::SearchRequestInternal> for ShardQueryRequest {
    fn from(value: rest::schema::SearchRequestInternal) -> Self {
        let rest::schema::SearchRequestInternal {
            vector,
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
            query: Some(ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::from(
                NamedVectorStruct::from(vector),
            )))),
            filter,
            score_threshold: score_threshold.map(OrderedFloat),
            limit,
            offset: offset.unwrap_or_default(),
            params,
            with_vector: with_vector.unwrap_or_default(),
            with_payload: with_payload.unwrap_or_default(),
            with_prefetch_scores: WithPrefetchScores::DISABLED,
        }
    }
}

impl TryFrom<grpc::QueryShardPoints> for ShardQueryRequest {
    type Error = tonic::Status;

    fn try_from(value: grpc::QueryShardPoints) -> Result<Self, Self::Error> {
        let grpc::QueryShardPoints {
            prefetch,
            query,
            using,
            filter,
            limit,
            params,
            score_threshold,
            offset,
            with_payload,
            with_vectors,
            with_prefetch_scores,
        } = value;

        let request = Self {
            prefetches: prefetch
                .into_iter()
                .map(ShardPrefetch::try_from)
                .try_collect()?,
            query: query
                .map(|query| ScoringQuery::try_from_grpc_query(query, using))
                .transpose()?,
            filter: filter.map(Filter::try_from).transpose()?,
            score_threshold: score_threshold.map(OrderedFloat),
            limit: limit as usize,
            offset: offset as usize,
            params: params.map(SearchParams::try_from).transpose()?,
            with_vector: with_vectors
                .map(WithVector::from)
                .unwrap_or(WithVector::Bool(false)),
            with_payload: with_payload
                .map(WithPayloadInterface::try_from)
                .transpose()?
                .unwrap_or(WithPayloadInterface::Bool(true)),
            with_prefetch_scores: with_prefetch_scores
                .map(WithPrefetchScores::from)
                .unwrap_or(WithPrefetchScores::DISABLED),
        };

        Ok(request)
    }
}

impl From<ShardQueryRequest> for grpc::QueryShardPoints {
    fn from(value: ShardQueryRequest) -> Self {
        let ShardQueryRequest {
            prefetches,
            query,
            filter,
            score_threshold,
            limit,
            offset,
            params,
            with_vector,
            with_payload,
            with_prefetch_scores,
        } = value;

        Self {
            prefetch: prefetches
                .into_iter()
                .map(grpc::query_shard_points::Prefetch::from)
                .collect(),
            using: query
                .as_ref()
                .and_then(|query| query.get_vector_name().map(ToOwned::to_owned)),
            query: query.map(From::from),
            filter: filter.map(grpc::Filter::from),
            params: params.map(grpc::SearchParams::from),
            score_threshold: score_threshold.map(OrderedFloat::into_inner),
            limit: limit as u64,
            offset: offset as u64,
            with_payload: Some(grpc::WithPayloadSelector::from(with_payload)),
            with_vectors: Some(grpc::WithVectorsSelector::from(with_vector)),
            with_prefetch_scores: with_prefetch_scores
                .is_enabled()
                .then(|| grpc::WithPrefetchScoresSelector::from(with_prefetch_scores)),
        }
    }
}

impl From<ShardPrefetch> for grpc::query_shard_points::Prefetch {
    fn from(value: ShardPrefetch) -> Self {
        let ShardPrefetch {
            prefetches,
            query,
            limit,
            params,
            filter,
            score_threshold,
        } = value;
        Self {
            prefetch: prefetches.into_iter().map(Self::from).collect(),
            using: query
                .as_ref()
                .and_then(|query| query.get_vector_name().map(ToOwned::to_owned)),
            query: query.map(From::from),
            filter: filter.map(grpc::Filter::from),
            params: params.map(grpc::SearchParams::from),
            score_threshold: score_threshold.map(OrderedFloat::into_inner),
            limit: limit as u64,
        }
    }
}

impl TryFrom<grpc::query_shard_points::Prefetch> for ShardPrefetch {
    type Error = tonic::Status;

    fn try_from(value: grpc::query_shard_points::Prefetch) -> Result<Self, Self::Error> {
        shard_prefetch_from_grpc(value, 0)
    }
}

/// Convert an internal gRPC prefetch into a [`ShardPrefetch`], tracking the
/// current nesting `depth` so over-deep prefetch trees are rejected before the
/// recursion overflows the stack. See [`grpc::conversions::MAX_PREFETCH_NESTING`].
fn shard_prefetch_from_grpc(
    value: grpc::query_shard_points::Prefetch,
    depth: usize,
) -> Result<ShardPrefetch, tonic::Status> {
    grpc::conversions::check_prefetch_nesting(depth)?;

    let grpc::query_shard_points::Prefetch {
        prefetch,
        query,
        limit,
        params,
        filter,
        score_threshold,
        using,
    } = value;

    let shard_prefetch = ShardPrefetch {
        prefetches: prefetch
            .into_iter()
            .map(|prefetch| shard_prefetch_from_grpc(prefetch, depth + 1))
            .try_collect()?,
        query: query
            .map(|query| ScoringQuery::try_from_grpc_query(query, using))
            .transpose()?,
        limit: limit as usize,
        params: params.map(SearchParams::try_from).transpose()?,
        filter: filter.map(Filter::try_from).transpose()?,
        score_threshold: score_threshold.map(OrderedFloat),
    };

    Ok(shard_prefetch)
}

impl From<rest::Fusion> for FusionInternal {
    fn from(value: rest::Fusion) -> Self {
        match value {
            rest::Fusion::Rrf => FusionInternal::Rrf {
                k: DEFAULT_RRF_K,
                weights: None,
            },
            rest::Fusion::Dbsf => FusionInternal::Dbsf { weights: None },
        }
    }
}

impl From<rest::Rrf> for FusionInternal {
    fn from(value: rest::Rrf) -> Self {
        let rest::Rrf { k, weights } = value;
        FusionInternal::Rrf {
            k: k.unwrap_or(DEFAULT_RRF_K),
            weights: weights.map(|w| w.into_iter().map(OrderedFloat).collect()),
        }
    }
}

impl From<rest::Dbsf> for FusionInternal {
    fn from(value: rest::Dbsf) -> Self {
        let rest::Dbsf { weights } = value;
        FusionInternal::Dbsf {
            weights: weights.map(|w| w.into_iter().map(OrderedFloat).collect()),
        }
    }
}

impl From<grpc::Fusion> for FusionInternal {
    fn from(fusion: grpc::Fusion) -> Self {
        match fusion {
            grpc::Fusion::Rrf => FusionInternal::Rrf {
                k: DEFAULT_RRF_K,
                weights: None,
            },
            grpc::Fusion::Dbsf => FusionInternal::Dbsf { weights: None },
        }
    }
}

impl TryFrom<grpc::Rrf> for FusionInternal {
    type Error = tonic::Status;

    fn try_from(rrf: grpc::Rrf) -> Result<Self, Self::Error> {
        let grpc::Rrf { k, weights } = rrf;
        let weights = if weights.is_empty() {
            None
        } else {
            Some(weights.into_iter().map(OrderedFloat).collect())
        };
        Ok(FusionInternal::Rrf {
            k: k.map(|k| k as usize).unwrap_or(DEFAULT_RRF_K),
            weights,
        })
    }
}

impl From<grpc::Dbsf> for FusionInternal {
    fn from(dbsf: grpc::Dbsf) -> Self {
        let grpc::Dbsf { weights } = dbsf;
        let weights = if weights.is_empty() {
            None
        } else {
            Some(weights.into_iter().map(OrderedFloat).collect())
        };
        FusionInternal::Dbsf { weights }
    }
}

impl TryFrom<i32> for FusionInternal {
    type Error = tonic::Status;

    fn try_from(fusion: i32) -> Result<Self, Self::Error> {
        let fusion = grpc::Fusion::try_from(fusion).map_err(|_| {
            tonic::Status::invalid_argument(format!("invalid fusion type value {fusion}",))
        })?;

        Ok(FusionInternal::from(fusion))
    }
}

impl From<FusionInternal> for grpc::Query {
    fn from(fusion: FusionInternal) -> Self {
        use grpc::query::Variant as QueryVariant;
        use grpc::{Dbsf, Fusion, Query, Rrf};

        match fusion {
            // Avoid breaking rolling upgrade by keeping case of k==2 and no weights as Fusion::Rrf
            FusionInternal::Rrf { k, weights: None } if k == DEFAULT_RRF_K => Query {
                variant: Some(QueryVariant::Fusion(i32::from(Fusion::Rrf))),
            },
            FusionInternal::Rrf { k, weights } => Query {
                variant: Some(QueryVariant::Rrf(Rrf {
                    k: Some(k as u32),
                    weights: weights
                        .map(|w| w.into_iter().map(|f| f.into_inner()).collect())
                        .unwrap_or_default(),
                })),
            },
            // Avoid breaking rolling upgrade by keeping case of no weights as Fusion::Dbsf
            FusionInternal::Dbsf { weights: None } => Query {
                variant: Some(QueryVariant::Fusion(i32::from(Fusion::Dbsf))),
            },
            FusionInternal::Dbsf {
                weights: Some(weights),
            } => Query {
                variant: Some(QueryVariant::Dbsf(Dbsf {
                    weights: weights.into_iter().map(|f| f.into_inner()).collect(),
                })),
            },
        }
    }
}

impl From<FusionInternal> for grpc::query_shard_points::Query {
    fn from(fusion: FusionInternal) -> Self {
        use grpc::query_shard_points::Query;
        use grpc::query_shard_points::query::Score;
        use grpc::{Dbsf, Fusion, Rrf};

        match fusion {
            // Avoid breaking rolling upgrade by keeping case of k==2 and no weights as Fusion::Rrf
            FusionInternal::Rrf { k, weights: None } if k == DEFAULT_RRF_K => Query {
                score: Some(Score::Fusion(i32::from(Fusion::Rrf))),
            },
            FusionInternal::Rrf { k, weights } => Query {
                score: Some(Score::Rrf(Rrf {
                    k: Some(k as u32),
                    weights: weights
                        .map(|w| w.into_iter().map(|f| f.into_inner()).collect())
                        .unwrap_or_default(),
                })),
            },
            // Avoid breaking rolling upgrade by keeping case of no weights as Fusion::Dbsf
            FusionInternal::Dbsf { weights: None } => Query {
                score: Some(Score::Fusion(i32::from(Fusion::Dbsf))),
            },
            FusionInternal::Dbsf {
                weights: Some(weights),
            } => Query {
                score: Some(Score::Dbsf(Dbsf {
                    weights: weights.into_iter().map(|f| f.into_inner()).collect(),
                })),
            },
        }
    }
}

impl From<rest::Sample> for SampleInternal {
    fn from(value: rest::Sample) -> Self {
        match value {
            rest::Sample::Random => SampleInternal::Random,
        }
    }
}

impl From<grpc::Sample> for SampleInternal {
    fn from(value: grpc::Sample) -> Self {
        match value {
            grpc::Sample::Random => SampleInternal::Random,
        }
    }
}

impl TryFrom<i32> for SampleInternal {
    type Error = tonic::Status;

    fn try_from(sample: i32) -> Result<Self, Self::Error> {
        let sample = grpc::Sample::try_from(sample).map_err(|_| {
            tonic::Status::invalid_argument(format!("invalid sample type value {sample}",))
        })?;

        Ok(SampleInternal::from(sample))
    }
}

impl From<SampleInternal> for grpc::Sample {
    fn from(value: SampleInternal) -> Self {
        match value {
            SampleInternal::Random => grpc::Sample::Random,
        }
    }
}

impl ScoringQuery {
    fn try_from_grpc_query(
        query: grpc::query_shard_points::Query,
        using: Option<VectorNameBuf>,
    ) -> Result<Self, tonic::Status> {
        let score = query
            .score
            .ok_or_else(|| tonic::Status::invalid_argument("missing field: score"))?;
        let scoring_query = match score {
            grpc::query_shard_points::query::Score::Vector(query) => {
                ScoringQuery::Vector(QueryEnum::from_grpc_raw_query(query, using)?)
            }
            grpc::query_shard_points::query::Score::Fusion(fusion) => {
                ScoringQuery::Fusion(FusionInternal::try_from(fusion)?)
            }
            grpc::query_shard_points::query::Score::Rrf(rrf) => {
                ScoringQuery::Fusion(FusionInternal::try_from(rrf)?)
            }
            grpc::query_shard_points::query::Score::Dbsf(dbsf) => {
                ScoringQuery::Fusion(FusionInternal::from(dbsf))
            }
            grpc::query_shard_points::query::Score::OrderBy(order_by) => {
                ScoringQuery::OrderBy(OrderBy::try_from(order_by)?)
            }
            grpc::query_shard_points::query::Score::Sample(sample) => {
                ScoringQuery::Sample(SampleInternal::try_from(sample)?)
            }
            grpc::query_shard_points::query::Score::Formula(formula) => ScoringQuery::Formula(
                ParsedFormula::try_from(FormulaInternal::try_from(formula)?).map_err(|e| {
                    tonic::Status::invalid_argument(format!("failed to parse formula: {e}"))
                })?,
            ),
            grpc::query_shard_points::query::Score::Mmr(grpc::MmrInternal {
                vector,
                lambda,
                candidates_limit,
            }) => {
                let vector = vector
                    .ok_or_else(|| tonic::Status::invalid_argument("missing field: mmr.vector"))?;
                let vector = VectorInternal::try_from(vector)?;
                ScoringQuery::Mmr(MmrInternal {
                    vector,
                    using: using.unwrap_or_else(|| DEFAULT_VECTOR_NAME.to_string()),
                    lambda: OrderedFloat(lambda),
                    candidates_limit: candidates_limit as usize,
                })
            }
            grpc::query_shard_points::query::Score::Text(grpc::TextScoringInternal {
                field,
                text,
                k1,
                b,
            }) => ScoringQuery::Text(TextScoringQuery {
                field: json_path_from_proto(&field)?,
                text,
                params: Bm25Params { k1, b },
            }),
        };

        Ok(scoring_query)
    }
}

impl From<ScoringQuery> for grpc::query_shard_points::Query {
    fn from(value: ScoringQuery) -> Self {
        use grpc::query_shard_points::query::Score;

        match value {
            ScoringQuery::Vector(query) => Self {
                score: Some(Score::Vector(grpc::RawQuery::from(query))),
            },
            ScoringQuery::Fusion(fusion) => Self::from(fusion),
            ScoringQuery::OrderBy(order_by) => Self {
                score: Some(Score::OrderBy(grpc::OrderBy::from(order_by))),
            },
            ScoringQuery::Formula(parsed_formula) => Self {
                score: Some(Score::Formula(grpc::Formula::from_parsed(parsed_formula))),
            },
            ScoringQuery::Sample(sample) => Self {
                score: Some(Score::Sample(grpc::Sample::from(sample) as i32)),
            },
            ScoringQuery::Mmr(MmrInternal {
                vector,
                using: _,
                lambda,
                candidates_limit,
            }) => Self {
                score: Some(Score::Mmr(grpc::MmrInternal {
                    vector: Some(grpc::RawVector::from(vector)),
                    lambda: lambda.into_inner(),
                    candidates_limit: candidates_limit as u32,
                })),
            },
            ScoringQuery::Text(TextScoringQuery {
                field,
                text,
                params: Bm25Params { k1, b },
            }) => Self {
                score: Some(Score::Text(grpc::TextScoringInternal {
                    field: field.to_string(),
                    text,
                    k1,
                    b,
                })),
            },
        }
    }
}

impl From<QueryEnum> for grpc::QueryEnum {
    fn from(value: QueryEnum) -> Self {
        match value {
            QueryEnum::Nearest(vector) => grpc::QueryEnum {
                query: Some(grpc::query_enum::Query::NearestNeighbors(
                    grpc::Vector::from(vector.query),
                )),
            },
            QueryEnum::RecommendBestScore(named) => grpc::QueryEnum {
                query: Some(grpc::query_enum::Query::RecommendBestScore(
                    grpc::RecoQuery::from(named.query),
                )),
            },
            QueryEnum::RecommendSumScores(named) => grpc::QueryEnum {
                query: Some(grpc::query_enum::Query::RecommendSumScores(
                    grpc::RecoQuery::from(named.query),
                )),
            },
            QueryEnum::Discover(named) => grpc::QueryEnum {
                query: Some(grpc::query_enum::Query::Discover(grpc::DiscoveryQuery {
                    target: Some(named.query.target.into()),
                    context: named
                        .query
                        .pairs
                        .into_iter()
                        .map(|pair| grpc::ContextPair {
                            positive: Some(pair.positive.into()),
                            negative: Some(pair.negative.into()),
                        })
                        .collect(),
                })),
            },
            QueryEnum::Context(named) => grpc::QueryEnum {
                query: Some(grpc::query_enum::Query::Context(grpc::ContextQuery {
                    context: named
                        .query
                        .pairs
                        .into_iter()
                        .map(|pair| grpc::ContextPair {
                            positive: Some(pair.positive.into()),
                            negative: Some(pair.negative.into()),
                        })
                        .collect(),
                })),
            },
            QueryEnum::FeedbackNaive(_named) => {
                // This conversion only happens for search/recommend/discover dedicated endpoints. Feedback does not have one.
                unimplemented!("there is no specialized feedback endpoint")
            }
        }
    }
}

impl QueryEnum {
    pub fn from_grpc_raw_query(
        raw_query: grpc::RawQuery,
        using: Option<VectorNameBuf>,
    ) -> Result<QueryEnum, tonic::Status> {
        use grpc::raw_query::Variant;

        let variant = raw_query
            .variant
            .ok_or_else(|| tonic::Status::invalid_argument("missing field: variant"))?;

        let query_enum = match variant {
            Variant::Nearest(nearest) => {
                let vector = VectorInternal::try_from(nearest)?;
                let name = match (using, &vector) {
                    (None, VectorInternal::Sparse(_)) => {
                        return Err(tonic::Status::invalid_argument(
                            "Sparse vector must have a name",
                        ));
                    }

                    (
                        Some(name),
                        VectorInternal::MultiDense(_)
                        | VectorInternal::Sparse(_)
                        | VectorInternal::Dense(_),
                    ) => name,

                    (None, VectorInternal::MultiDense(_) | VectorInternal::Dense(_)) => {
                        DEFAULT_VECTOR_NAME.to_owned()
                    }
                };

                let named_vector = NamedQuery::new(vector, name);
                QueryEnum::Nearest(named_vector)
            }
            Variant::RecommendBestScore(recommend) => QueryEnum::RecommendBestScore(NamedQuery {
                query: RecoQuery::try_from(recommend)?,
                using,
            }),
            Variant::RecommendSumScores(recommend) => QueryEnum::RecommendSumScores(NamedQuery {
                query: RecoQuery::try_from(recommend)?,
                using,
            }),
            Variant::Discover(discover) => QueryEnum::Discover(NamedQuery {
                query: DiscoverQuery::try_from(discover)?,
                using,
            }),
            Variant::Context(context) => QueryEnum::Context(NamedQuery {
                query: ContextQuery::try_from(context)?,
                using,
            }),
            Variant::Feedback(grpc::raw_query::Feedback {
                target,
                feedback,
                strategy,
            }) => {
                let strategy = strategy
                    .and_then(|strategy| strategy.variant)
                    .ok_or_else(|| {
                        tonic::Status::invalid_argument("feedback strategy is required")
                    })?;

                let target = VectorInternal::try_from(
                    target.ok_or_else(|| tonic::Status::invalid_argument("No target provided"))?,
                )?;
                let feedback = feedback
                    .into_iter()
                    .map(<FeedbackItem<VectorInternal>>::try_from)
                    .collect::<Result<Vec<_>, _>>()?;

                match strategy {
                    grpc::feedback_strategy::Variant::Naive(strategy) => {
                        let feedback_query = NaiveFeedbackQuery {
                            target,
                            feedback,
                            coefficients: NaiveFeedbackCoefficients::from(strategy),
                        };
                        let named = NamedQuery {
                            query: feedback_query,
                            using,
                        };
                        QueryEnum::FeedbackNaive(named)
                    }
                }
            }
        };

        Ok(query_enum)
    }
}

impl From<QueryEnum> for grpc::RawQuery {
    fn from(query: QueryEnum) -> Self {
        use grpc::raw_query::Variant;

        let variant = match query {
            QueryEnum::Nearest(named) => Variant::Nearest(grpc::RawVector::from(named.query)),
            QueryEnum::RecommendBestScore(named) => {
                Variant::RecommendBestScore(grpc::raw_query::Recommend::from(named.query))
            }
            QueryEnum::RecommendSumScores(named) => {
                Variant::RecommendSumScores(grpc::raw_query::Recommend::from(named.query))
            }
            QueryEnum::Discover(named) => {
                Variant::Discover(grpc::raw_query::Discovery::from(named.query))
            }
            QueryEnum::Context(named) => {
                Variant::Context(grpc::raw_query::Context::from(named.query))
            }
            QueryEnum::FeedbackNaive(named) => {
                Variant::Feedback(grpc::raw_query::Feedback::from(named.query))
            }
        };

        grpc::RawQuery {
            variant: Some(variant),
        }
    }
}

impl TryFrom<rest::FormulaQuery> for FormulaInternal {
    type Error = OperationError;

    fn try_from(value: rest::FormulaQuery) -> Result<Self, Self::Error> {
        let rest::FormulaQuery { formula, defaults } = value;

        Ok(FormulaInternal {
            formula: ExpressionInternal::try_from(formula)?,
            defaults,
        })
    }
}

impl TryFrom<grpc::Formula> for FormulaInternal {
    type Error = tonic::Status;

    fn try_from(formula: grpc::Formula) -> Result<Self, Self::Error> {
        let grpc::Formula {
            expression,
            defaults,
        } = formula;

        let expression = expression
            .ok_or_else(|| tonic::Status::invalid_argument("missing field: expression"))?;

        let expression = ExpressionInternal::try_from(expression)?;
        let defaults = defaults
            .into_iter()
            .map(|(key, value)| {
                let value = api::conversions::json::proto_to_json(value)?;
                Result::<_, tonic::Status>::Ok((key, value))
            })
            .try_collect()?;

        Ok(Self {
            formula: expression,
            defaults,
        })
    }
}

impl TryFrom<rest::Expression> for ExpressionInternal {
    type Error = OperationError;

    fn try_from(value: rest::Expression) -> Result<Self, Self::Error> {
        expression_from_rest(value, 0)
    }
}

/// Convert a REST expression into an internal one, tracking the current nesting
/// `depth` so over-deep expressions are rejected before the recursion overflows
/// the stack. Same limit as the gRPC conversion, so a request that is accepted
/// locally is also accepted by a peer when it is forwarded to a remote shard over
/// gRPC. See [`grpc::conversions::MAX_EXPRESSION_NESTING`].
fn expression_from_rest(
    value: rest::Expression,
    depth: usize,
) -> Result<ExpressionInternal, OperationError> {
    use grpc::conversions::MAX_EXPRESSION_NESTING;

    if depth > MAX_EXPRESSION_NESTING {
        return Err(OperationError::validation_error(format!(
            "Formula expression is nested too deep, the maximum nesting depth is {MAX_EXPRESSION_NESTING}",
        )));
    }

    // Convert a direct sub-expression, one level deeper
    let child = |expression: rest::Expression| expression_from_rest(expression, depth + 1);

    let expression = match value {
        rest::Expression::Constant(c) => ExpressionInternal::Constant(c),
        rest::Expression::Variable(key) => ExpressionInternal::Variable(key),
        rest::Expression::Condition(condition) => ExpressionInternal::Condition(condition),
        rest::Expression::GeoDistance(rest::GeoDistance {
            geo_distance: rest::GeoDistanceParams { origin, to },
        }) => ExpressionInternal::GeoDistance { origin, to },
        rest::Expression::Datetime(rest::DatetimeExpression { datetime }) => {
            ExpressionInternal::Datetime(datetime)
        }
        rest::Expression::DatetimeKey(rest::DatetimeKeyExpression { datetime_key }) => {
            ExpressionInternal::DatetimeKey(datetime_key)
        }
        rest::Expression::Mult(rest::MultExpression { mult: exprs }) => {
            ExpressionInternal::Mult(exprs.into_iter().map(child).try_collect()?)
        }
        rest::Expression::Sum(rest::SumExpression { sum: exprs }) => {
            ExpressionInternal::Sum(exprs.into_iter().map(child).try_collect()?)
        }
        rest::Expression::Max(rest::MaxExpression { max: exprs }) => {
            ExpressionInternal::Max(exprs.into_iter().map(child).try_collect()?)
        }
        rest::Expression::Min(rest::MinExpression { min: exprs }) => {
            ExpressionInternal::Min(exprs.into_iter().map(child).try_collect()?)
        }
        rest::Expression::Neg(rest::NegExpression { neg: expr }) => {
            ExpressionInternal::Neg(Box::new(child(*expr)?))
        }
        rest::Expression::Div(rest::DivExpression {
            div:
                rest::DivParams {
                    left,
                    right,
                    by_zero_default,
                },
        }) => {
            let left = Box::new(child(*left)?);
            let right = Box::new(child(*right)?);
            ExpressionInternal::Div {
                left,
                right,
                by_zero_default,
            }
        }
        rest::Expression::Sqrt(sqrt_expression) => {
            ExpressionInternal::Sqrt(Box::new(child(*sqrt_expression.sqrt)?))
        }
        rest::Expression::Pow(rest::PowExpression { pow }) => ExpressionInternal::Pow {
            base: Box::new(child(*pow.base)?),
            exponent: Box::new(child(*pow.exponent)?),
        },
        rest::Expression::Exp(rest::ExpExpression { exp: expr }) => {
            ExpressionInternal::Exp(Box::new(child(*expr)?))
        }
        rest::Expression::Log10(rest::Log10Expression { log10: expr }) => {
            ExpressionInternal::Log10(Box::new(child(*expr)?))
        }
        rest::Expression::Ln(rest::LnExpression { ln: expr }) => {
            ExpressionInternal::Ln(Box::new(child(*expr)?))
        }
        rest::Expression::Acosh(rest::AcoshExpression { acosh: expr }) => {
            ExpressionInternal::Acosh(Box::new(child(*expr)?))
        }
        rest::Expression::Abs(rest::AbsExpression { abs: expr }) => {
            ExpressionInternal::Abs(Box::new(child(*expr)?))
        }
        rest::Expression::LinDecay(rest::LinDecayExpression {
            lin_decay:
                rest::DecayParamsExpression {
                    x,
                    target,
                    midpoint,
                    scale,
                },
        }) => ExpressionInternal::Decay {
            kind: DecayKind::Lin,
            x: Box::new(child(*x)?),
            target: target.map(|t| child(*t).map(Box::new)).transpose()?,
            midpoint,
            scale,
        },
        rest::Expression::ExpDecay(rest::ExpDecayExpression {
            exp_decay:
                rest::DecayParamsExpression {
                    x,
                    target,
                    midpoint,
                    scale,
                },
        }) => ExpressionInternal::Decay {
            kind: DecayKind::Exp,
            x: Box::new(child(*x)?),
            target: target.map(|t| child(*t).map(Box::new)).transpose()?,
            midpoint,
            scale,
        },
        rest::Expression::GaussDecay(rest::GaussDecayExpression {
            gauss_decay:
                rest::DecayParamsExpression {
                    x,
                    target,
                    midpoint,
                    scale,
                },
        }) => ExpressionInternal::Decay {
            kind: DecayKind::Gauss,
            x: Box::new(child(*x)?),
            target: target.map(|t| child(*t).map(Box::new)).transpose()?,
            midpoint,
            scale,
        },
    };

    Ok(expression)
}

impl TryFrom<grpc::Expression> for ExpressionInternal {
    type Error = tonic::Status;

    fn try_from(expression: grpc::Expression) -> Result<Self, Self::Error> {
        expression_from_grpc(expression, 0)
    }
}

/// Convert a gRPC expression into an internal one, tracking the current nesting
/// `depth` so over-deep expressions are rejected before the recursion overflows
/// the stack. See [`grpc::conversions::MAX_EXPRESSION_NESTING`].
fn expression_from_grpc(
    expression: grpc::Expression,
    depth: usize,
) -> Result<ExpressionInternal, tonic::Status> {
    use grpc::conversions::MAX_EXPRESSION_NESTING;
    use grpc::expression::Variant;

    if depth > MAX_EXPRESSION_NESTING {
        return Err(tonic::Status::invalid_argument(format!(
            "Formula expression is nested too deep, the maximum nesting depth is {MAX_EXPRESSION_NESTING}",
        )));
    }

    // Convert a direct sub-expression, one level deeper
    let child = |expression: grpc::Expression| expression_from_grpc(expression, depth + 1);

    let variant = expression
        .variant
        .ok_or_else(|| tonic::Status::invalid_argument("missing field: variant"))?;

    let expression = match variant {
        Variant::Constant(constant) => ExpressionInternal::Constant(constant),
        Variant::Variable(variable) => ExpressionInternal::Variable(variable),
        Variant::Condition(condition) => {
            let condition = grpc::conversions::grpc_condition_into_condition(condition)?
                .ok_or_else(|| tonic::Status::invalid_argument("missing field: condition"))?;
            ExpressionInternal::Condition(Box::new(condition))
        }
        Variant::GeoDistance(grpc::GeoDistance { origin, to }) => {
            let origin = origin
                .ok_or_else(|| tonic::Status::invalid_argument("missing field: origin"))?
                .into();
            let to = to
                .parse()
                .map_err(|_| tonic::Status::invalid_argument("invalid payload key"))?;
            ExpressionInternal::GeoDistance { origin, to }
        }
        Variant::Datetime(dt_str) => ExpressionInternal::Datetime(dt_str),
        Variant::DatetimeKey(dt_key) => {
            let json_path = dt_key
                .parse()
                .map_err(|_| tonic::Status::invalid_argument("invalid payload key"))?;
            ExpressionInternal::DatetimeKey(json_path)
        }
        Variant::Mult(grpc::MultExpression { mult }) => {
            let mult = mult.into_iter().map(child).try_collect()?;
            ExpressionInternal::Mult(mult)
        }
        Variant::Sum(grpc::SumExpression { sum }) => {
            let sum = sum.into_iter().map(child).try_collect()?;
            ExpressionInternal::Sum(sum)
        }
        Variant::Max(grpc::MaxExpression { max }) => {
            let max = max.into_iter().map(child).try_collect()?;
            ExpressionInternal::Max(max)
        }
        Variant::Min(grpc::MinExpression { min }) => {
            let min = min.into_iter().map(child).try_collect()?;
            ExpressionInternal::Min(min)
        }
        Variant::Div(div) => {
            let grpc::DivExpression {
                left,
                right,
                by_zero_default,
            } = *div;

            let left =
                *left.ok_or_else(|| tonic::Status::invalid_argument("missing field: left"))?;
            let right =
                *right.ok_or_else(|| tonic::Status::invalid_argument("missing field: right"))?;

            ExpressionInternal::Div {
                left: Box::new(child(left)?),
                right: Box::new(child(right)?),
                by_zero_default,
            }
        }
        Variant::Neg(expression) => ExpressionInternal::Neg(Box::new(child(*expression)?)),
        Variant::Abs(expression) => ExpressionInternal::Abs(Box::new(child(*expression)?)),
        Variant::Sqrt(expression) => ExpressionInternal::Sqrt(Box::new(child(*expression)?)),
        Variant::Pow(pow_expression) => {
            let grpc::PowExpression { base, exponent } = *pow_expression;
            let raw_base =
                *base.ok_or_else(|| tonic::Status::invalid_argument("missing field: base"))?;
            let raw_exponent = *exponent
                .ok_or_else(|| tonic::Status::invalid_argument("missing field: exponent"))?;

            ExpressionInternal::Pow {
                base: Box::new(child(raw_base)?),
                exponent: Box::new(child(raw_exponent)?),
            }
        }
        Variant::Exp(expression) => ExpressionInternal::Exp(Box::new(child(*expression)?)),
        Variant::Log10(expression) => ExpressionInternal::Log10(Box::new(child(*expression)?)),
        Variant::Ln(expression) => ExpressionInternal::Ln(Box::new(child(*expression)?)),
        Variant::Acosh(expression) => ExpressionInternal::Acosh(Box::new(child(*expression)?)),
        Variant::LinDecay(decay_params) => {
            try_from_decay_params(*decay_params, DecayKind::Lin, depth)?
        }
        Variant::ExpDecay(decay_params) => {
            try_from_decay_params(*decay_params, DecayKind::Exp, depth)?
        }
        Variant::GaussDecay(decay_params) => {
            try_from_decay_params(*decay_params, DecayKind::Gauss, depth)?
        }
    };

    Ok(expression)
}

fn try_from_decay_params(
    params: grpc::DecayParamsExpression,
    kind: DecayKind,
    depth: usize,
) -> Result<ExpressionInternal, tonic::Status> {
    let grpc::DecayParamsExpression {
        x,
        target,
        midpoint,
        scale,
    } = params;

    let x = *x.ok_or_else(|| tonic::Status::invalid_argument("missing field: x"))?;

    let target = target
        .map(|t| expression_from_grpc(*t, depth + 1))
        .transpose()?
        .map(Box::new);

    Ok(ExpressionInternal::Decay {
        kind,
        x: Box::new(expression_from_grpc(x, depth + 1)?),
        target,
        midpoint,
        scale,
    })
}

#[cfg(test)]
mod formula_grpc_roundtrip_tests {
    use std::collections::HashMap;

    use segment::index::query_optimization::rescore_formula::parsed_formula::{
        ParsedExpression, PreciseScoreOrdered,
    };

    use super::*;

    /// A parsed formula is unparsed back to gRPC when a query is forwarded to another shard, so
    /// every expression variant must survive the round trip. A missing arm in
    /// `unparse_expression` only shows up on multi-node clusters, which unit tests of the scorer
    /// alone would never catch.
    fn assert_roundtrips(formula: ParsedExpression) {
        let original = ParsedFormula {
            payload_vars: Default::default(),
            conditions: Vec::new(),
            defaults: HashMap::new(),
            formula: formula.clone(),
        };

        let unparsed = grpc::Formula::from_parsed(original);
        let internal = FormulaInternal::try_from(unparsed).unwrap();
        let reparsed = ParsedFormula::try_from(internal).unwrap();

        assert_eq!(reparsed.formula, formula);
    }

    fn constant(value: f64) -> ParsedExpression {
        ParsedExpression::Constant(PreciseScoreOrdered::from(value))
    }

    #[test]
    fn max_survives_grpc_roundtrip() {
        assert_roundtrips(ParsedExpression::Max(vec![
            ParsedExpression::new_score_id(0),
            constant(0.5),
        ]));
    }

    #[test]
    fn min_survives_grpc_roundtrip() {
        assert_roundtrips(ParsedExpression::Min(vec![
            ParsedExpression::new_score_id(0),
            constant(0.5),
        ]));
    }

    /// `max` and `min` share the same shape, so a copy-paste slip in either unparse arm would
    /// send one operator's operands out under the other's tag. Nesting them in each other pins
    /// the two arms apart.
    #[test]
    fn max_and_min_do_not_swap_in_grpc_roundtrip() {
        assert_roundtrips(ParsedExpression::Max(vec![
            ParsedExpression::Min(vec![constant(1.0), ParsedExpression::new_score_id(0)]),
            ParsedExpression::Min(vec![constant(2.0), ParsedExpression::new_score_id(1)]),
        ]));
    }

    /// `max` nested inside other operators must round trip too, not just at the formula root.
    #[test]
    fn nested_max_survives_grpc_roundtrip() {
        assert_roundtrips(ParsedExpression::Mult(vec![
            constant(2.0),
            ParsedExpression::Max(vec![
                ParsedExpression::Mult(vec![constant(3.0), ParsedExpression::new_score_id(0)]),
                ParsedExpression::new_score_id(1),
            ]),
        ]));
    }

    #[test]
    fn lin_decay_survives_grpc_roundtrip() {
        for (midpoint, scale) in [
            (0.5_f32, 0.2_f32),
            (0.0_f32, 1.0_f32),
            (1.0_f32, 1.0_f32),
            (0.5_f32, 31_536_000.0_f32),
        ] {
            let lambda = ParsedExpression::decay_params_to_lambda(
                Some(midpoint),
                Some(scale),
                DecayKind::Lin,
            )
            .unwrap();
            let original = ParsedFormula {
                payload_vars: Default::default(),
                conditions: Vec::new(),
                defaults: HashMap::new(),
                formula: ParsedExpression::Decay {
                    kind: DecayKind::Lin,
                    x: Box::new(ParsedExpression::new_score_id(0)),
                    target: None,
                    lambda: OrderedFloat(lambda),
                },
            };

            let unparsed = grpc::Formula::from_parsed(original);
            let internal = FormulaInternal::try_from(unparsed).unwrap();
            let reparsed = ParsedFormula::try_from(internal).unwrap();

            let ParsedExpression::Decay {
                kind: DecayKind::Lin,
                lambda: rt_lambda,
                ..
            } = reparsed.formula
            else {
                panic!(
                    "unexpected reparsed formula variant: {:?}",
                    reparsed.formula
                );
            };
            if lambda == 0.0 {
                assert_eq!(rt_lambda.0, 0.0);
            } else {
                let rel_err = (rt_lambda.0 - lambda).abs() / lambda;
                assert!(
                    rel_err <= 1e-5,
                    "LinDecay gRPC roundtrip mismatch for ({midpoint}, {scale}): {lambda} vs {}",
                    rt_lambda.0,
                );
            }
        }
    }
}

#[cfg(test)]
mod text_grpc_roundtrip_tests {
    use segment::json_path::JsonPath;

    use super::*;

    /// A BM25 query reaches a remote shard as `QueryShardPoints`, at the root
    /// or as a prefetch, and must arrive as it left: field path, raw text and
    /// both parameters.
    #[test]
    fn text_query_survives_grpc_roundtrip() {
        let text = ScoringQuery::Text(TextScoringQuery {
            field: JsonPath::new("doc.body"),
            text: "The quick fox".to_owned(),
            params: Bm25Params { k1: 0.9, b: 0.4 },
        });
        let request = ShardQueryRequest {
            prefetches: vec![ShardPrefetch {
                prefetches: Vec::new(),
                query: Some(text.clone()),
                limit: 50,
                params: None,
                filter: None,
                score_threshold: None,
            }],
            query: Some(ScoringQuery::Fusion(FusionInternal::Rrf {
                k: DEFAULT_RRF_K,
                weights: None,
            })),
            filter: None,
            score_threshold: None,
            limit: 10,
            offset: 0,
            params: None,
            with_vector: WithVector::Bool(false),
            with_payload: WithPayloadInterface::Bool(false),
            with_prefetch_scores: WithPrefetchScores::DISABLED,
        };
        let at_root = ShardQueryRequest {
            prefetches: Vec::new(),
            query: Some(text),
            ..request.clone()
        };

        // `ShardQueryRequest` has no `PartialEq`; the scoring queries are what
        // the conversion touches.
        let queries = |request: &ShardQueryRequest| {
            let prefetched = request.prefetches.iter().map(|p| p.query.clone());
            prefetched
                .chain([request.query.clone()])
                .collect::<Vec<_>>()
        };
        for request in [request, at_root] {
            let grpc = grpc::QueryShardPoints::from(request.clone());
            let back = ShardQueryRequest::try_from(grpc).unwrap();
            assert_eq!(queries(&back), queries(&request));
        }
    }
}

#[cfg(test)]
mod nesting_depth_tests {
    use api::grpc::conversions::{MAX_EXPRESSION_NESTING, MAX_PREFETCH_NESTING};

    use super::*;

    fn constant() -> grpc::Expression {
        grpc::Expression {
            variant: Some(grpc::expression::Variant::Constant(1.0)),
        }
    }

    /// Build a gRPC expression nested `depth` levels deep, each level wrapping
    /// the previous one in `neg`.
    fn nested_expression(depth: usize) -> grpc::Expression {
        let mut expression = constant();
        for _ in 0..depth {
            expression = grpc::Expression {
                variant: Some(grpc::expression::Variant::Neg(Box::new(expression))),
            };
        }
        expression
    }

    /// Build an internal gRPC prefetch nested `depth` levels deep.
    fn nested_shard_prefetch(depth: usize) -> grpc::query_shard_points::Prefetch {
        let mut prefetch = grpc::query_shard_points::Prefetch::default();
        for _ in 0..depth {
            prefetch = grpc::query_shard_points::Prefetch {
                prefetch: vec![prefetch],
                ..Default::default()
            };
        }
        prefetch
    }

    #[test]
    fn expression_at_max_nesting_is_accepted() {
        let expression = nested_expression(MAX_EXPRESSION_NESTING);
        assert!(ExpressionInternal::try_from(expression).is_ok());
    }

    #[test]
    fn expression_beyond_max_nesting_is_rejected() {
        let expression = nested_expression(MAX_EXPRESSION_NESTING + 1);
        let err = ExpressionInternal::try_from(expression).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn expression_depth_is_tracked_through_every_recursive_variant() {
        // Wrap a chain that is exactly at the limit once more in each kind of
        // parent; every one of them must count as one extra level.
        let wraps: Vec<fn(grpc::Expression) -> grpc::Expression> = vec![
            |e| grpc::Expression {
                variant: Some(grpc::expression::Variant::Sum(grpc::SumExpression {
                    sum: vec![e],
                })),
            },
            |e| grpc::Expression {
                variant: Some(grpc::expression::Variant::Div(Box::new(
                    grpc::DivExpression {
                        left: Some(Box::new(constant())),
                        right: Some(Box::new(e)),
                        by_zero_default: None,
                    },
                ))),
            },
            |e| grpc::Expression {
                variant: Some(grpc::expression::Variant::Pow(Box::new(
                    grpc::PowExpression {
                        base: Some(Box::new(e)),
                        exponent: Some(Box::new(constant())),
                    },
                ))),
            },
            |e| grpc::Expression {
                variant: Some(grpc::expression::Variant::GaussDecay(Box::new(
                    grpc::DecayParamsExpression {
                        x: Some(Box::new(constant())),
                        target: Some(Box::new(e)),
                        midpoint: None,
                        scale: None,
                    },
                ))),
            },
        ];
        for wrap in wraps {
            let expression = wrap(nested_expression(MAX_EXPRESSION_NESTING));
            let err = ExpressionInternal::try_from(expression).unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn wide_expression_is_not_deep() {
        // Many siblings at one level must not add up to depth.
        let expression = grpc::Expression {
            variant: Some(grpc::expression::Variant::Sum(grpc::SumExpression {
                sum: (0..MAX_EXPRESSION_NESTING * 2)
                    .map(|_| constant())
                    .collect(),
            })),
        };
        assert!(ExpressionInternal::try_from(expression).is_ok());
    }

    /// Build a REST expression nested `depth` levels deep, each level wrapping
    /// the previous one in `neg`.
    fn nested_rest_expression(depth: usize) -> rest::Expression {
        let mut expression = rest::Expression::Constant(1.0);
        for _ in 0..depth {
            expression = rest::Expression::Neg(rest::NegExpression {
                neg: Box::new(expression),
            });
        }
        expression
    }

    #[test]
    fn rest_expression_at_max_nesting_is_accepted() {
        let expression = nested_rest_expression(MAX_EXPRESSION_NESTING);
        assert!(ExpressionInternal::try_from(expression).is_ok());
    }

    #[test]
    fn rest_expression_beyond_max_nesting_is_rejected() {
        let expression = nested_rest_expression(MAX_EXPRESSION_NESTING + 1);
        let err = ExpressionInternal::try_from(expression).unwrap_err();
        assert!(matches!(err, OperationError::ValidationError { .. }));
    }

    #[test]
    fn rest_expression_from_json_beyond_max_nesting_is_rejected() {
        // serde_json's recursion limit of 128 lets this through, so the
        // conversion must reject it, like the gRPC one does on a remote peer.
        let depth = MAX_EXPRESSION_NESTING + 1;
        let json = format!("{}1.0{}", r#"{"neg":"#.repeat(depth), "}".repeat(depth));
        let formula: rest::FormulaQuery =
            serde_json::from_str(&format!(r#"{{"formula":{json}}}"#)).unwrap();
        assert!(FormulaInternal::try_from(formula).is_err());
    }

    #[test]
    fn rest_and_grpc_expression_limits_agree() {
        // A REST expression is forwarded to remote shards as gRPC: whatever the
        // REST conversion accepts, the gRPC conversion on the peer must accept.
        let internal =
            ExpressionInternal::try_from(nested_rest_expression(MAX_EXPRESSION_NESTING)).unwrap();
        let parsed = ParsedFormula::try_from(FormulaInternal {
            formula: internal,
            defaults: Default::default(),
        })
        .unwrap();
        let grpc = grpc::Formula::from_parsed(parsed);
        assert!(FormulaInternal::try_from(grpc).is_ok());
    }

    #[test]
    fn rest_expression_depth_is_tracked_through_decay_target() {
        let expression = rest::Expression::GaussDecay(rest::GaussDecayExpression {
            gauss_decay: rest::DecayParamsExpression {
                x: Box::new(rest::Expression::Constant(1.0)),
                target: Some(Box::new(nested_rest_expression(MAX_EXPRESSION_NESTING))),
                midpoint: None,
                scale: None,
            },
        });
        assert!(ExpressionInternal::try_from(expression).is_err());
    }

    #[test]
    fn shard_prefetch_at_max_nesting_is_accepted() {
        let prefetch = nested_shard_prefetch(MAX_PREFETCH_NESTING);
        assert!(ShardPrefetch::try_from(prefetch).is_ok());
    }

    #[test]
    fn shard_prefetch_beyond_max_nesting_is_rejected() {
        let prefetch = nested_shard_prefetch(MAX_PREFETCH_NESTING + 1);
        let err = ShardPrefetch::try_from(prefetch).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
