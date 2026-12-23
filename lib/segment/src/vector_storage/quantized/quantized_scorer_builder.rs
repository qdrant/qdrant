use common::types::PointOffsetType;
use quantization::EncodedVectors;

use super::quantized_custom_query_scorer::QuantizedCustomQueryScorer;
use super::quantized_query_scorer::{InternalScorerUnsupported, QuantizedQueryScorer};
use super::query_preprocessor::QueryPreprocessor;
use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::{DenseVector, MultiDenseVectorInternal, QueryVector};
use crate::types::{Distance, QuantizationConfig, VectorStorageDatatype};
use crate::vector_storage::quantized::quantized_multi_custom_query_scorer::QuantizedMultiCustomQueryScorer;
use crate::vector_storage::quantized::quantized_multi_query_scorer::QuantizedMultiQueryScorer;
use crate::vector_storage::quantized::quantized_multivector_storage::{
    MultivectorOffsetsStorage, QuantizedMultivectorStorage,
};
use crate::vector_storage::query::{
    ContextQuery, DiscoverQuery, NaiveFeedbackQuery, RecoBestScoreQuery, RecoQuery,
    RecoSumScoresQuery, TransformInto,
};
use crate::vector_storage::{RawScorer, RawScorerImpl, raw_scorer_from_query_scorer};

/// Per-variant scorer dispatch for a quantized storage enum.
///
/// Implemented by both the read-write [`QuantizedVectorStorage`] and the
/// read-only `ReadOnlyQuantizedVectorStorage<S>` enums. Keeping the
/// per-query dispatch in [`QuantizedScorerBuilder`] (shared) and only the
/// per-variant `match` here avoids duplicating the scorer construction logic.
pub(in crate::vector_storage::quantized) trait QuantizedScorerDispatch {
    /// Build a raw scorer for the query of `builder`, dispatching over the storage variants.
    fn build_scorer<'a>(
        &'a self,
        builder: QuantizedScorerBuilder<'a>,
    ) -> OperationResult<Box<dyn RawScorer + 'a>>;

    /// Build a raw scorer for the specified `point_id`, dispatching over the storage variants.
    ///
    /// If not supported, returns [`InternalScorerUnsupported`] with the original `hardware_counter`.
    fn raw_internal_scorer<'a>(
        &'a self,
        point_id: PointOffsetType,
    ) -> Result<Box<dyn RawScorer + 'a>, InternalScorerUnsupported>;
}

/// Build an internal (point-to-point) raw scorer over a single-vector encoded storage.
///
/// Shared by every storage enum variant; the per-variant `match` lives in the
/// [`QuantizedScorerDispatch`] implementations.
pub(in crate::vector_storage::quantized) fn internal_raw_scorer<'a, TEncodedVectors>(
    point_id: PointOffsetType,
    quantized_data: &'a TEncodedVectors,
) -> Result<Box<dyn RawScorer + 'a>, InternalScorerUnsupported>
where
    TEncodedVectors: EncodedVectors,
{
    let query_scorer = QuantizedQueryScorer::new_internal(point_id, quantized_data)?;
    Ok(Box::new(RawScorerImpl { query_scorer }))
}

/// Build an internal (point-to-point) raw scorer over a multi-vector encoded storage.
pub(in crate::vector_storage::quantized) fn internal_raw_multi_scorer<
    'a,
    QuantizedStorage,
    OffsetStorage,
>(
    point_id: PointOffsetType,
    quantized_data: &'a QuantizedMultivectorStorage<QuantizedStorage, OffsetStorage>,
) -> Result<Box<dyn RawScorer + 'a>, InternalScorerUnsupported>
where
    QuantizedStorage: EncodedVectors + 'a,
    OffsetStorage: MultivectorOffsetsStorage + 'a,
{
    let query_scorer = QuantizedMultiQueryScorer::new_internal(point_id, quantized_data)?;
    Ok(Box::new(RawScorerImpl { query_scorer }))
}

/// Build a query raw scorer over a quantized storage enum.
///
/// Shared by the read-write [`QuantizedVectors`] and read-only [`QuantizedVectorsRead`]
/// so the [`QuantizedScorerBuilder`] wiring lives in a single place.
///
/// [`QuantizedVectors`]: super::quantized_vectors::QuantizedVectors
/// [`QuantizedVectorsRead`]: super::quantized_vectors::ReadOnlyQuantizedVectors
pub(in crate::vector_storage::quantized) fn build_quantized_raw_scorer<'a, Q>(
    storage: &'a Q,
    quantization_config: &'a QuantizationConfig,
    distance: &'a Distance,
    datatype: VectorStorageDatatype,
    query: QueryVector,
) -> OperationResult<Box<dyn RawScorer + 'a>>
where
    Q: QuantizedScorerDispatch,
{
    storage.build_scorer(QuantizedScorerBuilder {
        preprocessor: QueryPreprocessor::new(quantization_config, *distance, datatype),
        query,
    })
}

pub(in crate::vector_storage::quantized) struct QuantizedScorerBuilder<'a> {
    preprocessor: QueryPreprocessor<'a>,
    query: QueryVector,
}

impl<'a> QuantizedScorerBuilder<'a> {
    pub(in crate::vector_storage::quantized) fn new_quantized_scorer(
        self,
        quantized_storage: &'a impl EncodedVectors,
    ) -> OperationResult<Box<dyn RawScorer + 'a>> {
        let Self {
            preprocessor,
            query,
        } = self;

        match query {
            QueryVector::Nearest(vector) => {
                let query_scorer = QuantizedQueryScorer::new(
                    DenseVector::try_from(vector)?,
                    quantized_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::RecommendBestScore(reco_query) => {
                let reco_query: RecoQuery<DenseVector> = reco_query.transform_into()?;
                let query_scorer = QuantizedCustomQueryScorer::new(
                    RecoBestScoreQuery::from(reco_query),
                    quantized_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::RecommendSumScores(reco_query) => {
                let reco_query: RecoQuery<DenseVector> = reco_query.transform_into()?;
                let query_scorer = QuantizedCustomQueryScorer::new(
                    RecoSumScoresQuery::from(reco_query),
                    quantized_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::Discover(discover_query) => {
                let discover_query: DiscoverQuery<DenseVector> = discover_query.transform_into()?;
                let query_scorer = QuantizedCustomQueryScorer::new(
                    discover_query,
                    quantized_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::Context(context_query) => {
                let context_query: ContextQuery<DenseVector> = context_query.transform_into()?;
                let query_scorer = QuantizedCustomQueryScorer::new(
                    context_query,
                    quantized_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::FeedbackNaive(feedback_query) => {
                let feedback_query: NaiveFeedbackQuery<DenseVector> =
                    feedback_query.transform_into()?;
                let query_scorer = QuantizedCustomQueryScorer::new(
                    feedback_query.into_query(),
                    quantized_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
        }
    }

    pub(in crate::vector_storage::quantized) fn new_multi_quantized_scorer<
        QuantizedStorage,
        OffsetStorage,
    >(
        self,
        quantized_multivector_storage: &'a QuantizedMultivectorStorage<
            QuantizedStorage,
            OffsetStorage,
        >,
    ) -> OperationResult<Box<dyn RawScorer + 'a>>
    where
        QuantizedStorage: quantization::EncodedVectors + 'a,
        OffsetStorage: MultivectorOffsetsStorage + 'a,
    {
        let Self {
            preprocessor,
            query,
        } = self;

        match query {
            QueryVector::Nearest(vector) => {
                let query_scorer = QuantizedMultiQueryScorer::new_multi(
                    &MultiDenseVectorInternal::try_from(vector)?,
                    quantized_multivector_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::RecommendBestScore(reco_query) => {
                let reco_query: RecoQuery<MultiDenseVectorInternal> =
                    reco_query.transform_into()?;
                let query_scorer = QuantizedMultiCustomQueryScorer::new_multi(
                    RecoBestScoreQuery::from(reco_query),
                    quantized_multivector_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::RecommendSumScores(reco_query) => {
                let reco_query: RecoQuery<MultiDenseVectorInternal> =
                    reco_query.transform_into()?;
                let query_scorer = QuantizedMultiCustomQueryScorer::new_multi(
                    RecoSumScoresQuery::from(reco_query),
                    quantized_multivector_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::Discover(discover_query) => {
                let discover_query: DiscoverQuery<MultiDenseVectorInternal> =
                    discover_query.transform_into()?;
                let query_scorer = QuantizedMultiCustomQueryScorer::new_multi(
                    discover_query,
                    quantized_multivector_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::Context(context_query) => {
                let context_query: ContextQuery<MultiDenseVectorInternal> =
                    context_query.transform_into()?;
                let query_scorer = QuantizedMultiCustomQueryScorer::new_multi(
                    context_query,
                    quantized_multivector_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
            QueryVector::FeedbackNaive(feedback_query) => {
                let feedback_query: NaiveFeedbackQuery<MultiDenseVectorInternal> =
                    feedback_query.transform_into()?;
                let query_scorer = QuantizedMultiCustomQueryScorer::new_multi(
                    feedback_query.into_query(),
                    quantized_multivector_storage,
                    &preprocessor,
                );
                raw_scorer_from_query_scorer(query_scorer)
            }
        }
    }
}
