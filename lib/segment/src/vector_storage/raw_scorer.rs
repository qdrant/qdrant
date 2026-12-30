use std::sync::atomic::AtomicBool;

use common::bitvec::{BitSlice, BitSliceExt as _};
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select, default_check_batched};
use common::generic_consts::Random;
use common::types::{PointOffsetType, ScoreType};
use sparse::common::sparse_vector::SparseVector;

use super::query::{
    ContextQuery, DiscoverQuery, RecoBestScoreQuery, RecoQuery, RecoSumScoresQuery, TransformInto,
};
use super::query_scorer::custom_query_scorer::CustomQueryScorer;
use super::query_scorer::multi_custom_query_scorer::MultiCustomQueryScorer;
use super::query_scorer::sparse_custom_query_scorer::SparseCustomQueryScorer;
use super::query_scorer::{QueryScorerBytes, QueryScorerBytesImpl};
use super::{
    DenseVectorStorageRead, MultiVectorStorageRead, SparseVectorStorageRead, VectorStorageEnum,
    VectorStorageRead,
};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::primitive::PrimitiveVectorElement;
use crate::data_types::vectors::{
    DenseVector, MultiDenseVectorInternal, QueryVector, VectorElementType, VectorInternal,
};
use crate::spaces::metric::Metric;
use crate::spaces::simple::{CosineMetric, DotProductMetric, EuclidMetric, ManhattanMetric};
use crate::types::Distance;
use crate::vector_storage::query::NaiveFeedbackQuery;
use crate::vector_storage::query_scorer::QueryScorer;
use crate::vector_storage::query_scorer::metric_query_scorer::MetricQueryScorer;
use crate::vector_storage::query_scorer::multi_metric_query_scorer::MultiMetricQueryScorer;
use crate::vector_storage::query_scorer::sparse_metric_query_scorer::SparseMetricQueryScorer;
use crate::vector_storage::query_scorer::turbo_custom_query_scorer::TurboCustomQueryScorer;
use crate::vector_storage::query_scorer::turbo_multi_custom_query_scorer::TurboMultiCustomQueryScorer;
use crate::vector_storage::query_scorer::turbo_multi_query_scorer::TurboMultiQueryScorer;
use crate::vector_storage::query_scorer::turbo_query_scorer::TurboQueryScorer;
use crate::vector_storage::sparse::volatile_sparse_vector_storage::VolatileSparseVectorStorage;
use crate::vector_storage::{TurboMultiScoring, TurboScoring};

/// Contract on whether a [`RawScorer`]'s forward by-ID scoring (`score_point` and batched
/// `score_points`) matches `score_internal(point_id, other)` under `OrderedFloat` equality
/// (`score == score_internal`, allowing opposite signs of zero) for every valid candidate
/// `other`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InternalScoreEquivalence {
    Equivalent,
    Divergent,
}

pub trait RawScorer {
    /// Scores `points` through the scorer's regular batch path (for dense vectors: one stored
    /// vector after the other). Plain search (full scan, exact search, filtered plain search) and
    /// rescoring use it, except for filtered chunks whose vectors lie far apart.
    fn score_points(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()>;

    /// [`Self::score_points`] for scattered reads: the neighbors of a graph node, in HNSW search
    /// (also filtered and ACORN search) and while building or healing a graph, and filtered
    /// plain-search chunks whose vectors mostly lie a page or more apart. A scorer may score
    /// several vectors together, so their memory reads overlap. The scores are the same.
    fn score_points_scattered(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()>;

    /// Score stored vector with vector under the given index
    ///
    /// A batch of one: scorers read stored vectors only in batches, which
    /// report a failed read instead of panicking on it.
    fn score_point(&self, point: PointOffsetType) -> OperationResult<ScoreType> {
        let mut score = [0.0];
        self.score_points(&[point], &mut score)?;
        Ok(score[0])
    }

    /// Return distance between stored points selected by IDs
    ///
    /// # Panics
    ///
    /// Panics if any id is out of range
    fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType;

    /// Return [`QueryScorerBytes`] if the underlying scorer supports it
    fn scorer_bytes(&self) -> Option<&dyn QueryScorerBytes>;

    /// Whether forward by-ID scoring (`score_point` / `score_points`) is certified equivalent to
    /// `score_internal(point_id, other)` under `OrderedFloat` equality (allowing opposite signs
    /// of zero). Defaults conservatively to [`InternalScoreEquivalence::Divergent`].
    fn internal_score_equivalence(&self) -> InternalScoreEquivalence {
        InternalScoreEquivalence::Divergent
    }
}

pub struct RawScorerImpl<TQueryScorer: QueryScorer> {
    pub query_scorer: TQueryScorer,
    pub internal_score_equivalence: InternalScoreEquivalence,
}

pub fn new_raw_scorer<'a>(
    query: QueryVector,
    vector_storage: &'a VectorStorageEnum,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    match vector_storage {
        VectorStorageEnum::DenseVolatile(vs) => raw_scorer_impl(query, vs),
        #[cfg(test)]
        VectorStorageEnum::DenseVolatileByte(vs) => raw_scorer_impl(query, vs),
        #[cfg(test)]
        VectorStorageEnum::DenseVolatileHalf(vs) => raw_scorer_impl(query, vs),

        VectorStorageEnum::DenseMemmap(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseMemmapByte(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseMemmapHalf(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseGraphInline(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseGraphInlineByte(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseGraphInlineHalf(vs) => raw_scorer_impl(query, vs.as_ref()),

        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUring(vs) => raw_scorer_impl(query, vs.as_ref()),
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUringByte(vs) => raw_scorer_impl(query, vs.as_ref()),
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUringHalf(vs) => raw_scorer_impl(query, vs.as_ref()),

        VectorStorageEnum::DenseAppendableMemmap(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseAppendableMemmapByte(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseAppendableMemmapHalf(vs) => raw_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseTurboMemmap(vs) => raw_turbo_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseTurboGraphInline(vs) => raw_turbo_scorer_impl(query, vs.as_ref()),
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseTurboUring(vs) => raw_turbo_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::DenseTurboAppendableMemmap(vs) => {
            raw_turbo_scorer_impl(query, vs.as_ref())
        }
        VectorStorageEnum::SparseVolatile(vs) => raw_sparse_scorer_volatile(query, vs),
        VectorStorageEnum::SparseMmap(vs) => raw_sparse_scorer_impl(query, vs),
        VectorStorageEnum::MultiDenseVolatile(vs) => raw_multi_scorer_impl(query, vs),
        #[cfg(test)]
        VectorStorageEnum::MultiDenseVolatileByte(vs) => raw_multi_scorer_impl(query, vs),
        #[cfg(test)]
        VectorStorageEnum::MultiDenseVolatileHalf(vs) => raw_multi_scorer_impl(query, vs),
        VectorStorageEnum::MultiDenseAppendableMemmap(vs) => {
            raw_multi_scorer_impl(query, vs.as_ref())
        }
        VectorStorageEnum::MultiDenseAppendableMemmapByte(vs) => {
            raw_multi_scorer_impl(query, vs.as_ref())
        }
        VectorStorageEnum::MultiDenseAppendableMemmapHalf(vs) => {
            raw_multi_scorer_impl(query, vs.as_ref())
        }
        VectorStorageEnum::MultiDenseTurbo(vs) => raw_turbo_multi_scorer_impl(query, vs.as_ref()),
        VectorStorageEnum::EmptyDense(vs) => {
            if vs.multi_vector_config().is_some() {
                raw_multi_scorer_impl::<VectorElementType, _>(query, vs)
            } else {
                raw_scorer_impl(query, vs)
            }
        }
        VectorStorageEnum::EmptySparse(vs) => raw_sparse_scorer_impl(query, vs),
    }
}

/// Build a [`RawScorer`] for a query against this vector storage.
///
/// Implemented for the storage enums so scoring code can be generic over
/// read-write ([`VectorStorageEnum`]) and read-only
/// ([`VectorStorageReadEnum`](crate::vector_storage::read_only::VectorStorageReadEnum))
/// backends.
pub trait RawScorerBuilder {
    /// Whether [`RawScorer::score_points_scattered`] reads several stored vectors of this
    /// storage at once, which its blocked kernels need, or one at a time.
    fn dense_chunk_reads(&self) -> DenseChunkReads;

    fn build_raw_scorer<'a>(
        &'a self,
        query: QueryVector,
    ) -> OperationResult<Box<dyn RawScorer + 'a>>;

    /// Scorer of the stored vector of `point_id` against the others, as
    /// [`RawScorer::score_internal`] scores two stored vectors, for building an index. Dense,
    /// multivector, and Turbo storages score their stored lanes/codes directly without
    /// re-preprocessing; sparse storages score a copy of the vector as a query.
    fn build_raw_internal_scorer<'a>(
        &'a self,
        point_id: PointOffsetType,
    ) -> OperationResult<Box<dyn RawScorer + 'a>>;
}

/// How a storage hands stored vectors to [`RawScorer::score_points_scattered`].
#[derive(Clone, Copy, Debug)]
pub enum DenseChunkReads {
    /// Several vectors at once, so the blocked kernels can score them together.
    Chunks,
    /// One vector at a time: the scattered path scores them one by one, and costs a little more
    /// per vector than [`RawScorer::score_points`].
    OneAtATime,
}

impl RawScorerBuilder for VectorStorageEnum {
    fn dense_chunk_reads(&self) -> DenseChunkReads {
        match self {
            VectorStorageEnum::DenseMemmap(s) => s.chunk_reads(),
            VectorStorageEnum::DenseMemmapByte(s) => s.chunk_reads(),
            VectorStorageEnum::DenseMemmapHalf(s) => s.chunk_reads(),
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseUring(s) => s.chunk_reads(),
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseUringByte(s) => s.chunk_reads(),
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseUringHalf(s) => s.chunk_reads(),
            VectorStorageEnum::DenseVolatile(_) => DenseChunkReads::OneAtATime,
            #[cfg(test)]
            VectorStorageEnum::DenseVolatileByte(_) => DenseChunkReads::OneAtATime,
            #[cfg(test)]
            VectorStorageEnum::DenseVolatileHalf(_) => DenseChunkReads::OneAtATime,
            VectorStorageEnum::DenseGraphInline(_)
            | VectorStorageEnum::DenseGraphInlineByte(_)
            | VectorStorageEnum::DenseGraphInlineHalf(_)
            | VectorStorageEnum::DenseAppendableMemmap(_)
            | VectorStorageEnum::DenseAppendableMemmapByte(_)
            | VectorStorageEnum::DenseAppendableMemmapHalf(_)
            | VectorStorageEnum::DenseTurboMemmap(_)
            | VectorStorageEnum::DenseTurboGraphInline(_)
            | VectorStorageEnum::DenseTurboAppendableMemmap(_)
            | VectorStorageEnum::SparseVolatile(_)
            | VectorStorageEnum::SparseMmap(_)
            | VectorStorageEnum::MultiDenseVolatile(_)
            | VectorStorageEnum::MultiDenseAppendableMemmap(_)
            | VectorStorageEnum::MultiDenseAppendableMemmapByte(_)
            | VectorStorageEnum::MultiDenseAppendableMemmapHalf(_)
            | VectorStorageEnum::MultiDenseTurbo(_)
            | VectorStorageEnum::EmptyDense(_)
            | VectorStorageEnum::EmptySparse(_) => DenseChunkReads::OneAtATime,
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseTurboUring(_) => DenseChunkReads::OneAtATime,
            #[cfg(test)]
            VectorStorageEnum::MultiDenseVolatileByte(_) => DenseChunkReads::OneAtATime,
            #[cfg(test)]
            VectorStorageEnum::MultiDenseVolatileHalf(_) => DenseChunkReads::OneAtATime,
        }
    }

    fn build_raw_scorer<'a>(
        &'a self,
        query: QueryVector,
    ) -> OperationResult<Box<dyn RawScorer + 'a>> {
        new_raw_scorer(query, self)
    }

    fn build_raw_internal_scorer<'a>(
        &'a self,
        point_id: PointOffsetType,
    ) -> OperationResult<Box<dyn RawScorer + 'a>> {
        match self {
            VectorStorageEnum::DenseVolatile(vs) => raw_dense_internal_scorer(point_id, vs),
            #[cfg(test)]
            VectorStorageEnum::DenseVolatileByte(vs) => raw_dense_internal_scorer(point_id, vs),
            #[cfg(test)]
            VectorStorageEnum::DenseVolatileHalf(vs) => raw_dense_internal_scorer(point_id, vs),
            VectorStorageEnum::DenseMemmap(vs) => raw_dense_internal_scorer(point_id, vs.as_ref()),
            VectorStorageEnum::DenseMemmapByte(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseMemmapHalf(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseGraphInline(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseGraphInlineByte(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseGraphInlineHalf(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseUring(vs) => raw_dense_internal_scorer(point_id, vs.as_ref()),
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseUringByte(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseUringHalf(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseAppendableMemmap(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseAppendableMemmapByte(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseAppendableMemmapHalf(vs) => {
                raw_dense_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseTurboMemmap(vs) => {
                raw_turbo_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseTurboGraphInline(vs) => {
                raw_turbo_internal_scorer(point_id, vs.as_ref())
            }
            #[cfg(target_os = "linux")]
            VectorStorageEnum::DenseTurboUring(vs) => {
                raw_turbo_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::DenseTurboAppendableMemmap(vs) => {
                raw_turbo_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::MultiDenseVolatile(vs) => raw_multi_internal_scorer(point_id, vs),
            #[cfg(test)]
            VectorStorageEnum::MultiDenseVolatileByte(vs) => {
                raw_multi_internal_scorer(point_id, vs)
            }
            #[cfg(test)]
            VectorStorageEnum::MultiDenseVolatileHalf(vs) => {
                raw_multi_internal_scorer(point_id, vs)
            }
            VectorStorageEnum::MultiDenseAppendableMemmap(vs) => {
                raw_multi_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::MultiDenseAppendableMemmapByte(vs) => {
                raw_multi_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::MultiDenseAppendableMemmapHalf(vs) => {
                raw_multi_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::MultiDenseTurbo(vs) => {
                raw_turbo_multi_internal_scorer(point_id, vs.as_ref())
            }
            VectorStorageEnum::EmptyDense(vs) => {
                if vs.multi_vector_config().is_some() {
                    raw_multi_internal_scorer::<VectorElementType, _>(point_id, vs)
                } else {
                    raw_dense_internal_scorer(point_id, vs)
                }
            }
            VectorStorageEnum::SparseVolatile(_)
            | VectorStorageEnum::SparseMmap(_)
            | VectorStorageEnum::EmptySparse(_) => raw_copy_internal_scorer(point_id, self),
        }
    }
}

/// [`RawScorerBuilder::build_raw_internal_scorer`] of a dense vector storage.
pub(crate) fn raw_dense_internal_scorer<
    'a,
    TElement: PrimitiveVectorElement,
    TVectorStorage: DenseVectorStorageRead<TElement>,
>(
    point_id: PointOffsetType,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>>
where
    CosineMetric: Metric<TElement>,
    EuclidMetric: Metric<TElement>,
    DotProductMetric: Metric<TElement>,
    ManhattanMetric: Metric<TElement>,
{
    match vector_storage.distance() {
        Distance::Cosine => internal_raw_scorer_from_query_scorer(
            MetricQueryScorer::<_, CosineMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
        Distance::Euclid => internal_raw_scorer_from_query_scorer(
            MetricQueryScorer::<_, EuclidMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
        Distance::Dot => internal_raw_scorer_from_query_scorer(
            MetricQueryScorer::<_, DotProductMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
        Distance::Manhattan => internal_raw_scorer_from_query_scorer(
            MetricQueryScorer::<_, ManhattanMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
    }
}

/// [`RawScorerBuilder::build_raw_internal_scorer`] of a multivector dense storage.
pub(crate) fn raw_multi_internal_scorer<
    'a,
    TElement: PrimitiveVectorElement,
    TVectorStorage: MultiVectorStorageRead<TElement>,
>(
    point_id: PointOffsetType,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>>
where
    CosineMetric: Metric<TElement>,
    EuclidMetric: Metric<TElement>,
    DotProductMetric: Metric<TElement>,
    ManhattanMetric: Metric<TElement>,
{
    match vector_storage.distance() {
        Distance::Cosine => internal_raw_scorer_from_query_scorer(
            MultiMetricQueryScorer::<_, CosineMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
        Distance::Euclid => internal_raw_scorer_from_query_scorer(
            MultiMetricQueryScorer::<_, EuclidMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
        Distance::Dot => internal_raw_scorer_from_query_scorer(
            MultiMetricQueryScorer::<_, DotProductMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
        Distance::Manhattan => internal_raw_scorer_from_query_scorer(
            MultiMetricQueryScorer::<_, ManhattanMetric, _>::stored(point_id, vector_storage),
            InternalScoreEquivalence::Equivalent,
        ),
    }
}

/// [`RawScorerBuilder::build_raw_internal_scorer`] from a copy of the stored vector as a query.
pub(crate) fn raw_copy_internal_scorer<'a, V>(
    point_id: PointOffsetType,
    vector_storage: &'a V,
) -> OperationResult<Box<dyn RawScorer + 'a>>
where
    V: VectorStorageRead + RawScorerBuilder,
{
    let query = vector_storage.get_vector::<Random>(point_id);
    vector_storage.build_raw_scorer(QueryVector::from(query.as_vec_ref()))
}

/// [`RawScorerBuilder::build_raw_internal_scorer`] of a dense Turbo datatype storage.
pub(crate) fn raw_turbo_internal_scorer<'a, TStorage: TurboScoring>(
    point_id: PointOffsetType,
    vector_storage: &'a TStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    internal_raw_scorer_from_query_scorer(
        TurboQueryScorer::stored(point_id, vector_storage),
        InternalScoreEquivalence::Equivalent,
    )
}

/// [`RawScorerBuilder::build_raw_internal_scorer`] of a multivector Turbo datatype storage.
pub(crate) fn raw_turbo_multi_internal_scorer<'a, TStorage: TurboMultiScoring>(
    point_id: PointOffsetType,
    vector_storage: &'a TStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    internal_raw_scorer_from_query_scorer(
        TurboMultiQueryScorer::stored(point_id, vector_storage),
        InternalScoreEquivalence::Equivalent,
    )
}

pub static DEFAULT_STOPPED: AtomicBool = AtomicBool::new(false);

pub fn raw_sparse_scorer_volatile<'a>(
    query: QueryVector,
    vector_storage: &'a VolatileSparseVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    let QueryVector::Nearest(vector) = query else {
        return raw_sparse_scorer_impl(query, vector_storage);
    };
    let VectorInternal::Sparse(sparse_vector) = vector else {
        return Err(OperationError::service_error(
            "Sparse vector expected to be used against a sparse vector storage",
        ));
    };

    let query_scorer = SparseMetricQueryScorer::new(sparse_vector, vector_storage);

    raw_scorer_from_query_scorer(query_scorer)
}

pub fn raw_sparse_scorer_impl<'a, TVectorStorage: SparseVectorStorageRead>(
    query: QueryVector,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    match query {
        QueryVector::Nearest(_vector) => Err(OperationError::service_error(
            "Raw scorer must not be used for nearest queries",
        )),
        QueryVector::RecommendBestScore(reco_query) => {
            let reco_query: RecoQuery<SparseVector> = reco_query.transform_into()?;
            let query_scorer = SparseCustomQueryScorer::<_, _>::new(
                RecoBestScoreQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendSumScores(reco_query) => {
            let reco_query: RecoQuery<SparseVector> = reco_query.transform_into()?;
            let query_scorer = SparseCustomQueryScorer::<_, _>::new(
                RecoSumScoresQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Discover(discover_query) => {
            let discover_query: DiscoverQuery<SparseVector> = discover_query.transform_into()?;
            let query_scorer = SparseCustomQueryScorer::<_, _>::new(discover_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Context(context_query) => {
            let context_query: ContextQuery<SparseVector> = context_query.transform_into()?;
            let query_scorer = SparseCustomQueryScorer::<_, _>::new(context_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::FeedbackNaive(feedback_query) => {
            let feedback_query: NaiveFeedbackQuery<SparseVector> =
                feedback_query.transform_into()?;
            let query_scorer =
                SparseCustomQueryScorer::<_, _>::new(feedback_query.into_query(), vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
    }
}

#[cfg(feature = "testing")]
pub fn new_raw_scorer_for_test<'a>(
    vector: QueryVector,
    vector_storage: &'a VectorStorageEnum,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    new_raw_scorer(vector, vector_storage)
}

pub fn raw_scorer_impl<
    'a,
    TElement: PrimitiveVectorElement,
    TVectorStorage: DenseVectorStorageRead<TElement>,
>(
    query: QueryVector,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>>
where
    CosineMetric: Metric<TElement>,
    EuclidMetric: Metric<TElement>,
    DotProductMetric: Metric<TElement>,
    ManhattanMetric: Metric<TElement>,
{
    match vector_storage.distance() {
        Distance::Cosine => {
            new_scorer_with_metric::<TElement, CosineMetric, _>(query, vector_storage)
        }
        Distance::Euclid => {
            new_scorer_with_metric::<TElement, EuclidMetric, _>(query, vector_storage)
        }
        Distance::Dot => {
            new_scorer_with_metric::<TElement, DotProductMetric, _>(query, vector_storage)
        }
        Distance::Manhattan => {
            new_scorer_with_metric::<TElement, ManhattanMetric, _>(query, vector_storage)
        }
    }
}

fn new_scorer_with_metric<
    'a,
    TElement: PrimitiveVectorElement,
    TMetric: Metric<TElement> + 'a,
    TVectorStorage: DenseVectorStorageRead<TElement>,
>(
    query: QueryVector,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    match query {
        QueryVector::Nearest(vector) => {
            let query_scorer =
                MetricQueryScorer::<_, TMetric, _>::new(vector.try_into()?, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendBestScore(reco_query) => {
            let reco_query: RecoQuery<DenseVector> = reco_query.transform_into()?;
            let query_scorer = CustomQueryScorer::<_, TMetric, _, _>::new(
                RecoBestScoreQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendSumScores(reco_query) => {
            let reco_query: RecoQuery<DenseVector> = reco_query.transform_into()?;
            let query_scorer = CustomQueryScorer::<_, TMetric, _, _>::new(
                RecoSumScoresQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Discover(discover_query) => {
            let discover_query: DiscoverQuery<DenseVector> = discover_query.transform_into()?;
            let query_scorer =
                CustomQueryScorer::<_, TMetric, _, _>::new(discover_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Context(context_query) => {
            let context_query: ContextQuery<DenseVector> = context_query.transform_into()?;
            let query_scorer =
                CustomQueryScorer::<_, TMetric, _, _>::new(context_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::FeedbackNaive(feedback_query) => {
            let feedback_query: NaiveFeedbackQuery<DenseVector> =
                feedback_query.transform_into()?;
            let query_scorer = CustomQueryScorer::<_, TMetric, _, _>::new(
                feedback_query.into_query(),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
    }
}

pub fn raw_turbo_scorer_impl<'a, TStorage: TurboScoring>(
    query: QueryVector,
    vector_storage: &'a TStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    match query {
        QueryVector::Nearest(vector) => {
            raw_scorer_from_query_scorer(TurboQueryScorer::new(vector.try_into()?, vector_storage))
        }
        QueryVector::RecommendBestScore(reco_query) => {
            let reco_query: RecoQuery<DenseVector> = reco_query.transform_into()?;
            let query_scorer =
                TurboCustomQueryScorer::new(RecoBestScoreQuery::from(reco_query), vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendSumScores(reco_query) => {
            let reco_query: RecoQuery<DenseVector> = reco_query.transform_into()?;
            let query_scorer =
                TurboCustomQueryScorer::new(RecoSumScoresQuery::from(reco_query), vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Discover(discover_query) => {
            let discover_query: DiscoverQuery<DenseVector> = discover_query.transform_into()?;
            let query_scorer = TurboCustomQueryScorer::new(discover_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Context(context_query) => {
            let context_query: ContextQuery<DenseVector> = context_query.transform_into()?;
            let query_scorer = TurboCustomQueryScorer::new(context_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::FeedbackNaive(feedback_query) => {
            let feedback_query: NaiveFeedbackQuery<DenseVector> =
                feedback_query.transform_into()?;
            let query_scorer =
                TurboCustomQueryScorer::new(feedback_query.into_query(), vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
    }
}

pub fn raw_turbo_multi_scorer_impl<'a, TStorage: TurboMultiScoring>(
    query: QueryVector,
    vector_storage: &'a TStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    match query {
        QueryVector::Nearest(vector) => {
            let query_scorer = TurboMultiQueryScorer::new(&vector.try_into()?, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendBestScore(reco_query) => {
            let reco_query: RecoQuery<MultiDenseVectorInternal> = reco_query.transform_into()?;
            let query_scorer = TurboMultiCustomQueryScorer::new(
                RecoBestScoreQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendSumScores(reco_query) => {
            let reco_query: RecoQuery<MultiDenseVectorInternal> = reco_query.transform_into()?;
            let query_scorer = TurboMultiCustomQueryScorer::new(
                RecoSumScoresQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Discover(discover_query) => {
            let discover_query: DiscoverQuery<MultiDenseVectorInternal> =
                discover_query.transform_into()?;
            let query_scorer = TurboMultiCustomQueryScorer::new(discover_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Context(context_query) => {
            let context_query: ContextQuery<MultiDenseVectorInternal> =
                context_query.transform_into()?;
            let query_scorer = TurboMultiCustomQueryScorer::new(context_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::FeedbackNaive(feedback_query) => {
            let feedback_query: NaiveFeedbackQuery<MultiDenseVectorInternal> =
                feedback_query.transform_into()?;
            let query_scorer =
                TurboMultiCustomQueryScorer::new(feedback_query.into_query(), vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
    }
}

pub fn raw_scorer_from_query_scorer<'a>(
    query_scorer: impl QueryScorer + 'a,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    Ok(Box::new(RawScorerImpl {
        query_scorer,
        internal_score_equivalence: InternalScoreEquivalence::Divergent,
    }))
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "matches raw_scorer_from_query_scorer and RawScorerBuilder"
)]
pub(crate) fn internal_raw_scorer_from_query_scorer<'a>(
    query_scorer: impl QueryScorer + 'a,
    internal_score_equivalence: InternalScoreEquivalence,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    Ok(Box::new(RawScorerImpl {
        query_scorer,
        internal_score_equivalence,
    }))
}

pub fn raw_multi_scorer_impl<
    'a,
    TElement: PrimitiveVectorElement,
    TVectorStorage: MultiVectorStorageRead<TElement>,
>(
    query: QueryVector,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>>
where
    CosineMetric: Metric<TElement>,
    EuclidMetric: Metric<TElement>,
    DotProductMetric: Metric<TElement>,
    ManhattanMetric: Metric<TElement>,
{
    match vector_storage.distance() {
        Distance::Cosine => {
            new_multi_scorer_with_metric::<_, CosineMetric, _>(query, vector_storage)
        }
        Distance::Euclid => {
            new_multi_scorer_with_metric::<_, EuclidMetric, _>(query, vector_storage)
        }
        Distance::Dot => {
            new_multi_scorer_with_metric::<_, DotProductMetric, _>(query, vector_storage)
        }
        Distance::Manhattan => {
            new_multi_scorer_with_metric::<_, ManhattanMetric, _>(query, vector_storage)
        }
    }
}

fn new_multi_scorer_with_metric<
    'a,
    TElement: PrimitiveVectorElement,
    TMetric: Metric<TElement> + 'a,
    TVectorStorage: MultiVectorStorageRead<TElement>,
>(
    query: QueryVector,
    vector_storage: &'a TVectorStorage,
) -> OperationResult<Box<dyn RawScorer + 'a>> {
    match query {
        QueryVector::Nearest(vector) => {
            let query_scorer =
                MultiMetricQueryScorer::<_, TMetric, _>::new(&vector.try_into()?, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendBestScore(reco_query) => {
            let reco_query: RecoQuery<MultiDenseVectorInternal> = reco_query.transform_into()?;
            let query_scorer = MultiCustomQueryScorer::<_, TMetric, _, _>::new(
                RecoBestScoreQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::RecommendSumScores(reco_query) => {
            let reco_query: RecoQuery<MultiDenseVectorInternal> = reco_query.transform_into()?;
            let query_scorer = MultiCustomQueryScorer::<_, TMetric, _, _>::new(
                RecoSumScoresQuery::from(reco_query),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Discover(discover_query) => {
            let discover_query: DiscoverQuery<MultiDenseVectorInternal> =
                discover_query.transform_into()?;
            let query_scorer =
                MultiCustomQueryScorer::<_, TMetric, _, _>::new(discover_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::Context(context_query) => {
            let context_query: ContextQuery<MultiDenseVectorInternal> =
                context_query.transform_into()?;
            let query_scorer =
                MultiCustomQueryScorer::<_, TMetric, _, _>::new(context_query, vector_storage);
            raw_scorer_from_query_scorer(query_scorer)
        }
        QueryVector::FeedbackNaive(feedback_query) => {
            let feedback_query: NaiveFeedbackQuery<MultiDenseVectorInternal> =
                feedback_query.transform_into()?;
            let query_scorer = MultiCustomQueryScorer::<_, TMetric, _, _>::new(
                feedback_query.into_query(),
                vector_storage,
            );
            raw_scorer_from_query_scorer(query_scorer)
        }
    }
}

impl<TQueryScorer: QueryScorer> RawScorer for RawScorerImpl<TQueryScorer> {
    fn score_points(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        assert_eq!(points.len(), scores.len());
        self.query_scorer.score_stored_batch(points, scores)
    }

    fn score_points_scattered(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        assert_eq!(points.len(), scores.len());
        self.query_scorer.score_stored_scattered(points, scores)
    }

    fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType {
        self.query_scorer.score_internal(point_a, point_b)
    }

    fn scorer_bytes(&self) -> Option<&dyn QueryScorerBytes> {
        QueryScorerBytesImpl::new(&self.query_scorer).map(|s| s as _)
    }

    fn internal_score_equivalence(&self) -> InternalScoreEquivalence {
        self.internal_score_equivalence
    }
}

/// A [`ConditionChecker`] matching points that not deleted.
#[derive(Clone, Copy)]
pub struct NotDeletedChecker<'a> {
    /// [`BitSlice`] defining flags for deleted points (and thus their vectors).
    ///
    /// Point deleted flags should be explicitly present as `false`
    /// for each existing point in the segment.
    /// If there are no flags for some points, they are considered deleted.
    pub point_deleted: &'a BitSlice,

    /// [`BitSlice`] defining flags for deleted vectors in this segment.
    pub vec_deleted: &'a BitSlice,
}

impl ConditionChecker for NotDeletedChecker<'_> {
    type Error = OperationError;

    #[inline]
    fn check(&self, point: PointOffsetType) -> OperationResult<bool> {
        // Deleted points propagate to vectors; check vector deletion for possible early return
        // Default to not deleted if our deleted flags failed grow
        Ok(!self.vec_deleted.get_bit(point as usize).unwrap_or(false)
            // Additionally check point deletion for integrity if delete propagation to vector failed
            // Default to deleted if the point mapping was removed from the ID tracker
            && !self.point_deleted.get_bit(point as usize).unwrap_or(true))
    }

    fn check_batched<K>(&self, ids: &mut [K], select: Select, rest: Rest) -> OperationResult<usize>
    where
        K: CheckItem,
    {
        default_check_batched(ids, select, rest, |id| self.check(id))
    }
}
