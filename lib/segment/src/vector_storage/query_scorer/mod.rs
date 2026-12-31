use bytemuck::TransparentWrapper;
use common::typelevel::{TBool, TOption};
use common::types::{PointOffsetType, ScoreType};

use crate::common::operation_error::OperationResult;
use crate::data_types::primitive::PrimitiveVectorElement;
use crate::data_types::vectors::TypedMultiDenseVectorRef;
use crate::spaces::metric::Metric;
use crate::types::{Distance, MultiVectorComparator, MultiVectorConfig};
use crate::vector_storage::VectorOffset;

pub mod custom_query_scorer;
pub mod metric_query_scorer;
pub mod multi_custom_query_scorer;
pub mod multi_metric_query_scorer;
pub mod sparse_custom_query_scorer;
pub mod sparse_metric_query_scorer;
pub mod turbo_custom_query_scorer;
pub mod turbo_multi_custom_query_scorer;
pub mod turbo_multi_query_scorer;
pub mod turbo_query_scorer;

pub trait QueryScorer {
    /// Score a batch of points
    ///
    /// Enables underlying storage to optimize pre-fetching of data.
    /// Fallible because the vectors may come from remote storage. A single
    /// point is scored as a batch of one, see
    /// [`RawScorer::score_point`](crate::vector_storage::RawScorer::score_point).
    fn score_stored_batch(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()>;

    /// [`Self::score_stored_batch`] for random access (HNSW, filtered plain search over far-apart
    /// ids), see
    /// [`RawScorer::score_points_scattered`](crate::vector_storage::RawScorer::score_points_scattered).
    /// The scores must be the same. A scorer without a faster way for random access calls
    /// [`Self::score_stored_batch`].
    fn score_stored_scattered(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()>;

    fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType;

    type SupportsBytes: TBool;
    fn score_bytes(&self, _: Self::SupportsBytes, bytes: &[u8]) -> ScoreType;
}

pub trait QueryScorerBytes {
    fn score_bytes(&self, bytes: &[u8]) -> ScoreType;
}

#[derive(TransparentWrapper)]
#[repr(transparent)]
pub struct QueryScorerBytesImpl<TQueryScorer: QueryScorer>(
    <TQueryScorer::SupportsBytes as TBool>::TOption<TQueryScorer>,
);

impl<TQueryScorer: QueryScorer> QueryScorerBytesImpl<TQueryScorer> {
    pub fn new(query_scorer: &TQueryScorer) -> Option<&Self> {
        TQueryScorer::SupportsBytes::then_some_ref(query_scorer).map(Self::wrap_ref)
    }
}

impl<TQueryScorer: QueryScorer> QueryScorerBytes for QueryScorerBytesImpl<TQueryScorer> {
    fn score_bytes(&self, bytes: &[u8]) -> ScoreType {
        self.0.get().score_bytes(self.0.is_some(), bytes)
    }
}

/// A quantized estimate of a negative squared distance may be slightly
/// positive. Clamp it before taking the root of each winning row.
#[inline]
pub(crate) fn quantized_euclidean_max_sim(score: ScoreType) -> ScoreType {
    -(-score).max(0.0).sqrt()
}

/// ColBERT MaxSim for multi-dense vectors (see <https://arxiv.org/pdf/2112.01488.pdf>, figure 1).
/// Quantized vectors have a separate implementation in `QuantizedMultivectorStorage`.
///
/// For Euclidean distance, sum the nearest distances for each query vector.
/// Summing their squares instead can change the ranking.
pub fn score_max_similarity<T: PrimitiveVectorElement, TMetric: Metric<T>>(
    multi_dense_a: TypedMultiDenseVectorRef<'_, T>,
    multi_dense_b: TypedMultiDenseVectorRef<'_, T>,
) -> ScoreType {
    debug_assert!(!multi_dense_a.is_empty());

    let mut sum = 0.0;
    for dense_a in multi_dense_a.multi_vectors() {
        let max_sim = best_match::<T, TMetric>(dense_a, multi_dense_b);
        // Euclid returns negative squared distances. Only the best match needs a square root.
        sum += if TMetric::distance() == Distance::Euclid {
            -(-max_sim).sqrt()
        } else {
            max_sim
        };
    }
    sum
}

/// A point without this vector matches nothing and keeps the score of -inf.
#[inline]
fn best_match<T: PrimitiveVectorElement, TMetric: Metric<T>>(
    query: &[T],
    point: TypedMultiDenseVectorRef<'_, T>,
) -> ScoreType {
    let mut max_sim = ScoreType::NEG_INFINITY;
    // Manual max_by for performance.
    for vector in point.multi_vectors() {
        let sim = TMetric::similarity(query, vector);
        if sim > max_sim {
            max_sim = sim;
        }
    }
    max_sim
}

fn score_multi<T: PrimitiveVectorElement, TMetric: Metric<T>>(
    multi_vector_config: &MultiVectorConfig,
    multi_dense_a: TypedMultiDenseVectorRef<'_, T>,
    multi_dense_b: TypedMultiDenseVectorRef<'_, T>,
) -> ScoreType {
    match multi_vector_config.comparator {
        MultiVectorComparator::MaxSim => {
            score_max_similarity::<T, TMetric>(multi_dense_a, multi_dense_b)
        }
    }
}

/// Check if ids are rather contiguous to enable further optimizations
/// TODO: this can be smarter, but requires experiments with actual mmap behaviour
/// TODO: For example
///
/// - If the whole batch is less than one page - don't use prefetch
/// - If one vector is bigger than the prefetch size - don't use prefetch
/// - ???
pub fn is_read_with_prefetch_efficient<O: VectorOffset>(ids: &[O]) -> bool {
    let mut min = usize::MAX;
    let mut max = 0;
    let mut n = 0;

    for id in ids {
        let id = id.offset();
        if id < min {
            min = id;
        }
        if id > max {
            max = id;
        }
        n += 1;
    }

    if n < 2 {
        return false;
    }

    let diff = max.saturating_sub(min);

    diff < n * 2
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_types::vectors::MultiDenseVectorInternal;
    use crate::spaces::simple::EuclidMetric;

    #[test]
    fn test_check_ids_rather_contiguous() {
        assert!(!is_read_with_prefetch_efficient::<u32>(&[]));
        assert!(!is_read_with_prefetch_efficient::<u32>(&[1]));
        assert!(is_read_with_prefetch_efficient::<u32>(&[1, 2]));
        assert!(is_read_with_prefetch_efficient::<u32>(&[2, 1]));
        assert!(is_read_with_prefetch_efficient::<u32>(&[1, 2, 3, 9, 10]));
        assert!(is_read_with_prefetch_efficient::<u32>(&[
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10
        ]));
        assert!(is_read_with_prefetch_efficient::<u32>(&[
            1, 2, 3, 4, 5, 6, 7, 8, 9, 11
        ]));
        assert!(!is_read_with_prefetch_efficient::<u32>(&[
            1, 2, 3, 4, 9, 1000, 12, 14
        ]));
    }

    #[test]
    fn test_euclidean_maxsim_ranking() {
        let query = TypedMultiDenseVectorRef::new(&[0., 0., 100., 0.], 2);
        let a = TypedMultiDenseVectorRef::new(&[3., 0., 103., 0.], 2);
        let b = TypedMultiDenseVectorRef::new(&[0., 0., 105., 0.], 2);
        let score = |point| score_max_similarity::<f32, EuclidMetric>(query, point);

        // The nearest distances are (3, 3) and (0, 5). Squaring before
        // summing would prefer A (18 < 25), although B is closer (5 < 6).
        let (score_a, score_b) = (score(a), score(b));
        assert!(score_b > score_a, "A = {score_a}, B = {score_b}");
        assert_eq!(score_a, -6.);
        assert_eq!(score_b, -5.);
    }

    #[test]
    fn test_euclidean_maxsim_large_distances() {
        let query = TypedMultiDenseVectorRef::new(&[0., 0., 0., 0.], 2);
        let point = TypedMultiDenseVectorRef::new(&[1.0e19, 0.], 2);

        // Squaring the sum would overflow to -inf, the score for a missing vector.
        let score = score_max_similarity::<f32, EuclidMetric>(query, point);
        assert_eq!(score, -2.0e19);
    }

    #[test]
    fn test_euclidean_maxsim_single_query_and_missing_vector() {
        let query = TypedMultiDenseVectorRef::new(&[0., 0.], 2);
        let point = TypedMultiDenseVectorRef::new(&[1., 1., 2., 2.], 2);
        // Single-row examples use the same units as multi-row examples in custom queries.
        assert_eq!(
            score_max_similarity::<f32, EuclidMetric>(query, point),
            -2.0_f32.sqrt()
        );
        assert_eq!(best_match::<f32, EuclidMetric>(&[0., 0.], point), -2.);

        let missing = TypedMultiDenseVectorRef::new(&[], 2);
        assert_eq!(
            score_max_similarity::<f32, EuclidMetric>(point, missing),
            ScoreType::NEG_INFINITY
        );
    }

    #[test]
    fn test_score_multi_euclidean() {
        let a = MultiDenseVectorInternal::try_from(vec![
            vec![1.0, 2.0, 3.0],
            vec![3.0, 3.0, 3.0],
            vec![4.0, 5.0, 6.0],
        ])
        .unwrap();
        // distance to itself
        let score = score_max_similarity::<f32, EuclidMetric>((&a).into(), (&a).into());
        assert_eq!(score, -0.0);

        let b = MultiDenseVectorInternal::try_from(vec![vec![3.0, 3.0, 3.0], vec![4.0, 2.0, 1.0]])
            .unwrap();
        let score = score_max_similarity::<f32, EuclidMetric>((&a).into(), (&b).into());
        let expected = 5.0_f32.sqrt() + 14.0_f32.sqrt();
        assert!((score + expected).abs() < 1e-6);
    }
}
