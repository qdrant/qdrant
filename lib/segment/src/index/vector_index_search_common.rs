use std::cmp::Reverse;
use std::collections::BinaryHeap;

use common::bitvec::BitSlice;
use common::types::{ScoreType, ScoredPointOffset};
use itertools::Itertools;
use ordered_float::OrderedFloat;

use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::QueryVector;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::types::{
    SearchParams, default_quantization_ignore_value, default_quantization_oversampling_value,
};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

pub fn is_quantized_search<Q: QuantizedVectorsRead>(
    quantized_storage: Option<&Q>,
    params: Option<&SearchParams>,
) -> bool {
    let ignore_quantization = params
        .and_then(|p| p.quantization)
        .map(|q| q.ignore)
        .unwrap_or(default_quantization_ignore_value());
    let exact = params.is_some_and(|p| p.exact);
    quantized_storage.is_some() && !ignore_quantization && !exact
}

pub fn get_oversampled_top<Q: QuantizedVectorsRead>(
    quantized_storage: Option<&Q>,
    params: Option<&SearchParams>,
    top: usize,
) -> usize {
    let quantization_enabled = is_quantized_search(quantized_storage, params);

    let oversampling_value = params
        .and_then(|p| p.quantization)
        .map(|q| q.oversampling)
        .unwrap_or(default_quantization_oversampling_value());

    match oversampling_value {
        Some(oversampling) if quantization_enabled && oversampling > 1.0 => {
            (oversampling * top as f64) as usize
        }
        _ => top,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn postprocess_search_result<V, Q>(
    mut search_result: Vec<ScoredPointOffset>,
    point_deleted: &BitSlice,
    vector_storage: &V,
    quantized_vectors: Option<&Q>,
    vector: &QueryVector,
    params: Option<&SearchParams>,
    top: usize,
) -> OperationResult<Vec<ScoredPointOffset>>
where
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
{
    let quantization_enabled = is_quantized_search(quantized_vectors, params);

    let default_rescoring = quantized_vectors
        .as_ref()
        .map(|q| q.default_rescoring())
        .unwrap_or(false);
    let rescore = quantization_enabled
        && params
            .and_then(|p| p.quantization)
            .and_then(|q| q.rescore)
            .unwrap_or(default_rescoring);
    if rescore {
        let oversampled_top = get_oversampled_top(quantized_vectors, params, top);
        // Stopping early needs a list long enough to stop in: each extra scoring call is one
        // more round of reads in sequence, which costs latency when nothing is saved.
        if top >= ADAPTIVE_RESCORE_MIN_TOP
            && oversampled_top >= 2 * top
            && matches!(vector, QueryVector::Nearest(_))
        {
            return rescore_adaptive::<V, Q>(
                search_result,
                point_deleted,
                vector_storage,
                vector,
                top,
            );
        }
        let mut scorer = FilteredScorer::new(
            vector.to_owned(),
            vector_storage,
            None::<&Q>,
            None,
            point_deleted,
        )?;

        search_result = scorer
            .rescore_points(&mut search_result.iter().map(|x| x.idx).collect_vec())?
            .collect();
        search_result.sort_unstable();
        search_result.reverse();
    }
    search_result.truncate(top);
    Ok(search_result)
}

/// Margin, in standard deviations of the measured quantization error, that an unread candidate's
/// estimated exact score must clear to be read.
const ADAPTIVE_RESCORE_WIDTH: f64 = 3.0;
/// Quantization errors measured before the margin is trusted.
const ADAPTIVE_RESCORE_MIN_SAMPLES: usize = 8;
/// Smallest rescoring batch after the first one.
const ADAPTIVE_RESCORE_MIN_BATCH: usize = 16;
/// Adaptive rescoring is used only for at least this many results.
const ADAPTIVE_RESCORE_MIN_TOP: usize = 32;

/// Running statistics of the quantization error (`exact - quantized`) of rescored candidates.
#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct ResidualStats {
    n: usize,
    sum: f64,
    sum_sq: f64,
    max: f64,
}

impl ResidualStats {
    pub(crate) fn add(&mut self, exact: ScoreType, quantized: ScoreType) {
        let r = f64::from(exact) - f64::from(quantized);
        if self.n == 0 || r > self.max {
            self.max = r;
        }
        self.n += 1;
        self.sum += r;
        self.sum_sq += r * r;
    }

    /// Upper estimate of `exact - quantized` for an unread candidate, once enough errors are known:
    /// the larger of `mean + width * std` and the largest error seen so far.
    pub(crate) fn margin(&self, width: f64) -> Option<f64> {
        if self.n < ADAPTIVE_RESCORE_MIN_SAMPLES {
            return None;
        }
        let n = self.n as f64;
        let mean = self.sum / n;
        let var = (self.sum_sq / n - mean * mean).max(0.0);
        Some((mean + width * var.sqrt()).max(self.max))
    }
}

/// Whether rescoring can stop before the candidate with quantized score `next_quantized`:
/// its estimated exact score cannot reach the current `top`-th exact score.
pub(crate) fn can_stop_rescoring(
    next_quantized: ScoreType,
    kth_exact: Option<ScoreType>,
    stats: &ResidualStats,
    width: f64,
) -> bool {
    match (kth_exact, stats.margin(width)) {
        (Some(kth), Some(margin)) => f64::from(next_quantized) + margin < f64::from(kth),
        _ => false,
    }
}

/// Rescore an oversampled candidate list in quantized order and stop once the remaining
/// candidates cannot enter the top `top` by exact score (up to the measured quantization error).
///
/// The first batch is `top` candidates: they are needed for the bar anyway, and one scoring call
/// prefetches all of its vectors at once (`MADV_WILLNEED` over the whole call), so it keeps the
/// read parallelism of rescoring everything. Later batches are `max(16, top / 4)`.
/// Returns at most `top` points by exact score, as non-adaptive rescoring does.
fn rescore_adaptive<V, Q>(
    mut candidates: Vec<ScoredPointOffset>,
    point_deleted: &BitSlice,
    vector_storage: &V,
    vector: &QueryVector,
    top: usize,
) -> OperationResult<Vec<ScoredPointOffset>>
where
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
{
    candidates.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
    let mut scorer = FilteredScorer::new(
        vector.to_owned(),
        vector_storage,
        None::<&Q>,
        None,
        point_deleted,
    )?;
    let mut exact: Vec<ScoredPointOffset> = Vec::with_capacity(candidates.len());
    // exact scores of the best `top` so far, worst on top
    let mut best: BinaryHeap<Reverse<OrderedFloat<ScoreType>>> = BinaryHeap::with_capacity(top + 1);
    let mut stats = ResidualStats::default();
    let mut next = 0;
    while next < candidates.len() {
        let batch = if next == 0 {
            top.max(1)
        } else {
            ADAPTIVE_RESCORE_MIN_BATCH.max(top / 4)
        };
        let end = (next + batch).min(candidates.len());
        let chunk = &candidates[next..end];
        let mut ids = chunk.iter().map(|p| p.idx).collect_vec();
        let scored = scorer.score_points(&mut ids, 0)?.collect_vec();
        // `score_points` keeps the order of the ids it does not filter out
        let mut quantized = chunk.iter();
        for point in &scored {
            if let Some(q) = quantized.find(|q| q.idx == point.idx) {
                stats.add(point.score, q.score);
            }
            best.push(Reverse(OrderedFloat(point.score)));
            if best.len() > top {
                best.pop();
            }
        }
        exact.extend(scored);
        next = end;
        let kth = (best.len() >= top)
            .then(|| best.peek().map(|s| s.0.0))
            .flatten();
        if let Some(candidate) = candidates.get(next)
            && can_stop_rescoring(candidate.score, kth, &stats, ADAPTIVE_RESCORE_WIDTH)
        {
            break;
        }
    }
    exact.sort_unstable();
    exact.reverse();
    exact.truncate(top);
    Ok(exact)
}

#[cfg(test)]
mod adaptive_rescore_tests {
    use super::*;

    #[test]
    fn no_stop_before_enough_errors_or_a_full_top() {
        let mut stats = ResidualStats::default();
        for _ in 0..ADAPTIVE_RESCORE_MIN_SAMPLES - 1 {
            stats.add(1.0, 1.0);
        }
        assert!(!can_stop_rescoring(0.0, Some(10.0), &stats, 2.0));
        stats.add(1.0, 1.0);
        assert!(can_stop_rescoring(0.0, Some(10.0), &stats, 2.0));
        assert!(!can_stop_rescoring(0.0, None, &stats, 2.0));
    }

    #[test]
    fn margin_follows_measured_error() {
        let mut stats = ResidualStats::default();
        // exact is quantized + 0.1 +- 0.05
        for i in 0..100 {
            let e = if i % 2 == 0 { 0.15 } else { 0.05 };
            stats.add(1.0 + e, 1.0);
        }
        let margin = stats.margin(2.0).unwrap();
        assert!((margin - 0.2).abs() < 1e-6, "{margin}");
        // never below the largest error seen
        let mut skewed = ResidualStats::default();
        for i in 0..100 {
            skewed.add(if i == 0 { 2.0 } else { 1.0 }, 1.0);
        }
        assert!((skewed.margin(3.0).unwrap() - 1.0).abs() < 1e-6);
        // 0.75 + 0.2 < 1.0: cannot reach the bar
        assert!(can_stop_rescoring(0.75, Some(1.0), &stats, 2.0));
        // 0.85 + 0.2 >= 1.0: might
        assert!(!can_stop_rescoring(0.85, Some(1.0), &stats, 2.0));
    }
}
