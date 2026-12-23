//! Rescoring coverage: the rescoring strategy a run starts with, the quantization configs each
//! vector name may have in its segments, and the oracle for the scores of a search that
//! rescores.
//!
//! A search returns the exact score of each point (its original vector against the query) when
//! every segment that may hold its candidates either has no quantization, or rescores its
//! quantized results with the original vectors. Then the scores can be checked against the
//! model, whichever way the shard splits the rescoring (`by_segment`, `by_shard`, `auto`), and a
//! wrong candidate cut, a stale offset, or a point rescored in the wrong segment shows up as a
//! wrong score, a wrong order, or a wrong payload or vector.

use std::collections::{BTreeMap, BTreeSet};

use segment::types::{Distance, QuantizationSearchParams, VectorNameBuf};

use super::{ALL_CANDIDATES, QuantizationKind, VectorKind, candidate_of, fixture};
use crate::config::RescoringStrategy;
use crate::operations::types::Datatype;

/// Every rescoring strategy, in the order [`initial_rescoring_strategy`] picks them.
pub(super) const RESCORING_STRATEGIES: [RescoringStrategy; 3] = [
    RescoringStrategy::Auto,
    RescoringStrategy::ByShard,
    RescoringStrategy::BySegment,
];

/// Quantization configs `Op::SetQuantization` switches between; `None` disables quantization.
pub(super) const QUANTIZATION_CHOICES: [Option<QuantizationKind>; 7] = [
    None,
    Some(QuantizationKind::Scalar),
    Some(QuantizationKind::Product),
    Some(QuantizationKind::Binary),
    Some(QuantizationKind::Turbo),
    Some(QuantizationKind::TurboBits1_5),
    Some(QuantizationKind::TurboBits8),
];

/// Strategy the collection starts with. Keyed off the seed rather than drawn, so the op stream
/// is the same for every strategy; `Op::SetRescoringStrategy` changes it during the run.
pub(super) fn initial_rescoring_strategy(seed: u64) -> RescoringStrategy {
    // Other seed-keyed knobs use `seed % 2` and `(seed / 12) % 2`: divide by a coprime stride
    // so the strategy doesn't move in lockstep with them.
    RESCORING_STRATEGIES[((seed / 7) % RESCORING_STRATEGIES.len() as u64) as usize]
}

/// Whether the model can predict the exact score of a point for this vector name: dense
/// `Float32` storage scored with Dot or Cosine, so the original vector is what the model holds.
/// (Other datatypes score against a converted query, Euclid and Manhattan are left out to keep
/// the oracle to one formula.)
pub(super) fn is_score_checkable(name: &str) -> bool {
    let candidate = candidate_of(name);
    matches!(candidate.kind, VectorKind::Dense(_))
        && matches!(candidate.datatype, None | Some(Datatype::Float32))
        && matches!(candidate.distance, Distance::Dot | Distance::Cosine)
}

/// Whether `Op::SetQuantization` may change the quantization of this vector name: score
/// checkable, and without HNSW inline storage (which requires a quantization, so it can't be
/// disabled, and whose layout depends on it).
pub(super) fn is_quantization_target(name: &str) -> bool {
    is_score_checkable(name) && !candidate_of(name).inline_storage
}

/// What the rescoring ops know and saw during a run.
pub(super) struct RescoreState {
    pub(super) history: QuantizationHistory,
    pub(super) stats: RescoreStats,
}

impl RescoreState {
    pub(super) fn new() -> Self {
        Self {
            history: QuantizationHistory::new(),
            stats: RescoreStats::default(),
        }
    }
}

/// How much of the `SearchRescore` checks a run covered, printed at its end: a green run that
/// checked no score proves nothing.
#[derive(Debug, Default)]
pub(super) struct RescoreStats {
    /// Requests sent
    pub(super) requests: usize,
    /// Requests whose scores were checked against the exact scores
    pub(super) exact_requests: usize,
    /// Points whose score was checked against the exact score
    pub(super) exact_points: usize,
    /// `SetQuantization` and `SetRescoringStrategy` ops applied
    pub(super) config_changes: usize,
}

/// Quantization configs each vector name had during the run.
///
/// A config change rebuilds the segments in the background, and not at all while the optimizer
/// is off: segments built under every earlier config may still serve searches. So the history
/// only grows; the score check holds only if it holds for every config in it.
pub(super) struct QuantizationHistory {
    configs: BTreeMap<VectorNameBuf, Vec<Option<QuantizationKind>>>,
}

impl QuantizationHistory {
    /// The configs of the fixture.
    pub(super) fn new() -> Self {
        let configs = ALL_CANDIDATES
            .iter()
            .filter(|candidate| matches!(candidate.kind, VectorKind::Dense(_)))
            .map(|candidate| (candidate.name.to_string(), vec![candidate.quantization]))
            .collect();
        Self { configs }
    }

    pub(super) fn record(&mut self, name: &str, kind: Option<QuantizationKind>) {
        let configs = self.configs.entry(name.to_string()).or_default();
        if !configs.contains(&kind) {
            configs.push(kind);
        }
    }

    /// Whether a nearest search over `name` with `params` returns the exact score of every
    /// point: each segment scores with original vectors, or rescores with them.
    pub(super) fn returns_exact_scores(
        &self,
        name: &str,
        params: &QuantizationSearchParams,
    ) -> bool {
        let QuantizationSearchParams {
            ignore,
            rescore,
            oversampling: _,
        } = *params;
        if !is_score_checkable(name) {
            return false;
        }
        // An inline-storage graph searches its own layout; only an explicit rescore is known to
        // read the original vectors again
        if candidate_of(name).inline_storage {
            return !ignore && rescore == Some(true);
        }
        if ignore {
            return true;
        }
        let Some(configs) = self.configs.get(name) else {
            return false;
        };
        configs.iter().all(|kind| match kind {
            None => true,
            Some(kind) => {
                rescore.unwrap_or_else(|| fixture::quantization_config(*kind).rescores_by_default())
            }
        })
    }

    /// The configs of `name` so far, for failure messages.
    pub(super) fn configs(&self, name: &str) -> &[Option<QuantizationKind>] {
        self.configs.get(name).map_or(&[], Vec::as_slice)
    }
}

/// Exact score of `stored` (as the model holds it: normalized for Cosine) against `query`, as a
/// search returns it.
pub(super) fn exact_score(distance: Distance, query: &[f32], stored: &[f32]) -> f32 {
    let dot = |q: &[f32]| q.iter().zip(stored).map(|(a, b)| a * b).sum::<f32>();
    match distance {
        Distance::Dot => dot(query),
        Distance::Cosine => {
            let norm = query.iter().map(|x| x * x).sum::<f32>().sqrt();
            if norm == 0.0 {
                return dot(query);
            }
            let normalized: Vec<f32> = query.iter().map(|x| x / norm).collect();
            dot(&normalized)
        }
        Distance::Euclid | Distance::Manhattan => {
            unreachable!("not a score-checkable distance: {distance:?}")
        }
    }
}

/// Whether an engine score matches the exact score, up to the rounding of a different
/// summation order (SIMD lanes).
pub(super) fn score_matches(engine: f32, exact: f32) -> bool {
    (engine - exact).abs() <= 1e-4 * exact.abs().max(1.0)
}

/// Names a `SearchRescore` op can target among the active ones.
pub(super) fn score_checkable_names(active: &BTreeSet<VectorNameBuf>) -> Vec<&VectorNameBuf> {
    active
        .iter()
        .filter(|name| is_score_checkable(name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(ignore: bool, rescore: Option<bool>) -> QuantizationSearchParams {
        QuantizationSearchParams {
            ignore,
            rescore,
            oversampling: None,
        }
    }

    #[test]
    fn exact_scores_follow_every_config_in_history() {
        let mut history = QuantizationHistory::new();
        // "v" starts with binary quantization, which rescores by default
        assert!(history.returns_exact_scores("v", &params(false, None)));
        assert!(!history.returns_exact_scores("v", &params(false, Some(false))));
        assert!(history.returns_exact_scores("v", &params(true, Some(false))));
        // Once it had scalar quantization, some segments may not rescore by default
        history.record("v", Some(QuantizationKind::Scalar));
        assert!(!history.returns_exact_scores("v", &params(false, None)));
        assert!(history.returns_exact_scores("v", &params(false, Some(true))));
        // No quantization: exact
        assert!(history.returns_exact_scores("a", &params(false, Some(false))));
        // Inline storage: only an explicit rescore
        assert!(!history.returns_exact_scores("i", &params(false, None)));
        assert!(!history.returns_exact_scores("i", &params(true, None)));
        assert!(history.returns_exact_scores("i", &params(false, Some(true))));
        // Not Float32
        assert!(!history.returns_exact_scores("h", &params(true, None)));
    }

    #[test]
    fn initial_strategy_covers_all() {
        let picked: BTreeSet<_> = (0..64)
            .map(|seed| format!("{:?}", initial_rescoring_strategy(seed)))
            .collect();
        assert_eq!(picked.len(), RESCORING_STRATEGIES.len());
    }
}
