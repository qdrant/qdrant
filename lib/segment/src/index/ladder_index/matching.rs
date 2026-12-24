//! Asking a filter about candidates, the best first.

use ahash::AHashMap;
use common::condition_checker::{ConditionChecker as _, Rest, Select};
use common::types::PointOffsetType;

use crate::common::operation_error::OperationResult;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;

/// Candidates asked about at once are this many times those expected to be enough.
const SPARE: f64 = 1.2;

/// The most candidates asked about at once, and the least.
const BATCH: std::ops::RangeInclusive<usize> = 32..=8192;

/// Candidates to ask about to find `wanted` that pass, when the share `passing` of them does.
pub(super) fn expected_to_ask(wanted: usize, passing: f64) -> usize {
    (wanted as f64 / passing.max(f64::MIN_POSITIVE) * SPARE).ceil() as usize
}

/// How many of them [`first_matching`] asks about at once.
pub(super) fn first_batch(wanted: usize, passing: f64) -> usize {
    expected_to_ask(wanted, passing).clamp(*BATCH.start(), *BATCH.end())
}

/// What a filter has said about points so far. A query that looks again asks about many of the same.
#[derive(Default)]
pub(super) struct Answers(AHashMap<PointOffsetType, bool>);

impl Answers {
    fn passes(&self, id: PointOffsetType) -> bool {
        self.0.get(&id).copied().unwrap_or(false)
    }

    /// Asks `filter` about those of `points` it has not been asked about.
    fn ask(
        &mut self,
        filter: &OptimizedFilter<'_>,
        points: impl Iterator<Item = PointOffsetType>,
    ) -> OperationResult<()> {
        let mut asked: Vec<PointOffsetType> =
            points.filter(|id| !self.0.contains_key(id)).collect();
        if asked.is_empty() {
            return Ok(());
        }
        self.0.extend(asked.iter().map(|&id| (id, false)));
        // The matches come in any order
        let passed = filter.check_batched(&mut asked, Select::Matches, Rest::Discard)?;
        self.0.extend(asked[..passed].iter().map(|&id| (id, true)));
        Ok(())
    }
}

/// The places of the first `wanted` of `candidates` that pass `filter`, ascending, and how many of
/// the candidates it took to find them. About the share `passing` is expected to pass.
///
/// Stops with what it has when less than the share `least` of the candidates passes.
///
/// A filter that reads its index from storage is asked about many candidates at once, for each time
/// is a round of reads or two.
pub(super) fn first_matching(
    filter: &OptimizedFilter<'_>,
    candidates: impl ExactSizeIterator<Item = PointOffsetType>,
    wanted: usize,
    passing: f64,
    least: f64,
    answers: &mut Answers,
) -> OperationResult<(Vec<usize>, usize)> {
    let mut found: Vec<usize> = Vec::with_capacity(wanted.min(candidates.len()));
    let count = candidates.len();
    let mut candidates = candidates.enumerate();
    // The candidates up to the last one found, or all when they were not enough
    let looked_at = |found: &[usize]| match found.last() {
        Some(&last) if found.len() == wanted => last + 1,
        Some(_) | None => count,
    };
    if !filter.reads_cold_index() {
        let passing = candidates.filter(|&(_, id)| filter.check_infallible(id));
        found.extend(passing.map(|(place, _)| place).take(wanted));
        let looked_at = looked_at(&found);
        return Ok((found, looked_at));
    }

    let mut passing = passing;
    let mut asked = 0usize;
    while found.len() < wanted {
        let batch = first_batch(wanted - found.len(), passing);
        let next: Vec<(usize, PointOffsetType)> = candidates.by_ref().take(batch).collect();
        if next.is_empty() {
            break;
        }
        answers.ask(filter, next.iter().map(|&(_, id)| id))?;
        let before = found.len();
        let passed = next.iter().filter(|&&(_, id)| answers.passes(id));
        found.extend(passed.map(|&(place, _)| place));
        // What the best candidates say of the next ones is worth more than an estimate for all
        // points
        let share = (found.len() - before) as f64 / next.len() as f64;
        passing = share.min(passing);
        asked += next.len();
        if (found.len() as f64) < least * asked as f64 && found.len() < wanted {
            return Ok((found, asked));
        }
    }
    found.truncate(wanted);
    let looked_at = looked_at(&found);
    Ok((found, looked_at))
}
