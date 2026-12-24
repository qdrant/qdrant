//! Asking a filter about candidates, the best first.

use ahash::AHashMap;
use common::condition_checker::{ConditionChecker as _, Rest, Select};
use common::types::PointOffsetType;

use super::split::Asked;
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
fn first_batch(wanted: usize, passing: f64) -> usize {
    expected_to_ask(wanted, passing).clamp(*BATCH.start(), *BATCH.end())
}

/// A question to the payload index about the best candidates of a search.
pub(super) struct Ask<'a> {
    pub(super) filter: &'a OptimizedFilter<'a>,
    /// Whether a check of the filter reads storage.
    pub(super) reads_storage: bool,
    /// The share of the candidates expected to pass.
    pub(super) passing: f64,
    /// The search ends early when less than this share does.
    pub(super) least: f64,
    pub(super) answers: &'a mut Answers,
}

/// Times a query asks about its candidates, when fewer of them pass than it expected.
const MOST_LOOKS: usize = 3;

/// A query looks again if the share of the candidates that pass is below this part of what it
/// expected. In one look it expects at least that part of what it did in the one before.
const SHARE_AS_EXPECTED: f64 = 0.7;
const LEAST_SHARE_SEEN: f64 = 0.125;

/// How [`look_until_enough`] came to its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Looks {
    First,
    Again,
}

/// Looks for candidates and asks about them, until as many pass as were looked for.
///
/// `look` asks, and tells the share that passed. If that is less than expected, the filter keeps out
/// more of the points near the query than elsewhere, and the next look expects that. Or `listed`
/// looks among the points that pass, when `is_cheaper_to_ask` says that asking about the share seen
/// is dearer than the lists are. There is nothing left to look for once all `points` that there are
/// to ask about have been asked about.
pub(super) fn look_until_enough<T>(
    asked: &Asked<'_>,
    points: usize,
    is_cheaper_to_ask: impl Fn(f64) -> bool,
    mut look: impl FnMut(Ask<'_>) -> OperationResult<(T, Option<f64>)>,
    mut listed: impl FnMut() -> OperationResult<Option<T>>,
) -> OperationResult<(T, Looks)> {
    let mut passing = asked.passing();
    let mut answers = Answers::default();
    let mut how = Looks::First;
    let mut looks = 1;
    loop {
        let least = if looks < MOST_LOOKS || asked.can_list() {
            SHARE_AS_EXPECTED * passing
        } else {
            0.0
        };
        let (found, share) = look(Ask {
            filter: &asked.filter,
            reads_storage: asked.reads_storage(),
            passing,
            least,
            answers: &mut answers,
        })?;
        let share = share.unwrap_or(1.0);
        if share >= least || answers.looked_at >= points {
            return Ok((found, how));
        }
        how = Looks::Again;
        if (looks == MOST_LOOKS || !is_cheaper_to_ask(share))
            && let Some(found) = listed()?
        {
            return Ok((found, how));
        }
        passing = share.max(LEAST_SHARE_SEEN * passing);
        looks += 1;
    }
}

/// Point offsets and the places of their records, and the share that passed what was asked.
pub(super) type Finals = (Vec<(PointOffsetType, u32)>, Option<f64>);

/// The best `count` of the `scored` candidates that pass what there is to `ask`.
pub(super) fn pick_finals(
    mut scored: Vec<(f32, PointOffsetType, u32)>,
    count: usize,
    ask: Option<Ask<'_>>,
) -> OperationResult<Finals> {
    let place_of = |(_, id, index): (f32, PointOffsetType, u32)| (id, index);
    match ask {
        None => {
            if count < scored.len() {
                scored.select_nth_unstable_by(count - 1, |a, b| b.0.total_cmp(&a.0));
                scored.truncate(count);
            }
            Ok((scored.into_iter().map(place_of).collect(), None))
        }
        Some(ask) => {
            scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
            let ids = scored.iter().map(|&(_, id, _)| id);
            let (places, asked) = first_matching(ids, count, ask)?;
            let share = places.len() as f64 / asked.max(1) as f64;
            let picked = places.into_iter().map(|place| place_of(scored[place]));
            Ok((picked.collect(), Some(share)))
        }
    }
}

/// What a filter has said about points so far. A query that looks again asks about many of the same.
#[derive(Default)]
pub(super) struct Answers {
    passes: AHashMap<PointOffsetType, bool>,
    /// Candidates the last look went through.
    looked_at: usize,
}

impl Answers {
    fn passes(&self, id: PointOffsetType) -> bool {
        self.passes.get(&id).copied().unwrap_or(false)
    }

    /// Asks `filter` about those of `points` it has not been asked about.
    fn ask(
        &mut self,
        filter: &OptimizedFilter<'_>,
        points: impl Iterator<Item = PointOffsetType>,
    ) -> OperationResult<()> {
        let mut asked: Vec<PointOffsetType> =
            points.filter(|id| !self.passes.contains_key(id)).collect();
        if asked.is_empty() {
            return Ok(());
        }
        self.passes.extend(asked.iter().map(|&id| (id, false)));
        // The matches come in any order
        let passed = filter.check_batched(&mut asked, Select::Matches, Rest::Discard)?;
        let passed = asked[..passed].iter();
        self.passes.extend(passed.map(|&id| (id, true)));
        Ok(())
    }
}

/// The places of the first `wanted` of `candidates` that pass what there is to `ask`, ascending, and
/// how many of the candidates it took to find them.
///
/// A filter that reads its index from storage is asked about many candidates at once, for each time
/// is a round of reads or two.
pub(super) fn first_matching(
    candidates: impl ExactSizeIterator<Item = PointOffsetType>,
    wanted: usize,
    ask: Ask<'_>,
) -> OperationResult<(Vec<usize>, usize)> {
    let Ask {
        filter,
        reads_storage,
        mut passing,
        least,
        answers,
    } = ask;
    let mut found: Vec<usize> = Vec::with_capacity(wanted.min(candidates.len()));
    let count = candidates.len();
    let mut candidates = candidates.enumerate();
    // The candidates up to the last one found, or all when they were not enough
    let looked_at = |found: &[usize]| match found.last() {
        Some(&last) if found.len() == wanted => last + 1,
        Some(_) | None => count,
    };
    if !reads_storage {
        let matching = candidates.filter(|&(_, id)| filter.check_infallible(id));
        found.extend(matching.map(|(place, _)| place).take(wanted));
        let looked_at = looked_at(&found);
        answers.looked_at = looked_at;
        return Ok((found, looked_at));
    }

    let mut asked = 0usize;
    answers.looked_at = 0;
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
        answers.looked_at = asked;
        if (found.len() as f64) < least * asked as f64 && found.len() < wanted {
            return Ok((found, asked));
        }
    }
    found.truncate(wanted);
    let looked_at = looked_at(&found);
    Ok((found, looked_at))
}
