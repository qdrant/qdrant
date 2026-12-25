use std::fmt;

use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::types::PointOffsetType;

use super::stream_fallback::StreamFallback;
use crate::common::operation_error::OperationResult;
use crate::index::query_optimization::optimized_filter::{CHECK_BATCH_SIZE, OptimizedFilter};

/// Matches a stream's consumer takes at most, and the checks expected to find them.
#[derive(Clone, Copy, Debug)]
pub(super) struct StreamLimit {
    pub limit: usize,
    pub expected_checks: usize,
}

/// The items of a stream whose point passes a filter, in stream order.
///
/// Items are checked in batches, so that the reads of a batch overlap on a cold index.
/// A batch is pulled only once the matches of the previous one are consumed, and ends where
/// `fallback` abandons a stream of misses.
pub(super) struct StreamMatches<'f, 'a, T, I> {
    filter: &'f OptimizedFilter<'a>,
    items: I,
    limit: Option<StreamLimit>,
    fallback: Option<StreamFallback>,
    /// The current batch, its matches first, in stream order.
    batch: Vec<Positioned<T>>,
    /// Matches at the front of `batch`.
    batch_matches: usize,
    /// Position in `batch` of the next match to yield.
    next_match: usize,
    checks: usize,
    /// Matches in the batches checked so far, yielded or not.
    matches: usize,
    abandoned: bool,
}

impl<'f, 'a, T, I> StreamMatches<'f, 'a, T, I> {
    /// Without a `limit`, every batch is [`CHECK_BATCH_SIZE`].
    pub(super) fn new(
        filter: &'f OptimizedFilter<'a>,
        items: I,
        limit: Option<StreamLimit>,
        fallback: Option<StreamFallback>,
    ) -> Self {
        Self {
            filter,
            items,
            limit,
            fallback,
            batch: Vec::new(),
            batch_matches: 0,
            next_match: 0,
            checks: 0,
            matches: 0,
            abandoned: false,
        }
    }

    /// Checks made before `fallback` abandoned the stream, see [`StreamFallback`].
    pub(super) fn abandoned(&self) -> Option<usize> {
        self.abandoned.then_some(self.checks)
    }

    fn batch_size(&self) -> usize {
        let size = match self.limit {
            None => CHECK_BATCH_SIZE,
            Some(StreamLimit {
                limit,
                expected_checks,
            }) => {
                let first = expected_checks.max(limit).max(1);
                if self.checks == 0 {
                    first
                } else {
                    // The checks to find the missing matches at the selectivity seen so far, as
                    // `StreamFallback::should_abandon` takes it.
                    // At most `first` or the checks made so far: the stream checks fewer items
                    // past those it needs than the larger of the two.
                    let missing = limit.saturating_sub(self.matches).max(1);
                    (missing.saturating_mul(self.checks + 1) / (self.matches + 1))
                        .clamp(1, self.checks.max(first))
                }
            }
        };
        let misses_until_abandoned = self
            .fallback
            .and_then(|fallback| fallback.misses_until_abandoned(self.checks, self.matches));
        match misses_until_abandoned {
            Some(misses) => size.min(misses),
            None => size,
        }
    }
}

impl<T, I> Iterator for StreamMatches<'_, '_, T, I>
where
    T: Copy + fmt::Debug,
    I: Iterator<Item = (T, PointOffsetType)>,
{
    type Item = OperationResult<(T, PointOffsetType)>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.next_match == self.batch_matches {
            if self.abandoned {
                return None;
            }
            self.batch.clear();
            let batch_size = self.batch_size();
            let items = self.items.by_ref().take(batch_size).enumerate();
            self.batch
                .extend(items.map(|(pos, (item, id))| Positioned { pos, item, id }));
            if self.batch.is_empty() {
                return None;
            }
            let batch_matches =
                match self
                    .filter
                    .check_batched(&mut self.batch, Select::Matches, Rest::Discard)
                {
                    Ok(batch_matches) => batch_matches,
                    Err(err) => return Some(Err(err)),
                };
            self.checks += self.batch.len();
            self.matches += batch_matches;
            if let Some(fallback) = &self.fallback
                && fallback.should_abandon(self.checks, self.matches)
            {
                self.abandoned = true;
                return None;
            }
            self.batch[..batch_matches].sort_unstable_by_key(|positioned| positioned.pos);
            self.batch_matches = batch_matches;
            self.next_match = 0;
        }
        let Positioned { pos: _, item, id } = self.batch[self.next_match];
        self.next_match += 1;
        Some(Ok((item, id)))
    }
}

#[derive(Clone, Copy, Debug)]
struct Positioned<T> {
    pos: usize,
    item: T,
    id: PointOffsetType,
}

impl<T: Copy + fmt::Debug> CheckItem for Positioned<T> {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}

#[cfg(test)]
mod tests {
    use itertools::Itertools as _;

    use super::*;
    use crate::index::{ConditionCheckerEnum, TestBitOfId};

    #[test]
    fn matches_in_stream_order_until_abandoned() {
        // `should` moves the matches of its first condition ahead of the second's
        let bit = |bit| ConditionCheckerEnum::TestBitOfId(TestBitOfId(bit));
        let filter =
            OptimizedFilter::new(vec![bit(0), bit(1)], Vec::new(), 0, Vec::new(), Vec::new());
        let items = (0..3000).map(|id| (id, id));
        let expected = items
            .clone()
            .filter(|&(_, id)| filter.check_infallible(id))
            .collect_vec();
        let limit = Some(StreamLimit {
            limit: 5,
            expected_checks: 3,
        });
        let mut pulled = 0;
        let draws = items.clone().inspect(|_| pulled += 1);
        let matches = StreamMatches::new(&filter, draws, limit, None)
            .take(5)
            .collect::<OperationResult<Vec<_>>>()
            .unwrap();
        assert_eq!(matches, expected[..5]);
        assert_eq!(pulled, 8);
        let matches = StreamMatches::new(&filter, items.clone(), None, None)
            .collect::<OperationResult<Vec<_>>>()
            .unwrap();
        assert_eq!(matches, expected);

        // No id below 2^20 has bit 20
        let filter = OptimizedFilter::from_checker(bit(20));
        let fallback = StreamFallback {
            check_cost: 1,
            index_cost: 100,
            limit: 5,
            stream_len: 3000,
        };
        // Abandoned where a stream checked item by item is, whatever the checks expected
        for expected_checks in [3, 1000] {
            let limit = Some(StreamLimit {
                limit: 5,
                expected_checks,
            });
            let mut matches = StreamMatches::new(&filter, items.clone(), limit, Some(fallback));
            assert!(matches.next().is_none());
            assert_eq!(matches.abandoned(), Some(20));
            assert!(matches.next().is_none());
        }
    }
}
