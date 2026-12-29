//! Abandoning a filtered stream for the index when the filter turns out more selective than
//! the planner estimated.
//!
//! The planner (`plan_filtered_read`) picks between streaming points and checking each against
//! the filter, and reading the matching points from the payload index. It decides on the
//! estimated cardinality of the filter, which can be off by orders of magnitude, e.g. for
//! `nested` conditions whose elements cluster on few points. When it overestimates, the stream
//! expects to reach `limit` matches quickly but walks the whole segment instead.
//!
//! The stream observes the real selectivity as it goes. [`StreamFallback`] holds the costs the
//! planner compared, and tells the stream when what it has seen so far makes the rest of the
//! stream cost more than reading the index from scratch.

use common::types::PointOffsetType;

use crate::common::operation_error::OperationResult;
use crate::types::PointIdType;

/// When to abandon a filtered stream for the index, see the module docs.
///
/// Costs are in the planner's units: a check on the stream costs `check_cost`, reading the
/// matching points through the index costs `index_cost`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamFallback {
    /// Cost of checking one streamed point against the filter.
    pub check_cost: usize,
    /// Cost of reading the matching points through the index, from scratch.
    pub index_cost: usize,
    /// Matching points the stream is after.
    pub limit: usize,
    /// Points the stream can go through at most.
    pub stream_len: usize,
}

impl StreamFallback {
    /// Whether to abandon the stream after `checks` points checked, `matches` of which matched.
    ///
    /// The stream is abandoned when the expected cost of its remaining checks exceeds the cost
    /// of the index. The selectivity is taken as `(matches + 1) / (checks + 1)`: hopeful while
    /// few points are checked, so the stream is not abandoned on a few misses, and never zero.
    /// The checks left are bounded by the points left in the stream.
    ///
    /// The planner streams only when `limit` checks at selectivity 1 cost less than the index,
    /// so a stream is never abandoned before its first check. A stream that matches nothing is
    /// abandoned once it has spent about `index_cost / limit`: the stream wastes at most that.
    #[must_use]
    pub fn should_abandon(&self, checks: usize, matches: usize) -> bool {
        let Self {
            check_cost,
            index_cost,
            limit,
            stream_len,
        } = *self;
        if matches >= limit {
            return false;
        }
        let check_cost = check_cost as u128;
        let index_cost = index_cost as u128;

        // Expected checks to find the remaining matches, times their cost, against the index:
        // `(limit - matches) / selectivity * check_cost > index_cost`
        let missing = (limit - matches) as u128;
        let expected_cost_exceeds_index =
            missing * (checks as u128 + 1) * check_cost > index_cost * (matches as u128 + 1);

        // The stream ends at the end of the segment, whatever the selectivity
        let points_left = stream_len.saturating_sub(checks) as u128;
        let points_left_cost_exceeds_index = points_left * check_cost > index_cost;

        expected_cost_exceeds_index && points_left_cost_exceeds_index
    }

    /// Further checks after which [`Self::should_abandon`] holds for a stream at `checks` and
    /// `matches` that finds no other match, if it ever does.
    #[must_use]
    pub fn misses_until_abandoned(&self, checks: usize, matches: usize) -> Option<usize> {
        let Self {
            check_cost,
            index_cost,
            limit,
            stream_len,
        } = *self;
        if matches >= limit || check_cost == 0 {
            return None;
        }
        let checks = checks as u128;
        let check_cost = check_cost as u128;
        let index_cost = index_cost as u128;

        let missing = (limit - matches) as u128;
        let first = index_cost * (matches as u128 + 1) / (missing * check_cost);
        let last = (stream_len as u128).checked_sub(index_cost / check_cost + 1)?;
        let next = first.max(checks + 1);
        (next <= last).then(|| (next - checks) as usize)
    }
}

/// Outcome of a filtered stream that may be abandoned, see [`StreamFallback`].
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum StreamRead {
    /// The stream found `limit` matching points, or ran out of points.
    Complete(Vec<PointIdType>),
    /// The stream was abandoned after `checks` points checked: read the index instead.
    Abandoned { checks: usize },
}

/// Collect up to `limit` points of `points` passing `check`, abandoning the stream when
/// `fallback` says so.
pub(super) fn collect_filtered_stream(
    points: impl Iterator<Item = (PointIdType, PointOffsetType)>,
    limit: Option<usize>,
    mut check: impl FnMut(PointOffsetType) -> OperationResult<bool>,
    fallback: Option<&StreamFallback>,
) -> OperationResult<StreamRead> {
    let limit = limit.unwrap_or(usize::MAX);
    let mut found = Vec::new();
    if limit == 0 {
        return Ok(StreamRead::Complete(found));
    }
    let mut checks = 0usize;
    for (external_id, internal_id) in points {
        checks += 1;
        if check(internal_id)? {
            found.push(external_id);
            if found.len() >= limit {
                break;
            }
        } else if let Some(fallback) = fallback
            && fallback.should_abandon(checks, found.len())
        {
            return Ok(StreamRead::Abandoned { checks });
        }
    }
    Ok(StreamRead::Complete(found))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fallback(check_cost: usize, index_cost: usize, limit: usize) -> StreamFallback {
        StreamFallback {
            check_cost,
            index_cost,
            limit,
            stream_len: 10_000,
        }
    }

    #[test]
    fn test_not_abandoned_before_first_check() {
        // The planner streams when `limit` checks cost no more than the index
        let fallback = fallback(16, 1_000, 21);
        assert!(!fallback.should_abandon(0, 0));
    }

    #[test]
    fn test_abandoned_when_nothing_matches() {
        // 10 * (checks + 1) * 1 > 1000 from 100 checks on
        let fallback = fallback(1, 1_000, 10);
        assert!(!fallback.should_abandon(99, 0));
        assert!(fallback.should_abandon(100, 0));
    }

    #[test]
    fn test_not_abandoned_at_expected_selectivity() {
        // A quarter of the points match: 10 matches take about 40 checks
        let fallback = fallback(1, 100, 10);
        for checks in 1..=40 {
            assert!(!fallback.should_abandon(checks, checks / 4), "{checks}");
        }
    }

    #[test]
    fn test_abandoned_at_low_selectivity() {
        // One match in 100 checks: 9 more take about 450 checks, the index costs 400
        let fallback = fallback(1, 400, 10);
        assert!(fallback.should_abandon(100, 1));
        // Close to the target, few checks are left
        assert!(!fallback.should_abandon(100, 9));
    }

    #[test]
    fn test_not_abandoned_near_end_of_stream() {
        let fallback = StreamFallback {
            check_cost: 1,
            index_cost: 100,
            limit: 10,
            stream_len: 1_000,
        };
        assert!(fallback.should_abandon(800, 0));
        // 100 points left cost no more than the index
        assert!(!fallback.should_abandon(900, 0));
    }

    #[test]
    fn test_misses_until_abandoned() {
        for (check_cost, index_cost, limit) in [(1, 100, 10), (16, 1_600, 10), (3, 1_000, 7)] {
            let fallback = StreamFallback {
                check_cost,
                index_cost,
                limit,
                stream_len: 400,
            };
            for (checks, matches) in itertools::iproduct!(0..400, 0..=limit) {
                let abandoned_after =
                    (1..=400).find(|n| fallback.should_abandon(checks + n, matches));
                assert_eq!(
                    fallback.misses_until_abandoned(checks, matches),
                    abandoned_after,
                    "{fallback:?} {checks} {matches}",
                );
            }
        }
    }

    #[test]
    fn test_collect_abandons_and_completes() {
        let points = (0..1_000u32).map(|offset| (PointIdType::from(u64::from(offset)), offset));
        let only = |matching: u32| move |offset: PointOffsetType| Ok(offset == matching);

        let fallback = fallback(1, 100, 10);
        let read =
            collect_filtered_stream(points.clone(), Some(10), only(500), Some(&fallback)).unwrap();
        assert_eq!(read, StreamRead::Abandoned { checks: 10 });

        let read = collect_filtered_stream(points.clone(), Some(10), only(500), None).unwrap();
        assert_eq!(read, StreamRead::Complete(vec![PointIdType::from(500u64)]));

        // Every point matches: done after `limit` checks
        let read = collect_filtered_stream(points.clone(), Some(10), |_| Ok(true), Some(&fallback))
            .unwrap();
        let expected = (0..10u64).map(PointIdType::from).collect();
        assert_eq!(read, StreamRead::Complete(expected));

        let read = collect_filtered_stream(points, Some(0), |_| Ok(false), Some(&fallback));
        assert_eq!(read.unwrap(), StreamRead::Complete(vec![]));
    }
}
