use itertools::Itertools as _;
use schemars::JsonSchema;
use segment::types::{Filter, PointIdType};
use serde::{Deserialize, Serialize};
use validator::Validate;

/// Count Request
/// Counts the number of points which satisfy the given filter.
/// If filter is not provided, the count of all points in the collection will be returned.
#[derive(Clone, Debug, PartialEq, Hash, Deserialize, Serialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct CountRequestInternal {
    /// Look only for points which satisfies this conditions
    #[validate(nested)]
    pub filter: Option<Filter>,
    /// If true, count exact number of points. If false, count approximate number of points faster.
    /// Approximate count might be unreliable during the indexing process. Default: true
    #[serde(default = "CountRequestInternal::default_exact")]
    pub exact: bool,
}

impl CountRequestInternal {
    pub const fn default_exact() -> bool {
        true
    }
}

/// Number of distinct ids in the lists of matching points read from each segment. A point that is
/// in several segments is counted once.
///
/// Each list must be sorted in ascending order and have no repeated ids, as
/// [`ReadSegmentEntry::read_filtered`] returns it. Otherwise the count is wrong.
///
/// [`ReadSegmentEntry::read_filtered`]: segment::entry::ReadSegmentEntry::read_filtered
pub fn count_distinct_sorted(mut per_segment: Vec<Vec<PointIdType>>) -> usize {
    debug_assert!(
        per_segment.iter().all(|ids| ids.is_sorted_by(|a, b| a < b)),
        "ids of each segment must be sorted and unique",
    );

    per_segment.retain(|ids| !ids.is_empty());
    match per_segment.as_slice() {
        [] => 0,
        // Ids don't repeat within a segment, so there is nothing to deduplicate
        [ids] => ids.len(),
        [_, _, ..] => per_segment.into_iter().kmerge().dedup().count(),
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn nums(ids: &[u64]) -> Vec<PointIdType> {
        ids.iter().copied().map(PointIdType::NumId).collect()
    }

    #[test]
    fn count_distinct_without_matches() {
        assert_eq!(count_distinct_sorted(vec![]), 0);
        assert_eq!(count_distinct_sorted(vec![vec![], vec![]]), 0);
    }

    #[test]
    fn count_distinct_in_one_segment() {
        assert_eq!(count_distinct_sorted(vec![nums(&[1, 5, 9])]), 3);
        assert_eq!(count_distinct_sorted(vec![vec![], nums(&[1, 5, 9])]), 3);
    }

    #[test]
    fn count_distinct_counts_shared_points_once() {
        // 5 is in all segments, 9 in two of them
        let per_segment = vec![nums(&[1, 5, 9]), nums(&[2, 5]), nums(&[5, 9, 10])];
        assert_eq!(count_distinct_sorted(per_segment), 5);
    }

    #[test]
    fn count_distinct_with_mixed_id_types() {
        let uuid = |id| PointIdType::Uuid(Uuid::from_u128(id));
        let per_segment = vec![
            vec![PointIdType::NumId(7), uuid(1), uuid(3)],
            vec![PointIdType::NumId(7), PointIdType::NumId(8), uuid(3)],
        ];
        assert_eq!(count_distinct_sorted(per_segment), 4);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "sorted and unique")]
    fn count_distinct_rejects_unsorted() {
        count_distinct_sorted(vec![nums(&[5, 1])]);
    }
}
