use std::cmp::Reverse;

use crate::shards::local_shard::clock_map::RecoveryPoint;

/// How good a source is for the automatic recovery of a peer's replica
///
/// The recovering peer prefers a source that has every operation it has, so the transfer can't
/// overwrite any of them. Among those, it prefers the source whose WAL delta scan can read the
/// most records, so a WAL delta is most likely to succeed. If no source has every operation, it
/// still takes the one with the most tagged records.
///
/// The rank comes from the source's clocks and tagged records, without reading its WAL. The
/// transfer then finds out what it can do: a WAL delta, a WAL delta with a repair of the
/// recovering peer's orphan operations, or a fallback to a full copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceRank {
    /// Whether the source has every operation the recovering peer has
    ///
    /// The recovering peer isn't ahead of the source on any clock, and at equal ticks the tokens
    /// match.
    pub has_all_operations: bool,

    /// How many records the source's WAL delta scan can read backwards from the end of its WAL
    ///
    /// 0 if the source doesn't report it, on an older version.
    pub tagged_records: u64,
}

impl SourceRank {
    /// Rank a source with `source_clocks` for a recovering peer with `recovery_point`
    pub fn new(
        recovery_point: &RecoveryPoint,
        source_clocks: &RecoveryPoint,
        tagged_records: Option<u64>,
    ) -> Self {
        let has_all_operations = recovery_point.clocks_newer_than(source_clocks).is_empty()
            && !recovery_point.has_equal_clocks_with_other_token(source_clocks);

        Self {
            has_all_operations,
            tagged_records: tagged_records.unwrap_or(0),
        }
    }

    /// Key to sort sources by, best first
    pub fn sort_key(&self) -> (Reverse<bool>, Reverse<u64>) {
        let Self {
            has_all_operations,
            tagged_records,
        } = *self;

        (Reverse(has_all_operations), Reverse(tagged_records))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shards::shard::PeerId;

    const RECOVERING_PEER: PeerId = 1;
    const OTHER_PEER: PeerId = 2;

    /// The source is ahead on a clock the recovering peer knows, and has a clock it doesn't
    #[test]
    fn test_has_all_operations() {
        let mut recovery_point = RecoveryPoint::default();
        recovery_point.insert_with_token(OTHER_PEER, 0, 5, 5);
        recovery_point.insert_with_token(RECOVERING_PEER, 0, 3, 3);

        let mut source_clocks = RecoveryPoint::default();
        source_clocks.insert_with_token(OTHER_PEER, 0, 8, 8);
        source_clocks.insert_with_token(OTHER_PEER, 1, 2, 2);
        source_clocks.insert_with_token(RECOVERING_PEER, 0, 3, 3);

        let rank = SourceRank::new(&recovery_point, &source_clocks, Some(10));

        let expected = SourceRank {
            has_all_operations: true,
            tagged_records: 10,
        };

        assert_eq!(rank, expected);
    }

    /// The recovering peer wrote an orphan operation on its own clock, which the source misses
    #[test]
    fn test_misses_operation_on_own_clock() {
        let mut recovery_point = RecoveryPoint::default();
        recovery_point.insert_with_token(RECOVERING_PEER, 0, 5, 5);

        let mut source_clocks = RecoveryPoint::default();
        source_clocks.insert_with_token(RECOVERING_PEER, 0, 4, 4);

        let rank = SourceRank::new(&recovery_point, &source_clocks, Some(10));

        assert!(!rank.has_all_operations);
    }

    /// The recovering peer has a clock the source doesn't know at all
    #[test]
    fn test_misses_unknown_clock() {
        let mut recovery_point = RecoveryPoint::default();
        recovery_point.insert_with_token(OTHER_PEER, 0, 5, 5);
        recovery_point.insert_with_token(OTHER_PEER, 1, 1, 1);

        let mut source_clocks = RecoveryPoint::default();
        source_clocks.insert_with_token(OTHER_PEER, 0, 5, 5);

        let rank = SourceRank::new(&recovery_point, &source_clocks, Some(10));

        assert!(!rank.has_all_operations);
    }

    /// The source has a different operation at the recovering peer's tick
    #[test]
    fn test_misses_operation_with_other_token() {
        let mut recovery_point = RecoveryPoint::default();
        recovery_point.insert_with_token(RECOVERING_PEER, 0, 5, 50);

        let mut source_clocks = RecoveryPoint::default();
        source_clocks.insert_with_token(RECOVERING_PEER, 0, 5, 51);

        let rank = SourceRank::new(&recovery_point, &source_clocks, Some(10));

        assert!(!rank.has_all_operations);
    }

    /// An older source doesn't report its tagged records
    #[test]
    fn test_unknown_tagged_records() {
        let mut recovery_point = RecoveryPoint::default();
        recovery_point.insert_with_token(OTHER_PEER, 0, 5, 5);

        let rank = SourceRank::new(&recovery_point, &recovery_point, None);

        let expected = SourceRank {
            has_all_operations: true,
            tagged_records: 0,
        };

        assert_eq!(rank, expected);
    }

    /// A source that has every operation ranks above one that doesn't, whatever their tagged
    /// records
    #[test]
    fn test_sort_key() {
        let rank = |has_all_operations, tagged_records| SourceRank {
            has_all_operations,
            tagged_records,
        };

        let mut ranks = vec![
            rank(false, 90),
            rank(true, 1),
            rank(false, 3),
            rank(true, 5),
        ];

        ranks.sort_by_key(SourceRank::sort_key);

        let expected = vec![
            rank(true, 5),
            rank(true, 1),
            rank(false, 90),
            rank(false, 3),
        ];

        assert_eq!(ranks, expected);
    }
}
