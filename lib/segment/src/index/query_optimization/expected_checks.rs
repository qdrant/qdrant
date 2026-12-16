/// How the consumer of a filter checks points against it. Decides whether a condition's
/// posting list is read into a point set up front instead of checking each point through
/// the field index.
#[derive(Clone, Copy, Debug)]
pub enum ExpectedChecks {
    /// About `count` checks made in batches (plain path): on a cold index, the disk reads
    /// of one batch overlap, so a check costs a share of the read throughput.
    Batched { count: usize },
    /// Checks made one at a time, each blocking the caller until it returns (graph walk,
    /// cardinality sampling): on a cold index, every check is a full disk round trip.
    Serial,
    /// About `count` serial checks made by a graph walk. On a cold index they are read up
    /// front as for [`Self::Serial`]; on an index held in RAM a posting list is read up front
    /// when it is short next to `count`, see [`Self::reads_posting`].
    GraphWalk { count: usize },
}

/// Posting-list entries worth reading per avoided batched check on a cold index
/// (`memory: cold`): an entry is 4 sequential bytes, a check is a random disk read.
const COLD_POSTING_TO_BATCHED_CHECKS_RATIO: usize = 64;

/// Same, for an index held in RAM (cached or pinned).
const RAM_POSTING_TO_BATCHED_CHECKS_RATIO: usize = 4;

/// Batched checks worth one serial check when checks read cold storage (`memory: cold`).
///
/// A serial check waits for its own disk round trip, while a batch keeps up to 16 reads in
/// flight (the io_uring queue length), so each of its checks costs about that share of a
/// round trip.
pub const COLD_SERIAL_TO_BATCHED_CHECKS_RATIO: usize = 16;

impl ExpectedChecks {
    /// Whether a posting list of `posting_len` points is worth reading up front instead
    /// of checking points through an index that is cold (`memory: cold`) or not.
    /// `entries_per_check` is how many posting entries the index's in-RAM point check
    /// costs, see [`FieldIndexRead::posting_entries_per_check`].
    ///
    /// A serial check on a cold index is a disk round trip of ~100 µs, worth tens of
    /// thousands of sequentially read posting entries, more than any posting list in a
    /// segment: always read. On an index held in RAM a serial check is a memory lookup of
    /// 20-140 ns, against ~4.5 ns per posting entry read into a set and ~1 ns per check of
    /// the set: worth reading when the walk makes enough checks, see [`Self::GraphWalk`].
    ///
    /// [`FieldIndexRead::posting_entries_per_check`]: crate::index::field_index::FieldIndexRead::posting_entries_per_check
    pub fn reads_posting(
        self,
        posting_len: usize,
        cold_index: bool,
        entries_per_check: usize,
    ) -> bool {
        match self {
            ExpectedChecks::Batched { count } => {
                let ratio = if cold_index {
                    COLD_POSTING_TO_BATCHED_CHECKS_RATIO
                } else {
                    RAM_POSTING_TO_BATCHED_CHECKS_RATIO
                };
                posting_len <= count.saturating_mul(ratio)
            }
            ExpectedChecks::Serial => cold_index,
            ExpectedChecks::GraphWalk { count } => {
                cold_index || posting_len <= count.saturating_mul(entries_per_check)
            }
        }
    }

    /// Number of checks to size a point set for, in a segment of `total_points` points.
    /// Serial consumers have no count; assume many checks, so sets prefer bitsets.
    pub fn point_set_checks(self, total_points: usize) -> usize {
        match self {
            ExpectedChecks::Batched { count } => count,
            ExpectedChecks::Serial | ExpectedChecks::GraphWalk { count: _ } => total_points,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batched_ratios() {
        let batched = ExpectedChecks::Batched { count: 1000 };
        assert!(batched.reads_posting(64_000, true, 4));
        assert!(!batched.reads_posting(64_001, true, 4));
        assert!(batched.reads_posting(4_000, false, 4));
        assert!(!batched.reads_posting(4_001, false, 4));
    }

    #[test]
    fn test_serial_reads_only_cold() {
        assert!(ExpectedChecks::Serial.reads_posting(usize::MAX, true, 4));
        assert!(!ExpectedChecks::Serial.reads_posting(0, false, 4));
        assert_eq!(ExpectedChecks::Serial.point_set_checks(1_000), 1_000);
    }

    #[test]
    fn test_graph_walk_reads_by_index_cost() {
        let walk = ExpectedChecks::GraphWalk { count: 1000 };
        // In RAM: up to `count * entries_per_check` posting entries
        assert!(walk.reads_posting(2000, false, 2));
        assert!(!walk.reads_posting(2001, false, 2));
        assert!(walk.reads_posting(8000, false, 8));
        assert!(!walk.reads_posting(8001, false, 8));
        // Cold: always, as a serial check
        assert!(walk.reads_posting(usize::MAX, true, 2));
        assert_eq!(walk.point_set_checks(5_000), 5_000);
    }
}
