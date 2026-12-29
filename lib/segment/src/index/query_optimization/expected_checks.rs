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

/// Cost of one batched check through an index that is cold or not, in posting-list
/// entries read sequentially.
pub fn batched_check_cost(cold_index: bool) -> usize {
    if cold_index {
        COLD_POSTING_TO_BATCHED_CHECKS_RATIO
    } else {
        RAM_POSTING_TO_BATCHED_CHECKS_RATIO
    }
}

impl ExpectedChecks {
    /// Posting-list entries worth reading up front instead of making these checks through
    /// an index that is cold (`memory: cold`) or not. `None` when nothing is worth reading.
    ///
    /// A serial check on a cold index is a disk round trip of ~100 µs, worth tens of
    /// thousands of sequentially read posting entries, more than any posting list in a
    /// segment: unbounded. On an index held in RAM a serial check is a memory lookup,
    /// cheap next to the vector scoring around it: nothing.
    pub fn posting_budget(self, cold_index: bool) -> Option<usize> {
        match self {
            ExpectedChecks::Batched { count } => {
                Some(count.saturating_mul(batched_check_cost(cold_index)))
            }
            ExpectedChecks::Serial => cold_index.then_some(usize::MAX),
        }
    }

    /// Number of checks to size a point set for, in a segment of `total_points` points.
    /// Serial consumers have no count; assume many checks, so sets prefer bitsets.
    pub fn point_set_checks(self, total_points: usize) -> usize {
        match self {
            ExpectedChecks::Batched { count } => count,
            ExpectedChecks::Serial => total_points,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batched_ratios() {
        let batched = ExpectedChecks::Batched { count: 1000 };
        assert_eq!(batched.posting_budget(true), Some(64_000));
        assert_eq!(batched.posting_budget(false), Some(4_000));
    }

    #[test]
    fn test_serial_reads_only_cold() {
        assert_eq!(
            ExpectedChecks::Serial.posting_budget(true),
            Some(usize::MAX)
        );
        assert_eq!(ExpectedChecks::Serial.posting_budget(false), None);
        assert_eq!(ExpectedChecks::Serial.point_set_checks(1_000), 1_000);
    }
}
