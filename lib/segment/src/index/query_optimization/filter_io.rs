//! Disk IO of evaluating a filter, for planners that choose between checking points one at a
//! time and reading the filter's candidates from the index.
//!
//! The unit is one disk round trip on a cold index (`memory: cold`).

use super::expected_checks::COLD_SERIAL_TO_BATCHED_CHECKS_RATIO;

/// Posting-list entries in one disk page: 4 KiB of `u32` point offsets.
const POSTING_ENTRIES_PER_PAGE: usize = 4096 / size_of::<u32>();

/// Disk IO of evaluating a filter against the points of one segment.
///
/// Reads of indexes held in RAM (cached or pinned) count as free: in RAM a check costs about
/// the same on every path, so planners compare check counts instead.
///
/// With `reads_per_check == 0` IO doesn't decide anything, and the other fields aren't
/// estimated: no preparation, and every point as checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilterIo {
    /// Disk round trips to produce the candidates of the index path before checking any of
    /// them: the pages of the cold posting lists its primary clauses read, or a share of a
    /// round trip per point for primary clauses a cold index answers point by point.
    pub prepare_reads: usize,
    /// Cold field indexes one point check reads, each a random disk read.
    pub reads_per_check: usize,
    /// Checks the index path makes after preparation: the candidates of the primary clauses,
    /// every point without primary clauses, or none if the primary clauses yield exactly the
    /// matching points.
    pub index_checks: usize,
}

impl FilterIo {
    /// Disk round trips to read a posting list of `posting_len` entries sequentially.
    pub fn posting_reads(posting_len: usize) -> usize {
        posting_len.div_ceil(POSTING_ENTRIES_PER_PAGE)
    }

    /// Disk round trips of checking `checks` points in batches, whose reads overlap.
    pub fn batched_reads(checks: usize) -> usize {
        checks.div_ceil(COLD_SERIAL_TO_BATCHED_CHECKS_RATIO)
    }

    /// Whether reading candidates from the index costs less disk IO than streaming points and
    /// checking them one at a time, `stream_checks` times. `None` if the checks read no cold
    /// index: IO doesn't decide between the paths then.
    ///
    /// The stream waits for every read of every check in turn. The index path pays its
    /// preparation, then checks its candidates in batches, whose reads overlap.
    pub fn index_is_cheaper(&self, stream_checks: usize) -> Option<bool> {
        let Self {
            prepare_reads,
            reads_per_check,
            index_checks,
        } = *self;
        if reads_per_check == 0 {
            return None;
        }
        // Both sides in batched reads, to avoid rounding small batches to whole round trips
        let ratio = COLD_SERIAL_TO_BATCHED_CHECKS_RATIO;
        let stream_cost = stream_checks
            .saturating_mul(reads_per_check)
            .saturating_mul(ratio);
        let index_cost = prepare_reads
            .saturating_mul(ratio)
            .saturating_add(index_checks.saturating_mul(reads_per_check));
        Some(stream_cost > index_cost)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io(prepare_reads: usize, reads_per_check: usize, index_checks: usize) -> FilterIo {
        FilterIo {
            prepare_reads,
            reads_per_check,
            index_checks,
        }
    }

    #[test]
    fn test_no_cold_reads_leaves_the_decision_to_check_counts() {
        assert_eq!(io(0, 0, 1_000).index_is_cheaper(1), None);
        assert_eq!(io(100, 0, 0).index_is_cheaper(usize::MAX), None);
    }

    #[test]
    fn test_serial_check_costs_a_batch_of_batched_checks() {
        // 67 serial checks vs 440 batched ones: the issue's per-segment numbers
        assert_eq!(io(1, 1, 440).index_is_cheaper(67), Some(true));
        // One serial check is worth 16 batched ones
        assert_eq!(io(0, 1, 16).index_is_cheaper(1), Some(false));
        assert_eq!(io(0, 1, 15).index_is_cheaper(1), Some(true));
    }

    #[test]
    fn test_more_cold_fields_per_check_favor_the_index() {
        // The preparation is paid once, the reads per check on every check
        let prepare_heavy = io(100, 1, 0);
        assert_eq!(prepare_heavy.index_is_cheaper(50), Some(false));
        let prepare_heavy = io(100, 3, 0);
        assert_eq!(prepare_heavy.index_is_cheaper(50), Some(true));
    }

    #[test]
    fn test_posting_and_batched_reads() {
        assert_eq!(FilterIo::posting_reads(0), 0);
        assert_eq!(FilterIo::posting_reads(1), 1);
        assert_eq!(FilterIo::posting_reads(1024), 1);
        assert_eq!(FilterIo::posting_reads(1025), 2);
        assert_eq!(FilterIo::batched_reads(16), 1);
        assert_eq!(FilterIo::batched_reads(17), 2);
    }
}
