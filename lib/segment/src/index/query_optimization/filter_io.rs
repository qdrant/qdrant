//! Disk IO of evaluating a filter on cold field indexes (`memory: cold`).

/// Disk IO of evaluating a filter against the points of one segment, in disk round trips on
/// cold field indexes (`memory: cold`). Reads of indexes held in RAM (cached or pinned) aren't
/// counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilterIo {
    /// Disk round trips to produce the candidates of the filter's primary clauses before
    /// checking any of them: the pages of the cold posting lists they read, or a share of a
    /// round trip per point for primary clauses a cold index answers point by point, in
    /// batches.
    pub prepare_reads: usize,
    /// Cold field indexes one point check reads, each a random disk read. At least 1.
    pub reads_per_check: usize,
    /// Points checked against the filter after preparation: the candidates of the primary
    /// clauses, every point without primary clauses, or none if the primary clauses yield
    /// exactly the matching points.
    pub index_checks: usize,
}
