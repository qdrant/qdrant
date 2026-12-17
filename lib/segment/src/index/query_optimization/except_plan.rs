//! Whether a `match: except` condition is read up front as the points it rules out.
//!
//! The points matching `except` are those holding a value outside the list: on a field
//! with many values that is nearly the whole index. The points holding an excluded value
//! are usually few. A point outside them matches if it has any value at all, which the
//! map index knows from memory. A point among them matches only if it also holds a value
//! outside the list, which takes a check of its own values, unless every point holds one.

use super::expected_checks::ExpectedChecks;

/// Sizes of a `match: except` condition in one field index, measured before reading it.
#[derive(Debug, Clone, Copy)]
pub struct ExceptSizes {
    /// Postings of the excluded values: the points read up front.
    pub excluded_postings: usize,
    /// Postings of the other values: what collecting the matching points reads.
    pub kept_postings: usize,
    /// Whether a checked point among the excluded ones needs a read of its own values
    /// from a cold index: the index is cold and a point may hold several values.
    pub rechecks_read_cold: bool,
}

impl ExceptSizes {
    /// Whether to read the points of the excluded values up front, for `expected_checks`
    /// against an index that is `cold_index` or not.
    ///
    /// Only when they are the smaller side: otherwise collecting the matching points,
    /// as [`ExpectedChecks::reads_posting`] decides for any other condition, reads less.
    /// Then the same rule as for a posting list read up front applies. A graph walk on a
    /// cold index waits for each check, so it doesn't take this path if the excluded
    /// points it meets may each need a read of their values.
    pub fn worth_reading(self, expected_checks: ExpectedChecks, cold_index: bool) -> bool {
        let Self {
            excluded_postings,
            kept_postings,
            rechecks_read_cold,
        } = self;
        if excluded_postings > kept_postings {
            return false;
        }
        let serial_rechecks = match expected_checks {
            ExpectedChecks::Serial => rechecks_read_cold,
            ExpectedChecks::Batched { count: _ } => false,
        };
        !serial_rechecks && expected_checks.reads_posting(excluded_postings, cold_index)
    }
}
