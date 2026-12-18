//! Whether a condition is read up front, and as which side of [`Materialized`].
//!
//! [`Materialized`]: super::materialized::Materialized
//!
//! A condition C on an indexed field splits the points into M, those it accepts, and N,
//! those it rejects. Reading M (`Include`) costs its posting entries. N (`Exclude`) is the
//! points without a value in the index plus those whose values C all rejects: the
//! postings of the rejected values, without the points that also hold an accepted value.
//! On a field where a point holds at most one value no point is in both; otherwise those
//! points are checked once, in one batch, while N is read.
//!
//! Both are priced in posting-list entries read sequentially, the unit of
//! [`ExpectedChecks::posting_budget`]: the condition is read up front as the cheaper side
//! if that costs no more than the checks it saves, and is checked point by point otherwise.

use super::expected_checks::{ExpectedChecks, batched_check_cost};

/// Point slots scanned in memory per posting entry read, when finding the points without
/// a value: a scan tests a bit or a length per slot, a posting read decodes an entry.
const SCANNED_POINTS_PER_ENTRY: usize = 8;

/// What reading each side of a condition costs in one field index.
#[derive(Debug, Clone, Copy)]
pub struct ConditionSizes {
    /// Postings of the accepted values, if the index reads the condition as postings.
    pub include: Option<usize>,
    /// The rejected side, if the index can read it.
    pub exclude: Option<ExcludeSizes>,
}

/// What reading the points a condition rejects costs in one field index.
#[derive(Debug, Clone, Copy)]
pub struct ExcludeSizes {
    /// Postings of the values the condition rejects.
    pub rejected_postings: usize,
    /// Points without a value in the index.
    pub without_values: usize,
    /// Point slots scanned in memory to find the points without a value.
    pub scanned_points: usize,
    /// A point may hold several values, so the points of the rejected postings are
    /// checked once, in one batch, to drop those holding an accepted value too.
    pub recheck: bool,
}

impl ExcludeSizes {
    /// Cost in posting entries read sequentially, through an index that is cold or not.
    pub fn cost(self, cold_index: bool) -> usize {
        let Self {
            rejected_postings,
            without_values,
            scanned_points,
            recheck,
        } = self;
        let recheck_cost = if recheck {
            rejected_postings.saturating_mul(batched_check_cost(cold_index))
        } else {
            0
        };
        rejected_postings
            .saturating_add(without_values)
            .saturating_add(scanned_points / SCANNED_POINTS_PER_ENTRY)
            .saturating_add(recheck_cost)
    }

    /// Points the set holds, at most.
    pub fn set_len(self) -> usize {
        self.rejected_postings.saturating_add(self.without_values)
    }
}

/// Which side of a condition to read up front.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Include,
    Exclude,
}

impl ConditionSizes {
    /// The side to read up front for `expected_checks` through an index that is cold or
    /// not: the cheaper one, if it costs no more than the checks it saves. `None` to
    /// check the condition point by point.
    pub fn choose(self, expected_checks: ExpectedChecks, cold_index: bool) -> Option<Side> {
        let Self { include, exclude } = self;
        let budget = expected_checks.posting_budget(cold_index)?;
        let include = include.filter(|&cost| cost <= budget);
        let exclude = exclude
            .map(|sizes| sizes.cost(cold_index))
            .filter(|&cost| cost <= budget);
        match (include, exclude) {
            (Some(include), Some(exclude)) if exclude < include => Some(Side::Exclude),
            (Some(_), _) => Some(Side::Include),
            (None, Some(_)) => Some(Side::Exclude),
            (None, None) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn exclude(rejected_postings: usize, recheck: bool) -> ExcludeSizes {
        ExcludeSizes {
            rejected_postings,
            without_values: 0,
            scanned_points: 0,
            recheck,
        }
    }

    #[test]
    fn picks_the_cheaper_side_within_the_budget() {
        let batched = ExpectedChecks::Batched { count: 1000 };
        // Cold budget: 64k entries. 99% of 1M accepted: only the excluded side fits.
        let sizes = ConditionSizes {
            include: Some(990_000),
            exclude: Some(exclude(10_000, false)),
        };
        assert_eq!(sizes.choose(batched, true), Some(Side::Exclude));
        // Small accepted side: include, as before.
        let sizes = ConditionSizes {
            include: Some(1_000),
            exclude: Some(exclude(999_000, false)),
        };
        assert_eq!(sizes.choose(batched, true), Some(Side::Include));
        // Both sides large: check point by point.
        let sizes = ConditionSizes {
            include: Some(500_000),
            exclude: Some(exclude(500_000, false)),
        };
        assert_eq!(sizes.choose(batched, true), None);
        // A recheck of 10k points costs 640k entries: over the budget.
        let sizes = ConditionSizes {
            include: Some(990_000),
            exclude: Some(exclude(10_000, true)),
        };
        assert_eq!(sizes.choose(batched, true), None);
    }

    #[test]
    fn serial_checks_read_the_cheaper_side_of_a_cold_index_only() {
        let sizes = ConditionSizes {
            include: Some(990_000),
            exclude: Some(exclude(10_000, true)),
        };
        assert_eq!(
            sizes.choose(ExpectedChecks::Serial, true),
            Some(Side::Exclude)
        );
        assert_eq!(sizes.choose(ExpectedChecks::Serial, false), None);
        let no_exclude = ConditionSizes {
            include: Some(990_000),
            exclude: None,
        };
        assert_eq!(
            no_exclude.choose(ExpectedChecks::Serial, true),
            Some(Side::Include)
        );
    }

    #[test]
    fn exclude_cost_counts_points_without_values_and_the_scan() {
        let sizes = ExcludeSizes {
            rejected_postings: 100,
            without_values: 50,
            scanned_points: 8_000,
            recheck: true,
        };
        assert_eq!(sizes.cost(false), 100 + 50 + 1_000 + 100 * 4);
        assert_eq!(sizes.cost(true), 100 + 50 + 1_000 + 100 * 64);
        assert_eq!(sizes.set_len(), 150);
    }
}
