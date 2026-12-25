//! A condition read up front, as the points it accepts or as the points it rejects.
//!
//! A condition matching almost every point is cheap to read as the few points it rejects:
//! `match: {except: ["a"]}` as the points of `"a"` and the points without a value, or a
//! `range` holding 99% of the values as the points outside it. [`Materialized::Exclude`]
//! holds such a set, so it costs what the rejected points cost, never a set of every
//! point. Conditions read either way merge with `and` / `or` into one [`Materialized`]
//! without building a complement: a merge result never holds more points than the
//! merged sets together.
//!
//! The candidates of an `Exclude` are the points the consumer checks, which are live
//! points of the segment: the set needs to hold every rejected live point, and may hold
//! deleted ones.

use std::sync::Arc;

use super::point_set::{PointSet, PointSetContext};
use crate::index::condition_checker::ConditionCheckerEnum;

#[derive(Debug)]
pub enum Materialized {
    /// Accepts exactly the points in the set.
    Include(PointSet),
    /// Accepts every point except those in the set.
    Exclude(PointSet),
}

impl Materialized {
    /// Points accepted by every one of `sets`.
    ///
    /// `Include(A) and Exclude(B)` is `Include(A ∖ B)`, `Exclude(A) and Exclude(B)` is
    /// `Exclude(A ∪ B)`. Callers never merge an empty list.
    pub fn and_all(sets: Vec<Materialized>, context: PointSetContext) -> Self {
        let (included, excluded) = split(sets);
        let excluded = (!excluded.is_empty()).then(|| PointSet::union_sets(excluded, context));
        if included.is_empty() {
            return Materialized::Exclude(excluded.unwrap_or(PointSet::Sorted(Vec::new())));
        }
        let included = PointSet::intersection_sets(included, context);
        Materialized::Include(match excluded {
            Some(excluded) => included.difference(&excluded),
            None => included,
        })
    }

    /// Points accepted by any of `sets`.
    ///
    /// `Include(A) or Exclude(B)` is `Exclude(B ∖ A)`, `Exclude(A) or Exclude(B)` is
    /// `Exclude(A ∩ B)`. Callers never merge an empty list.
    pub fn or_all(sets: Vec<Materialized>, context: PointSetContext) -> Self {
        let (included, excluded) = split(sets);
        let included = (!included.is_empty()).then(|| PointSet::union_sets(included, context));
        if excluded.is_empty() {
            return Materialized::Include(included.unwrap_or(PointSet::Sorted(Vec::new())));
        }
        let excluded = PointSet::intersection_sets(excluded, context);
        Materialized::Exclude(match included {
            Some(included) => excluded.difference(&included),
            None => excluded,
        })
    }

    /// The checker of the accepted points.
    pub fn into_checker<'a>(self) -> ConditionCheckerEnum<'a> {
        match self {
            Materialized::Include(set) => ConditionCheckerEnum::Points(Arc::new(set)),
            Materialized::Exclude(set) => ConditionCheckerEnum::ExcludedPoints(Arc::new(set)),
        }
    }

    /// Whether `point_id` is accepted.
    pub fn accepts(&self, point_id: common::types::PointOffsetType) -> bool {
        match self {
            Materialized::Include(set) => set.contains(point_id),
            Materialized::Exclude(set) => !set.contains(point_id),
        }
    }

    /// Size of the set held, whichever side it is.
    pub fn set_len(&self) -> usize {
        match self {
            Materialized::Include(set) | Materialized::Exclude(set) => set.len(),
        }
    }
}

/// Sets of `Include` and of `Exclude`, apart.
fn split(sets: Vec<Materialized>) -> (Vec<PointSet>, Vec<PointSet>) {
    let mut included = Vec::new();
    let mut excluded = Vec::new();
    for set in sets {
        match set {
            Materialized::Include(set) => included.push(set),
            Materialized::Exclude(set) => excluded.push(set),
        }
    }
    (included, excluded)
}

#[cfg(test)]
mod tests {
    use bitvec::vec::BitVec;
    use common::types::PointOffsetType;

    use super::*;

    const TOTAL: u32 = 64;

    fn ctx(expected_checks: usize) -> PointSetContext {
        PointSetContext {
            total_points: TOTAL as usize,
            expected_checks,
        }
    }

    fn set(points: &[PointOffsetType], bits: bool) -> PointSet {
        if bits {
            let mut bitset = BitVec::repeat(false, TOTAL as usize);
            for &point in points {
                bitset.set(point as usize, true);
            }
            PointSet::Bits(bitset)
        } else {
            PointSet::Sorted(points.to_vec())
        }
    }

    fn accepted(m: &Materialized) -> Vec<PointOffsetType> {
        (0..TOTAL).filter(|&p| m.accepts(p)).collect()
    }

    /// Every combination of signs and representations merges like the brute-force check.
    #[test]
    fn merges_match_brute_force() {
        let a: &[PointOffsetType] = &[1, 3, 7, 9, 42, 63];
        let b: &[PointOffsetType] = &[3, 4, 7, 8, 63];
        let c: &[PointOffsetType] = &[0, 3, 9, 50];
        let inputs = [a, b, c];
        for signs in 0..8u32 {
            for reprs in 0..8u32 {
                for checks in [1, 1_000_000] {
                    let build = || -> Vec<Materialized> {
                        inputs
                            .iter()
                            .enumerate()
                            .map(|(i, points)| {
                                let set = set(points, reprs & (1 << i) != 0);
                                if signs & (1 << i) != 0 {
                                    Materialized::Exclude(set)
                                } else {
                                    Materialized::Include(set)
                                }
                            })
                            .collect()
                    };
                    let reference = build();
                    let accepts = |p: PointOffsetType| reference.iter().map(move |m| m.accepts(p));
                    let expected_and: Vec<_> =
                        (0..TOTAL).filter(|&p| accepts(p).all(|x| x)).collect();
                    let expected_or: Vec<_> =
                        (0..TOTAL).filter(|&p| accepts(p).any(|x| x)).collect();

                    let and = Materialized::and_all(build(), ctx(checks));
                    assert_eq!(
                        accepted(&and),
                        expected_and,
                        "and, signs {signs:b}, reprs {reprs:b}"
                    );
                    let or = Materialized::or_all(build(), ctx(checks));
                    assert_eq!(
                        accepted(&or),
                        expected_or,
                        "or, signs {signs:b}, reprs {reprs:b}"
                    );
                    // No merge result holds more than the merged sets together.
                    let together: usize = inputs.iter().map(|points| points.len()).sum();
                    assert!(and.set_len() <= together && or.set_len() <= together);
                }
            }
        }
    }
}
