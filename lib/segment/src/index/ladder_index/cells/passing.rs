use common::types::PointOffsetType;

use super::super::alive::Alive;
use super::leaf_points::LeafPoints;

/// The points a filter lets through, as far as the cells need to know them.
pub struct Passing<'a, S> {
    pub points: &'a LeafPoints<S>,
    pub passes: Passes<'a>,
    /// The share of all points that pass.
    pub everywhere: f32,
}

/// How to tell whether a point passes.
pub enum Passes<'a> {
    /// By its bit.
    Bits(&'a Alive),
    /// By asking.
    Check(&'a dyn Fn(PointOffsetType) -> bool),
}

impl Passes<'_> {
    /// How many of `points` pass.
    fn count(&self, points: impl Iterator<Item = PointOffsetType>) -> usize {
        match self {
            Self::Bits(alive) => alive.count(points),
            Self::Check(passes) => points.filter(|&id| passes(id)).count(),
        }
    }

    /// The share of the records of a cell that pass, given the points whose `own` records are in it.
    /// The copies of others are taken to pass as often.
    ///
    /// A cell none of whose points passes gets zero, and not a little for what its neighbors hold.
    /// When a filter keeps out the points around a query, there are thousands of such cells near it.
    /// The little of each adds up to more than the query looks for, and it stops before it gets to
    /// the points that pass.
    pub(super) fn share(&self, own: impl ExactSizeIterator<Item = PointOffsetType>) -> f32 {
        let all = own.len();
        self.count(own) as f32 / all.max(1) as f32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cell_without_a_point_that_passes_gets_nothing() {
        // The third cell holds copies alone
        let cells: [&[PointOffsetType]; 4] = [&[7, 2], &[9, 4], &[], &[0, 3, 8]];
        let passes = |id: PointOffsetType| [2, 3, 8].contains(&id);
        let shares = cells.map(|own| Passes::Check(&passes).share(own.iter().copied()));
        assert_eq!(shares, [0.5, 0.0, 0.0, 2.0 / 3.0]);
    }
}
