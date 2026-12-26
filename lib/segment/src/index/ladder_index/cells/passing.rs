use common::types::PointOffsetType;

use super::super::alive::Alive;
use super::table::Cells;

/// The points by the cells their own records are in.
#[derive(Debug)]
pub struct CellPoints {
    /// The points of cell `c` are `points[first[c]..first[c + 1]]`.
    points: Vec<PointOffsetType>,
    first: Vec<u32>,
}

impl CellPoints {
    /// `records` holds the place of the own record of every point offset, one past the last record
    /// or more for an offset without a point.
    pub fn new(records: &[u32], cells: &Cells) -> Self {
        let record_count = cells.first_record.last().map_or(0, |&end| end as usize);
        let mut owners = vec![PointOffsetType::MAX; record_count];
        for (id, &record) in (0..).zip(records) {
            if let Some(owner) = owners.get_mut(record as usize) {
                *owner = id;
            }
        }
        let mut points = Vec::with_capacity(records.len());
        let first = std::iter::once(0)
            .chain(cells.first_record.windows(2).map(|ends| {
                let owners = &owners[ends[0] as usize..ends[1] as usize];
                points.extend(owners.iter().filter(|&&id| id != PointOffsetType::MAX));
                points.len() as u32
            }))
            .collect();
        Self { points, first }
    }

    fn of(&self, cell: usize) -> &[PointOffsetType] {
        &self.points[self.first[cell] as usize..self.first[cell + 1] as usize]
    }

    /// Heap bytes.
    pub fn ram_bytes(&self) -> usize {
        (self.points.len() + self.first.len()) * size_of::<u32>()
    }
}

/// The points a filter lets through, as far as the cells need to know them.
pub struct Passing<'a> {
    pub points: &'a CellPoints,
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
    fn count(&self, points: &[PointOffsetType]) -> usize {
        match self {
            Self::Bits(alive) => alive.count(points),
            Self::Check(passes) => points.iter().filter(|&&id| passes(id)).count(),
        }
    }
}

impl Passing<'_> {
    /// The share of the records of cell `cell` that pass. Exact for the own records of the points;
    /// their copies are taken to pass as often.
    ///
    /// A cell none of whose points passes gets zero, and not a little for what its neighbors hold.
    /// When a filter keeps out the points around a query, there are thousands of such cells near it.
    /// The little of each adds up to more than the query looks for, and it stops before it gets to
    /// the points that pass.
    pub(super) fn share(&self, cell: usize) -> f32 {
        let Self {
            points,
            passes,
            everywhere: _,
        } = self;
        let own = points.of(cell);
        passes.count(own) as f32 / own.len().max(1) as f32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cell_without_a_point_that_passes_gets_nothing() {
        // The third cell holds copies alone
        let points = CellPoints {
            points: vec![7, 2, 9, 4, 0, 3, 8],
            first: vec![0, 2, 4, 4, 7],
        };
        let passes = |id: PointOffsetType| [2, 3, 8].contains(&id);
        let passing = Passing {
            points: &points,
            passes: Passes::Check(&passes),
            everywhere: 0.9,
        };
        let shares = [0, 1, 2, 3].map(|cell| passing.share(cell));
        assert_eq!(shares, [0.5, 0.0, 0.0, 2.0 / 3.0]);
    }
}
