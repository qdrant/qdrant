use common::types::PointOffsetType;

use super::super::alive::Alive;
use super::table::Cells;

/// Records a leaf counts for in the share of a cell of it, and all points in that of a leaf: what
/// a cell or a leaf with few points of its own goes by.
const LEAF_WEIGHT: f32 = 2.0;
const ALL_WEIGHT: f32 = 1.0;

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
    /// The share of the records that pass in every one of the cells `cells` of a leaf. Exact for
    /// the own records of the points; their copies are taken to pass as often.
    pub(super) fn shares(&self, cells: std::ops::Range<usize>, shares: &mut Vec<f32>) {
        let Self {
            points,
            passes,
            everywhere,
        } = self;
        let share = |passed: f32, all: f32, weight: f32, prior: f32| {
            (passed + weight * prior) / (all + weight)
        };
        shares.clear();
        let (mut passed_in_leaf, mut in_leaf) = (0f32, 0f32);
        for cell in cells.clone() {
            let own = points.of(cell);
            let passed = passes.count(own) as f32;
            passed_in_leaf += passed;
            in_leaf += own.len() as f32;
            shares.push(passed);
        }
        let of_leaf = share(passed_in_leaf, in_leaf, ALL_WEIGHT, *everywhere);
        for (cell, passed) in cells.zip(shares.iter_mut()) {
            *passed = share(*passed, points.of(cell).len() as f32, LEAF_WEIGHT, of_leaf);
        }
    }
}
