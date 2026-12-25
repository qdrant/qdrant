use std::ops::Range;

use super::codes::code_bytes;
use super::{GROUPS, Spread};

const MAGIC: [u8; 8] = *b"LDRCELL1";
/// Magic, directions, leaves, cells.
const HEADER_BYTES: usize = MAGIC.len() + 3 * size_of::<u32>();
/// A count of this and more is a `u16` at the end of the file, and this in its byte.
const WIDE: u8 = u8::MAX;
/// Steps of the logarithm of a variance.
const VARIANCE_STEPS: f32 = 255.0;

/// The cells of all leaves, as a search keeps them in RAM. Their codes are apart, see
/// [`CodeSource`](super::source::CodeSource).
///
/// The file, little-endian: the header, the scale of every direction, the logarithms of the
/// smallest and the largest variance, the factors of the groups (all `f32`), the cells of every
/// leaf (`u16`); then column by column a value per cell: its records (a byte), the step of its
/// variance (a byte), its code; and the counts too large for a byte (`u16`).
#[derive(Debug, PartialEq)]
pub struct Cells {
    /// Leaf `l` holds the cells `first_cell[l]..first_cell[l + 1]`.
    pub(super) first_cell: Vec<u32>,
    /// Cell `c` holds the records `first_record[c]..first_record[c + 1]`.
    pub(super) first_record: Vec<u32>,
    /// The scales of the codes, see [`CellCodes`](super::codes::CellCodes).
    pub(super) scales: Vec<f32>,
    /// Per cell the step of its variance.
    variances: Vec<u8>,
    variance_ends: [f32; 2],
    pub(super) factors: [f32; GROUPS],
}

/// What an index tells of its table of cells.
#[derive(Debug, Clone, Copy)]
pub struct Shape<'a> {
    /// Directions the cells are coded along.
    pub dirs: usize,
    pub cells: usize,
    /// The first record of every leaf, and the end of the last one.
    pub leaf_offsets: &'a [u32],
}

impl Shape<'_> {
    /// The bytes of the codes in the file. All that is before them and after them is read at open.
    pub(super) fn codes_in_file(&self) -> Range<usize> {
        let floats = self.dirs + 2 + GROUPS;
        let leaves = self.leaf_offsets.len().saturating_sub(1);
        let head = HEADER_BYTES + floats * size_of::<f32>() + leaves * size_of::<u16>();
        let start = head + self.cells * 2;
        start..start + self.cells * code_bytes(self.dirs)
    }
}

/// `0`, then the running sums.
fn running_sums(counts: impl Iterator<Item = u32>) -> Vec<u32> {
    let mut sum = 0u32;
    std::iter::once(0)
        .chain(counts.map(|count| {
            sum += count;
            sum
        }))
        .collect()
}

impl Cells {
    /// `cells` holds the cells of every leaf, `counts` the records of every cell.
    pub fn new(cells: &[u16], counts: Vec<u16>, scales: Vec<f32>, spread: Spread) -> Self {
        let Spread { variances, factors } = spread;
        let logs: Vec<f32> = variances.iter().map(|v| v.max(1e-30).ln()).collect();
        let (low, high) = logs
            .iter()
            .fold((f32::INFINITY, f32::NEG_INFINITY), |(low, high), &x| {
                (low.min(x), high.max(x))
            });
        let width = (high - low).max(f32::MIN_POSITIVE);
        Self {
            first_cell: running_sums(cells.iter().map(|&n| u32::from(n))),
            first_record: running_sums(counts.iter().map(|&n| u32::from(n))),
            scales,
            variances: logs
                .iter()
                .map(|x| ((x - low) / width * VARIANCE_STEPS).round() as u8)
                .collect(),
            variance_ends: if logs.is_empty() {
                [0.0; 2]
            } else {
                [low, high]
            },
            factors,
        }
    }

    pub fn count(&self) -> usize {
        self.variances.len()
    }

    pub(super) fn leaves(&self) -> usize {
        self.first_cell.len() - 1
    }

    /// The cells of leaf `leaf`.
    pub(super) fn cells_of(&self, leaf: usize) -> Range<usize> {
        self.first_cell[leaf] as usize..self.first_cell[leaf + 1] as usize
    }

    /// Records of leaf `leaf`.
    pub(super) fn records_of(&self, leaf: usize) -> u32 {
        let first = |leaf: usize| self.first_record[self.first_cell[leaf] as usize];
        first(leaf + 1) - first(leaf)
    }

    /// The variance of every step.
    pub(super) fn variance_table(&self) -> [f32; 256] {
        let [low, high] = self.variance_ends;
        std::array::from_fn(|step| (low + step as f32 / VARIANCE_STEPS * (high - low)).exp())
    }

    pub(super) fn variance_step(&self, cell: usize) -> usize {
        usize::from(self.variances[cell])
    }

    /// The file; `codes` are those of the cells.
    pub fn to_bytes(&self, codes: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_BYTES + self.ram_bytes() + codes.len());
        out.extend_from_slice(&MAGIC);
        let leaves = self.first_cell.len() - 1;
        for value in [self.scales.len(), leaves, self.count()] {
            out.extend_from_slice(&(value as u32).to_le_bytes());
        }
        let floats = self
            .scales
            .iter()
            .chain(&self.variance_ends)
            .chain(&self.factors);
        out.extend(floats.flat_map(|x| x.to_le_bytes()));
        let cells = self.first_cell.windows(2).map(|w| (w[1] - w[0]) as u16);
        out.extend(cells.flat_map(u16::to_le_bytes));
        let counts = || self.first_record.windows(2).map(|w| w[1] - w[0]);
        out.extend(counts().map(|n| n.min(u32::from(WIDE)) as u8));
        out.extend_from_slice(&self.variances);
        out.extend_from_slice(codes);
        out.extend(
            counts()
                .filter(|&n| n >= u32::from(WIDE))
                .flat_map(|n| (n as u16).to_le_bytes()),
        );
        out
    }

    /// The table and the codes from the bytes of [`Self::to_bytes`]. `None` if the bytes are not a
    /// table of this `shape`.
    pub fn from_bytes(bytes: &[u8], shape: Shape<'_>) -> Option<(Self, Vec<u8>)> {
        let codes = shape.codes_in_file();
        let (head, rest) = bytes.split_at_checked(codes.start)?;
        let (codes, wide) = rest.split_at_checked(codes.len())?;
        Some((Self::from_parts(head, wide, shape)?, codes.to_vec()))
    }

    /// The same from what the file holds before the codes and after them.
    pub(super) fn from_parts(head: &[u8], wide: &[u8], shape: Shape<'_>) -> Option<Self> {
        let Shape {
            dirs,
            cells: count,
            leaf_offsets,
        } = shape;
        let mut rest = head;
        let mut take = |len: usize| {
            let (part, tail) = rest.split_at_checked(len)?;
            rest = tail;
            Some(part)
        };
        let u32_of = |part: &[u8]| part.try_into().ok().map(u32::from_le_bytes);
        let f32s = |part: &[u8]| -> Vec<f32> {
            let values = part.as_chunks::<4>().0.iter();
            values.map(|x| f32::from_le_bytes(*x)).collect()
        };
        let u16s = |part: &[u8]| -> Vec<u16> {
            let values = part.as_chunks::<2>().0.iter();
            values.map(|x| u16::from_le_bytes(*x)).collect()
        };

        let leaves = leaf_offsets.len().checked_sub(1)?;
        if take(MAGIC.len())? != MAGIC
            || u32_of(take(4)?)? as usize != dirs
            || u32_of(take(4)?)? as usize != leaves
            || u32_of(take(4)?)? as usize != count
        {
            return None;
        }
        let scales = f32s(take(dirs * 4)?);
        let variance_ends: [f32; 2] = f32s(take(2 * 4)?).try_into().ok()?;
        let factors: [f32; GROUPS] = f32s(take(GROUPS * 4)?).try_into().ok()?;
        let cells = u16s(take(leaves * 2)?);
        let counts = take(count)?;
        let variances = take(count)?.to_vec();
        let wide_count = counts.iter().filter(|&&n| n == WIDE).count();
        if !rest.is_empty()
            || wide.len() != wide_count * size_of::<u16>()
            || scales
                .iter()
                .chain(&factors)
                .any(|x| !(x.is_finite() && *x > 0.0))
            || variance_ends.iter().any(|x| !x.is_finite())
        {
            return None;
        }

        let first_cell = running_sums(cells.iter().map(|&n| u32::from(n)));
        let mut wide = u16s(wide).into_iter();
        let first_record = running_sums(counts.iter().map(|&n| match n {
            WIDE => wide.next().map_or(0, u32::from),
            n => u32::from(n),
        }));
        // The cells of every leaf hold its records
        let agrees = first_cell.last().copied() == Some(count as u32)
            && first_cell
                .iter()
                .zip(leaf_offsets)
                .all(|(&cell, offset)| first_record.get(cell as usize) == Some(offset));
        agrees.then_some(Self {
            first_cell,
            first_record,
            scales,
            variances,
            variance_ends,
            factors,
        })
    }

    /// Heap bytes.
    pub fn ram_bytes(&self) -> usize {
        (self.first_cell.len() + self.first_record.len() + self.scales.len()) * 4
            + self.variances.len()
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::{Rng, gaussian};
    use super::super::super::tree::Tree;
    use super::super::codes::CellCodes;
    use super::*;

    #[test]
    fn a_table_is_read_back() {
        let dirs = 37;
        let mut rng = Rng::new(1);
        let cells = [3u16, 1, 4];
        let counts = vec![7u16, 300, 254, 255, 1, 0, 900, 12];
        let centers: Vec<f32> = (0..counts.len() * dirs)
            .map(|_| gaussian(&mut rng) as f32)
            .collect();
        let spread = Spread {
            variances: (1..=counts.len()).map(|i| 1e-3 * i as f32).collect(),
            factors: std::array::from_fn(|g| 1.0 + g as f32),
        };
        let codes = CellCodes::build(&centers, &counts, dirs, &Tree::build());
        let CellCodes { scales, data } = codes;
        let count = counts.len();
        let table = Cells::new(&cells, counts, scales, spread.clone());
        let leaf_offsets = [0u32, 561, 816, 1729];
        let shape = Shape {
            dirs,
            cells: count,
            leaf_offsets: &leaf_offsets,
        };
        let bytes = table.to_bytes(&data);
        let (read, read_data) = Cells::from_bytes(&bytes, shape).expect("the table");
        assert!(read == table);
        assert!(read_data == data);
        assert_eq!(bytes[shape.codes_in_file()], data);
        let variances = read.variance_table();
        for (cell, want) in spread.variances.iter().enumerate() {
            let got = variances[read.variance_step(cell)];
            assert!((got / want - 1.0).abs() < 0.01, "{got} for {want}");
        }
        // Another index, a cut file, a longer one
        let is_read = |bytes: &[u8], shape: Shape<'_>| Cells::from_bytes(bytes, shape).is_some();
        assert!(!is_read(&bytes, Shape { dirs: 38, ..shape }));
        assert!(!is_read(&bytes, Shape { cells: 7, ..shape }));
        let leaf_offsets = &[0, 560, 816, 1729];
        assert!(!is_read(
            &bytes,
            Shape {
                leaf_offsets,
                ..shape
            }
        ));
        assert!(!is_read(&bytes[..bytes.len() - 1], shape));
        assert!(!is_read(&[bytes.as_slice(), &[0]].concat(), shape));
    }
}
