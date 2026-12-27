use super::codes::{CellCodes, code_bytes};
use super::{GROUPS, Spread};

const MAGIC: [u8; 8] = *b"LDRCELL1";
/// Magic, directions, leaves, cells.
const HEADER_BYTES: usize = MAGIC.len() + 3 * size_of::<u32>();
/// A count of this and more is a `u16` at the end of the file, and this in its byte.
const WIDE: u8 = u8::MAX;
/// Steps of the logarithm of a variance.
const VARIANCE_STEPS: f32 = 255.0;

/// The cells of all leaves, as a search keeps them in RAM.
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
    pub(super) codes: CellCodes,
    /// Per cell the step of its variance.
    variances: Vec<u8>,
    variance_ends: [f32; 2],
    pub(super) factors: [f32; GROUPS],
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
    pub fn new(cells: &[u16], counts: Vec<u16>, codes: CellCodes, spread: Spread) -> Self {
        /// The squares of large scores do not fit `f32`.
        const LARGEST: f32 = 1e37;
        let Spread { variances, factors } = spread;
        let logs: Vec<f32> = variances
            .iter()
            .map(|&variance| {
                if variance <= LARGEST {
                    variance.max(1e-30)
                } else {
                    LARGEST
                }
                .ln()
            })
            .collect();
        let (low, high) = logs
            .iter()
            .fold((f32::INFINITY, f32::NEG_INFINITY), |(low, high), &x| {
                (low.min(x), high.max(x))
            });
        let width = (high - low).max(f32::MIN_POSITIVE);
        Self {
            first_cell: running_sums(cells.iter().map(|&n| u32::from(n))),
            first_record: running_sums(counts.iter().map(|&n| u32::from(n))),
            codes,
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

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_BYTES + self.ram_bytes());
        out.extend_from_slice(&MAGIC);
        let leaves = self.first_cell.len() - 1;
        for value in [self.codes.dirs(), leaves, self.count()] {
            out.extend_from_slice(&(value as u32).to_le_bytes());
        }
        let floats = self
            .codes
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
        out.extend_from_slice(&self.codes.data);
        out.extend(
            counts()
                .filter(|&n| n >= u32::from(WIDE))
                .flat_map(|n| (n as u16).to_le_bytes()),
        );
        out
    }

    /// The table from the bytes of [`Self::to_bytes`], for an index whose leaves hold the records
    /// `leaf_offsets` and whose cells are coded along `dirs` directions. `None` if the bytes are
    /// not that.
    pub fn from_bytes(bytes: &[u8], dirs: usize, leaf_offsets: &[u32]) -> Option<Self> {
        let mut rest = bytes;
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
        {
            return None;
        }
        let count = u32_of(take(4)?)? as usize;
        let scales = f32s(take(dirs * 4)?);
        let variance_ends: [f32; 2] = f32s(take(2 * 4)?).try_into().ok()?;
        let factors: [f32; GROUPS] = f32s(take(GROUPS * 4)?).try_into().ok()?;
        let cells = u16s(take(leaves * 2)?);
        let counts = take(count)?;
        let variances = take(count)?.to_vec();
        let data = take(count.checked_mul(code_bytes(dirs))?)?.to_vec();
        let wide = u16s(take(counts.iter().filter(|&&n| n == WIDE).count() * 2)?);
        if !rest.is_empty()
            || scales
                .iter()
                .chain(&factors)
                .any(|x| !(x.is_finite() && *x > 0.0))
            || variance_ends.iter().any(|x| !x.is_finite())
        {
            return None;
        }

        let first_cell = running_sums(cells.iter().map(|&n| u32::from(n)));
        let mut wide = wide.into_iter();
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
            codes: CellCodes { scales, data },
            variances,
            variance_ends,
            factors,
        })
    }

    /// Heap bytes.
    pub fn ram_bytes(&self) -> usize {
        (self.first_cell.len() + self.first_record.len() + self.codes.scales.len()) * 4
            + self.variances.len()
            + self.codes.data.len()
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::{Rng, gaussian};
    use super::super::super::tree::Tree;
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
        let table = Cells::new(&cells, counts, codes, spread.clone());
        let leaf_offsets = [0u32, 561, 816, 1729];
        let bytes = table.to_bytes();
        let read = Cells::from_bytes(&bytes, dirs, &leaf_offsets).expect("the table");
        assert!(read == table);
        let variances = read.variance_table();
        for (cell, want) in spread.variances.iter().enumerate() {
            let got = variances[read.variance_step(cell)];
            assert!((got / want - 1.0).abs() < 0.01, "{got} for {want}");
        }
        // Another index, a cut file, a longer one
        assert!(Cells::from_bytes(&bytes, dirs + 1, &leaf_offsets).is_none());
        assert!(Cells::from_bytes(&bytes, dirs, &[0, 560, 816, 1729]).is_none());
        assert!(Cells::from_bytes(&bytes[..bytes.len() - 1], dirs, &leaf_offsets).is_none());
        let longer = [bytes.as_slice(), &[0]].concat();
        assert!(Cells::from_bytes(&longer, dirs, &leaf_offsets).is_none());
    }
}
