//! The last rung of the ladder: every principal direction of a point at `bits` bits, in a file of
//! its own, so a search scores its candidates without the vector storage.
//!
//! A value is the projection of `x - mean` on a direction over its standard deviation. Its code
//! is the cell of the nested codebook's deepest level ([`Tree::code`]) and the part of that cell,
//! cut in `2^(bits - LEVELS)` equal parts, the value falls into; the reconstruction is the middle
//! of the part ([`Tree::fine_bits`]).
//!
//! The codes are nested in the stage records of the leaves: those hold the top bits of the cell
//! of a direction, as many as its level, and the final record only the bits below them. A search
//! has the stage records of a candidate before it reads the final one. The stored bits of a
//! point are packed back to back, lowest bit first.

use uuid::Uuid;

use super::config::FINAL_TAIL_BYTES;
use super::pca::dot;
use super::tree::{LEVELS, Tree};
use crate::types::{ExtendedPointId, PointIdType, SeqNumberType};

/// The outer cells of the codebook end here, in standard deviations.
const LIMIT: f64 = 9.0;

pub const MIN_FINAL_BITS: usize = LEVELS + 1;
pub const MAX_FINAL_BITS: usize = 16;

/// Kinds of the external id in the tail of a final record.
const TAIL_NO_POINT: u8 = 0;
const TAIL_NUM_ID: u8 = 1;
const TAIL_UUID: u8 = 2;

/// Writes the tail of a final record: the external id and the version of its point, or of no
/// point for an offset without one.
pub fn write_tail(point: Option<(PointIdType, SeqNumberType)>, out: &mut [u8]) {
    debug_assert_eq!(out.len(), FINAL_TAIL_BYTES);
    out.fill(0);
    let Some((id, version)) = point else {
        out[0] = TAIL_NO_POINT;
        return;
    };
    let (kind, id) = match id {
        ExtendedPointId::NumId(id) => (TAIL_NUM_ID, u128::from(id)),
        ExtendedPointId::Uuid(id) => (TAIL_UUID, id.as_u128()),
    };
    out[0] = kind;
    out[1..17].copy_from_slice(&id.to_le_bytes());
    out[17..25].copy_from_slice(&version.to_le_bytes());
}

/// The point of the tail of a final record, `None` for an offset without one.
pub fn read_tail(tail: &[u8]) -> Option<(PointIdType, SeqNumberType)> {
    let (kind, rest) = tail.split_first()?;
    let (id, version) = rest.split_first_chunk::<16>()?;
    let id = u128::from_le_bytes(*id);
    let version = SeqNumberType::from_le_bytes(*version.first_chunk::<8>()?);
    let id = match *kind {
        TAIL_NUM_ID => ExtendedPointId::NumId(u64::try_from(id).ok()?),
        TAIL_UUID => ExtendedPointId::Uuid(Uuid::from_u128(id)),
        _ => return None,
    };
    Some((id, version))
}

pub struct FinalCoder {
    dim: usize,
    bits: usize,
    /// `dim x dim`: all principal directions, by descending variance.
    dirs: Vec<f32>,
    /// `mean . d_i` and the standard deviation along every direction.
    mean_proj: Vec<f32>,
    sd: Vec<f32>,
    mean: Vec<f32>,
    tree: Tree,
    /// Low edge and width of a part, per deepest cell.
    cell_low: Vec<f64>,
    part_width: Vec<f64>,
    /// The reconstruction of every code.
    recs: Vec<f32>,
    /// Top bits of the code of every direction that the stage records hold.
    known: Vec<u8>,
    code_bytes: usize,
}

/// A query prepared for [`FinalCoder::estimate`].
pub struct FinalQuery {
    /// `q . mean`.
    bias: f32,
    /// `(q . d_i) sd_i` per direction.
    weights: Vec<f32>,
}

impl FinalCoder {
    /// `dirs` holds all `dim` directions, `eig` their variances, `stage_levels` the level of the
    /// first directions in the stage records (none for the rest).
    pub fn new(
        mean: Vec<f32>,
        dirs: Vec<f32>,
        eig: &[f64],
        bits: usize,
        stage_levels: &[u8],
    ) -> Self {
        let dim = mean.len();
        assert!(
            (MIN_FINAL_BITS..=MAX_FINAL_BITS).contains(&bits),
            "final stage of {bits} bits",
        );
        assert_eq!(dirs.len(), dim * dim);
        assert_eq!(eig.len(), dim);
        assert!(stage_levels.len() <= dim);
        assert!(
            stage_levels
                .iter()
                .all(|&level| usize::from(level) <= LEVELS)
        );
        let known: Vec<u8> = (0..dim)
            .map(|i| stage_levels.get(i).copied().unwrap_or(0))
            .collect();
        let stored_bits = dim * bits - known.iter().map(|&k| usize::from(k)).sum::<usize>();
        let tree = Tree::build();
        let parts = 1usize << (bits - LEVELS);
        let cells = tree.thresholds.len() + 1;
        let mut cell_low = Vec::with_capacity(cells);
        let mut part_width = Vec::with_capacity(cells);
        let mut recs = Vec::with_capacity(cells * parts);
        for cell in 0..cells {
            let low = match cell.checked_sub(1) {
                Some(below) => f64::from(tree.thresholds[below]),
                None => -LIMIT,
            };
            let high = tree.thresholds.get(cell).map_or(LIMIT, |&t| f64::from(t));
            let width = (high - low) / parts as f64;
            cell_low.push(low);
            part_width.push(width);
            recs.extend((0..parts).map(|part| (low + (part as f64 + 0.5) * width) as f32));
        }
        let mean_proj = dirs.chunks_exact(dim).map(|d| dot(d, &mean)).collect();
        let sd = eig
            .iter()
            .map(|&l| (l.max(0.0).sqrt() as f32).max(1e-12))
            .collect();
        Self {
            dim,
            bits,
            dirs,
            mean_proj,
            sd,
            mean,
            tree,
            cell_low,
            part_width,
            recs,
            known,
            code_bytes: stored_bits.div_ceil(8),
        }
    }

    /// Bytes of the stored bits of one point.
    pub fn code_bytes(&self) -> usize {
        self.code_bytes
    }

    /// Bits of direction `i` the final record stores.
    fn stored(&self, i: usize) -> usize {
        self.bits - usize::from(self.known[i])
    }

    /// The code of `value`, whose cell of the deepest level is `cell`.
    fn code(&self, value: f32, cell: u8) -> u32 {
        let parts = 1u32 << (self.bits - LEVELS);
        let cell = usize::from(cell);
        let part = ((f64::from(value) - self.cell_low[cell]) / self.part_width[cell])
            .floor()
            .clamp(0.0, f64::from(parts - 1));
        cell as u32 * parts + part as u32
    }

    /// Writes the stored bits of `x` to `out` of [`Self::code_bytes`] bytes; `along` holds `x . d_i`
    /// for all directions. Returns the cell of the codebook's deepest level of every direction.
    pub fn encode(&self, along: &[f32], out: &mut [u8]) -> Vec<u8> {
        let values: Vec<f32> = along
            .iter()
            .zip(&self.mean_proj)
            .zip(&self.sd)
            .map(|((x, mean), sd)| (x - mean) / sd)
            .collect();
        let mut cells = vec![0u8; self.dim];
        self.tree.codes(&values, &mut cells);
        out.fill(0);
        let mut bit = 0usize;
        for (i, (&value, &cell)) in values.iter().zip(&cells).enumerate() {
            let stored = self.stored(i);
            let code = self.code(value, cell) & ((1u32 << stored) - 1);
            // A code of at most 16 bits starting at any bit of a byte spans three bytes
            let wide = code << (bit % 8);
            let byte = bit / 8;
            out[byte] |= wide as u8;
            if let Some(next) = out.get_mut(byte + 1) {
                *next |= (wide >> 8) as u8;
            }
            if let Some(next) = out.get_mut(byte + 2) {
                *next |= (wide >> 16) as u8;
            }
            bit += stored;
        }
        cells
    }

    pub fn query(&self, q: &[f32]) -> FinalQuery {
        let weights = self
            .dirs
            .chunks_exact(self.dim)
            .zip(&self.sd)
            .map(|(d, sd)| dot(q, d) * sd)
            .collect();
        FinalQuery {
            bias: dot(q, &self.mean),
            weights,
        }
    }

    /// Estimate of `q . x` from the stored bits of `x` and `prefixes`, the cell of its first
    /// directions at their stage level ([`super::codes::Coder::prefixes`]).
    pub fn estimate(&self, query: &FinalQuery, prefixes: &[u8], codes: &[u8]) -> f32 {
        let byte_at = |index: usize| codes.get(index).map_or(0, |&b| u32::from(b));
        let mut acc = [0f32; 4];
        let mut bit = 0usize;
        for (i, weight) in query.weights.iter().enumerate() {
            let byte = bit / 8;
            let wide = byte_at(byte) | (byte_at(byte + 1) << 8) | (byte_at(byte + 2) << 16);
            let stored = self.stored(i);
            let low = (wide >> (bit % 8)) & ((1u32 << stored) - 1);
            let prefix = prefixes.get(i).map_or(0, |&prefix| u32::from(prefix));
            acc[i & 3] += weight * self.recs[((prefix << stored) | low) as usize];
            bit += stored;
        }
        query.bias + (acc[0] + acc[1]) + (acc[2] + acc[3])
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng};

    use super::super::projection::Projection;
    use super::*;

    /// An orthonormal base: the axes, rotated in pairs.
    fn base(dim: usize) -> Vec<f32> {
        let mut dirs = vec![0f32; dim * dim];
        for pair in 0..dim / 2 {
            let (a, b) = (2 * pair, 2 * pair + 1);
            let (sin, cos) = (0.3f32 + pair as f32).sin_cos();
            dirs[a * dim + a] = cos;
            dirs[a * dim + b] = sin;
            dirs[b * dim + a] = -sin;
            dirs[b * dim + b] = cos;
        }
        dirs
    }

    #[test]
    fn tails_round_trip() {
        let mut tail = [0u8; FINAL_TAIL_BYTES];
        let uuid = Uuid::from_u128(0x1234_5678_9abc_def0_0fed_cba9_8765_4321);
        for point in [
            None,
            Some((ExtendedPointId::NumId(u64::MAX), 7)),
            Some((ExtendedPointId::Uuid(uuid), u64::MAX)),
        ] {
            write_tail(point, &mut tail);
            assert_eq!(read_tail(&tail), point);
        }
    }

    #[test]
    fn codes_reconstruct_as_the_tree_does() {
        let coder = FinalCoder::new(vec![0.0; 2], base(2), &[1.0, 1.0], 12, &[]);
        let tree = Tree::build();
        for step in -1000..=1000 {
            let value = step as f32 * 0.01;
            let code = coder.code(value, tree.code(value));
            assert!(code < 1 << 12);
            assert_eq!(coder.recs[code as usize], tree.fine_bits(value, 12));
        }
    }

    #[test]
    fn estimates_are_close_to_the_dot_product() {
        let dim = 64;
        let mut rng = StdRng::seed_from_u64(7);
        let eig: Vec<f64> = (0..dim).map(|i| 1.0 / (1.0 + i as f64)).collect();
        let mean: Vec<f32> = (0..dim).map(|_| rng.random_range(-0.1..0.1)).collect();
        for bits in [9, 12, 13, 16] {
            let dirs = base(dim);
            let coder = FinalCoder::new(mean.clone(), dirs.clone(), &eig, bits, &[]);
            // The first directions with a level in the stage records, as a ladder has them
            let levels: Vec<u8> = (0..dim / 2).map(|i| (LEVELS - i % LEVELS) as u8).collect();
            let nested = FinalCoder::new(mean.clone(), dirs.clone(), &eig, bits, &levels);
            let known: usize = levels.iter().map(|&level| usize::from(level)).sum();
            assert_eq!(nested.code_bytes(), (dim * bits - known).div_ceil(8));
            let mut codes = vec![0u8; coder.code_bytes()];
            let mut nested_codes = vec![0u8; nested.code_bytes()];
            let mut worst = 0f32;
            for _ in 0..200 {
                // Within two standard deviations along every direction
                let mut x = mean.clone();
                for (d, variance) in dirs.chunks_exact(dim).zip(&eig) {
                    let along = rng.random_range(-2.0..2.0) * variance.sqrt() as f32;
                    x.iter_mut().zip(d).for_each(|(x, d)| *x += along * d);
                }
                let q: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
                let mut along = vec![0f32; dim];
                Projection::new(&coder.dirs, dim).project(&x, &mut along);
                coder.encode(&along, &mut codes);
                let estimate = coder.estimate(&coder.query(&q), &[], &codes);

                // Nested in the cells of the stage records, the estimate is the same
                nested.encode(&along, &mut nested_codes);
                let prefixes: Vec<u8> = (dirs.chunks_exact(dim).zip(&levels).enumerate())
                    .map(|(i, (d, &level))| {
                        let value = (dot(d, &x) - nested.mean_proj[i]) / nested.sd[i];
                        (u16::from(nested.tree.code(value)) >> (LEVELS - usize::from(level))) as u8
                    })
                    .collect();
                let nested_estimate = nested.estimate(&nested.query(&q), &prefixes, &nested_codes);
                assert_eq!(nested_estimate, estimate);
                worst = worst.max((estimate - dot(&q, &x)).abs());
            }
            // A part is at most a few sd / 2^(bits - 8) wide
            let bound = 64.0 / (1u32 << (bits - LEVELS)) as f32;
            assert!(worst < bound, "{bits} bits: error {worst}, bound {bound}");
        }
    }
}
