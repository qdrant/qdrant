use std::ops::Range;
use std::sync::OnceLock;

use super::codes::{CellCodes, DIR_CELLS, DIRS_PER_BYTE, code_bytes};

#[cfg(target_arch = "x86_64")]
mod x86;

/// Bytes of the codes scored together.
const LINE: usize = 32;
/// The values of a field of a code are `0..=MOST_LEVEL` in the integer products, and the weights
/// within [`MOST_WEIGHT`] of zero: four products fit 16 bits.
const MOST_LEVEL: f32 = 63.0;
const MOST_WEIGHT: f32 = 127.0;

/// The weights of the directions of a line, by the place of their field in a byte.
type Weights = [[i8; LINE]; DIRS_PER_BYTE];

/// The scores a query gives to the codes of the cells.
///
/// A query that finds little near it asks for those of all cells, so they are sums of products of
/// small integers, the same with every kernel. What the rounding of the weights adds is lost next to
/// what the codes leave out.
pub struct CellScores<'a> {
    codes: &'a CellCodes,
    lines: Vec<Weights>,
    levels: [u8; DIR_CELLS],
    /// A score is `offset + step * sum`.
    offset: f32,
    step: f32,
    kernel: Kernel,
}

/// The kernel of the integer sums.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kernel {
    Portable,
    #[cfg(target_arch = "x86_64")]
    Avx2,
}

/// The kernels this CPU runs, the fastest last.
fn kernels() -> Vec<Kernel> {
    #[allow(unused_mut)]
    let mut all = vec![Kernel::Portable];
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        all.push(Kernel::Avx2);
    }
    all
}

impl<'a> CellScores<'a> {
    /// `weights` are those of the directions of `codes`, and `values` what a field of a code stands
    /// for.
    pub fn new(codes: &'a CellCodes, weights: &[f32], values: [f32; DIR_CELLS]) -> Self {
        static KERNEL: OnceLock<Kernel> = OnceLock::new();
        let kernel = *KERNEL.get_or_init(|| kernels().pop().unwrap_or(Kernel::Portable));
        let most = |values: &[f32]| values.iter().fold(0f32, |most, x| most.max(x.abs()));
        let least = values.iter().copied().fold(f32::INFINITY, f32::min);
        let level = most(&values.map(|value| value - least)).max(f32::MIN_POSITIVE) / MOST_LEVEL;
        let weight = most(weights).max(f32::MIN_POSITIVE) / MOST_WEIGHT;
        let mut lines =
            vec![[[0i8; LINE]; DIRS_PER_BYTE]; code_bytes(weights.len()).div_ceil(LINE)];
        let mut sum = 0f32;
        for (d, x) in weights.iter().enumerate() {
            let (byte, field) = (d / DIRS_PER_BYTE, d % DIRS_PER_BYTE);
            let rounded = (x / weight).round();
            lines[byte / LINE][field][byte % LINE] = rounded as i8;
            sum += rounded * weight;
        }
        Self {
            codes,
            lines,
            levels: values.map(|value| ((value - least) / level).round() as u8),
            offset: least * sum,
            step: level * weight,
            kernel,
        }
    }

    /// The scores of the cells `cells` above that of their leaf.
    pub fn above_leaf(&self, cells: Range<usize>, scores: &mut Vec<f32>) {
        let Self {
            codes,
            lines,
            levels,
            offset,
            step,
            kernel,
        } = self;
        let bytes = code_bytes(codes.dirs());
        let codes = &codes.data[cells.start * bytes..cells.end * bytes];
        scores.clear();
        let each = |sum: i32| scores.push(offset + step * sum as f32);
        match kernel {
            Kernel::Portable => portable(codes, bytes, lines, levels, each),
            // SAFETY: the kernel is one the CPU has.
            #[cfg(target_arch = "x86_64")]
            Kernel::Avx2 => unsafe { x86::avx2(codes, bytes, lines, levels, each) },
        }
    }
}

/// The sums of the products of the levels of every code of `bytes` bytes with the weights.
fn portable(
    codes: &[u8],
    bytes: usize,
    lines: &[Weights],
    levels: &[u8; DIR_CELLS],
    mut each: impl FnMut(i32),
) {
    for code in codes.chunks_exact(bytes) {
        let mut sum = 0;
        for (line, weights) in code.chunks(LINE).zip(lines) {
            for (field, weights) in weights.iter().enumerate() {
                for (byte, &weight) in line.iter().zip(weights) {
                    let level = levels[usize::from(byte >> (2 * field)) % DIR_CELLS];
                    sum += i32::from(level) * i32::from(weight);
                }
            }
        }
        each(sum);
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::Rng;
    use super::*;

    #[test]
    fn all_kernels_give_the_same_sums() {
        let mut rng = Rng::new(17);
        for dirs in [3usize, 128, 150, 256] {
            let bytes = code_bytes(dirs);
            let codes = CellCodes {
                scales: vec![1.0; dirs],
                data: (0..50 * bytes).map(|_| rng.below(256) as u8).collect(),
            };
            // The largest products in all fields too
            for spread in [0, 200] {
                let weights: Vec<f32> = (0..dirs)
                    .map(|_| 1.0 - rng.below(spread + 1) as f32 / 100.0)
                    .collect();
                let mut scores = CellScores::new(&codes, &weights, [-1.5, -0.45, 0.45, 1.5]);
                let of = |scores: &CellScores<'_>| {
                    let (mut all, mut some) = (Vec::new(), Vec::new());
                    scores.above_leaf(0..50, &mut all);
                    scores.above_leaf(7..19, &mut some);
                    assert_eq!(all[7..19], some);
                    all
                };
                scores.kernel = Kernel::Portable;
                let expected = of(&scores);
                for kernel in kernels() {
                    scores.kernel = kernel;
                    assert_eq!(of(&scores), expected, "{kernel:?}, {dirs} directions");
                }
            }
        }
    }
}
