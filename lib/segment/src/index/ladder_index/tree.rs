//! Nested scalar codebook for N(0, 1) (prototype: `src/tree.rs`): every cell is split in two at
//! the point that is optimal for that cell (greedy), reconstruction is the conditional mean. The
//! index at level `L` is `code8 >> (8 - L)`. Also the normal CDF table of the query rule.

use std::f64::consts::{PI, SQRT_2};

use super::widest::widest;

pub const LEVELS: usize = 8;

/// Complementary error function, fractional error below 1.2e-7 (Chebyshev fit, Numerical
/// Recipes `erfcc`). The codebook and the CDF table are built from it, so its values are part
/// of the format.
pub fn erfc(x: f64) -> f64 {
    let z = x.abs();
    let t = 1.0 / (1.0 + 0.5 * z);
    let poly = -z * z - 1.265_512_23
        + t * (1.000_023_68
            + t * (0.374_091_96
                + t * (0.096_784_18
                    + t * (-0.186_288_06
                        + t * (0.278_868_07
                            + t * (-1.135_203_98
                                + t * (1.488_515_87 + t * (-0.822_152_23 + t * 0.170_872_77))))))));
    let r = t * poly.exp();
    if x >= 0.0 { r } else { 2.0 - r }
}

fn pdf(x: f64) -> f64 {
    if x.is_infinite() {
        0.0
    } else {
        (-0.5 * x * x).exp() / (2.0 * PI).sqrt()
    }
}

/// P(X > x).
fn upper(x: f64) -> f64 {
    0.5 * erfc(x / SQRT_2)
}

/// `(probability, first moment, second moment)` of N(0, 1) restricted to `(a, b)`.
fn cell_stats(a: f64, b: f64) -> (f64, f64, f64) {
    let p = if a >= 0.0 {
        upper(a) - upper(b)
    } else if b <= 0.0 {
        upper(-b) - upper(-a)
    } else {
        1.0 - upper(b) - upper(-a)
    };
    let m1 = pdf(a) - pdf(b);
    let fa = if a.is_infinite() { 0.0 } else { a * pdf(a) };
    let fb = if b.is_infinite() { 0.0 } else { b * pdf(b) };
    (p, m1, p + fa - fb)
}

/// Contribution of the cell to the total MSE when it is reconstructed by its conditional mean.
fn cell_mse(a: f64, b: f64) -> f64 {
    let (p, m1, m2) = cell_stats(a, b);
    if p <= 0.0 { 0.0 } else { m2 - m1 * m1 / p }
}

fn split_cell(a: f64, b: f64) -> f64 {
    if a.is_infinite() && b.is_infinite() {
        return 0.0;
    }
    let lo = a.max(-9.0);
    let hi = b.min(9.0);
    let cost = |t: f64| cell_mse(a, t) + cell_mse(t, b);
    const GRID: usize = 2000;
    let step = (hi - lo) / GRID as f64;
    let mut best = 1;
    let mut best_cost = f64::INFINITY;
    for i in 1..GRID {
        let c = cost(lo + step * i as f64);
        if c < best_cost {
            best_cost = c;
            best = i;
        }
    }
    // golden-section refinement around the best grid point
    let (mut left, mut right) = (lo + step * (best - 1) as f64, lo + step * (best + 1) as f64);
    let ratio = (5f64.sqrt() - 1.0) / 2.0;
    for _ in 0..80 {
        let x1 = right - ratio * (right - left);
        let x2 = left + ratio * (right - left);
        if cost(x1) < cost(x2) {
            right = x2;
        } else {
            left = x1;
        }
    }
    (left + right) / 2.0
}

/// Half the range of the grid of [`Grid`], in standard deviations.
const GRID_HALF: f32 = 8.0;
/// Steps of the grid per standard deviation.
const GRID_STEPS: f32 = 256.0;
const GRID: usize = 4096;

/// The thresholds of the deepest level behind a uniform grid: a value finds its cell without a
/// branch, so the compiler vectorizes the loop over the values.
struct Grid {
    /// The first cell a value of a grid step can be in.
    start: [i32; GRID],
    /// The thresholds, and a NaN, which no value reaches, that ends them.
    thresholds: [f32; 1 << LEVELS],
    /// The most thresholds between the start of a step and a value in it.
    within: usize,
}

impl Grid {
    fn new(sorted: &[f32]) -> Box<Self> {
        let below = |v: f32| sorted.partition_point(|&t| t <= v) as i32;
        let end = |step: usize| step as f32 / GRID_STEPS - GRID_HALF;
        // The start is that of the step before, so the rounding of the step number cannot start
        // too high; below the grid it is the first cell
        let start: [i32; GRID] =
            std::array::from_fn(|step| step.checked_sub(1).map_or(0, |before| below(end(before))));
        let within = (0..GRID)
            .map(|step| {
                let highest = if step + 1 == GRID {
                    f32::MAX
                } else {
                    end(step + 2)
                };
                below(highest) - start[step]
            })
            .max()
            .unwrap_or(0) as usize;
        let thresholds = std::array::from_fn(|i| sorted.get(i).copied().unwrap_or(f32::NAN));
        Box::new(Self {
            start,
            thresholds,
            within,
        })
    }
}

widest! {
    fn codes(grid: &Grid, values: &[f32], out: &mut [u8]) = codes_body
}

#[inline(always)]
fn codes_body(grid: &Grid, values: &[f32], out: &mut [u8]) {
    for (&v, o) in values.iter().zip(out) {
        let step = ((v + GRID_HALF) * GRID_STEPS).clamp(0.0, (GRID - 1) as f32);
        // A NaN is step 0 and below every threshold
        let mut code = grid.start[step as i32 as usize & (GRID - 1)];
        for _ in 0..grid.within {
            code += i32::from(grid.thresholds[code as usize & 255] <= v);
        }
        *o = code as u8;
    }
}

pub struct Tree {
    /// 255 sorted thresholds of the deepest level.
    pub thresholds: Vec<f32>,
    grid: Box<Grid>,
    /// `cents[L - 1]` has `2^L` reconstruction values.
    pub cents: Vec<Vec<f32>>,
    /// `mse[L - 1]` is the distortion at level `L` for unit variance.
    pub mse: Vec<f64>,
}

impl Tree {
    pub fn build() -> Self {
        let mut cells = vec![(f64::NEG_INFINITY, f64::INFINITY)];
        for _ in 0..LEVELS {
            cells = cells
                .iter()
                .flat_map(|&(a, b)| {
                    let t = split_cell(a, b);
                    [(a, t), (t, b)]
                })
                .collect();
        }
        let mut thresholds: Vec<f64> = cells[..cells.len() - 1].iter().map(|c| c.1).collect();
        // the construction is symmetric up to numerical noise; make it exact
        let last = thresholds.len() - 1;
        for i in 0..thresholds.len() / 2 {
            let value = (thresholds[last - i] - thresholds[i]) / 2.0;
            thresholds[i] = -value;
            thresholds[last - i] = value;
        }
        thresholds[last / 2] = 0.0;

        let mut cents = Vec::with_capacity(LEVELS);
        let mut mse = Vec::with_capacity(LEVELS);
        for level in 1..=LEVELS {
            let edges = level_edges(&thresholds, level);
            let mut level_cents = Vec::with_capacity(1 << level);
            let mut level_mse = 0.0;
            for pair in edges.windows(2) {
                let (p, m1, _) = cell_stats(pair[0], pair[1]);
                level_cents.push((m1 / p) as f32);
                level_mse += cell_mse(pair[0], pair[1]);
            }
            cents.push(level_cents);
            mse.push(level_mse);
        }
        let thresholds: Vec<f32> = thresholds.iter().map(|&t| t as f32).collect();
        Self {
            grid: Grid::new(&thresholds),
            thresholds,
            cents,
            mse,
        }
    }

    /// [`Self::code`] of every value.
    pub fn codes(&self, values: &[f32], out: &mut [u8]) {
        assert_eq!(values.len(), out.len());
        codes(&self.grid, values, out);
    }

    /// Cell index at the deepest level.
    #[inline]
    pub fn code(&self, value: f32) -> u8 {
        self.thresholds.partition_point(|&t| t <= value) as u8
    }

    /// Reconstruction of `code` truncated to `level` (0 means "not coded").
    #[inline]
    pub fn cent(&self, level: usize, code: u8) -> f32 {
        if level == 0 {
            0.0
        } else {
            self.cents[level - 1][usize::from(code) >> (LEVELS - level)]
        }
    }

    /// Local experiment: reconstruction of `value` at 16 bits, the middle of the part (one of 256
    /// equal ones) of its deepest cell it falls into; the outer cells end at 9 sd.
    #[inline]
    pub fn fine(&self, value: f32) -> f32 {
        self.fine_bits(value, 16)
    }

    /// Local experiment: the same at `bits` bits, `LEVELS < bits <= 16`: the deepest cell is cut
    /// in `2^(bits - LEVELS)` equal parts.
    #[inline]
    pub fn fine_bits(&self, value: f32, bits: usize) -> f32 {
        const LIMIT: f64 = 9.0;
        assert!(
            bits > LEVELS && bits <= 16,
            "fine_bits covers {} to 16 bits",
            LEVELS + 1
        );
        let parts = f64::from(1u32 << (bits - LEVELS));
        let cell = usize::from(self.code(value));
        let low = if cell == 0 {
            -LIMIT
        } else {
            f64::from(self.thresholds[cell - 1])
        };
        let high = if cell == self.thresholds.len() {
            LIMIT
        } else {
            f64::from(self.thresholds[cell])
        };
        let width = (high - low) / parts;
        let part = ((f64::from(value) - low) / width)
            .floor()
            .clamp(0.0, parts - 1.0);
        (low + (part + 0.5) * width) as f32
    }

    /// `alpha = 1 - D`: the shrinkage of the reconstruction at `level`.
    pub fn alpha(&self, level: usize) -> f64 {
        1.0 - self.mse[level - 1]
    }
}

fn level_edges(thresholds: &[f64], level: usize) -> Vec<f64> {
    let step = 1usize << (LEVELS - level);
    let mut edges = vec![f64::NEG_INFINITY];
    edges.extend((1..(1usize << level)).map(|j| thresholds[j * step - 1]));
    edges.push(f64::INFINITY);
    edges
}

/// Standard normal CDF by table lookup with linear interpolation (prototype: `src/util.rs`).
pub struct Phi {
    table: Vec<f32>,
}

impl Phi {
    const RANGE: f32 = 8.0;
    const PER_UNIT: f32 = 64.0;

    pub fn new() -> Self {
        let len = (2.0 * Self::RANGE * Self::PER_UNIT) as usize + 2;
        let table = (0..len)
            .map(|i| {
                let z = f64::from(i as f32 / Self::PER_UNIT - Self::RANGE);
                (0.5 * erfc(-z / SQRT_2)) as f32
            })
            .collect();
        Self { table }
    }

    #[inline]
    pub fn eval(&self, z: f32) -> f32 {
        let t = (z.clamp(-Self::RANGE, Self::RANGE) + Self::RANGE) * Self::PER_UNIT;
        let i = (t as usize).min(self.table.len() - 2);
        let frac = t - i as f32;
        self.table[i] + (self.table[i + 1] - self.table[i]) * frac
    }

    /// `(Phi(z), the slope of the table at z)`: the slope stands in for the density.
    #[inline]
    pub fn eval_slope(&self, z: f32) -> (f32, f32) {
        let t = (z.clamp(-Self::RANGE, Self::RANGE) + Self::RANGE) * Self::PER_UNIT;
        let i = (t as usize).min(self.table.len() - 2);
        let frac = t - i as f32;
        let step = self.table[i + 1] - self.table[i];
        (self.table[i] + step * frac, step * Self::PER_UNIT)
    }
}

impl Default for Phi {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erfc_matches_known_values() {
        for (x, want) in [
            (0.0, 1.0),
            (0.5, 0.479_500_122_186_953_5),
            (1.0, 0.157_299_207_050_285_1),
            (2.0, 0.004_677_734_981_047_266),
            (-1.0, 1.842_700_792_949_715),
        ] {
            let got = erfc(x);
            assert!(
                ((got - want) / want).abs() < 2e-7,
                "erfc({x}) = {got}, want {want}"
            );
        }
    }

    #[test]
    fn codebook_is_symmetric_and_nested() {
        let t = Tree::build();
        assert_eq!(t.thresholds.len(), 255);
        assert!(t.thresholds.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(t.thresholds[127], 0.0);
        // 1-bit cells reconstruct to ±sqrt(2/pi); alpha(1) = 2/pi.
        assert!((t.cents[0][1] - (2.0 / std::f32::consts::PI).sqrt()).abs() < 1e-5);
        assert!((t.alpha(1) - 2.0 / PI).abs() < 1e-6);
        for level in 1..=LEVELS {
            let c = &t.cents[level - 1];
            for i in 0..c.len() / 2 {
                assert!(
                    (c[i] + c[c.len() - 1 - i]).abs() < 1e-5,
                    "level {level} not symmetric"
                );
            }
        }
        // the sign is the top bit of the 8-bit code
        assert!(t.code(-1e-6) < 128 && t.code(0.0) >= 128);
        // mse decreases with the level
        assert!(t.mse.windows(2).all(|w| w[1] < w[0]));
    }

    #[test]
    fn codes_of_many_values_are_the_codes_of_each() {
        let tree = Tree::build();
        let mut values: Vec<f32> = (-120_000..=120_000).map(|i| i as f32 * 1e-4).collect();
        // The thresholds and their neighbors
        for &t in &tree.thresholds {
            values.extend([t, t.next_down(), t.next_up()]);
        }
        values.extend([
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NAN,
            -1e30,
            1e30,
            -0.0,
        ]);
        let mut got = vec![0u8; values.len()];
        tree.codes(&values, &mut got);
        for (&value, got) in values.iter().zip(got) {
            assert_eq!(got, tree.code(value), "{value}");
        }
    }

    #[test]
    fn phi_is_close_to_the_cdf() {
        let phi = Phi::new();
        for z in [-3.0f32, -1.0, -0.3, 0.0, 0.7, 2.5] {
            let want = 0.5 * erfc(-f64::from(z) / SQRT_2);
            assert!((f64::from(phi.eval(z)) - want).abs() < 2e-5, "Phi({z})");
        }
    }
}
