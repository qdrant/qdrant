//! TQ+ symmetric scoring of 2 and 4 bits for Euclid.
//!
//! TQ+ stores the codes of `X − M`, the vector rescaled to length `sqrt(d)` and centered by
//! the per-coordinate shift, and `xm = ⟨X, M⟩`. The dot of two vectors is rebuilt around the
//! centering, as for the sign widths (see `angular`):
//!
//! `⟨X_a, X_b⟩ = ⟨X_a − M, X_b − M⟩ + d − (r_a² + r_b²) / 2`, with `r² = ‖X − M‖² = d − 2·xm + ⟨M, M⟩`
//!
//! The norms `r` are exact, from `xm`. The first term is `r_a · r_b · cos θ`, with `cos θ` the
//! cosine of the two code vectors as the kernels fold them: `Σ q_a q_b / sqrt(Σ q_a² · Σ q_b²)`.
//! The kernels count the two norms in the same pass as the dot.
//!
//! The centroid dot `Σ q_a q_b` alone can't stand in for the first term. The quantization
//! noise of each code vector changes its norm by a few percent from one vector to the next,
//! and on data that is off center the centered term is a small part of the dot: those few
//! percent of `‖X − M‖²`, next to the exact norms of the vectors that the distance subtracts
//! it from, outweigh the distance of near neighbors. On sift1m they came out 1.6 times as far
//! as they are, and an HNSW graph built over the codes lost 7 points of recall@10 at 2 bits.
//!
//! In the units of the vectors, with `l2` the length of a vector and `ρ = r / sqrt(d)`:
//!
//! `‖x_a − x_b‖² = l2_a² + l2_b² − l2_a·l2_b·(2 − ρ_a² − ρ_b²) − 2·(l2_a·ρ_a)·(l2_b·ρ_b)·cos θ`
//!
//! Each vector reads as [`SymmetricValues`] `scale = l2·ρ`, `l2_sq = l2²` and
//! `correction = ρ²`, and [`RadialCorrection::with_code_norm`] divides its `scale` by the norm
//! of its folded codes, so that the last term is `2 · scale_a · scale_b · Σ q_a q_b`. The
//! matrix operands divide once per vector, the per-pair scorers once per pair, with the norms
//! that the kernels count.

use crate::turboquant::quantization::SymmetricValues;

/// How TQ+ scores Euclid at 2 and 4 bits from the folded code dot and norms. See the module.
#[derive(Clone, Debug)]
pub(crate) struct RadialCorrection {
    /// `1 / d`, with `d` the squared length of every rescaled vector
    inv_dim: f32,
    /// `⟨M, M⟩`
    mm: f32,
}

impl RadialCorrection {
    pub(crate) fn new(padded_dim: usize, mm: f32) -> Self {
        RadialCorrection {
            inv_dim: (padded_dim as f32).recip(),
            mm,
        }
    }

    /// What the score reads of a vector of length `l2_length` and stored `xm`.
    #[inline]
    pub(crate) fn values(&self, l2_length: f32, xm: f32) -> SymmetricValues {
        // `ρ² = ‖X − M‖² / d = 1 − (2·xm − ⟨M, M⟩) / d`
        let rho_sq = (1.0 - (2.0 * xm - self.mm) * self.inv_dim).max(0.0);
        SymmetricValues {
            scale: l2_length * rho_sq.sqrt(),
            l2_sq: l2_length * l2_length,
            correction: rho_sq,
        }
    }

    /// `values` with the `scale` divided by `sqrt(norm)`, the squared norm `Σ q²` of the
    /// vector's folded codes; 0 if the codes are all zero, which leaves the vector at the
    /// shift.
    #[inline(always)]
    pub(crate) fn with_code_norm(values: SymmetricValues, norm: i64) -> SymmetricValues {
        let norm = norm as f32;
        SymmetricValues {
            scale: if norm > 0.0 {
                values.scale / norm.sqrt()
            } else {
                0.0
            },
            ..values
        }
    }

    /// `‖x_a − x_b‖²` from the folded `dot` `Σ q_a q_b` of their codes and their values
    /// [`with_code_norm`](Self::with_code_norm).
    #[inline(always)]
    pub(crate) fn distance(
        dot: f32,
        values_a: &SymmetricValues,
        values_b: &SymmetricValues,
    ) -> f32 {
        let l2_ab = (values_a.l2_sq * values_b.l2_sq).sqrt();
        let centered = 2.0 - values_a.correction - values_b.correction;
        values_a.l2_sq + values_b.l2_sq
            - l2_ab * centered
            - 2.0 * values_a.scale * values_b.scale * dot
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// With exact codes, the code cosine is that of the centered vectors and the distance is
    /// exact, whatever the shift and the lengths.
    #[test]
    fn exact_codes_give_the_exact_distance() {
        let dim = 8;
        let sqrt_dim = (dim as f32).sqrt();
        let m = [1.5f32, 0.5, -0.25, 0.75, 1.0, -0.5, 0.25, 2.0];
        let mm: f32 = m.iter().map(|m| m * m).sum();
        let radial = RadialCorrection::new(dim, mm);
        let directions = [
            [1.0f32, 0.2, -0.1, 0.4, 0.9, -0.3, 0.1, 1.8],
            [1.2f32, 0.6, -0.4, 0.5, 1.1, -0.6, 0.4, 1.7],
        ];
        let lengths = [3.0f32, 5.0];
        let mut values = vec![];
        let mut originals = vec![];
        let mut centered = vec![];
        for (direction, l2) in directions.iter().zip(lengths) {
            // The vector rescaled to length `sqrt(d)`, as TQ+ quantizes it
            let norm = direction.iter().map(|v| v * v).sum::<f32>().sqrt();
            let rescaled: Vec<f32> = direction.iter().map(|v| v * sqrt_dim / norm).collect();
            let xm: f32 = rescaled.iter().zip(&m).map(|(x, m)| x * m).sum();
            values.push(radial.values(l2, xm));
            originals.push(
                rescaled
                    .iter()
                    .map(|x| x * l2 / sqrt_dim)
                    .collect::<Vec<_>>(),
            );
            centered.push(
                rescaled
                    .iter()
                    .zip(&m)
                    .map(|(x, m)| x - m)
                    .collect::<Vec<_>>(),
            );
        }
        let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| a * b).sum::<f32>();
        // The centered vectors as codes, scaled by any factor: the cosine doesn't change
        let codes: Vec<Vec<f32>> = centered
            .iter()
            .map(|c| c.iter().map(|v| (v * 1000.0).round()).collect())
            .collect();
        let values: Vec<SymmetricValues> = values
            .into_iter()
            .zip(&codes)
            .map(|(v, c)| RadialCorrection::with_code_norm(v, dot(c, c) as i64))
            .collect();
        let expected: f32 = originals[0]
            .iter()
            .zip(&originals[1])
            .map(|(a, b)| (a - b) * (a - b))
            .sum();
        let distance =
            RadialCorrection::distance(dot(&codes[0], &codes[1]), &values[0], &values[1]);
        assert!(
            (distance - expected).abs() < 1e-3 * expected,
            "{distance} != {expected}",
        );
    }

    /// Codes that are all zero leave the vector at the shift, with no centered term.
    #[test]
    fn zero_code_norm_has_no_centered_term() {
        let values = SymmetricValues {
            scale: 2.0,
            l2_sq: 9.0,
            correction: 0.25,
        };
        assert_eq!(RadialCorrection::with_code_norm(values, 0).scale, 0.0);
    }
}
