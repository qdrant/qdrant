use std::sync::LazyLock;

use super::choose::CellQuery;
use super::codes::CellScores;
use super::divide::mean_and_spread;
use super::group_of;
use super::table::Cells;

/// Halvings of the interval the threshold is looked for in.
const THRESHOLD_STEPS: usize = 16;

/// Scores cells for one query.
pub(super) struct Scorer<'a> {
    cells: &'a Cells,
    above: CellScores<'a>,
    variances: [f32; 256],
    leaf_scores: &'a [f32],
    length: f32,
    /// Mean and spread of the scores of the leaves.
    middle: f64,
    width: f64,
}

/// Groups of records, each with the distribution of their scores: normal around the score of the
/// center of their cell.
#[derive(Default)]
pub(super) struct Groups {
    scores: Vec<f32>,
    /// One over the spread.
    sharpness: Vec<f32>,
    pub(super) counts: Vec<f32>,
}

impl<'a> Scorer<'a> {
    pub(super) fn new(cells: &'a Cells, query: &CellQuery<'a>) -> Self {
        let CellQuery {
            dots,
            length,
            leaf_scores,
            tree,
        } = *query;
        let weights = (0..cells.leaves()).map(|leaf| f64::from(cells.records_of(leaf)));
        let (middle, width) = mean_and_spread(leaf_scores.iter().copied().zip(weights));
        Self {
            cells,
            above: cells.codes.scores(dots, tree),
            variances: cells.variance_table(),
            leaf_scores,
            length,
            middle,
            width,
        }
    }

    /// Adds `count` records (a whole number or an expected one) of cell `cell` of leaf `leaf` to `groups`.
    #[inline]
    pub(super) fn push(&self, leaf: usize, cell: usize, count: f32, groups: &mut Groups) {
        let score = self.leaf_scores[leaf] + self.above.above_leaf(cell);
        let z = (f64::from(score) - self.middle) / self.width;
        let variance =
            self.variances[self.cells.variance_step(cell)] * self.cells.factors[group_of(z as f32)];
        groups.scores.push(score);
        groups
            .sharpness
            .push(1.0 / (variance.sqrt() * self.length).max(f32::MIN_POSITIVE));
        groups.counts.push(count);
    }
}

impl Groups {
    pub(super) fn len(&self) -> usize {
        self.scores.len()
    }

    /// The chance of a record of every group to be among the `wanted` best of all of them:
    /// `Phi((s - t) / sd)`, with `s` the score of the center, `sd` the spread of the scores, and
    /// `t` such that the chances of all records add up to `wanted`. `None` when the scores say
    /// nothing (a query of zeros, for one).
    pub(super) fn chances(&self, wanted: f64) -> Option<Vec<f32>> {
        self.chances_among(&self.counts, wanted)
    }

    /// The same with other numbers of records in the groups, `counts`.
    pub(super) fn chances_among(&self, counts: &[f32], wanted: f64) -> Option<Vec<f32>> {
        let Self {
            scores,
            sharpness,
            counts: _,
        } = self;
        let phi = &*PHI;
        let mut chances = vec![0f32; scores.len()];
        let chances_at = |threshold: f32, out: &mut [f32]| -> f64 {
            let mut sum = 0f64;
            for (((out, score), sharpness), count) in
                out.iter_mut().zip(scores).zip(sharpness).zip(counts)
            {
                *out = phi.at((score - threshold) * sharpness);
                sum += f64::from(*out * count);
            }
            sum
        };
        let bounds = scores.iter().zip(sharpness).fold(
            (f32::INFINITY, f32::NEG_INFINITY),
            |(low, high), (score, sharpness)| {
                let reach = Phi::REACH / sharpness;
                (low.min(score - reach), high.max(score + reach))
            },
        );
        if !(bounds.0.is_finite() && bounds.1.is_finite()) {
            return None;
        }
        let (mut low, mut high) = bounds;
        for _ in 0..THRESHOLD_STEPS {
            let middle = low + (high - low) / 2.0;
            if chances_at(middle, &mut chances) > wanted {
                low = middle;
            } else {
                high = middle;
            }
        }
        chances_at(low + (high - low) / 2.0, &mut chances);
        Some(chances)
    }
}

/// The normal distribution function in a table.
struct Phi {
    values: Vec<f32>,
}

static PHI: LazyLock<Phi> = LazyLock::new(Phi::new);

impl Phi {
    /// Values this far from zero are 0 or 1.
    const REACH: f32 = 6.0;
    const STEPS_PER_UNIT: f32 = 256.0;

    fn new() -> Self {
        // The density summed by the trapezoid rule
        let steps = (2.0 * Self::REACH * Self::STEPS_PER_UNIT) as usize;
        let density = |step: usize| {
            let x = step as f64 / f64::from(Self::STEPS_PER_UNIT) - f64::from(Self::REACH);
            (-0.5 * x * x).exp() / (2.0 * std::f64::consts::PI).sqrt()
        };
        let mut sum = 0f64;
        let values = (0..=steps)
            .map(|step| {
                if step > 0 {
                    sum +=
                        (density(step - 1) + density(step)) / 2.0 / f64::from(Self::STEPS_PER_UNIT);
                }
                sum as f32
            })
            .collect();
        Self { values }
    }

    #[inline]
    fn at(&self, x: f32) -> f32 {
        let step = ((x + Self::REACH) * Self::STEPS_PER_UNIT) as usize;
        self.values[step.min(self.values.len() - 1)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phi_is_the_normal_distribution() {
        let phi = &*PHI;
        for (x, want) in [
            (0.0, 0.5),
            (1.0, 0.841_344_7),
            (-1.96, 0.024_997_9),
            (3.0, 0.998_650_1),
        ] {
            assert!((phi.at(x) - want).abs() < 2e-3, "{x}: {}", phi.at(x));
        }
        assert_eq!(phi.at(-50.0), 0.0);
        assert!(phi.at(50.0) > 0.999_999);
        assert_eq!(phi.at(f32::NAN), 0.0);
    }
}
