use std::sync::LazyLock;

use super::choose::CellQuery;
use super::codes::cell_scores;
use super::divide::mean_and_spread;
use super::scores::CellScores;
use super::table::Cells;
use super::{GROUPS, group_of};

/// Groups the first guess of the threshold is made from.
const SAMPLE_GROUPS: usize = 2048;
/// The threshold is found when the chances add up to what is wanted but for this share of it.
const CLOSE_ENOUGH: f64 = 1e-3;
/// The guess is made for as much more than is wanted: a threshold a little too low is a floor for the
/// groups added later.
const GUESS_FOR: f64 = 1.02;
/// Or when it is known to this share of the interval it may lie in: a cell of equal points makes the
/// sum jump.
const CLOSEST: f32 = 1.0 / 65536.0;
/// Steps to the threshold at most, a few in most cases.
const MOST_STEPS: usize = 64;

/// Scores cells for one query.
pub(super) struct Scorer<'a> {
    cells: &'a Cells,
    above: CellScores,
    /// One over the spread of the scores of a cell, by the group of its score and the step of its
    /// variance.
    sharpness: [[f32; 256]; GROUPS],
    leaf_scores: &'a [f32],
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

/// A threshold known to be too low, see [`Groups::chances`]. It stays so when groups are added, and
/// spares a search most of its steps then.
#[derive(Default)]
pub(super) struct Floor(Option<f32>);

/// A group that may have a chance.
struct Near {
    score: f32,
    sharpness: f32,
    count: f32,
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
        let variances = cells.variance_table();
        let (middle, width) = mean_and_spread(leaf_scores.iter().copied().zip(weights));
        Self {
            cells,
            above: cell_scores(&cells.scales, dots, tree),
            sharpness: cells.factors.map(|factor| {
                let of_variance =
                    |variance: f32| ((variance * factor).sqrt() * length).max(f32::MIN_POSITIVE);
                variances.map(|variance| 1.0 / of_variance(variance))
            }),
            leaf_scores,
            middle,
            width,
        }
    }

    /// The scores of cells of leaf `leaf` by their `codes`.
    pub(super) fn scores(&self, leaf: usize, codes: &[u8], scores: &mut Vec<f32>) {
        self.above.above_leaf(codes, scores);
        scores
            .iter_mut()
            .for_each(|score| *score += self.leaf_scores[leaf]);
    }

    /// Adds `count` records (a whole number or an expected one) of cell `cell` with score `score` to
    /// `groups`.
    #[inline]
    pub(super) fn push(&self, score: f32, cell: usize, count: f32, groups: &mut Groups) {
        self.push_within(score, cell, &Floor::default(), groups, || count);
    }

    /// The same for as many records as `count` tells, which is only asked when they may have a chance
    /// above `floor`: the others count for nothing. Returns whether they may.
    #[inline]
    pub(super) fn push_within(
        &self,
        score: f32,
        cell: usize,
        Floor(floor): &Floor,
        groups: &mut Groups,
        count: impl FnOnce() -> f32,
    ) -> bool {
        let z = (f64::from(score) - self.middle) / self.width;
        let sharpness = self.sharpness[group_of(z as f32)][self.cells.variance_step(cell)];
        let may = floor.is_none_or(|floor| (score - floor) * sharpness > -Phi::REACH);
        groups.scores.push(score);
        groups.sharpness.push(sharpness);
        groups.counts.push(if may { count() } else { 0.0 });
        may
    }
}

impl Groups {
    pub(super) fn len(&self) -> usize {
        self.scores.len()
    }

    /// Forgets the groups from `len` on.
    pub(super) fn truncate(&mut self, len: usize) {
        let Self {
            scores,
            sharpness,
            counts,
        } = self;
        scores.truncate(len);
        sharpness.truncate(len);
        counts.truncate(len);
    }

    /// The chance of a record of every group to be among the `wanted` best of all of them:
    /// `Phi((s - t) / sd)`, with `s` the score of the center, `sd` the spread of the scores, and
    /// `t` such that the chances of all records add up to `wanted`. `None` when the scores say
    /// nothing (a query of zeros, for one).
    ///
    /// `floor` is for the next search: with the same `wanted`, and with these groups or more.
    pub(super) fn chances(&self, wanted: f64, floor: &mut Floor) -> Option<Vec<f32>> {
        self.chances_among(&self.counts, wanted, floor)
    }

    /// The same with other numbers of records in the groups, `counts`.
    pub(super) fn chances_among(
        &self,
        counts: &[f32],
        wanted: f64,
        Floor(floor): &mut Floor,
    ) -> Option<Vec<f32>> {
        let Self {
            scores,
            sharpness,
            counts: _,
        } = self;
        let phi = &*PHI;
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
        // A group without a chance at the floor has none above it
        let groups = scores.iter().zip(sharpness).zip(counts);
        let near: Vec<Near> = groups
            .map(|((&score, &sharpness), &count)| Near {
                score,
                sharpness,
                count,
            })
            .filter(|near| {
                near.count > 0.0
                    && floor.is_none_or(|floor| (near.score - floor) * near.sharpness > -Phi::REACH)
            })
            .collect();
        let low = floor.map_or(bounds.0, |floor| floor.max(bounds.0));
        let from = Search {
            low,
            high: bounds.1,
            at: low + (bounds.1 - low) / 2.0,
        };
        // A guess from some of the groups, then a step or two with all of them
        let step = near.len().div_ceil(SAMPLE_GROUPS).max(1);
        let guess = if step > 1 {
            let part = wanted * GUESS_FOR / step as f64;
            Search {
                at: from.run(near.iter().step_by(step), part).at,
                ..from
            }
        } else {
            from
        };
        let found = guess.run(near.iter(), wanted);
        if found.low > low {
            *floor = Some(found.low);
        }
        let threshold = found.at;
        let chances = scores.iter().zip(sharpness);
        let chances = chances.map(|(score, sharpness)| phi.at((score - threshold) * sharpness));
        Some(chances.collect())
    }
}

/// The search for the threshold at which the chances add up to what is wanted.
#[derive(Clone, Copy)]
struct Search {
    /// Thresholds known to be too low and not too low.
    low: f32,
    high: f32,
    /// The one to try next, and the one found.
    at: f32,
}

impl Search {
    /// Newton steps for the logarithm of the sum, which is close to a line, or halvings of the
    /// interval where they lead out of it or do not get much closer.
    fn run<'g>(mut self, near: impl Iterator<Item = &'g Near> + Clone, wanted: f64) -> Self {
        let phi = &*PHI;
        let closest = CLOSEST * (self.high - self.low);
        let mut last_off = f64::INFINITY;
        for _ in 0..MOST_STEPS {
            let (mut sum, mut slope) = (0f64, 0f64);
            for near in near.clone() {
                let [chance, density] = phi.with_density((near.score - self.at) * near.sharpness);
                sum += f64::from(chance * near.count);
                slope += f64::from(density * near.sharpness * near.count);
            }
            if sum > wanted {
                self.low = self.at;
            } else {
                self.high = self.at;
            }
            if (sum - wanted).abs() <= CLOSE_ENOUGH * wanted || self.high - self.low <= closest {
                break;
            }
            let off = (sum / wanted).ln();
            let next = self.at + (off * sum / slope) as f32;
            let gets_closer = off.abs() < 0.5 * last_off;
            last_off = off.abs();
            self.at = if gets_closer && next > self.low && next < self.high {
                next
            } else {
                self.low + (self.high - self.low) / 2.0
            };
        }
        self
    }
}

/// The normal distribution function and its density in a table.
struct Phi {
    values: Vec<[f32; 2]>,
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
                [sum as f32, density(step) as f32]
            })
            .collect();
        Self { values }
    }

    #[inline]
    fn at(&self, x: f32) -> f32 {
        self.with_density(x)[0]
    }

    #[inline]
    fn with_density(&self, x: f32) -> [f32; 2] {
        let step = ((x + Self::REACH) * Self::STEPS_PER_UNIT) as usize;
        self.values[step.min(self.values.len() - 1)]
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};

    use super::*;

    /// The chances by going through all groups at every step.
    fn chances_of_all(groups: &Groups, counts: &[f32], wanted: f64) -> Vec<f32> {
        let phi = &*PHI;
        let at = |threshold: f32| -> Vec<f32> {
            let groups = groups.scores.iter().zip(&groups.sharpness);
            groups
                .map(|(score, sharpness)| phi.at((score - threshold) * sharpness))
                .collect()
        };
        let sum = |chances: &[f32]| -> f64 {
            let expected = chances.iter().zip(counts);
            expected
                .map(|(chance, count)| f64::from(chance * count))
                .sum()
        };
        let (mut low, mut high) = (f32::INFINITY, f32::NEG_INFINITY);
        for (score, sharpness) in groups.scores.iter().zip(&groups.sharpness) {
            low = low.min(score - Phi::REACH / sharpness);
            high = high.max(score + Phi::REACH / sharpness);
        }
        for _ in 0..40 {
            let middle = low + (high - low) / 2.0;
            if sum(&at(middle)) > wanted {
                low = middle;
            } else {
                high = middle;
            }
        }
        at(low + (high - low) / 2.0)
    }

    /// Neither a floor kept while groups are added nor the steps to the threshold change the chances.
    #[test]
    fn chances_are_those_of_a_search_through_all_groups() {
        let mut rng = StdRng::seed_from_u64(42);
        for round in 0..100 {
            for wanted in [0.5, 20.0, 500.0, 1e6] {
                let mut groups = Groups::default();
                let mut floor = Floor::default();
                // As in a search, the groups added later are farther away
                for look in 0..5 {
                    // Enough groups for a guess from some of them in a part of the rounds
                    let most = if round % 10 == 0 {
                        3 * SAMPLE_GROUPS
                    } else {
                        500
                    };
                    for _ in 0..rng.random_range(1..most) {
                        let score = rng.random_range(-1.0..1.0) - 0.3 * look as f32;
                        // Cells of equal points: the sum of the chances jumps at their score
                        let is_point = round % 2 == 1 && rng.random_range(0..10) == 0;
                        let sharpness = if is_point {
                            1.0 / f32::MIN_POSITIVE
                        } else {
                            rng.random_range(5.0..100.0)
                        };
                        groups.scores.push(score);
                        groups.sharpness.push(sharpness);
                        groups.counts.push(rng.random_range(0.0..40.0));
                    }
                    let expected = chances_of_all(&groups, &groups.counts, wanted);
                    let chances = groups.chances(wanted, &mut floor).unwrap();
                    let all: f64 = groups.counts.iter().map(|&count| f64::from(count)).sum();
                    let close = 2.0 * CLOSE_ENOUGH * wanted.min(all);
                    for (group, (chance, expected)) in chances.iter().zip(&expected).enumerate() {
                        let off = (chance - expected).abs();
                        let is_close = off < 0.01 || f64::from(off * groups.counts[group]) < close;
                        // A cell of equal points at the threshold is in or out
                        assert!(
                            is_close || groups.sharpness[group] > 100.0,
                            "{chance} and {expected} for {wanted}",
                        );
                    }
                }
            }
        }
    }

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
