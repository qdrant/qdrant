use std::iter;

use ahash::AHashMap;
use common::types::ScoreType;
use itertools::{Itertools, MinMaxResult};
use ordered_float::OrderedFloat;

use crate::types::{Order, PointIdType, ScoredPoint};

pub struct ScoreFusion {
    /// Defines how to combine the scores of the same point in different lists
    pub method: Aggregation,
    /// Defines how to normalize the scores in each list
    pub norm: Normalization,
    /// Multipliers for each list of scores
    pub weights: Vec<f32>,
    /// Final ordering of the results
    pub order: Order,
}

impl ScoreFusion {
    /// Params for the distribution-based score fusion
    pub fn dbsf() -> Self {
        Self::dbsf_weighted(vec![])
    }

    /// Params for the distribution-based score fusion, with a multiplier for each list of scores.
    ///
    /// Lists without a corresponding weight get a weight of `1.0`.
    pub fn dbsf_weighted(weights: Vec<f32>) -> Self {
        Self {
            method: Aggregation::Sum,
            norm: Normalization::Distr,
            weights,
            order: Order::LargeBetter,
        }
    }
}

/// Defines how to combine the scores of the same point in different lists
pub enum Aggregation {
    /// Sums the scores
    Sum,
}

pub enum Normalization {
    /// Uses the minimum and maximum scores as extremes
    MinMax,
    /// Uses the 3rd standard deviation as extremes
    Distr,
}

pub fn score_fusion(
    all_results: impl IntoIterator<Item = Vec<ScoredPoint>>,
    params: ScoreFusion,
) -> Vec<ScoredPoint> {
    let ScoreFusion {
        method,
        norm,
        weights,
        order,
    } = params;

    let weights = weights.into_iter().chain(iter::repeat(1.0));

    all_results
        .into_iter()
        // normalize
        .map(|points| match norm {
            Normalization::MinMax => min_max_norm(points),
            Normalization::Distr => distr_norm(points),
        })
        // weight each list of points
        .zip(weights)
        .flat_map(|(points, weight)| {
            points.into_iter().map(move |p| ScoredPoint {
                score: p.score * weight,
                ..p
            })
        })
        // combine to deduplicate
        .fold(
            AHashMap::<PointIdType, ScoredPoint>::new(),
            |mut acc, point| {
                acc.entry(point.id)
                    .and_modify(|entry| match method {
                        Aggregation::Sum => entry.score += point.score,
                    })
                    .or_insert(point);

                acc
            },
        )
        // sort and return
        .into_values()
        .sorted_by(|a, b| match order {
            Order::SmallBetter => a.cmp(b),
            Order::LargeBetter => b.cmp(a),
        })
        .collect()
}

/// Normalizes the scores of the given points between 0.0 and 1.0, using the given minimum and maximum scores as extremes.
fn norm(mut points: Vec<ScoredPoint>, min: ScoreType, max: ScoreType) -> Vec<ScoredPoint> {
    // Protect against division by zero
    if min == max {
        points.iter_mut().for_each(|p| p.score = 0.5);
        return points;
    }

    points.iter_mut().for_each(|p| {
        p.score = (p.score - min) / (max - min);
    });

    points
}

pub fn min_max_norm(points: Vec<ScoredPoint>) -> Vec<ScoredPoint> {
    let (min, max) = match points.iter().map(|p| OrderedFloat(p.score)).minmax() {
        MinMaxResult::NoElements | MinMaxResult::OneElement(_) => return points,
        MinMaxResult::MinMax(min, max) => (min.0, max.0),
    };

    norm(points, min, max)
}

/// Welford's method for stable one-pass mean and variance calculation.
/// <https://jonisalonen.com/2013/deriving-welfords-method-for-computing-variance/>
///
/// Computations run in `f64` and only the final result is narrowed to `f32`: the
/// DBSF normalization subtracts a large common score from each value, so the
/// sample variance can be many orders of magnitude smaller than the mean and
/// loses most of its significant digits in `f32` (see #11780).
///
/// # Panics
///
/// Panics if the given vector of points has less than 2 elements.
fn welfords_mean_variance(points: &[ScoredPoint]) -> (f64, f64) {
    debug_assert!(
        points.len() > 1,
        "Not enough points to calculate mean and variance"
    );

    let mut mean = 0.0f64;
    let mut aggregate = 0.0f64;
    for (p, k) in points.iter().zip(1usize..) {
        let score = f64::from(p.score);
        let old_delta = score - mean;
        mean += old_delta / (k as f64);

        let delta = score - mean;
        aggregate += old_delta * delta;
    }

    let sample_variance = aggregate / (points.len() as f64 - 1.0);

    (mean, sample_variance)
}

/// Estimates the mean and variance of the given points and normalizes them between 0.0 and 1.0, using the 3rd
/// standard deviation as extremes.
pub fn distr_norm(mut points: Vec<ScoredPoint>) -> Vec<ScoredPoint> {
    if points.len() < 2 {
        if points.len() == 1 {
            points[0].score = 0.5;
        }
        return points;
    }

    let (mean, variance) = welfords_mean_variance(&points);

    let std_dev = variance.sqrt();
    let min = mean - 3.0 * std_dev;
    let max = mean + 3.0 * std_dev;
    let span = max - min;

    // Protect against division by zero (e.g. identical scores).
    if span == 0.0 {
        points.iter_mut().for_each(|p| p.score = 0.5);
        return points;
    }

    points.iter_mut().for_each(|p| {
        p.score = ((f64::from(p.score) - min) / span) as ScoreType;
    });

    points
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn point(id: usize, score: ScoreType) -> ScoredPoint {
        ScoredPoint {
            id: PointIdType::NumId(id as u64),
            version: 0,
            score,
            payload: None,
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        }
    }

    fn assert_close(a: f64, b: f64) {
        // Choose the more relaxed tolerance, absolute or relative based on the values.
        let abs_tolerance = 1e-5f64;
        let rel_tolerance = 1e-4f64;

        let diff = (a - b).abs();
        let max_val = a.abs().max(b.abs());
        let tolerance = abs_tolerance.max(rel_tolerance * max_val);

        assert!(
            diff <= tolerance,
            "{a} is not close to {b}: difference {diff} exceeds tolerance {tolerance}"
        );
    }

    proptest! {
        #[test]
        fn welford_calc_vs_naive(scores in prop::collection::vec(-100.0..100.0f32, 2..1000)) {
            let naive_mean = scores.iter().map(|&s| f64::from(s)).sum::<f64>() / scores.len() as f64;
            let naive_variance = scores.iter().map(|&s| (f64::from(s) - naive_mean).powi(2)).sum::<f64>()
                / (scores.len() - 1) as f64;

            let points = scores
                .into_iter()
                .enumerate()
                .map(|(i, s)| point(i, s))
                .collect_vec();
            let (mean, variance) = welfords_mean_variance(&points);

            assert_close(mean, naive_mean);
            assert_close(variance, naive_variance);
        }
    }

    #[test]
    fn welford_keeps_small_variance_at_large_mean() {
        let ulp = 2.0f32.powi(-23);
        // Three scores one f32 ULP apart just above 1.0. In f32, intermediate
        // rounding loses half of the variance of these closely spaced values.
        let scores = [1.0 + ulp, 1.0 + 2.0 * ulp, 1.0 + 3.0 * ulp];
        let points: Vec<_> = scores
            .into_iter()
            .enumerate()
            .map(|(i, s)| point(i, s))
            .collect();

        let (mean, variance) = welfords_mean_variance(&points);
        let exact_mean = 1.0 + 2.0 * f64::from(ulp);
        let exact_variance = f64::from(ulp).powi(2);

        assert!(
            (mean - exact_mean).abs() < 1e-15,
            "mean {mean} != {exact_mean}"
        );
        assert!(
            (variance - exact_variance).abs() / exact_variance < 1e-6,
            "variance {variance} != {exact_variance}"
        );
    }

    #[test]
    fn dbsf_is_invariant_to_score_offset() {
        let ulp = 2.0f32.powi(-23);
        let unshifted = [ulp, 2.0 * ulp, 3.0 * ulp];
        let shifted = [1.0 + ulp, 1.0 + 2.0 * ulp, 1.0 + 3.0 * ulp];

        let normalize = |scores: [f32; 3]| -> Vec<ScoreType> {
            distr_norm(
                scores
                    .into_iter()
                    .enumerate()
                    .map(|(i, s)| point(i, s))
                    .collect_vec(),
            )
            .into_iter()
            .map(|p| p.score)
            .collect_vec()
        };
        assert_eq!(normalize(unshifted), normalize(shifted));

        // Adding 1.0 to every score of the first prefetch must not change the
        // fused ranking across two DBSF sources.
        let other_scores = [0.75, 0.5, 0.125];
        for list in [unshifted, shifted] {
            let fused = score_fusion(
                [
                    list.iter()
                        .enumerate()
                        .map(|(i, &s)| point(i + 1, s))
                        .collect_vec(),
                    other_scores
                        .iter()
                        .enumerate()
                        .map(|(i, &s)| point(i + 1, s))
                        .collect_vec(),
                ],
                ScoreFusion::dbsf(),
            );
            let ids: Vec<_> = fused.iter().map(|p| p.id.as_u64()).collect();
            assert_eq!(ids, vec![2, 3, 1], "unexpected fused order for {list:?}");
        }
    }
}
