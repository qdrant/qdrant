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
    /// Ordering of the scores in each list, as its query produced them.
    ///
    /// A list scored by a distance (Euclid, Manhattan) ranks smaller scores first: its scores
    /// are negated before they are normalized, so that a better point always gets a larger
    /// normalized score. Lists without a corresponding order are `LargeBetter`.
    pub source_orders: Vec<Order>,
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
            source_orders: vec![],
        }
    }

    /// The same params, with the ordering of the scores of each list.
    pub fn with_source_orders(self, source_orders: Vec<Order>) -> Self {
        Self {
            source_orders,
            ..self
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
        source_orders,
    } = params;

    let weights = weights.into_iter().chain(iter::repeat(1.0));
    let source_orders = source_orders
        .into_iter()
        .chain(iter::repeat(Order::LargeBetter));

    all_results
        .into_iter()
        // make larger scores better in every list
        .zip(source_orders)
        .map(|(mut points, source_order)| {
            if source_order == Order::SmallBetter {
                points.iter_mut().for_each(|p| p.score = -p.score);
            }
            points
        })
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
/// # Panics
///
/// Panics if the given vector of points has less than 2 elements.
fn welfords_mean_variance(points: &[ScoredPoint]) -> (f32, f32) {
    debug_assert!(
        points.len() > 1,
        "Not enough points to calculate mean and variance"
    );

    let mut mean = 0.0;
    let mut aggregate = 0.0;
    for (p, k) in points.iter().zip(1usize..) {
        let old_delta = p.score - mean;
        mean += old_delta / (k as f32);

        let delta = p.score - mean;
        aggregate += old_delta * delta;
    }

    let sample_variance = aggregate / (points.len() as f32 - 1.0);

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

    norm(points, min, max)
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

    fn assert_close(a: f32, b: f32) {
        // Choose the more relaxed tolerance, absolute or relative based on the values.
        let abs_tolerance = 1e-5f32;
        let rel_tolerance = 1e-4f32;

        let diff = (a - b).abs();
        let max_val = a.abs().max(b.abs());
        let tolerance = abs_tolerance.max(rel_tolerance * max_val);

        assert!(
            diff <= tolerance,
            "{a} is not close to {b}: difference {diff} exceeds tolerance {tolerance}"
        );
    }

    #[test]
    fn dbsf_ranks_the_closest_points_of_a_distance_list_first() {
        // Euclid distances, closest first, as a distance-scored query returns them.
        let distances = vec![point(1, 0.0), point(2, 1.0), point(4, 2.0), point(3, 5.0)];

        let fused = score_fusion(
            [distances.clone(), distances.clone()],
            ScoreFusion::dbsf().with_source_orders(vec![Order::SmallBetter, Order::SmallBetter]),
        );
        let ids: Vec<_> = fused.iter().map(|p| p.id).collect();
        let expected: Vec<PointIdType> = [1, 2, 4, 3].into_iter().map(PointIdType::NumId).collect();
        assert_eq!(ids, expected);

        // Negating a list before normalizing it mirrors its normalized scores around 0.5.
        let larger_better = score_fusion([distances.clone()], ScoreFusion::dbsf());
        let smaller_better = score_fusion(
            [distances],
            ScoreFusion::dbsf().with_source_orders(vec![Order::SmallBetter]),
        );
        for p in &larger_better {
            let q = smaller_better.iter().find(|q| q.id == p.id).unwrap();
            assert_close(p.score + q.score, 1.0);
        }
    }

    proptest! {
        #[test]
        fn welford_calc_vs_naive(scores in prop::collection::vec(-100.0..100.0f32, 2..1000)) {
            let naive_mean = scores.iter().sum::<f32>() / scores.len() as f32;
            let naive_variance = scores.iter().map(|p| (p - naive_mean).powi(2)).sum::<f32>()
                / (scores.len() - 1) as f32;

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
}
