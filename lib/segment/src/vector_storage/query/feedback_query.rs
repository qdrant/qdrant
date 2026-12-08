use std::hash::Hash;

use common::types::ScoreType;
use itertools::Itertools;
use ordered_float::OrderedFloat;
use serde::Serialize;

use super::{Query, TransformInto};
use crate::common::operation_error::OperationResult;

#[derive(Clone, Debug, Serialize, Hash, PartialEq)]
pub struct FeedbackItem<T> {
    pub vector: T,
    pub score: OrderedFloat<ScoreType>,
}

impl<T> FeedbackItem<T> {
    pub fn transform<U>(
        self,
        f: &dyn Fn(T) -> OperationResult<U>,
    ) -> OperationResult<FeedbackItem<U>> {
        Ok(FeedbackItem {
            vector: f(self.vector)?,
            score: self.score,
        })
    }
}

/// Akin to external representation of the query. Unoptimized for scoring.
///
/// Call `into_query` to get the type implementing `Query` trait.
#[derive(Clone, Debug, Serialize, Hash, PartialEq)]
pub struct NaiveFeedbackQuery<T> {
    /// The original query vector.
    pub target: T,

    /// Vectors scored by the feedback model.
    pub feedback: Vec<FeedbackItem<T>>,

    /// How to handle the feedback
    pub coefficients: NaiveFeedbackCoefficients,
}

impl<T> NaiveFeedbackQuery<T> {
    pub fn into_query(self) -> FeedbackQuery<T> {
        FeedbackQuery::new(self.target, self.feedback, self.coefficients)
    }

    pub fn flat_iter(&self) -> impl Iterator<Item = &T> {
        self.feedback
            .iter()
            .map(|item| &item.vector)
            .chain(std::iter::once(&self.target))
    }
}

impl<T, U> TransformInto<NaiveFeedbackQuery<U>, T, U> for NaiveFeedbackQuery<T> {
    fn transform(
        self,
        f: &dyn Fn(T) -> OperationResult<U>,
    ) -> OperationResult<NaiveFeedbackQuery<U>> {
        let Self {
            target,
            feedback,
            coefficients,
        } = self;
        Ok(NaiveFeedbackQuery {
            target: f(target)?,
            feedback: feedback
                .into_iter()
                .map(|item| item.transform(f))
                .try_collect()?,
            coefficients,
        })
    }
}

/// Trained coefficients for the formula. Specific to a triplet of dataset-smallmodel-bigmodel.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize)]
pub struct NaiveFeedbackCoefficients {
    /// Trained coefficient `a`
    pub a: OrderedFloat<f32>,
    /// Trained coefficient `b`
    pub b: OrderedFloat<f32>,
    /// Trained coefficient `c`
    pub c: OrderedFloat<f32>,
}

impl NaiveFeedbackCoefficients {
    /// Computes the weight of each feedback item in the score.
    ///
    /// The formula sums `c * confidence^b * (similarity(higher) - similarity(lower))` over all
    /// pairs of items with different feedback scores, where `confidence` is the difference of their
    /// feedback scores. Each pair adds to the weight of its higher item and subtracts the same
    /// amount from its lower item, so the pairs fold into one weight per item.
    ///
    /// Weights and the score use `f64`. The weights add up to zero, so summing the score in `f32`
    /// loses precision when the similarities are close to each other.
    ///
    /// Assumes scoring order is BiggerIsBetter
    fn feedback_weights<TVector>(&self, feedback: &[FeedbackItem<TVector>]) -> Vec<f64> {
        let b = f64::from(self.b.0);
        let c = f64::from(self.c.0);

        let mut weights = vec![0.0; feedback.len()];
        for (i, higher) in feedback.iter().enumerate() {
            for (j, lower) in feedback.iter().enumerate() {
                let confidence = f64::from(higher.score.0) - f64::from(lower.score.0);
                if i == j || confidence <= 0.0 {
                    continue;
                }

                let pair_weight = confidence.powf(b) * c;
                weights[i] += pair_weight;
                weights[j] -= pair_weight;
            }
        }
        weights
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Hash)]
struct WeightedVector<T> {
    vector: T,
    weight: OrderedFloat<f64>,
}

/// Query for relevance feedback scoring
#[derive(Debug, Clone, PartialEq, Serialize, Hash)]
pub struct FeedbackQuery<TVector> {
    /// The original query vector.
    target: TVector,

    /// Feedback vectors with their weight in the score, see [`NaiveFeedbackCoefficients::feedback_weights`].
    weighted_feedback: Vec<WeightedVector<TVector>>,

    /// How to handle the feedback
    coefficients: NaiveFeedbackCoefficients,
}

impl<TVector> FeedbackQuery<TVector> {
    pub fn new(
        target: TVector,
        feedback: Vec<FeedbackItem<TVector>>,
        coefficients: NaiveFeedbackCoefficients,
    ) -> Self {
        let weights = coefficients.feedback_weights(&feedback);
        let weighted_feedback = feedback
            .into_iter()
            .zip(weights)
            .filter(|(_, weight)| *weight != 0.0)
            .map(|(item, weight)| WeightedVector {
                vector: item.vector,
                weight: OrderedFloat(weight),
            })
            .collect();

        Self {
            target,
            weighted_feedback,
            coefficients,
        }
    }
}

impl<T, U> TransformInto<FeedbackQuery<U>, T, U> for FeedbackQuery<T> {
    fn transform(self, f: &dyn Fn(T) -> OperationResult<U>) -> OperationResult<FeedbackQuery<U>> {
        let Self {
            target,
            weighted_feedback,
            coefficients,
        } = self;
        Ok(FeedbackQuery {
            target: f(target)?,
            weighted_feedback: weighted_feedback
                .into_iter()
                .map(|WeightedVector { vector, weight }| {
                    Ok(WeightedVector {
                        vector: f(vector)?,
                        weight,
                    })
                })
                .collect::<OperationResult<_>>()?,
            coefficients,
        })
    }
}

impl<T> Query<T> for FeedbackQuery<T> {
    /// This follows the following formula:
    ///
    /// $ a * score + \sum{confidence_pair ^b * c * delta_pair} $
    ///
    /// where
    /// - `confidence_pair` means the difference in feedback score of the pair,
    /// - `delta_pair` is the difference in similarity score between the target
    ///   and positive/negative vectors e.g. `similarity(positive) - similarity(negative)`
    ///
    /// The pairs are folded into one weight per feedback vector, so this computes
    /// `a * score + sum(weight * similarity(vector))`.
    fn score_by(&self, similarity: impl Fn(&T) -> ScoreType) -> ScoreType {
        let Self {
            target,
            weighted_feedback,
            coefficients,
        } = self;

        let mut score = f64::from(coefficients.a.0) * f64::from(similarity(target));

        for WeightedVector { vector, weight } in weighted_feedback {
            score += weight.0 * f64::from(similarity(vector));
        }

        score as ScoreType
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    /// Scores with the pair formula directly, as the query did before folding.
    fn score_by_pairs(
        feedback: &[FeedbackItem<usize>],
        coefficients: NaiveFeedbackCoefficients,
        similarities: &[f32],
        target: usize,
    ) -> f64 {
        let NaiveFeedbackCoefficients { a, b, c } = coefficients;
        let mut score = f64::from(a.0) * f64::from(similarities[target]);
        for positive in feedback {
            for negative in feedback {
                let confidence = f64::from(positive.score.0) - f64::from(negative.score.0);
                if confidence <= 0.0 {
                    continue;
                }
                let delta = f64::from(similarities[positive.vector])
                    - f64::from(similarities[negative.vector]);
                score += confidence.powf(f64::from(b.0)) * f64::from(c.0) * delta;
            }
        }
        score
    }

    #[test]
    fn folded_score_matches_pairs() {
        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..1000 {
            let coefficients = NaiveFeedbackCoefficients {
                a: OrderedFloat(rng.random_range(0.0..2.0)),
                b: OrderedFloat(rng.random_range(-1.0..2.0)),
                c: OrderedFloat(rng.random_range(0.0..2.0)),
            };

            // Vectors are indices into `similarities`; few distinct scores to get ties
            let n = rng.random_range(0..=20);
            let feedback = (1..=n)
                .map(|vector| FeedbackItem {
                    vector,
                    score: OrderedFloat(f32::from(rng.random_range(0..5_u8)) / 4.0),
                })
                .collect_vec();
            let similarities = (0..=n).map(|_| rng.random_range(0.7..0.9)).collect_vec();

            let expected = score_by_pairs(&feedback, coefficients, &similarities, 0);
            let query = FeedbackQuery::new(0, feedback.clone(), coefficients);
            let score = query.score_by(|&vector| similarities[vector]);

            assert!(
                (f64::from(score) - expected).abs() <= 1e-6 * expected.abs().max(1.0),
                "folded score {score} differs from pair score {expected} for {feedback:?}",
            );
        }
    }

    #[test]
    fn equal_feedback_scores_leave_only_target() {
        let feedback = (1..=3)
            .map(|vector| FeedbackItem {
                vector,
                score: OrderedFloat(0.5),
            })
            .collect_vec();
        let coefficients = NaiveFeedbackCoefficients {
            a: OrderedFloat(0.5),
            b: OrderedFloat(1.0),
            c: OrderedFloat(1.0),
        };

        let query = FeedbackQuery::new(0, feedback, coefficients);

        assert!(query.weighted_feedback.is_empty());
        assert_eq!(query.score_by(|_| 0.8), 0.4);
    }
}
