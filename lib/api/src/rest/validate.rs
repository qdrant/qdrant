use std::borrow::Cow;

use common::validation::validate_multi_vector;
use segment::index::query_optimization::rescore_formula::parsed_formula::VariableId;
use validator::{Validate, ValidationError, ValidationErrors};

use super::schema::{validate_finite_vector, validate_non_empty_dense};
use super::{
    Batch, BatchVectorStruct, ContextInput, Expression, FormulaQuery, Fusion, NamedVectorStruct,
    PointVectors, Query, QueryInterface, RecommendInput, RelevanceFeedbackInput, Sample,
    VectorInput,
};
use crate::rest::FeedbackStrategy;

impl Validate for NamedVectorStruct {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            NamedVectorStruct::Default(_) => Ok(()),
            NamedVectorStruct::Dense(_) => Ok(()),
            NamedVectorStruct::Sparse(v) => v.validate(),
        }
    }
}

impl Validate for QueryInterface {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            QueryInterface::Nearest(vector) => vector.validate(),
            QueryInterface::Query(query) => query.validate(),
        }
    }
}

impl Validate for Query {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            Query::Nearest(vector) => vector.validate(),
            Query::Recommend(recommend) => recommend.validate(),
            Query::Discover(discover) => discover.validate(),
            Query::Context(context) => context.validate(),
            Query::Fusion(fusion) => fusion.validate(),
            Query::Rrf(rrf) => rrf.validate(),
            Query::Dbsf(dbsf) => dbsf.validate(),
            Query::Formula(formula) => formula.validate(),
            Query::OrderBy(order_by) => order_by.validate(),
            Query::Sample(sample) => sample.validate(),
            Query::RelevanceFeedback(feedback) => feedback.validate(),
            Query::Text(text) => text.validate(),
        }
    }
}

impl Validate for VectorInput {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            VectorInput::Id(_id) => Ok(()),
            VectorInput::DenseVector(_dense) => Ok(()),
            VectorInput::SparseVector(sparse) => sparse.validate(),
            VectorInput::MultiDenseVector(multi) => validate_multi_vector(multi),
            VectorInput::Document(doc) => doc.validate(),
            VectorInput::Image(image) => image.validate(),
            VectorInput::Object(obj) => obj.validate(),
        }
    }
}

impl Validate for RecommendInput {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        let no_positives = self.positive.as_ref().is_none_or(|p| p.is_empty());
        let no_negatives = self.negative.as_ref().is_none_or(|n| n.is_empty());

        if no_positives && no_negatives {
            let mut errors = validator::ValidationErrors::new();
            errors.add(
                "positives, negatives",
                ValidationError::new(
                    "At least one positive or negative vector/id must be provided",
                ),
            );
            return Err(errors);
        }

        for item in self.iter() {
            item.validate()?;
        }

        Ok(())
    }
}

impl Validate for ContextInput {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        for item in self.0.iter().flatten().flat_map(|item| item.iter()) {
            item.validate()?;
        }

        Ok(())
    }
}

impl Validate for FeedbackStrategy {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            FeedbackStrategy::Naive(simple_feedback_strategy) => {
                simple_feedback_strategy.validate()
            }
        }
    }
}
impl Validate for Fusion {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            Fusion::Rrf | Fusion::Dbsf => Ok(()),
        }
    }
}

impl Validate for FormulaQuery {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        let Self { formula, defaults } = self;

        // validate formula Expression
        formula.validate()?;
        let mut errors = validator::ValidationErrors::new();

        for (key, value) in defaults.iter() {
            let var_id = match key.parse() {
                Ok(var_id) => var_id,
                Err(err) => {
                    let validation =
                        ValidationError::new("Invalid variable name").with_message(Cow::Owned(err));
                    errors.add("defaults", validation);
                    continue;
                }
            };

            match var_id {
                VariableId::Score(_) if value.as_number().is_none() => {
                    let validation = ValidationError::new("Score default must be a number");
                    errors.add("defaults", validation);
                }
                VariableId::Score(_) | VariableId::Payload(_) | VariableId::Condition(_) => (),
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

impl Validate for Sample {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            Sample::Random => Ok(()),
        }
    }
}

impl Validate for BatchVectorStruct {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            BatchVectorStruct::Single(vectors) => {
                for vector in vectors {
                    validate_non_empty_dense(vector)?;
                    validate_finite_vector(vector)?;
                }
                Ok(())
            }
            BatchVectorStruct::MultiDense(vectors) => {
                for vector in vectors {
                    validate_multi_vector(vector)?;
                    validate_finite_vector(vector.iter().flatten())?;
                }
                Ok(())
            }
            BatchVectorStruct::Named(v) => {
                common::validation::validate_iter(v.values().flat_map(|batch| batch.iter()))
            }
            BatchVectorStruct::Document(_) => Ok(()),
            BatchVectorStruct::Image(_) => Ok(()),
            BatchVectorStruct::Object(_) => Ok(()),
        }
    }
}

impl Validate for Batch {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let batch = self;

        let bad_input_description = |ids: usize, vecs: usize| -> String {
            format!("number of ids and vectors must be equal ({ids} != {vecs})")
        };
        let create_error = |message: String| -> ValidationErrors {
            let mut errors = ValidationErrors::new();
            errors.add("batch", {
                let mut error = ValidationError::new("point_insert_operation");
                error.message.replace(Cow::from(message));
                error
            });
            errors
        };

        self.vectors.validate()?;
        match &batch.vectors {
            BatchVectorStruct::Single(vectors) => {
                if batch.ids.len() != vectors.len() {
                    return Err(create_error(bad_input_description(
                        batch.ids.len(),
                        vectors.len(),
                    )));
                }
            }
            BatchVectorStruct::MultiDense(vectors) => {
                if batch.ids.len() != vectors.len() {
                    return Err(create_error(bad_input_description(
                        batch.ids.len(),
                        vectors.len(),
                    )));
                }
            }
            BatchVectorStruct::Named(named_vectors) => {
                for vectors in named_vectors.values() {
                    if batch.ids.len() != vectors.len() {
                        return Err(create_error(bad_input_description(
                            batch.ids.len(),
                            vectors.len(),
                        )));
                    }
                }
            }
            BatchVectorStruct::Document(_) => {}
            BatchVectorStruct::Image(_) => {}
            BatchVectorStruct::Object(_) => {}
        }
        if let Some(payload_vector) = &batch.payloads
            && payload_vector.len() != batch.ids.len()
        {
            return Err(create_error(format!(
                "number of ids and payloads must be equal ({} != {})",
                batch.ids.len(),
                payload_vector.len(),
            )));
        }
        Ok(())
    }
}

impl Validate for PointVectors {
    fn validate(&self) -> Result<(), ValidationErrors> {
        self.vector.validate()?;

        if self.vector.is_empty() {
            let mut err = ValidationError::new("length");
            err.message = Some(Cow::from("must specify vectors to update for point"));
            err.add_param(Cow::from("min"), &1);
            let mut errors = ValidationErrors::new();
            errors.add("vector", err);
            Err(errors)
        } else {
            Ok(())
        }
    }
}

impl Validate for Expression {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            Expression::Constant(_) => Ok(()),
            Expression::Variable(_) => Ok(()),
            Expression::Condition(condition) => condition.validate(),
            Expression::GeoDistance(_) => Ok(()),
            Expression::Datetime(_) => Ok(()),
            Expression::DatetimeKey(_) => Ok(()),
            Expression::Mult(mult_expression) => mult_expression.validate(),
            Expression::Sum(sum_expression) => sum_expression.validate(),
            Expression::Max(max_expression) => max_expression.validate(),
            Expression::Min(min_expression) => min_expression.validate(),
            Expression::Neg(neg_expression) => neg_expression.validate(),
            Expression::Abs(abs_expression) => abs_expression.validate(),
            Expression::Div(div_expression) => div_expression.validate(),
            Expression::Sqrt(sqrt_expression) => sqrt_expression.validate(),
            Expression::Pow(pow_expression) => pow_expression.validate(),
            Expression::Exp(exp_expression) => exp_expression.validate(),
            Expression::Log10(log10_expression) => log10_expression.validate(),
            Expression::Ln(ln_expression) => ln_expression.validate(),
            Expression::Acosh(acosh_expression) => acosh_expression.validate(),
            Expression::LinDecay(lin_decay_expression) => lin_decay_expression.validate(),
            Expression::ExpDecay(exp_decay_expression) => exp_decay_expression.validate(),
            Expression::GaussDecay(gauss_decay_expression) => gauss_decay_expression.validate(),
        }
    }
}

/// Artificial maximum number of feedback items in a relevance feedback query.
///
/// Feedback items expand into `n * (n - 1)` ordered context pairs, each holding
/// clones of two query vectors, so an uncapped list amplifies a small request
/// into a quadratic memory spike. Real-world feedback is human-labeled and
/// stays in the tens, so this leaves generous headroom.
/// The gRPC API applies the same limit to `RelevanceFeedbackInput.feedback` in `build.rs`.
pub const MAX_FEEDBACK_ITEMS: usize = 100;

/// Struct level validation for `FeedbackInput`
pub fn validate_relevance_feedback_input(
    relevance_feedback_input: &RelevanceFeedbackInput,
) -> Result<(), ValidationError> {
    if relevance_feedback_input.feedback.is_empty() {
        let mut err = ValidationError::new("feedback");
        err.message = Some(Cow::from("feedback elements must be non-empty"));
        return Err(err);
    }

    if relevance_feedback_input.feedback.len() > MAX_FEEDBACK_ITEMS {
        let mut err = ValidationError::new("feedback");
        err.message = Some(Cow::from(format!(
            "feedback elements must not exceed {MAX_FEEDBACK_ITEMS} items"
        )));
        return Err(err);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{UpdateVectors, VectorStruct};
    use super::*;
    use crate::rest::VectorStruct;
    use crate::rest::schema::{
        FeedbackItem, FeedbackStrategy, NaiveFeedbackStrategy, NaiveFeedbackStrategyParams,
        RelevanceFeedbackInput,
    };

    #[test]
    fn test_vectors_reject_non_finite_values() {
        // A JSON number out of the f32 range is parsed as an infinity
        let vectors = [
            "[1.0, 1e39]",
            "[[1.0, 2.0], [1.0, -1e39]]",
            r#"{"dense": [1.0, 1e39]}"#,
            r#"{"sparse": {"indices": [1, 2], "values": [1.0, 1e39]}}"#,
            r#"{"multi": [[1.0, 2.0], [1.0, 1e39]]}"#,
        ];
        for json in vectors {
            let vector: VectorStruct = serde_json::from_str(json).unwrap();
            assert!(vector.validate().is_err(), "{json}");
        }

        let batches = [
            r#"{"ids": [1, 2], "vectors": [[1.0, 2.0], [1.0, 1e39]]}"#,
            r#"{"ids": [1], "vectors": [[[1.0, 2.0], [1.0, 1e39]]]}"#,
            r#"{"ids": [1], "vectors": {"dense": [[1.0, 1e39]]}}"#,
        ];
        for json in batches {
            let batch: Batch = serde_json::from_str(json).unwrap();
            assert!(batch.validate().is_err(), "{json}");
        }

        // Large finite values are allowed
        let vector: VectorStruct = serde_json::from_str("[3.4e38, -3.4e38]").unwrap();
        assert!(vector.validate().is_ok());
    }

    fn feedback_input_with_len(len: usize) -> RelevanceFeedbackInput {
        RelevanceFeedbackInput {
            target: crate::rest::schema::VectorInput::DenseVector(vec![0.0; 4]),
            feedback: (0..len)
                .map(|i| FeedbackItem {
                    example: crate::rest::schema::VectorInput::DenseVector(vec![0.0; 4]),
                    score: i as f32,
                })
                .collect(),
            strategy: FeedbackStrategy::Naive(NaiveFeedbackStrategy {
                naive: NaiveFeedbackStrategyParams {
                    a: 1.0,
                    b: 0.0,
                    c: 1.0,
                },
            }),
        }
    }

    #[test]
    fn relevance_feedback_rejects_too_many_items() {
        let input = feedback_input_with_len(MAX_FEEDBACK_ITEMS + 1);
        assert!(validate_relevance_feedback_input(&input).is_err());

        let input = feedback_input_with_len(MAX_FEEDBACK_ITEMS);
        assert!(validate_relevance_feedback_input(&input).is_ok());
    }

    #[test]
    fn relevance_feedback_rejects_empty() {
        let input = feedback_input_with_len(0);
        assert!(validate_relevance_feedback_input(&input).is_err());
    }

    fn formula_query_with_defaults(defaults: serde_json::Value) -> FormulaQuery {
        serde_json::from_value(serde_json::json!({
            "formula": "$score",
            "defaults": defaults,
        }))
        .unwrap()
    }

    #[test]
    fn formula_query_rejects_invalid_default_variable_name() {
        let query = formula_query_with_defaults(serde_json::json!({
            "$unknown": 1.0,
        }));

        assert!(query.validate().is_err());
    }

    #[test]
    fn formula_query_rejects_non_numeric_score_default() {
        let query = formula_query_with_defaults(serde_json::json!({
            "$score": "not-a-number",
        }));

        assert!(query.validate().is_err());
    }

    #[test]
    fn formula_query_accepts_numeric_score_and_payload_defaults() {
        let query = formula_query_with_defaults(serde_json::json!({
            "$score": 0.0,
            "price": 0.0,
        }));

        assert!(query.validate().is_ok());
    }

    #[test]
    fn update_vectors_rejects_empty_dense_vector() {
        let empty = UpdateVectors {
            points: vec![PointVectors {
                id: 1.into(),
                vector: VectorStruct::Single(vec![]),
            }],
            shard_key: None,
            update_filter: None,
        };
        let error = empty.validate().unwrap_err().to_string();
        assert!(error.contains("dense vector must not be empty"), "{error}");

        let present = UpdateVectors {
            points: vec![PointVectors {
                id: 1.into(),
                vector: VectorStruct::Single(vec![0.1, 0.2]),
            }],
            shard_key: None,
            update_filter: None,
        };
        assert!(present.validate().is_ok());
    }

    #[test]
    fn update_vectors_rejects_absent_vector_collection() {
        let empty = UpdateVectors {
            points: vec![PointVectors {
                id: 1.into(),
                vector: VectorStruct::Named(Default::default()),
            }],
            shard_key: None,
            update_filter: None,
        };
        let error = empty.validate().unwrap_err().to_string();
        assert!(
            error.contains("must specify vectors to update for point"),
            "{error}"
        );
    }
}
