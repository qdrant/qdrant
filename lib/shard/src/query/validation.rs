use ordered_float::OrderedFloat;
use segment::common::operation_error::{OperationError, OperationResult};

use super::planned_query::{MergePlan, RescoreStages, Source};
use super::{FusionInternal, ScoringQuery};

impl MergePlan {
    /// Creates a new MergePlan and validates it.
    ///
    /// Validation includes:
    /// - If fusion with weights is used, the number of weights must match the number of sources.
    /// - BM25 over a text index is a leaf, never a rescore.
    pub fn new(
        sources: Vec<Source>,
        rescore_stages: Option<RescoreStages>,
    ) -> OperationResult<Self> {
        let merge_plan = Self {
            sources,
            rescore_stages,
        };
        merge_plan.validate()?;
        Ok(merge_plan)
    }

    /// Validates the MergePlan.
    fn validate(&self) -> OperationResult<()> {
        // Validate fusion weights at all levels
        self.validate_fusion_weights()?;

        // Recursively validate nested prefetches
        for source in &self.sources {
            match source {
                Source::SearchesIdx(_) => {}
                Source::ScrollsIdx(_) => {}
                Source::TextsIdx(_) => {}
                Source::Prefetch(nested_plan) => nested_plan.validate()?,
            }
        }

        Ok(())
    }

    fn validate_fusion_weights(&self) -> OperationResult<()> {
        let Self {
            sources,
            rescore_stages,
        } = self;

        if let Some(stages) = rescore_stages {
            let RescoreStages {
                shard_level,
                collection_level,
            } = stages;

            if let Some(shard_level) = shard_level {
                validate_query(&shard_level.rescore, sources)?;
            }
            if let Some(collection_level) = collection_level {
                validate_query(&collection_level.rescore, sources)?;
            }
        }
        Ok(())
    }
}

fn validate_query(query: &ScoringQuery, sources: &[Source]) -> OperationResult<()> {
    match query {
        ScoringQuery::Vector(_) => Ok(()),
        ScoringQuery::Fusion(fusion) => validate_fusion(fusion, sources.len()),
        ScoringQuery::OrderBy(_) => Ok(()),
        ScoringQuery::Formula(_) => Ok(()),
        ScoringQuery::Sample(_) => Ok(()),
        ScoringQuery::Mmr(_) => Ok(()),
        ScoringQuery::Text(_) => Ok(()),
    }
}

fn validate_fusion(fusion: &FusionInternal, num_sources: usize) -> OperationResult<()> {
    match fusion {
        FusionInternal::Rrf { k: _, weights } => {
            let Some(weights) = weights.as_deref() else {
                return Ok(());
            };
            validate_weights_len("RRF", weights, num_sources)?;
            // Negative RRF weights are allowed: they demote the points of a prefetch
            validate_weights_finite("RRF", weights)
        }
        FusionInternal::Dbsf { weights } => {
            let Some(weights) = weights.as_deref() else {
                return Ok(());
            };
            validate_weights_len("DBSF", weights, num_sources)?;
            validate_weights_finite("DBSF", weights)?;
            validate_weights_non_negative("DBSF", weights)
        }
    }
}

/// Checks that there is exactly one weight per prefetch.
fn validate_weights_len(
    method: &str,
    weights: &[OrderedFloat<f32>],
    num_sources: usize,
) -> OperationResult<()> {
    if weights.len() != num_sources {
        return Err(OperationError::validation_error(format!(
            "{method} weights length ({}) does not match number of prefetches ({num_sources})",
            weights.len(),
        )));
    }
    Ok(())
}

/// Checks that every weight is a finite number (not NaN or infinite).
fn validate_weights_finite(method: &str, weights: &[OrderedFloat<f32>]) -> OperationResult<()> {
    if let Some((pos, weight)) = weights.iter().enumerate().find(|(_, w)| !w.is_finite()) {
        return Err(OperationError::validation_error(format!(
            "{method} weight at index {pos} must be a finite number, got {weight}",
        )));
    }
    Ok(())
}

/// Checks that no weight is negative.
fn validate_weights_non_negative(
    method: &str,
    weights: &[OrderedFloat<f32>],
) -> OperationResult<()> {
    if let Some((pos, weight)) = weights
        .iter()
        .enumerate()
        .find(|(_, w)| w.into_inner() < 0.0)
    {
        return Err(OperationError::validation_error(format!(
            "{method} weight at index {pos} must be non-negative, got {weight}",
        )));
    }
    Ok(())
}
