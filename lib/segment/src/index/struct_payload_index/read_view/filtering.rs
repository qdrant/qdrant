use common::types::{DeferredBehavior, PointOffsetType};

use super::StructPayloadIndexReadView;
use super::materialization::{MaterializationHint, reads_posting_list};
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::{
    CardinalityEstimation, FieldIndexRead, PrimaryCondition, ResolvedHasId,
};
use crate::index::query_estimator::{
    combine_min_should_estimations, combine_must_estimations, combine_should_estimations,
    invert_estimation,
};
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::query_optimization::payload_provider::PayloadProvider;
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::types::{
    Condition, FieldCondition, Filter, IsEmptyCondition, IsNullCondition, MinShould,
};
use crate::vector_storage::VectorStorageRead;

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    pub fn estimate_field_condition(
        &self,
        condition: &FieldCondition,
        nested_path: Option<&JsonPath>,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        let full_path = JsonPath::extend_or_new(nested_path, &condition.key);
        let Some(indexes) = self.field_indexes.get(&full_path) else {
            return Ok(None);
        };
        // rewrite condition with fullpath to enable cardinality estimation
        let full_path_condition = FieldCondition {
            key: full_path,
            ..condition.clone()
        };
        indexes
            .iter()
            .find_map(|index| index.estimate_cardinality(&full_path_condition).transpose())
            .transpose()
    }

    /// `first`: see [`PayloadIndexRead::iter_filtered_points_first`].
    pub(super) fn query_field<'q>(
        &'q self,
        condition: &'q PrimaryCondition,
        first: Option<usize>,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'q>>> {
        match condition {
            PrimaryCondition::Condition(field_condition) => {
                let Some(field_indexes) = self.field_indexes.get(&field_condition.key) else {
                    return Ok(None);
                };
                for field_index in field_indexes {
                    // Drained cold index that checks points one by one: one batched pass.
                    if first.is_none()
                        && field_index.is_cold()
                        && !reads_posting_list(field_condition)
                    {
                        let mut points = Vec::new();
                        if field_index.filter_into(field_condition, &mut points)? {
                            return Ok(Some(Box::new(points.into_iter())));
                        }
                    }
                    if let Some(points) = field_index.filter(field_condition)? {
                        return Ok(Some(points));
                    }
                }
                Ok(None)
            }
            PrimaryCondition::Ids(ids) => {
                Ok(Some(Box::new(ids.resolved_point_offsets.iter().copied())))
            }
            PrimaryCondition::HasVector(_) => Ok(None),
            PrimaryCondition::Points(resolved) => Ok(Some(Box::new(resolved.points().iter()))),
        }
    }

    /// Estimated number of points the primary clauses of `estimation` yield, which is
    /// how many points get checked against the rest of the filter.
    pub(super) fn count_primary_candidates(
        &self,
        estimation: &CardinalityEstimation,
    ) -> OperationResult<usize> {
        let available = self.available_point_count();
        let candidates = estimation
            .primary_clauses
            .iter()
            .map(|clause| {
                Ok(match clause {
                    PrimaryCondition::Condition(condition) => self
                        .estimate_field_condition(condition, None)?
                        .map_or(available, |estimation| estimation.exp),
                    PrimaryCondition::Ids(ids) => ids.resolved_point_offsets.len(),
                    PrimaryCondition::HasVector(_) => available,
                    PrimaryCondition::Points(resolved) => resolved.len(),
                })
            })
            .sum::<OperationResult<usize>>()?;
        Ok(candidates.min(available))
    }

    /// `materialization`: see [`Self::optimize_filter`].
    pub fn optimized_filter<'q>(
        &'q self,
        filter: &'q Filter,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<OptimizedFilter<'q>> {
        let payload_provider = PayloadProvider::new(self.payload.clone());

        let (optimized_filter, _) = self.optimize_filter(
            filter,
            payload_provider,
            self.available_point_count(),
            deferred_behavior,
            materialization,
        )?;

        Ok(optimized_filter)
    }

    pub(in crate::index) fn condition_cardinality(
        &self,
        condition: &Condition,
        nested_path: Option<&JsonPath>,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<CardinalityEstimation> {
        Ok(match condition {
            Condition::Filter(_) => panic!("Unexpected branching"),
            Condition::Nested(nested) => {
                // propagate complete nested path in case of multiple nested layers
                let full_path = JsonPath::extend_or_new(nested_path, &nested.array_key());
                self.estimate_nested_cardinality(nested.filter(), &full_path)?
            }
            Condition::IsEmpty(IsEmptyCondition { is_empty: field }) => {
                let available_points = self.available_point_count();
                let condition = FieldCondition::new_is_empty(field.key.clone(), true);

                self.estimate_field_condition(&condition, nested_path)?
                    .unwrap_or_else(|| CardinalityEstimation::unknown(available_points))
            }
            Condition::IsNull(IsNullCondition { is_null: field }) => {
                let available_points = self.available_point_count();
                let condition = FieldCondition::new_is_null(field.key.clone(), true);

                self.estimate_field_condition(&condition, nested_path)?
                    .unwrap_or_else(|| CardinalityEstimation::unknown(available_points))
            }
            Condition::HasId(has_id) => {
                let point_ids = has_id.has_id.clone();
                let mut resolved_point_offsets = Vec::with_capacity(point_ids.len());
                self.id_tracker.resolve_external_ids(
                    point_ids.iter().copied(),
                    deferred_behavior,
                    |_, offset| resolved_point_offsets.push(offset),
                )?;
                // Iterate in offset order, not in the hash order of `point_ids`: it keeps
                // the order of equally scored points deterministic, and reads storage
                // sequentially
                resolved_point_offsets.sort_unstable();
                let num_ids = resolved_point_offsets.len();
                CardinalityEstimation {
                    primary_clauses: vec![PrimaryCondition::Ids(ResolvedHasId {
                        point_ids,
                        resolved_point_offsets,
                    })],
                    min: num_ids,
                    exp: num_ids,
                    max: num_ids,
                }
            }
            Condition::HasVector(has_vectors) => {
                if let Some(vector_storage) = self.vector_storages.get(&has_vectors.has_vector) {
                    let vector_storage = vector_storage.borrow();
                    let vectors = vector_storage.available_vector_count();
                    CardinalityEstimation::exact(vectors).with_primary_clause(
                        PrimaryCondition::HasVector(has_vectors.has_vector.clone()),
                    )
                } else {
                    CardinalityEstimation::exact(0)
                }
            }
            Condition::Field(field_condition) => self
                .estimate_field_condition(field_condition, nested_path)?
                .unwrap_or_else(|| CardinalityEstimation::unknown(self.available_point_count())),

            Condition::Slice(slice_condition) => {
                let available_points = self.available_point_count();
                CardinalityEstimation {
                    primary_clauses: vec![],
                    min: 0,
                    exp: available_points / slice_condition.slice.total.get() as usize,
                    max: available_points,
                }
            }

            Condition::CustomIdChecker(cond) => {
                cond.0.estimate_cardinality(self.available_point_count())
            }

            // The original filter's estimate, so searches plan as they would with it
            Condition::ResolvedPoints(resolved) => resolved
                .estimation()
                .with_primary_clause(PrimaryCondition::Points(resolved.clone())),
        })
    }
}

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// `true` if `nested_path` has a per-element index whose element map covers the array.
    fn nested_index_for(&self, nested_path: &JsonPath) -> Option<&F> {
        self.field_indexes.values().flatten().find(|index| {
            index
                .nested_array_key()
                .is_some_and(|key| key.array_key().eq(nested_path))
        })
    }

    /// Estimate a nested filter over the elements of `nested_path` from the per-element
    /// indexes of its fields. Returns `None` when some condition isn't covered by them.
    pub(super) fn estimate_nested_element_cardinality(
        &self,
        filter: &Filter,
        nested_path: &JsonPath,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        // A single condition already converts its own element estimate to points. Element
        // space only matters when several conditions must be intersected on the same element.
        if element_field_conditions_count(filter) < 2 {
            return Ok(None);
        }
        let Some(index) = self.nested_index_for(nested_path) else {
            return Ok(None);
        };
        let Some(element_count) = index.nested_element_count() else {
            return Ok(None);
        };
        let Some(estimation) = self.estimate_element_filter(filter, nested_path, element_count)?
        else {
            return Ok(None);
        };
        index.element_estimation_to_points(estimation)
    }

    /// Like [`estimate_filter`](crate::index::query_estimator::estimate_filter), but
    /// estimates in element space.
    /// Returns `None` if any condition is not served by a per-element index.
    fn estimate_element_filter(
        &self,
        filter: &Filter,
        nested_path: &JsonPath,
        total: usize,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        // An empty `should` matches no element, while `combine_should_estimations` would
        // skip it and let the other clauses select elements.
        if filter.should.as_ref().is_some_and(Vec::is_empty) {
            return Ok(Some(CardinalityEstimation::exact(0)));
        }

        let estimate =
            |condition: &Condition| self.estimate_element_condition(condition, nested_path, total);
        let mut filter_estimations = Vec::new();

        if let Some(conditions) = filter.must.as_deref().filter(|c| !c.is_empty()) {
            let Some(estimations) = collect_element_estimations(conditions, &estimate)? else {
                return Ok(None);
            };
            filter_estimations.push(combine_must_estimations(&estimations, total));
        }
        if let Some(conditions) = filter.should.as_deref().filter(|c| !c.is_empty()) {
            let Some(estimations) = collect_element_estimations(conditions, &estimate)? else {
                return Ok(None);
            };
            filter_estimations.push(combine_should_estimations(&estimations, total));
        }
        if let Some(MinShould {
            conditions,
            min_count,
        }) = &filter.min_should
        {
            let Some(estimations) = collect_element_estimations(conditions, &estimate)? else {
                return Ok(None);
            };
            filter_estimations.push(combine_min_should_estimations(
                &estimations,
                *min_count,
                total,
            ));
        }
        if let Some(conditions) = filter.must_not.as_deref().filter(|c| !c.is_empty()) {
            let Some(estimations) = collect_element_estimations(conditions, &estimate)? else {
                return Ok(None);
            };
            let estimations: Vec<_> = estimations
                .iter()
                .map(|estimation| invert_estimation(estimation, total))
                .collect();
            filter_estimations.push(combine_must_estimations(&estimations, total));
        }

        Ok(Some(combine_must_estimations(&filter_estimations, total)))
    }

    fn estimate_element_condition(
        &self,
        condition: &Condition,
        nested_path: &JsonPath,
        total: usize,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        match condition {
            Condition::Filter(filter) => self.estimate_element_filter(filter, nested_path, total),
            // Deeper nesting has no per-element index of its own.
            Condition::Nested(_) => Ok(None),
            Condition::Field(field_condition) => {
                self.estimate_element_field_condition(field_condition, nested_path)
            }
            Condition::IsEmpty(IsEmptyCondition { is_empty }) => {
                let condition = FieldCondition::new_is_empty(is_empty.key.clone(), true);
                self.estimate_element_field_condition(&condition, nested_path)
            }
            Condition::IsNull(IsNullCondition { is_null }) => {
                let condition = FieldCondition::new_is_null(is_null.key.clone(), true);
                self.estimate_element_field_condition(&condition, nested_path)
            }
            // These never match an element, like in `element_conditions`.
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => Ok(Some(CardinalityEstimation::exact(0))),
        }
    }

    fn estimate_element_field_condition(
        &self,
        condition: &FieldCondition,
        nested_path: &JsonPath,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        let full_path = JsonPath::extend_or_new(Some(nested_path), &condition.key);
        let Some(indexes) = self.field_indexes.get(&full_path) else {
            return Ok(None);
        };
        let full_path_condition = FieldCondition {
            key: full_path,
            ..condition.clone()
        };
        for index in indexes {
            if let Some(estimation) = index.estimate_element_cardinality(&full_path_condition)? {
                return Ok(Some(estimation));
            }
        }
        Ok(None)
    }
}

fn collect_element_estimations<F>(
    conditions: &[Condition],
    estimate: &F,
) -> OperationResult<Option<Vec<CardinalityEstimation>>>
where
    F: Fn(&Condition) -> OperationResult<Option<CardinalityEstimation>>,
{
    let mut estimations = Vec::with_capacity(conditions.len());
    for condition in conditions {
        let Some(estimation) = estimate(condition)? else {
            return Ok(None);
        };
        estimations.push(estimation);
    }
    Ok(Some(estimations))
}

/// Number of field conditions in `filter` that a per-element index can estimate.
fn element_field_conditions_count(filter: &Filter) -> usize {
    let count = |conditions: Option<&Vec<Condition>>| {
        conditions.map_or(0, |conditions| {
            conditions.iter().map(element_condition_count).sum()
        })
    };
    count(filter.must.as_ref())
        + count(filter.should.as_ref())
        + filter.min_should.as_ref().map_or(0, |min_should| {
            min_should
                .conditions
                .iter()
                .map(element_condition_count)
                .sum()
        })
        + count(filter.must_not.as_ref())
}

fn element_condition_count(condition: &Condition) -> usize {
    match condition {
        Condition::Field(_) | Condition::IsEmpty(_) | Condition::IsNull(_) => 1,
        Condition::Filter(filter) => element_field_conditions_count(filter),
        Condition::Nested(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => 0,
    }
}
