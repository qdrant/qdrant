use std::borrow::Cow;

use common::types::{DeferredBehavior, PointOffsetType};

use super::StructPayloadIndexReadView;
use super::materialization::{MaterializationHint, reads_posting_list};
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::{
    CardinalityEstimation, FieldIndexRead, PrimaryClause, PrimaryCondition, ResolvedHasId,
};
use crate::index::query_estimator::merged_should_primary_clauses_cover;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::query_optimization::payload_provider::PayloadProvider;
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::types::{Condition, FieldCondition, Filter, IsEmptyCondition, IsNullCondition};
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
        // rewrite condition with fullpath to enable cardinality estimation
        let condition = match nested_path {
            None => Cow::Borrowed(condition),
            Some(nested_path) => Cow::Owned(FieldCondition {
                key: nested_path.extend(&condition.key),
                ..condition.clone()
            }),
        };
        let Some(indexes) = self.field_indexes.get(&condition.key) else {
            return Ok(None);
        };
        indexes
            .iter()
            .find_map(|index| index.estimate_cardinality(&condition).transpose())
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
    pub(super) fn count_primary_candidates(&self, estimation: &CardinalityEstimation) -> usize {
        let available = self.available_point_count();
        let candidates = estimation
            .primary_clauses
            .iter()
            .map(|PrimaryClause { condition, exp }| match condition {
                PrimaryCondition::Condition(_)
                | PrimaryCondition::Ids(_)
                | PrimaryCondition::Points(_) => *exp,
                // Not read through an index, see `query_field`: every point is a candidate
                PrimaryCondition::HasVector(_) => available,
            })
            .fold(0usize, usize::saturating_add);
        candidates.min(available)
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
                    primary_clauses: vec![],
                    min: num_ids,
                    exp: num_ids,
                    max: num_ids,
                }
                .with_primary_clause(PrimaryCondition::Ids(ResolvedHasId {
                    point_ids,
                    resolved_point_offsets,
                }))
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
            Condition::ResolvedPoints(resolved) => {
                let mut estimation = resolved.estimation();
                // The points themselves are known: they are the candidates
                estimation.primary_clauses.push(PrimaryClause {
                    condition: PrimaryCondition::Points(resolved.clone()),
                    exp: resolved.len(),
                });
                estimation
            }
        })
    }

    /// Whether the primary clauses of `estimation` yield exactly the points matching `filter`, so
    /// that no candidate needs checking against it.
    ///
    /// Primary clauses only come from positive conditions, so they never cover a `must_not`
    /// condition, even one equal to a primary clause. E.g. a proxy segment reads `HasId` of its
    /// deleted points as `must: HasId(ids), must_not: HasId(ids)`.
    ///
    /// With `min_count > 1`, the primary clauses of `min_should` are the smallest condition of each
    /// combination: candidates, not the matching points. E.g. `min_should: [A, B, A], min_count: 2`
    /// makes both A and B primary, but means A.
    ///
    /// The primary clauses come from one group only (`must`, `should` or `min_should`), but a
    /// condition of another group is still primary if it equals one of them. E.g.
    /// `should: [A, B], min_should: [A]` can take `[A, B]` from `should`, which also makes the
    /// `min_should` condition primary, but means A.
    ///
    /// A `Nested` condition counts as primary when a per-element index yields exactly its
    /// points, see [`Self::nested_matches_primary_clause`].
    pub(super) fn primary_clauses_match_filter(
        &self,
        filter: &Filter,
        estimation: &CardinalityEstimation,
    ) -> OperationResult<bool> {
        let positive_groups = [
            filter.must.as_deref(),
            filter.should.as_deref(),
            filter
                .min_should
                .as_ref()
                .map(|min_should| min_should.conditions.as_slice()),
        ]
        .into_iter()
        .flatten()
        .filter(|conditions| !conditions.is_empty())
        .count();
        let groups_match = positive_groups <= 1
            && filter
                .must_not
                .as_ref()
                .is_none_or(|conditions| conditions.is_empty())
            && filter
                .min_should
                .as_ref()
                .is_none_or(|min_should| min_should.min_count <= 1);
        if !groups_match {
            return Ok(false);
        }
        let disjunctive_conditions = filter
            .should
            .as_deref()
            .filter(|conditions| !conditions.is_empty())
            .or_else(|| {
                filter
                    .min_should
                    .as_ref()
                    .filter(|min_should| {
                        min_should.min_count == 1 && !min_should.conditions.is_empty()
                    })
                    .map(|min_should| min_should.conditions.as_slice())
            });
        let mut uncovered = Vec::new();
        for condition in filter.iter_conditions() {
            let is_primary = match condition {
                Condition::Nested(nested) => {
                    self.nested_matches_primary_clause(nested, estimation)?
                }
                Condition::Field(_)
                | Condition::IsEmpty(_)
                | Condition::IsNull(_)
                | Condition::HasId(_)
                | Condition::HasVector(_)
                | Condition::Slice(_)
                | Condition::Filter(_)
                | Condition::CustomIdChecker(_)
                | Condition::ResolvedPoints(_) => estimation.is_primary(condition),
            };
            if !is_primary {
                if disjunctive_conditions.is_some() {
                    uncovered.push(condition);
                } else {
                    return Ok(false);
                }
            }
        }
        if uncovered.is_empty() {
            return Ok(true);
        }
        Ok(disjunctive_conditions.is_some_and(|conditions| {
            merged_should_primary_clauses_cover(conditions, &uncovered, estimation)
        }))
    }
}
