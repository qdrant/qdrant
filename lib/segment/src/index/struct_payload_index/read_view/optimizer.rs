use std::cmp::Reverse;
use std::sync::Arc;

use common::types::DeferredBehavior;
use itertools::Itertools;

use super::StructPayloadIndexReadView;
use super::materialization::{
    ConvertedCondition, MaterializationHint, PostingMerge, merge_postings, reads_posting_list,
};
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::{CardinalityEstimation, FieldIndexRead};
use crate::index::query_estimator::{
    combine_min_should_estimations, combine_must_estimations, combine_should_estimations,
    invert_estimation,
};
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::query_optimization::payload_provider::PayloadProvider;
use crate::index::query_optimization::point_set::{PointSet, PointSetBuilder, PointSetContext};
use crate::payload_storage::PayloadStorageRead;
use crate::types::{Condition, FieldCondition, Filter, MinShould};
use crate::vector_storage::VectorStorageRead;

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// Converts user-provided filtering condition into optimized representation
    ///
    /// Optimizations:
    ///
    /// * Convert each condition into a checker function
    /// * Use column index, avoid reading Payload, if possible
    /// * Re-order operations using estimated cardinalities
    ///
    /// ToDo: Add optimizations between clauses
    ///
    /// # Arguments
    ///
    /// * `filter` - original filter
    /// * `payload_provider` - provides the payload storage
    /// * `total` - total number of points in segment (used for cardinality estimation)
    /// * `materialization` - how many points the caller will check against the result,
    ///   and which primary clauses produce them, if known. A field condition whose posting
    ///   list is small relative to the number of checks is read up front instead of being
    ///   checked through its index point by point; the posting lists of one clause are
    ///   merged into a single [`PointSet`].
    ///
    /// # Result
    ///
    /// Optimized query + Cardinality estimation
    pub fn optimize_filter<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        filter: &'b Filter,
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<(OptimizedFilter<'b>, CardinalityEstimation)> {
        let Filter {
            should,
            min_should,
            must,
            must_not,
        } = filter;

        let (should, should_estimation) = self.optimize_should(
            should.as_deref().unwrap_or(&[]),
            payload_provider.clone(),
            total,
            deferred_behavior,
            materialization,
        )?;

        let (min_should, min_should_count) = match min_should.as_ref() {
            Some(MinShould {
                conditions,
                min_count,
            }) => (conditions.as_slice(), *min_count),
            None => (&[][..], 0),
        };
        let (min_should, min_should_estimation) = self.optimize_min_should(
            min_should,
            min_should_count,
            payload_provider.clone(),
            total,
            deferred_behavior,
            materialization,
        )?;

        let (must, must_estimation) = self.optimize_must(
            must.as_deref().unwrap_or(&[]),
            payload_provider.clone(),
            total,
            deferred_behavior,
            materialization,
        )?;

        let (must_not, must_not_estimation) = self.optimize_must_not(
            must_not.as_deref().unwrap_or(&[]),
            payload_provider,
            total,
            deferred_behavior,
            materialization,
        )?;

        let optimized_filter =
            OptimizedFilter::new(should, min_should, min_should_count, must, must_not)
                .ordered_by_estimations(
                    &should_estimation,
                    &min_should_estimation,
                    &must_estimation,
                    &must_not_estimation,
                    total,
                );
        let filter_estimations = vec![
            should_estimation,
            min_should_estimation,
            must_estimation,
            must_not_estimation,
        ];

        Ok((
            optimized_filter,
            combine_must_estimations(filter_estimations, total),
        ))
    }

    /// Convert each condition into a checker. Posting lists read up front (see
    /// [`MaterializationHint`]) become one [`PointSet`] each, not merged.
    pub fn convert_conditions<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        conditions: &'b [Condition],
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<Vec<(ConditionCheckerEnum<'b>, CardinalityEstimation)>> {
        let context =
            materialization.map(|hint| hint.point_set_context(self.id_tracker.total_point_count()));
        Ok(self
            .convert_conditions_with_postings(
                conditions,
                payload_provider,
                total,
                deferred_behavior,
                materialization,
            )?
            .into_iter()
            .map(|(converted, estimation)| {
                let checker = match converted {
                    ConvertedCondition::Checker(checker) => checker,
                    ConvertedCondition::Posting(posting) => {
                        // A posting is only read when there is a hint, so a context too.
                        let context = context.expect("posting read without a hint");
                        ConditionCheckerEnum::Points(Arc::new(PointSet::union_sets(
                            vec![posting],
                            context,
                        )))
                    }
                };
                (checker, estimation)
            })
            .collect())
    }

    /// Convert each condition into a checker, or read its posting list up front when that
    /// is cheaper than checking it point by point; the caller merges the posting lists.
    fn convert_conditions_with_postings<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        conditions: &'b [Condition],
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<Vec<(ConvertedCondition<'b>, CardinalityEstimation)>> {
        conditions
            .iter()
            .map(|condition| match condition {
                Condition::Filter(filter) => {
                    let (optimized_filter, estimation) = self.optimize_filter(
                        filter,
                        payload_provider.clone(),
                        total,
                        deferred_behavior,
                        materialization,
                    )?;
                    Ok((
                        ConvertedCondition::Checker(ConditionCheckerEnum::Filter(optimized_filter)),
                        estimation,
                    ))
                }
                Condition::Field(_)
                | Condition::IsEmpty(_)
                | Condition::IsNull(_)
                | Condition::HasId(_)
                | Condition::HasVector(_)
                | Condition::Slice(_)
                | Condition::Nested(_)
                | Condition::CustomIdChecker(_)
                | Condition::ResolvedPoints(_) => {
                    let estimation =
                        self.condition_cardinality(condition, None, deferred_behavior)?;
                    if let Some(hint) = materialization
                        && let Condition::Field(field_condition) = condition
                        && let Some(posting) = self.read_posting(
                            field_condition,
                            hint.is_primary(condition),
                            &estimation,
                            hint,
                        )?
                    {
                        return Ok((ConvertedCondition::Posting(posting), estimation));
                    }
                    let condition_checker = self.condition_converter(
                        condition,
                        payload_provider.clone(),
                        deferred_behavior,
                    )?;
                    Ok((ConvertedCondition::Checker(condition_checker), estimation))
                }
            })
            .collect()
    }

    fn optimize_should<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        conditions: &'b [Condition],
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<(Vec<ConditionCheckerEnum<'b>>, CardinalityEstimation)> {
        if conditions.is_empty() {
            // Empty `should` => match every point.
            return Ok((Vec::new(), CardinalityEstimation::exact(total)));
        }

        let mut converted = self.convert_conditions_with_postings(
            conditions,
            payload_provider,
            total,
            deferred_behavior,
            materialization,
        )?;
        // More probable conditions first
        converted.sort_by_key(|(_, estimation)| Reverse(estimation.exp));
        let (conditions, estimations): (Vec<_>, Vec<_>) = converted.into_iter().unzip();
        let conditions = merge_postings(
            conditions,
            PostingMerge::Union,
            self.point_set_context(materialization),
        );

        Ok((conditions, combine_should_estimations(estimations, total)))
    }

    fn optimize_min_should<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        conditions: &'b [Condition],
        min_count: usize,
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<(Vec<ConditionCheckerEnum<'b>>, CardinalityEstimation)> {
        // "At least `min_count` of" needs a count per point, so posting lists read up
        // front stay one set each instead of being merged.
        let mut converted = self.convert_conditions(
            conditions,
            payload_provider,
            total,
            deferred_behavior,
            materialization,
        )?;
        // More probable conditions first if min_count < number of conditions
        if min_count < conditions.len() / 2 {
            converted.sort_by_key(|(_, estimation)| Reverse(estimation.exp));
        } else {
            // Less probable conditions first
            converted.sort_by_key(|(_, estimation)| estimation.exp);
        }
        let (conditions, estimations): (Vec<_>, Vec<_>) = converted.into_iter().unzip();

        Ok((
            conditions,
            combine_min_should_estimations(&estimations, min_count, total),
        ))
    }

    fn optimize_must<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        conditions: &'b [Condition],
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<(Vec<ConditionCheckerEnum<'b>>, CardinalityEstimation)> {
        let mut converted = self.convert_conditions_with_postings(
            conditions,
            payload_provider,
            total,
            deferred_behavior,
            materialization,
        )?;
        // Less probable conditions first
        converted.sort_by_key(|(_, estimation)| estimation.exp);
        let (conditions, estimations): (Vec<_>, Vec<_>) = converted.into_iter().unzip();
        let conditions = merge_postings(
            conditions,
            PostingMerge::Intersection,
            self.point_set_context(materialization),
        );

        Ok((conditions, combine_must_estimations(estimations, total)))
    }

    fn optimize_must_not<'b, S: PayloadStorageRead + 'b>(
        &'b self,
        conditions: &'b [Condition],
        payload_provider: PayloadProvider<S>,
        total: usize,
        deferred_behavior: DeferredBehavior,
        materialization: Option<MaterializationHint<'_>>,
    ) -> OperationResult<(Vec<ConditionCheckerEnum<'b>>, CardinalityEstimation)> {
        let mut converted = self.convert_conditions_with_postings(
            conditions,
            payload_provider,
            total,
            deferred_behavior,
            materialization,
        )?;
        // More probable conditions first: a point is rejected by the first one it matches
        converted.sort_by_key(|(_, estimation)| Reverse(estimation.exp));
        let (conditions, estimations): (Vec<_>, Vec<_>) = converted.into_iter().unzip();
        // None of the conditions may match: one set of the points matching any of them.
        let conditions = merge_postings(
            conditions,
            PostingMerge::Union,
            self.point_set_context(materialization),
        );

        Ok((
            conditions,
            combine_must_estimations(
                estimations
                    .into_iter()
                    .map(|estimation| invert_estimation(&estimation, total))
                    .collect_vec(),
                total,
            ),
        ))
    }

    fn point_set_context(
        &self,
        materialization: Option<MaterializationHint<'_>>,
    ) -> Option<PointSetContext> {
        materialization.map(|hint| hint.point_set_context(self.id_tracker.total_point_count()))
    }

    /// Read the posting list of `condition`, if that is cheaper than checking the
    /// expected points through the index one by one
    /// (see [`ExpectedChecks::reads_posting`]).
    ///
    /// [`ExpectedChecks::reads_posting`]: crate::index::query_optimization::expected_checks::ExpectedChecks::reads_posting
    fn read_posting(
        &self,
        condition: &FieldCondition,
        is_primary: bool,
        estimation: &CardinalityEstimation,
        hint: MaterializationHint<'_>,
    ) -> OperationResult<Option<PointSet>> {
        let expected_checks = hint.expected_checks;
        if !reads_posting_list(condition) {
            return Ok(None);
        }
        let Some(indexes) = self.field_indexes.get(&condition.key) else {
            return Ok(None);
        };
        for index in indexes {
            // In RAM, checking a primary's own candidates costs less than reading its posting again
            if is_primary && !index.is_cold() {
                continue;
            }
            if !expected_checks.reads_posting(estimation.exp, index.is_cold()) {
                continue;
            }
            let context = hint.point_set_context(self.id_tracker.total_point_count());
            // Pushed straight into the set: an index that reads its postings in a callback
            // doesn't collect them for an iterator first.
            let mut builder = PointSetBuilder::for_posting(estimation.exp, context);
            if index.filter_into(condition, &mut builder)? {
                return Ok(Some(builder.build()));
            }
        }
        Ok(None)
    }

    /// Zero-IO predicate mirroring `filter_context_for_serial_checks`: whether lazy
    /// point-by-point evaluation of `filter` would read cold on-disk storage.
    pub(super) fn filter_lazy_checks_hit_disk(&self, filter: &Filter) -> bool {
        filter
            .iter_conditions()
            .any(|condition| self.condition_lazy_checks_hit_disk(condition))
    }

    fn condition_lazy_checks_hit_disk(&self, condition: &Condition) -> bool {
        match condition {
            Condition::Filter(sub_filter) => self.filter_lazy_checks_hit_disk(sub_filter),
            Condition::Field(field_condition) => {
                self.field_condition_lazy_checks_hit_disk(field_condition)
            }
            Condition::IsEmpty(is_empty) => {
                let key = &is_empty.is_empty.key;
                let cond = FieldCondition::new_is_empty(key.clone(), true);
                self.field_checker_hits_disk(key, &cond)
            }
            Condition::IsNull(is_null) => {
                let key = &is_null.is_null.key;
                let cond = FieldCondition::new_is_null(key.clone(), true);
                self.field_checker_hits_disk(key, &cond)
            }
            Condition::Nested(nested) => self.nested_lazy_checks_hit_disk(nested),
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => false,
        }
    }

    /// Mirrors `read_posting` (with `ExpectedChecks::Serial`) followed by
    /// `field_condition_checker` without materializing postings or opening cold files.
    fn field_condition_lazy_checks_hit_disk(&self, condition: &FieldCondition) -> bool {
        if reads_posting_list(condition)
            && self
                .field_indexes
                .get(&condition.key)
                .is_some_and(|indexes| {
                    indexes
                        .iter()
                        .any(|index| index.is_cold() && index.supports_posting_filter(condition))
                })
        {
            // Serial filter context materializes this cold posting list into an in-RAM
            // `PointSet` up front, so lazy checks are bit tests in memory.
            return false;
        }
        self.field_checker_hits_disk(&condition.key, condition)
    }

    /// Mirrors `field_condition_checker`: first index that can check `condition` decides
    /// coldness; otherwise checks fall back to payload storage.
    fn field_checker_hits_disk(
        &self,
        key: &crate::json_path::JsonPath,
        condition: &FieldCondition,
    ) -> bool {
        if let Some(indexes) = self.field_indexes.get(key)
            && let Some(index) = indexes
                .iter()
                .find(|index| index.supports_condition_checker(condition))
        {
            return index.is_cold();
        }
        if self.payload.borrow().is_cold() {
            return true;
        }
        // Even with in-RAM payload, `check_field_condition` invokes `special_check_condition`
        // on the first supporting index (e.g. a cold full-text index).
        self.field_indexes
            .get(key)
            .and_then(|indexes| {
                indexes
                    .iter()
                    .find(|index| index.supports_special_check(condition))
            })
            .is_some_and(FieldIndexRead::is_cold)
    }
}
