//! `Nested` filter conditions answered from per-element indexes, without reading payload.
//!
//! A nested filter is evaluated per element of the array: an element matches if it
//! matches the filter, a point matches if any of its elements does. When every condition
//! of the filter is served by a per-element index of the array, the filter is evaluated
//! with those indexes. Otherwise the caller falls back to checking each element in the
//! payload.
//!
//! Every per-element index has its own element offsets, but all of them agree on the
//! elements of a point and their order, see
//! [`ElementMapRead`](crate::index::field_index::nested_index::ElementMapRead). So the filter is
//! an [`OptimizedFilter`] over the element offsets of one of them, the input map, see
//! [`ElementConditionChecker`].

use std::borrow::Cow;

use common::condition_checker::{
    CheckItem, ConditionChecker, ConstantConditionChecker, Rest, Select, default_check_batched,
};
use common::types::PointOffsetType;

use super::StructPayloadIndexReadView;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::id_tracker::IdTrackerRead;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::nested_index::{ElementConditionChecker, ElementMapRead};
use crate::index::field_index::{
    CardinalityEstimation, FieldIndexRead, PrimaryClause, PrimaryCondition,
};
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::types::{
    Condition, FieldCondition, Filter, IsEmptyCondition, IsNullCondition, MinShould,
    NestedCondition,
};
use crate::vector_storage::VectorStorageRead;

/// Matches a point if any of its elements matches the nested filter.
struct NestedElementChecker<'a> {
    /// Map of the offsets `filter` takes, see [`ElementConditionChecker::with_input_map`]
    input_map: &'a dyn ElementMapRead,
    filter: OptimizedFilter<'a>,
}

impl ConditionChecker for NestedElementChecker<'_> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        for input_element in self.input_map.point_elements(point_id) {
            if self.filter.check(input_element)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn check_batched<K: CheckItem>(
        &self,
        items: &mut [K],
        select: Select,
        rest: Rest,
    ) -> OperationResult<usize> {
        default_check_batched(items, select, rest, |point_id| self.check(point_id))
    }
}

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// Checker of a `Nested` condition from the per-element indexes of its array.
    ///
    /// `None` if some part of the nested filter is not served by them; the caller then
    /// checks the payload, see the [module docs](self).
    pub(crate) fn nested_element_checker<'b>(
        &'b self,
        nested: &NestedCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'b>>> {
        let array_key = nested.array_key();
        let mut input_map = None;
        let Some(filter) = self.element_filter(&array_key, nested.filter(), &mut input_map)? else {
            return Ok(None);
        };
        // Without field conditions there is no index to list the elements of a point
        let Some(input_map) = input_map else {
            return Ok(None);
        };
        Ok(Some(ConditionCheckerEnum::Dyn(Box::new(
            NestedElementChecker { input_map, filter },
        ))))
    }

    /// Whether the primary clauses of `estimation` yield exactly the points matching `nested`.
    ///
    /// That holds when the nested filter is a single positive field condition, and the index
    /// that estimated it, which also serves its primary clause, is a per-element index of the
    /// array: its posting list holds the elements matching the condition, and a point matches
    /// the nested filter iff one of its elements does. A regular index of the same path
    /// flattens the values of all elements, which only coincides for some conditions, so it
    /// doesn't count.
    pub(super) fn nested_matches_primary_clause(
        &self,
        nested: &NestedCondition,
        estimation: &CardinalityEstimation,
    ) -> OperationResult<bool> {
        let Filter {
            should,
            min_should,
            must,
            must_not,
        } = nested.filter();
        if min_should.is_some() || must_not.as_ref().is_some_and(|c| !c.is_empty()) {
            return Ok(false);
        }
        let ((Some([condition]), None) | (None, Some([condition]))) =
            (must.as_deref(), should.as_deref())
        else {
            return Ok(false);
        };
        let field_condition = match condition {
            Condition::Field(field_condition) => field_condition,
            Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::Nested(_)
            | Condition::Filter(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => return Ok(false),
        };
        // No index counts the values of an element, see `element_field_checker`
        if field_condition.values_count.is_some() {
            return Ok(false);
        }

        let array_key = nested.array_key();
        let full_condition = FieldCondition {
            key: array_key.extend(&field_condition.key),
            ..field_condition.clone()
        };
        let is_clause = estimation.primary_clauses.iter().any(
            |PrimaryClause {
                 condition: clause,
                 exp: _,
             }| match clause {
                PrimaryCondition::Condition(clause) => clause.as_ref() == &full_condition,
                PrimaryCondition::Ids(_)
                | PrimaryCondition::HasVector(_)
                | PrimaryCondition::Points(_) => false,
            },
        );
        if !is_clause {
            return Ok(false);
        }

        let Some(indexes) = self.field_indexes.get(&full_condition.key) else {
            return Ok(false);
        };
        // The first index serving the condition estimated it, see `estimate_field_condition`,
        // and also reads its points, see `query_field`
        for index in indexes {
            if index
                .element_condition_checker(&array_key, &full_condition)?
                .is_some()
            {
                return Ok(true);
            }
            if index.estimate_cardinality(&full_condition)?.is_some() {
                return Ok(false);
            }
        }
        Ok(false)
    }

    /// `filter` over element offsets of `input_map`, which is set to the map of the first
    /// field condition. `None` if any condition of `filter` is not covered.
    fn element_filter<'b>(
        &'b self,
        array_key: &JsonPath,
        filter: &Filter,
        input_map: &mut Option<&'b dyn ElementMapRead>,
    ) -> OperationResult<Option<OptimizedFilter<'b>>> {
        let Filter {
            should,
            min_should,
            must,
            must_not,
        } = filter;
        let (min_should, min_should_count) = match min_should {
            Some(MinShould {
                conditions,
                min_count,
            }) => (conditions.as_slice(), *min_count),
            None => (&[][..], 0),
        };

        let mut convert = |conditions: Option<&[Condition]>| {
            self.element_conditions(array_key, conditions.unwrap_or_default(), input_map)
        };
        let Some(mut should) = convert(should.as_deref())? else {
            return Ok(None);
        };
        // An empty `should` matches no element, while `OptimizedFilter` skips it
        if should.is_empty() && filter.should.is_some() {
            should.push(ConditionCheckerEnum::Constant(
                ConstantConditionChecker::MATCH_NONE,
            ));
        }
        let Some(min_should) = convert(Some(min_should))? else {
            return Ok(None);
        };
        let Some(must) = convert(must.as_deref())? else {
            return Ok(None);
        };
        let Some(must_not) = convert(must_not.as_deref())? else {
            return Ok(None);
        };

        Ok(Some(OptimizedFilter::new(
            should,
            min_should,
            min_should_count,
            must,
            must_not,
        )))
    }

    /// `Some` with all `conditions` converted, `None` if any of them is not covered.
    fn element_conditions<'b>(
        &'b self,
        array_key: &JsonPath,
        conditions: &[Condition],
        input_map: &mut Option<&'b dyn ElementMapRead>,
    ) -> OperationResult<Option<Vec<ConditionCheckerEnum<'b>>>> {
        let mut converted = Vec::with_capacity(conditions.len());
        for condition in conditions {
            let field_condition = match condition {
                Condition::Field(condition) => Cow::Borrowed(condition),
                Condition::IsEmpty(IsEmptyCondition { is_empty }) => {
                    Cow::Owned(FieldCondition::new_is_empty(is_empty.key.clone(), true))
                }
                Condition::IsNull(IsNullCondition { is_null }) => {
                    Cow::Owned(FieldCondition::new_is_null(is_null.key.clone(), true))
                }
                Condition::Filter(filter) => {
                    let Some(filter) = self.element_filter(array_key, filter, input_map)? else {
                        return Ok(None);
                    };
                    converted.push(ConditionCheckerEnum::Filter(filter));
                    continue;
                }
                // Never match an element: the payload check of a nested filter has no ids
                // or vectors to check them against
                Condition::HasId(_)
                | Condition::HasVector(_)
                | Condition::Slice(_)
                | Condition::CustomIdChecker(_)
                | Condition::ResolvedPoints(_) => {
                    converted.push(ConditionCheckerEnum::Constant(
                        ConstantConditionChecker::MATCH_NONE,
                    ));
                    continue;
                }
                // Deeper nesting has no per-element index
                Condition::Nested(_) => return Ok(None),
            };
            let Some(checker) = self.element_field_checker(array_key, &field_condition)? else {
                return Ok(None);
            };
            let input_map = *input_map.get_or_insert(checker.own_map());
            converted.push(ConditionCheckerEnum::Dyn(Box::new(
                checker.with_input_map(input_map),
            )));
        }
        Ok(Some(converted))
    }

    fn element_field_checker<'b>(
        &'b self,
        array_key: &JsonPath,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ElementConditionChecker<'b>>> {
        let FieldCondition {
            key,
            r#match: _,
            range: _,
            geo_radius: _,
            geo_bounding_box: _,
            geo_polygon: _,
            values_count,
            is_empty: _,
            is_null: _,
        } = condition;

        // No index counts values: it would also have to match elements without values
        if values_count.is_some() {
            return Ok(None);
        }

        let full_key = array_key.extend(key);
        let Some(indexes) = self.field_indexes.get(&full_key) else {
            return Ok(None);
        };
        let full_condition = FieldCondition {
            key: full_key,
            ..condition.clone()
        };
        for index in indexes {
            if let Some(checker) = index.element_condition_checker(array_key, &full_condition)? {
                return Ok(Some(checker));
            }
        }
        Ok(None)
    }

    /// Zero-IO counterpart of [`Self::nested_element_checker`]: whether lazy checks of
    /// `nested` hit cold on-disk storage (either via a cold per-element index or via
    /// payload fallback when per-element indexes do not cover the nested filter).
    pub(super) fn nested_lazy_checks_hit_disk(&self, nested: &NestedCondition) -> bool {
        let array_key = nested.array_key();
        if let Some(ElementCoverage {
            has_input_map: true,
            cold_index,
        }) = self.nested_element_coverage(&array_key, nested.filter())
        {
            // Per-element checkers never materialize postings up front, so any cold
            // per-element index reads disk during lazy checks.
            return cold_index;
        }

        // Falls back to `PayloadConditionChecker` over the point's payload.
        if self.payload.borrow().is_cold() {
            return true;
        }
        self.nested_payload_fallback_hits_cold_index(&array_key, nested.filter())
    }

    /// Mirror of [`Self::element_filter`] using pure metadata checks.
    /// Returns `None` if any condition is not covered by per-element indexes.
    fn nested_element_coverage(
        &self,
        array_key: &JsonPath,
        filter: &Filter,
    ) -> Option<ElementCoverage> {
        let mut coverage = ElementCoverage::default();
        for condition in filter.iter_conditions() {
            let field_condition = match condition {
                Condition::Field(condition) => Cow::Borrowed(condition),
                Condition::IsEmpty(IsEmptyCondition { is_empty }) => {
                    Cow::Owned(FieldCondition::new_is_empty(is_empty.key.clone(), true))
                }
                Condition::IsNull(IsNullCondition { is_null }) => {
                    Cow::Owned(FieldCondition::new_is_null(is_null.key.clone(), true))
                }
                Condition::Filter(sub_filter) => {
                    let sub = self.nested_element_coverage(array_key, sub_filter)?;
                    coverage.has_input_map |= sub.has_input_map;
                    coverage.cold_index |= sub.cold_index;
                    continue;
                }
                Condition::HasId(_)
                | Condition::HasVector(_)
                | Condition::Slice(_)
                | Condition::CustomIdChecker(_)
                | Condition::ResolvedPoints(_) => continue,
                Condition::Nested(_) => return None,
            };

            if field_condition.values_count.is_some() {
                return None;
            }
            let full_key = array_key.extend(&field_condition.key);
            let indexes = self.field_indexes.get(&full_key)?;
            let matched = indexes
                .iter()
                .find(|index| index.supports_element_condition(array_key, &field_condition))?;
            coverage.has_input_map = true;
            coverage.cold_index |= matched.is_cold();
        }
        Some(coverage)
    }

    /// Whether a nested payload fallback invokes a cold index's `special_check_condition`
    /// (e.g. a cold flattened full-text index whose vocabulary lives on disk).
    fn nested_payload_fallback_hits_cold_index(
        &self,
        nested_path: &JsonPath,
        filter: &Filter,
    ) -> bool {
        filter.iter_conditions().any(|condition| match condition {
            Condition::Field(field_condition) => {
                let full_key = nested_path.extend(&field_condition.key);
                self.field_indexes
                    .get(&full_key)
                    .and_then(|indexes| {
                        indexes
                            .iter()
                            .find(|index| index.supports_special_check(field_condition))
                    })
                    .is_some_and(FieldIndexRead::is_cold)
            }
            Condition::Filter(sub_filter) => {
                self.nested_payload_fallback_hits_cold_index(nested_path, sub_filter)
            }
            Condition::Nested(inner) => {
                let deeper_path = nested_path.extend(&inner.array_key());
                self.nested_payload_fallback_hits_cold_index(&deeper_path, inner.filter())
            }
            Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => false,
        })
    }
}

#[derive(Default)]
struct ElementCoverage {
    has_input_map: bool,
    cold_index: bool,
}
