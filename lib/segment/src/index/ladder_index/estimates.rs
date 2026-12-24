//! What the payload index expects of the conditions of a filter.

use std::cell::RefCell;

use ahash::AHashMap;

use crate::common::operation_error::OperationResult;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::query_estimator::estimate_filter;
use crate::index::query_optimization::filter_io::FilterIo;
use crate::types::{Condition, FieldCondition, Filter};

/// A payload index, and the points it expects to pass each condition it was asked about.
///
/// An index on storage reads for such an answer, once for every value of a `match`. The conditions of
/// a filter are weighed one by one and in many combinations, and each is asked about once.
pub(super) struct Estimates<'a, P> {
    pub(super) index: &'a P,
    /// Visible points of the segment.
    points: usize,
    /// All points it was built of and got since: those that were deleted too.
    pub(super) slots: usize,
    known: RefCell<AHashMap<Condition, CardinalityEstimation>>,
}

impl<'a, P: PayloadIndexRead> Estimates<'a, P> {
    pub(super) fn new(index: &'a P, points: usize, slots: usize) -> Self {
        Self {
            index,
            points,
            slots,
            known: RefCell::new(AHashMap::new()),
        }
    }

    /// The points expected to pass `filter`.
    pub(super) fn of(&self, filter: &Filter) -> OperationResult<CardinalityEstimation> {
        estimate_filter(
            &|condition: &Condition| self.of_condition(condition),
            filter,
            self.points,
        )
    }

    /// The points expected to pass the condition on a field alone.
    pub(super) fn of_field(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<CardinalityEstimation> {
        self.of_condition(&Condition::Field(condition.clone()))
    }

    fn of_condition(&self, condition: &Condition) -> OperationResult<CardinalityEstimation> {
        if let Some(known) = self.known.borrow().get(condition) {
            return Ok(known.clone());
        }
        let alone = Filter::new_must(condition.clone());
        let estimation = self.index.estimate_cardinality(&alone)?;
        self.known
            .borrow_mut()
            .insert(condition.clone(), estimation.clone());
        Ok(estimation)
    }

    /// Whether a check of `filter` reads an index on storage, or the payload itself there.
    pub(super) fn reads_storage(&self, filter: &Filter) -> OperationResult<bool> {
        if self.index.filter_io(filter, &self.of(filter)?).is_some() {
            return Ok(true);
        }
        // No index of the filter is on storage: this reads nothing
        Ok(self.index.filter_context(filter)?.reads_cold_index())
    }

    /// The points to check by all of `filter` after the shortest of its lists was read: none if that
    /// list is the answer.
    pub(super) fn left_to_check(&self, filter: &Filter) -> OperationResult<usize> {
        let estimation = self.of(filter)?;
        Ok(match self.index.filter_io(filter, &estimation) {
            Some(FilterIo {
                prepare_reads: _,
                reads_per_check: _,
                index_checks,
            }) => index_checks,
            None => self.index.materialization_cost(&estimation)?,
        })
    }
}
