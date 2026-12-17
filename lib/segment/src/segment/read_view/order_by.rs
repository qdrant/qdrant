use std::sync::atomic::AtomicBool;

use common::condition_checker::ConditionChecker;
use common::iterator_ext::{FallibleIteratorExt, IteratorExt};
use common::types::{DeferredBehavior, PointOffsetType};
use itertools::{Either, Itertools};

use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::order_by::{Direction, OrderBy, OrderValue};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::field_index::numeric_index::NumericFieldIndexRead;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::stream_matches::{StreamLimit, StreamMatches};
use crate::segment::read_view::{FilteredReadPlan, SegmentReadView};
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{Filter, PointIdType};

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    pub fn filtered_read_by_index_ordered(
        &self,
        order_by: &OrderBy,
        limit: Option<usize>,
        condition: &Filter,
        cardinality_estimation: &CardinalityEstimation,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<(OrderValue, PointIdType)>> {
        let numeric_index = self
            .payload_index
            .numeric_index_for(&order_by.key)
            .ok_or_else(|| OperationError::MissingRangeIndexForOrderBy {
                key: order_by.key.to_string(),
            })?;

        let start_from = order_by.start_from();

        let internal_ids = self.payload_index.iter_filtered_points(
            condition,
            cardinality_estimation,
            is_stopped,
            deferred_behavior,
        )?;

        let mut points = Vec::new();
        self.id_tracker
            .external_ids_batch(internal_ids, |internal_id, external_id| {
                points.push((external_id, internal_id));
            })?;
        check_process_stopped(is_stopped)?;

        let page_order = |a: &(OrderValue, PointIdType), b: &_| match order_by.direction() {
            Direction::Asc => a.cmp(b),
            Direction::Desc => b.cmp(a),
        };
        // Repeat a point for as many distinct values as it has.
        let list_page = |values_ids: &mut Vec<_>| {
            values_ids.sort_unstable_by(page_order);
            values_ids.dedup();
            values_ids.truncate(limit.unwrap_or(usize::MAX));
        };
        let mut values_ids = Vec::new();
        let on_value = |external_id, value| {
            let starts_from = match order_by.direction() {
                Direction::Asc => value >= start_from,
                Direction::Desc => value <= start_from,
            };
            if starts_from {
                values_ids.push((value, external_id));
                if let Some(limit) = limit
                    && values_ids.len() >= limit.max(1).saturating_mul(2)
                {
                    list_page(&mut values_ids);
                }
            }
        };
        numeric_index.for_each_ordering_value(points.into_iter(), is_stopped, on_value)?;
        list_page(&mut values_ids);
        Ok(values_ids)
    }

    pub fn filtered_read_by_value_stream(
        &self,
        order_by: &OrderBy,
        limit: Option<usize>,
        // With the checks the planner expects the stream to make
        filter: Option<(&Filter, usize)>,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<(OrderValue, PointIdType)>> {
        let numeric_index = self
            .payload_index
            .numeric_index_for(&order_by.key)
            .ok_or_else(|| OperationError::MissingRangeIndexForOrderBy {
                key: order_by.key.to_string(),
            })?;

        let range_iter = numeric_index
            .stream_range(&order_by.as_range())?
            // We can't early-stop the iterator for deferred points because the items are sorted
            // lexicographically by type `(T, internalID)`.
            .filter_ok(|&(_, internal_id)| {
                deferred_behavior.with_deferred_points()
                    || internal_id < self.deferred_internal_id().unwrap_or(PointOffsetType::MAX)
            });

        let directed_range_iter = match order_by.direction() {
            Direction::Asc => Either::Left(range_iter),
            Direction::Desc => Either::Right(range_iter.rev()),
        };

        let Some((filter, expected_checks)) = filter else {
            return self.collect_page(directed_range_iter, limit, is_stopped);
        };
        let filter_context = self.payload_index.filter_context(filter)?;
        if filter_context.reads_cold_index() {
            let stream_limit = limit.map(|limit| StreamLimit {
                limit,
                expected_checks,
            });
            return directed_range_iter.process_results(|values| {
                let matches = StreamMatches::new(
                    &filter_context,
                    values.stop_if(is_stopped),
                    stream_limit,
                    None,
                );
                self.collect_page(matches, limit, is_stopped)
            })?;
        }
        let matches = directed_range_iter
            .try_filter_ok(|(_, internal_id)| filter_context.check(*internal_id));
        self.collect_page(matches, limit, is_stopped)
    }

    fn collect_page(
        &self,
        values: impl Iterator<Item = OperationResult<(OrderValue, PointOffsetType)>>,
        limit: Option<usize>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<(OrderValue, PointIdType)>> {
        values.stop_if(is_stopped).process_results(|it| {
            it.filter_map(|(value, internal_id)| {
                self.id_tracker
                    .external_id(internal_id)
                    .map(|external_id| (value, external_id))
            })
            .take(limit.unwrap_or(usize::MAX))
            .collect()
        })
    }

    pub fn read_ordered_filtered<'a>(
        &'a self,
        limit: Option<usize>,
        filter: Option<&'a Filter>,
        order_by: &'a OrderBy,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<(OrderValue, PointIdType)>> {
        match filter {
            None => self.filtered_read_by_value_stream(
                order_by,
                limit,
                None,
                is_stopped,
                deferred_behavior,
            ),
            Some(filter) => {
                let cardinality_estimation = self.payload_index.estimate_cardinality(filter)?;
                match self.plan_filtered_read(filter, &cardinality_estimation, limit) {
                    FilteredReadPlan::Index => self.filtered_read_by_index_ordered(
                        order_by,
                        limit,
                        filter,
                        &cardinality_estimation,
                        is_stopped,
                        deferred_behavior,
                    ),
                    FilteredReadPlan::Stream {
                        expected_checks,
                        fallback: _,
                    } => self.filtered_read_by_value_stream(
                        order_by,
                        limit,
                        Some((filter, expected_checks)),
                        is_stopped,
                        deferred_behavior,
                    ),
                }
            }
        }
    }
}
