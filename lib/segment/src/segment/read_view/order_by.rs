use std::cmp::Reverse;
use std::sync::atomic::AtomicBool;

use common::condition_checker::ConditionChecker;
use common::iterator_ext::{FallibleIteratorExt, IteratorExt};
use common::types::{DeferredBehavior, PointOffsetType};
use itertools::{Either, Itertools};

use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::order_by::{Direction, OrderBy, OrderValue};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::field_index::numeric_index::NumericFieldIndexRead;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::vector_data_read::VectorDataRead;
use crate::spaces::tools::{peek_top_largest_iterable, peek_top_smallest_iterable};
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

        let points_values = self
            .payload_index
            .iter_filtered_points(
                condition,
                cardinality_estimation,
                is_stopped,
                deferred_behavior,
            )?
            .filter_map(|internal_id| {
                let external_id = self.id_tracker.external_id(internal_id)?;
                let values = numeric_index.get_ordering_values(internal_id);
                Some(values.map(|values| (external_id, values)))
            });

        points_values.process_results(|mut points_values| {
            // The pairs of the current point with distinct values, not listed yet
            let mut point_pairs = Vec::new();
            let values_ids_iterator = std::iter::from_fn(|| {
                loop {
                    if let Some(pair) = point_pairs.pop() {
                        return Some(pair);
                    }
                    let (external_id, values) = points_values.next()?;
                    // Repeat a point for as many distinct values as it has.
                    point_pairs.extend(
                        values
                            // But only those which start from `start_from`.
                            .filter(|value| match order_by.direction() {
                                Direction::Asc => value >= &start_from,
                                Direction::Desc => value <= &start_from,
                            })
                            .map(|value| (value, external_id)),
                    );
                    point_pairs.sort_unstable_by_key(|(value, _)| *value);
                    point_pairs.dedup_by_key(|(value, _)| *value);
                }
            });

            match order_by.direction() {
                Direction::Asc => {
                    let mut page = match limit {
                        Some(limit) => peek_top_smallest_iterable(values_ids_iterator, limit),
                        None => values_ids_iterator.collect(),
                    };
                    page.sort_unstable_by_key(|(value, _)| *value);
                    page
                }
                Direction::Desc => {
                    let mut page = match limit {
                        Some(limit) => peek_top_largest_iterable(values_ids_iterator, limit),
                        None => values_ids_iterator.collect(),
                    };
                    page.sort_unstable_by_key(|(value, _)| Reverse(*value));
                    page
                }
            }
        })
    }

    pub fn filtered_read_by_value_stream(
        &self,
        order_by: &OrderBy,
        limit: Option<usize>,
        filter: Option<&Filter>,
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

        let filtered_iter = match filter {
            None => Either::Left(directed_range_iter),
            Some(filter) => {
                let filter_context = self.payload_index.filter_context(filter)?;

                Either::Right(
                    directed_range_iter
                        .try_filter_ok(move |(_, internal_id)| filter_context.check(*internal_id)),
                )
            }
        };

        filtered_iter.stop_if(is_stopped).process_results(|it| {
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
                if self.should_pre_filter(filter, &cardinality_estimation, limit) {
                    self.filtered_read_by_index_ordered(
                        order_by,
                        limit,
                        filter,
                        &cardinality_estimation,
                        is_stopped,
                        deferred_behavior,
                    )
                } else {
                    self.filtered_read_by_value_stream(
                        order_by,
                        limit,
                        Some(filter),
                        is_stopped,
                        deferred_behavior,
                    )
                }
            }
        }
    }
}
