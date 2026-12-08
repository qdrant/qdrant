use std::cmp::Reverse;
use std::sync::atomic::AtomicBool;

use common::condition_checker::ConditionChecker;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::iterator_ext::IteratorExt;
use common::types::DeferredBehavior;
use itertools::Itertools;

use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::query_optimization::expected_checks::COLD_SERIAL_TO_BATCHED_CHECKS_RATIO;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{Filter, PointIdType};

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    /// Estimates the cost of getting `limit` points matching `filter` by streaming points and
    /// checking each against it, versus getting all filtered points from the index and then
    /// sorting them afterwards. Returns true if the index is cheaper.
    ///
    /// Both costs are counted in checks of one point. In RAM a check costs about the same on
    /// either path, so the planner compares counts: the expected number of points the stream
    /// advances through until `limit` of them match, against the filter's `max` cardinality.
    ///
    /// When the checks read a cold field index (`memory: cold`), the paths differ in IO: the
    /// stream checks points one at a time, each waiting for its own disk round trip, while the
    /// index path reads posting lists sequentially and checks its candidates in batches, whose
    /// reads overlap. A streamed check then costs [`COLD_SERIAL_TO_BATCHED_CHECKS_RATIO`] batched
    /// ones, and the index path costs the candidates its primary clauses yield, or a full scan
    /// without them, see [`PayloadIndexRead::materialization_cost`].
    pub fn should_pre_filter(
        &self,
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        limit: Option<usize>,
    ) -> OperationResult<bool> {
        // ToDo: Add telemetry for this heuristics

        // Calculate expected number of condition checks required for
        // this scroll request with stream strategy.
        let available_points = self.id_tracker.available_point_count() + 1 /* + 1 for division-by-zero */;
        // Expected number of successful checks per point
        let check_probability =
            (query_cardinality.exp as f64 + 1.0/* protect from zero */) / available_points as f64;
        let exp_stream_checks =
            (limit.unwrap_or(available_points) as f64 / check_probability) as usize;

        if !self.payload_index.checks_read_cold(filter) {
            // Assume it would require about `query cardinality` checks.
            let exp_index_checks = query_cardinality.max;
            return Ok(exp_stream_checks > exp_index_checks);
        }

        let stream_cost = exp_stream_checks.saturating_mul(COLD_SERIAL_TO_BATCHED_CHECKS_RATIO);
        let index_cost = self.payload_index.materialization_cost(query_cardinality)?;
        Ok(stream_cost > index_cost)
    }

    pub fn read_by_id_stream(
        &self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        deferred_behavior: DeferredBehavior,
    ) -> Vec<PointIdType> {
        self.id_tracker
            .point_mappings()
            .iter_from_with_behavior(offset, deferred_behavior)
            .map(|x| x.0)
            .take(limit.unwrap_or(usize::MAX))
            .collect()
    }

    pub fn filtered_read_by_index(
        &self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        condition: &Filter,
        cardinality_estimation: &CardinalityEstimation,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<PointIdType>> {
        let internal_ids = self.payload_index.iter_filtered_points(
            condition,
            cardinality_estimation,
            is_stopped,
            deferred_behavior,
        )?;

        if limit == Some(0) {
            return Ok(vec![]);
        }

        // The candidate set is fully drained either way: feed the whole
        // iterator into one batch pass and let the IO layer pipeline the
        // lookups. With a limit, only the `limit` smallest ids are kept
        // (mirrors `peek_top_smallest_iterable`, which cannot consume a
        // callback-fed stream).
        let mut page: Vec<PointIdType> = Vec::new();
        let mut top = limit.map(FixedLengthPriorityQueue::new);
        self.id_tracker
            .external_ids_batch(internal_ids, |_, external_id| {
                let past_offset = match offset {
                    Some(offset) => external_id >= offset,
                    None => true,
                };
                if !past_offset {
                    return;
                }
                match &mut top {
                    Some(top) => {
                        top.push(Reverse(external_id));
                    }
                    None => page.push(external_id),
                }
            })?;
        if let Some(top) = top {
            page = top
                .into_sorted_vec()
                .into_iter()
                .map(|Reverse(x)| x)
                .collect();
        }
        page.sort_unstable();
        Ok(page)
    }

    pub fn filtered_read_by_id_stream(
        &self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        condition: &Filter,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<PointIdType>> {
        let filter_context = self.payload_index.filter_context(condition)?;
        self.id_tracker
            .point_mappings()
            .iter_from_with_behavior(offset, deferred_behavior)
            .stop_if(is_stopped)
            .try_filter(move |(_, internal_id)| filter_context.check(*internal_id))
            .map_ok(|(external_id, _)| external_id)
            .take(limit.unwrap_or(usize::MAX))
            .collect()
    }

    pub fn read_filtered<'a>(
        &'a self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        filter: Option<&'a Filter>,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<PointIdType>> {
        match filter {
            None => Ok(self.read_by_id_stream(offset, limit, deferred_behavior)),
            Some(condition) => {
                let cardinality_estimation = self.payload_index.estimate_cardinality(condition)?;
                if self.should_pre_filter(condition, &cardinality_estimation, limit)? {
                    self.filtered_read_by_index(
                        offset,
                        limit,
                        condition,
                        &cardinality_estimation,
                        is_stopped,
                        deferred_behavior,
                    )
                } else {
                    self.filtered_read_by_id_stream(
                        offset,
                        limit,
                        condition,
                        is_stopped,
                        deferred_behavior,
                    )
                }
            }
        }
    }
}
