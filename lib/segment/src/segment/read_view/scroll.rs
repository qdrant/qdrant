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
use crate::index::query_optimization::filter_io::FilterIo;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::read_view::stream_fallback::{
    StreamFallback, StreamRead, collect_filtered_stream,
};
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
    /// See [`Self::plan_filtered_read`].
    pub fn should_pre_filter(
        &self,
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        limit: Option<usize>,
    ) -> bool {
        match self.plan_filtered_read(filter, query_cardinality, limit) {
            FilteredReadPlan::Index => true,
            FilteredReadPlan::Stream {
                expected_checks: _,
                fallback: _,
            } => false,
        }
    }

    /// Chooses between streaming points and checking each against `filter` until `limit` of
    /// them match, and getting all filtered points from the index and then sorting them
    /// afterwards.
    ///
    /// When the checks read no cold field index, both costs are counted in checks of one
    /// point, which cost about the same on either path: the expected number of points the
    /// stream advances through until `limit` of them match, against the filter's `max`
    /// cardinality.
    ///
    /// When they read cold field indexes (`memory: cold`), the paths differ in disk IO, see
    /// [`FilterIo`]: the stream is priced as checking points one at a time, each waiting for the
    /// round trips of every cold index it reads, while the index path reads posting lists
    /// sequentially and checks its candidates in batches, whose reads overlap.
    ///
    /// A stream with a `limit` carries the same costs as a [`StreamFallback`], to switch to the
    /// index if the filter turns out more selective than estimated.
    pub fn plan_filtered_read(
        &self,
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        limit: Option<usize>,
    ) -> FilteredReadPlan {
        // ToDo: Add telemetry for this heuristics

        // Calculate expected number of condition checks required for
        // this scroll request with stream strategy.
        let stream_len = self.id_tracker.available_point_count();
        let available_points = stream_len + 1 /* + 1 for division-by-zero */;
        // Expected number of successful checks per point
        let check_probability =
            (query_cardinality.exp as f64 + 1.0/* protect from zero */) / available_points as f64;
        let exp_stream_checks =
            (limit.unwrap_or(available_points) as f64 / check_probability) as usize;

        let ReadCosts {
            check_cost,
            index_cost,
        } = match self.payload_index.filter_io(filter, query_cardinality) {
            Some(filter_io) => ReadCosts::cold(&filter_io),
            None => ReadCosts {
                check_cost: 1,
                // Assume it would require about `query cardinality` checks.
                index_cost: query_cardinality.max,
            },
        };

        if exp_stream_checks.saturating_mul(check_cost) > index_cost {
            return FilteredReadPlan::Index;
        }
        // Without a limit the stream goes through every point whatever the selectivity, so
        // nothing it observes changes its cost
        let fallback = limit.map(|limit| StreamFallback {
            check_cost,
            index_cost,
            limit,
            stream_len,
        });
        FilteredReadPlan::Stream {
            expected_checks: exp_stream_checks,
            fallback,
        }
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

    /// Like [`Self::filtered_read_by_id_stream`], but abandons the stream when `fallback` says
    /// the index has become cheaper, see [`StreamFallback`].
    pub fn filtered_read_by_id_stream_with_fallback(
        &self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        condition: &Filter,
        fallback: Option<&StreamFallback>,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<StreamRead> {
        let filter_context = self.payload_index.filter_context(condition)?;
        let points = self
            .id_tracker
            .point_mappings()
            .iter_from_with_behavior(offset, deferred_behavior)
            .stop_if(is_stopped);
        collect_filtered_stream(
            points,
            limit,
            |internal_id| filter_context.check(internal_id),
            fallback,
        )
    }

    pub fn read_filtered<'a>(
        &'a self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        filter: Option<&'a Filter>,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<PointIdType>> {
        let Some(condition) = filter else {
            return Ok(self.read_by_id_stream(offset, limit, deferred_behavior));
        };
        let cardinality_estimation = self.payload_index.estimate_cardinality(condition)?;
        match self.plan_filtered_read(condition, &cardinality_estimation, limit) {
            FilteredReadPlan::Index => {}
            FilteredReadPlan::Stream {
                expected_checks: _,
                fallback,
            } => {
                match self.filtered_read_by_id_stream_with_fallback(
                    offset,
                    limit,
                    condition,
                    fallback.as_ref(),
                    is_stopped,
                    deferred_behavior,
                )? {
                    StreamRead::Complete(points) => return Ok(points),
                    // The filter is more selective than estimated: read the index instead
                    StreamRead::Abandoned { checks: _ } => {}
                }
            }
        }
        self.filtered_read_by_index(
            offset,
            limit,
            condition,
            &cardinality_estimation,
            is_stopped,
            deferred_behavior,
        )
    }
}

/// How the planner reads the points matching a filter, see
/// [`SegmentReadView::plan_filtered_read`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilteredReadPlan {
    /// Read the matching points from the payload index.
    Index,
    /// Stream points and check each against the filter, switching to the index as `fallback`
    /// says, if any.
    Stream {
        /// Checks expected until `limit` points match.
        expected_checks: usize,
        fallback: Option<StreamFallback>,
    },
}

/// Costs of the two read paths, in the planner's units, see
/// [`SegmentReadView::plan_filtered_read`].
struct ReadCosts {
    /// Cost of checking one streamed point.
    check_cost: usize,
    /// Cost of reading the matching points through the index.
    index_cost: usize,
}

impl ReadCosts {
    /// Costs on a filter whose checks read cold field indexes, in batched reads.
    ///
    /// The stream is priced as waiting for each read of each check in turn. The index path pays its
    /// preparation, then checks its candidates in batches, whose reads overlap: a batched read
    /// costs [`COLD_SERIAL_TO_BATCHED_CHECKS_RATIO`] times less than a serial one. Both sides
    /// are counted in batched reads, to avoid rounding small batches to whole round trips.
    fn cold(filter_io: &FilterIo) -> Self {
        let FilterIo {
            prepare_reads,
            reads_per_check,
            index_checks,
        } = *filter_io;
        let ratio = COLD_SERIAL_TO_BATCHED_CHECKS_RATIO;
        Self {
            check_cost: reads_per_check.saturating_mul(ratio),
            index_cost: prepare_reads
                .saturating_mul(ratio)
                .saturating_add(index_checks.saturating_mul(reads_per_check)),
        }
    }
}

/// Whether reading candidates from the index costs less disk IO than streaming points and
/// checking them one at a time, `stream_checks` times, on a filter whose checks read cold
/// field indexes.
#[cfg(test)]
fn cold_index_is_cheaper(filter_io: &FilterIo, stream_checks: usize) -> bool {
    let ReadCosts {
        check_cost,
        index_cost,
    } = ReadCosts::cold(filter_io);
    stream_checks.saturating_mul(check_cost) > index_cost
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io(prepare_reads: usize, reads_per_check: usize, index_checks: usize) -> FilterIo {
        FilterIo {
            prepare_reads,
            reads_per_check,
            index_checks,
        }
    }

    #[test]
    fn test_serial_check_costs_a_batch_of_batched_checks() {
        // 67 serial checks vs 440 batched ones: the per-segment numbers of #11941
        assert!(cold_index_is_cheaper(&io(1, 1, 440), 67));
        // One serial check is worth 16 batched ones
        assert!(!cold_index_is_cheaper(&io(0, 1, 16), 1));
        assert!(cold_index_is_cheaper(&io(0, 1, 15), 1));
    }

    #[test]
    fn test_more_cold_fields_per_check_favor_the_index() {
        // The preparation is paid once, the reads per check on every check
        assert!(!cold_index_is_cheaper(&io(100, 1, 0), 50));
        assert!(cold_index_is_cheaper(&io(100, 3, 0), 50));
    }
}
