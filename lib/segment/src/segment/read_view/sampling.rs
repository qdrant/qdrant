use std::sync::atomic::AtomicBool;

use common::condition_checker::ConditionChecker;
use common::iterator_ext::IteratorExt;
use common::types::DeferredBehavior;
use itertools::Itertools;
use rand::seq::{IteratorRandom, SliceRandom};

use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::stream_fallback::collect_filtered_stream;
use crate::segment::read_view::stream_matches::{StreamLimit, StreamMatches};
use crate::segment::read_view::{FilteredReadPlan, SegmentReadView, StreamFallback, StreamRead};
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{Filter, PointIdType};

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    pub fn read_by_random_id(&self, limit: usize) -> Vec<PointIdType> {
        self.id_tracker
            .point_mappings()
            .iter_random_visible()
            .map(|x| x.0)
            .take(limit)
            .collect()
    }

    pub fn filtered_read_by_index_shuffled(
        &self,
        limit: usize,
        condition: &Filter,
        cardinality_estimation: &CardinalityEstimation,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointIdType>> {
        let ids_iterator = self
            .payload_index
            .iter_filtered_points(
                condition,
                cardinality_estimation,
                is_stopped,
                DeferredBehavior::VisibleOnly,
            )?
            .filter_map(|internal_id| self.id_tracker.external_id(internal_id));

        let mut rng = rand::rng();
        let mut shuffled = ids_iterator.sample(&mut rng, limit);
        shuffled.shuffle(&mut rng);
        Ok(shuffled)
    }

    pub fn filtered_read_by_random_stream(
        &self,
        limit: usize,
        condition: &Filter,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointIdType>> {
        let filter_context = self.payload_index.filter_context(condition)?;
        self.id_tracker
            .point_mappings()
            .iter_random_visible()
            .stop_if(is_stopped)
            .try_filter(move |(_, internal_id)| filter_context.check(*internal_id))
            .map_ok(|(external_id, _)| external_id)
            .take(limit)
            .collect()
    }

    /// Like [`Self::filtered_read_by_random_stream`], but abandons the stream when `fallback`
    /// says the index has become cheaper, see [`StreamFallback`].
    pub fn filtered_read_by_random_stream_with_fallback(
        &self,
        limit: usize,
        condition: &Filter,
        expected_checks: usize,
        fallback: Option<&StreamFallback>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<StreamRead> {
        let filter_context = self.payload_index.filter_context(condition)?;
        let points = self
            .id_tracker
            .point_mappings()
            .iter_random_visible()
            .stop_if(is_stopped);
        if !filter_context.reads_cold_index() {
            return collect_filtered_stream(
                points,
                Some(limit),
                |internal_id| filter_context.check(internal_id),
                fallback,
            );
        }
        let mut matches = StreamMatches::new(
            &filter_context,
            points,
            Some(StreamLimit {
                limit,
                expected_checks,
            }),
            fallback.copied(),
        );
        let found = matches
            .by_ref()
            .map_ok(|(external_id, _)| external_id)
            .take(limit)
            .collect::<OperationResult<_>>()?;
        Ok(match matches.abandoned() {
            Some(checks) => StreamRead::Abandoned { checks },
            None => StreamRead::Complete(found),
        })
    }

    pub fn read_random_filtered(
        &self,
        limit: usize,
        filter: Option<&Filter>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointIdType>> {
        let Some(condition) = filter else {
            return Ok(self.read_by_random_id(limit));
        };
        let cardinality_estimation = self.payload_index.estimate_cardinality(condition)?;
        match self.plan_filtered_read(condition, &cardinality_estimation, Some(limit)) {
            FilteredReadPlan::Index => {}
            FilteredReadPlan::Stream {
                expected_checks,
                fallback,
            } => {
                match self.filtered_read_by_random_stream_with_fallback(
                    limit,
                    condition,
                    expected_checks,
                    fallback.as_ref(),
                    is_stopped,
                )? {
                    StreamRead::Complete(points) => return Ok(points),
                    // The filter is more selective than estimated: read the index instead
                    StreamRead::Abandoned { checks: _ } => {}
                }
            }
        }
        self.filtered_read_by_index_shuffled(limit, condition, &cardinality_estimation, is_stopped)
    }
}
