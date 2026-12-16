use common::types::{DeferredBehavior, ScoredPointOffset};

use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::{check_query_vectors, check_stopped};
use crate::data_types::query_context::SegmentQueryContext;
use crate::data_types::vectors::QueryVector;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{PointAtOffset, ScoredPoint, VectorName, WithPayload, WithVector};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    /// Scores `points` against `query_vector` with the original (not quantized) vectors of
    /// `vector_name`, best first.
    ///
    /// The points are addressed by their offsets in this segment, as a search of this segment
    /// located them. A point the segment no longer holds there at its version (deleted, rewritten,
    /// or deferred), or whose vector was deleted, is left out.
    pub fn rescore_at(
        &self,
        vector_name: &VectorName,
        query_vector: &QueryVector,
        points: &[PointAtOffset],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Vec<ScoredPoint>> {
        let _scope = query_context.handoff().enter_guard();
        check_query_vectors(vector_name, &[query_vector], self.segment_config)?;
        let vector_data = self
            .vector_data
            .get(vector_name)
            .ok_or_else(|| OperationError::vector_name_not_exists(vector_name))?;

        let cutoff = DeferredBehavior::VisibleOnly.apply(self.deferred_internal_id());
        let mut versions = ahash::AHashMap::with_capacity(points.len());
        self.id_tracker.internal_versions_batch(
            points.iter().map(|point| point.offset),
            |offset, version| {
                versions.insert(offset, version);
            },
        )?;
        let mut offsets: Vec<_> = points
            .iter()
            .filter(|point| {
                let PointAtOffset {
                    id: _,
                    offset,
                    version,
                } = **point;
                !cutoff.is_some_and(|cutoff| offset >= cutoff)
                    && !self.id_tracker.is_deleted_point(offset)
                    && versions.get(&offset) == Some(&version)
            })
            .map(|point| point.offset)
            .collect();

        let vector_storage = vector_data.vector_storage();
        let mut scorer = FilteredScorer::new(
            query_vector.to_owned(),
            &*vector_storage,
            None::<&QuantizedVectors>,
            None,
            self.id_tracker.deleted_point_bitslice(),
        )?;
        let mut scored: Vec<ScoredPointOffset> = scorer.rescore_points(&mut offsets)?.collect();
        drop(scorer);
        drop(vector_storage);

        let is_stopped = query_context.is_stopped_flag();
        check_stopped(is_stopped)?;

        scored.sort_unstable_by(|a, b| b.cmp(a));
        self.process_search_result(scored, with_payload, with_vector, is_stopped)
    }
}
