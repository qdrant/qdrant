use common::types::{DeferredBehavior, ScoredPointOffset};

use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::{check_query_vectors, check_stopped};
use crate::data_types::query_context::{ResolvedPoints, SegmentQueryContext};
use crate::data_types::vectors::QueryVector;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{PointAtOffset, ScoredPoint, VectorName, WithPayload, WithVector};
use crate::vector_storage::common::VECTOR_READ_BATCH_SIZE;
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;

/// Original vectors `rescore_at` reads between two checks for cancellation. A storage reads a
/// batch it is given in one round (one prefetch for an mmap, one submission for io_uring), so
/// the usual rescoring of up to a few hundred candidates per segment stays a single round, and
/// only a large one, slow on cold storage, can stop part way.
pub(crate) const RESCORE_CHUNK_SIZE: usize = 16 * VECTOR_READ_BATCH_SIZE;

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    /// Scores `points` against `query_vector` with the original (not quantized) vectors of
    /// `vector_name`, and returns the best `top`, best first. Payload and vectors are read for
    /// those only.
    ///
    /// The points are addressed by their offsets in this segment, as a search of this segment
    /// located them. A point the segment no longer holds there at its version (deleted, rewritten,
    /// or deferred), or whose vector was deleted, is left out.
    #[allow(clippy::too_many_arguments)]
    pub fn rescore_at(
        &self,
        vector_name: &VectorName,
        query_vector: &QueryVector,
        points: &[PointAtOffset],
        top: usize,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Vec<ScoredPoint>> {
        let _scope = query_context.handoff().enter_guard();
        // Cancelled before it started, e.g. while it waited for the segment's lock: read nothing
        let is_stopped = query_context.is_stopped_flag();
        check_stopped(is_stopped)?;
        check_query_vectors(vector_name, &[query_vector], self.segment_config)?;
        let vector_data = self
            .vector_data
            .get(vector_name)
            .ok_or_else(|| OperationError::vector_name_not_exists(vector_name))?;

        let offsets: Vec<_> = self
            .points_held_at(points, DeferredBehavior::VisibleOnly)?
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
        let mut scored: Vec<ScoredPointOffset> = Vec::with_capacity(offsets.len());
        let mut chunk = Vec::with_capacity(offsets.len().min(RESCORE_CHUNK_SIZE));
        for offsets in offsets.chunks(RESCORE_CHUNK_SIZE) {
            check_stopped(is_stopped)?;
            // `rescore_points` reorders and shortens its input
            chunk.clear();
            chunk.extend_from_slice(offsets);
            scored.extend(scorer.rescore_points(&mut chunk)?);
        }
        drop(scorer);
        drop(vector_storage);

        check_stopped(is_stopped)?;

        scored.sort_unstable_by(|a, b| b.cmp(a));
        scored.truncate(top);
        self.process_search_result(
            scored,
            &ResolvedPoints::default(),
            with_payload,
            with_vector,
            is_stopped,
        )
    }
}
