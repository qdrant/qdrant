//! Rescoring of quantized search results once per shard, after merging the segments: the
//! shard side of [`SegmentSearch::Candidates`]. Which segments return candidates, and how
//! many, is decided in `search_plan`.
//!
//! 1. The shard merges the candidates of all segments, dropping outdated versions, and keeps
//!    the best `oversampling * limit` by quantized score. Quantized scores of different
//!    segments are compared here: they all approximate the same original score, as within
//!    one segment.
//! 2. Each kept candidate is rescored with its original vector, in the segment that found it
//!    ([`ReadSegmentEntry::rescore_at`]), one blocking task per segment for all requests.
//!    A segment reads payload and vectors for its best `limit` rescored points only.
//! 3. The rescored candidates are merged with the final results of the other segments.
//!
//! [`SegmentSearch::Candidates`]: super::search_plan::SegmentSearch::Candidates
//! [`ReadSegmentEntry::rescore_at`]: segment::entry::entry_point::ReadSegmentEntry::rescore_at

use std::time::Duration;

use segment::data_types::query_context::SegmentQueryContext;
use segment::data_types::vectors::QueryVector;
use segment::types::{PointAtOffset, ScoredPoint};
use shard::search::{BatchSearchParams, CoreSearchRequestBatch};

use super::BatchOffset;
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::operations::types::{CollectionError, CollectionResult};

/// Candidates of one request to rescore in one segment.
pub(super) struct RescoreJob {
    pub batch_id: BatchOffset,
    pub points: Vec<PointAtOffset>,
}

/// Rescores candidates in the segment that found them, with the original vectors, and reads
/// their payload and vectors as the request asks.
///
/// Returns the rescored points of each job, best first. A candidate the segment no longer
/// holds as it found it is left out.
pub(super) fn rescore_in_segment(
    segment: LockedSegment,
    request: &CoreSearchRequestBatch,
    jobs: Vec<RescoreJob>,
    segment_query_context: &SegmentQueryContext,
    timeout: Duration,
) -> CollectionResult<Vec<(BatchOffset, Vec<ScoredPoint>)>> {
    if segment_query_context.is_stopped() {
        return Err(CollectionError::cancelled(
            "Rescoring in segment was cancelled",
        ));
    }

    let locked_segment = segment.get();
    let Some(read_segment) = locked_segment.try_read_for(timeout) else {
        return Err(CollectionError::timeout(timeout, "rescore"));
    };

    jobs.into_iter()
        .map(|RescoreJob { batch_id, points }| {
            let search = &request.searches[batch_id];
            let params = BatchSearchParams::from(search);
            let query_vector = QueryVector::from(search.query.clone());
            let rescored = read_segment.rescore_at(
                params.vector_name,
                &query_vector,
                &points,
                // The segment has no more points than that in the final results
                search.limit + search.offset,
                &params.with_payload,
                &params.with_vector,
                segment_query_context,
            )?;
            Ok((batch_id, rescored))
        })
        .collect()
}
