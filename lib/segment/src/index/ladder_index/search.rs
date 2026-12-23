use common::bitvec::BitSliceExt as _;
use common::generic_consts::Random;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::{ReadRange, UniversalRead};
use parking_lot::Mutex;

use super::config::RECORD_ID_BYTES;
use super::data::LadderData;
use super::env::{FinalNesting, LadderSearchKnobs};
use super::final_code::read_tail;
use super::pca::dot;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::operation_time_statistics::{
    OperationDurationsAggregator, ScopeDurationMeasurer,
};
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::{QueryVector, VectorInternal};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::plain_vector_index::read_view::PlainVectorIndexReadView;
use crate::types::{Distance, Filter, PointIdType, SearchParams, SeqNumberType};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

/// Records of one point at most: its own and its copies.
const MAX_RECORDS_PER_POINT: usize = 3;

/// Where the external id and version of the found points come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IdSource {
    /// The id tracker, as with any other index. For a segment whose points may get a new
    /// version after the build.
    Tracker,
    /// The final records of the index, as they were at build.
    Index,
}

/// What the first read round leaves for the second.
struct Candidates {
    /// The stage records of the probed leaves.
    arena: Vec<u8>,
    /// Point offset and the place of one of its records in `arena`, in no order.
    picked: Vec<(PointOffsetType, u32)>,
}

/// A point scored from its final record.
struct Found {
    scored: ScoredPointOffset,
    /// External id and version at build.
    point: (PointIdType, SeqNumberType),
}

impl<S: UniversalRead> LadderData<S> {
    /// Points to score from their final codes for the `top` nearest to `query`, in no order.
    ///
    /// One read round: the records of the probed leaves. Estimates are dot products, so the
    /// scale of `query` does not change the order.
    fn candidates(
        &self,
        query: &[f32],
        top: usize,
        knobs: &LadderSearchKnobs,
        is_deleted: impl Fn(PointOffsetType) -> bool,
    ) -> OperationResult<Candidates> {
        let dim = self.config.dim;
        let leaf_count = self.config.leaf_count;
        if leaf_count == 0 || self.config.record_count == 0 {
            return Ok(Candidates {
                arena: Vec::new(),
                picked: Vec::new(),
            });
        }

        // Leaves by the dot product with their centroid
        let mut leaves: Vec<(f32, u32)> = self
            .centroids
            .chunks_exact(dim)
            .enumerate()
            .map(|(leaf, centroid)| (dot(query, centroid), leaf as u32))
            .collect();
        let probe = knobs.probe_leaves.clamp(1, leaf_count);
        if probe < leaves.len() {
            leaves.select_nth_unstable_by(probe - 1, |a, b| b.0.total_cmp(&a.0));
            leaves.truncate(probe);
        }
        leaves.sort_unstable_by_key(|&(_, leaf)| leaf);

        // Their records, neighbouring leaves in one range
        let record_bytes = self.config.record_bytes();
        let mut ranges: Vec<(u32, u32)> = Vec::with_capacity(leaves.len());
        for &(_, leaf) in &leaves {
            let start = self.leaf_offsets[leaf as usize];
            let end = self.leaf_offsets[leaf as usize + 1];
            if start == end {
                continue;
            }
            match ranges.last_mut() {
                Some(last) if last.1 == start => last.1 = end,
                Some(_) | None => ranges.push((start, end)),
            }
        }
        let total_records: usize = ranges.iter().map(|&(s, e)| (e - s) as usize).sum();
        let mut arena: Vec<u8> = Vec::with_capacity(total_records * record_bytes);
        self.records.read_batch::<Random, u8, (), OperationError>(
            ranges.iter().map(|&(start, end)| {
                let range = ReadRange::new(
                    u64::from(start) * record_bytes as u64,
                    u64::from(end - start) * record_bytes as u64,
                );
                ((), range)
            }),
            Random,
            |(), bytes| {
                arena.extend_from_slice(bytes);
                Ok(())
            },
        )?;

        // First stage: every record read
        let [stage0_bytes, stage1_bytes] = self.config.stage_bytes;
        let dots = self.coder.dots(query, self.coder.coded());
        let mut codes = self.coder.query(query, &dots);
        let mut first: Vec<(f32, PointOffsetType, u32)> = Vec::with_capacity(total_records);
        for (index, record) in arena.chunks_exact(record_bytes).enumerate() {
            let (id, stages) = record.split_at(RECORD_ID_BYTES);
            let id = PointOffsetType::from_le_bytes([id[0], id[1], id[2], id[3]]);
            if is_deleted(id) {
                continue;
            }
            first.push((codes.est1(&stages[..stage0_bytes]), id, index as u32));
        }

        // Second stage: the best of the first, one record per point. The copies of a point carry
        // the same codes, so the best `n` points are among the best `MAX_RECORDS_PER_POINT * n`
        // records.
        let second_count = knobs.stage2_factor.saturating_mul(top).max(top);
        let keep = second_count.saturating_mul(MAX_RECORDS_PER_POINT);
        if keep < first.len() {
            first.select_nth_unstable_by(keep - 1, |a, b| b.0.total_cmp(&a.0));
            first.truncate(keep);
        }
        first.sort_unstable_by_key(|&(_, id, _)| id);
        first.dedup_by_key(|&mut (_, id, _)| id);
        if second_count < first.len() {
            first.select_nth_unstable_by(second_count - 1, |a, b| b.0.total_cmp(&a.0));
            first.truncate(second_count);
        }
        let mut second: Vec<(f32, PointOffsetType, u32)> = first
            .iter()
            .map(|&(_, id, index)| {
                let stages = &arena[index as usize * record_bytes + RECORD_ID_BYTES..]
                    [..stage0_bytes + stage1_bytes];
                let (stage0, stage1) = stages.split_at(stage0_bytes);
                let estimate = self.coder.estimate(&mut codes, &[stage0, stage1]);
                (estimate, id, index)
            })
            .collect();

        let final_count = knobs.rescore_factor.saturating_mul(top).max(top);
        if final_count < second.len() {
            second.select_nth_unstable_by(final_count - 1, |a, b| b.0.total_cmp(&a.0));
            second.truncate(final_count);
        }
        let picked = second
            .into_iter()
            .map(|(_, id, index)| (id, index))
            .collect();
        Ok(Candidates { arena, picked })
    }

    /// Scores `candidates` from their final records and the stage records already read, which
    /// hold the top bits of the final codes. One read round, a range per candidate.
    fn score_final(&self, query: &[f32], candidates: Candidates) -> OperationResult<Vec<Found>> {
        let Candidates { arena, mut picked } = candidates;
        let stage_record_bytes = self.config.record_bytes();
        let [stage0_bytes, stage1_bytes] = self.config.stage_bytes;
        let record_bytes = self.config.final_record_bytes();
        let code_bytes = self.config.final_code_bytes;
        let final_query = self.final_coder.query(query);
        picked.retain(|&(id, _)| (id as usize) < self.config.final_slots);
        picked.sort_unstable();
        let mut prefixes = match self.config.final_nesting {
            FinalNesting::InStageRecords => vec![0u8; self.coder.coded()],
            FinalNesting::SelfContained => Vec::new(),
        };
        let mut found = Vec::with_capacity(picked.len());
        self.finals
            .read_batch::<Random, u8, (PointOffsetType, u32), OperationError>(
                picked.iter().map(|&(id, index)| {
                    let range =
                        ReadRange::new(u64::from(id) * record_bytes as u64, record_bytes as u64);
                    ((id, index), range)
                }),
                Random,
                |(idx, index), record| {
                    let stages = &arena[index as usize * stage_record_bytes + RECORD_ID_BYTES..]
                        [..stage0_bytes + stage1_bytes];
                    let (stage0, stage1) = stages.split_at(stage0_bytes);
                    match self.config.final_nesting {
                        FinalNesting::InStageRecords => {
                            self.coder.prefixes(&[stage0, stage1], &mut prefixes);
                        }
                        FinalNesting::SelfContained => {}
                    }
                    let (codes, tail) = record.split_at(code_bytes);
                    // A leaf record points at an offset without a point only if the files disagree
                    let point = read_tail(tail).ok_or_else(|| {
                        OperationError::service_error(format!(
                            "ladder index has no final record for point offset {idx}"
                        ))
                    })?;
                    let score = self.final_coder.estimate(&final_query, &prefixes, codes);
                    found.push(Found {
                        scored: ScoredPointOffset { idx, score },
                        point,
                    });
                    Ok(())
                },
            )?;
        Ok(found)
    }
}

/// Search of a segment with a ladder index: nearest dense queries without a filter go through
/// the ladder, everything else through the plain scan of `view`.
///
/// The ladder reads its own files only. Its scores are estimates from the final codes, as a
/// quantized search without rescoring gives.
///
/// The plain scan honours `indexed_only` as on a segment without an index: it returns nothing
/// for a segment over the threshold.
#[allow(clippy::too_many_arguments)]
pub(super) fn search<S, I, V, Q, P>(
    data: &LadderData<S>,
    view: &PlainVectorIndexReadView<'_, I, V, Q, P>,
    knobs: &LadderSearchKnobs,
    id_source: IdSource,
    telemetry: &Mutex<OperationDurationsAggregator>,
    vectors: &[&QueryVector],
    filter: Option<&Filter>,
    top: usize,
    params: Option<&SearchParams>,
    query_context: &VectorQueryContext,
) -> OperationResult<Vec<Vec<ScoredPointOffset>>>
where
    S: UniversalRead,
    I: IdTrackerRead,
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
    P: PayloadIndexRead,
{
    let exact = params.is_some_and(|params| params.exact);
    if filter.is_some() || exact || top == 0 {
        return view.search(vectors, filter, top, params, query_context);
    }

    let point_deleted = query_context
        .deleted_points()
        .unwrap_or_else(|| view.id_tracker.deleted_point_bitslice());
    // Both sets of flags are in RAM
    let is_deleted = |id: PointOffsetType| {
        view.vector_storage.is_deleted_vector(id)
            || point_deleted.get_bit(id as usize).unwrap_or(false)
    };
    let distance = view.vector_storage.distance();
    let dim = data.config.dim;

    vectors
        .iter()
        .map(|&query| {
            let dense = match query {
                QueryVector::Nearest(VectorInternal::Dense(dense)) => dense,
                QueryVector::Nearest(VectorInternal::Sparse(_) | VectorInternal::MultiDense(_))
                | QueryVector::RecommendBestScore(_)
                | QueryVector::RecommendSumScores(_)
                | QueryVector::Discover(_)
                | QueryVector::Context(_)
                | QueryVector::FeedbackNaive(_) => {
                    let mut found = view.search(&[query], None, top, params, query_context)?;
                    return Ok(found.pop().unwrap_or_default());
                }
            };
            if dense.len() != dim {
                return Err(OperationError::service_error(format!(
                    "ladder index of dimension {dim} got a query of dimension {}",
                    dense.len(),
                )));
            }

            let _timer = ScopeDurationMeasurer::new(telemetry);
            // The stored vectors of a cosine space are normalized, the query is not yet
            let normalized: Vec<f32>;
            let dense: &[f32] = match distance {
                Distance::Dot => dense,
                Distance::Cosine => {
                    let length = dot(dense, dense).sqrt();
                    normalized = if length > 0.0 {
                        dense.iter().map(|x| x / length).collect()
                    } else {
                        dense.clone()
                    };
                    &normalized
                }
                Distance::Euclid | Distance::Manhattan => {
                    return Err(OperationError::service_error(format!(
                        "ladder index does not support the {distance:?} distance"
                    )));
                }
            };

            let candidates = data.candidates(dense, top, knobs, is_deleted)?;
            let mut found = data.score_final(dense, candidates)?;
            found.sort_unstable_by_key(|found| std::cmp::Reverse(found.scored));
            found.truncate(top);

            match (id_source, query_context.resolved_points()) {
                (IdSource::Index, Some(resolved_points)) => {
                    let mut resolved_points = resolved_points.lock();
                    for Found { scored, point } in &found {
                        resolved_points.insert(scored.idx, *point);
                    }
                }
                (IdSource::Index, None) | (IdSource::Tracker, Some(_) | None) => {}
            }
            Ok(found.into_iter().map(|found| found.scored).collect())
        })
        .collect()
}
