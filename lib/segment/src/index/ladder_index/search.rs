use std::sync::atomic::{AtomicU64, Ordering};

use common::bitvec::{BitSlice, BitSliceExt as _, BitVec};
use common::condition_checker::ConditionChecker as _;
use common::generic_consts::Random;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::{ReadRange, UniversalRead};
use parking_lot::Mutex;

use super::cells::{Budget, CellQuery, Cells, Chosen, Listed, Passing};
use super::config::{PointMap, RECORD_ID_BYTES};
use super::data::LadderData;
use super::env::{FinalNesting, LadderSearchKnobs, filter_knobs};
use super::final_code::read_tail;
use super::matching::{Answers, first_matching};
use super::pca::dot;
use super::wide::{WideFilter, is_dear_to_list, listed_form};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::operation_time_statistics::{
    OperationDurationsAggregator, ScopeDurationMeasurer,
};
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::{QueryVector, VectorInternal};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::plain_vector_index::read_view::PlainVectorIndexReadView;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::types::{Distance, Filter, PointIdType, SearchParams, SeqNumberType};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

/// Own points of the probed leaves per result asked for, at least. Makes a large limit probe
/// more leaves than the probe count.
const LEAF_POINTS_PER_RESULT: usize = 16;

/// Records of one point at most: its own and its copies.
const MAX_RECORDS_PER_POINT: usize = 3;

/// The price of a request in bytes read: about what it is on S3 Express One Zone.
pub(super) const REQUEST_BYTES: usize = 50_000;

/// A search with a filter spends at most this many times what one without a filter does. It stops
/// when it covers what it looks for, long before that: at 10M points and 100 results a scattered 1 %
/// of the points take 2 times as much, and a filter that keeps out the points around the query 5
/// times. The more points there are, the more that is.
const FILTERED_COST: f64 = 8.0;

/// Points of a small result scored from their final codes, at most, when the points around the query
/// are the ones a filter keeps out. A larger result takes more of them anyway.
const CAREFUL_FINALS: usize = 100;

/// The final records of all points of a filter are read if that takes at most this many times the
/// requests for those of the best points alone.
const NARROW_REQUESTS: usize = 3;

/// Times a query asks a filter about its candidates, when fewer of them pass than it expected.
const MOST_LOOKS: usize = 3;

/// A query looks again if the share of the candidates that pass is below this part of what it
/// expected. In one look it expects at least that part of what it did in the one before.
const SHARE_AS_EXPECTED: f64 = 0.7;
const LEAST_SHARE_SEEN: f64 = 0.125;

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
    /// The records read: of the probed leaves, or the stage codes of the points of a filter.
    arena: Vec<u8>,
    /// Bytes of a record in `arena` and where its stage codes start.
    stride: usize,
    skip: usize,
    /// Point offset and the place of one of its records in `arena`, in no order.
    picked: Vec<(PointOffsetType, u32)>,
    /// The share of the best candidates that pass a filter that was asked about them.
    passing: Option<f64>,
}

/// Which points of the probed leaves a filter lets through.
enum LeafFilter<'a> {
    Everything,
    /// The points of the filter, by offset.
    Points(&'a BitSlice),
    /// Checks any point in RAM.
    Known(&'a OptimizedFilter<'a>),
    /// Asked about the best candidates only, and about the share `passing` of them passes. The
    /// search ends early when less than the share `least` does.
    Asked {
        filter: &'a OptimizedFilter<'a>,
        passing: f64,
        least: f64,
        answers: &'a mut Answers,
    },
}

/// The plans of a search, for [`filter_plan_counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPlanKind {
    Unfiltered,
    Points,
    PointCodes,
    RankedPoints,
    Records,
    Leaves,
    /// The payload index was asked about the best candidates.
    Asked,
    /// The same, but too few of them passed: the query looked again.
    AskedAgain,
}

const PLAN_KINDS: [FilterPlanKind; 8] = [
    FilterPlanKind::Unfiltered,
    FilterPlanKind::Points,
    FilterPlanKind::PointCodes,
    FilterPlanKind::RankedPoints,
    FilterPlanKind::Records,
    FilterPlanKind::Leaves,
    FilterPlanKind::Asked,
    FilterPlanKind::AskedAgain,
];

static PLAN_COUNTS: [AtomicU64; PLAN_KINDS.len()] = [const { AtomicU64::new(0) }; PLAN_KINDS.len()];

/// Queries answered so far in this process, by plan. For benchmarks: tells which plan the
/// filters of a run took.
pub fn filter_plan_counts() -> [(FilterPlanKind, u64); PLAN_KINDS.len()] {
    PLAN_KINDS.map(|kind| (kind, PLAN_COUNTS[kind as usize].load(Ordering::Relaxed)))
}

/// How a search honours its filter.
enum FilterPlan<'a, P> {
    /// No filter.
    Unfiltered,
    /// The filter leaves few points, or a few runs of them: their final records are read, whatever
    /// their leaves.
    Points(Vec<PointOffsetType>),
    /// The points of the filter lie in fewer runs of offsets than there are leaves to probe:
    /// their stage codes are read by offset, then the final records of the best.
    PointCodes(Vec<PointOffsetType>),
    /// The points of the filter are listed and scattered, and their records are known. Every query
    /// reads the records of the points that are likely near it.
    Records(ListedRecords<'a>),
    /// As the one before, in an index that does not know the records. Every query probes the
    /// leaves that hold the points, or reads the stage codes of the points of the best leaves by
    /// offset.
    Listed(ListedPoints),
    /// The points are too many to look their records up: more is read, as many times as the filter
    /// thins the points out, within the byte budget.
    Leaves {
        filter: WideFilter<'a, P>,
        probe: usize,
        /// The share of all points that pass the filter.
        passing: f64,
    },
}

/// The points of a filter, and where their records are.
struct ListedRecords<'a> {
    cells: &'a Cells,
    listed: Listed,
    /// The points by offset.
    bits: BitVec,
    /// Points of the filter whose chances are estimated.
    pool: usize,
    budget: Budget,
}

/// The points of a filter, and where they are among the leaves.
struct ListedPoints {
    /// Ascending offsets.
    points: Vec<PointOffsetType>,
    /// The same by offset.
    bits: BitVec,
    /// Points of the filter in every leaf, by their own leaf.
    leaf_points: Vec<u32>,
    /// Points of the filter a query wants in the leaves it probes, and the most leaves it probes.
    target: usize,
    max_leaves: usize,
    /// Stage codes of single points a query reads at most.
    point_requests: usize,
    /// Copies of points of the filter that a leaf holds on top of its own points, on average.
    copies_per_leaf: f64,
}

/// The leaves a search reads.
enum LeafChoice<'a> {
    /// The best cells, within `budget`: the first look is at `first_leaves` leaves. The best `probe`
    /// leaves if the index has no cells. The budget wants records that pass the filter, and the
    /// share `passing` of all points does.
    Cells {
        probe: usize,
        first_leaves: usize,
        budget: Budget,
        passing: f64,
    },
    /// These.
    These(Vec<u32>),
    /// Not whole leaves but the records of the points of a filter.
    Records(&'a ListedRecords<'a>),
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
    /// One read round: the records of the leaves or of their best cells. Estimates are dot products, so
    /// the scale of `query` does not change the order. With a `filter`, only points that pass
    /// it get past the first stage.
    fn candidates(
        &self,
        query: &[f32],
        top: usize,
        leaves: LeafChoice<'_>,
        knobs: &LadderSearchKnobs,
        is_deleted: impl Fn(PointOffsetType) -> bool,
        filter: LeafFilter<'_>,
    ) -> OperationResult<Candidates> {
        let leaf_count = self.config.leaf_count;
        if leaf_count == 0 || self.config.record_count == 0 {
            return Ok(Candidates {
                arena: Vec::new(),
                stride: self.config.record_bytes(),
                skip: RECORD_ID_BYTES,
                picked: Vec::new(),
                passing: None,
            });
        }
        let passes = |id: PointOffsetType| match &filter {
            LeafFilter::Everything
            | LeafFilter::Asked {
                filter: _,
                passing: _,
                least: _,
                answers: _,
            } => true,
            LeafFilter::Points(points) => points.get_bit(id as usize).unwrap_or(false),
            LeafFilter::Known(filter) => filter.check_infallible(id),
        };

        // Leaves by the dot product with their coded centroid
        let dots = self
            .coder
            .dots(query, self.coder.coded().max(self.router.dirs()));
        let best = |probe: usize| {
            self.router.route(
                &dots,
                dot(query, self.coder.mean()),
                probe.clamp(1, leaf_count),
            )
        };
        let mut care = 1.0;
        let read = match leaves {
            LeafChoice::These(leaves) => self.records_of_leaves(leaves),
            LeafChoice::Records(listed) => self.listed_records(query, &dots, listed),
            LeafChoice::Cells {
                probe,
                first_leaves,
                mut budget,
                passing,
            } => {
                // Where the filter can be checked in RAM, how much of each cell passes is known
                let points = match &filter {
                    LeafFilter::Known(_) if first_leaves > 0 => self.cell_points()?,
                    LeafFilter::Known(_)
                    | LeafFilter::Everything
                    | LeafFilter::Points(_)
                    | LeafFilter::Asked {
                        filter: _,
                        passing: _,
                        least: _,
                        answers: _,
                    } => None,
                };
                let alive = |id: PointOffsetType| !is_deleted(id) && passes(id);
                let passing_points = points.map(|points| Passing {
                    points,
                    passes: &alive,
                    everywhere: passing as f32,
                });
                if passing_points.is_none() {
                    budget.wanted /= passing;
                }
                let chosen =
                    self.best_cells(query, &dots, first_leaves, budget, passing_points.as_ref());
                if chosen.ranges.is_empty() {
                    self.records_of_leaves(best(probe))
                } else {
                    care = chosen.care;
                    chosen.ranges
                }
            }
        };

        // Neighboring records in one range
        let record_bytes = self.config.record_bytes();
        let mut ranges: Vec<(u32, u32)> = Vec::with_capacity(read.len());
        for (start, end) in read {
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
        let mut codes = self.coder.query(query, &dots);
        let mut first: Vec<(f32, PointOffsetType, u32)> = Vec::with_capacity(total_records);
        for (index, record) in arena.chunks_exact(record_bytes).enumerate() {
            let (id, stages) = record.split_at(RECORD_ID_BYTES);
            let id = PointOffsetType::from_le_bytes([id[0], id[1], id[2], id[3]]);
            if is_deleted(id) || !passes(id) {
                continue;
            }
            first.push((codes.est1(&stages[..stage0_bytes]), id, index as u32));
        }

        // Second stage: the best of the first, one record per point. The copies of a point carry
        // the same codes, so the best `n` points are among the best `MAX_RECORDS_PER_POINT * n`
        // records.
        // Far from the query many points are about as near to it, and the codes tell less
        let mut second_count = knobs.stage2_factor.saturating_mul(top).max(top);
        second_count = (second_count as f64 * care) as usize;
        // Of those that are yet to pass a filter, as many more
        if let LeafFilter::Asked {
            filter: _,
            passing,
            least: _,
            answers: _,
        } = &filter
        {
            second_count = (second_count as f64 / passing).ceil() as usize;
        }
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
        let final_count =
            final_count.max(((final_count as f64 * care) as usize).min(CAREFUL_FINALS));
        let mut passing_share = None;
        match filter {
            LeafFilter::Everything | LeafFilter::Points(_) | LeafFilter::Known(_) => {
                if final_count < second.len() {
                    second.select_nth_unstable_by(final_count - 1, |a, b| b.0.total_cmp(&a.0));
                    second.truncate(final_count);
                }
            }
            LeafFilter::Asked {
                filter,
                passing,
                least,
                answers,
            } => {
                second.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
                let ids = second.iter().map(|&(_, id, _)| id);
                let (places, asked) =
                    first_matching(filter, ids, final_count, passing, least, answers)?;
                passing_share = Some(places.len() as f64 / asked.max(1) as f64);
                second = places.into_iter().map(|place| second[place]).collect();
            }
        }
        let picked = second
            .into_iter()
            .map(|(_, id, index)| (id, index))
            .collect();
        Ok(Candidates {
            arena,
            stride: record_bytes,
            skip: RECORD_ID_BYTES,
            picked,
            passing: passing_share,
        })
    }

    /// The records `(first, end)` of every one of `leaves`, ascending.
    fn records_of_leaves(&self, mut leaves: Vec<u32>) -> Vec<(u32, u32)> {
        leaves.sort_unstable();
        leaves
            .into_iter()
            .map(|leaf| {
                let leaf = leaf as usize;
                (self.leaf_offsets[leaf], self.leaf_offsets[leaf + 1])
            })
            .collect()
    }

    /// The cells worth reading for `query` within `budget`. None when there are no cells, when
    /// `first_leaves` is 0, or when no cell is worth it.
    fn best_cells(
        &self,
        query: &[f32],
        dots: &[f32],
        first_leaves: usize,
        budget: Budget,
        passing: Option<&Passing<'_>>,
    ) -> Chosen {
        let Some(cells) = &self.cells else {
            return Chosen::default();
        };
        if first_leaves == 0 {
            return Chosen::default();
        }
        let leaf_scores = self.router.scores(dots, dot(query, self.coder.mean()));
        cells.choose(
            &CellQuery {
                dots,
                length: dot(query, query).sqrt(),
                leaf_scores: &leaf_scores,
                tree: self.coder.tree(),
            },
            first_leaves,
            budget,
            passing,
        )
    }

    /// The records `(first, end)` worth reading for the points of a filter nearest to `query`,
    /// ascending.
    fn listed_records(
        &self,
        query: &[f32],
        dots: &[f32],
        listed: &ListedRecords<'_>,
    ) -> Vec<(u32, u32)> {
        let leaf_scores = self.router.scores(dots, dot(query, self.coder.mean()));
        listed.cells.choose_listed(
            &CellQuery {
                dots,
                length: dot(query, query).sqrt(),
                leaf_scores: &leaf_scores,
                tree: self.coder.tree(),
            },
            &listed.listed,
            listed.pool,
            listed.budget,
        )
    }

    /// The leaves that hold points of a filter, the best for `query` first: as many as hold
    /// `target` of the points, `max_leaves` at most. `leaf_points` counts the points of the
    /// filter in every leaf. Returns the leaves and the points of the filter they hold. Reads
    /// nothing.
    fn leaves_with_points(
        &self,
        query: &[f32],
        leaf_points: &[u32],
        target: usize,
        max_leaves: usize,
    ) -> (Vec<u32>, usize) {
        let max_leaves = max_leaves.max(1);
        let dots = self.coder.dots(query, self.router.dirs());
        let scores = self.router.scores(&dots, dot(query, self.coder.mean()));
        let mut ranked: Vec<(f32, u32)> = leaf_points
            .iter()
            .zip(&scores)
            .enumerate()
            .filter(|&(_, (&points, _))| points > 0)
            .map(|(leaf, (_, &score))| (score, leaf as u32))
            .collect();
        if max_leaves < ranked.len() {
            ranked.select_nth_unstable_by(max_leaves - 1, |a, b| b.0.total_cmp(&a.0));
            ranked.truncate(max_leaves);
        }
        ranked.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
        let mut leaves = Vec::new();
        let mut covered = 0usize;
        for (_, leaf) in ranked {
            leaves.push(leaf);
            covered += leaf_points[leaf as usize] as usize;
            if covered >= target {
                break;
            }
        }
        (leaves, covered)
    }

    /// The `count` of `points` whose own leaves rank best for `query`, by ascending offset.
    /// Reads nothing but, once, the map of points to leaves.
    fn points_of_best_leaves(
        &self,
        query: &[f32],
        points: &[PointOffsetType],
        count: usize,
    ) -> OperationResult<Vec<PointOffsetType>> {
        let count = count.max(1);
        let dots = self.coder.dots(query, self.router.dirs());
        let scores = self.router.scores(&dots, dot(query, self.coder.mean()));
        let mut ranked: Vec<(f32, PointOffsetType)> = points
            .iter()
            .zip(self.leaves_of(points)?)
            .filter_map(|(&id, leaf)| Some((*scores.get(leaf?)?, id)))
            .collect();
        if count < ranked.len() {
            ranked.select_nth_unstable_by(count - 1, |a, b| b.0.total_cmp(&a.0));
            ranked.truncate(count);
        }
        let mut best: Vec<PointOffsetType> = ranked.into_iter().map(|(_, id)| id).collect();
        best.sort_unstable();
        Ok(best)
    }

    /// The best of `points` (ascending offsets) by their stage codes, read by offset. One read
    /// round: a range per run of consecutive offsets.
    fn point_candidates(
        &self,
        query: &[f32],
        top: usize,
        knobs: &LadderSearchKnobs,
        points: &[PointOffsetType],
    ) -> OperationResult<Candidates> {
        let stride = self.config.point_code_bytes();
        let [stage0_bytes, _] = self.config.stage_bytes;
        let runs = runs(points);
        let mut arena = vec![0u8; points.len() * stride];
        self.point_codes
            .read_batch::<Random, u8, (usize, usize), OperationError>(
                runs.iter().map(|&(start, count)| {
                    let range = ReadRange::new(
                        u64::from(points[start]) * stride as u64,
                        (count * stride) as u64,
                    );
                    ((start, count), range)
                }),
                Random,
                |(start, count), bytes| {
                    arena[start * stride..(start + count) * stride].copy_from_slice(bytes);
                    Ok(())
                },
            )?;

        let dots = self.coder.dots(query, self.coder.coded());
        let mut codes = self.coder.query(query, &dots);
        // First stage for every point, second for the best of the first
        let mut first: Vec<(f32, PointOffsetType, u32)> = arena
            .chunks_exact(stride)
            .zip(points)
            .enumerate()
            .map(|(index, (stages, &id))| (codes.est1(&stages[..stage0_bytes]), id, index as u32))
            .collect();
        let second_count = knobs.stage2_factor.saturating_mul(top).max(top);
        if second_count < first.len() {
            first.select_nth_unstable_by(second_count - 1, |a, b| b.0.total_cmp(&a.0));
            first.truncate(second_count);
        }
        let mut scored: Vec<(f32, PointOffsetType, u32)> = first
            .into_iter()
            .map(|(_, id, index)| {
                let stages = &arena[index as usize * stride..][..stride];
                let (stage0, stage1) = stages.split_at(stage0_bytes);
                let estimate = self.coder.estimate(&mut codes, &[stage0, stage1]);
                (estimate, id, index)
            })
            .collect();
        let final_count = knobs.rescore_factor.saturating_mul(top).max(top);
        if final_count < scored.len() {
            scored.select_nth_unstable_by(final_count - 1, |a, b| b.0.total_cmp(&a.0));
            scored.truncate(final_count);
        }
        let picked = scored
            .into_iter()
            .map(|(_, id, index)| (id, index))
            .collect();
        Ok(Candidates {
            arena,
            stride,
            skip: 0,
            picked,
            passing: None,
        })
    }

    /// Scores the points `picked` from their final records. One read round: a range per run of
    /// consecutive point offsets.
    ///
    /// With nested final codes, a point comes with the place of its stage codes among the
    /// records already read: they hold the top bits of its final codes.
    fn score_final(&self, query: &[f32], candidates: Candidates) -> OperationResult<Vec<Found>> {
        let Candidates {
            arena,
            stride,
            skip,
            mut picked,
            passing: _,
        } = candidates;
        let [stage0_bytes, stage1_bytes] = self.config.stage_bytes;
        let record_bytes = self.config.final_record_bytes();
        let code_bytes = self.config.final_code_bytes;
        let final_query = self.final_coder.query(query);
        picked.retain(|&(id, _)| (id as usize) < self.config.final_slots);
        picked.sort_unstable();
        picked.dedup_by_key(|&mut (id, _)| id);
        let offsets: Vec<PointOffsetType> = picked.iter().map(|&(id, _)| id).collect();
        let runs = runs(&offsets);
        let mut prefixes = match self.config.final_nesting {
            FinalNesting::InStageRecords => vec![0u8; self.coder.coded()],
            FinalNesting::SelfContained => Vec::new(),
        };
        let mut found = Vec::with_capacity(picked.len());
        self.finals
            .read_batch::<Random, u8, (usize, usize), OperationError>(
                runs.iter().map(|&(start, count)| {
                    let range = ReadRange::new(
                        u64::from(picked[start].0) * record_bytes as u64,
                        (count * record_bytes) as u64,
                    );
                    ((start, count), range)
                }),
                Random,
                |(start, count), records| {
                    let points = &picked[start..start + count];
                    for (record, &(idx, index)) in records.chunks_exact(record_bytes).zip(points) {
                        match self.config.final_nesting {
                            FinalNesting::InStageRecords => {
                                let stages = arena
                                    .get(index as usize * stride + skip..)
                                    .and_then(|rest| rest.get(..stage0_bytes + stage1_bytes))
                                    .ok_or_else(|| {
                                        OperationError::service_error(
                                            "nested final codes need the leaf record of the point",
                                        )
                                    })?;
                                let (stage0, stage1) = stages.split_at(stage0_bytes);
                                self.coder.prefixes(&[stage0, stage1], &mut prefixes);
                            }
                            FinalNesting::SelfContained => {}
                        }
                        let (codes, tail) = record.split_at(code_bytes);
                        // A leaf record or a payload index points at an offset without a
                        // point only if the files disagree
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
                    }
                    Ok(())
                },
            )?;
        Ok(found)
    }
}

/// `(first place, points)` of every run of consecutive offsets in the ascending `points`.
fn runs(points: &[PointOffsetType]) -> Vec<(usize, usize)> {
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for (place, &id) in points.iter().enumerate() {
        match runs.last_mut() {
            Some((start, count)) if points[*start] as usize + *count == id as usize => {
                *count += 1;
            }
            Some(_) | None => runs.push((place, 1)),
        }
    }
    runs
}

/// Search of a segment with a ladder index: nearest dense queries go through the ladder, exact
/// and other queries through the plain scan of `view`.
///
/// The ladder reads its own files and, for a filter, the payload index. Its scores are
/// estimates from the final codes, as a quantized search without rescoring gives.
///
/// A filter is planned from its expected cardinality, see [`FilterPlan`]. The points of a narrow one
/// are listed before any point is scored. A wide one is listed too, or the payload index is asked
/// about the best candidates, whichever is cheaper, see [`WideFilter`].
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
    if exact || top == 0 {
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

    let indexed = data.config.indexed_vector_count.max(1);
    let leaf_points_mean = indexed.div_ceil(data.config.leaf_count.max(1)).max(1);
    // `hnsw_ef` of a request stands in for the number of leaves to probe: the index answers
    // where an HNSW would, and this is the knob of that request for the search width
    let probe_leaves = params
        .and_then(|params| params.hnsw_ef)
        .unwrap_or(knobs.probe_leaves)
        .max(1);
    let base_probe = probe_leaves.max(
        top.saturating_mul(LEAF_POINTS_PER_RESULT)
            .div_ceil(leaf_points_mean),
    );

    let filter_knobs = filter_knobs();
    let leaf_bytes = (data.config.record_count * data.config.record_bytes())
        .div_ceil(data.config.leaf_count.max(1))
        .max(1);
    // The most leaves a search reads, and the price of that
    let most_leaves = (filter_knobs.leaf_bytes / leaf_bytes).max(base_probe);
    let request = REQUEST_BYTES as f64 / data.config.record_bytes() as f64;
    let most_cost =
        most_leaves as f64 * (leaf_bytes as f64 / data.config.record_bytes() as f64 + request);
    // A request for twice the width is content to miss half as many of the records
    let width = probe_leaves as f64 / knobs.probe_leaves.max(1) as f64;
    let coverage_of = |thousandths: usize| {
        let missed = 1.0 - thousandths as f64 / 1000.0;
        1.0 - (missed / width).clamp(0.0, 0.5)
    };
    // An index of a few leaves is read whole
    let first_leaves = |probe: usize| {
        if base_probe < data.config.leaf_count {
            probe.saturating_mul(knobs.cell_pool)
        } else {
            0
        }
    };
    let records_per_point = data.config.record_count as f64 / indexed as f64;
    // The budget of a search that reads cells of the leaves
    let cells_budget = Budget {
        request,
        cost: most_cost,
        wanted: top as f64 * records_per_point,
        coverage: coverage_of(knobs.coverage),
    };

    let wide_form: Filter;
    let plan = match filter {
        None => FilterPlan::Unfiltered,
        Some(filter) => {
            let cardinality = view.payload_index.estimate_cardinality(filter)?;
            // As many more leaves as the filter thins the points out
            let wanted_for =
                |points: usize| base_probe.saturating_mul(indexed.div_ceil(points.max(1)));
            // The points are listed if their stage codes fit the budget of the leaves, or if
            // the leaves the filter wants do not fit it and the list itself does: the search
            // then needs to know which leaves hold points of the filter
            let by_codes = filter_knobs.leaf_bytes / data.config.point_code_bytes().max(1);
            let by_list = filter_knobs.leaf_bytes / size_of::<PointOffsetType>();
            let passing = (cardinality.exp.max(1) as f64 / indexed as f64).min(1.0);
            let points = view.id_tracker.available_point_count();
            let to_pass = knobs.rescore_factor.saturating_mul(top);
            let payload_index = &view.payload_index;
            let listed = (cardinality.exp <= by_codes
                || (wanted_for(cardinality.exp) > most_leaves && cardinality.exp <= by_list))
                && !is_dear_to_list(
                    payload_index,
                    filter,
                    &cardinality,
                    points,
                    to_pass,
                    passing,
                )?;
            if listed {
                let is_stopped = query_context.is_stopped();
                let mut points = view.payload_index.query_points(filter, &is_stopped)?;
                points.retain(|&id| !is_deleted(id) && (id as usize) < data.config.final_slots);
                points.sort_unstable();
                points.dedup();
                // What picks the records to read, in an index that knows those of the points
                let cells = match data.config.point_map {
                    PointMap::Records => data.cells.as_ref().filter(|_| knobs.cell_pool > 0),
                    PointMap::Leaves => None,
                };
                let narrow_points = filter_knobs.narrow_bytes / data.config.final_record_bytes();
                let narrow_requests = knobs
                    .rescore_factor
                    .saturating_mul(top)
                    .saturating_mul(NARROW_REQUESTS);
                let narrow = match data.config.final_nesting {
                    FinalNesting::SelfContained => {
                        points.len() <= narrow_points
                            && (cells.is_none() || runs(&points).len() <= narrow_requests)
                    }
                    // A final record cannot be scored without the stage codes of its point
                    FinalNesting::InStageRecords => false,
                };
                let probe = wanted_for(points.len()).min(most_leaves);
                let bits_of = |points: &[PointOffsetType]| {
                    let mut bits = BitVec::repeat(false, data.config.final_slots);
                    for &id in points {
                        bits.set(id as usize, true);
                    }
                    bits
                };
                let few_runs =
                    |most: usize| points.len() <= by_codes && runs(&points).len() <= most;
                // The records are looked up in a map of all points: not for a few points, nor for a
                // few runs of them, whose stage codes take as few requests
                let records = match cells {
                    Some(cells) if !narrow && !few_runs(base_probe) => data
                        .records_of_points(&points)?
                        .map(|records| (cells, records)),
                    Some(_) | None => None,
                };
                if narrow {
                    FilterPlan::Points(points)
                } else if let Some((cells, records)) = records {
                    FilterPlan::Records(ListedRecords {
                        cells,
                        listed: Listed::new(records, cells),
                        bits: bits_of(&points),
                        // Of the points of the filter as many as the first look of a search
                        // without one is at
                        pool: base_probe
                            .saturating_mul(leaf_points_mean)
                            .saturating_mul(knobs.cell_pool),
                        budget: Budget {
                            request,
                            cost: FILTERED_COST * most_cost,
                            wanted: top as f64,
                            coverage: coverage_of(filter_knobs.coverage),
                        },
                    })
                } else if few_runs(probe.max(filter_knobs.point_requests)) {
                    FilterPlan::PointCodes(points)
                } else {
                    let mut leaf_points = vec![0u32; data.config.leaf_count];
                    for leaf in data.leaves_of(&points)?.flatten() {
                        if let Some(count) = leaf_points.get_mut(leaf) {
                            *count += 1;
                        }
                    }
                    let copies = data.config.record_count.saturating_sub(indexed);
                    let copies_per_leaf = copies as f64 / data.config.leaf_count.max(1) as f64
                        * (points.len() as f64 / indexed as f64);
                    FilterPlan::Listed(ListedPoints {
                        bits: bits_of(&points),
                        points,
                        leaf_points,
                        // As many points of the filter as a search without one sees points
                        target: base_probe.saturating_mul(leaf_points_mean),
                        max_leaves: most_leaves,
                        point_requests: filter_knobs.point_requests,
                        copies_per_leaf,
                    })
                }
            } else {
                wide_form = listed_form(payload_index, filter, points)?;
                FilterPlan::Leaves {
                    filter: WideFilter::new(
                        payload_index,
                        filter,
                        &wide_form,
                        to_pass,
                        passing,
                        filter_knobs.wide_answers,
                    )?,
                    probe: wanted_for(cardinality.exp).min(most_leaves),
                    passing,
                }
            }
        }
    };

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

            let (kind, candidates) = match &plan {
                FilterPlan::Unfiltered => (
                    FilterPlanKind::Unfiltered,
                    data.candidates(
                        dense,
                        top,
                        LeafChoice::Cells {
                            probe: base_probe,
                            first_leaves: first_leaves(base_probe),
                            budget: cells_budget,
                            passing: 1.0,
                        },
                        knobs,
                        is_deleted,
                        LeafFilter::Everything,
                    )?,
                ),
                // No stage codes: the final codes of this plan are self-contained
                FilterPlan::Points(points) => (
                    FilterPlanKind::Points,
                    Candidates {
                        arena: Vec::new(),
                        stride: 0,
                        skip: 0,
                        picked: points.iter().map(|&id| (id, u32::MAX)).collect(),
                        passing: None,
                    },
                ),
                FilterPlan::PointCodes(points) => (
                    FilterPlanKind::PointCodes,
                    data.point_candidates(dense, top, knobs, points)?,
                ),
                FilterPlan::Records(listed) => (
                    FilterPlanKind::Records,
                    data.candidates(
                        dense,
                        top,
                        LeafChoice::Records(listed),
                        knobs,
                        is_deleted,
                        LeafFilter::Points(&listed.bits),
                    )?,
                ),
                FilterPlan::Listed(listed) => {
                    let (leaves, covered) = data.leaves_with_points(
                        dense,
                        &listed.leaf_points,
                        listed.target,
                        listed.max_leaves,
                    );
                    let by_offset = listed.point_requests.min(listed.points.len());
                    // Points of the filter in these leaves: their own and, about, copies of others
                    let in_leaves =
                        covered + (leaves.len() as f64 * listed.copies_per_leaf) as usize;
                    if covered < listed.target && in_leaves < by_offset {
                        // The leaves within the budget hold fewer of the points than a read by
                        // offset reaches
                        let best = data.points_of_best_leaves(dense, &listed.points, by_offset)?;
                        (
                            FilterPlanKind::RankedPoints,
                            data.point_candidates(dense, top, knobs, &best)?,
                        )
                    } else {
                        (
                            FilterPlanKind::Leaves,
                            data.candidates(
                                dense,
                                top,
                                LeafChoice::These(leaves),
                                knobs,
                                is_deleted,
                                LeafFilter::Points(&listed.bits),
                            )?,
                        )
                    }
                }
                FilterPlan::Leaves {
                    filter,
                    probe,
                    passing,
                } => {
                    let look = |leaf_filter: LeafFilter<'_>, passing: f64| {
                        data.candidates(
                            dense,
                            top,
                            LeafChoice::Cells {
                                probe: *probe,
                                first_leaves: first_leaves(*probe),
                                budget: Budget {
                                    request: cells_budget.request,
                                    cost: FILTERED_COST * cells_budget.cost,
                                    wanted: cells_budget.wanted,
                                    coverage: cells_budget.coverage,
                                },
                                passing,
                            },
                            knobs,
                            is_deleted,
                            leaf_filter,
                        )
                    };
                    match filter.asked() {
                        Some(asked) => {
                            let mut passing = *passing;
                            let mut kind = FilterPlanKind::Asked;
                            let mut looks = 1;
                            let mut answers = Answers::default();
                            loop {
                                let least = if looks < MOST_LOOKS || filter.can_list() {
                                    SHARE_AS_EXPECTED * passing
                                } else {
                                    0.0
                                };
                                let leaf_filter = LeafFilter::Asked {
                                    filter: asked,
                                    passing,
                                    least,
                                    answers: &mut answers,
                                };
                                let found = look(leaf_filter, passing)?;
                                let share = found.passing.unwrap_or(1.0);
                                if share >= least {
                                    break (kind, found);
                                }
                                // The filter keeps out more of the points near this query than
                                // elsewhere
                                kind = FilterPlanKind::AskedAgain;
                                if (looks == MOST_LOOKS || !filter.is_cheaper_to_ask(share))
                                    && let Some(known) = filter.known()?
                                {
                                    break (kind, look(LeafFilter::Known(known), passing)?);
                                }
                                passing = share.max(LEAST_SHARE_SEEN * passing);
                                looks += 1;
                            }
                        }
                        None => {
                            let known = filter.known()?.ok_or_else(|| {
                                OperationError::service_error(
                                    "a filter without lists has to be asked about points",
                                )
                            })?;
                            (
                                FilterPlanKind::Leaves,
                                look(LeafFilter::Known(known), *passing)?,
                            )
                        }
                    }
                }
            };
            PLAN_COUNTS[kind as usize].fetch_add(1, Ordering::Relaxed);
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
