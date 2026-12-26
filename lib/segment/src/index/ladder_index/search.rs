use std::cell::OnceCell;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

use common::bitvec::{BitSlice, BitSliceExt as _};
use common::condition_checker::{ConditionChecker as _, Rest, Select};
use common::generic_consts::Random;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::{ReadRange, UniversalRead};
use parking_lot::Mutex;

use super::cells::{Budget, CellQuery, Chosen, Passes, Passing};
use super::codes::QueryCodes;
use super::config::{PLACE_BYTES, RECORD_ID_BYTES, RECORD_STAGES};
use super::coverage::coverage_for;
use super::data::LadderData;
use super::env::{LadderSearchKnobs, filter_knobs};
use super::estimates::Estimates;
use super::final_code::read_tail;
use super::matching::{Ask, Looks, expected_to_ask, look_until_enough, pick_finals};
use super::pca::dot;
use super::points_plan::{Limits, ListedRecords, PointsPlan, offsets, spans};
use super::split::{DeletedPoints, Known, Split, SplitFilter, has_conditions, split_filter};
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
pub(super) struct Candidates {
    /// The places of the final records of points, and the points, in no order.
    placed: Vec<(u32, PointOffsetType)>,
    /// The share of the best candidates that pass a filter that was asked about them.
    passing: Option<f64>,
}

/// Records in RAM: of the probed leaves, or the stage codes of the points of a filter.
pub(super) struct Arena<'a> {
    pub(super) bytes: &'a [u8],
    /// Bytes of a record, and of them those before the place of the final record. The stage codes
    /// come after it.
    pub(super) stride: usize,
    pub(super) skip: usize,
}

impl Arena<'_> {
    /// The place of the final record of the point of record `index`, and its stage codes.
    fn record(&self, index: u32) -> (u32, &[u8]) {
        let record = &self.bytes[index as usize * self.stride..][..self.stride];
        let (place, stages) = record[self.skip..].split_at(PLACE_BYTES);
        let place = u32::from_le_bytes([place[0], place[1], place[2], place[3]]);
        (place, stages)
    }
}

/// Which points of the probed leaves a filter lets through.
pub(super) enum LeafFilter<'a> {
    Everything,
    /// The points of the filter, by offset.
    Points(&'a BitSlice),
    /// Checks any point in RAM.
    Known(Known<'a>),
}

/// The plans of a search, for [`filter_plan_counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPlanKind {
    Unfiltered,
    PointCodes,
    Records,
    Leaves,
    /// The payload index was asked about the best candidates.
    Asked,
    /// Some conditions of the filter gave a list of points, and the payload index was asked about the
    /// best of those.
    AskedOfListed,
    /// The same, but too few of them passed: the query looked again.
    AskedAgain,
}

const PLAN_KINDS: [FilterPlanKind; 7] = [
    FilterPlanKind::Unfiltered,
    FilterPlanKind::PointCodes,
    FilterPlanKind::Records,
    FilterPlanKind::Leaves,
    FilterPlanKind::Asked,
    FilterPlanKind::AskedOfListed,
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
    /// The points that pass are listed, or those that pass the conditions worth listing.
    Points {
        plan: PointsPlan,
        rest: Option<Box<YetToAsk<'a, P>>>,
    },
    /// The points are too many to look their records up: more is read, as many times as the filter
    /// thins the points out, within the byte budget.
    Leaves {
        filter: Box<SplitFilter<'a, P>>,
        probe: usize,
        /// The share of all points that pass the conditions that are listed.
        passing: f64,
    },
}

/// What the payload index is yet to be asked about listed points.
struct YetToAsk<'a, P> {
    points: Vec<PointOffsetType>,
    filter: SplitFilter<'a, P>,
    /// The plan for the points that pass everything, once the other conditions had to be listed.
    all_listed: OnceCell<PointsPlan>,
}

/// What a search reads of the leaves.
pub(super) enum LeafChoice<'a> {
    /// The best cells, within `budget`: the first look is at `first_leaves` leaves. The best `probe`
    /// leaves if that is 0, or if no cell is worth it. The budget wants records that pass the filter
    /// of the leaves, and the share `passing` of all points does.
    Cells {
        probe: usize,
        first_leaves: usize,
        budget: Budget,
        passing: f64,
    },
    /// The records of the points of a filter.
    Records(&'a ListedRecords),
}

/// A point scored from its final record.
#[derive(Clone, Copy)]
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
    /// it get past the first stage. Of those the payload index is asked about the best, if there is
    /// something to `ask`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn candidates(
        &self,
        query: &[f32],
        top: usize,
        leaves: LeafChoice<'_>,
        knobs: &LadderSearchKnobs,
        is_deleted: impl Fn(PointOffsetType) -> bool,
        filter: LeafFilter<'_>,
        ask: Option<Ask<'_>>,
    ) -> OperationResult<Candidates> {
        // Of the points that pass the filter, as many more are looked for as fail the question
        let thinned = ask.as_ref().map_or(1.0, |ask| 1.0 / ask.passing);
        let leaf_count = self.config.leaf_count;
        if leaf_count == 0 || self.config.record_count == 0 {
            return Ok(Candidates {
                placed: Vec::new(),
                passing: None,
            });
        }
        let alive = match &filter {
            LeafFilter::Known(known) => known.alive(),
            LeafFilter::Everything | LeafFilter::Points(_) => None,
        };
        let may_return = |id: PointOffsetType| match (&filter, alive) {
            (_, Some(alive)) => alive.has(id),
            (LeafFilter::Everything, None) => !is_deleted(id),
            (LeafFilter::Points(points), None) => {
                points.get_bit(id as usize).unwrap_or(false) && !is_deleted(id)
            }
            (LeafFilter::Known(known), None) => !is_deleted(id) && known.passes(id),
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
            LeafChoice::Records(listed) => {
                let chosen = self.listed_records(query, &dots, listed, thinned);
                care = chosen.care;
                chosen.ranges
            }
            LeafChoice::Cells {
                probe,
                first_leaves,
                mut budget,
                passing,
            } => {
                // Where the filter can be checked in RAM, how much of each cell passes is known
                let points = match &filter {
                    LeafFilter::Known(_) if first_leaves > 0 => Some(self.cell_points()?),
                    LeafFilter::Known(_) | LeafFilter::Everything | LeafFilter::Points(_) => None,
                };
                let passing_points = points.map(|points| Passing {
                    points,
                    passes: alive.map_or(Passes::Check(&may_return), Passes::Bits),
                    everywhere: passing as f32,
                });
                budget.wanted *= thinned;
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
        let arena = Arena {
            bytes: &arena,
            stride: record_bytes,
            skip: RECORD_ID_BYTES,
        };
        let codes = self.coder.query(query, &dots);
        let mut first: Vec<(f32, PointOffsetType, u32)> = Vec::with_capacity(total_records);
        for (index, record) in (0u32..).zip(arena.bytes.chunks_exact(record_bytes)) {
            let id = PointOffsetType::from_le_bytes([record[0], record[1], record[2], record[3]]);
            if may_return(id) {
                first.push((codes.est1(self.stages(&arena, index)[0]), id, index));
            }
        }

        // The best of them go on, one record per point. The copies of a point carry the same codes, so
        // the best `n` points are among the best `MAX_RECORDS_PER_POINT * n` records.
        // Far from the query many points are about as near to it, and the codes tell less.
        // Of those that are yet to pass a question, as many more
        let second_count = (knobs.second_count(top) as f64 * care * thinned).ceil() as usize;
        let keep = second_count.saturating_mul(MAX_RECORDS_PER_POINT);
        if keep < first.len() {
            first.select_nth_unstable_by(keep - 1, |a, b| b.0.total_cmp(&a.0));
            first.truncate(keep);
        }
        first.sort_unstable_by_key(|&(_, id, _)| id);
        first.dedup_by_key(|&mut (_, id, _)| id);
        let final_count = knobs.final_count(top);
        let final_count =
            final_count.max(((final_count as f64 * care) as usize).min(CAREFUL_FINALS));
        self.best_candidates(&codes, &arena, first, second_count, final_count, ask)
    }

    /// The codes of every stage of the point of record `index`.
    pub(super) fn stages<'a>(&self, arena: &'a Arena<'_>, index: u32) -> [&'a [u8]; RECORD_STAGES] {
        let (_, stages) = arena.record(index);
        let [stage0_bytes, _] = self.config.stage_bytes;
        let (stage0, stage1) = stages.split_at(stage0_bytes);
        [stage0, stage1]
    }

    /// The best points for the final stage: `first` are points with their estimates by the first stage
    /// and the indexes of their records in `arena`. The best `second_count` of them get an estimate by
    /// the second, and the best `final_count` of these that pass what there is to `ask` go on.
    pub(super) fn best_candidates(
        &self,
        codes: &QueryCodes,
        arena: &Arena<'_>,
        mut first: Vec<(f32, PointOffsetType, u32)>,
        second_count: usize,
        final_count: usize,
        ask: Option<Ask<'_>>,
    ) -> OperationResult<Candidates> {
        if second_count < first.len() {
            first.select_nth_unstable_by(second_count - 1, |a, b| b.0.total_cmp(&a.0));
            first.truncate(second_count);
        }
        let second_stage = self.coder.second_stage(codes);
        for (estimate, _, index) in &mut first {
            let [stage0, stage1] = self.stages(arena, *index);
            *estimate = second_stage.estimate(stage0, stage1);
        }
        let (picked, passing) = pick_finals(first, final_count, ask)?;
        let placed = picked
            .into_iter()
            .map(|(id, index)| (arena.record(index).0, id));
        Ok(Candidates {
            placed: placed.collect(),
            passing,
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

    /// The cells worth reading for `query` within `budget`. None when `first_leaves` is 0, or when no
    /// cell is worth it.
    fn best_cells(
        &self,
        query: &[f32],
        dots: &[f32],
        first_leaves: usize,
        budget: Budget,
        passing: Option<&Passing<'_>>,
    ) -> Chosen {
        if first_leaves == 0 {
            return Chosen::default();
        }
        let leaf_scores = self.router.scores(dots, dot(query, self.coder.mean()));
        self.cells.choose(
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
        listed: &ListedRecords,
        thinned: f64,
    ) -> Chosen {
        let leaf_scores = self.router.scores(dots, dot(query, self.coder.mean()));
        self.cells.choose_listed(
            &CellQuery {
                dots,
                length: dot(query, query).sqrt(),
                leaf_scores: &leaf_scores,
                tree: self.coder.tree(),
            },
            &listed.listed,
            listed.pool,
            Budget {
                request: listed.budget.request,
                cost: listed.budget.cost,
                wanted: listed.budget.wanted * thinned,
                coverage: listed.budget.coverage,
            },
        )
    }

    /// Scores the candidates from their final records. One read round: the records between two of them
    /// are read along when they take less than another request.
    fn score_final(&self, query: &[f32], candidates: Candidates) -> OperationResult<Vec<Found>> {
        let Candidates {
            mut placed,
            passing: _,
        } = candidates;
        let record_bytes = self.config.final_record_bytes();
        let final_query = self.final_coder.query(query);
        placed.sort_unstable();
        let places: Vec<u32> = placed.iter().map(|&(place, _)| place).collect();
        if let Some(&last) = places.last()
            && last as usize >= self.config.final_slots
        {
            return Err(OperationError::service_error(format!(
                "ladder index has no final record at place {last}"
            )));
        }
        let mut found = Vec::with_capacity(placed.len());
        self.finals
            .read_batch::<Random, u8, Range<usize>, OperationError>(
                spans(&places, REQUEST_BYTES / record_bytes)
                    .into_iter()
                    .map(|span| {
                        let places = offsets(&places[span.clone()]);
                        let range = ReadRange::new(
                            (places.start * record_bytes) as u64,
                            (places.len() * record_bytes) as u64,
                        );
                        (span, range)
                    }),
                Random,
                |span, records| {
                    let first = places[span.start];
                    for &(place, idx) in &placed[span] {
                        let record =
                            &records[(place - first) as usize * record_bytes..][..record_bytes];
                        let (code, tail) = record.split_at(self.config.final_code_bytes);
                        // A leaf record or a payload index leads to a place without a point only if
                        // the files disagree
                        let point = read_tail(tail).ok_or_else(|| {
                            OperationError::service_error(format!(
                                "ladder index has no final record for point offset {idx}"
                            ))
                        })?;
                        let score = self.final_coder.estimate(&final_query, code);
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

/// The vector of a query that goes through the ladder.
fn dense_nearest(query: &QueryVector) -> Option<&Vec<f32>> {
    match query {
        QueryVector::Nearest(VectorInternal::Dense(dense)) => Some(dense),
        QueryVector::Nearest(VectorInternal::Sparse(_) | VectorInternal::MultiDense(_))
        | QueryVector::RecommendBestScore(_)
        | QueryVector::RecommendSumScores(_)
        | QueryVector::Discover(_)
        | QueryVector::Context(_)
        | QueryVector::FeedbackNaive(_) => None,
    }
}

/// Search of a segment with a ladder index: nearest dense queries go through the ladder, exact
/// and other queries through the plain scan of `view`.
///
/// The ladder reads its own files and, for a filter, the payload index. Its scores are
/// estimates from the final codes, as a quantized search without rescoring gives.
///
/// A filter is planned from its expected cardinality, see [`FilterPlan`]. The points of a narrow one
/// are listed before any point is scored. A wide one is listed too, or the payload index is asked
/// about the best candidates, whichever is cheaper, see [`split_filter`].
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
    let any_through_ladder = vectors.iter().any(|query| dense_nearest(query).is_some());
    if exact || top == 0 || !any_through_ladder {
        return view.search(vectors, filter, top, params, query_context);
    }
    // Every point passes a filter without conditions
    let filter = filter.filter(|filter| has_conditions(filter));

    let point_deleted = query_context
        .deleted_points()
        .unwrap_or_else(|| view.id_tracker.deleted_point_bitslice());
    // Both sets of flags are in RAM
    let is_deleted = |id: PointOffsetType| {
        view.vector_storage.is_deleted_vector(id)
            || point_deleted.get_bit(id as usize).unwrap_or(false)
    };
    let deleted = DeletedPoints {
        flags: [point_deleted, view.vector_storage.deleted_vector_bitslice()],
        total_points: view.id_tracker.total_point_count(),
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
    let coverage_of = |thousandths: usize| coverage_for(thousandths, width, top);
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
    let cells_budget = |times: f64| Budget {
        request,
        cost: times * most_cost,
        wanted: top as f64 * records_per_point,
        coverage: coverage_of(knobs.coverage),
    };
    let limits = Limits {
        indexed,
        leaf_points_mean,
        base_probe,
        most_leaves,
        leaf_price: leaf_bytes + REQUEST_BYTES,
        by_codes: filter_knobs.leaf_bytes / data.config.point_code_bytes().max(1),
        listed: Budget {
            request,
            cost: FILTERED_COST * most_cost,
            wanted: top as f64,
            coverage: coverage_of(filter_knobs.coverage),
        },
    };
    let payload_index = &view.payload_index;
    let to_pass = knobs.final_count(top);
    let points_of = |mut points: Vec<PointOffsetType>| {
        points.retain(|&id| !is_deleted(id) && (id as usize) < data.config.final_slots);
        points.sort_unstable();
        points.dedup();
        points
    };
    let plan_points = |points: Vec<PointOffsetType>, passing: f64| {
        data.plan_points(points, top, passing, knobs, &limits)
    };

    let split: Split;
    let plan = match filter {
        None => FilterPlan::Unfiltered,
        Some(filter) => {
            let points = view.id_tracker.available_point_count();
            let estimates =
                Estimates::new(payload_index, points, view.id_tracker.total_point_count());
            let expected = estimates.of(filter)?.exp;
            // Points are listed if their stage codes fit the budget of the leaves, or if the leaves
            // the filter wants do not fit it and the list itself does: the search then needs to know
            // which leaves hold points of the filter
            let by_list = filter_knobs.leaf_bytes / size_of::<PointOffsetType>();
            let is_narrow = |points: usize| {
                points <= limits.by_codes
                    || (limits.wanted_leaves(points) > most_leaves && points <= by_list)
            };
            let is_stopped = query_context.is_stopped();
            let all_points = data.config.final_slots as PointOffsetType;
            // A filter that is checked in RAM is as cheap to check for all points
            let in_ram = !estimates.reads_storage(filter)?;
            split = split_filter(
                &estimates,
                filter,
                expected,
                points,
                to_pass,
                filter_knobs.check_bytes,
            )?;
            let listed = if (in_ram || split.checks_every_point) && is_narrow(expected) {
                Some((payload_index.query_points(filter, &is_stopped)?, None))
            } else {
                match &split.listed {
                    Some(listed) if is_narrow(listed.points) => listed
                        .read(&estimates, all_points, by_list, &is_stopped)?
                        .map(|points| (points, split.asked.as_ref())),
                    Some(_) | None => None,
                }
            };
            match listed {
                Some((points, asked)) => {
                    let mut points = points_of(points);
                    let mut rest = None;
                    if let Some(asked) = asked {
                        let filter = SplitFilter::new(payload_index, &split, to_pass, deleted)?;
                        if let Some(question) = filter.asked()
                            && points.len() <= expected_to_ask(to_pass, asked.passing)
                        {
                            // A query would ask about all of them
                            let passed = question.filter.check_batched(
                                &mut points,
                                Select::Matches,
                                Rest::Discard,
                            )?;
                            points.truncate(passed);
                            points.sort_unstable();
                        } else {
                            rest = Some(Box::new(YetToAsk {
                                points: points.clone(),
                                filter,
                                all_listed: OnceCell::new(),
                            }));
                        }
                    }
                    let passing = match (&rest, asked) {
                        (Some(_), Some(asked)) => asked.passing,
                        (Some(_), None) | (None, Some(_) | None) => 1.0,
                    };
                    FilterPlan::Points {
                        plan: plan_points(points, passing)?,
                        rest,
                    }
                }
                None => FilterPlan::Leaves {
                    filter: Box::new(SplitFilter::new(payload_index, &split, to_pass, deleted)?),
                    probe: limits.wanted_leaves(expected).min(most_leaves),
                    passing: split.listed.as_ref().map_or(1.0, |listed| {
                        (listed.points.max(1) as f64 / indexed as f64).min(1.0)
                    }),
                },
            }
        }
    };

    vectors
        .iter()
        .map(|&query| {
            let Some(dense) = dense_nearest(query) else {
                let mut found = view.search(&[query], filter, top, params, query_context)?;
                return Ok(found.pop().unwrap_or_default());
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
                FilterPlan::Unfiltered => {
                    let candidates = data.candidates(
                        dense,
                        top,
                        LeafChoice::Cells {
                            probe: base_probe,
                            first_leaves: first_leaves(base_probe),
                            budget: cells_budget(1.0),
                            passing: 1.0,
                        },
                        knobs,
                        is_deleted,
                        LeafFilter::Everything,
                        None,
                    )?;
                    (FilterPlanKind::Unfiltered, candidates)
                }
                FilterPlan::Points { plan, rest } => {
                    let look = |plan: &PointsPlan, ask: Option<Ask<'_>>| {
                        data.listed_candidates(plan, dense, top, knobs, is_deleted, ask)
                    };
                    let question = rest
                        .as_ref()
                        .and_then(|rest| Some((rest, rest.filter.asked()?)));
                    match question {
                        None => {
                            // The conditions left had to be listed for an earlier query
                            let all_listed = rest.as_ref().and_then(|rest| rest.all_listed.get());
                            look(all_listed.unwrap_or(plan), None)?
                        }
                        Some((rest, asked)) => {
                            let (candidates, looks) = look_until_enough(
                                asked,
                                rest.points.len(),
                                |passing| rest.filter.is_cheaper_to_ask(passing),
                                |ask| {
                                    let (_, candidates) = look(plan, Some(ask))?;
                                    let share = candidates.passing;
                                    Ok((candidates, share))
                                },
                                || {
                                    let Some(others) = rest.filter.others()? else {
                                        return Ok(None);
                                    };
                                    let passing = rest.points.iter().copied();
                                    let passing = passing.filter(|&id| others.passes(id));
                                    let plan = plan_points(passing.collect(), 1.0)?;
                                    let plan = rest.all_listed.get_or_init(|| plan);
                                    Ok(Some(look(plan, None)?.1))
                                },
                            )?;
                            let kind = match looks {
                                Looks::First => FilterPlanKind::AskedOfListed,
                                Looks::Again => FilterPlanKind::AskedAgain,
                            };
                            (kind, candidates)
                        }
                    }
                }
                FilterPlan::Leaves {
                    filter,
                    probe,
                    passing,
                } => {
                    let look = |known: Option<Known<'_>>, passing: f64, ask: Option<Ask<'_>>| {
                        data.candidates(
                            dense,
                            top,
                            LeafChoice::Cells {
                                probe: *probe,
                                first_leaves: first_leaves(*probe),
                                budget: cells_budget(FILTERED_COST),
                                passing,
                            },
                            knobs,
                            is_deleted,
                            known.map_or(LeafFilter::Everything, LeafFilter::Known),
                            ask,
                        )
                    };
                    let all_listed = || {
                        let Some(all) = filter.all()? else {
                            return Ok(None);
                        };
                        let expected = filter.passing().unwrap_or(1.0) * passing;
                        look(Some(all), expected, None).map(Some)
                    };
                    match filter.asked() {
                        Some(asked) => {
                            let (candidates, looks) = look_until_enough(
                                asked,
                                indexed,
                                |passing| filter.is_cheaper_to_ask(passing),
                                |ask| {
                                    let candidates = look(filter.listed()?, *passing, Some(ask))?;
                                    let share = candidates.passing;
                                    Ok((candidates, share))
                                },
                                all_listed,
                            )?;
                            let kind = match looks {
                                Looks::First => FilterPlanKind::Asked,
                                Looks::Again => FilterPlanKind::AskedAgain,
                            };
                            (kind, candidates)
                        }
                        None => {
                            let candidates = all_listed()?.ok_or_else(|| {
                                OperationError::service_error(
                                    "a filter without lists has to be asked about points",
                                )
                            })?;
                            (FilterPlanKind::Leaves, candidates)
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
