//! The two read rounds of a search: the records that are likely near the query, then the final records
//! of the best points among them.

use std::ops::Range;

use common::bitvec::{BitSlice, BitSliceExt as _};
use common::generic_consts::Random;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::{ReadRange, UniversalRead};

use super::cells::{Budget, CellQuery, Chosen, Passes, Passing};
use super::codes::{QueryCodes, STAGES};
use super::config::{PLACE_BYTES, RECORD_ID_BYTES};
use super::data::LadderData;
use super::env::LadderSearchKnobs;
use super::final_code::read_tail;
use super::limits::REQUEST_BYTES;
use super::matching::{Ask, pick_finals};
use super::pca::dot;
use super::points_plan::{ListedRecords, offsets, spans};
use super::split::Known;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::types::{PointIdType, SeqNumberType};

/// Records of one point at most: its own and its copies.
const MAX_RECORDS_PER_POINT: usize = 3;

/// Points of a small result scored from their final codes, at most, when the points around the query
/// are the ones a filter keeps out. A larger result takes more of them anyway.
const CAREFUL_FINALS: usize = 100;

/// Times a query without a filter reads records at most, when it finds deleted points among the nearest.
const MOST_LOOKS: usize = 4;
/// It reads again when of the records it looked for fewer than this part are of points that are left,
/// and then looks for at most so many times as many.
const LEFT_AS_EXPECTED: f64 = 0.8;
const MOST_MORE: f64 = 8.0;

/// What the first read round leaves for the second.
pub(super) struct Candidates {
    /// The places of the final records of points, and the points, in no order.
    placed: Vec<(u32, PointOffsetType)>,
    /// The share of the best candidates that pass a filter that was asked about them.
    pub(super) passing: Option<f64>,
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

/// An estimate of a point, the point, and the index of its record.
type Estimated = (f32, PointOffsetType, u32);

/// How many of the best `count` records of `found` and `deleted` are of `found`.
fn left_of_best(found: &[Estimated], deleted: &[Estimated], count: f64) -> f64 {
    if deleted.is_empty() {
        return count;
    }
    let estimates = |records: &[Estimated]| records.iter().map(|&(x, _, _)| x).collect::<Vec<_>>();
    let mut all = [estimates(found), estimates(deleted)].concat();
    let best = (count.ceil() as usize).clamp(1, all.len());
    let (_, worst, _) = all.select_nth_unstable_by(best - 1, |a, b| b.total_cmp(a));
    found.iter().filter(|(x, _, _)| *x >= *worst).count() as f64
}

/// A point scored from its final record.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pub(super) scored: ScoredPointOffset,
    /// External id and version at build.
    pub(super) point: (PointIdType, SeqNumberType),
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
        let dots = self.coder.dots(query, self.coder.coded());
        let best = |probe: usize| {
            self.router.route(
                &dots,
                dot(query, self.coder.mean()),
                probe.clamp(1, leaf_count),
            )
        };
        let codes = self.coder.query(query, &dots);
        let mut care = 1.0;
        let (bytes, mut first) = match leaves {
            LeafChoice::Records(listed) => {
                let chosen = self.listed_records(query, &dots, listed, thinned);
                care = chosen.care;
                let bytes = self.read_records(chosen.ranges)?;
                let first = self.first_stage(&codes, &bytes, &may_return);
                (bytes, first)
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
                let (wanted, coverage) = (budget.wanted, budget.coverage);
                if passing_points.is_none() {
                    budget.wanted /= passing;
                }
                let mut looks = 1;
                loop {
                    let chosen = self.best_cells(
                        query,
                        &dots,
                        first_leaves,
                        budget,
                        passing_points.as_ref(),
                    );
                    let by_cells = !chosen.ranges.is_empty();
                    let ranges = if by_cells {
                        care = chosen.care.max(care);
                        chosen.ranges
                    } else {
                        self.records_of_leaves(best(probe))
                    };
                    let bytes = self.read_records(ranges)?;
                    let found = self.first_stage(&codes, &bytes, &may_return);
                    if !by_cells || passing_points.is_some() || looks == MOST_LOOKS {
                        break (bytes, found);
                    }
                    // Nothing has told the cells which points were deleted. Around some queries there may
                    // be no others
                    let deleted = self.first_stage(&codes, &bytes, &|id| !may_return(id));
                    let left = left_of_best(&found, &deleted, budget.wanted);
                    if left >= LEFT_AS_EXPECTED * wanted {
                        break (bytes, found);
                    }
                    // As with a filter that keeps out the points around the query
                    budget.coverage = coverage;
                    care = budget.take_care(left / budget.wanted / passing);
                    budget.wanted *= (wanted / left).min(MOST_MORE);
                    looks += 1;
                }
            }
        };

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
        let arena = self.arena(&bytes);
        self.best_candidates(&codes, &arena, first, second_count, final_count, ask)
    }

    /// `bytes` of records of the leaves.
    fn arena<'a>(&self, bytes: &'a [u8]) -> Arena<'a> {
        Arena {
            bytes,
            stride: self.config.record_bytes(),
            skip: RECORD_ID_BYTES,
        }
    }

    /// The records of the ascending `ranges`, one after the other. One read round.
    fn read_records(&self, ranges: Vec<(u32, u32)>) -> OperationResult<Vec<u8>> {
        // Neighboring records in one range
        let record_bytes = self.config.record_bytes();
        let mut joined: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
        for (start, end) in ranges {
            if start == end {
                continue;
            }
            match joined.last_mut() {
                Some(last) if last.1 == start => last.1 = end,
                Some(_) | None => joined.push((start, end)),
            }
        }
        let total_records: usize = joined.iter().map(|&(s, e)| (e - s) as usize).sum();
        let mut records: Vec<u8> = Vec::with_capacity(total_records * record_bytes);
        self.records.read_batch::<Random, u8, (), OperationError>(
            joined.iter().map(|&(start, end)| {
                let range = ReadRange::new(
                    u64::from(start) * record_bytes as u64,
                    u64::from(end - start) * record_bytes as u64,
                );
                ((), range)
            }),
            Random,
            |(), bytes| {
                records.extend_from_slice(bytes);
                Ok(())
            },
        )?;
        Ok(records)
    }

    /// The first stage: the records `bytes` of the points `wants` says yes to, each with its estimate, its
    /// point and its index.
    fn first_stage(
        &self,
        codes: &QueryCodes,
        bytes: &[u8],
        wants: &impl Fn(PointOffsetType) -> bool,
    ) -> Vec<Estimated> {
        let arena = self.arena(bytes);
        let mut found = Vec::new();
        for (index, record) in (0u32..).zip(bytes.chunks_exact(arena.stride)) {
            let id = PointOffsetType::from_le_bytes([record[0], record[1], record[2], record[3]]);
            if wants(id) {
                found.push((codes.est1(self.stages(&arena, index)[0]), id, index));
            }
        }
        found
    }

    /// The codes of every stage of the point of record `index`.
    pub(super) fn stages<'a>(&self, arena: &'a Arena<'_>, index: u32) -> [&'a [u8]; STAGES] {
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
    pub(super) fn score_final(
        &self,
        query: &[f32],
        candidates: Candidates,
    ) -> OperationResult<Vec<Found>> {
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
