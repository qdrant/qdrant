//! Searches among the listed points of a filter.

use std::cell::OnceCell;
use std::ops::Range;
use std::rc::Rc;

use common::bitvec::BitVec;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::{ReadRange, UniversalRead};

use super::cells::{Budget, Listed};
use super::config::PointMap;
use super::data::{LadderData, RecordsOfPoints};
use super::env::{FinalNesting, LadderFilterKnobs, LadderSearchKnobs};
use super::matching::{Ask, pick_finals};
use super::pca::dot;
use super::search::{Candidates, FilterPlanKind, LeafChoice, LeafFilter, NO_RECORD, REQUEST_BYTES};
use crate::common::operation_error::{OperationError, OperationResult};

/// The final records of all points are read if that takes at most this many times the requests for
/// those of the best points alone.
const NARROW_REQUESTS: usize = 3;

/// The stage codes of listed points and of those between them are read at once if there are at most so
/// many codes to a point of the list. In a small segment those of any filter would be, and most of it.
const MOST_CODES_PER_POINT: usize = 4;

/// The chances of at least this many times the points wanted are estimated.
const POOL_PER_WANTED: usize = 4;

/// How a search among listed points goes.
pub(super) enum PointsPlan {
    /// The points are few, or a few runs of them, and their final records are at their offsets: these
    /// are read, whatever their leaves.
    Finals(Vec<PointOffsetType>),
    /// The points are few, or lie in fewer runs of offsets than there are leaves to probe, or near each
    /// other: their stage codes are read by offset, then the final records of the best.
    Codes(ListedCodes),
    /// The points are scattered, and their records are known. Every query reads the records of the
    /// points that are likely near it.
    Records(ListedRecords),
    /// As the one before, in an index that does not know the records. Every query probes the
    /// leaves that hold the points, or reads the stage codes of the points of the best leaves by
    /// offset.
    Leaves(ListedPoints),
}

/// The points of a filter, and their stage codes once a query has read them.
pub(super) struct ListedCodes {
    /// Ascending offsets.
    points: Vec<PointOffsetType>,
    codes: OnceCell<Rc<Vec<u8>>>,
}

/// What is known of the records of the points of a filter.
pub(super) enum KnownRecords {
    All(Listed),
    /// Every query finds those near it in the points of the leaves.
    ByLeaf {
        /// How many points there are.
        count: usize,
        /// All of the records, once a query needed them.
        all: OnceCell<Listed>,
    },
}

/// The points of a filter, and where their records are.
pub(super) struct ListedRecords {
    pub(super) records: KnownRecords,
    /// The points by offset.
    pub(super) bits: BitVec,
    /// Leaves with points of the filter that a query looks at first.
    pub(super) first_leaves: usize,
    /// Points of the filter whose chances are estimated at most.
    pub(super) pool: usize,
    pub(super) budget: Budget,
}

/// The points of a filter, and where they are among the leaves.
pub(super) struct ListedPoints {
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

/// What a search may read.
pub(super) struct Limits {
    /// Points of the index, and of a leaf on average.
    pub(super) indexed: usize,
    pub(super) leaf_points_mean: usize,
    /// Leaves probed without a filter, and the most under one.
    pub(super) base_probe: usize,
    pub(super) most_leaves: usize,
    /// Bytes to read for a leaf, counting its request as so many too.
    pub(super) leaf_price: usize,
    /// Points whose stage codes fit the budget of the leaves.
    pub(super) by_codes: usize,
    /// The budget of a search among listed points.
    pub(super) listed: Budget,
}

impl Limits {
    /// Leaves to probe under a filter that leaves `points`: as many more as it thins them out.
    pub(super) fn wanted_leaves(&self, points: usize) -> usize {
        self.base_probe
            .saturating_mul(self.indexed.div_ceil(points.max(1)))
    }
}

impl<S: UniversalRead> LadderData<S> {
    /// How to search among `points`, ascending offsets, when about the share `passing` of them passes
    /// what is yet to be asked.
    pub(super) fn plan_points(
        &self,
        points: Vec<PointOffsetType>,
        top: usize,
        passing: f64,
        knobs: &LadderSearchKnobs,
        filter_knobs: &LadderFilterKnobs,
        limits: &Limits,
    ) -> OperationResult<PointsPlan> {
        // What picks the records to read, in an index that knows those of the points
        let cells = match self.config.point_map {
            PointMap::Records => self
                .cells
                .as_ref()
                .filter(|_| knobs.cell_pool > 0)
                .map(|table| &table.cells),
            PointMap::Leaves => None,
        };
        let candidates = (top as f64 / passing).ceil() as usize;
        let narrow_points = filter_knobs.narrow_bytes / self.config.final_record_bytes();
        let narrow_requests = knobs
            .final_count(candidates)
            .saturating_mul(NARROW_REQUESTS);
        let narrow = match self.config.final_nesting {
            FinalNesting::SelfContained => {
                points.len() <= narrow_points
                    && (cells.is_none() || runs(&points).len() <= narrow_requests)
            }
            // A final record cannot be scored without the stage codes of its point
            FinalNesting::InStageRecords => false,
        };
        if narrow {
            return Ok(if self.sorted_blocks.leave_out(&points) {
                PointsPlan::Finals(points)
            } else {
                // The places of their final records are with their stage codes
                PointsPlan::Codes(ListedCodes {
                    points,
                    codes: OnceCell::new(),
                })
            });
        }
        let matches = ((points.len() as f64 * passing) as usize).max(1);
        let probe = limits.wanted_leaves(matches).min(limits.most_leaves);
        let bits_of = |points: &[PointOffsetType]| {
            let mut bits = BitVec::repeat(false, self.config.final_slots);
            for &id in points {
                bits.set(id as usize, true);
            }
            bits
        };
        let few_runs = |most: usize| points.len() <= limits.by_codes && runs(&points).len() <= most;
        // As the points of a tenant that pass another condition too. The codes between them are read
        // along if they are not most of what is read, and if the leaves would take twice as much: a
        // search seldom reads all of those
        let are_near = || {
            let spans = self.spans_of_codes(&points);
            let codes: usize = spans
                .iter()
                .map(|span| offsets(&points[span.clone()]).len())
                .sum();
            let price = codes * self.config.point_code_bytes() + spans.len() * REQUEST_BYTES;
            codes <= limits.by_codes.min(points.len() * MOST_CODES_PER_POINT)
                && price <= probe * limits.leaf_price / 2
        };
        // The records take a look at a map of all points, or at the points of the leaves: not for a few
        // runs of them, whose stage codes take as few requests
        if let Some(cells) = cells
            && !few_runs(limits.base_probe)
            && !are_near()
            && let Some(records) = self.records_of_points(&points)?
        {
            return Ok(PointsPlan::Records(ListedRecords {
                records: match records {
                    RecordsOfPoints::Known(records) => {
                        KnownRecords::All(Listed::new(records, cells))
                    }
                    RecordsOfPoints::ByLeaf => KnownRecords::ByLeaf {
                        count: points.len(),
                        all: OnceCell::new(),
                    },
                },
                bits: bits_of(&points),
                // As a search without a filter
                first_leaves: limits.base_probe.saturating_mul(knobs.cell_pool),
                // As many as the first look of such a search is at
                pool: limits
                    .base_probe
                    .saturating_mul(limits.leaf_points_mean)
                    .saturating_mul(knobs.cell_pool)
                    .max(candidates.saturating_mul(POOL_PER_WANTED)),
                budget: limits.listed,
            }));
        }
        if few_runs(probe.max(filter_knobs.point_requests)) || are_near() {
            return Ok(PointsPlan::Codes(ListedCodes {
                points,
                codes: OnceCell::new(),
            }));
        }
        let mut leaf_points = vec![0u32; self.config.leaf_count];
        for leaf in self.leaves_of(&points)?.flatten() {
            if let Some(count) = leaf_points.get_mut(leaf) {
                *count += 1;
            }
        }
        let copies = self.config.record_count.saturating_sub(limits.indexed);
        let copies_per_leaf = copies as f64 / self.config.leaf_count.max(1) as f64
            * (points.len() as f64 / limits.indexed as f64);
        // As many points of the filter as a search without one sees points
        let target = limits.base_probe.saturating_mul(limits.leaf_points_mean);
        Ok(PointsPlan::Leaves(ListedPoints {
            bits: bits_of(&points),
            points,
            leaf_points,
            target: (target as f64 / passing).ceil() as usize,
            max_leaves: limits.most_leaves,
            point_requests: filter_knobs.point_requests,
            copies_per_leaf,
        }))
    }

    /// Points to score from their final codes for the `top` nearest to `query` among those of
    /// `plan`, in no order.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn listed_candidates(
        &self,
        plan: &PointsPlan,
        query: &[f32],
        top: usize,
        knobs: &LadderSearchKnobs,
        is_deleted: impl Fn(PointOffsetType) -> bool,
        ask: Option<Ask<'_>>,
    ) -> OperationResult<(FilterPlanKind, Candidates)> {
        let (kind, candidates) = match plan {
            // No stage codes: the final codes of this plan are self-contained
            PointsPlan::Finals(points) => {
                let points = points
                    .iter()
                    .map(|&id| (0.0, id, NO_RECORD))
                    .collect::<Vec<_>>();
                let count = points.len();
                let (picked, passing) = pick_finals(points, count, ask)?;
                let candidates = Candidates {
                    arena: Rc::default(),
                    stride: 0,
                    skip: 0,
                    picked,
                    passing,
                };
                (FilterPlanKind::Points, candidates)
            }
            PointsPlan::Codes(ListedCodes { points, codes }) => {
                let codes = match codes.get() {
                    Some(codes) => codes.clone(),
                    None => {
                        let read = self.codes_of_points(points)?;
                        codes.get_or_init(|| Rc::new(read)).clone()
                    }
                };
                (
                    FilterPlanKind::PointCodes,
                    self.point_candidates(query, top, knobs, points, codes, ask)?,
                )
            }
            PointsPlan::Records(listed) => (
                FilterPlanKind::Records,
                self.candidates(
                    query,
                    top,
                    LeafChoice::Records(listed),
                    knobs,
                    is_deleted,
                    LeafFilter::Points(&listed.bits),
                    ask,
                )?,
            ),
            PointsPlan::Leaves(listed) => {
                let (leaves, covered) = self.leaves_with_points(
                    query,
                    &listed.leaf_points,
                    listed.target,
                    listed.max_leaves,
                );
                let by_offset = listed.point_requests.min(listed.points.len());
                // Points of the filter in these leaves: their own and, about, copies of others
                let in_leaves = covered + (leaves.len() as f64 * listed.copies_per_leaf) as usize;
                if covered < listed.target && in_leaves < by_offset {
                    // The leaves within the budget hold fewer of the points than a read by
                    // offset reaches
                    let best = self.points_of_best_leaves(query, &listed.points, by_offset)?;
                    let codes = Rc::new(self.codes_of_points(&best)?);
                    (
                        FilterPlanKind::RankedPoints,
                        self.point_candidates(query, top, knobs, &best, codes, ask)?,
                    )
                } else {
                    (
                        FilterPlanKind::Leaves,
                        self.candidates(
                            query,
                            top,
                            LeafChoice::These(leaves),
                            knobs,
                            is_deleted,
                            LeafFilter::Points(&listed.bits),
                            ask,
                        )?,
                    )
                }
            }
        };
        Ok((kind, candidates))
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

    /// The places in `points`, ascending offsets, of those whose stage codes are read at once: the
    /// codes between them take less than another request.
    fn spans_of_codes(&self, points: &[PointOffsetType]) -> Vec<Range<usize>> {
        spans(
            points,
            REQUEST_BYTES / self.config.point_code_bytes().max(1),
        )
    }

    /// The stage codes of `points`, ascending offsets. One read round.
    fn codes_of_points(&self, points: &[PointOffsetType]) -> OperationResult<Vec<u8>> {
        let stride = self.config.point_code_bytes();
        let mut codes = vec![0u8; points.len() * stride];
        self.point_codes
            .read_batch::<Random, u8, Range<usize>, OperationError>(
                self.spans_of_codes(points).into_iter().map(|span| {
                    let offsets = offsets(&points[span.clone()]);
                    let start = (offsets.start * stride) as u64;
                    let range = ReadRange::new(start, (offsets.len() * stride) as u64);
                    (span, range)
                }),
                Random,
                |span, bytes| {
                    let points = &points[span.clone()];
                    let first = offsets(points).start;
                    let codes = &mut codes[span.start * stride..];
                    for (place, count) in runs(points) {
                        let from = (points[place] as usize - first) * stride;
                        let len = count * stride;
                        codes[place * stride..][..len].copy_from_slice(&bytes[from..from + len]);
                    }
                    Ok(())
                },
            )?;
        Ok(codes)
    }

    /// The best of `points` by their stage codes `arena`, that pass what there is to `ask`. Reads
    /// nothing but the answers.
    fn point_candidates(
        &self,
        query: &[f32],
        top: usize,
        knobs: &LadderSearchKnobs,
        points: &[PointOffsetType],
        arena: Rc<Vec<u8>>,
        ask: Option<Ask<'_>>,
    ) -> OperationResult<Candidates> {
        let stride = self.config.point_code_bytes();
        let skip = self.config.place_bytes();
        let [stage0_bytes, _] = self.config.stage_bytes;
        let dots = self.coder.dots(query, self.coder.coded());
        let codes = self.coder.query(query, &dots);
        // First stage for every point, second for the best of the first
        let mut first: Vec<(f32, PointOffsetType, u32)> = arena
            .chunks_exact(stride)
            .zip(points)
            .enumerate()
            .map(|(index, (record, &id))| {
                (
                    codes.est1(&record[skip..][..stage0_bytes]),
                    id,
                    index as u32,
                )
            })
            .collect();
        let thinned = ask.as_ref().map_or(1.0, |ask| 1.0 / ask.passing);
        let second_count = (knobs.second_count(top) as f64 * thinned).ceil() as usize;
        if second_count < first.len() {
            first.select_nth_unstable_by(second_count - 1, |a, b| b.0.total_cmp(&a.0));
            first.truncate(second_count);
        }
        let second_stage = self.coder.second_stage(&codes);
        let scored: Vec<(f32, PointOffsetType, u32)> = first
            .into_iter()
            .map(|(_, id, index)| {
                let stages = &arena[index as usize * stride..][skip..stride];
                let (stage0, stage1) = stages.split_at(stage0_bytes);
                let estimate = second_stage.estimate(stage0, stage1);
                (estimate, id, index)
            })
            .collect();
        let final_count = knobs.final_count(top);
        let (picked, passing) = pick_finals(scored, final_count, ask)?;
        Ok(Candidates {
            arena,
            stride,
            skip,
            picked,
            passing,
        })
    }
}

/// Indexes of the ascending `points` in groups: from one point to the next in a group there are at most
/// `most_between` others.
pub(super) fn spans(points: &[PointOffsetType], most_between: usize) -> Vec<Range<usize>> {
    let mut spans: Vec<Range<usize>> = Vec::new();
    for (place, &id) in points.iter().enumerate() {
        match spans.last_mut() {
            Some(span) if (id - points[span.end - 1]) as usize <= most_between + 1 => {
                span.end = place + 1;
            }
            Some(_) | None => spans.push(place..place + 1),
        }
    }
    spans
}

/// The offsets from the first to the last of the ascending `points`.
pub(super) fn offsets(points: &[PointOffsetType]) -> Range<usize> {
    match points {
        [] => 0..0,
        [first, .., last] => *first as usize..*last as usize + 1,
        [only] => *only as usize..*only as usize + 1,
    }
}

/// `(first place, points)` of every run of consecutive offsets in the ascending `points`.
pub(super) fn runs(points: &[PointOffsetType]) -> Vec<(usize, usize)> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn near_points_are_one_span() {
        let points = [3, 4, 7, 20, 23, 40];
        assert_eq!(spans(&points, 0), [0..2, 2..3, 3..4, 4..5, 5..6]);
        assert_eq!(spans(&points, 2), [0..3, 3..5, 5..6]);
        assert_eq!(spans(&points, 16), std::array::from_ref(&(0..6)));
        assert!(spans(&[], 16).is_empty());
        assert_eq!(offsets(&points), 3..41);
        assert_eq!(offsets(&points[5..]), 40..41);
        assert_eq!(offsets(&[]), 0..0);
    }
}
