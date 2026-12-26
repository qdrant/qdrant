//! Searches among the listed points of a filter.

use std::cell::OnceCell;
use std::ops::Range;

use common::bitvec::BitVec;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::{ReadRange, UniversalRead};

use super::cells::{Budget, Listed};
use super::data::LadderData;
use super::env::LadderSearchKnobs;
use super::matching::Ask;
use super::search::{Arena, Candidates, FilterPlanKind, LeafChoice, LeafFilter, REQUEST_BYTES};
use crate::common::operation_error::{OperationError, OperationResult};

/// The stage codes of so few points are read by offset if that takes at most [`FEW_REQUESTS`] times
/// the requests for the final records of the best: looking for the records near the query saves little.
const FEW_POINTS: usize = 5_000;
const FEW_REQUESTS: usize = 3;

/// The stage codes of listed points and of those between them are read at once if there are at most so
/// many codes to a point of the list. In a small segment those of any filter would be, and most of it.
const MOST_CODES_PER_POINT: usize = 4;

/// The chances of at least this many times the points wanted are estimated.
const POOL_PER_WANTED: usize = 4;

/// How a search among listed points goes.
pub(super) enum PointsPlan {
    /// The points are few, or lie in fewer runs of offsets than there are leaves to probe, or near each
    /// other: their stage codes are read by offset, then the final records of the best.
    Codes(ListedCodes),
    /// The points are scattered. Every query reads the records of the points that are likely near it.
    Records(ListedRecords),
}

/// The points of a filter, and their stage codes once a query has read them.
pub(super) struct ListedCodes {
    /// Ascending offsets.
    points: Vec<PointOffsetType>,
    codes: OnceCell<Vec<u8>>,
}

/// The points of a filter, and where their records are.
pub(super) struct ListedRecords {
    pub(super) listed: Listed,
    /// The points by offset.
    bits: BitVec,
    /// Points of the filter whose chances are estimated.
    pub(super) pool: usize,
    pub(super) budget: Budget,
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
        limits: &Limits,
    ) -> OperationResult<PointsPlan> {
        let candidates = (top as f64 / passing).ceil() as usize;
        let runs = run_count(&points);
        let few_requests = knobs.final_count(candidates).saturating_mul(FEW_REQUESTS);
        if (points.len() <= FEW_POINTS && runs <= few_requests)
            || (points.len() <= limits.by_codes && runs <= limits.base_probe)
            || self.are_near(&points, passing, limits)
        {
            return Ok(PointsPlan::Codes(ListedCodes {
                points,
                codes: OnceCell::new(),
            }));
        }
        let records = self.records_of_points(&points)?;
        let mut bits = BitVec::repeat(false, self.config.final_slots);
        for &id in &points {
            bits.set(id as usize, true);
        }
        Ok(PointsPlan::Records(ListedRecords {
            listed: Listed::new(records, &self.cells),
            bits,
            // Of the points of the filter as many as the first look of a search without one is at
            pool: limits
                .base_probe
                .saturating_mul(limits.leaf_points_mean)
                .saturating_mul(knobs.cell_pool)
                .max(candidates.saturating_mul(POOL_PER_WANTED)),
            budget: limits.listed,
        }))
    }

    /// Whether `points` are near each other, as those of a tenant that pass another condition too. The
    /// codes between them are read along if they are not most of what is read, and if the leaves would
    /// take twice as much: a search seldom reads all of those.
    fn are_near(&self, points: &[PointOffsetType], passing: f64, limits: &Limits) -> bool {
        let spans = self.spans_of_codes(points);
        let codes: usize = spans
            .iter()
            .map(|span| offsets(&points[span.clone()]).len())
            .sum();
        let price = codes * self.config.point_code_bytes() + spans.len() * REQUEST_BYTES;
        let matches = ((points.len() as f64 * passing) as usize).max(1);
        let leaves = limits.wanted_leaves(matches).min(limits.most_leaves);
        codes <= limits.by_codes.min(points.len() * MOST_CODES_PER_POINT)
            && price <= leaves * limits.leaf_price / 2
    }

    /// Points to score from their final codes for the `top` nearest to `query` among those of
    /// `plan`, in no order.
    pub(super) fn listed_candidates(
        &self,
        plan: &PointsPlan,
        query: &[f32],
        top: usize,
        knobs: &LadderSearchKnobs,
        is_deleted: impl Fn(PointOffsetType) -> bool,
        ask: Option<Ask<'_>>,
    ) -> OperationResult<(FilterPlanKind, Candidates)> {
        match plan {
            PointsPlan::Codes(ListedCodes { points, codes }) => {
                let codes = match codes.get() {
                    Some(codes) => codes,
                    None => {
                        let read = self.codes_of_points(points)?;
                        codes.get_or_init(|| read)
                    }
                };
                let candidates = self.point_candidates(query, top, knobs, points, codes, ask)?;
                Ok((FilterPlanKind::PointCodes, candidates))
            }
            PointsPlan::Records(listed) => {
                let candidates = self.candidates(
                    query,
                    top,
                    LeafChoice::Records(listed),
                    knobs,
                    is_deleted,
                    LeafFilter::Points(&listed.bits),
                    ask,
                )?;
                Ok((FilterPlanKind::Records, candidates))
            }
        }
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

    /// The best of `points` by their stage codes, that pass what there is to `ask`. Reads nothing but
    /// the answers.
    fn point_candidates(
        &self,
        query: &[f32],
        top: usize,
        knobs: &LadderSearchKnobs,
        points: &[PointOffsetType],
        codes: &[u8],
        ask: Option<Ask<'_>>,
    ) -> OperationResult<Candidates> {
        let arena = Arena {
            bytes: codes,
            stride: self.config.point_code_bytes(),
            skip: 0,
        };
        let dots = self.coder.dots(query, self.coder.coded());
        let codes = self.coder.query(query, &dots);
        let first: Vec<(f32, PointOffsetType, u32)> = (0u32..)
            .zip(points)
            .map(|(index, &id)| (codes.est1(self.stages(&arena, index)[0]), id, index))
            .collect();
        let thinned = ask.as_ref().map_or(1.0, |ask| 1.0 / ask.passing);
        let second_count = (knobs.second_count(top) as f64 * thinned).ceil() as usize;
        self.best_candidates(
            &codes,
            &arena,
            first,
            second_count,
            knobs.final_count(top),
            ask,
        )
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

/// Runs of consecutive offsets in the ascending `points`.
fn run_count(points: &[PointOffsetType]) -> usize {
    let ends = points.windows(2).filter(|pair| pair[1] != pair[0] + 1);
    ends.count() + usize::from(!points.is_empty())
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
        assert_eq!(runs(&points), [(0, 2), (2, 1), (3, 1), (4, 1), (5, 1)]);
        assert_eq!(run_count(&points), 5);
        assert_eq!(run_count(&points[..2]), 1);
        assert_eq!(run_count(&[]), 0);
    }
}
