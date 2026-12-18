use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::iterator_ext::IteratorExt;
use common::types::{DeferredBehavior, PointOffsetType};
use itertools::Itertools;
use roaring::RoaringBitmap;

use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::facets::{FacetParams, FacetValue, FacetValueRef};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::{CardinalityEstimation, FacetIndex};
use crate::index::query_optimization::optimized_filter::{CHECK_BATCH_SIZE, OptimizedFilter};
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::read_view::stream_matches::StreamMatches;
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{Condition, FieldCondition, Filter, IntPayloadType, Match, ValueVariants};

/// Filter selectivity below which [`SegmentReadView::visit_filter_iter`] beats
/// [`SegmentReadView::visit_facet_iter`] on the full (non-sampling) path.
///
/// The `visit_filter_iter` cost grows linearly with selectivity, while the posting
/// walk with a precomputed probe is nearly flat.
///
/// If we make the `visit_filter_iter` cheaper, we can increase this value.
const ITER_FILTER_INDEX_SELECTIVITY: f64 = 0.1;

/// Multiplier from the user-facing `limit` to the per-segment sampling budget.
///
/// Together with [`MIN_SAMPLE_TARGET`] this determines how many distinct
/// candidate values the sampling phase tries to collect.
const OVERSAMPLE_FACTOR: usize = 10;

/// Lower bound on the per-segment sampling budget.
const MIN_SAMPLE_TARGET: usize = 1000;

/// Maximum number of consecutive points that may be drawn without introducing
/// any new candidate value before we give up.
const MAX_NO_NEW_POINTS: usize = 4096;

/// Per-segment sampling budget used in production: how many distinct candidate
/// values the sampling phase tries to collect.
pub(crate) fn default_sample_target(request: &FacetParams) -> usize {
    MIN_SAMPLE_TARGET.max(request.limit.saturating_mul(OVERSAMPLE_FACTOR))
}

/// Build a `field MATCH ANY [candidates]` filter.
fn candidate_match_filter(key: &JsonPath, candidates: &HashSet<FacetValue>) -> Filter {
    let mut strings: Vec<String> = Vec::new();
    let mut integers: Vec<IntPayloadType> = Vec::new();
    for value in candidates {
        match ValueVariants::from(value.clone()) {
            ValueVariants::String(string) => strings.push(string),
            ValueVariants::Integer(integer) => integers.push(integer),
            ValueVariants::Bool(_) => {
                unreachable!(
                    "this filter is only constructed for value sampling,
                    and bool index can only have 2 possible values"
                )
            }
        }
    }

    let any_match = if integers.is_empty() {
        Match::from(strings)
    } else {
        Match::from(integers)
    };

    Filter::new_must(Condition::Field(FieldCondition::new_match(
        key.clone(),
        any_match,
    )))
}

/// Which strategy [`SegmentReadView::approximate_facet`] executed.
///
/// Returned by [`SegmentReadView::approximate_facet_planned`] so tests can
/// assert the plan a fixture actually reaches, instead of only checking counts
/// (which every plan produces identically).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FacetPlan {
    /// The segment has no available points.
    EmptySegment,
    /// Full, no filter: read every value's count from the index.
    FullCounts,
    /// Full, selective filter: iterate filtered points, hash their values.
    FullFilterIter,
    /// Full, broad filter: walk every value's posting against a filter bitmap.
    FullFacetIter,
    /// Sampling, no filter: sample candidates, read their counts from the index.
    SamplingCounts,
    /// Sampling with a filter, but no sampled point matched it.
    SamplingNoCandidates,
    /// Sampling, selective filter: iterate `candidates AND filter`, hash values.
    SamplingFilterIter,
    /// Sampling, broad filter: walk candidates' postings against a lazy probe.
    SamplingFacetIter,
    /// Sampling, broad filter on a cold index: walk candidates' postings, checking in batches.
    SamplingFacetIterBatched,
}

/// How the user filter is use to check individual points.
///
/// It can be "lazy" and check against the index directly,
/// or precomputed and only check against a bitmap.
pub enum FilterProbe<'a> {
    /// Evaluate the filter lazily on each check.
    Lazy { context: OptimizedFilter<'a> },
    /// The filter was materialized into a bitmap of matching points.
    Precomputed(RoaringBitmap),
}

impl<'a> FilterProbe<'a> {
    fn check(&self, point_id: PointOffsetType) -> bool {
        match self {
            FilterProbe::Lazy { context, .. } => context.check_infallible(point_id),
            FilterProbe::Precomputed(bitmap) => bitmap.contains(point_id),
        }
    }
}

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    /// Top-level approximate-facet entry point. Picks the appropriate
    /// method for calculating facets
    pub fn approximate_facet(
        &self,
        request: &FacetParams,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashMap<FacetValue, usize>> {
        let (hits, _plan) =
            self.approximate_facet_planned(request, default_sample_target(request), is_stopped)?;
        Ok(hits)
    }

    /// [`Self::approximate_facet`] with an explicit sampling budget, also
    /// reporting which [`FacetPlan`] was executed.
    ///
    /// The sampling→full veto depends only on `sample_target / available_points`
    /// and the phase-2 choice only on filter selectivity, so tests can reach
    /// the same plans as production on a proportionally smaller fixture.
    pub(crate) fn approximate_facet_planned(
        &self,
        request: &FacetParams,
        sample_target: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<(HashMap<FacetValue, usize>, FacetPlan)> {
        // Shortcut if this segment has no points.
        let available_points = self.id_tracker.available_point_count();
        if available_points == 0 {
            return Ok((HashMap::new(), FacetPlan::EmptySegment));
        }

        let facet_index = self.facet_index_for(&request.key)?;

        // Sampling pays off when there are many more unique values than requested,
        // and the filter (if any) is broad enough for random draws to be cheap.
        let unique_values_count = facet_index.unique_values_count();

        // Both the sampling decision and the full facet need it, estimate it once.
        let filter_cardinality = match &request.filter {
            Some(filter) => Some((filter, self.payload_index.estimate_cardinality(filter)?)),
            None => None,
        };

        let use_sampling = if unique_values_count > sample_target {
            match &filter_cardinality {
                // Random sampling is too expensive with a restrictive filter,
                // check if we should abort sampling
                Some((filter, cardinality)) => {
                    // Expected number of draws from random id stream to reach `sample_target` values.
                    // Multiply before dividing: `points / uniques` truncates to 0 for
                    // multi-valued fields with more uniques than points, which would
                    // disable this veto entirely.
                    let expected_draws = sample_target
                        .saturating_mul(available_points)
                        .div_ceil(unique_values_count.max(1));
                    !self.should_pre_filter(filter, cardinality, Some(expected_draws))
                }
                None => true,
            }
        } else {
            false
        };

        if use_sampling {
            self.sampled_approximate_facet(&facet_index, request, sample_target, is_stopped)
        } else {
            self.full_approximate_facet(&facet_index, filter_cardinality, is_stopped)
        }
    }

    /// Aggregate counts over every distinct value in the index.
    fn full_approximate_facet(
        &self,
        facet_index: &impl FacetIndex,
        filter_cardinality: Option<(&Filter, CardinalityEstimation)>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<(HashMap<FacetValue, usize>, FacetPlan)> {
        let Some((filter, cardinality)) = filter_cardinality else {
            // No filter: count how many visible points each value has.
            let hits = self.get_facet_counts(facet_index, None)?;
            return Ok((hits, FacetPlan::FullCounts));
        };

        let available_points = self.id_tracker.available_point_count();

        // If traversing the entire filter is less than x% the available points, use it.
        // Otherwise, prefer to go over the facet index directly.
        let prefer_filter_iter = (cardinality.full_scan_evals(available_points) as f64)
            < ITER_FILTER_INDEX_SELECTIVITY * available_points as f64;

        if prefer_filter_iter {
            // Iterate the filter, then hash each value to get counts
            let hits = self.visit_filter_iter(facet_index, filter, &cardinality, is_stopped)?;
            Ok((hits, FacetPlan::FullFilterIter))
        } else {
            // Every posting element will be checked, so materializing the entire filter
            // is cheaper than that many per-point evaluations.
            let bitmap = self
                .payload_index
                .iter_filtered_points(
                    filter,
                    &cardinality,
                    is_stopped,
                    DeferredBehavior::VisibleOnly,
                )?
                .collect();
            let probe = FilterProbe::Precomputed(bitmap);

            // Check each values' points against the filter, count total per value.
            let hits = self.visit_facet_iter(facet_index, &probe, None, is_stopped)?;
            Ok((hits, FacetPlan::FullFacetIter))
        }
    }

    /// Sampling approximate-facet strategy for high-cardinality facet fields.
    ///
    /// Gets a set of candidates by random sampling, then calculates their counts.
    fn sampled_approximate_facet(
        &self,
        facet_index: &impl FacetIndex,
        request: &FacetParams,
        sample_target: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<(HashMap<FacetValue, usize>, FacetPlan)> {
        let Some(filter) = &request.filter else {
            // No filter: extract each values' count from the index, but sample candidates first
            let candidates =
                self.collect_candidate_values(sample_target, facet_index, None, is_stopped)?;

            let hits = self.get_facet_counts(facet_index, Some(candidates))?;
            return Ok((hits, FacetPlan::SamplingCounts));
        };

        let context = self.payload_index.filter_context(filter)?;

        // Phase 1: sample candidate values that match the filter.
        let candidates =
            self.collect_candidate_values(sample_target, facet_index, Some(&context), is_stopped)?;
        if candidates.is_empty() {
            return Ok((HashMap::new(), FacetPlan::SamplingNoCandidates));
        }

        let candidate_filter = candidate_match_filter(&request.key, &candidates);
        let candidate_cardinality = self.payload_index.estimate_cardinality(&candidate_filter)?;

        let new_filter = candidate_filter.merge_owned(filter.clone());
        let new_cardinality = self.payload_index.estimate_cardinality(&new_filter)?;

        let available_points = self.id_tracker.available_point_count();

        // Phase 2: get candidates' counts

        // If traversing the entire filter is less than x% the cardinality of filtering by candidates, use it.
        // Otherwise, prefer to go over the facet index directly.
        let prefer_filter_iter = (new_cardinality.full_scan_evals(available_points) as f64)
            < ITER_FILTER_INDEX_SELECTIVITY * candidate_cardinality.exp as f64;
        if prefer_filter_iter {
            // Visit the filtered points once, and hash candidate values out of the yielded points.
            let hits =
                self.visit_filter_iter(facet_index, &new_filter, &new_cardinality, is_stopped)?;
            Ok((hits, FacetPlan::SamplingFilterIter))
        } else if context.reads_cold_index() {
            // Walk the candidates' postings and check the filter in batches.
            let hits =
                self.visit_candidates_batched(facet_index, &context, candidates, is_stopped)?;
            Ok((hits, FacetPlan::SamplingFacetIterBatched))
        } else {
            // Walk each values' posting and check the probe.
            let probe = FilterProbe::Lazy { context };
            let hits = self.visit_facet_iter(facet_index, &probe, Some(candidates), is_stopped)?;
            Ok((hits, FacetPlan::SamplingFacetIter))
        }
    }

    /// **Walk filter index.** Iterate the points matching `filter` and hash the
    /// facet value(s) of each into a count map.
    ///
    /// `iter_filtered_points` with [`DeferredBehavior::VisibleOnly`] already
    /// excludes deferred and soft-deleted points, so the yielded ids can be
    /// hashed directly.
    fn visit_filter_iter<F: FacetIndex>(
        &self,
        facet_index: &F,
        filter: &Filter,
        cardinality: &CardinalityEstimation,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashMap<FacetValue, usize>> {
        let mut hits = HashMap::new();
        let points = self.payload_index.iter_filtered_points(
            filter,
            cardinality,
            is_stopped,
            DeferredBehavior::VisibleOnly,
        )?;
        facet_index.for_points_values(points, |_point_id, iter| {
            iter.for_each(|value| {
                let value = value.to_owned();
                *hits.entry(value).or_insert(0) += 1;
            });
        })?;
        Ok(hits)
    }

    /// Iterate every value's posting and count the points passing `probe`.
    fn visit_facet_iter<F: FacetIndex>(
        &self,
        facet_index: &F,
        probe: &FilterProbe<'_>,
        candidates: Option<HashSet<FacetValue>>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashMap<FacetValue, usize>> {
        let mut hits = HashMap::new();

        let max_id = self.deferred_internal_id().unwrap_or(PointOffsetType::MAX);

        // Count a value's posting points that are visible and pass the probe.
        let count_matching = |iter: &mut dyn Iterator<Item = PointOffsetType>| -> usize {
            #[cfg(debug_assertions)]
            let iter = {
                let mut prev_id = None;
                iter.inspect(move |&id| {
                    let previous = prev_id.get_or_insert(id);
                    debug_assert!(*previous <= id, "Sorted iter assertion broken");
                    *previous = id;
                })
            };

            iter.dedup()
                .take_while(|&point_id| point_id < max_id)
                .filter(|&point_id| probe.check(point_id))
                .count()
        };

        match candidates {
            // Sampling: visit only the candidate values' postings.
            Some(candidates) => {
                facet_index.for_values_map(candidates.into_iter(), |value, iter| {
                    check_process_stopped(is_stopped)?;
                    let count = count_matching(iter);
                    if count > 0 {
                        hits.insert(value, count);
                    }
                    Ok(())
                })?;
            }
            // Full scan: visit every value's posting.
            None => {
                facet_index.for_each_value_map(|value, iter| {
                    check_process_stopped(is_stopped)?;
                    let count = count_matching(iter);
                    if count > 0 {
                        hits.insert(value.to_owned(), count);
                    }
                    Ok(())
                })?;
            }
        }

        Ok(hits)
    }

    /// [`Self::visit_facet_iter`] of the `candidates` with a filter that reads a cold index:
    /// the points are checked across postings in batches, so that the reads of a batch overlap.
    fn visit_candidates_batched<F: FacetIndex>(
        &self,
        facet_index: &F,
        filter: &OptimizedFilter<'_>,
        candidates: HashSet<FacetValue>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashMap<FacetValue, usize>> {
        let max_id = self.deferred_internal_id().unwrap_or(PointOffsetType::MAX);
        let mut values = Vec::with_capacity(candidates.len());
        let mut counts = vec![0; candidates.len()];
        let mut batch = Vec::with_capacity(CHECK_BATCH_SIZE);
        let mut checks = 0;
        let mut check_batch = |batch: &mut Vec<PostingPoint>| -> OperationResult<()> {
            let matched = filter.check_batched(batch, Select::Matches, Rest::Discard)?;
            for point in &batch[..matched] {
                counts[point.value_index] += 1;
            }
            batch.clear();
            Ok(())
        };
        facet_index.for_values_map(candidates.into_iter(), |value, iter| {
            check_process_stopped(is_stopped)?;
            for id in iter.dedup().take_while(|&point_id| point_id < max_id) {
                batch.push(PostingPoint {
                    value_index: values.len(),
                    id,
                });
                // The points of a posting are sorted, so a batch of them reads few blocks of the filter's index.
                // Batches grow with the checks made so far.
                if batch.len() == CHECK_BATCH_SIZE.max(checks) {
                    checks += batch.len();
                    check_batch(&mut batch)?;
                }
            }
            values.push(value);
            Ok(())
        })?;
        check_batch(&mut batch)?;
        Ok(values
            .into_iter()
            .zip(counts)
            .filter(|&(_, count)| count > 0)
            .collect())
    }

    fn get_facet_counts(
        &self,
        facet_index: &impl FacetIndex,
        candidates: Option<HashSet<FacetValue>>,
    ) -> Result<HashMap<FacetValue, usize>, OperationError> {
        let mut hits = HashMap::new();
        let deferred_internal_id = self.deferred_internal_id();
        match candidates {
            // Sampling: count only the candidate values, looking each up directly.
            Some(candidates) => {
                facet_index.for_counts_per_value(
                    candidates.into_iter(),
                    deferred_internal_id,
                    |hit| {
                        if hit.count > 0 {
                            hits.insert(hit.value, hit.count);
                        }
                        Ok(())
                    },
                )?;
            }
            // No sampling: count every value in the index.
            None => {
                facet_index.for_each_count_per_value(deferred_internal_id, |hit| {
                    if hit.count > 0 {
                        hits.insert(hit.value.to_owned(), hit.count);
                    }
                    Ok(())
                })?;
            }
        }
        Ok(hits)
    }

    /// Phase 1 of the sampling algorithm — see module docs.
    fn collect_candidate_values<F: FacetIndex>(
        &self,
        sample_target: usize,
        facet_index: &F,
        filter: Option<&OptimizedFilter<'_>>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashSet<FacetValue>> {
        // Build a stream of random internal point IDs to draw from.
        let draws = self
            .id_tracker
            .point_mappings()
            .iter_random_visible()
            .map(|(_external_id, internal_id)| internal_id);
        let Some(filter) = filter else {
            return sample_values(draws, sample_target, facet_index, is_stopped);
        };
        if !filter.reads_cold_index() {
            let draws = draws.filter(|&internal_id| filter.check_infallible(internal_id));
            return sample_values(draws, sample_target, facet_index, is_stopped);
        }
        let draws = draws.map(|internal_id| ((), internal_id));
        StreamMatches::new(filter, draws.stop_if(is_stopped), None, None)
            .map_ok(|((), internal_id)| internal_id)
            .process_results(|draws| sample_values(draws, sample_target, facet_index, is_stopped))?
    }

    /// Resolve the facet index for `request`, erroring if the field is not a
    /// map index.
    fn facet_index_for(&self, key: &JsonPath) -> OperationResult<impl FacetIndex + '_> {
        self.payload_index.facet_index_for(key).ok_or_else(|| {
            OperationError::MissingMapIndexForFacet {
                key: key.to_string(),
            }
        })
    }

    pub fn facet_values(
        &self,
        key: &JsonPath,
        filter: Option<&Filter>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<BTreeSet<FacetValue>> {
        let facet_index = self.facet_index_for(key)?;
        let mut values = BTreeSet::new();

        if let Some(filter) = filter {
            let filter_cardinality = self.payload_index.estimate_cardinality(filter)?;

            let points = self
                .payload_index
                .iter_filtered_points(
                    filter,
                    &filter_cardinality,
                    is_stopped,
                    DeferredBehavior::VisibleOnly,
                )?
                .filter(|&point_id| !self.id_tracker.is_deleted_point(point_id));
            facet_index.for_points_values(points, |_point_id, iter| {
                values.extend(iter.map(|v| v.to_owned()));
            })?;
        } else {
            facet_index.for_each_visible_value(self.deferred_internal_id(), |value_ref| {
                check_process_stopped(is_stopped)?;
                values.insert(value_ref.to_owned());
                Ok(())
            })?;
        };

        Ok(values)
    }
}

/// Distinct values of the points of `draws`, until `sample_target` of them are seen or [`MAX_NO_NEW_POINTS`] draws in a row bring no new one.
fn sample_values(
    draws: impl Iterator<Item = PointOffsetType>,
    sample_target: usize,
    facet_index: &impl FacetIndex,
    is_stopped: &AtomicBool,
) -> OperationResult<HashSet<FacetValue>> {
    let mut seen: HashSet<FacetValue> = HashSet::with_capacity(sample_target);
    let mut seen_streak: usize = 0;
    let is_finished = AtomicBool::new(false);
    // A batched index reads all its input before calling back: chunks let `is_finished` stop it.
    // A chunk of `sample_target` points overshoots the sample by at most one sample.
    let mut draws = draws.stop_if(is_stopped).stop_if(&is_finished).peekable();
    while draws.peek().is_some() {
        facet_index.for_points_values(
            draws.by_ref().take(MAX_NO_NEW_POINTS.min(sample_target)),
            |_point_id, vals_iter: &mut dyn Iterator<Item = FacetValueRef<'_>>| {
                for v in vals_iter {
                    if seen_streak >= MAX_NO_NEW_POINTS || seen.len() >= sample_target {
                        is_finished.store(true, Ordering::Relaxed);
                        break;
                    }
                    if seen.insert(v.to_owned()) {
                        seen_streak = 0;
                    } else {
                        seen_streak += 1;
                    }
                }
            },
        )?;
    }
    Ok(seen)
}

/// A point of a posting, and the index of the posting's value in the visited values.
#[derive(Clone, Copy, Debug)]
struct PostingPoint {
    value_index: usize,
    id: PointOffsetType,
}

impl CheckItem for PostingPoint {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}
