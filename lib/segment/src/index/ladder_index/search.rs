use std::cell::OnceCell;

use common::bitvec::BitSliceExt as _;
use common::condition_checker::{ConditionChecker as _, Rest, Select};
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::UniversalRead;
use parking_lot::Mutex;

use super::candidates::{Found, LeafChoice, LeafFilter};
use super::data::LadderData;
use super::env::{LadderSearchKnobs, filter_knobs};
use super::estimates::Estimates;
use super::limits::Limits;
use super::matching::{Ask, Looks, expected_to_ask, look_until_enough};
use super::pca::dot;
use super::plan_kinds::{FilterPlanKind, count_plan};
use super::points_plan::PointsPlan;
use super::split::{DeletedPoints, Known, Split, SplitFilter, has_conditions, split_filter};
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::common::operation_time_statistics::{
    OperationDurationsAggregator, ScopeDurationMeasurer,
};
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::{QueryVector, VectorInternal};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::plain_vector_index::read_view::PlainVectorIndexReadView;
use crate::types::{Distance, Filter, SearchParams};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

/// Where the external id and version of the found points come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IdSource {
    /// The id tracker, as with any other index. For a segment whose points may get a new
    /// version after the build.
    Tracker,
    /// The final records of the index, as they were at build.
    Index,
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
/// The plain scan does without `indexed_only`: on a segment without an index it would return nothing,
/// and this one has an index.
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
    let plain_params = params.map(|params| {
        let mut params = params.clone();
        params.indexed_only = false;
        params
    });
    let plain_params = plain_params.as_ref();
    let exact = params.is_some_and(|params| params.exact);
    let any_through_ladder = vectors.iter().any(|query| dense_nearest(query).is_some());
    if exact || top == 0 || !any_through_ladder {
        return view.search(vectors, filter, top, plain_params, query_context);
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
    // The share of the points of the index that are left
    let left = view.id_tracker.available_point_count().max(1) as f64;
    let left = (left / data.config.indexed_vector_count.max(1) as f64).min(1.0);
    let distance = view.vector_storage.distance();
    let dim = data.config.dim;

    // `hnsw_ef` of a request stands in for the number of leaves to probe: the index answers
    // where an HNSW would, and this is the knob of that request for the search width
    let probe_leaves = params
        .and_then(|params| params.hnsw_ef)
        .unwrap_or(knobs.probe_leaves);
    let filter_knobs = filter_knobs();
    let limits = Limits::new(&data.config, knobs, &filter_knobs, probe_leaves, top);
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
            let listed = if (in_ram || split.checks_every_point) && limits.is_narrow(expected) {
                Some((payload_index.query_points(filter, &is_stopped)?, None))
            } else {
                match &split.listed {
                    Some(listed) if limits.is_narrow(listed.points) => listed
                        .read(&estimates, all_points, limits.by_list, &is_stopped)?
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
                    probe: limits.wanted_leaves(expected).min(limits.most_leaves),
                    passing: split.listed.as_ref().map_or(1.0, |listed| {
                        (listed.points.max(1) as f64 / limits.indexed as f64).min(1.0)
                    }),
                },
            }
        }
    };

    vectors
        .iter()
        .map(|&query| {
            check_process_stopped(&query_context.is_stopped())?;
            let Some(dense) = dense_nearest(query) else {
                let mut found = view.search(&[query], filter, top, plain_params, query_context)?;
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
                            probe: limits.base_probe,
                            first_leaves: limits.first_leaves(limits.base_probe),
                            budget: limits.cells,
                            passing: left,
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
                                first_leaves: limits.first_leaves(*probe),
                                budget: limits.filtered_cells,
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
                                limits.indexed,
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
            count_plan(kind);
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
