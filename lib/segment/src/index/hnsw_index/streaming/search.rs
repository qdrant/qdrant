//! The streaming search algorithm.
//! See the [module docs](super).

use std::cmp::max;
use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::bitpacking_links::PackedLinksIterator;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use common::universal_io::UniversalRead;
use itertools::Itertools;

use super::{LinksStream, acorn};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::GraphWithVectorsScorers;
use crate::index::hnsw_index::entry_points::EntryPoint;
use crate::index::hnsw_index::graph_layers::{SearchAlgorithm, SearchEntry};
use crate::index::hnsw_index::graph_layers_batched::GraphLayersBatched;
use crate::index::hnsw_index::point_scorer::FilteredBytesScorer;
use crate::index::hnsw_index::search_context::SearchContext;
use crate::index::visited_pool::VisitedListHandle;
use crate::vector_storage::query_scorer::QueryScorerBytes;

#[derive(Debug, Clone, Copy)]
pub(super) enum Tag {
    /// Speculative read issued during the upper-level descent.
    Entry { generation: u32, level: usize },
    /// Regular level-0 expansion (HNSW).
    Level0,
    /// ACORN level-0 expansion: the entry of a candidate.
    AcornCandidate { expansion: u32 },
    /// ACORN level-0 expansion: the entry of a bridge (a 1-hop neighbor that
    /// doesn't match the filter) of a candidate, for its 2-hop neighbors.
    AcornBridge { expansion: u32 },
}

/// User data of a read: why it was requested and for which point.
#[derive(Debug, Clone, Copy)]
pub(super) struct Req {
    pub(super) tag: Tag,
    pub(super) point: PointOffsetType,
}

fn schedule_all<S: UniversalRead>(
    stream: &mut LinksStream<'_, S, Req>,
    generation: u32,
    point: PointOffsetType,
    from_level: usize,
) -> OperationResult<()> {
    for level in (0..=from_level).rev() {
        let tag = Tag::Entry { generation, level };
        stream.schedule(Req { tag, point }, point, level)?;
    }
    Ok(())
}

/// Level-0 entry of the point the upper-level descent ended at.
pub(super) enum Prefetched {
    /// Still in flight, scheduled in this descent generation.
    InFlight { generation: u32 },
    /// Already arrived during the descent: base score, and all links (in
    /// order, not filtered) scored by their link vectors.
    Arrived {
        base_score: ScoreType,
        links: Vec<ScoredPointOffset>,
    },
}

/// Streaming search from `entry` down to level 0, reading entries through
/// `stream` with up to `window` level-0 reads in flight.
///
/// - [`SearchEntry::Point`]: greedy descent over the upper levels, then
///   level 0 from the point it ends at. `entry_score` is called with the
///   entry point after its first reads are scheduled, so a blocking score
///   lookup overlaps with them.
/// - [`SearchEntry::Seeds`]: level 0 from all seeds at once (`entry_score` is
///   not called).
///
/// Level 0 is searched with `algorithm`: the upper-level descent is the same
/// for both.
#[allow(clippy::too_many_arguments)]
pub(super) fn search_core<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    top: usize,
    ef: usize,
    algorithm: SearchAlgorithm,
    scorers: GraphWithVectorsScorers<'_>,
    entry: &SearchEntry,
    window: usize,
    is_stopped: &AtomicBool,
    mut stream: LinksStream<'_, S, Req>,
    entry_score: impl FnOnce(PointOffsetType) -> OperationResult<ScoreType>,
) -> OperationResult<Vec<ScoredPointOffset>> {
    let ef = max(ef, top);
    let mut links_buf: Vec<Link> = Vec::with_capacity(2 * graph.hnsw_m.level_m(0));

    let (entries, prefetched) = match entry {
        SearchEntry::Point(entry_point) => {
            let (current, prefetched) = descend(
                graph,
                scorers,
                *entry_point,
                is_stopped,
                &mut stream,
                entry_score,
                &mut links_buf,
            )?;
            (vec![current], Some((current.idx, prefetched)))
        }
        SearchEntry::Seeds(seeds) => {
            trace::mark!("stream seeds ({} points)", seeds.len());
            (seeds.clone(), None)
        }
    };

    match algorithm {
        SearchAlgorithm::Hnsw => search_level0(
            graph,
            top,
            ef,
            scorers,
            &entries,
            prefetched,
            window,
            is_stopped,
            &mut stream,
            &mut links_buf,
        ),
        SearchAlgorithm::Acorn => acorn::search_level0_acorn(
            graph,
            top,
            ef,
            scorers,
            &entries,
            prefetched,
            window,
            is_stopped,
            &mut stream,
        ),
    }
}

/// Greedy descent over the upper levels, from `entry_point` down to level 1.
///
/// Returns the point to start level 0 from and the state of its level-0
/// entry, which is always requested during the descent.
fn descend<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    scorers: GraphWithVectorsScorers<'_>,
    entry_point: EntryPoint,
    is_stopped: &AtomicBool,
    stream: &mut LinksStream<'_, S, Req>,
    entry_score: impl FnOnce(PointOffsetType) -> OperationResult<ScoreType>,
    links_buf: &mut Vec<Link>,
) -> OperationResult<(ScoredPointOffset, Prefetched)> {
    let links_scorer = scorers.links_bytes;
    let base_scorer = scorers.base;

    trace::mark!("stream entry begin (from level {})", entry_point.level);
    let mut generation = 0u32;
    schedule_all(stream, generation, entry_point.point_id, entry_point.level)?;

    // Overlaps with the reads scheduled above.
    let mut current = ScoredPointOffset {
        idx: entry_point.point_id,
        score: entry_score(entry_point.point_id)?,
    };

    // Best neighbor (upper levels) of the current point, per level.
    let mut best_at: Vec<Option<Option<ScoredPointOffset>>> = vec![None; entry_point.level + 1];

    // Level-0 entry of the current point, if it arrived during the descent:
    // (generation, base score, scored links).
    let mut level0_ready: Option<(u32, f32, Vec<ScoredPointOffset>)> = None;

    let mut level = entry_point.level;
    while level > 0 {
        check_process_stopped(is_stopped)?;
        while best_at[level].is_none() {
            check_process_stopped(is_stopped)?;
            let arrived = stream.wait_with_vectors(
                |req, base_vector, links_iter, link_vectors| match req.tag {
                    Tag::Entry {
                        generation: g,
                        level: l,
                    } if g == generation && l > 0 => {
                        let best = best_neighbor(
                            links_scorer,
                            graph.hnsw_m.level_m(l),
                            links_iter,
                            &link_vectors,
                            links_buf,
                        )?;
                        Ok(Some((l, best)))
                    }
                    Tag::Entry {
                        generation: g,
                        level: 0,
                    } if g == generation => {
                        let base_score = base_scorer.score_bytes(base_vector);
                        let links = links_iter
                            .zip(link_vectors)
                            .map(|(idx, link_vector)| ScoredPointOffset {
                                idx,
                                score: links_scorer.scorer_bytes.score_bytes(link_vector),
                            })
                            .collect();
                        level0_ready = Some((g, base_score, links));
                        Ok(None)
                    }
                    Tag::Entry { .. }
                    | Tag::Level0
                    | Tag::AcornCandidate { .. }
                    | Tag::AcornBridge { .. } => Ok(None),
                },
            )?;
            match arrived {
                None => unreachable!("entry read for the current point must be in flight"),
                Some(None) => {}
                Some(Some((l, best))) => best_at[l] = Some(best),
            }
        }
        let best = best_at[level].take().flatten();
        match best {
            Some(best) if best.score > current.score => {
                trace::mark!("stream entry hop at level {level}");
                current = best;
                generation += 1;
                best_at.iter_mut().for_each(|b| *b = None);
                schedule_all(stream, generation, current.idx, level)?;
            }
            _ => level -= 1,
        }
    }

    let prefetched = match level0_ready {
        Some((g, base_score, links)) if g == generation => {
            Prefetched::Arrived { base_score, links }
        }
        Some(_) | None => Prefetched::InFlight { generation },
    };
    Ok((current, prefetched))
}

/// Streaming beam search on level 0 from `entries`.
///
/// `prefetched`: the level-0 entry of this point (one of `entries`) was
/// already requested by the descent, so it is not scheduled again.
#[allow(clippy::too_many_arguments)]
fn search_level0<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    top: usize,
    ef: usize,
    scorers: GraphWithVectorsScorers<'_>,
    entries: &[ScoredPointOffset],
    prefetched: Option<(PointOffsetType, Prefetched)>,
    window: usize,
    is_stopped: &AtomicBool,
    stream: &mut LinksStream<'_, S, Req>,
    links_buf: &mut Vec<Link>,
) -> OperationResult<Vec<ScoredPointOffset>> {
    let links_scorer = scorers.links_bytes;
    let base_scorer = scorers.base;
    let member_limit = match graph.hnsw_m.level_m(0) {
        0 => usize::MAX,
        m => m,
    };

    trace::mark!("stream level0 begin (window={window})");
    let mut visited_list = graph.visited_pool.get(graph.num_points());
    let mut links_ctx = SearchContext::with_entries(ef, entries, &mut visited_list);
    let mut base_ctx = SearchContext::new(ef);

    let mut useful_in_flight = 0usize;
    // Generation of the descent read that is still useful on level 0.
    let mut prefetched_generation = None;
    if let Some((point, prefetched)) = prefetched {
        let popped = links_ctx.candidates.pop();
        debug_assert_eq!(popped.map(|p| p.idx), Some(point));
        match prefetched {
            Prefetched::InFlight { generation } => {
                useful_in_flight = 1;
                prefetched_generation = Some(generation);
            }
            Prefetched::Arrived { base_score, links } => {
                base_ctx.process_candidate(ScoredPointOffset {
                    idx: point,
                    score: base_score,
                });
                // First `member_limit` matches, as `expand` would take them.
                links_buf.clear();
                links_buf.extend(links.iter().enumerate().map(|(position, link)| Link {
                    id: link.idx,
                    position: position as u32,
                }));
                let n = links_scorer.filters.check_batched(
                    links_buf,
                    Select::Matches,
                    Rest::Discard,
                )?;
                // The filter reorders the links, see `admit_matches`.
                links_buf[..n].sort_unstable_by_key(|link| link.position);
                for link in &links_buf[..n.min(member_limit)] {
                    if !visited_list.check_and_update_visited(link.id) {
                        links_ctx.process_candidate(links[link.position as usize]);
                    }
                }
            }
        }
    }

    loop {
        check_process_stopped(is_stopped)?;

        let eligible = |ctx: &SearchContext| {
            ctx.candidates
                .peek()
                .is_some_and(|c| c.score >= ctx.lower_bound())
        };
        while useful_in_flight < window && eligible(&links_ctx) {
            let candidate = links_ctx.candidates.pop().unwrap();
            stream.schedule(
                Req {
                    tag: Tag::Level0,
                    point: candidate.idx,
                },
                candidate.idx,
                0,
            )?;
            useful_in_flight += 1;
        }
        // Unlike the batched search, the first candidate below the lower bound
        // is not read: it would cost one more round trip.
        if useful_in_flight == 0 && !eligible(&links_ctx) {
            break;
        }

        let arrived = stream.wait_with_vectors(|req, base_vector, links_iter, link_vectors| {
            let is_useful = match req.tag {
                Tag::Level0 => true,
                Tag::Entry { generation, level } => {
                    Some(generation) == prefetched_generation && level == 0
                }
                Tag::AcornCandidate { .. } | Tag::AcornBridge { .. } => false,
            };
            if !is_useful {
                return Ok(false);
            }
            expand(
                req.point,
                base_vector,
                links_iter,
                &link_vectors,
                links_scorer,
                base_scorer,
                member_limit,
                &mut visited_list,
                &mut links_ctx,
                &mut base_ctx,
                links_buf,
            )?;
            Ok(true)
        })?;
        match arrived {
            Some(true) => useful_in_flight -= 1,
            Some(false) => {}
            None => break,
        }
    }
    trace::mark!(
        "stream level0 done ({} stale in flight)",
        stream.in_flight()
    );

    Ok(base_ctx.nearest.into_iter_sorted().take(top).collect_vec())
}

/// Best (by link vector score) filtered neighbor among the first `limit` matches.
fn best_neighbor(
    links_scorer: &FilteredBytesScorer,
    limit: usize,
    links_iter: PackedLinksIterator<'_>,
    link_vectors: &std::slice::ChunksExact<'_, u8>,
    links: &mut Vec<Link>,
) -> OperationResult<Option<ScoredPointOffset>> {
    let member_limit = if limit == 0 { usize::MAX } else { limit };
    links.clear();
    links.extend(links_iter.enumerate().map(|(position, id)| Link {
        id,
        position: position as u32,
    }));
    let n = links_scorer
        .filters
        .check_batched(links, Select::Matches, Rest::Discard)?;
    let mut best: Option<ScoredPointOffset> = None;
    for link in &links[..n.min(member_limit)] {
        let score = links_scorer
            .scorer_bytes
            .score_bytes(nth(link_vectors, link.position as usize));
        if best.is_none_or(|b| score > b.score) {
            best = Some(ScoredPointOffset {
                idx: link.id,
                score,
            });
        }
    }
    Ok(best)
}

/// Same as the per-candidate body of `search_on_level_with_vectors`.
#[allow(clippy::too_many_arguments)]
fn expand(
    point: PointOffsetType,
    base_vector: &[u8],
    links_iter: PackedLinksIterator<'_>,
    link_vectors: &std::slice::ChunksExact<'_, u8>,
    links_scorer: &FilteredBytesScorer,
    base_scorer: &dyn QueryScorerBytes,
    member_limit: usize,
    visited_list: &mut VisitedListHandle,
    links_ctx: &mut SearchContext,
    base_ctx: &mut SearchContext,
    links: &mut Vec<Link>,
) -> OperationResult<()> {
    base_ctx.process_candidate(ScoredPointOffset {
        idx: point,
        score: base_scorer.score_bytes(base_vector),
    });

    links.clear();
    for (position, id) in links_iter.enumerate() {
        if !visited_list.check_and_update_visited(id) {
            links.push(Link {
                id,
                position: position as u32,
            });
        }
    }
    let n = links_scorer
        .filters
        .check_batched(links, Select::Matches, Rest::Discard)?;
    // The filter reorders the links, see `admit_matches`.
    links[..n].sort_unstable_by_key(|link| link.position);
    let scored = n.min(member_limit);
    for link in &links[scored..n] {
        visited_list.unvisit(link.id);
    }
    for link in &links[..scored] {
        links_ctx.process_candidate(ScoredPointOffset {
            idx: link.id,
            score: links_scorer
                .scorer_bytes
                .score_bytes(nth(link_vectors, link.position as usize)),
        });
    }
    Ok(())
}

/// A neighbor id and its position in the links list (to find its link vector).
#[derive(Clone, Copy, Debug)]
pub(super) struct Link {
    pub(super) id: PointOffsetType,
    pub(super) position: u32,
}

impl CheckItem for Link {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}

fn nth<'a>(link_vectors: &std::slice::ChunksExact<'a, u8>, position: usize) -> &'a [u8] {
    link_vectors.clone().nth(position).unwrap()
}
