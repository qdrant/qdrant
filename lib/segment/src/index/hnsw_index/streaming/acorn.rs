//! Streaming ACORN-1 search on level 0, for graphs with inline vectors.
//!
//! Same neighbor selection as
//! [`GraphLayersBatched::search_on_level_acorn_with_vectors`], but reads are
//! consumed in completion order instead of in rounds:
//!
//! - An *expansion* starts by reading the entry of a candidate. When it
//!   arrives, its base vector is scored, 1-hop neighbors matching the filter
//!   become candidates right away, and the entries of its bridges (1-hop
//!   neighbors that don't match) are scheduled.
//! - When a bridge entry arrives, up to `hop2_limit` of its 2-hop neighbors
//!   matching the filter become candidates.
//! - An expansion is in progress until its candidate and all its bridges
//!   have arrived. Up to `window` expansions are in progress at a time, so a
//!   search has about as many reads in flight as a batched round with
//!   `batch_size = window`.
//!
//! [`GraphLayersBatched::search_on_level_acorn_with_vectors`]: crate::index::hnsw_index::graph_layers_batched::GraphLayersBatched

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use common::universal_io::UniversalRead;
use itertools::Itertools;

use super::LinksStream;
use super::search::{Link, Prefetched, Req, Tag};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::GraphWithVectorsScorers;
use crate::index::hnsw_index::graph_layers::evenly_spaced;
use crate::index::hnsw_index::graph_layers_batched::GraphLayersBatched;
use crate::index::hnsw_index::point_scorer::FilteredBytesScorer;
use crate::index::hnsw_index::search_context::SearchContext;
use crate::index::visited_pool::VisitedListHandle;
use crate::vector_storage::query_scorer::QueryScorerBytes;

/// Streaming ACORN-1 beam search on level 0 from `entries`.
///
/// `prefetched`: the level-0 entry of this point (one of `entries`) was
/// already requested by the descent, so it is not scheduled again.
#[allow(clippy::too_many_arguments)]
pub(super) fn search_level0_acorn<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    top: usize,
    ef: usize,
    scorers: GraphWithVectorsScorers<'_>,
    entries: &[ScoredPointOffset],
    prefetched: Option<(PointOffsetType, Prefetched)>,
    window: usize,
    is_stopped: &AtomicBool,
    stream: &mut LinksStream<'_, S, Req>,
) -> OperationResult<Vec<ScoredPointOffset>> {
    trace::mark!("stream acorn level0 begin (window={window})");

    // Same invariants of the two visited lists as in
    // `GraphLayers::search_on_level_acorn`.
    let mut hop1_visited = graph.visited_pool.get(graph.num_points());
    let hop2_visited = graph.visited_pool.get(graph.num_points());
    let links_ctx = SearchContext::with_entries(ef, entries, &mut hop1_visited);

    // Same limits as in `search_on_level_acorn`.
    let hop_limit = match graph.hnsw_m.level_m(0) {
        0 => usize::MAX,
        m => m,
    };
    let mut state = State {
        links_scorer: scorers.links_bytes,
        base_scorer: scorers.base,
        hop1_limit: hop_limit,
        hop2_limit: hop_limit,
        links_ctx,
        base_ctx: SearchContext::new(ef),
        hop1_visited,
        hop2_visited,
        hop1_links: Vec::new(),
        unchecked_hop1: Vec::new(),
        unchecked_hop2: Vec::new(),
        tail_bridges: Vec::new(),
        bridges: Vec::new(),
    };

    // Reads not arrived yet, per expansion (indexed by expansion id).
    let mut pending: Vec<u32> = Vec::new();
    // Number of expansions with pending reads.
    let mut in_progress = 0usize;

    // Generation of the descent read that is still useful on level 0. It is
    // the candidate read of expansion 0.
    let mut prefetched_generation = None;
    if let Some((point, prefetched)) = prefetched {
        let popped = state.links_ctx.candidates.pop();
        debug_assert_eq!(popped.map(|p| p.idx), Some(point));
        match prefetched {
            Prefetched::InFlight { generation } => {
                prefetched_generation = Some(generation);
                pending.push(1);
                in_progress += 1;
            }
            Prefetched::Arrived { base_score, links } => {
                state.expand_candidate(
                    point,
                    base_score,
                    links.iter().map(|link| (link.idx, link.score)),
                    |score| score,
                )?;
                let expansion = new_expansion(&mut pending);
                in_progress +=
                    schedule_bridges(stream, &mut state.bridges, expansion, &mut pending)?;
            }
        }
    }

    loop {
        check_process_stopped(is_stopped)?;

        while in_progress < window && state.eligible() {
            let candidate = state.links_ctx.candidates.pop().unwrap();
            let expansion = new_expansion(&mut pending);
            pending[expansion as usize] = 1;
            in_progress += 1;
            stream.schedule(
                Req {
                    tag: Tag::AcornCandidate { expansion },
                    point: candidate.idx,
                },
                candidate.idx,
                0,
            )?;
        }
        // Unlike the batched search, the first candidate below the lower bound
        // is not read: it would cost one more round trip.
        if in_progress == 0 && !state.eligible() {
            break;
        }

        let arrived = stream.wait_with_vectors(|req, base_vector, links_iter, link_vectors| {
            let links_scorer = state.links_scorer;
            match req.tag {
                Tag::AcornCandidate { expansion } => {
                    let base_score = state.base_scorer.score_bytes(base_vector);
                    state.expand_candidate(
                        req.point,
                        base_score,
                        links_iter.zip(link_vectors),
                        |link_vector| links_scorer.scorer_bytes.score_bytes(link_vector),
                    )?;
                    Ok(Some(expansion))
                }
                Tag::Entry {
                    generation,
                    level: 0,
                } if Some(generation) == prefetched_generation => {
                    let base_score = state.base_scorer.score_bytes(base_vector);
                    state.expand_candidate(
                        req.point,
                        base_score,
                        links_iter.zip(link_vectors),
                        |link_vector| links_scorer.scorer_bytes.score_bytes(link_vector),
                    )?;
                    Ok(Some(0))
                }
                Tag::AcornBridge { expansion } => {
                    // A bridge doesn't match the filter: its base vector is
                    // not a result.
                    state.expand_bridge(links_iter.zip(link_vectors))?;
                    Ok(Some(expansion))
                }
                // Stale reads of the descent.
                Tag::Entry { .. } | Tag::Level0 => Ok(None),
            }
        })?;
        let expansion = match arrived {
            Some(Some(expansion)) => expansion,
            Some(None) => continue,
            None => break,
        };

        let left = &mut pending[expansion as usize];
        *left -= 1;
        if *left == 0 {
            in_progress -= 1;
        }
        // Bridges of a candidate that just arrived (none after a bridge).
        in_progress += schedule_bridges(stream, &mut state.bridges, expansion, &mut pending)?;
    }
    trace::mark!(
        "stream acorn level0 done ({} expansions, {} stale in flight)",
        pending.len(),
        stream.in_flight()
    );

    Ok(state
        .base_ctx
        .nearest
        .into_iter_sorted()
        .take(top)
        .collect_vec())
}

/// Register a new expansion with no pending reads, return its id.
fn new_expansion(pending: &mut Vec<u32>) -> u32 {
    pending.push(0);
    (pending.len() - 1) as u32
}

/// Schedule the reads of `bridges` (drained) for `expansion`.
///
/// Returns 1 if this made the expansion in progress, 0 otherwise.
fn schedule_bridges<S: UniversalRead>(
    stream: &mut LinksStream<'_, S, Req>,
    bridges: &mut Vec<PointOffsetType>,
    expansion: u32,
    pending: &mut [u32],
) -> OperationResult<usize> {
    if bridges.is_empty() {
        return Ok(0);
    }
    let left = &mut pending[expansion as usize];
    let was_idle = *left == 0;
    *left += bridges.len() as u32;
    for bridge in bridges.drain(..) {
        stream.schedule(
            Req {
                tag: Tag::AcornBridge { expansion },
                point: bridge,
            },
            bridge,
            0,
        )?;
    }
    Ok(usize::from(was_idle))
}

/// Search state shared by all expansions.
struct State<'a, 'v> {
    links_scorer: &'a FilteredBytesScorer<'a>,
    base_scorer: &'a dyn QueryScorerBytes,
    hop1_limit: usize,
    hop2_limit: usize,

    links_ctx: SearchContext,
    base_ctx: SearchContext,
    hop1_visited: VisitedListHandle<'v>,
    hop2_visited: VisitedListHandle<'v>,

    // Buffers, reused across expansions.
    hop1_links: Vec<Hop1Link>,
    unchecked_hop1: Vec<Link>,
    unchecked_hop2: Vec<ScoredLink>,
    tail_bridges: Vec<PointOffsetType>,
    /// Bridges selected by the last [`Self::expand_candidate`], to schedule.
    bridges: Vec<PointOffsetType>,
}

impl State<'_, '_> {
    /// Whether the best candidate is worth expanding.
    fn eligible(&self) -> bool {
        self.links_ctx
            .candidates
            .peek()
            .is_some_and(|c| c.score >= self.links_ctx.lower_bound())
    }

    /// The entry of candidate `point` arrived: score it, take the 1-hop
    /// neighbors matching the filter as candidates, and select bridges into
    /// [`Self::bridges`].
    ///
    /// Same selection as one candidate of a round in
    /// `GraphLayersBatched::search_on_level_acorn_with_vectors`. `links` are
    /// all links of the entry, in order, with something `score` turns into a
    /// link vector score: only unvisited ones are scored.
    fn expand_candidate<T>(
        &mut self,
        point: PointOffsetType,
        base_score: ScoreType,
        links: impl Iterator<Item = (PointOffsetType, T)>,
        score: impl Fn(T) -> ScoreType,
    ) -> OperationResult<()> {
        self.base_ctx.process_candidate(ScoredPointOffset {
            idx: point,
            score: base_score,
        });

        self.hop1_links.clear();
        self.unchecked_hop1.clear();
        for (rank, (hop1, link)) in links.enumerate() {
            if !self.hop1_visited.check_and_update_visited(hop1) {
                self.unchecked_hop1.push(Link {
                    id: hop1,
                    position: self.hop1_links.len() as u32,
                });
                self.hop1_links.push(Hop1Link {
                    id: hop1,
                    rank: rank as u32,
                    is_match: false,
                    score: score(link),
                });
            }
        }

        let n = self.links_scorer.filters.check_batched(
            &mut self.unchecked_hop1,
            Select::Matches,
            Rest::Discard,
        )?;
        for link in &self.unchecked_hop1[..n] {
            self.hop1_links[link.position as usize].is_match = true;
        }

        let mut matches = 0;
        self.tail_bridges.clear();
        debug_assert!(self.bridges.is_empty());
        for l in &self.hop1_links {
            if matches == self.hop1_limit {
                self.hop1_visited.unvisit(l.id);
            } else if l.is_match {
                matches += 1;
                self.links_ctx.process_candidate(ScoredPointOffset {
                    idx: l.id,
                    score: l.score,
                });
            } else if (l.rank as usize) < self.hop1_limit {
                self.bridges.push(l.id);
            } else {
                self.tail_bridges.push(l.id);
            }
        }
        for &id in &self.tail_bridges {
            self.hop1_visited.unvisit(id);
        }
        for hop1 in evenly_spaced(&self.tail_bridges, self.hop1_limit) {
            self.hop1_visited.check_and_update_visited(hop1);
            self.bridges.push(hop1);
        }
        Ok(())
    }

    /// The entry of a bridge arrived: take up to `hop2_limit` of its 2-hop
    /// neighbors matching the filter as candidates.
    fn expand_bridge<'d>(
        &mut self,
        links: impl Iterator<Item = (PointOffsetType, &'d [u8])>,
    ) -> OperationResult<()> {
        self.unchecked_hop2.clear();
        for (hop2, link_vector) in links {
            if !self.hop1_visited.check(hop2) && !self.hop2_visited.check_and_update_visited(hop2) {
                self.unchecked_hop2.push(ScoredLink {
                    id: hop2,
                    rank: self.unchecked_hop2.len() as u32,
                    score: self.links_scorer.scorer_bytes.score_bytes(link_vector),
                });
            }
        }

        let n = self.links_scorer.filters.check_batched(
            &mut self.unchecked_hop2,
            Select::Matches,
            Rest::Discard,
        )?;

        // Same as `admit_matches`, but keeps the scores.
        let matches = &mut self.unchecked_hop2[..n];
        matches.sort_unstable_by_key(|link| link.rank);
        let (admitted, over_quota) = matches.split_at(n.min(self.hop2_limit));
        for link in over_quota {
            self.hop2_visited.unvisit(link.id);
        }
        for link in admitted {
            self.hop1_visited.check_and_update_visited(link.id);
            self.links_ctx.process_candidate(ScoredPointOffset {
                idx: link.id,
                score: link.score,
            });
        }
        Ok(())
    }
}

/// An unvisited 1-hop neighbor of a candidate.
#[derive(Clone, Copy)]
struct Hop1Link {
    id: PointOffsetType,
    /// Position in the candidate's links.
    rank: u32,
    is_match: bool,
    score: ScoreType,
}

/// A 2-hop neighbor scored with the link vector of its bridge.
#[derive(Clone, Copy, Debug)]
struct ScoredLink {
    id: PointOffsetType,
    /// Position among the links read from the bridge.
    rank: u32,
    score: ScoreType,
}

impl CheckItem for ScoredLink {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}
