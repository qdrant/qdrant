//! Plain or graph search, for a filter the graph has no payload links for.
//!
//! With payload links (`payload_m > 0`) the points that match a payload block are connected
//! among themselves, so a filtered walk stays on matching points however rare they are, and a
//! fixed threshold on the number of matches (`full_scan_threshold`) is a good enough switch.
//!
//! Without them (`payload_m = 0`) the walk moves over the main graph only, and two things decide
//! whether it is worth taking, neither of which that threshold sees:
//!
//! - **Whether the walk holds together.** An expansion reaches `reach` neighbours (`m0`, or about
//!   `m0 * (m0 + 1)` with ACORN, which crosses a rejected neighbour to its own neighbours) and
//!   finds `selectivity * reach` matching points among them. When that is a handful, the matching
//!   points are scattered islands of the graph: the walk stops at the island it enters and
//!   returns wrong or too few points, whatever `ef` is. See [`MIN_MATCHED_NEIGHBOURS`].
//! - **What each path costs.** A plain search scores every match; a walk makes about
//!   [`EXPANSIONS_PER_EF`]` * ef` expansions, each checking `reach` neighbours against the filter
//!   and scoring the matching ones. A score costs about the bytes it reads; on cold storage it
//!   is a disk read, which the plain search overlaps in large batches and the walk can't.

/// What a matching point reached through a rejected neighbour (ACORN's second hop) is worth to
/// the walk, next to one that is a direct neighbour: it is farther from the point expanded, so
/// less likely to lead toward the query. Measured: a plain walk with 16 matching neighbours per
/// expansion finds as much as ACORN with 32 + 1024 / 3 at 5%.
const SECOND_HOP_WEIGHT: f64 = 1.0 / 3.0;

/// Effective matching neighbours per expansion (direct ones, plus [`SECOND_HOP_WEIGHT`] times the
/// second-hop ones) from which a filtered walk without payload links is as good as a plain
/// search: from here on, only cost decides. A plain walk over half of the points reaches 16.
///
/// Measured on 1M Cohere embeddings (768d, `m = 16`, top 10), recall at `ef` 16, 64 and 256,
/// by effective matching neighbours: 39: 0.81, 0.95, 0.99 (ACORN, 10%); 19: 0.68, 0.88, 0.97
/// (ACORN, 5%); 16: 0.66, 0.88, 0.95 (plain walk, 50%); 12: 0.55, 0.82, 0.92 (ACORN, 3.3%);
/// 11: 0.43, 0.69, 0.87 (plain walk, 33%); 8: 0.27, 0.57, 0.77 (plain walk, 25%); 7.5: 0.46,
/// 0.67, 0.82 (ACORN, 2%); 5.3: 0.11, 0.36, 0.59 (plain walk, 17%); 3.7: 0.18, 0.34, 0.47
/// (ACORN, 1%); 0.4: 0.00 (ACORN, 0.1%).
pub(crate) const RELIABLE_MATCHED_NEIGHBOURS: f64 = 15.0;

/// Fewest effective matching neighbours per expansion for a walk to be taken at all. Below it,
/// the walk loses most neighbours whatever `ef` is. Between this and
/// [`RELIABLE_MATCHED_NEIGHBOURS`], a walk is taken only where it sees
/// [`UNRELIABLE_WALK_MIN_MATCHES_SEEN`] matches and a plain search costs
/// [`UNRELIABLE_WALK_MIN_SAVING`] times more, as on cold vectors.
pub(crate) const MIN_MATCHED_NEIGHBOURS: f64 = 6.0;

/// Fewest matches, `ef` times the effective matching neighbours per expansion, a walk below
/// [`RELIABLE_MATCHED_NEIGHBOURS`] must see. Measured recall follows this product: about 0.5
/// at 200, 0.7 at 700, 0.8 at 2000, 0.9 from 3000.
const UNRELIABLE_WALK_MIN_MATCHES_SEEN: f64 = 2400.0;

/// How many times cheaper than a plain search a walk below [`RELIABLE_MATCHED_NEIGHBOURS`] must
/// be to be taken.
const UNRELIABLE_WALK_MIN_SAVING: f64 = 4.0;

/// Expansions of a beam search per unit of `ef`: the beam keeps expanding while its best
/// candidate beats its worst kept point, which takes a bit more than `ef` pops.
pub(crate) const EXPANSIONS_PER_EF: f64 = 1.5;

/// Expansions per natural log of the segment size it takes a filtered walk to get from its
/// entry, a matching point anywhere in the segment, to the neighbourhood of the query, before
/// the beam proper. About 150 on a 1M-point segment.
const APPROACH_EXPANSIONS_PER_LN_POINTS: f64 = 11.0;

use crate::index::hnsw_index::graph_layers::SearchAlgorithm;

// Costs below are in bytes: the time it takes to score that many bytes of vector in RAM.

/// Cost of scoring one vector besides reading its bytes: fetch, call and heap work.
const SCORE_OVERHEAD_BYTES: f64 = 256.0;

/// Cost of checking one point against the filter in a walk. The check is a lookup in a payload
/// index that is in RAM, or that the walk has read up front if it is cold.
const CHECK_BYTES: f64 = 256.0;

/// Cost of reading the next match of a plain search from the payload index.
const MATCH_ID_BYTES: f64 = 16.0;

/// Cost of one read of a cold vector by a plain search: ~10 us per match on local NVMe, against
/// ~0.2 us to score a 3 KB vector in RAM.
const COLD_READ_PLAIN_BYTES: f64 = 144.0 * 1024.0;

/// Same, by a walk: ~2.5 us. A walk scores the neighbours of an expansion together, so their
/// reads overlap.
const COLD_READ_WALK_BYTES: f64 = 36.0 * 1024.0;

/// How the walk would go through the graph.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UnlinkedWalk {
    /// Links per point on level 0.
    pub m0: usize,
    /// How the walk treats rejected neighbours: ACORN crosses them.
    pub algorithm: SearchAlgorithm,
    /// Beam width: `ef`, at least the number of points asked for.
    pub ef: usize,
}

impl UnlinkedWalk {
    /// Neighbours an expansion checks against the filter: direct ones, and with ACORN those
    /// of the rejected direct ones.
    fn reach(&self) -> f64 {
        let m0 = self.m0.max(1) as f64;
        match self.algorithm {
            SearchAlgorithm::Hnsw => m0,
            SearchAlgorithm::Acorn => m0 * (m0 + 1.0),
        }
    }

    /// Neighbours an expansion checks, the second-hop ones weighted by [`SECOND_HOP_WEIGHT`].
    fn effective_reach(&self) -> f64 {
        let m0 = self.m0.max(1) as f64;
        match self.algorithm {
            SearchAlgorithm::Hnsw => m0,
            SearchAlgorithm::Acorn => m0 + m0 * m0 * SECOND_HOP_WEIGHT,
        }
    }
}

/// The vectors both searches score.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Scoring {
    /// Bytes of one vector as scored: quantized if the search uses quantization.
    pub vector_bytes: usize,
    /// Where those vectors are read from.
    pub residence: Residence,
}

/// Where the scored vectors are read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Residence {
    /// In RAM or the page cache.
    Warm,
    /// Left on disk and paged in on demand.
    Cold,
}

impl Residence {
    pub(crate) fn from_is_cold(is_cold: bool) -> Self {
        if is_cold {
            Residence::Cold
        } else {
            Residence::Warm
        }
    }
}

/// Whether a plain search over `matches` of `available` points beats a filtered walk over a
/// graph without payload links: because the walk would not hold together, or costs more.
#[must_use]
pub(crate) fn prefer_plain(
    matches: usize,
    available: usize,
    walk: UnlinkedWalk,
    scoring: Scoring,
) -> bool {
    if matches == 0 || available == 0 {
        return true;
    }
    let selectivity = (matches as f64 / available as f64).min(1.0);
    let effective_matched_neighbours = selectivity * walk.effective_reach();
    if effective_matched_neighbours < MIN_MATCHED_NEIGHBOURS {
        return true;
    }

    let score = scoring.vector_bytes as f64 + SCORE_OVERHEAD_BYTES;
    let (plain_read, walk_read) = match scoring.residence {
        Residence::Warm => (0.0, 0.0),
        Residence::Cold => (COLD_READ_PLAIN_BYTES, COLD_READ_WALK_BYTES),
    };

    let plain = matches as f64 * (score + plain_read + MATCH_ID_BYTES);
    let approach = APPROACH_EXPANSIONS_PER_LN_POINTS * (available as f64).ln().max(1.0);
    let expansions = approach + EXPANSIONS_PER_EF * walk.ef.max(1) as f64;
    let reach = walk.reach();
    // The walk scores each matching point once at most
    let walk_scores = (expansions * selectivity * reach).min(matches as f64);
    let graph = walk_scores * (score + walk_read) + expansions * reach * CHECK_BYTES;

    if effective_matched_neighbours < RELIABLE_MATCHED_NEIGHBOURS {
        let matches_seen = effective_matched_neighbours * walk.ef.max(1) as f64;
        return matches_seen < UNRELIABLE_WALK_MIN_MATCHES_SEEN
            || plain < graph * UNRELIABLE_WALK_MIN_SAVING;
    }
    plain <= graph
}

#[cfg(test)]
mod tests {
    use super::*;

    const N: usize = 1_000_000;
    const WARM_F32_768: Scoring = Scoring {
        vector_bytes: 3072,
        residence: Residence::Warm,
    };
    const COLD_F32_768: Scoring = Scoring {
        vector_bytes: 3072,
        residence: Residence::Cold,
    };

    fn acorn(ef: usize) -> UnlinkedWalk {
        UnlinkedWalk {
            m0: 32,
            algorithm: SearchAlgorithm::Acorn,
            ef,
        }
    }

    fn plain_walk(ef: usize) -> UnlinkedWalk {
        UnlinkedWalk {
            m0: 32,
            algorithm: SearchAlgorithm::Hnsw,
            ef,
        }
    }

    // Cases below are cells of the measurements in the constants' docs (1M points, 768d,
    // `m0 = 32`), with the path that was faster at the same or better recall.

    #[test]
    fn test_rare_filter_is_scanned() {
        // 0.1% and 1%: ACORN found 0.002 and at most 0.6 recall, a scan is exact
        for matches in [N / 1000, N / 100] {
            for ef in [16, 64, 1024] {
                assert!(prefer_plain(matches, N, acorn(ef), WARM_F32_768));
                assert!(prefer_plain(matches, N, acorn(ef), COLD_F32_768));
            }
        }
    }

    #[test]
    fn test_common_filter_walks_with_acorn() {
        // 10%: ACORN 0.95 recall in 3.8 ms warm / 30 ms cold at ef 64, a scan 22 / 980 ms
        assert!(!prefer_plain(N / 10, N, acorn(64), WARM_F32_768));
        assert!(!prefer_plain(N / 10, N, acorn(64), COLD_F32_768));
    }

    #[test]
    fn test_sparser_filter_walks_only_when_cold_and_wide() {
        // 3.3% at ef 256: ACORN 0.90 recall in 9.3 ms against an exact scan in 7.8 ms warm,
        // 0.945 in 61 ms against 348 ms cold
        assert!(prefer_plain(N / 30, N, acorn(256), WARM_F32_768));
        assert!(!prefer_plain(N / 30, N, acorn(256), COLD_F32_768));
        // At ef 64 it sees too few matches: 0.80-0.85 recall
        assert!(prefer_plain(N / 30, N, acorn(64), COLD_F32_768));
    }

    #[test]
    fn test_walk_without_acorn_needs_dense_filter() {
        // 10% and 17%: a plain walk finds 0.15 and 0.59 recall at ef 256
        assert!(prefer_plain(N / 10, N, plain_walk(256), WARM_F32_768));
        assert!(prefer_plain(N / 6, N, plain_walk(256), WARM_F32_768));
        // 50%: 0.88 at ef 64 in 1.8 ms, against a 132 ms scan
        assert!(!prefer_plain(N / 2, N, plain_walk(64), WARM_F32_768));
    }

    #[test]
    fn test_wide_beam_on_warm_vectors_scans() {
        // A beam this wide over a 10% filter would score most of its 100k matches anyway, one
        // expansion at a time and with ~1000 filter checks per expansion
        assert!(prefer_plain(N / 10, N, acorn(4096), WARM_F32_768));
    }

    #[test]
    fn test_no_matches_is_plain() {
        assert!(prefer_plain(0, N, acorn(64), WARM_F32_768));
        assert!(prefer_plain(10, 0, acorn(64), WARM_F32_768));
    }
}
