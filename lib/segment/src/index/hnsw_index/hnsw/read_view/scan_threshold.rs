//! How many matches are too few for a filtered graph search.
//!
//! `full_scan_threshold` alone answers that with a number of vectors, whatever a search costs. But
//! the cost of a graph search grows with `ef` and with ACORN, and the cost of scoring all matches
//! drops with quantization, so in those cases a full scan wins far above the threshold, and is
//! more accurate too: the graph search can only lose some of the points the scan scores.
//!
//! The model here estimates both costs and raises the threshold to where they cross. It never
//! lowers it: payload blocks below `full_scan_threshold` have no links of their own in the graph,
//! so searching them through the graph would lose results.

use common::universal_io::UniversalRead;

use super::HNSWIndexReadView;
use crate::data_types::vectors::{QueryVector, VectorInternal};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::hnsw_index::graph_layers::SearchAlgorithm;
use crate::index::hnsw_index::hnsw::scan_estimates::SearchCosts;
use crate::index::vector_index_search_common::{get_oversampled_top, is_quantized_search};
use crate::types::{
    BinaryQuantization, BinaryQuantizationQueryEncoding, QuantizationConfig, SearchParams,
};
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectorsConfig, QuantizedVectorsRead,
};
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

/// `ef` from which the model applies to a plain graph search over original vectors. Below it, a
/// graph search costs about as much as scoring `full_scan_threshold` vectors.
const MIN_EF_ORIGINAL_VECTORS: usize = 256;

/// Points in the smallest segment the model applies to. Both searches are fast on smaller ones.
const MIN_POINTS: usize = 20_000;

/// How many times cheaper than the graph search the scan must look. Covers the error of the model
/// and the differences between machines.
const SAFETY_MARGIN: f64 = 1.25;

// The costs below are in nanoseconds of one core, with all data in RAM. Only their ratios matter
// for the choice. They are fitted to measured searches over 50k to 2M points of 100 to 2048
// dimensions, with and without quantization.

/// Scoring one point, besides reading its vector.
const SCORE_COST: f64 = 25.0;
/// Scoring one point, per byte of its vector. The only cost not fitted to a single search, where it
/// is about 0.06: a scan reads much more memory than a graph search, so it slows down more when
/// parallel searches compete for memory bandwidth. With all cores busy, the two break even at 0.2
/// to 0.4, depending on how fast the memory is.
const SCORE_BYTE_COST: f64 = 0.3;
/// Checking one point against a filter in a batch, as a scan does.
const BATCHED_CHECK_COST: f64 = 40.0;
/// Reading one link in a graph search, and checking its point against the filter.
const LINK_COST: f64 = 27.0;
/// Same with ACORN, which checks points one at a time.
const ACORN_LINK_COST: f64 = 78.0;

/// Links a graph search checks per unit of `ef`, relative to the mean number of links of a point:
/// a search passes through points with more links than the mean.
const VISITED_LINKS_RATIO: f64 = 1.5;
/// Same with ACORN, which goes on to the links of the points the filter rejects. This is for a
/// filter that rejects nearly all points, see [`FilteredSearch::graph_cost`].
const ACORN_VISITED_LINKS_RATIO: f64 = 36.0;
/// Points a graph search scores per unit of `ef`.
const SCORED_PER_EF: f64 = 16.0;

/// When to score all points that match the filter, see [`HNSWIndexReadView::scan_threshold`].
#[derive(Debug, Clone, Copy)]
pub(super) struct ScanThreshold {
    /// Number of matches below which to scan.
    pub matches: usize,
    /// What the threshold is based on. `None` if it is the configured one because the model does
    /// not apply.
    pub costs: Option<SearchCosts>,
}

impl ScanThreshold {
    fn configured(matches: usize) -> Self {
        Self {
            matches,
            costs: None,
        }
    }
}

/// A filtered graph search, as far as its cost and that of a scan go.
#[derive(Debug, Clone, Copy)]
struct FilteredSearch {
    /// Vectors in the segment.
    points: usize,
    /// Points the filter is expected to match.
    matches: usize,
    /// Points the payload index yields to find the matches: more than `matches` if it can't
    /// answer the whole filter, and each of them has to be checked.
    candidates: usize,
    /// Bytes read to score one point, see [`scored_bytes`].
    scored_bytes: usize,
    /// Mean number of links of a point, with the extra links of payload blocks.
    mean_links: f64,
    ef: usize,
    algorithm: SearchAlgorithm,
}

impl FilteredSearch {
    /// Number of matches a scan scores in the time of the graph search, less the safety margin.
    fn break_even_matches(&self) -> usize {
        ((self.graph_cost() / SAFETY_MARGIN - self.checks_cost()) / self.score_cost()) as usize
    }

    fn scan_cost(&self) -> f64 {
        self.checks_cost() + self.matches as f64 * self.score_cost()
    }

    /// Cost of finding the matches in a scan.
    fn checks_cost(&self) -> f64 {
        // The candidates are the matches if the index answers the whole filter
        if self.candidates > self.matches {
            self.candidates as f64 * BATCHED_CHECK_COST
        } else {
            0.0
        }
    }

    fn score_cost(&self) -> f64 {
        SCORE_COST + SCORE_BYTE_COST * self.scored_bytes as f64
    }

    fn graph_cost(&self) -> f64 {
        let ef = self.ef as f64;
        let matches = self.matches as f64;
        match self.algorithm {
            SearchAlgorithm::Hnsw => {
                let links = VISITED_LINKS_RATIO * ef * self.mean_links;
                // Of the points of the payload block it follows, only some match the whole filter
                let block_matches = (matches / self.candidates.max(1) as f64).min(1.0);
                let scored = SCORED_PER_EF * ef * block_matches.sqrt();
                links * LINK_COST + scored * self.score_cost()
            }
            SearchAlgorithm::Acorn => {
                let points = self.points.max(1) as f64;
                // Matches tend to be linked to each other, so the search meets rejected points less
                // often than their share suggests: squared, it fits filters on real payloads
                let rejected = (1.0 - matches / points).clamp(0.0, 1.0).powi(2);
                let links = ACORN_VISITED_LINKS_RATIO * rejected * ef * self.mean_links;
                let checked = distinct(links, points);
                let scored = distinct(checked * matches / points, matches);
                checked * ACORN_LINK_COST + scored * self.score_cost()
            }
        }
    }
}

/// Expected number of distinct points in `draws` random ones of `points`.
fn distinct(draws: f64, points: f64) -> f64 {
    let points = points.max(1.0);
    points * (1.0 - (-draws / points).exp())
}

/// Bytes read to score a point by its quantized vector. Some methods take longer per byte than
/// others: those are counted as more bytes.
fn scored_bytes(config: &QuantizedVectorsConfig) -> usize {
    let bytes = config.quantized_vector_size(false);
    let factor = match &config.quantization_config {
        // More dimensions per byte than original vectors
        QuantizationConfig::Scalar(_) => 1.5,
        // Passes over the vector once per bit of the query
        QuantizationConfig::Binary(BinaryQuantization { binary }) => match binary.query_encoding {
            Some(BinaryQuantizationQueryEncoding::Scalar8Bits) => 8.0,
            Some(BinaryQuantizationQueryEncoding::Scalar4Bits) => 4.0,
            Some(BinaryQuantizationQueryEncoding::Default)
            | Some(BinaryQuantizationQueryEncoding::Binary)
            | None => 1.0,
        },
        // Looks up a distance per byte
        QuantizationConfig::Product(_) => 10.0,
        QuantizationConfig::Turbo(_) => 1.0,
    };
    (bytes as f64 * factor) as usize
}

impl<I, V, Q, P, S> HNSWIndexReadView<'_, I, V, Q, P, S>
where
    I: IdTrackerRead,
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
    P: PayloadIndexRead,
    S: UniversalRead,
{
    /// Number of matches below which [`Self::search`] scores all points that match the filter
    /// instead of searching the graph: at least `full_scan_threshold`, see the
    /// [module docs](self).
    ///
    /// `query_cardinality` is the estimation of the filter, adjusted to the available vectors.
    pub(super) fn scan_threshold<'q>(
        &self,
        mut query_vectors: impl Iterator<Item = &'q QueryVector>,
        query_cardinality: &CardinalityEstimation,
        candidates: usize,
        top: usize,
        params: Option<&SearchParams>,
    ) -> ScanThreshold {
        let configured = ScanThreshold::configured(self.config.full_scan_threshold);

        // Never more than what matches is scanned, so there is nothing to raise
        if query_cardinality.max < configured.matches {
            return configured;
        }

        let points = self.vector_storage.available_vector_count();
        // The model prices one distance per scored point
        let is_nearest = query_vectors.all(|query| match query {
            QueryVector::Nearest(VectorInternal::Dense(_)) => true,
            QueryVector::Nearest(VectorInternal::Sparse(_) | VectorInternal::MultiDense(_))
            | QueryVector::RecommendBestScore(_)
            | QueryVector::RecommendSumScores(_)
            | QueryVector::Discover(_)
            | QueryVector::Context(_)
            | QueryVector::FeedbackNaive(_) => false,
        });
        // Without links inside payload blocks, a graph search does less and finds less
        let has_payload_links = self.config.payload_m.unwrap_or(self.config.m) > 0;
        if points < MIN_POINTS
            || !is_nearest
            || self.vector_storage.has_multi_vectors()
            || !has_payload_links
            // Links with inline vectors are read and scored differently
            || self.graph.has_inline_vectors()
        {
            return configured;
        }
        let Some(mean_links) = self.graph.mean_links() else {
            return configured;
        };

        let algorithm = self.filtered_graph_algorithm(query_cardinality, params);
        let ef = params
            .and_then(|params| params.hnsw_ef)
            .unwrap_or(self.config.ef)
            .max(get_oversampled_top(self.quantized_vectors, params, top));

        let quantized_vectors = self
            .quantized_vectors
            .filter(|_| is_quantized_search(self.quantized_vectors, params));
        let (scored_bytes, is_cold) = match quantized_vectors {
            Some(quantized) => (scored_bytes(quantized.config()), quantized.is_cold()),
            None if algorithm == SearchAlgorithm::Hnsw && ef < MIN_EF_ORIGINAL_VECTORS => {
                return configured;
            }
            None => (
                self.vector_storage.size_of_available_vectors_in_bytes() / points,
                self.vector_storage.is_cold(),
            ),
        };
        // A scan scores more points than a graph search, so it loses once each is a disk read
        if is_cold {
            return configured;
        }

        let search = FilteredSearch {
            points,
            matches: query_cardinality.exp,
            candidates,
            scored_bytes,
            mean_links: f64::from(mean_links),
            ef,
            algorithm,
        };
        ScanThreshold {
            matches: configured.matches.max(search.break_even_matches()),
            costs: Some(SearchCosts {
                scan: search.scan_cost(),
                graph: search.graph_cost(),
                algorithm,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 1M points of 768 dimensions, a filter answered by the index alone.
    fn search(
        matches: usize,
        scored_bytes: usize,
        ef: usize,
        algorithm: SearchAlgorithm,
    ) -> FilteredSearch {
        FilteredSearch {
            points: 1_000_000,
            matches,
            candidates: matches,
            scored_bytes,
            mean_links: 90.0,
            ef,
            algorithm,
        }
    }

    fn prefers_scan(search: FilteredSearch) -> bool {
        search.matches < search.break_even_matches()
    }

    const ORIGINAL: usize = 768 * size_of::<f32>();
    /// Codes and an offset, see [`scored_bytes`].
    const SCALAR: usize = (768 + size_of::<f32>()) * 3 / 2;
    const BINARY: usize = 768 / 8;

    /// Measured searches where one way was at least twice as fast as the other.
    #[test]
    fn test_agrees_with_measurements() {
        let hnsw = SearchAlgorithm::Hnsw;
        let acorn = SearchAlgorithm::Acorn;
        for (matches, scored_bytes, ef, algorithm, scan) in [
            (100_000, BINARY, 64, hnsw, false),
            (100_000, BINARY, 128, hnsw, false),
            (100_000, BINARY, 256, hnsw, false),
            (100_000, BINARY, 64, acorn, true),
            (100_000, BINARY, 128, acorn, true),
            (100_000, BINARY, 256, acorn, true),
            (33_333, BINARY, 64, hnsw, false),
            (33_333, BINARY, 512, hnsw, true),
            (33_333, BINARY, 64, acorn, true),
            (33_333, BINARY, 128, acorn, true),
            (33_333, BINARY, 256, acorn, true),
            (10_000, BINARY, 256, hnsw, true),
            (10_000, BINARY, 512, hnsw, true),
            (10_000, BINARY, 64, acorn, true),
            (10_000, BINARY, 128, acorn, true),
            (10_000, BINARY, 256, acorn, true),
            (100_000, ORIGINAL, 256, hnsw, false),
            (100_000, ORIGINAL, 512, hnsw, false),
            (33_333, ORIGINAL, 256, hnsw, false),
            (33_333, ORIGINAL, 256, acorn, true),
            (10_000, ORIGINAL, 64, acorn, true),
            (10_000, ORIGINAL, 128, acorn, true),
            (10_000, ORIGINAL, 256, acorn, true),
            (100_000, SCALAR, 64, hnsw, false),
            (100_000, SCALAR, 128, hnsw, false),
            (100_000, SCALAR, 256, hnsw, false),
            (100_000, SCALAR, 512, hnsw, false),
            (100_000, SCALAR, 256, acorn, true),
            (33_333, SCALAR, 64, hnsw, false),
            (33_333, SCALAR, 128, hnsw, false),
            (33_333, SCALAR, 64, acorn, true),
            (33_333, SCALAR, 128, acorn, true),
            (33_333, SCALAR, 256, acorn, true),
            (10_000, SCALAR, 512, hnsw, true),
            (10_000, SCALAR, 64, acorn, true),
            (10_000, SCALAR, 128, acorn, true),
            (10_000, SCALAR, 256, acorn, true),
        ] {
            let search = search(matches, scored_bytes, ef, algorithm);
            assert_eq!(prefers_scan(search), scan, "{search:?}");
        }
    }

    /// A lone scan was at least twice as fast here, but it may lose its lead when all cores are busy,
    /// see [`SCORE_BYTE_COST`]. The choice must not depend on the load, so these stay on the graph.
    #[test]
    fn test_keeps_graph_where_only_a_lone_scan_wins() {
        let hnsw = SearchAlgorithm::Hnsw;
        let acorn = SearchAlgorithm::Acorn;
        for (matches, scored_bytes, ef, algorithm) in [
            (100_000, ORIGINAL, 128, acorn),
            (100_000, ORIGINAL, 256, acorn),
            (33_333, ORIGINAL, 64, acorn),
            (33_333, ORIGINAL, 128, acorn),
            (100_000, SCALAR, 64, acorn),
            (100_000, SCALAR, 128, acorn),
            (10_000, SCALAR, 256, hnsw),
        ] {
            let search = search(matches, scored_bytes, ef, algorithm);
            assert!(!prefers_scan(search), "{search:?}");
        }
    }

    #[test]
    fn test_checked_candidates_make_scan_worse() {
        let simple = search(10_000, BINARY, 256, SearchAlgorithm::Hnsw);
        let conjunction = FilteredSearch {
            candidates: 100_000,
            ..simple
        };
        assert!(prefers_scan(simple));
        assert!(!prefers_scan(conjunction));
    }

    /// With ACORN, a scan must win by less the more points match: rejected points are what makes
    /// the graph search expensive.
    #[test]
    fn test_broad_filter_makes_acorn_cheaper() {
        let acorn = SearchAlgorithm::Acorn;
        let small_segment = |matches| FilteredSearch {
            points: 100_000,
            mean_links: 44.0,
            ..search(matches, 2048 * 3 / 2, 64, acorn)
        };
        assert!(prefers_scan(small_segment(5_000)));
        assert!(!prefers_scan(small_segment(38_000)));
    }

    #[test]
    fn test_extreme_inputs() {
        for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
            for mean_links in [0.0, 1e9] {
                for size in [0, usize::MAX] {
                    let search = FilteredSearch {
                        points: size,
                        matches: size,
                        candidates: size,
                        scored_bytes: 0,
                        mean_links,
                        ef: size,
                        algorithm,
                    };
                    assert!(search.graph_cost() >= 0.0, "{search:?}");
                    search.break_even_matches();
                }
            }
        }
    }
}
