use common::condition_checker::ConditionChecker;
use common::types::ScoredPointOffset;
use common::universal_io::UniversalRead;

use super::HNSWIndexReadView;
use super::unlinked_filter::{self, Residence, Scoring, UnlinkedWalk};
use crate::common::operation_error::OperationResult;
use crate::common::operation_time_statistics::ScopeDurationMeasurer;
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::QueryVector;
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::hnsw_index::graph_layers::SearchAlgorithm;
use crate::index::query_estimator::adjust_to_available_vectors;
use crate::index::query_optimization::filter_checks::FilterChecks;
use crate::index::query_optimization::point_set::PointSetContext;
use crate::index::query_optimization::resolve_filter::{
    resolve_for_query_vectors, substitute_resolved_has_ids,
};
use crate::index::sample_estimation::sample_check_cardinality;
use crate::index::vector_index_search_common::{get_oversampled_top, is_quantized_search};
use crate::types::{ACORN_MAX_SELECTIVITY_DEFAULT, Filter, QuantizationSearchParams, SearchParams};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

/// How a filtered search goes, see [`HNSWIndexReadView::filtered_strategy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FilteredStrategy {
    /// Score the points the filter matches.
    Plain,
    /// Walk the graph, checking the filter on the way.
    Graph,
    /// The estimate straddles the threshold: sample the filter to decide.
    Sample,
}

impl<'a, I, V, Q, P, S> HNSWIndexReadView<'a, I, V, Q, P, S>
where
    I: IdTrackerRead,
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
    P: PayloadIndexRead,
    S: UniversalRead,
{
    pub(crate) fn search(
        &self,
        vectors: &[&QueryVector],
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        if top == 0 {
            return Ok(vec![vec![]; vectors.len()]);
        }

        // If neither `m` nor `payload_m` is set, HNSW doesn't have any links.
        // And if so, we need to fall back to plain search (optionally, with quantization).

        let is_hnsw_disabled = self.config.m == 0 && self.config.payload_m.unwrap_or(0) == 0;
        let exact = params.is_some_and(|params| params.exact);

        let exact_params = if exact {
            params.map(|params| {
                let mut params = params.clone();
                params.quantization = Some(QuantizationSearchParams {
                    ignore: true,
                    rescore: Some(false),
                    oversampling: None,
                }); // disable quantization for exact search
                params
            })
        } else {
            None
        };

        match filter {
            None => {
                // Determine whether to do a plain or graph search, and pick search timer aggregator
                // Because an HNSW graph is built, we'd normally always assume to search the graph.
                // But because a lot of points may be deleted in this graph, it may just be faster
                // to do a plain search instead.
                let plain_search = exact
                    || is_hnsw_disabled
                    || self.vector_storage.available_vector_count()
                        < self.config.full_scan_threshold;

                // Do plain or graph search
                if plain_search {
                    let _timer = ScopeDurationMeasurer::new(if exact {
                        &self.searches_telemetry.exact_unfiltered
                    } else {
                        &self.searches_telemetry.unfiltered_plain
                    });

                    let params_ref = if exact { exact_params.as_ref() } else { params };
                    self.search_plain_unfiltered_batched(vectors, top, params_ref, query_context)
                } else {
                    let _timer =
                        ScopeDurationMeasurer::new(&self.searches_telemetry.unfiltered_hnsw);
                    self.search_vectors_with_graph(
                        vectors,
                        None,
                        top,
                        params,
                        SearchAlgorithm::Hnsw,
                        query_context,
                    )
                }
            }
            Some(query_filter) => {
                // depending on the amount of filtered-out points the optimal strategy could be
                // - to retrieve possible points and score them after
                // - to use HNSW index with filtering condition

                let available_vector_count = self.vector_storage.available_vector_count();

                // Estimated once for every strategy below: for a filter whose conditions
                // resolve ids (`has_id`), the estimation performs the external->internal
                // resolution, and the plain search reuses the resolved offsets.
                let query_point_cardinality =
                    self.payload_index.estimate_cardinality(query_filter)?;
                let query_cardinality = adjust_to_available_vectors(
                    query_point_cardinality,
                    available_vector_count,
                    self.id_tracker.available_point_count(),
                );

                // if exact search is requested, we should not use HNSW index
                if exact || is_hnsw_disabled {
                    let _timer = ScopeDurationMeasurer::new(if exact {
                        &self.searches_telemetry.exact_filtered
                    } else {
                        &self.searches_telemetry.filtered_plain
                    });

                    let params_ref = if exact { exact_params.as_ref() } else { params };

                    return self.search_vectors_plain(
                        vectors,
                        query_filter,
                        &query_cardinality,
                        top,
                        params_ref,
                        query_context,
                    );
                }

                match self.filtered_strategy(&query_cardinality, top, params) {
                    FilteredStrategy::Plain => {
                        let _timer =
                            ScopeDurationMeasurer::new(&self.searches_telemetry.small_cardinality);
                        return self.search_vectors_plain(
                            vectors,
                            query_filter,
                            &query_cardinality,
                            top,
                            params,
                            query_context,
                        );
                    }
                    FilteredStrategy::Graph => {
                        return self.search_vectors_with_graph_filtered(
                            vectors,
                            query_filter,
                            &query_cardinality,
                            top,
                            params,
                            query_context,
                        );
                    }
                    FilteredStrategy::Sample => {}
                }

                // Fast cardinality estimation is not enough, do sample estimation of cardinality.
                // The filter context's lifetime is tied to the payload view, which is already
                // held by this read view.
                let use_graph = {
                    // Samples are checked one at a time, so conditions on cold indexes are
                    // read up front: a few sequential reads instead of a random read per sample.
                    let substituted = self.substitute_resolved_has_ids(
                        query_filter,
                        &query_cardinality,
                        1,
                        top,
                        params,
                    );
                    let filter_context = self.payload_index.filter_context_for_serial_checks(
                        substituted.as_ref().unwrap_or(query_filter),
                    )?;
                    sample_check_cardinality(
                        self.id_tracker
                            .sample_ids(Some(self.vector_storage.deleted_vector_bitslice())),
                        |idx| filter_context.check(idx),
                        self.config.full_scan_threshold,
                        available_vector_count, // Check cardinality among available vectors
                    )?
                };

                if use_graph {
                    // if cardinality is high enough - use HNSW index
                    self.search_vectors_with_graph_filtered(
                        vectors,
                        query_filter,
                        &query_cardinality,
                        top,
                        params,
                        query_context,
                    )
                } else {
                    // if cardinality is small - use plain index
                    let _timer =
                        ScopeDurationMeasurer::new(&self.searches_telemetry.small_cardinality);
                    self.search_vectors_plain(
                        vectors,
                        query_filter,
                        &query_cardinality,
                        top,
                        params,
                        query_context,
                    )
                }
            }
        }
    }

    /// Filtered graph search, timed under the counter of the algorithm it runs.
    fn search_vectors_with_graph_filtered(
        &self,
        vectors: &[&QueryVector],
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        top: usize,
        params: Option<&SearchParams>,
        query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        let algorithm = self.filtered_graph_algorithm(query_cardinality, params);
        let _timer = ScopeDurationMeasurer::new(match algorithm {
            SearchAlgorithm::Hnsw => &self.searches_telemetry.large_cardinality,
            SearchAlgorithm::Acorn => &self.searches_telemetry.acorn,
        });

        let resolved = self
            .resolve_for_query_vectors(
                vectors.len(),
                filter,
                query_cardinality,
                top,
                params,
                query_context,
            )?
            .or_else(|| {
                self.substitute_resolved_has_ids(
                    filter,
                    query_cardinality,
                    vectors.len(),
                    top,
                    params,
                )
            });
        let filter = resolved.as_ref().unwrap_or(filter);

        self.search_vectors_with_graph(vectors, Some(filter), top, params, algorithm, query_context)
    }

    /// `filter` with the `has_id` conditions `query_cardinality` already resolved replaced by
    /// their offsets, for a graph search of `query_vectors` (see
    /// [`substitute_resolved_has_ids`]).
    fn substitute_resolved_has_ids(
        &self,
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        query_vectors: usize,
        top: usize,
        params: Option<&SearchParams>,
    ) -> Option<Filter> {
        let context = PointSetContext {
            total_points: self.id_tracker.total_point_count(),
            expected_checks: self.graph_filter_checks(query_vectors, top, params),
        };
        substitute_resolved_has_ids(filter, query_cardinality, context)
    }

    /// The graph search checks the filter for every query vector on its own: with several of
    /// them, checking the points it matches may be cheaper. `query_cardinality` is the
    /// estimation of `filter`.
    fn resolve_for_query_vectors(
        &self,
        query_vectors: usize,
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        top: usize,
        params: Option<&SearchParams>,
        query_context: &VectorQueryContext,
    ) -> OperationResult<Option<Filter>> {
        if query_vectors < 2 {
            return Ok(None);
        }
        let checks = FilterChecks::Lazy {
            expected_checks: self.graph_filter_checks(query_vectors, top, params),
        };
        resolve_for_query_vectors(
            &self.payload_index,
            self.id_tracker.total_point_count(),
            filter,
            query_cardinality,
            checks,
            &query_context.is_stopped(),
        )
    }

    /// How a filtered search over about `query_cardinality` points goes, once it is neither
    /// exact nor over a segment without a graph. `query_cardinality` is adjusted to the
    /// available vectors.
    ///
    /// The `full_scan_threshold` decides first: fewer matches than that are searched plainly.
    /// Above it, a graph with payload links walks; a graph without them (`payload_m = 0`) walks
    /// only where the walk holds together and costs less than scoring the matches, see
    /// [`unlinked_filter`].
    #[must_use]
    pub(super) fn filtered_strategy(
        &self,
        query_cardinality: &CardinalityEstimation,
        top: usize,
        params: Option<&SearchParams>,
    ) -> FilteredStrategy {
        let threshold = self.config.full_scan_threshold;
        if query_cardinality.max < threshold {
            return FilteredStrategy::Plain;
        }

        if !self.has_payload_links() {
            let walk = UnlinkedWalk {
                m0: self.config.m0,
                algorithm: self.filtered_graph_algorithm(query_cardinality, params),
                ef: params
                    .and_then(|params| params.hnsw_ef)
                    .unwrap_or(self.config.ef)
                    .max(get_oversampled_top(self.quantized_vectors, params, top)),
            };
            let available = self.vector_storage.available_vector_count();
            return if unlinked_filter::prefer_plain(
                query_cardinality.exp,
                available,
                walk,
                self.scoring(params, available),
            ) {
                FilteredStrategy::Plain
            } else {
                FilteredStrategy::Graph
            };
        }

        if query_cardinality.min > threshold {
            FilteredStrategy::Graph
        } else {
            FilteredStrategy::Sample
        }
    }

    /// Whether the graph links the points of each payload block (`payload_m`, or `m` if unset).
    fn has_payload_links(&self) -> bool {
        self.config.payload_m.unwrap_or(self.config.m) > 0
    }

    /// The vectors a search with `params` scores: quantized ones if it uses quantization.
    fn scoring(&self, params: Option<&SearchParams>, available: usize) -> Scoring {
        match self.quantized_vectors {
            Some(quantized) if is_quantized_search(self.quantized_vectors, params) => Scoring {
                vector_bytes: quantized.vector_size_bytes(),
                residence: Residence::from_is_cold(quantized.is_cold()),
            },
            _ => Scoring {
                vector_bytes: self
                    .vector_storage
                    .size_of_available_vectors_in_bytes()
                    .checked_div(available)
                    .unwrap_or(0),
                residence: Residence::from_is_cold(self.vector_storage.is_cold()),
            },
        }
    }

    /// ACORN runs when it is enabled and the filter is selective enough.
    fn filtered_graph_algorithm(
        &self,
        query_cardinality: &CardinalityEstimation,
        params: Option<&SearchParams>,
    ) -> SearchAlgorithm {
        let Some(acorn) = params.and_then(|params| params.acorn) else {
            return SearchAlgorithm::Hnsw;
        };
        if !acorn.enable {
            return SearchAlgorithm::Hnsw;
        }
        // NOTE: technically we also might want to use ACORN for unfiltered
        // searches for segments with a lot of deleted points. But in
        // practice, such segments most likely to be picked by an optimizer
        // soon.

        let available_vector_count = self.vector_storage.available_vector_count();
        let selectivity = if available_vector_count == 0 {
            1.0
        } else {
            query_cardinality.exp as f64 / available_vector_count as f64
        };

        let max_selectivity = acorn
            .max_selectivity
            .map_or(ACORN_MAX_SELECTIVITY_DEFAULT, |v| *v);
        if selectivity <= max_selectivity {
            SearchAlgorithm::Acorn
        } else {
            SearchAlgorithm::Hnsw
        }
    }
}
