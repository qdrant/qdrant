use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::bitvec::BitSlice;
use common::condition_checker::ConditionChecker;
use common::types::{DeferredBehavior, PointOffsetType, ScoredPointOffset};
use common::universal_io::UniversalRead;

use super::HNSWIndexReadView;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::{QueryVector, VectorInternal};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::hnsw_index::GraphWithVectorsScorers;
use crate::index::hnsw_index::graph::{FilteredPoints, GraphSearchArgs, SearchScorers};
use crate::index::hnsw_index::graph_layers::{GraphSearchError, SearchAlgorithm};
use crate::index::hnsw_index::point_scorer::{BatchFilteredSearcher, FilteredScorer};
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::vector_index_search_common::{
    get_oversampled_top, is_quantized_search, postprocess_search_result,
};
use crate::types::{Filter, SearchParams};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::query::DiscoverQuery;
use crate::vector_storage::{RawScorerBuilder, VectorStorageRead};

impl<'a, I, V, Q, P, S> HNSWIndexReadView<'a, I, V, Q, P, S>
where
    I: IdTrackerRead,
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
    P: PayloadIndexRead,
    S: UniversalRead,
{
    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_with_graph(
        &self,
        vector: &QueryVector,
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        algorithm: SearchAlgorithm,
        custom_entry_points: Option<&[PointOffsetType]>,
        vector_query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        let ef = params
            .and_then(|params| params.hnsw_ef)
            .unwrap_or(self.config.ef);
        let is_stopped = vector_query_context.is_stopped();

        let deleted_points = vector_query_context
            .deleted_points()
            .unwrap_or_else(|| self.id_tracker.deleted_point_bitslice());

        let oversampled_top = get_oversampled_top(self.quantized_vectors, params, top);

        // Unfiltered queries also need seeds if every stored entry point was deleted.
        let fallback_points = |n| match filter {
            Some(filter) => self.first_filtered_points(filter, n, &is_stopped),
            None => self.first_unfiltered_points(n, deleted_points, &is_stopped),
        };
        let filtered_points_reader = Some(&fallback_points as &FilteredPoints);

        let search_with_vectors = || -> OperationResult<Option<Vec<ScoredPointOffset>>> {
            // Inline ACORN stops after two hops. Unfiltered searches need the regular
            // traversal to cross consecutive deleted nodes or fall back to a scan.
            if filter.is_none() && algorithm == SearchAlgorithm::Acorn {
                return Ok(None);
            }
            if !self.graph.has_inline_vectors()
                || !is_quantized_search(self.quantized_vectors, params)
            {
                return Ok(None);
            }
            let Some(quantized_vectors) = self.quantized_vectors else {
                return Ok(None);
            };

            // Quantized vectors are "link vectors"
            let link_scorer_filtered = FilteredScorer::new(
                vector.to_owned(),
                self.vector_storage,
                Some(quantized_vectors),
                filter.map(|f| self.graph_filter_context(f)).transpose()?,
                deleted_points,
            )?;
            let Some(link_scorer_filtered_bytes) = link_scorer_filtered.scorer_bytes() else {
                return Ok(None);
            };

            // Full vectors are "base vectors"
            let base_scorer = self.vector_storage.build_raw_scorer(vector.to_owned())?;
            let Some(base_scorer_bytes) = base_scorer.scorer_bytes() else {
                return Ok(None);
            };

            trace::mark!("graph_search begin (inline vectors, ef={ef})");
            match self.graph.search(GraphSearchArgs {
                top,
                ef: std::cmp::max(ef, oversampled_top),
                algorithm,
                scorers: SearchScorers::WithVectors(GraphWithVectorsScorers {
                    links: &link_scorer_filtered,
                    links_bytes: &link_scorer_filtered_bytes,
                    base: base_scorer_bytes,
                }),
                custom_entry_points,
                filtered_points_reader,
                is_stopped: &is_stopped,
            }) {
                Ok(result) => Ok(Some(result)),
                Err(GraphSearchError::Operation(error)) => Err(error),
                Err(GraphSearchError::AcornTraversalLimit) => Ok(None),
            }
        };

        let regular_search = || -> OperationResult<Vec<ScoredPointOffset>> {
            // Inline search normally scores results with the original vectors. Keep
            // that default for both unfiltered ACORN and its budget fallback.
            let mut inline_params;
            let params = if filter.is_none()
                && algorithm == SearchAlgorithm::Acorn
                && self.graph.has_inline_vectors()
                && is_quantized_search(self.quantized_vectors, params)
            {
                inline_params = params.cloned().unwrap_or_default();
                inline_params
                    .quantization
                    .get_or_insert_default()
                    .rescore
                    .get_or_insert(true);
                Some(&inline_params)
            } else {
                params
            };

            trace::mark!("filter_context begin");
            let filter_context = filter.map(|f| self.graph_filter_context(f)).transpose()?;
            trace::mark!("search_scorer begin");
            let points_scorer = construct_search_scorer(
                vector,
                self.vector_storage,
                self.quantized_vectors,
                deleted_points,
                params,
                filter_context,
            )?;

            trace::mark!("graph_search begin (ef={ef})");
            let search_result = match self.graph.search(GraphSearchArgs {
                top: oversampled_top,
                ef,
                algorithm,
                scorers: SearchScorers::Regular(points_scorer),
                custom_entry_points,
                filtered_points_reader,
                is_stopped: &is_stopped,
            }) {
                Ok(result) => result,
                Err(GraphSearchError::Operation(error)) => return Err(error),
                Err(GraphSearchError::AcornTraversalLimit) => {
                    // A large deleted component must not cause unbounded random graph reads.
                    // A sequential scan still finds live vectors beyond the traversal budget.
                    return self
                        .search_plain_unfiltered_batched(
                            &[vector],
                            top,
                            params,
                            vector_query_context,
                        )
                        .map(|mut results| results.remove(0));
                }
            };

            trace::mark!("postprocess begin");
            postprocess_search_result(
                search_result,
                self.id_tracker.deleted_point_bitslice(),
                self.vector_storage,
                self.quantized_vectors,
                vector,
                params,
                top,
            )
        };

        // Try to use graph with vectors first.
        if let Some(search_result) = search_with_vectors()? {
            Ok(search_result)
        } else {
            // Graph with vectors is not available, fallback to regular graph search.
            regular_search()
        }
    }

    pub(super) fn search_vectors_with_graph(
        &self,
        vectors: &[&QueryVector],
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        algorithm: SearchAlgorithm,
        vector_query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        vectors
            .iter()
            .map(|&vector| match vector {
                QueryVector::Discover(discover_query) => self.discover_search_with_graph(
                    discover_query.clone(),
                    filter,
                    top,
                    params,
                    algorithm,
                    vector_query_context,
                ),
                QueryVector::Nearest(_)
                | QueryVector::RecommendBestScore(_)
                | QueryVector::RecommendSumScores(_)
                | QueryVector::Context(_)
                | QueryVector::FeedbackNaive(_) => self.search_with_graph(
                    vector,
                    filter,
                    top,
                    params,
                    algorithm,
                    None,
                    vector_query_context,
                ),
            })
            .collect()
    }

    pub(super) fn search_plain_batched(
        &self,
        query_vectors: &[&QueryVector],
        filtered_points: impl Iterator<Item = PointOffsetType>,
        top: usize,
        params: Option<&SearchParams>,
        vector_query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        let is_stopped = vector_query_context.is_stopped();
        let batch_filtered_searcher =
            self.construct_plain_batch_searcher(query_vectors, top, params, vector_query_context)?;
        let search_results = batch_filtered_searcher.peek_top_iter(filtered_points, &is_stopped)?;
        self.postprocess_plain_batch(search_results, query_vectors, top, params)
    }

    pub(super) fn search_plain_unfiltered_batched(
        &self,
        query_vectors: &[&QueryVector],
        top: usize,
        params: Option<&SearchParams>,
        vector_query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        let is_stopped = vector_query_context.is_stopped();
        let batch_filtered_searcher =
            self.construct_plain_batch_searcher(query_vectors, top, params, vector_query_context)?;
        // Scan candidates by combining the deletion bitmaps word by word
        // instead of feeding `iter_internal()` into `peek_top_iter` — the
        // per-id enumeration dominates unfiltered full scans.
        let (total_points, mapping_deleted) =
            self.id_tracker.point_mappings().internal_scan_masks();
        let search_results = batch_filtered_searcher.peek_top_visible(
            Some(total_points),
            mapping_deleted,
            BitSlice::empty(),
            &is_stopped,
        )?;
        self.postprocess_plain_batch(search_results, query_vectors, top, params)
    }

    fn construct_plain_batch_searcher<'b>(
        &'b self,
        query_vectors: &[&QueryVector],
        top: usize,
        params: Option<&SearchParams>,
        vector_query_context: &'b VectorQueryContext<'b>,
    ) -> OperationResult<BatchFilteredSearcher<'b>> {
        let deleted_points = vector_query_context
            .deleted_points()
            .unwrap_or_else(|| self.id_tracker.deleted_point_bitslice());
        let oversampled_top = get_oversampled_top(self.quantized_vectors, params, top);
        construct_batch_searcher(
            query_vectors,
            self.vector_storage,
            self.quantized_vectors,
            oversampled_top,
            deleted_points,
            params,
            None,
        )
    }

    fn postprocess_plain_batch(
        &self,
        mut search_results: Vec<Vec<ScoredPointOffset>>,
        query_vectors: &[&QueryVector],
        top: usize,
        params: Option<&SearchParams>,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        for (search_result, query_vector) in search_results.iter_mut().zip(query_vectors) {
            *search_result = postprocess_search_result(
                std::mem::take(search_result),
                self.id_tracker.deleted_point_bitslice(),
                self.vector_storage,
                self.quantized_vectors,
                query_vector,
                params,
                top,
            )?;
        }
        Ok(search_results)
    }

    /// `query_cardinality` is the estimation of `filter`, as made by the caller
    /// that picked this strategy; its primary clauses carry whatever the
    /// estimation already resolved, so re-estimating here would repeat that work.
    pub(super) fn search_vectors_plain(
        &self,
        vectors: &[&QueryVector],
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        top: usize,
        params: Option<&SearchParams>,
        vector_query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        let is_stopped = &vector_query_context.is_stopped();

        // Assume query is already estimated to be small enough so we can iterate over all matched ids
        let filtered_points: Vec<PointOffsetType> = self
            .payload_index
            .iter_filtered_points(
                filter,
                query_cardinality,
                is_stopped,
                // No deferred filtering here since it's HNSW index.
                DeferredBehavior::WithDeferred,
            )
            .map(|it| it.collect())?;
        self.search_plain_batched(
            vectors,
            filtered_points.into_iter(),
            top,
            params,
            vector_query_context,
        )
    }

    /// Filter context for a graph search. The walk checks one point at a time and can't
    /// go on until the check returns, so conditions on cold indexes are read up front.
    fn graph_filter_context<'f>(
        &'f self,
        filter: &'f Filter,
    ) -> OperationResult<OptimizedFilter<'f>> {
        self.payload_index.filter_context_for_serial_checks(filter)
    }

    /// The first `n` points matching `filter`, in payload index order.
    fn first_filtered_points(
        &self,
        filter: &Filter,
        n: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointOffsetType>> {
        let cardinality = self.payload_index.estimate_cardinality(filter)?;
        let points = self.payload_index.iter_filtered_points_first(
            filter,
            &cardinality,
            is_stopped,
            // HNSW is built on non-appendable segments, which have no deferred points.
            DeferredBehavior::WithDeferred,
            Some(n),
        )?;
        Ok(points.collect())
    }

    /// Live vectors to seed the graph after all stored entry points were deleted.
    pub(super) fn first_unfiltered_points(
        &self,
        n: usize,
        deleted_points: &BitSlice,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointOffsetType>> {
        let available_vectors = self.vector_storage.available_vector_count();
        if n == 0 || available_vectors == 0 {
            return Ok(Vec::new());
        }
        let not_deleted = self.vector_storage.not_deleted_checker(deleted_points);
        let mut points = Vec::new();
        for point in self.id_tracker.point_mappings().iter_internal() {
            check_process_stopped(is_stopped)?;
            if not_deleted.check(point)? {
                points.push(point);
                if points.len() == n {
                    break;
                }
            }
        }
        Ok(points)
    }

    fn discover_search_with_graph(
        &self,
        discover_query: DiscoverQuery<VectorInternal>,
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        algorithm: SearchAlgorithm,
        vector_query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        // Stage 1: Find best entry points using Context search
        let query_vector = QueryVector::Context(discover_query.pairs.clone().into());

        const DISCOVERY_ENTRY_POINT_COUNT: usize = 10;

        let custom_entry_points: Vec<_> = self
            .search_with_graph(
                &query_vector,
                filter,
                DISCOVERY_ENTRY_POINT_COUNT,
                params,
                algorithm,
                None,
                vector_query_context,
            )
            .map(|search_result| search_result.iter().map(|x| x.idx).collect())?;

        // Stage 2: Discover search with entry points
        let query_vector = QueryVector::Discover(discover_query);

        self.search_with_graph(
            &query_vector,
            filter,
            top,
            params,
            algorithm,
            Some(&custom_entry_points),
            vector_query_context,
        )
    }
}

fn construct_search_scorer<'a, V, Q>(
    vector: &QueryVector,
    vector_storage: &'a V,
    quantized_storage: Option<&'a Q>,
    deleted_points: &'a BitSlice,
    params: Option<&SearchParams>,
    filter_context: Option<OptimizedFilter<'a>>,
) -> OperationResult<FilteredScorer<'a>>
where
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
{
    let quantization_enabled = is_quantized_search(quantized_storage, params);
    FilteredScorer::new(
        vector.to_owned(),
        vector_storage,
        quantization_enabled.then_some(quantized_storage).flatten(),
        filter_context,
        deleted_points,
    )
}

#[allow(clippy::too_many_arguments)]
fn construct_batch_searcher<'a, V, Q>(
    vectors: &[&QueryVector],
    vector_storage: &'a V,
    quantized_storage: Option<&'a Q>,
    top: usize,
    deleted_points: &'a BitSlice,
    params: Option<&SearchParams>,
    filter_context: Option<OptimizedFilter<'a>>,
) -> OperationResult<BatchFilteredSearcher<'a>>
where
    V: VectorStorageRead + RawScorerBuilder,
    Q: QuantizedVectorsRead,
{
    let quantization_enabled = is_quantized_search(quantized_storage, params);
    BatchFilteredSearcher::new(
        vectors,
        vector_storage,
        quantization_enabled.then_some(quantized_storage).flatten(),
        filter_context,
        top,
        deleted_points,
    )
}
