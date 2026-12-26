use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use ahash::{AHashMap, AHashSet};
use common::generic_consts::AccessPattern;
use common::types::{DeferredBehavior, PointOffsetType, ScoreType, ScoredPointOffset};
use serde_json::Value;

use super::field_index::numeric_index::NumericFieldIndexRead;
use super::field_index::{FacetIndex, FieldIndex};
use super::query_optimization::rescore_formula::FormulaScorer;
use super::query_optimization::rescore_formula::parsed_formula::ParsedFormula;
use crate::common::Flusher;
use crate::common::operation_error::OperationResult;
use crate::data_types::query_context::{TextFieldStats, TextQueryContext};
use crate::index::field_index::full_text_index::{Bm25Accept, Bm25Params};
use crate::index::field_index::{CardinalityEstimation, PayloadBlockCondition};
use crate::index::query_optimization::filter_io::FilterIo;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::json_path::JsonPath;
use crate::telemetry::PayloadIndexTelemetry;
use crate::types::{Filter, Payload, PayloadFieldSchema, PayloadKeyType, PayloadKeyTypeRef};

pub enum BuildIndexResult {
    /// Index was built
    Built(Vec<FieldIndex>),
    /// Index was already built
    AlreadyBuilt,
    /// Field Index already exists, but incompatible schema
    /// Requires extra actions to remove the old index.
    IncompatibleSchema,
}

/// The points a filter's primary clauses select, deduplicated and visible, read from the
/// field indexes alone: no candidate has been checked against the filter yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterCandidates {
    /// The primary clauses are the whole filter: these are exactly its matches.
    Matches(Vec<PointOffsetType>),
    /// The filter has more conditions: a candidate still has to be checked against it.
    Superset(Vec<PointOffsetType>),
}

/// Read-only trait for payload index.
///
/// Defines all read operations on the payload index. Search and retrieval logic
/// only requires this trait, which makes it possible to implement read-only
/// segments without duplicating index code.
pub trait PayloadIndexRead {
    /// Get indexed fields
    fn indexed_fields(&self) -> HashMap<PayloadKeyType, PayloadFieldSchema>;

    /// Estimate amount of points (min, max) which satisfies filtering condition.
    ///
    /// A best estimation of the number of available points should be given.
    fn estimate_cardinality(&self, query: &Filter) -> OperationResult<CardinalityEstimation>;

    /// Cost of materializing the filter of `estimation`, in filter checks of one point: the
    /// points its primary clauses yield, or every point without primary clauses.
    fn materialization_cost(&self, estimation: &CardinalityEstimation) -> OperationResult<usize>;

    /// Disk IO of evaluating `filter`, matching about `estimation` points, on cold field
    /// indexes (`memory: cold`), see [`FilterIo`]. `None` if no check of the filter reads a
    /// cold field index.
    fn filter_io(&self, filter: &Filter, estimation: &CardinalityEstimation) -> Option<FilterIo>;

    /// Estimate amount of points (min, max) which satisfies filtering of a nested condition.
    fn estimate_nested_cardinality(
        &self,
        query: &Filter,
        nested_path: &JsonPath,
    ) -> OperationResult<CardinalityEstimation>;

    /// Return list of all point ids, which satisfy filtering criteria
    ///
    /// A best estimation of the number of available points should be given.
    ///
    /// If `is_stopped` is set to true during execution, the function should return early with no results.
    fn query_points(
        &self,
        filter: &Filter,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointOffsetType>>;

    /// Return number of points, indexed by this field
    ///
    /// Fallible: see [`PayloadFieldIndexRead::count_indexed_points`].
    ///
    /// [`PayloadFieldIndexRead::count_indexed_points`]: crate::index::field_index::PayloadFieldIndexRead::count_indexed_points
    fn indexed_points(&self, field: PayloadKeyTypeRef) -> OperationResult<usize>;

    fn filter_context<'a>(&'a self, filter: &'a Filter) -> OperationResult<OptimizedFilter<'a>>;

    /// [`Self::filter_context`] for a consumer that checks points one at a time, waiting
    /// for each check (graph walk, cardinality sampling), so conditions on cold indexes
    /// can be read into point sets up front (see [`ExpectedChecks::Serial`]). Indexes that
    /// can't materialize conditions return the plain filter context.
    ///
    /// [`ExpectedChecks::Serial`]: crate::index::query_optimization::expected_checks::ExpectedChecks::Serial
    fn filter_context_for_serial_checks<'a>(
        &'a self,
        filter: &'a Filter,
    ) -> OperationResult<OptimizedFilter<'a>>;

    /// Whether lazy point-by-point checks of `filter` (using the serial filter-context
    /// rules) would read cold on-disk data, without building a filter context or
    /// materializing any posting lists.
    ///
    /// Conditions on cold field indexes that [`Self::filter_context_for_serial_checks`]
    /// materializes into an in-RAM point set return `false`. Conditions that remain lazy
    /// on a cold field index (e.g. `geo`, `prefix` without a prefix dictionary, or
    /// per-element nested indexes) and conditions that fall back to cold payload storage
    /// (e.g. `nested` without per-element indexes, `values_count`, unindexed fields)
    /// return `true`.
    fn lazy_checks_hit_disk(&self, filter: &Filter) -> bool;

    /// Look up a numeric index for the given payload key, if one exists.
    ///
    /// Used by ordered reads to stream values from the index in sort order.
    /// The concrete numeric-index type is opaque so each implementation can
    /// expose its own internal representation.
    fn numeric_index_for(&self, key: &PayloadKeyType) -> Option<impl NumericFieldIndexRead + '_>;

    /// Look up a facet index for the given payload key, if one exists.
    ///
    /// Used by faceting to enumerate values and per-value point sets. The
    /// concrete facet-index type is opaque per implementation.
    fn facet_index_for(&self, key: &JsonPath) -> Option<impl FacetIndex + '_>;

    /// Add this segment's contribution to the corpus statistics of a text
    /// field: document frequency per seeded term, document count, and total
    /// tokens, over the visible points matching `stats.corpus` when it is set.
    /// A field with no text index contributes nothing.
    fn fill_text_statistics(
        &self,
        field: PayloadKeyTypeRef,
        stats: &mut TextFieldStats,
        is_stopped: &AtomicBool,
    ) -> OperationResult<()>;

    /// Score `terms` by BM25 over the text index of `field` and return the
    /// `limit` best documents, highest first. A field with no text index
    /// scores nothing, as it contributes nothing to the statistics.
    fn score_bm25(
        &self,
        field: PayloadKeyTypeRef,
        terms: &[String],
        context: &TextQueryContext<'_>,
        params: Bm25Params,
        accept: &Bm25Accept<'_, '_>,
        limit: usize,
    ) -> OperationResult<Vec<ScoredPointOffset>>;

    /// Per-field-index telemetry data.
    fn get_telemetry_data(&self) -> OperationResult<Vec<PayloadIndexTelemetry>>;

    /// Build a per-query formula scorer that evaluates the given parsed
    /// formula against this index's payload, using the prefetch scores as
    /// extra inputs.
    ///
    /// `queried_points` is the complete set of points the scorer will be asked
    /// to score. Variables on cold indexes and conditions reading cold indexes
    /// are read for all of them up front, in batches, instead of one storage
    /// round trip per point. Scoring a point outside `queried_points` is a bug:
    /// it can panic or see a cold condition as not matching.
    fn formula_scorer<'q>(
        &'q self,
        parsed_formula: &'q ParsedFormula,
        prefetches_scores: &'q [AHashMap<PointOffsetType, ScoreType>],
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<FormulaScorer<'q>>;

    /// Iterate point offsets that match the filter.
    ///
    /// The iterator return uses RPITIT so each impl keeps its own zero-cost
    /// concrete chain. The id tracker is read from `&self`, so impls reach it
    /// through their own field rather than receiving a separate parameter.
    fn iter_filtered_points<'a>(
        &'a self,
        filter: &'a Filter,
        query_cardinality: &'a CardinalityEstimation,
        is_stopped: &'a AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
        self.iter_filtered_points_first(
            filter,
            query_cardinality,
            is_stopped,
            deferred_behavior,
            None,
        )
    }

    /// Same as [`Self::iter_filtered_points`], but yields at most `first` matches.
    ///
    /// Impls that collect matches up front stop checking once they have `first`
    /// of them, instead of checking every candidate.
    fn iter_filtered_points_first<'a>(
        &'a self,
        filter: &'a Filter,
        query_cardinality: &'a CardinalityEstimation,
        is_stopped: &'a AtomicBool,
        deferred_behavior: DeferredBehavior,
        first: Option<usize>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a>;

    /// The candidates of the filter's primary clauses, without checking any of them against
    /// the rest of the filter, which can read the payload of every candidate. `None` when
    /// there are no primary clauses, one of them has no index to read it from, or they hold
    /// more than `max_points` candidates: the estimate that chose the clauses can be far too
    /// low, as for a text match of tokens that always appear together.
    fn filter_candidates(
        &self,
        filter: &Filter,
        query_cardinality: &CardinalityEstimation,
        max_points: usize,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Option<FilterCandidates>>;

    /// Iterate conditions for payload blocks with minimum size of `threshold`
    /// Required for building HNSW index
    fn for_each_payload_block(
        &self,
        field: PayloadKeyTypeRef,
        threshold: usize,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()>;

    /// Get payload for point
    fn get_payload(&self, point_id: PointOffsetType) -> OperationResult<Payload>;

    /// Get payload for point with potential optimization for sequential access.
    fn get_payload_sequential(&self, point_id: PointOffsetType) -> OperationResult<Payload>;

    fn read_payloads<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_ids: impl Iterator<Item = (U, PointOffsetType)>,
        callback: impl FnMut(U, Payload) -> OperationResult<()>,
    ) -> OperationResult<()>;

    /// Raw analogue of [`Self::read_payloads`], see
    /// [`PayloadStorageRead::read_payloads_raw`](crate::payload_storage::PayloadStorageRead::read_payloads_raw).
    fn read_payloads_raw<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_ids: impl Iterator<Item = (U, PointOffsetType)>,
        callback: impl FnMut(U, Option<&[u8]>) -> OperationResult<()>,
    ) -> OperationResult<()>;
}

/// Trait for payload index with mutating operations.
///
/// `PayloadIndex` only covers writes. Callers that also need reads must
/// bring [`PayloadIndexRead`] into scope explicitly (or bound on it
/// explicitly in generic code) -- the two traits are siblings, not
/// parent/child, so that implementations of `PayloadIndexRead` (e.g. a
/// borrowed read-only view) do not need to also implement `PayloadIndex`.
pub trait PayloadIndex {
    /// Build the index, if not built before, taking the caller by reference only
    fn build_index(
        &self,
        field: PayloadKeyTypeRef,
        payload_schema: &PayloadFieldSchema,
    ) -> OperationResult<BuildIndexResult>;

    /// Apply already built indexes
    fn apply_index(
        &mut self,
        field: PayloadKeyType,
        payload_schema: PayloadFieldSchema,
        field_index: Vec<FieldIndex>,
    ) -> OperationResult<()>;

    /// Mark field as one which should be indexed
    fn set_indexed(
        &mut self,
        field: PayloadKeyTypeRef,
        payload_schema: impl Into<PayloadFieldSchema>,
    ) -> OperationResult<()>;

    /// Remove index
    fn drop_index(&mut self, field: PayloadKeyTypeRef) -> OperationResult<bool>;

    /// Remove index if incompatible with new payload schema.
    /// A metadata-only schema change (e.g. `enable_hnsw`) is persisted in place instead.
    fn drop_index_if_incompatible(
        &mut self,
        field: PayloadKeyTypeRef,
        new_payload_schema: &PayloadFieldSchema,
    ) -> OperationResult<bool>;

    /// Overwrite payload for point_id. If payload already exists, replace it.
    fn overwrite_payload(
        &mut self,
        point_id: PointOffsetType,
        payload: &Payload,
    ) -> OperationResult<()>;

    /// Assign payload to a concrete point with a concrete payload value
    fn set_payload(
        &mut self,
        point_id: PointOffsetType,
        payload: &Payload,
        key: &Option<JsonPath>,
    ) -> OperationResult<()>;

    /// Delete payload by key
    fn delete_payload(
        &mut self,
        point_id: PointOffsetType,
        key: PayloadKeyTypeRef,
    ) -> OperationResult<Vec<Value>>;

    /// Drop all payload of the point
    fn clear_payload(&mut self, point_id: PointOffsetType) -> OperationResult<()>;

    /// Return function that forces persistence of current storage state.
    fn flusher(&self) -> Flusher;

    fn files(&self) -> Vec<PathBuf>;

    fn immutable_files(&self) -> Vec<(PayloadKeyType, PathBuf)> {
        Vec::new()
    }
}
