mod expr;
mod generators;
mod nested;

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::num::NonZeroU32;

use ahash::AHashSet;
use api::rest::RecommendStrategy;
pub(super) use expr::FilterExpr;
use generators::{
    random_bm25_params, random_direction, random_distinct_ids, random_distinct_points,
    random_existing_ids, random_flush_interval_sec, random_num, random_partial_named_vectors,
    random_payload, random_payload_key, random_payload_keys, random_point, random_prefetch,
    random_query_for_name, random_recommend_strategy, random_scroll_filter, random_slice,
    random_tag, random_text_query, random_update_mode, random_url_prefix_probe,
    random_url_substring_probe, random_vector_name, random_vector_name_subset, random_with_payload,
    random_with_vector, upsert_fallback,
};
pub(super) use nested::{NestedFilter, nested_indexes};
use rand::distr::weighted::WeightedIndex;
use rand::prelude::Distribution;
use rand::seq::{IndexedRandom, IteratorRandom};
use rand::{Rng, RngExt};
use segment::data_types::index::{KeywordIndexParams, KeywordIndexType};
use segment::data_types::order_by::Direction;
use segment::data_types::primitive::PrimitiveVectorElement;
use segment::data_types::vector_name_config::{
    DenseVectorConfig, SparseVectorConfig, VectorNameConfig,
};
use segment::data_types::vectors::{
    VectorElementType, VectorElementTypeByte, VectorElementTypeHalf,
};
use segment::json_path::JsonPath;
use segment::types::{
    Condition, FieldCondition, Filter, HasIdCondition, HasVectorCondition, IsEmptyCondition,
    IsNullCondition, Match, MultiVectorConfig, Payload, PayloadField, PayloadFieldSchema,
    PayloadSchemaParams, PayloadSchemaType, PointIdType, QuantizationSearchParams, Slice,
    SliceCondition, VectorNameBuf, VectorStorageDatatype, WithPayloadInterface, WithVector,
};
use segment::vector_storage::turbo::{tq_bits, turbo_storage_roundtrip};
use serde_json::Value;
use sparse::common::sparse_vector::SparseVector;

use super::rescore::{
    QUANTIZATION_CHOICES, RESCORING_STRATEGIES, is_quantization_target, score_checkable_names,
};
use super::{
    ALL_CANDIDATES, IdSpace, Model, ModelEntry, QuantizationKind, VectorCandidate, VectorKind,
    VectorValue, candidate_of,
};
use crate::config::RescoringStrategy;
use crate::operations::point_ops::UpdateMode;
use crate::operations::types::Datatype;

/// Operations driven against both the live `Collection` and the model.
#[derive(Debug, Clone)]
pub(super) enum Op {
    Upsert(PointIdType, NamedVectors, Payload),
    UpsertBatch(Vec<(PointIdType, NamedVectors, Payload)>),
    Delete(Vec<PointIdType>),
    /// Delete every point matching `num == X`, optionally further restricted to an id-space
    /// `slice`. The engine resolves the filter to concrete ids at submit time before the WAL
    /// append (issue #9575); with `slice: Some`, that resolution path also evaluates the
    /// per-candidate slice check, and reload replays the resolved id list.
    DeleteByFilter {
        num: i64,
        slice: Option<Slice>,
    },
    SetPayload(Vec<PointIdType>, Payload),
    OverwritePayload(Vec<PointIdType>, Payload),
    DeletePayload(Vec<PointIdType>, Vec<JsonPath>),
    ClearPayload(Vec<PointIdType>),
    CreateIndex(JsonPath, PayloadFieldSchema),
    DropIndex(JsonPath),
    /// Retrieve verification: IDs sampled uniformly from the id pool. Most IDs won't be in
    /// the model — the assertion exercises engine⇄model agreement on missing IDs plus the
    /// occasional full per-id check on a hit.
    RetrieveRandom(Vec<PointIdType>),
    /// Retrieve verification: IDs sampled from the model so every requested ID exercises
    /// the full per-id vectors+payload equality check.
    RetrieveExisting(Vec<PointIdType>),
    /// Retrieve verification exercising the `with_payload`/`with_vector` *selectors* (rather than
    /// the plain `Bool` forms the other retrieve ops use). IDs are sampled from the model; the
    /// engine's returned payload/vectors must equal the model entry filtered by the same selector
    /// (payload via `PayloadSelector::process`, vectors via the requested name subset).
    RetrieveSelective {
        ids: Vec<PointIdType>,
        with_payload: WithPayloadInterface,
        with_vector: WithVector,
    },
    CountByNum(i64),
    /// Verification op: nearest-neighbor search. `exact=true` does a brute-force scan;
    /// `exact=false` goes through the HNSW (dense) or sparse-index path.
    /// Dense scores are float-flaky, so for dense we check only result size and id membership in
    /// the model. Sparse scores are exact, so each one must equal the model's dot product.
    Search {
        vector_name: VectorNameBuf,
        query: VectorValue,
        limit: usize,
        exact: bool,
        filter_num: Option<i64>,
        filter_url_prefix: Option<String>,
    },
    /// Verification op: nearest-neighbor search via the Query API (`ScoringQuery::Vector(Nearest)`),
    /// the unified entrypoint that also backs prefetch/fusion. We exercise only the plain Nearest
    /// shape here for basic coverage. Checked like `Search`: size bounds and id membership, plus
    /// exact scores for sparse.
    Query {
        vector_name: VectorNameBuf,
        query: VectorValue,
        limit: usize,
        exact: bool,
        filter_num: Option<i64>,
        filter_url_prefix: Option<String>,
    },
    /// Upsert that only applies to a point if the existing payload matches the filter
    /// (semantics depend on `mode`).
    UpsertConditional {
        points: Vec<(PointIdType, NamedVectors, Payload)>,
        condition_num: i64,
        mode: UpdateMode,
    },
    /// Replace a subset of named vectors on existing points; the rest stay untouched.
    /// `condition_num=None` updates blindly; `Some(n)` only updates points where `num == n`.
    /// Ids are sampled from the model so the no-filter path doesn't hit `PointIdError`.
    UpdateVectors {
        /// Each entry's map contains only the names being replaced on that point.
        points: Vec<(PointIdType, NamedVectors)>,
        condition_num: Option<i64>,
    },
    /// Drop specific named vectors from existing points. The point keeps payload + the
    /// remaining vectors. Ids are sampled from the model.
    DeleteVectors {
        ids: Vec<PointIdType>,
        names: Vec<VectorNameBuf>,
    },
    /// Same as `DeleteVectors` but driven by a `num == X` filter instead of an id list.
    ///
    /// NOTE: this is structurally similar to `DeleteByFilter`. If post-reload count
    /// mismatches appear here, the same WAL-replay nondeterminism is the prime suspect
    /// (see https://github.com/qdrant/qdrant/issues/9575 — filter ops are now resolved to
    /// concrete ids before the WAL append).
    DeleteVectorsByFilter {
        num: i64,
        names: Vec<VectorNameBuf>,
    },
    /// Verification op: scroll all points matching `num == X`, compare id set to model.
    ScrollFilteredByNum(i64),
    /// Verification op: count points matching `tag == X`, compare to model count.
    CountByTag(String),
    /// Verification op: count points whose `url` starts with the given prefix.
    CountByUrlPrefix(String),
    /// Verification op: count points in a deterministic id-space slice
    /// (`stable_hash(id) % total == index`), compare to model count via [`Slice::check`].
    CountBySlice {
        total: NonZeroU32,
        index: u32,
    },
    /// Verification op: scroll all points matching `tag == X`, compare id set to model.
    ScrollFilteredByTag(String),
    /// Verification op: scroll all points whose `url` starts with the given prefix.
    ScrollFilteredByUrlPrefix(String),
    /// Verification op: scroll ordered by `num` (requires the eager `num` index).
    /// Asserts monotonic ordering and that the returned set covers every point with a `num`.
    ScrollOrdered(Direction),
    /// Verification op: recommend by point IDs. Positives and negatives are sampled from the
    /// model so they exist in the collection AND have the chosen `vector_name` populated
    /// (otherwise the engine errors with e.g. "Positive vectors should not be empty").
    Recommend {
        positive: Vec<PointIdType>,
        negative: Vec<PointIdType>,
        limit: usize,
        strategy: RecommendStrategy,
        vector_name: VectorNameBuf,
    },
    /// Add a new named vector to the collection schema. Existing points have no value for the
    /// new name until a later `UpdateVectors` fills it in. The name is drawn from the static
    /// pool (see `ALL_CANDIDATES`) and must currently be inactive.
    CreateVectorName {
        name: VectorNameBuf,
        config: VectorNameConfig,
    },
    /// Remove a named vector from the collection schema. All points lose any value for that
    /// name. At least one name must remain active; the random selector skips this op when
    /// the active set has only one entry.
    DeleteVectorName(VectorNameBuf),
    /// Merge `payload` into every point matching `num == X` (filter-driven `SetPayload`).
    SetPayloadByFilter {
        num: i64,
        payload: Payload,
    },
    /// Replace the whole payload of every point matching `num == X` (filter-driven
    /// `OverwritePayload`).
    OverwritePayloadByFilter {
        num: i64,
        payload: Payload,
    },
    /// Delete `keys` from the payload of every point matching `num == X` (filter-driven
    /// `DeletePayload`).
    DeletePayloadByFilter {
        num: i64,
        keys: Vec<JsonPath>,
    },
    /// Clear all payload from every point matching `num == X` (filter-driven `ClearPayload`).
    ClearPayloadByFilter(i64),
    /// Verification op: facet (count points per distinct value) on an always-indexed, facetable
    /// field (`num` or `b`), optionally restricted to `num == X`. Run with `exact=true` and a
    /// limit above the field's cardinality, so the full per-value count map is compared to the
    /// model exactly.
    Facet {
        key: &'static str,
        filter_num: Option<i64>,
        filter_url_prefix: Option<String>,
    },
    /// Set-payload scoped to a nested key path (`SetPayloadOp.key`): the engine inserts
    /// `payload` *under* `key` for each listed point (`merge_by_key` / `JsonPath::value_set`),
    /// rather than merging it at the payload root like plain `SetPayload`. Ids are sampled from
    /// the model so every target exists. `key` is a single top-level field name drawn from the
    /// fixed payload schema (e.g. `g`), so the assignment overwrites that field with `payload`.
    SetPayloadByKey {
        ids: Vec<PointIdType>,
        payload: Payload,
        key: JsonPath,
    },
    /// Verification op: scroll the (optionally filtered) collection in pages of `limit`, following
    /// `next_page_offset` until exhausted. Exercises the `offset` cursor and a real (non-`usize::MAX`)
    /// `limit` — the other scroll ops always read everything in one page. Asserts: each page holds
    /// at most `limit` points, no id repeats across pages, and the union of all pages equals the
    /// model's expected id set for the chosen filter.
    ScrollPaged {
        limit: usize,
        filter: ScrollFilter,
    },
    /// Verification op: a fused multi-source Query (`prefetch` + RRF/DBSF fusion) — the query-API
    /// shape the plain `Query` op never reaches. Each prefetch is an independent Nearest source
    /// (its own vector name, limit and optional `num` filter); the outer query fuses their union
    /// and an optional outer `num` filter applies on top. Fusion ranking is score-based and
    /// approximate, so — like `Search`/`Query` — we check only id membership (every result is some
    /// prefetch's candidate and passes the outer filter) and a result-size upper bound, never
    /// scores or order. One prefetch level only (no nesting).
    QueryFusion {
        prefetches: Vec<Prefetch>,
        fusion: FusionKind,
        limit: usize,
        filter_num: Option<i64>,
        filter_url_prefix: Option<String>,
    },
    /// Take a snapshot of the collection *in the background, concurrently with the ongoing workload*:
    /// the run loop spawns `create_snapshot` on a task and keeps applying ops while it runs, then
    /// discards the archive (no recovery). Exercises the snapshot-creation path under concurrent
    /// writes — the check is that it succeeds and doesn't corrupt the live collection (the ongoing
    /// verification ops + final reload catch that). Handled in the run loop (not `apply`) because it
    /// spawns a task against shared collection state.
    CreateSnapshot,
    /// Change the collection's `flush_interval_sec` mid-run, through the same path a user's
    /// `update_collection` takes: persist the optimizer-config diff, then recreate the
    /// optimizers (and with them the per-shard update/flush workers) in the background.
    ///
    /// Not a data op: the model is untouched and every verification op must keep passing. What it
    /// perturbs is the *flush cadence*, which decides how much of the workload is still WAL-only
    /// when a restart hits, plus the worker stop/start race in `on_optimizer_config_update`.
    /// The new value is persisted to `config.json`, so it survives the run's restarts.
    SetFlushInterval(u64),
    /// Turn the segment optimizer on or off mid-run, through the same path a user's
    /// `update_collection` with `optimizers_config.max_optimization_threads` takes: persist the
    /// optimizer-config diff (`Some(1)` / `Some(0)`), then recreate the optimizers in the background.
    ///
    /// Not a data op: the model is untouched and every verification op must keep passing. It
    /// exercises stopping the optimizer while it may be mid-optimization, the worker stop/start
    /// race in `on_optimizer_config_update`, and waking the optimizer up again after it was
    /// parked. The value is persisted to `config.json`, so it survives the run's restarts.
    ///
    /// Only drawn when the run starts with the optimizer on (masked off under
    /// `--disable-optimizer`, see `Swarm::OPTIMIZER_OPS`): turning it on would end the
    /// never-optimized state those runs check exactly.
    SetOptimizer(OptimizerState),
    /// Verification op: BM25 over the text index of `t` via `ScoringQuery::Text`, the path a
    /// text query takes through the planner, the shards and the per-source merge. Scores come
    /// from shard-wide statistics the model does not reproduce (deleted documents stay in the
    /// postings of immutable segments, a proxy counts twice during an optimization), so, like
    /// the vector queries, we check invariants rather than scores: every result is live, passes
    /// the filter and holds a query term; no id repeats; scores never increase; the size is
    /// bounded by the limit and, when the matches fit in a limit the collection does not
    /// undersample, is exactly the matches. Then each shard alone, where one gather serves every
    /// segment: points with the same text score the same, whichever segment holds them, and the
    /// shards together return every match.
    QueryText {
        text: String,
        limit: usize,
        /// Per-shard limit of the top-k check, a small cut the scorer's pruning has to get right.
        top_k: usize,
        k1: f32,
        b: f32,
        filter_num: Option<i64>,
        filter_url_prefix: Option<String>,
    },
    /// Verification op: count points whose `url` contains the given substring. With the `url`
    /// index present the match is a scan of its key dictionary, without it a payload read.
    CountByUrlSubstring(String),
    /// Verification op: scroll all points whose `url` contains the given substring.
    ScrollFilteredByUrlSubstring(String),
    /// Verification op: count points matching a `nested` filter over `offers`, see [`nested`].
    CountByNested(NestedFilter),
    /// Verification op: scroll all points matching a `nested` filter over `offers`.
    ScrollFilteredByNested(NestedFilter),
    /// Verification op: count points matching a generated boolean filter, see [`expr`].
    CountByExpr(FilterExpr),
    /// Verification op: scroll all points matching a generated boolean filter.
    ScrollByExpr(FilterExpr),
    /// Verification op: nearest search restricted by a generated boolean filter, so the filter
    /// goes through the cardinality estimate and the filtered-search planner, not only through
    /// scroll and count.
    SearchByExpr {
        vector_name: VectorNameBuf,
        query: VectorValue,
        limit: usize,
        exact: bool,
        expr: FilterExpr,
    },
    /// Delete every point matching a generated boolean filter. The engine resolves the filter to
    /// ids when the op is submitted, like `DeleteByFilter`.
    DeleteByExpr(FilterExpr),
    /// Verification op: nearest searches that set quantization search params (`rescore`,
    /// `oversampling`, `ignore`), sent as one batch through `core_search_batch`, or one by one
    /// through the Query API. Unlike `Search`, scores are checked: when every segment returns
    /// original-vector scores for a request ([`QuantizationHistory::returns_exact_scores`]), each
    /// returned score must be the model's exact score, and results must be ordered by it. The
    /// payload and vectors read back with a result must be the model's.
    ///
    /// [`QuantizationHistory::returns_exact_scores`]: super::rescore::QuantizationHistory::returns_exact_scores
    SearchRescore {
        requests: Vec<RescoreRequest>,
        api: RescoreApi,
    },
    /// Change the quantization config of one dense vector name (`None` disables it), through the
    /// path a user's `update_collection` with `vectors.<name>.quantization_config` takes: persist
    /// the vector params diff, then recreate the optimizers, which rebuild the segments in the
    /// background. Until they are rebuilt (never, while the optimizer is off), segments of the old
    /// and new config serve searches side by side. The model's points are untouched.
    SetQuantization {
        name: VectorNameBuf,
        kind: Option<QuantizationKind>,
    },
    /// Change the collection's `rescoring_strategy`, as a user's `update_collection` does. Read on
    /// every search: nothing is rebuilt. The model is untouched.
    SetRescoringStrategy(RescoringStrategy),
}

/// One request of a `SearchRescore` op.
#[derive(Debug, Clone)]
pub(super) struct RescoreRequest {
    pub(super) vector_name: VectorNameBuf,
    pub(super) query: VectorValue,
    pub(super) limit: usize,
    pub(super) offset: usize,
    pub(super) filter_num: Option<i64>,
    pub(super) quantization: QuantizationSearchParams,
    pub(super) with_payload: bool,
    pub(super) with_vector: bool,
}

/// API a `SearchRescore` op goes through.
#[derive(Debug, Clone, Copy)]
pub(super) enum RescoreApi {
    /// All requests in one `core_search_batch`: the requests of a batch share each segment's
    /// search, and may split it into candidates and final results differently.
    SearchBatch,
    /// Each request through `Collection::query`.
    Query,
}

/// `QueryText` limit meaning "every match": above any id pool the tester is normally run with.
/// When a run's pool is larger, the exact-size check just applies less often.
pub(super) const QUERY_TEXT_ALL: usize = 10_000;

/// A single prefetch source for `QueryFusion`: a Nearest sub-query over one vector name, with its
/// own limit and optional `num` filter.
#[derive(Debug, Clone)]
pub(super) struct Prefetch {
    pub(super) vector_name: VectorNameBuf,
    pub(super) query: VectorValue,
    pub(super) limit: usize,
    pub(super) filter_num: Option<i64>,
}

/// Target state of a `SetOptimizer` op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OptimizerState {
    Enabled,
    Disabled,
}

impl OptimizerState {
    /// `max_optimization_threads` value that puts the optimizer in this state (`Some(0)` disables
    /// the optimizer worker entirely; the fixture starts with `Some(1)`).
    pub(super) fn max_optimization_threads(self) -> usize {
        match self {
            OptimizerState::Enabled => 1,
            OptimizerState::Disabled => 0,
        }
    }
}

/// Fusion method for `QueryFusion` (the engine's `api::rest::Fusion` isn't `Clone`, which `Op`
/// requires). Maps to `FusionInternal` at apply time.
#[derive(Debug, Clone, Copy)]
pub(super) enum FusionKind {
    Rrf,
    Dbsf,
}

/// Filter selector for `ScrollPaged`. Beyond the payload filters the other scroll verifiers
/// support, this also covers id-based matchers (`has_id`, `slice`, `num`∧`slice`) and `has_vector`.
#[derive(Debug, Clone)]
pub(super) enum ScrollFilter {
    None,
    Num(i64),
    Tag(String),
    /// `has_id` matcher: only points whose id is in this set. The set mixes ids that exist in the
    /// model with ids drawn from the id pool that may not, so the matcher meaningfully restricts.
    HasId(Vec<PointIdType>),
    /// `has_vector` matcher: only points that have a value for the given named vector. The
    /// populated vector set varies per point (DeleteVectors / partial UpdateVectors), so this
    /// restricts to a model-checkable subset.
    HasVector(VectorNameBuf),
    /// `url` prefix matcher: only points whose `url` payload starts with the given prefix.
    UrlPrefix(String),
    /// `slice` matcher: only points whose id falls in slice `index` of `total`
    /// (`stable_hash(id) % total == index`). Deterministic and model-checkable via
    /// [`Slice::check`]; primary use case of sliced scroll.
    Slice {
        total: NonZeroU32,
        index: u32,
    },
    /// Composed `num == X` ∧ `slice`: the indexed `num` condition drives candidate
    /// selection; `slice` is evaluated per candidate (no primary clause). Exercises the
    /// planner path where an indexed payload filter is combined with an id-hash check.
    NumAndSlice {
        num: i64,
        total: NonZeroU32,
        index: u32,
    },
    /// `is_empty` on a top-level key: the key is missing, `null` or `[]`. The key is the
    /// never-indexed `e` (payload fallback), `tag` (keyword index toggled on and off) or `num`
    /// (always indexed, missing only after payload mutations).
    IsEmpty(String),
    /// `is_null` on a top-level key: the value is `null` or an array holding a `null`. Same keys
    /// as [`ScrollFilter::IsEmpty`].
    IsNull(String),
}

/// Per-point named-vector payload — used by Upsert/UpsertBatch/UpdateVectors/UpsertConditional.
pub(super) type NamedVectors = std::collections::BTreeMap<VectorNameBuf, VectorValue>;

/// Per-run workload selection in the sense of Groce et al., "Swarm Testing" (ISSTA 2012):
/// rather than enabling every op in every run under one fixed distribution, each run draws a
/// random *subset* of ops to enable (omitted ops get weight 0). Omitting features for a whole
/// run surfaces bugs the uniform mix suppresses — e.g. a run that never deletes lets segments
/// grow and stresses reload, while a delete-heavy run stresses tombstones and `deleted_mask`.
///
/// The config is drawn from the seeded rng once before the op loop, so a seed reproduces both
/// the swarm config and the op stream. The enabled set is logged to the trace as a `Swarm` line.
pub(super) struct Swarm {
    weights: [u32; Self::N],
}

impl Swarm {
    const N: usize = 53;

    /// Op names, aligned 1:1 with `BASE` and the `match` arms in `Op::random`.
    const NAMES: [&'static str; Self::N] = [
        "Upsert",
        "UpsertBatch",
        "Delete",
        "DeleteByFilter",
        "SetPayload",
        "OverwritePayload",
        "DeletePayload",
        "ClearPayload",
        "CreateIndex",
        "DropIndex",
        "RetrieveRandom",
        "CountByNum",
        "Search",
        "UpsertConditional",
        "UpdateVectors",
        "DeleteVectors",
        "DeleteVectorsByFilter",
        "ScrollFilteredByNum",
        "CountByTag",
        "ScrollFilteredByTag",
        "ScrollOrdered",
        "Recommend",
        "CreateVectorName",
        "DeleteVectorName",
        "RetrieveExisting",
        "SetPayloadByFilter",
        "OverwritePayloadByFilter",
        "DeletePayloadByFilter",
        "ClearPayloadByFilter",
        "Facet",
        "SetPayloadByKey",
        "RetrieveSelective",
        "ScrollPaged",
        "Query",
        "QueryFusion",
        "CountByUrlPrefix",
        "ScrollFilteredByUrlPrefix",
        "CreateSnapshot",
        "CountBySlice",
        "SetFlushInterval",
        "QueryText",
        "CountByUrlSubstring",
        "ScrollFilteredByUrlSubstring",
        "CountByNested",
        "ScrollFilteredByNested",
        "SetOptimizer",
        "CountByExpr",
        "ScrollByExpr",
        "SearchByExpr",
        "DeleteByExpr",
        "SearchRescore",
        "SetQuantization",
        "SetRescoringStrategy",
    ];

    /// Each op's *natural* relative weight — the default distribution before swarm masking.
    /// Whether an op actually fires is decided by `random()` with `FORCE_ON`/`FORCE_OFF`; a
    /// `FORCE_OFF` op keeps its natural weight here (never read while disabled), so re-enabling
    /// is just removing it from `FORCE_OFF`.
    //
    // Currently in `FORCE_OFF` (known-broken):
    // - CreateVectorName / DeleteVectorName (22, 23): (1) proxy-segment schema race (optimizer-on)
    //   → "missing / Not existing vector name"; (2) DeleteVectorName vs. storage incoherence
    //   (fires without the optimizer too) — `delete_named_vector` updates `CollectionParams` but
    //   doesn't reconcile on-disk segment storage or the WAL, so reload drops WAL-replayed points
    //   or re-exposes purged vector data. Re-enable once both are fixed.
    const BASE: [u32; Self::N] = [
        35, // Upsert
        15, // UpsertBatch
        12, // Delete
        3,  // DeleteByFilter
        8,  // SetPayload
        5,  // OverwritePayload
        5,  // DeletePayload
        4,  // ClearPayload
        3,  // CreateIndex
        2,  // DropIndex
        4,  // RetrieveRandom
        4,  // CountByNum
        6,  // Search
        5,  // UpsertConditional
        5,  // UpdateVectors
        4,  // DeleteVectors
        3,  // DeleteVectorsByFilter
        5,  // ScrollFilteredByNum
        4,  // CountByTag
        4,  // ScrollFilteredByTag
        4,  // ScrollOrdered
        4,  // Recommend
        1,  // CreateVectorName
        1,  // DeleteVectorName
        8,  // RetrieveExisting
        4,  // SetPayloadByFilter
        3,  // OverwritePayloadByFilter
        3,  // DeletePayloadByFilter
        3,  // ClearPayloadByFilter
        4,  // Facet
        4,  // SetPayloadByKey
        4,  // RetrieveSelective
        4,  // ScrollPaged
        6,  // Query
        5,  // QueryFusion
        4,  // CountByUrlPrefix
        4,  // ScrollFilteredByUrlPrefix
        // Background snapshot: cheap to *start* (the loop just spawns it), but it does real IO on a
        // blocking thread, so keep the weight modest.
        2, // CreateSnapshot
        4, // CountBySlice
        // Config change: cheap in itself, but it restarts every shard's update workers, so keep
        // it rare enough that the workload isn't dominated by worker churn.
        1, // SetFlushInterval
        4, // QueryText
        3, // CountByUrlSubstring
        3, // ScrollFilteredByUrlSubstring
        3, // CountByNested
        3, // ScrollFilteredByNested
        // Config change, like `SetFlushInterval`: restarts every shard's update workers, so keep
        // it rare. Half the draws disable the optimizer, so a run spends long stretches with it off.
        1, // SetOptimizer
        5, // CountByExpr
        5, // ScrollByExpr
        5, // SearchByExpr
        2, // DeleteByExpr
        6, // SearchRescore
        // Config change that rebuilds every segment of the vector in the background: rare, so
        // that segments of several configs coexist for a while rather than churn constantly.
        1, // SetQuantization
        // Read on every search, nothing to rebuild: cheap.
        2, // SetRescoringStrategy
    ];

    /// Indices kept enabled in every swarm config: without a way to insert points the run can't
    /// make progress and most ops degrade to no-ops.
    const FORCE_ON: [usize; 1] = [0]; // Upsert

    /// Indices kept disabled in every swarm config: known-broken ops (see `BASE`).
    // DeleteByFilter (3) was here for https://github.com/qdrant/qdrant/issues/9575 — re-enabled
    // once filter ops are resolved to concrete ids before the WAL append.
    const FORCE_OFF: [usize; 2] = [22, 23]; // CreateVectorName, DeleteVectorName

    /// Index of the snapshot op (`CreateSnapshot`), masked off when `disable_snapshots` is set.
    /// Must stay aligned with `NAMES`/`BASE`.
    const SNAPSHOT_OPS: [usize; 1] = [37];

    /// Index of the optimizer toggle (`SetOptimizer`), masked off when the run starts with the
    /// optimizer disabled. Must stay aligned with `NAMES`/`BASE`.
    const OPTIMIZER_OPS: [usize; 1] = [45];

    /// Draw a per-run config: each non-forced op is included with probability 0.5 (keeping its
    /// base weight); omitted ops get weight 0.
    ///
    /// With `enable_force_off`, the known-broken `FORCE_OFF` ops are promoted to forced-on instead
    /// (enabled in every config) so a run can deliberately exercise them — see the CLI flag of the
    /// same name. They never draw `random_bool` either way (forced-off or forced-on), so the
    /// rng-draw count is identical regardless of the flag and a given seed reproduces the same op
    /// stream for the non-broken ops.
    ///
    /// With `disable_snapshots`, the snapshot ops are forced to weight 0. The masking is applied
    /// *after* the draw loop so each op (snapshots included) still draws its `random_bool` — the
    /// rng-draw count is unchanged, so toggling the flag doesn't shift the other ops' swarm draws.
    ///
    /// With `disable_optimizer`, the optimizer toggle is forced to weight 0 the same way, so a run
    /// that starts with the optimizer off keeps it off.
    pub(super) fn random(
        rng: &mut impl Rng,
        enable_force_off: bool,
        disable_snapshots: bool,
        disable_optimizer: bool,
    ) -> Self {
        let mut weights = Self::BASE;
        for (i, w) in weights.iter_mut().enumerate() {
            let forced_off = Self::FORCE_OFF.contains(&i);
            let forced_on = Self::FORCE_ON.contains(&i) || (enable_force_off && forced_off);
            // Short-circuit order matters: `random_bool` is only drawn for non-forced ops, so
            // the rng-draw count stays fixed (one per swarmable op) regardless of the forced
            // sets — keeping a given seed reproducible.
            let disable =
                (forced_off && !enable_force_off) || (!forced_on && !rng.random_bool(0.5));
            if disable {
                *w = 0;
            }
        }
        if disable_snapshots {
            for i in Self::SNAPSHOT_OPS {
                weights[i] = 0;
            }
        }
        if disable_optimizer {
            for i in Self::OPTIMIZER_OPS {
                weights[i] = 0;
            }
        }
        Self { weights }
    }

    /// Names of the ops enabled (nonzero weight) in this config, for the trace `Swarm` line.
    pub(super) fn enabled_ops(&self) -> Vec<&'static str> {
        Self::NAMES
            .iter()
            .zip(self.weights)
            .filter(|(_, w)| *w > 0)
            .map(|(name, _)| *name)
            .collect()
    }

    fn distribution(&self) -> WeightedIndex<u32> {
        // FORCE_ON guarantees a nonzero total weight.
        WeightedIndex::new(self.weights).expect("swarm config has at least one enabled op")
    }
}

impl Op {
    pub(super) fn random(
        rng: &mut impl Rng,
        model: &Model,
        active: &BTreeSet<VectorNameBuf>,
        id_space: &IdSpace,
        swarm: &Swarm,
    ) -> Self {
        // The op at index N below MUST line up with `Swarm::BASE`/`Swarm::NAMES` at the same
        // index. Adding a new op? Append at the END of all three — never insert in the middle,
        // or every arm after the insertion silently fires the wrong handler.
        let workload = swarm.distribution();

        match workload.sample(rng) {
            0 => {
                let (id, vecs, payload) = random_point(rng, active, id_space);
                Op::Upsert(id, vecs, payload)
            }
            1 => Op::UpsertBatch(random_distinct_points(rng, active, 2..=5, id_space)),
            2 => Op::Delete(random_distinct_ids(rng, 1..=3, id_space)),
            3 => {
                let num = random_num(rng);
                // Half the time compose with a slice so submit-time filter resolution and
                // WAL-replayed id lists exercise Condition::Slice, not only payload match.
                let slice = rng.random_bool(0.5).then(|| {
                    let (total, index) = random_slice(rng);
                    Slice { total, index }
                });
                Op::DeleteByFilter { num, slice }
            }
            4 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::SetPayload(ids, random_payload(rng))
            }
            5 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::OverwritePayload(ids, random_payload(rng))
            }
            6 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::DeletePayload(ids, random_payload_keys(rng))
            }
            7 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::ClearPayload(ids)
            }
            8 => {
                // Randomly toggle one of the optional indices, preserving coverage of:
                // - `tag`: plain keyword index, exercised by exact match ops;
                // - `url`: prefix-enabled keyword index, exercised by prefix and substring match
                //   ops;
                // - `offers[].price` / `offers[].shop`: per-element indexes, exercised by nested
                //   ops, which take the per-element path when every field they use is indexed.
                // When the index is absent, the corresponding filters fall back to full-scan;
                // when present, the index path is exercised across segment variants.
                let (field, schema) = match rng.random_range(0..3) {
                    0 => (
                        "tag".parse().unwrap(),
                        PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
                    ),
                    1 => ("url".parse().unwrap(), url_prefix_index_schema()),
                    2 => nested::random_nested_index(rng),
                    _ => unreachable!(),
                };
                Op::CreateIndex(field, schema)
            }
            9 => {
                let field = match rng.random_range(0..3) {
                    0 => "tag".parse().unwrap(),
                    1 => "url".parse().unwrap(),
                    2 => nested::random_nested_index_field(rng),
                    _ => unreachable!(),
                };
                Op::DropIndex(field)
            }
            10 => Op::RetrieveRandom(random_distinct_ids(rng, 3..=10, id_space)),
            11 => Op::CountByNum(random_num(rng)),
            12 => {
                let vector_name = random_vector_name(rng, active);
                let query = random_query_for_name(rng, &vector_name);
                Op::Search {
                    vector_name,
                    query,
                    limit: rng.random_range(1..=10),
                    exact: rng.random_bool(0.5),
                    filter_num: rng.random_bool(0.5).then(|| random_num(rng)),
                    filter_url_prefix: rng
                        .random_bool(0.5)
                        .then(|| random_url_prefix_probe(rng).to_string()),
                }
            }
            13 => Op::UpsertConditional {
                points: random_distinct_points(rng, active, 1..=3, id_space),
                condition_num: random_num(rng),
                mode: random_update_mode(rng),
            },
            14 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                let mut points = Vec::with_capacity(ids.len());
                for id in ids {
                    points.push((id, random_partial_named_vectors(rng, active)));
                }
                let condition_num = rng.random_bool(0.5).then(|| random_num(rng));
                Op::UpdateVectors {
                    points,
                    condition_num,
                }
            }
            15 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::DeleteVectors {
                    ids,
                    names: random_vector_name_subset(rng, active),
                }
            }
            16 => Op::DeleteVectorsByFilter {
                num: random_num(rng),
                names: random_vector_name_subset(rng, active),
            },
            17 => Op::ScrollFilteredByNum(random_num(rng)),
            18 => Op::CountByTag(random_tag(rng).to_string()),
            19 => Op::ScrollFilteredByTag(random_tag(rng).to_string()),
            20 => Op::ScrollOrdered(random_direction(rng)),
            21 => {
                // Positives + negatives must both have the chosen vector populated, else the
                // engine errors (e.g. "Positive vectors should not be empty with `average`").
                let vector_name = random_vector_name(rng, active);
                let eligible: Vec<PointIdType> = model
                    .iter()
                    .filter(|(_, entry)| entry.vectors.contains_key(&vector_name))
                    .map(|(id, _)| *id)
                    .collect();
                if eligible.is_empty() {
                    return upsert_fallback(rng, active, id_space);
                }
                let n_pos = rng.random_range(1..=3).min(eligible.len());
                let positive: Vec<PointIdType> = eligible.iter().copied().sample(rng, n_pos);
                let pos_set: AHashSet<PointIdType> = positive.iter().copied().collect();
                let n_neg = rng.random_range(0..=2);
                let negative: Vec<PointIdType> = eligible
                    .iter()
                    .copied()
                    .filter(|id| !pos_set.contains(id))
                    .sample(rng, n_neg);
                Op::Recommend {
                    positive,
                    negative,
                    limit: rng.random_range(1..=5),
                    strategy: random_recommend_strategy(rng),
                    vector_name,
                }
            }
            22 => {
                // CreateVectorName: pick a candidate currently absent from the active set.
                // If all candidates are active, fall back to a regular upsert.
                let inactive: Vec<&'static super::VectorCandidate> = ALL_CANDIDATES
                    .iter()
                    .filter(|c| !active.contains(c.name))
                    .collect();
                if inactive.is_empty() {
                    return upsert_fallback(rng, active, id_space);
                }
                let pick = inactive.choose(rng).unwrap();
                let datatype = pick.datatype.map(VectorStorageDatatype::from);
                let config = match pick.kind {
                    VectorKind::Dense(dim) | VectorKind::MultiDense(dim) => {
                        VectorNameConfig::dense(DenseVectorConfig {
                            size: dim as usize,
                            distance: pick.distance,
                            multivector_config: matches!(pick.kind, VectorKind::MultiDense(_))
                                .then(MultiVectorConfig::default),
                            datatype,
                        })
                    }
                    VectorKind::Sparse => VectorNameConfig::sparse(SparseVectorConfig {
                        modifier: None,
                        datatype: None,
                    }),
                };
                Op::CreateVectorName {
                    name: pick.name.to_string(),
                    config,
                }
            }
            23 => {
                // DeleteVectorName: at least one name must remain active.
                if active.len() < 2 {
                    return upsert_fallback(rng, active, id_space);
                }
                let name = active.iter().choose(rng).unwrap().clone();
                Op::DeleteVectorName(name)
            }
            24 => {
                let Some(ids) = random_existing_ids(rng, model, 10) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::RetrieveExisting(ids)
            }
            25 => Op::SetPayloadByFilter {
                num: random_num(rng),
                payload: random_payload(rng),
            },
            26 => Op::OverwritePayloadByFilter {
                num: random_num(rng),
                payload: random_payload(rng),
            },
            27 => Op::DeletePayloadByFilter {
                num: random_num(rng),
                keys: random_payload_keys(rng),
            },
            28 => Op::ClearPayloadByFilter(random_num(rng)),
            29 => Op::Facet {
                // Always-indexed, facetable fields (`num`: Integer, `b`: Bool).
                key: ["num", "b"].choose(rng).copied().unwrap(),
                filter_num: rng.random_bool(0.5).then(|| random_num(rng)),
                filter_url_prefix: rng
                    .random_bool(0.5)
                    .then(|| random_url_prefix_probe(rng).to_string()),
            },
            30 => {
                let Some(ids) = random_existing_ids(rng, model, 3) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::SetPayloadByKey {
                    ids,
                    payload: random_payload(rng),
                    key: random_payload_key(rng),
                }
            }
            31 => {
                let Some(ids) = random_existing_ids(rng, model, 10) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::RetrieveSelective {
                    ids,
                    with_payload: random_with_payload(rng),
                    with_vector: random_with_vector(rng, active),
                }
            }
            32 => Op::ScrollPaged {
                // Small page size relative to the id pool so multi-page pagination actually happens.
                limit: rng.random_range(1..=20),
                filter: random_scroll_filter(rng, active, id_space),
            },
            33 => {
                let vector_name = random_vector_name(rng, active);
                let query = random_query_for_name(rng, &vector_name);
                Op::Query {
                    vector_name,
                    query,
                    limit: rng.random_range(1..=10),
                    exact: rng.random_bool(0.5),
                    filter_num: rng.random_bool(0.5).then(|| random_num(rng)),
                    filter_url_prefix: rng
                        .random_bool(0.5)
                        .then(|| random_url_prefix_probe(rng).to_string()),
                }
            }
            34 => {
                // 1-3 independent Nearest prefetch sources, fused by RRF or DBSF. Vector names are
                // drawn per prefetch so sources can mix metrics/kinds; an optional outer filter
                // applies on top of the fused union.
                let n_prefetch = rng.random_range(1..=3);
                let prefetches = (0..n_prefetch)
                    .map(|_| random_prefetch(rng, active))
                    .collect();
                let fusion = if rng.random_bool(0.5) {
                    FusionKind::Rrf
                } else {
                    FusionKind::Dbsf
                };
                Op::QueryFusion {
                    prefetches,
                    fusion,
                    limit: rng.random_range(1..=10),
                    filter_num: rng.random_bool(0.5).then(|| random_num(rng)),
                    filter_url_prefix: rng
                        .random_bool(0.5)
                        .then(|| random_url_prefix_probe(rng).to_string()),
                }
            }
            35 => Op::CountByUrlPrefix(random_url_prefix_probe(rng).to_string()),
            36 => Op::ScrollFilteredByUrlPrefix(random_url_prefix_probe(rng).to_string()),
            37 => Op::CreateSnapshot,
            38 => {
                let (total, index) = random_slice(rng);
                Op::CountBySlice { total, index }
            }
            39 => Op::SetFlushInterval(random_flush_interval_sec(rng)),
            40 => {
                let (k1, b) = random_bm25_params(rng);
                Op::QueryText {
                    text: random_text_query(rng),
                    top_k: rng.random_range(1..=10),
                    k1,
                    b,
                    // Half the time a limit above the id pool, so every match comes back and the
                    // exact-size check applies; otherwise a small one, so the top-k cut is exercised.
                    limit: if rng.random_bool(0.5) {
                        rng.random_range(1..=20)
                    } else {
                        QUERY_TEXT_ALL
                    },
                    filter_num: rng.random_bool(0.5).then(|| random_num(rng)),
                    filter_url_prefix: rng
                        .random_bool(0.5)
                        .then(|| random_url_prefix_probe(rng).to_string()),
                }
            }
            41 => Op::CountByUrlSubstring(random_url_substring_probe(rng).to_string()),
            42 => Op::ScrollFilteredByUrlSubstring(random_url_substring_probe(rng).to_string()),
            43 => Op::CountByNested(NestedFilter::random(rng)),
            44 => Op::ScrollFilteredByNested(NestedFilter::random(rng)),
            45 => Op::SetOptimizer(if rng.random_bool(0.5) {
                OptimizerState::Enabled
            } else {
                OptimizerState::Disabled
            }),
            46 => Op::CountByExpr(FilterExpr::random(rng)),
            47 => Op::ScrollByExpr(FilterExpr::random(rng)),
            48 => {
                let vector_name = random_vector_name(rng, active);
                let query = random_query_for_name(rng, &vector_name);
                Op::SearchByExpr {
                    vector_name,
                    query,
                    limit: rng.random_range(1..=10),
                    exact: rng.random_bool(0.5),
                    expr: FilterExpr::random(rng),
                }
            }
            49 => Op::DeleteByExpr(FilterExpr::random(rng)),
            50 => {
                let names = score_checkable_names(active);
                if names.is_empty() {
                    return upsert_fallback(rng, active, id_space);
                }
                let count = rng.random_range(1..=3);
                let requests = (0..count)
                    .map(|_| {
                        let vector_name = (*names.choose(rng).unwrap()).clone();
                        random_rescore_request(rng, vector_name)
                    })
                    .collect();
                let api = if rng.random_bool(0.5) {
                    RescoreApi::SearchBatch
                } else {
                    RescoreApi::Query
                };
                Op::SearchRescore { requests, api }
            }
            51 => {
                let targets: Vec<_> = active
                    .iter()
                    .filter(|name| is_quantization_target(name))
                    .collect();
                let Some(name) = targets.choose(rng) else {
                    return upsert_fallback(rng, active, id_space);
                };
                Op::SetQuantization {
                    name: (*name).clone(),
                    kind: *QUANTIZATION_CHOICES.choose(rng).unwrap(),
                }
            }
            52 => Op::SetRescoringStrategy(*RESCORING_STRATEGIES.choose(rng).unwrap()),
            n => panic!("unexpected op index {n}"),
        }
    }

    /// Variant name only, no payload — suitable for the progress bar message
    /// (the full `{:?}` is hundreds of characters per op).
    pub(super) fn kind(&self) -> &'static str {
        match self {
            Op::Upsert(..) => "Upsert",
            Op::UpsertBatch(_) => "UpsertBatch",
            Op::Delete(_) => "Delete",
            Op::DeleteByFilter { .. } => "DeleteByFilter",
            Op::SetPayload(..) => "SetPayload",
            Op::OverwritePayload(..) => "OverwritePayload",
            Op::DeletePayload(..) => "DeletePayload",
            Op::ClearPayload(_) => "ClearPayload",
            Op::CreateIndex(..) => "CreateIndex",
            Op::DropIndex(_) => "DropIndex",
            Op::RetrieveRandom(_) => "RetrieveRandom",
            Op::RetrieveExisting(_) => "RetrieveExisting",
            Op::CountByNum(_) => "CountByNum",
            Op::CountBySlice { .. } => "CountBySlice",
            Op::Search { .. } => "Search",
            Op::Query { .. } => "Query",
            Op::UpsertConditional { .. } => "UpsertConditional",
            Op::UpdateVectors { .. } => "UpdateVectors",
            Op::DeleteVectors { .. } => "DeleteVectors",
            Op::DeleteVectorsByFilter { .. } => "DeleteVectorsByFilter",
            Op::ScrollFilteredByNum(_) => "ScrollFilteredByNum",
            Op::CountByTag(_) => "CountByTag",
            Op::CountByUrlPrefix(_) => "CountByUrlPrefix",
            Op::ScrollFilteredByTag(_) => "ScrollFilteredByTag",
            Op::ScrollFilteredByUrlPrefix(_) => "ScrollFilteredByUrlPrefix",
            Op::ScrollOrdered(_) => "ScrollOrdered",
            Op::Recommend { .. } => "Recommend",
            Op::CreateVectorName { .. } => "CreateVectorName",
            Op::DeleteVectorName(_) => "DeleteVectorName",
            Op::SetPayloadByFilter { .. } => "SetPayloadByFilter",
            Op::OverwritePayloadByFilter { .. } => "OverwritePayloadByFilter",
            Op::DeletePayloadByFilter { .. } => "DeletePayloadByFilter",
            Op::ClearPayloadByFilter(_) => "ClearPayloadByFilter",
            Op::Facet { .. } => "Facet",
            Op::SetPayloadByKey { .. } => "SetPayloadByKey",
            Op::RetrieveSelective { .. } => "RetrieveSelective",
            Op::ScrollPaged { .. } => "ScrollPaged",
            Op::QueryFusion { .. } => "QueryFusion",
            Op::CreateSnapshot => "CreateSnapshot",
            Op::SetFlushInterval(_) => "SetFlushInterval",
            Op::QueryText { .. } => "QueryText",
            Op::CountByUrlSubstring(_) => "CountByUrlSubstring",
            Op::ScrollFilteredByUrlSubstring(_) => "ScrollFilteredByUrlSubstring",
            Op::CountByNested(_) => "CountByNested",
            Op::ScrollFilteredByNested(_) => "ScrollFilteredByNested",
            Op::SetOptimizer(_) => "SetOptimizer",
            Op::CountByExpr(_) => "CountByExpr",
            Op::ScrollByExpr(_) => "ScrollByExpr",
            Op::SearchByExpr { .. } => "SearchByExpr",
            Op::DeleteByExpr(_) => "DeleteByExpr",
            Op::SearchRescore { .. } => "SearchRescore",
            Op::SetQuantization { .. } => "SetQuantization",
            Op::SetRescoringStrategy(_) => "SetRescoringStrategy",
        }
    }
}

/// A nearest request over `vector_name` with random quantization search params: rescoring left
/// to the config, forced or turned off; `oversampling` unset, 1 or above; quantization
/// sometimes ignored. An offset sometimes, so the shard rescores `limit + offset`.
fn random_rescore_request(rng: &mut impl Rng, vector_name: VectorNameBuf) -> RescoreRequest {
    let query = random_query_for_name(rng, &vector_name);
    let rescore = match rng.random_range(0..3) {
        0 => None,
        1 => Some(true),
        _ => Some(false),
    };
    let oversampling = match rng.random_range(0..3) {
        0 => None,
        1 => Some(1.0),
        _ => Some(rng.random_range(1.5..=4.0)),
    };
    RescoreRequest {
        vector_name,
        query,
        limit: rng.random_range(1..=10),
        offset: if rng.random_bool(0.3) {
            rng.random_range(1..=3)
        } else {
            0
        },
        filter_num: rng.random_bool(0.3).then(|| random_num(rng)),
        quantization: QuantizationSearchParams {
            ignore: rng.random_bool(0.1),
            rescore,
            oversampling,
        },
        with_payload: rng.random_bool(0.5),
        with_vector: rng.random_bool(0.5),
    }
}

// ───── shared filter constructors + predicates ─────────────────────────────

fn url_prefix_index_schema() -> PayloadFieldSchema {
    PayloadFieldSchema::FieldParams(PayloadSchemaParams::Keyword(KeywordIndexParams {
        r#type: KeywordIndexType::Keyword,
        prefix: Some(true),
        ..Default::default()
    }))
}

pub(super) fn match_url_prefix_filter(prefix: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "url".parse().unwrap(),
        Match::new_prefix(prefix),
    )))
}

/// Optional combined filter for read ops that may restrict by `num` and/or `url` prefix.
pub(super) fn optional_read_filter(
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) -> Option<Filter> {
    Filter::merge_opts(
        filter_num.map(match_num_filter),
        filter_url_prefix.map(match_url_prefix_filter),
    )
}

pub(super) fn match_num_filter(num: i64) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "num".parse().unwrap(),
        Match::from(num),
    )))
}

pub(super) fn match_tag_filter(tag: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "tag".parse().unwrap(),
        Match::from(tag.to_string()),
    )))
}

pub(super) fn match_has_id_filter(ids: &[PointIdType]) -> Filter {
    Filter::new_must(Condition::HasId(
        ids.iter().copied().collect::<HasIdCondition>(),
    ))
}

pub(super) fn match_has_vector_filter(name: &str) -> Filter {
    Filter::new_must(Condition::HasVector(HasVectorCondition::from(
        name.to_string(),
    )))
}

pub(super) fn match_slice_filter(total: NonZeroU32, index: u32) -> Filter {
    Filter::new_must(Condition::Slice(SliceCondition {
        slice: Slice { total, index },
    }))
}

/// Indexed `num` ∧ id-space `slice` — `num` can be a primary clause; `slice` is per-candidate.
pub(super) fn match_num_and_slice_filter(num: i64, total: NonZeroU32, index: u32) -> Filter {
    match_num_filter(num).merge(&match_slice_filter(total, index))
}

pub(super) fn is_empty_filter(key: &str) -> Filter {
    Filter::new_must(Condition::IsEmpty(IsEmptyCondition {
        is_empty: PayloadField {
            key: key.parse().unwrap(),
        },
    }))
}

pub(super) fn is_null_filter(key: &str) -> Filter {
    Filter::new_must(Condition::IsNull(IsNullCondition {
        is_null: PayloadField {
            key: key.parse().unwrap(),
        },
    }))
}

/// Model of `is_empty` on a top-level key: missing, `null` and `[]` are empty. Any other value is
/// not, including `[null]` and `{}`.
pub(super) fn is_empty_matches(payload: &Payload, key: &str) -> bool {
    match payload.0.get(key) {
        None | Some(Value::Null) => true,
        Some(Value::Array(values)) => values.is_empty(),
        Some(Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_)) => false,
    }
}

/// Model of `is_null` on a top-level key: `null`, or an array holding a `null`. A missing key is
/// not null.
pub(super) fn is_null_matches(payload: &Payload, key: &str) -> bool {
    match payload.0.get(key) {
        Some(Value::Null) => true,
        Some(Value::Array(values)) => values.iter().any(Value::is_null),
        None | Some(Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_)) => {
            false
        }
    }
}

pub(super) fn num_matches(payload: &Payload, target: i64) -> bool {
    payload
        .0
        .get("num")
        .and_then(|v| v.as_i64())
        .is_some_and(|n| n == target)
}

pub(super) fn tag_matches(payload: &Payload, target: &str) -> bool {
    payload
        .0
        .get("tag")
        .and_then(|v| v.as_str())
        .is_some_and(|t| t == target)
}

pub(super) fn url_prefix_matches(payload: &Payload, prefix: &str) -> bool {
    payload
        .0
        .get("url")
        .and_then(|v| v.as_str())
        .is_some_and(|url| url.starts_with(prefix))
}

/// A filter for the count and scroll verifiers: the engine filter and the model predicate it must
/// agree with.
pub(super) trait ModelFilter: std::fmt::Debug {
    fn filter(&self) -> Filter;
    fn matches(&self, payload: &Payload) -> bool;
}

/// A string match on `url`.
#[derive(Debug, Clone, Copy)]
pub(super) enum UrlMatch<'a> {
    Prefix(&'a str),
    Substring(&'a str),
}

impl ModelFilter for UrlMatch<'_> {
    fn filter(&self) -> Filter {
        match *self {
            UrlMatch::Prefix(prefix) => match_url_prefix_filter(prefix),
            UrlMatch::Substring(substring) => Filter::new_must(Condition::Field(
                FieldCondition::new_match("url".parse().unwrap(), Match::new_substring(substring)),
            )),
        }
    }

    fn matches(&self, payload: &Payload) -> bool {
        match *self {
            UrlMatch::Prefix(prefix) => url_prefix_matches(payload, prefix),
            UrlMatch::Substring(substring) => payload
                .0
                .get("url")
                .and_then(|v| v.as_str())
                .is_some_and(|url| url.contains(substring)),
        }
    }
}

pub(super) fn passes_read_filters(
    payload: &Payload,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) -> bool {
    filter_num.is_none_or(|n| num_matches(payload, n))
        && filter_url_prefix.is_none_or(|p| url_prefix_matches(payload, p))
}

pub(super) fn has_num(payload: &Payload) -> bool {
    payload.0.get("num").and_then(|v| v.as_i64()).is_some()
}

/// Build a new `ModelEntry` from a fresh upsert.
pub(super) fn model_entry_from(vecs: &NamedVectors, payload: &Payload) -> ModelEntry {
    ModelEntry {
        vectors: vecs
            .iter()
            .map(|(name, value)| (name.clone(), model_vector(name, value)))
            .collect(),
        payload: payload.clone(),
    }
}

/// Predicted engine read-back for `value` stored under `name`. Dense and multi-dense
/// vectors first go through the distance metric's ingestion preprocessing (Cosine
/// normalizes, Dot is an identity — see `metric_preprocess`); vectors with a lossy
/// storage datatype must then record the storage round-trip instead of the
/// preprocessed value:
///
/// - Turbo4 (dense only) stores 4-bit quantized codes and returns the dequantized
///   vector. The round-trip is deterministic (fixed rotation seeds), shared across
///   segments and reloads, but not idempotent (re-quantizing a read-back shifts the
///   stored norm), so canonicalizing at generation time would not converge. The engine
///   still receives the original vector.
/// - Float16 rounds each component through f16; Uint8 truncates with `x as u8`. Both are
///   deterministic and idempotent (re-storing a read-back is a no-op), so the model's
///   prediction stays exact even across copy-on-write point moves. The prediction goes
///   through the engine's own `PrimitiveVectorElement` impls (like Turbo4 reuses
///   `turbo_storage_roundtrip`) so it tracks the engine by construction. Multi-dense
///   storage converts the flattened matrix component-wise (see `from_float_multivector`),
///   so per-row round-trips predict it exactly.
pub(super) fn model_vector(name: &str, value: &VectorValue) -> VectorValue {
    let candidate = candidate_of(name);
    match (candidate.kind, value) {
        (VectorKind::Dense(_), VectorValue::Dense(v)) => {
            let stored = metric_preprocess(candidate, v);
            match candidate.datatype {
                Some(
                    datatype @ (Datatype::Turbo1
                    | Datatype::Turbo2
                    | Datatype::Turbo4
                    | Datatype::Turbo8
                    | Datatype::Turbo16),
                ) => VectorValue::Dense(turbo_storage_roundtrip(
                    &stored,
                    candidate.distance,
                    tq_bits(datatype.into()),
                )),
                datatype => match scalar_storage_roundtrip(datatype) {
                    Some(roundtrip) => VectorValue::Dense(roundtrip(&stored)),
                    None => VectorValue::Dense(stored),
                },
            }
        }
        // Turbo4 multi-dense is rejected at startup (`assert_candidates_predictable`),
        // so `scalar_storage_roundtrip`'s panic arm is unreachable here.
        (VectorKind::MultiDense(_), VectorValue::MultiDense(rows)) => {
            let roundtrip = scalar_storage_roundtrip(candidate.datatype);
            VectorValue::MultiDense(
                rows.iter()
                    .map(|row| {
                        let stored = metric_preprocess(candidate, row);
                        match roundtrip {
                            Some(roundtrip) => roundtrip(&stored),
                            None => stored,
                        }
                    })
                    .collect(),
            )
        }
        (VectorKind::Sparse, VectorValue::Sparse(_)) => value.clone(),
        (kind, value) => {
            panic!("model_vector: value/kind mismatch for `{name}` ({kind:?}): {value:?}")
        }
    }
}

/// The engine's ingestion-time metric preprocessing for one dense vector (or one
/// multi-dense row): Cosine normalizes, everything else is an identity. Mirrors
/// `NamedVectors::preprocess_dense_vector`'s per-datatype dispatch — the byte metric's
/// Cosine preprocess is an identity, so Uint8 vectors are stored un-normalized — and
/// goes through the engine's own `Distance::preprocess_vector` (same SIMD dispatch
/// included) so the prediction tracks the engine by construction. Stored vectors are
/// preprocessed exactly once: optimizer rebuilds and copy-on-write moves transfer the
/// stored form as raw bytes (see `SegmentEntry::upsert_moved_point`), so read-backs are
/// never re-normalized and the prediction stays exact across moves.
fn metric_preprocess(candidate: &VectorCandidate, v: &[f32]) -> Vec<f32> {
    let v = v.to_vec();
    match candidate.datatype {
        None
        | Some(
            Datatype::Float32
            | Datatype::Turbo1
            | Datatype::Turbo2
            | Datatype::Turbo4
            | Datatype::Turbo8
            | Datatype::Turbo16,
        ) => candidate.distance.preprocess_vector::<VectorElementType>(v),
        Some(Datatype::Float16) => candidate
            .distance
            .preprocess_vector::<VectorElementTypeHalf>(v),
        Some(Datatype::Uint8) => candidate
            .distance
            .preprocess_vector::<VectorElementTypeByte>(v),
    }
}

/// Per-slice storage round-trip for the scalar datatypes: `Some` for the lossy
/// Float16/Uint8 conversions, `None` where storage is exact (explicit Float32 or
/// unset). Turbo4 is whole-vector quantization, not a per-component conversion;
/// callers handle it separately.
type SliceRoundtrip = fn(&[f32]) -> Vec<f32>;

fn scalar_storage_roundtrip(datatype: Option<Datatype>) -> Option<SliceRoundtrip> {
    match datatype {
        Some(Datatype::Float16) => Some(primitive_storage_roundtrip::<VectorElementTypeHalf>),
        Some(Datatype::Uint8) => Some(primitive_storage_roundtrip::<VectorElementTypeByte>),
        Some(Datatype::Float32) | None => None,
        Some(
            Datatype::Turbo1
            | Datatype::Turbo2
            | Datatype::Turbo4
            | Datatype::Turbo8
            | Datatype::Turbo16,
        ) => {
            panic!("TurboQuant datatypes have no per-component scalar round-trip")
        }
    }
}

/// f32 -> storage element -> f32 through the engine's own conversion impls
/// (`lib/segment/src/data_types/primitive.rs`).
fn primitive_storage_roundtrip<T: PrimitiveVectorElement>(v: &[f32]) -> Vec<f32> {
    let stored = T::slice_from_float_cow(Cow::Borrowed(v));
    T::slice_to_float_cow(stored).into_owned()
}

/// Compare a returned dense vector against the model's prediction for `name`.
/// Exact for all names except Turbo4 (including the lossy-but-idempotent Float16
/// and Uint8 datatypes). Turbo4 read-backs are compared with a tiny
/// relative tolerance: a copy-on-write point move re-quantizes the dequantized
/// read-back, and although the codes and the centroid norm are reproduced, the
/// re-measured stored norm passes through two f64 rotation round-trips and can
/// land a few ulps off, uniformly rescaling the read-back at ulp scale. The
/// budget of 16 ulps (relative) absorbs that wobble even accumulated across
/// repeated moves, while real divergences (wrong codes, stale vector, a bad
/// norm divisor) are orders of magnitude larger. Purely relative on purpose:
/// an absolute floor would accept sign flips of near-zero components.
pub(super) fn dense_matches(name: &str, actual: &[f32], expected: &[f32]) -> bool {
    if actual.len() != expected.len() {
        return false;
    }
    match candidate_of(name).datatype {
        Some(
            Datatype::Turbo1
            | Datatype::Turbo2
            | Datatype::Turbo4
            | Datatype::Turbo8
            | Datatype::Turbo16,
        ) => actual.iter().zip(expected).all(|(&a, &e)| {
            let tol = 16.0 * f32::EPSILON * f32::max(a.abs(), e.abs());
            (a - e).abs() <= tol
        }),
        // Float16 / Uint8 read-backs are exact: `model_vector` records the storage
        // round-trip, and re-storing a read-back reproduces it bit-for-bit.
        Some(Datatype::Float16 | Datatype::Uint8 | Datatype::Float32) | None => actual == expected,
    }
}

/// Human-readable breakdown of a dense mismatch for panic messages: per-component
/// deltas plus a uniform-scale probe. A uniform engine/model ratio across all
/// components is the signature of a re-quantization rescale (e.g. the Turbo4
/// copy-on-write degradation, where read-backs come back scaled by `cn/sqrt(d)`),
/// as opposed to per-component noise or a stale/wrong vector.
pub(super) fn dense_diff(actual: &[f32], expected: &[f32]) -> String {
    if actual.len() != expected.len() {
        return format!(
            "length mismatch: engine {} vs model {}",
            actual.len(),
            expected.len(),
        );
    }
    let diffs: Vec<f32> = actual.iter().zip(expected).map(|(&a, &e)| a - e).collect();
    let max_abs_diff = diffs.iter().fold(0.0f32, |m, d| m.max(d.abs()));
    let ratios: Vec<f32> = actual
        .iter()
        .zip(expected)
        .map(|(&a, &e)| if e.abs() > 1e-12 { a / e } else { f32::NAN })
        .collect();
    // Judge uniformity on the finite ratios only: a near-zero expected component
    // yields a NaN ratio, and a genuinely uniform rescale should still be labeled
    // as such when one component sits at zero.
    let finite: Vec<f32> = ratios.iter().copied().filter(|r| r.is_finite()).collect();
    let uniform = !finite.is_empty() && finite.iter().all(|r| (r - finite[0]).abs() < 1e-5);
    let scale_note = if uniform {
        format!(
            "UNIFORM engine/model scale {:.6} (single rescale)",
            finite[0]
        )
    } else {
        "non-uniform ratios (per-component divergence)".to_string()
    };
    format!("max_abs_diff={max_abs_diff:e}; diffs={diffs:?}; ratios={ratios:?}; {scale_note}")
}

/// Sort sparse indices ascending and drop entries with zero value (mirrors the engine's
/// canonicalization on read — see `lib/sparse/src/common/sparse_vector.rs`).
pub(super) fn canonical_sparse(sv: &SparseVector) -> SparseVector {
    let mut pairs: Vec<(u32, f32)> = sv
        .indices
        .iter()
        .zip(sv.values.iter())
        .filter(|(_, v)| **v != 0.0)
        .map(|(i, v)| (*i, *v))
        .collect();
    pairs.sort_by_key(|&(i, _)| i);
    SparseVector {
        indices: pairs.iter().map(|(i, _)| *i).collect(),
        values: pairs.iter().map(|(_, v)| *v).collect(),
    }
}
