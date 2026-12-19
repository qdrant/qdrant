use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::types::{PointOffsetType, ScoredPointOffset};
use fnv::FnvBuildHasher;
use indexmap::IndexSet;

use super::payload_field_index::PayloadFieldIndexRead;
use crate::common::operation_error::OperationResult;
use crate::data_types::query_context::{TextFieldStats, TextQueryContext};
use crate::index::field_index::facet_index::FacetIndex;
use crate::index::field_index::full_text_index::{Bm25Accept, Bm25Params};
use crate::index::field_index::nested_index::ElementConditionChecker;
use crate::index::field_index::numeric_index::NumericFieldIndexRead;
use crate::index::query_optimization::rescore_formula::value_retriever::VariableRetrieverFn;
use crate::json_path::JsonPath;
use crate::telemetry::PayloadIndexTelemetry;
use crate::types::{FieldCondition, IntPayloadType, UuidIntType};

/// Kind of exact-match value domain carried by a pure `FieldCondition`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExactMatchKind {
    Strings,
    Integers,
    Bools,
}

/// Whether an exact-match field index guarantees at most one value per indexed point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueMultiplicity {
    SingleValued,
    PotentiallyMultiValued,
}

/// Metadata describing an index that can serve exact-match cardinality reasoning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactMatchIndex {
    Keyword { multiplicity: ValueMultiplicity },
    Integer { multiplicity: ValueMultiplicity },
    Uuid { multiplicity: ValueMultiplicity },
    Bool { multiplicity: ValueMultiplicity },
}

impl ExactMatchIndex {
    #[must_use]
    pub const fn multiplicity(self) -> ValueMultiplicity {
        match self {
            ExactMatchIndex::Keyword { multiplicity }
            | ExactMatchIndex::Integer { multiplicity }
            | ExactMatchIndex::Uuid { multiplicity }
            | ExactMatchIndex::Bool { multiplicity } => multiplicity,
        }
    }

    #[must_use]
    pub const fn is_single_valued(self) -> bool {
        match self.multiplicity() {
            ValueMultiplicity::SingleValued => true,
            ValueMultiplicity::PotentiallyMultiValued => false,
        }
    }
}

/// Set of boolean values (`{false}`, `{true}`, both, or empty).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BoolSet {
    Empty,
    FalseOnly,
    TrueOnly,
    Both,
}

impl BoolSet {
    #[must_use]
    pub const fn from_value(value: bool) -> Self {
        if value {
            BoolSet::TrueOnly
        } else {
            BoolSet::FalseOnly
        }
    }

    #[must_use]
    pub const fn from_flags(has_false: bool, has_true: bool) -> Self {
        match (has_false, has_true) {
            (false, false) => BoolSet::Empty,
            (true, false) => BoolSet::FalseOnly,
            (false, true) => BoolSet::TrueOnly,
            (true, true) => BoolSet::Both,
        }
    }

    #[must_use]
    pub const fn is_empty(self) -> bool {
        match self {
            BoolSet::Empty => true,
            BoolSet::FalseOnly | BoolSet::TrueOnly | BoolSet::Both => false,
        }
    }

    #[must_use]
    pub const fn has_false(self) -> bool {
        match self {
            BoolSet::FalseOnly | BoolSet::Both => true,
            BoolSet::Empty | BoolSet::TrueOnly => false,
        }
    }

    #[must_use]
    pub const fn has_true(self) -> bool {
        match self {
            BoolSet::TrueOnly | BoolSet::Both => true,
            BoolSet::Empty | BoolSet::FalseOnly => false,
        }
    }

    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self::from_flags(
            self.has_false() || other.has_false(),
            self.has_true() || other.has_true(),
        )
    }

    #[must_use]
    pub const fn intersection(self, other: Self) -> Self {
        Self::from_flags(
            self.has_false() && other.has_false(),
            self.has_true() && other.has_true(),
        )
    }

    #[must_use]
    pub const fn difference(self, other: Self) -> Self {
        Self::from_flags(
            self.has_false() && !other.has_false(),
            self.has_true() && !other.has_true(),
        )
    }

    #[must_use]
    pub const fn is_subset_of(self, other: Self) -> bool {
        (!self.has_false() || other.has_false()) && (!self.has_true() || other.has_true())
    }
}

/// Canonicalized set of exact-match values matching an [`ExactMatchIndex`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactMatchValues {
    Strings(IndexSet<String, FnvBuildHasher>),
    Integers(IndexSet<IntPayloadType, FnvBuildHasher>),
    Uuids(IndexSet<UuidIntType, FnvBuildHasher>),
    Bools(BoolSet),
}

/// Read-only access surface of [`FieldIndex`](super::FieldIndex).
///
/// Extends [`PayloadFieldIndexRead`] with enum-level operations that
/// don't belong to any single typed-index variant: telemetry,
/// per-point value access, an index-aware condition check, value
/// retrieval, and downcasts to specific index views (`as_numeric`,
/// `as_facet_index`). The five overlapping read methods
/// (`count_indexed_points`, `filter`, `estimate_cardinality`,
/// `for_each_payload_block`, `condition_checker`) come from the
/// [`PayloadFieldIndexRead`] supertrait directly — no `&dyn`
/// indirection.
///
/// Lifecycle methods (`wipe`, `flusher`, `files`, …) and per-point
/// write methods (`add_point`, `remove_point`) stay inherent on
/// `FieldIndex`.
///
/// Helpers that destructure `FieldIndex` to reach a variant-specific
/// predicate on the underlying typed index keep taking `&FieldIndex`
/// directly — this trait only captures the uniform surface.
///
/// [`StructPayloadIndexReadView`]: crate::index::struct_payload_index::StructPayloadIndexReadView
pub trait FieldIndexRead: PayloadFieldIndexRead {
    /// Per-index telemetry snapshot.
    ///
    /// Fallible for the same reason as
    /// [`count_indexed_points`](PayloadFieldIndexRead::count_indexed_points):
    /// the read-only bool index derives its point counts from bitmaps it
    /// materializes on demand.
    fn get_telemetry_data(&self) -> OperationResult<PayloadIndexTelemetry>;

    /// Whether the index was opened with [`Memory::Cold`] placement: its data is left
    /// on disk and paged in on demand, so per-point checks can be disk reads.
    /// `Cached` / `Pinned` and appendable indexes serve checks from RAM.
    ///
    /// [`Memory::Cold`]: crate::types::Memory::Cold
    fn is_cold(&self) -> bool;

    /// Number of values for `point_id`.
    fn values_count(&self, point_id: PointOffsetType) -> OperationResult<usize>;

    /// True if `point_id` has zero values in this index.
    fn values_is_empty(&self, point_id: PointOffsetType) -> OperationResult<bool>;

    /// Build a closure that extracts this index's values for a given
    /// point as a [`MultiValue<Value>`](crate::common::utils::MultiValue).
    ///
    /// Returns `None` when this index can't serve point-level value
    /// retrieval — `FullTextIndex` (callers fall back to payload) and
    /// `NullIndex` (no underlying values to return).
    ///
    /// Used by rescore-formula value lookup; mirrors the shape of
    /// [`PayloadFieldIndexRead::condition_checker`] (build a closure
    /// once, invoke per point).
    ///
    /// `queried_points` is not a filter: it is the complete set of points the
    /// returned closure will be called with. An index on cold storage (currently
    /// only a cold on-disk map index) reads the values of all `queried_points`
    /// here, in one batched read, so that each call is an in-memory lookup
    /// instead of a storage round trip. Other indexes ignore `queried_points`
    /// and read each point when it is asked for.
    ///
    /// Calling the closure with a point outside `queried_points` is a bug: a
    /// cold map index panics on it.
    fn value_retriever<'a, 'q>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<Option<VariableRetrieverFn<'q>>>
    where
        'a: 'q;

    /// Borrowed numeric view, if this index is numeric.
    ///
    /// The concrete numeric-index type is opaque per implementation —
    /// this matches the shape of [`PayloadIndexRead::numeric_index_for`].
    ///
    /// [`PayloadIndexRead::numeric_index_for`]: crate::index::PayloadIndexRead::numeric_index_for
    fn as_numeric(&self) -> Option<impl NumericFieldIndexRead + '_>;

    /// Add this index's text statistics to `stats`, counting only the
    /// `corpus` points when given, and report whether it is a text index at
    /// all.
    fn fill_text_statistics(
        &self,
        stats: &mut TextFieldStats,
        corpus: Option<&[PointOffsetType]>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<bool>;

    /// Score `terms` by BM25 against this index and return the `limit` best
    /// documents, or `None` when it is not a text index. See
    /// [`score_bm25`](crate::index::field_index::full_text_index::full_text_index_read::score_bm25).
    fn score_bm25(
        &self,
        terms: &[String],
        context: &TextQueryContext<'_>,
        params: Bm25Params,
        accept: &Bm25Accept<'_, '_>,
        limit: usize,
    ) -> OperationResult<Option<Vec<ScoredPointOffset>>>;

    /// Borrowed facet view, if this index supports faceting.
    ///
    /// The concrete facet-index type is opaque per implementation —
    /// this matches the shape of [`PayloadIndexRead::facet_index_for`].
    ///
    /// [`PayloadIndexRead::facet_index_for`]: crate::index::PayloadIndexRead::facet_index_for
    fn as_facet_index(&self) -> Option<impl FacetIndex + '_>;

    /// Checker of `condition` over the elements of the `array_key` array, if this is a
    /// per-element index of it that can serve the condition.
    ///
    /// The condition key is the full path of the field, e.g. `offers[].price`.
    fn element_condition_checker<'a>(
        &'a self,
        array_key: &JsonPath,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ElementConditionChecker<'a>>>;

    /// Metadata for exact-match cardinality estimation of `kind`, if this index serves it.
    ///
    /// Nested element-level indexes always return `Ok(None)` because element-level
    /// multiplicity does not match point-level multiplicity.
    fn exact_match_index(&self, kind: ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>;

    /// Sums posting counts for `values` if this index matches `values` and is single-valued.
    ///
    /// Returns `Ok(None)` for mismatched value types, potentially multi-valued indexes,
    /// empty indexes, and nested element-level indexes.
    fn single_valued_exact_match_sum(
        &self,
        values: &ExactMatchValues,
    ) -> OperationResult<Option<usize>>;
}
