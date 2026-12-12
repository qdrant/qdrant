mod reexports_from_qdrant_crates {
    #[cfg(feature = "serverless")]
    pub use common::ambient::hw::{HardwareData, HwMetric, HwSharedDrain};
    pub use common::budget::ResourceBudget;
    pub use segment::common::operation_error::{OperationError, OperationResult};
    pub use segment::data_types::facets::{FacetHit, FacetResponse, FacetValue, FacetValueHit};
    pub use segment::data_types::fully_qualified_point::FullyQualifiedPoint;
    pub use segment::data_types::index::{
        BoolIndexParams, DatetimeIndexParams, DisabledStemmerParams, FloatIndexParams,
        GeoIndexParams, IntegerIndexParams, KeywordIndexParams, Language, NoStemmer, Snowball,
        SnowballLanguage, SnowballParams, StemmingAlgorithm, StopwordsInterface, StopwordsSet,
        TextIndexParams, TextScoringParams, TextScoringType, TokenizerType, UuidIndexParams,
    };
    pub use segment::data_types::load_profile::LoadProfile;
    pub use segment::data_types::modifier::Modifier;
    pub use segment::data_types::order_by::{
        Direction, OrderBy, OrderByInterface, OrderValue, StartFrom,
    };
    pub use segment::data_types::vectors::{
        DEFAULT_VECTOR_NAME, NamedQuery, TypedMultiDenseVector,
    };
    pub use segment::data_types::with_prefetch_scores::WithPrefetchScores;
    pub use segment::index::payload_config::{PAYLOAD_INDEX_CONFIG_FILE, PayloadConfig};
    pub use segment::index::query_optimization::rescore_formula::parsed_formula::DecayKind;
    pub use segment::json_path::JsonPath;
    pub use segment::segment::SEGMENT_STATE_FILE;
    pub use segment::segment_constructor::get_payload_index_path;
    pub use segment::types::{
        AcornSearchParams, AnyVariants, BinaryQuantizationConfig, BinaryQuantizationEncoding,
        BinaryQuantizationQueryEncoding, CompressionRatio, Condition, DateTimeWrapper, Distance,
        ExtendedPointId as PointId, FieldCondition, Filter, GeoBoundingBox, GeoLineString,
        GeoPoint, GeoPolygon, GeoRadius, HasIdCondition, HasVectorCondition,
        HnswConfig as HnswIndexConfig, IdfCorpusParams, IdfParams, IdfScope, IndexingAlgorithm,
        IndexingEffort, IsEmptyCondition, IsNullCondition, Match, MatchAny, MatchExcept,
        MatchPhrase, MatchPrefix, MatchSubstring, MatchText, MatchTextAny, MatchValue, Memory,
        MinShould, MultiVectorComparator, MultiVectorConfig, Nested, NestedCondition, Payload,
        PayloadFieldSchema, PayloadIndexInfo, PayloadSchemaParams, PayloadSchemaType,
        PayloadSelector, PayloadSelectorExclude, PayloadSelectorInclude, PrefetchResult,
        PrefetchResults, ProductQuantizationConfig, QuantizationConfig, QuantizationSearchParams,
        Range, RangeInterface, ScalarQuantizationConfig, ScalarType, ScoredPoint, SearchParams,
        SegmentConfig, SegmentState, Slice, SliceCondition, SparseVectorDataConfig, ValueVariants,
        ValuesCount, VectorDataConfig, VectorStorageDatatype, WithPayloadInterface, WithVector,
    };
    pub use segment::vector_storage::query::{
        ContextPair, ContextQuery, DiscoverQuery, FeedbackItem,
        NaiveFeedbackCoefficients as NaiveFeedbackStrategy,
        NaiveFeedbackQuery as FeedbackNaiveQuery, RecoQuery as RecommendQuery,
        avg_vector_for_recommendation,
    };
    pub use shard::operations::payload_ops::{DeletePayloadOp, PayloadOps, SetPayloadOp};
    pub use shard::operations::point_ops::{
        ConditionalInsertOperationInternal as ConditionalInsertOperation, PointIdsList,
        PointInsertOperationsInternal as PointInsertOperations, PointOperations,
        PointSyncOperation, UpdateMode,
    };
    pub use shard::operations::vector_name_ops::{
        CreateVectorName, DeleteVectorName, DenseVectorConfig, SparseVectorConfig,
        VectorNameConfig, VectorNameOperations,
    };
    pub use shard::operations::vector_ops::{UpdateVectorsOp, VectorOperations};
    pub use shard::operations::{
        CollectionUpdateOperations as UpdateOperation, CreateIndex, FieldIndexOperations,
    };
    pub use shard::query::formula::{ExpressionInternal as Expression, FormulaInternal as Formula};
    pub use shard::query::query_enum::QueryEnum;
    pub use shard::query::text::TextScoringQuery;
    pub use shard::query::{
        FusionInternal as Fusion, MmrInternal as Mmr, SampleInternal as Sample, ScoringQuery,
    };
    pub use shard::retrieve::record_internal::RecordInternal as Record;
    pub use sparse::common::sparse_vector::SparseVector;
}
pub use reexports_from_qdrant_crates::*;

/// TODO: We need to do something these duplicates of Vector/Point structures
mod todo_to_clean_up {
    pub use segment::data_types::vectors::{VectorInternal, VectorRef, VectorStructInternal};
    pub use shard::operations::point_ops::{
        PointStructPersisted, VectorPersisted, VectorStructPersisted,
    };
    pub use shard::operations::vector_ops::PointVectorsPersisted;
}
pub use todo_to_clean_up::*;

pub mod internal {
    pub use shard::files::{clear_data, move_data};
    pub use shard::snapshots::snapshot_manifest::SnapshotManifest;
}

/// Re-export feature flags configuration and initialization.
pub mod flags {
    pub use common::flags::{FeatureFlags, feature_flags, init_feature_flags};
}

/// Re-export multi-mmap support configuration and initialization.
pub mod mmap {
    pub use common::fs::check_mmap_functionality;
    pub use common::mmap::{MULTI_MMAP_IS_SUPPORTED, MULTI_MMAP_SUPPORT_CHECK_RESULT};
}

/// Re-export WAL configuration for advanced/embedded use cases.
///
/// Set it on [`crate::EdgeConfig`] via
/// [`crate::EdgeConfigBuilder::wal_options`] (or by assigning the
/// `wal_options` field directly) when the default 32 MiB segment capacity
/// is too large — e.g. embedded/mobile deployments.
pub use ::wal::WalOptions;

/// Re-export from external crates used by Qdrant.
pub mod external {
    pub use ordered_float;
    pub use serde_json;
    pub use uuid;
}
