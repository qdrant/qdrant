pub mod bm25_embed;
mod builders;
pub mod config;
#[cfg(feature = "serverless")]
mod delete_only;
mod edge_shard;
#[cfg(feature = "serverless")]
mod read_only;
mod read_view;
mod reexports;
mod requests;
mod scope;
mod types;
#[cfg(feature = "serverless")]
mod update_only;
pub use types::*;

#[cfg(test)]
mod test_helpers;

pub use builders::{
    Bm25ParamsBuilder, BoolIndexParamsBuilder, CountRequestBuilder, DatetimeIndexParamsBuilder,
    EdgeConfigBuilder, EdgeSparseVectorParamsBuilder, EdgeVectorParamsBuilder, FacetRequestBuilder,
    FloatIndexParamsBuilder, GeoIndexParamsBuilder, GroupRequestBuilder, IntegerIndexParamsBuilder,
    KeywordIndexParamsBuilder, PrefetchBuilder, QueryRequestBuilder, RetrieveRequestBuilder,
    ScrollRequestBuilder, SearchMatrixRequestBuilder, SearchRequestBuilder, TextIndexParamsBuilder,
    TextQueryBuilder, UuidIndexParamsBuilder,
};
#[cfg(feature = "serverless")]
pub use config::large_segment::EdgeLargeSegment;
pub use config::optimizers::EdgeOptimizersConfig;
pub use config::shard::EdgeConfig;
pub use config::vectors::{EdgeSparseVectorParams, EdgeVectorParams};
#[cfg(feature = "serverless")]
pub use delete_only::DeleteOnlyEdgeShard;
pub use edge_shard::EdgeShard;
#[cfg(feature = "serverless")]
pub use read_only::{
    ListedSegment, LiveReloadOptions, LiveReloadOutcome, LocalSegmentEnumerator,
    ManifestSegmentEnumerator, ReadOnlyEdgeShard, ReadOnlyEdgeShardPools, ReadOnlyOpenOptions,
    SegmentEnumerator,
};
pub use read_view::{EdgeShardRead, Group, ReadSegmentHandle, SearchMatrixResponse, ShardInfo};
pub use reexports::*;
pub use requests::{
    CountRequest, FacetRequest, GroupRequest, Prefetch, QueryBatchRequest, QueryRequest,
    RetrieveRequest, ScrollRequest, SearchMatrixRequest, SearchRequest,
};
pub use scope::{EdgeScope, Scoped};
pub use shard::files::WAL_PATH;
pub use shard::segment_manifest::{SegmentManifestState, SegmentsManifest};
#[cfg(feature = "serverless")]
pub use update_only::{
    CheckedApplyError, PayloadIndexOutcome, PointAction, PointApplyKind, PointApplyRecord,
    PointCopy, PointPreview, PointUpdates, PointUsage, SegmentConfigInfo, UnlistedFiles,
    UnpublishFor, UnpublishOutcome, UpdateBatchOutcome, UpdateBatchPlan, UpdateBatchPreview,
    UpdateBytes, UpdateMetering, UpdateOnlyEdgeShard,
};
