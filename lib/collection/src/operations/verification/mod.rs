mod count;
mod discover;
mod facet;
mod local_shard;
mod matrix;
mod query;
mod recommend;
mod search;
mod update;

use std::fmt::Display;

use itertools::Itertools;
use segment::json_path::JsonPath;
use segment::types::{Filter, SearchParams, StrictModeConfig};
pub use shard::operation_rate_cost;

use super::types::{CollectionError, CollectionResult};
use crate::collection::Collection;

// Creates a new `VerificationPass` without actually verifying anything.
// This is useful in situations where we don't need to check for strict mode, but still
// want to be able to access `TableOfContent` using `.toc()`.
// If you're not implementing a new point-api endpoint for which a strict mode check
// is required, this is safe to use.
pub const fn new_unchecked_verification_pass() -> VerificationPass {
    VerificationPass { _inner: () }
}

/// A pass, created on successful verification.
pub struct VerificationPass {
    // Private field, so we can't instantiate it from somewhere else.
    _inner: (),
}

/// Points a request reads, for the `require_tenant_filter` check.
pub enum ReadScope<'a> {
    /// Reads the points matching this filter, or all points if `None`.
    Filtered(Option<&'a Filter>),
    /// Reads no points, reads points by explicit ids, or is scoped by an enclosing request
    /// (e.g. a prefetch, which inherits the filter of its query).
    NotApplicable,
}

/// Trait to verify strict mode for requests.
/// This trait ignores the `enabled` parameter in `StrictModeConfig`.
pub trait StrictModeVerification {
    /// Whether executing this request can grow process memory or disk usage
    /// (e.g. upsert, set payload).
    ///
    /// Gates both resource quota checks — resident memory and disk usage — so an
    /// operation that writes new bytes must return `true` even if it does not grow
    /// RSS. Delete-style operations should return `false` so they can still run
    /// when a resource is exhausted; blocking them would deadlock the path that
    /// frees it.
    fn consumes_memory(&self) -> bool {
        false
    }

    /// Implementing this method allows adding a custom check for request specific values.
    #[allow(async_fn_in_trait)]
    async fn check_custom(
        &self,
        _collection: &Collection,
        _strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        Ok(())
    }

    /// Implement this to check the limit of a request.
    fn query_limit(&self) -> Option<usize>;

    /// Verifies that all keys in the given filter have an index available. Only implement this
    /// if the filter operates on a READ-operation, like search.
    /// For filtered updates implement `request_indexed_filter_write`!
    fn indexed_filter_read(&self) -> Option<&Filter>;

    /// Verifies that all keys in the given filter have an index available. Only implement this
    /// if the filter is used for filtered-UPDATES like delete by payload.
    /// For read only filters implement `request_indexed_filter_read`!
    fn indexed_filter_write(&self) -> Option<&Filter>;

    /// Points this request reads. Filtered reads must be scoped to tenants if
    /// `require_tenant_filter` is set.
    fn read_scope(&self) -> ReadScope<'_>;

    fn request_exact(&self) -> Option<bool>;

    fn request_search_params(&self) -> Option<&SearchParams>;

    /// Checks the 'exact' parameter.
    fn check_request_exact(&self, strict_mode_config: &StrictModeConfig) -> CollectionResult<()> {
        check_bool_opt(
            self.request_exact(),
            strict_mode_config.search_allow_exact,
            "Exact search",
            "exact",
        )
    }

    /// Checks the request limit.
    fn check_request_query_limit(
        &self,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        check_limit_opt(
            self.query_limit(),
            strict_mode_config.max_query_limit,
            "limit",
        )
    }

    /// Checks search parameters.
    #[allow(async_fn_in_trait)]
    async fn check_search_params(
        &self,
        collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        if let Some(search_params) = self.request_search_params() {
            Box::pin(search_params.check_strict_mode(collection, strict_mode_config)).await?;
        }
        Ok(())
    }

    // Checks all filters use indexed fields only.
    fn check_request_filter(
        &self,
        collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        let check_filter = |filter: Option<&Filter>,
                            allow_unindexed_filter: Option<bool>|
         -> CollectionResult<()> {
            let Some(filter) = filter else {
                return Ok(());
            };

            // Before the index check: a filter rejected on its own terms should
            // not be answered with "create an index for this key", since the
            // index would not make it acceptable.
            check_filter_limits(filter, strict_mode_config)?;

            // Check for filter indices
            if allow_unindexed_filter == Some(false)
                && let Some((key, schemas)) = collection.one_unindexed_key(filter)
            {
                let possible_schemas_str = schemas
                    .iter()
                    .map(|schema| schema.to_string())
                    .sorted()
                    .dedup()
                    .collect::<Vec<_>>()
                    .join(", ");

                return Err(CollectionError::strict_mode(
                    format!(
                        "Index required but not found for \"{key}\" of one of the following types: [{possible_schemas_str}]",
                    ),
                    "Create an index for this key or use a different filter.",
                ));
            }

            Ok(())
        };

        check_filter(
            self.indexed_filter_read(),
            strict_mode_config.unindexed_filtering_retrieve,
        )?;
        check_filter(
            self.indexed_filter_write(),
            strict_mode_config.unindexed_filtering_update,
        )?;

        Ok(())
    }

    /// Checks that a filtered read is restricted to tenants, if the collection has tenant indexes.
    fn check_tenant_filter(
        &self,
        collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        if strict_mode_config.require_tenant_filter != Some(true) {
            return Ok(());
        }

        let filter = match self.read_scope() {
            ReadScope::Filtered(filter) => filter,
            ReadScope::NotApplicable => return Ok(()),
        };

        let Some(tenant_keys) = collection.tenant_keys_if_unscoped(filter) else {
            return Ok(());
        };

        let tenant_keys_str = tenant_keys
            .iter()
            .map(|key| format!("\"{key}\""))
            .join(", ");

        Err(CollectionError::strict_mode(
            format!("Request is not restricted to tenants, tenant keys: [{tenant_keys_str}]"),
            "Add a `match` condition on a tenant key to the top-level `must` of the filter.",
        ))
    }

    /// Does the verification of all configured parameters. Only implement this function if you know what
    /// you are doing. In most cases implementing `check_custom` is sufficient.
    #[allow(async_fn_in_trait)]
    async fn check_strict_mode(
        &self,
        collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        self.check_custom(collection, strict_mode_config).await?;
        self.check_request_query_limit(strict_mode_config)?;
        self.check_request_filter(collection, strict_mode_config)?;
        self.check_tenant_filter(collection, strict_mode_config)?;
        self.check_request_exact(strict_mode_config)?;
        self.check_search_params(collection, strict_mode_config)
            .await?;
        Ok(())
    }
}

fn check_filter_limits(
    filter: &Filter,
    strict_mode_config: &StrictModeConfig,
) -> CollectionResult<()> {
    // Substring matching has no bounded access path: whichever index serves the
    // field, the condition is answered by looking at every distinct value of
    // it. Too expensive to allow under strict mode, indexed or not.
    if let Some(key) = filter.one_substring_match_key() {
        return Err(CollectionError::strict_mode(
            format!(
                "Substring matching is not allowed, used for \"{key}\": it scans every value of the field, with or without an index",
            ),
            "Use a prefix match or a full-text match instead.",
        ));
    }

    // Filter condition count limit
    if let Some(filter_condition_limit) = strict_mode_config.filter_max_conditions {
        let filter_conditions = filter.total_conditions_count();

        if !check_custom(|| Some(filter_conditions), Some(filter_condition_limit)) {
            return Err(CollectionError::strict_mode(
                format!(
                    "Filter condition limit reached ({filter_conditions} > {filter_condition_limit})",
                ),
                "Reduce the amount of conditions of your filter.",
            ));
        }
    }

    // Filter condition size limit
    if let Some(max_condition_size) = strict_mode_config.condition_max_size {
        let input_condition_size = filter.max_condition_input_size();

        if !check_custom(|| Some(input_condition_size), Some(max_condition_size)) {
            return Err(CollectionError::strict_mode(
                format!(
                    "Condition size limit reached ({input_condition_size} > {max_condition_size})"
                ),
                "Reduce the size of your condition.",
            ));
        }
    }

    Ok(())
}

pub fn check_timeout(
    timeout: usize,
    strict_mode_config: &StrictModeConfig,
) -> CollectionResult<()> {
    check_limit_opt(Some(timeout), strict_mode_config.max_timeout, "timeout")
}

pub fn check_search_batch_size(
    batch_size: usize,
    strict_mode_config: &StrictModeConfig,
) -> CollectionResult<()> {
    check_limit_opt(
        Some(batch_size),
        strict_mode_config.search_max_batchsize,
        "search batch size",
    )
}

/// Reject a memory-consuming update when process resident memory has reached the
/// collection's deprecated `max_resident_memory_percent`.
///
/// Superseded by the node-wide quota, which caps the same resource for every
/// collection whether or not strict mode is on. This only tightens that cap for
/// one collection, and is deliberately self-contained so that retiring the
/// setting in 1.21 is a matter of deleting this function and its single caller.
///
/// The measurement comes from the quota manager, the node's single reader of
/// process memory, so the two checks share one reading rather than each taking
/// their own.
#[allow(deprecated)] // this *is* the deprecated setting's enforcement
pub fn check_resident_memory(strict_mode_config: &StrictModeConfig) -> CollectionResult<()> {
    let Some(limit) = strict_mode_config.max_resident_memory_percent else {
        return Ok(());
    };

    // Unreadable stats let the update through: a limit we cannot evaluate must
    // not become a limit of zero.
    let Some(used_percent) = shard::quota::global().resident_memory_percent(Some(limit)) else {
        return Ok(());
    };

    if used_percent < limit {
        return Ok(());
    }

    Err(CollectionError::strict_mode(
        format!(
            "Resident memory usage is at {used_percent}% of total memory, \
             exceeding the configured limit of {limit}%",
        ),
        "Reduce memory usage (e.g. delete points or drop collections), or raise \
         `max_resident_memory_percent` in the strict mode config of this collection.",
    ))
}

pub(crate) fn check_bool_opt(
    value: Option<bool>,
    allowed: Option<bool>,
    name: &str,
    parameter: &str,
) -> CollectionResult<()> {
    if allowed != Some(false) || !value.unwrap_or_default() {
        return Ok(());
    }

    Err(CollectionError::strict_mode(
        format!("{name} disabled!"),
        format!("Set {parameter}=false."),
    ))
}

pub(crate) fn check_limit_opt<T: PartialOrd + Display>(
    value: Option<T>,
    limit: Option<T>,
    name: &str,
) -> CollectionResult<()> {
    let (Some(limit), Some(value)) = (limit, value) else {
        return Ok(());
    };

    if value > limit {
        return Err(CollectionError::strict_mode(
            format!("Limit exceeded {value} > {limit} for \"{name}\""),
            format!("Reduce the \"{name}\" parameter to or below {limit}."),
        ));
    }

    Ok(())
}

pub(crate) fn check_custom<T: PartialOrd>(
    value_fn: impl FnOnce() -> Option<T>,
    limit: Option<T>,
) -> bool {
    let Some(limit) = limit else {
        return true;
    };

    let Some(value) = value_fn() else {
        return true;
    };

    value <= limit
}

impl StrictModeVerification for SearchParams {
    async fn check_custom(
        &self,
        _collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        check_limit_opt(
            self.quantization.and_then(|i| i.oversampling),
            strict_mode_config.search_max_oversampling,
            "oversampling",
        )?;

        check_limit_opt(
            self.hnsw_ef,
            strict_mode_config.search_max_hnsw_ef,
            "hnsw_ef",
        )?;
        Ok(())
    }

    fn request_exact(&self) -> Option<bool> {
        Some(self.exact)
    }

    fn query_limit(&self) -> Option<usize> {
        None
    }

    fn indexed_filter_read(&self) -> Option<&Filter> {
        // The IDF corpus filter is evaluated on the read path and must obey
        // the same unindexed-field restrictions as a search filter.
        self.idf.as_ref().and_then(|idf| idf.corpus())
    }

    fn indexed_filter_write(&self) -> Option<&Filter> {
        None
    }

    fn read_scope(&self) -> ReadScope<'_> {
        ReadScope::NotApplicable
    }

    fn request_search_params(&self) -> Option<&SearchParams> {
        None
    }
}

pub fn check_grouping_field(
    group_by: &JsonPath,
    collection: &Collection,
    strict_mode_config: &StrictModeConfig,
) -> CollectionResult<()> {
    // check for unindexed fields targeted by group_by
    if strict_mode_config.unindexed_filtering_retrieve == Some(false) {
        // check the group_by field is indexed and support `match` statement
        if let Some(schema) = collection.payload_key_index_schema(group_by) {
            if !schema.supports_match() {
                let schema_kind = schema.kind();
                return Err(CollectionError::strict_mode(
                    format!("Index of type \"{schema_kind:?}\" found for \"{group_by}\""),
                    "Create an index supporting `match` for this key.",
                ));
            }
        } else {
            return Err(CollectionError::strict_mode(
                format!("Index required but not found for \"{group_by}\""),
                "Create an index supporting `match` for this key.",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use api::rest::{PointInsertOperations, PointStruct, PointsList, SearchRequestInternal};
    use common::ambient::{AmbientContext, AmbientFutureExt};
    use common::budget::ResourceBudget;
    use segment::types::{
        Condition, FieldCondition, Filter, Match, PayloadFieldSchema, PayloadSchemaType,
        SearchParams, StrictModeConfig, ValueVariants,
    };
    use tempfile::Builder;

    use super::StrictModeVerification;
    use crate::collection::{Collection, RequestShardTransfer};
    use crate::config::{CollectionConfigInternal, CollectionParams, WalConfig};
    use crate::operations::point_ops::{FilterSelector, PointsSelector};
    use crate::operations::shared_storage_config::SharedStorageConfig;
    use crate::operations::types::{
        CollectionError, CountRequestInternal, DiscoverRequestInternal, SearchRequest,
        SearchRequestBatch,
    };
    use crate::optimizers_builder::OptimizersConfig;
    use crate::shards::channel_service::ChannelService;
    use crate::shards::collection_shard_distribution::CollectionShardDistribution;
    use crate::shards::replica_set::{AbortShardTransfer, ChangePeerFromState};

    const UNINDEXED_KEY: &str = "key";
    const INDEXED_KEY: &str = "num";

    #[tokio::test(flavor = "multi_thread")]
    async fn test_strict_mode_verification_trait() {
        let collection = fixture().await;

        test_query_limit(&collection).await;
        test_query_limit_overflow(&collection).await;
        test_scroll_query_limit(&collection).await;
        test_query_groups_prefetch(&collection).await;
        test_search_params(&collection).await;
        test_filter_read(&collection).await;
        test_filter_write(&collection).await;
        test_substring_filter(&collection).await;
        test_request_exact(&collection).await;
        test_search_batch_limit(&collection).await;
        test_upsert_batch_limit(&collection).await;
    }

    async fn test_query_limit(collection: &Collection) {
        assert_strict_mode_error(discover_fixture(Some(10), None, None), collection).await;
        assert_strict_mode_success(discover_fixture(Some(4), None, None), collection).await;
    }

    async fn test_query_limit_overflow(collection: &Collection) {
        use api::rest::SearchMatrixRequestInternal;
        use segment::data_types::vectors::DEFAULT_VECTOR_NAME;
        use segment::types::{WithPayloadInterface, WithVector};

        use crate::collection::distance_matrix::CollectionSearchMatrixRequest;
        use crate::operations::universal_query::collection_query::CollectionQueryGroupsRequest;

        let overflow_limit = 1usize << (usize::BITS - 2);
        let group_size = 4;

        let query_groups = CollectionQueryGroupsRequest {
            prefetch: vec![],
            query: None,
            using: DEFAULT_VECTOR_NAME.to_owned(),
            filter: None,
            params: None,
            score_threshold: None,
            with_vector: WithVector::Bool(false),
            with_payload: WithPayloadInterface::Bool(false),
            lookup_from: None,
            group_by: INDEXED_KEY.parse().unwrap(),
            group_size,
            limit: overflow_limit,
            with_lookup: None,
        };
        assert_eq!(query_groups.query_limit(), Some(usize::MAX));
        assert_strict_mode_error(query_groups, collection).await;

        let matrix_internal = SearchMatrixRequestInternal {
            filter: None,
            sample: Some(group_size),
            limit: Some(overflow_limit),
            using: None,
        };
        assert_eq!(matrix_internal.query_limit(), Some(usize::MAX));
        assert_strict_mode_error(matrix_internal, collection).await;

        let matrix_collection = CollectionSearchMatrixRequest {
            sample_size: group_size,
            limit_per_sample: overflow_limit,
            filter: None,
            using: DEFAULT_VECTOR_NAME.to_owned(),
        };
        assert_eq!(matrix_collection.query_limit(), Some(usize::MAX));
        assert_strict_mode_error(matrix_collection, collection).await;
    }

    async fn test_scroll_query_limit(collection: &Collection) {
        use shard::scroll::ScrollRequestInternal;

        // Default limit (10) exceeds max_query_limit (4), so omitted limit should error
        let request_omitted_limit = ScrollRequestInternal {
            offset: None,
            limit: None,
            filter: None,
            with_payload: None,
            with_vector: Default::default(),
            order_by: None,
        };
        assert_strict_mode_error(request_omitted_limit, collection).await;

        // Explicit limit (10) exceeds max_query_limit (4)
        let request_explicit_exceeding_limit = ScrollRequestInternal {
            offset: None,
            limit: Some(10),
            filter: None,
            with_payload: None,
            with_vector: Default::default(),
            order_by: None,
        };
        assert_strict_mode_error(request_explicit_exceeding_limit, collection).await;

        // Explicit limit (4) matches max_query_limit (4)
        let request_valid_limit = ScrollRequestInternal {
            offset: None,
            limit: Some(4),
            filter: None,
            with_payload: None,
            with_vector: Default::default(),
            order_by: None,
        };
        assert_strict_mode_success(request_valid_limit, collection).await;
    }

    async fn test_query_groups_prefetch(collection: &Collection) {
        use segment::json_path::JsonPath;

        use crate::operations::universal_query::collection_query::{
            CollectionPrefetch, CollectionQueryGroupsRequest,
        };

        let groups_request = |prefetch_limit: usize| CollectionQueryGroupsRequest {
            prefetch: vec![CollectionPrefetch {
                prefetch: vec![],
                query: None,
                using: Default::default(),
                filter: None,
                score_threshold: None,
                limit: prefetch_limit,
                params: None,
                lookup_from: None,
            }],
            query: None,
            using: Default::default(),
            filter: None,
            params: None,
            score_threshold: None,
            with_vector: Default::default(),
            with_payload: Default::default(),
            lookup_from: None,
            group_by: JsonPath::new(INDEXED_KEY),
            group_size: 1,
            limit: 2,
            with_lookup: None,
        };

        // Group query itself is within max_query_limit (2 * 1 = 2 <= 4), but the
        // prefetch limit (10) exceeds max_query_limit (4) and must be rejected
        assert_strict_mode_error(groups_request(10), collection).await;

        // Prefetch within the limit passes
        assert_strict_mode_success(groups_request(4), collection).await;

        // Nested prefetch above the limit must also be rejected, even when the
        // outer prefetch is within it
        let mut nested_request = groups_request(2);
        nested_request.prefetch[0].prefetch = vec![CollectionPrefetch {
            prefetch: vec![],
            query: None,
            using: Default::default(),
            filter: None,
            score_threshold: None,
            limit: 10,
            params: None,
            lookup_from: None,
        }];
        assert_strict_mode_error(nested_request, collection).await;
    }

    async fn test_filter_read(collection: &Collection) {
        let filter = filter_fixture(UNINDEXED_KEY);
        assert_strict_mode_error(discover_fixture(None, Some(filter), None), collection).await;

        let filter = filter_fixture(INDEXED_KEY);
        assert_strict_mode_success(discover_fixture(None, Some(filter), None), collection).await;
    }

    async fn test_search_params(collection: &Collection) {
        let restricted_params = search_params_fixture(true);
        assert_strict_mode_error(
            discover_fixture(None, None, Some(restricted_params)),
            collection,
        )
        .await;

        let allowed_params = search_params_fixture(false);
        assert_strict_mode_success(
            discover_fixture(None, None, Some(allowed_params)),
            collection,
        )
        .await;
    }

    async fn test_filter_write(collection: &Collection) {
        let restricted_request = PointsSelector::FilterSelector(FilterSelector {
            filter: filter_fixture(UNINDEXED_KEY),
            shard_key: None,
        });
        assert_strict_mode_error(restricted_request, collection).await;

        let allowed_request = PointsSelector::FilterSelector(FilterSelector {
            filter: filter_fixture(INDEXED_KEY),
            shard_key: None,
        });
        assert_strict_mode_success(allowed_request, collection).await;
    }

    /// Substring matching is rejected whatever indexes the field has, on read
    /// and on write, and however deeply it is nested in the filter.
    async fn test_substring_filter(collection: &Collection) {
        let substring_filter = |key: &str| {
            Filter::new_must(Condition::Field(FieldCondition::new_match(
                key.try_into().unwrap(),
                Match::new_substring("abc"),
            )))
        };

        // The indexed key rules out a rejection by the unindexed-field check.
        assert_strict_mode_error_contains(
            discover_fixture(None, Some(substring_filter(INDEXED_KEY)), None),
            collection,
            "Substring matching is not allowed",
        )
        .await;

        // Nested in a sub-filter.
        assert_strict_mode_error_contains(
            discover_fixture(
                None,
                Some(Filter::new_must(Condition::Filter(substring_filter(
                    INDEXED_KEY,
                )))),
                None,
            ),
            collection,
            "Substring matching is not allowed",
        )
        .await;

        // On the write path.
        assert_strict_mode_error_contains(
            PointsSelector::FilterSelector(FilterSelector {
                filter: substring_filter(INDEXED_KEY),
                shard_key: None,
            }),
            collection,
            "Substring matching is not allowed",
        )
        .await;

        // An exact match on the same key is unaffected.
        assert_strict_mode_success(
            discover_fixture(None, Some(filter_fixture(INDEXED_KEY)), None),
            collection,
        )
        .await;
    }

    async fn test_request_exact(collection: &Collection) {
        let request = CountRequestInternal {
            filter: None,
            exact: true,
        };
        assert_strict_mode_error(request, collection).await;

        let request = CountRequestInternal {
            filter: None,
            exact: false,
        };
        assert_strict_mode_success(request, collection).await;
    }

    async fn test_search_batch_limit(collection: &Collection) {
        let request = SearchRequestBatch {
            searches: vec![
                SearchRequest {
                    search_request: SearchRequestInternal {
                        vector: api::rest::NamedVectorStruct::Default(vec![0.2, 0.1, 0.9, 0.7]),
                        filter: None,
                        params: None,
                        limit: 3,
                        offset: None,
                        with_payload: None,
                        with_vector: None,
                        score_threshold: None,
                    },
                    shard_key: None,
                };
                5
            ],
        };
        assert_strict_mode_error(request, collection).await;

        let request = SearchRequestBatch {
            searches: vec![
                SearchRequest {
                    search_request: SearchRequestInternal {
                        vector: api::rest::NamedVectorStruct::Default(vec![0.2, 0.1, 0.9, 0.7]),
                        filter: None,
                        params: None,
                        limit: 3,
                        offset: None,
                        with_payload: None,
                        with_vector: None,
                        score_threshold: None,
                    },
                    shard_key: None,
                };
                2
            ],
        };
        assert_strict_mode_success(request, collection).await;
    }

    #[test]
    fn test_consumes_memory_flags() {
        use api::rest::{PointInsertOperations, PointsList};

        use crate::operations::payload_ops::{DeletePayload, SetPayload};
        use crate::operations::point_ops::{FilterSelector, PointsSelector};
        use crate::operations::vector_ops::DeleteVectors;

        // Insert-type ops consume memory.
        let insert = PointInsertOperations::PointsList(PointsList {
            points: vec![],
            shard_key: None,
            update_filter: None,
            update_mode: None,
        });
        assert!(insert.consumes_memory());

        let set_payload = SetPayload {
            payload: Default::default(),
            points: None,
            filter: None,
            key: None,
            shard_key: None,
        };
        assert!(set_payload.consumes_memory());

        // Delete-type ops must NOT consume memory (they free it).
        let delete_vecs = DeleteVectors {
            points: None,
            filter: None,
            vector: Default::default(),
            shard_key: None,
        };
        assert!(!delete_vecs.consumes_memory());

        let delete_payload = DeletePayload {
            keys: vec![],
            points: None,
            filter: None,
            shard_key: None,
        };
        assert!(!delete_payload.consumes_memory());

        let delete_points = PointsSelector::FilterSelector(FilterSelector {
            filter: Filter::default(),
            shard_key: None,
        });
        assert!(!delete_points.consumes_memory());
    }

    async fn test_upsert_batch_limit(collection: &Collection) {
        let request = PointInsertOperations::PointsList(PointsList {
            points: vec![
                PointStruct {
                    id: 1.into(),
                    vector: api::rest::VectorStruct::Single(vec![0.1, 0.2, 0.3, 0.4]),
                    payload: None,
                };
                5
            ],
            shard_key: None,
            update_filter: None,
            update_mode: None,
        });
        assert_strict_mode_error(request, collection).await;

        let request = PointInsertOperations::PointsList(PointsList {
            points: vec![
                PointStruct {
                    id: 1.into(),
                    vector: api::rest::VectorStruct::Single(vec![0.1, 0.2, 0.3, 0.4]),
                    payload: None,
                };
                4
            ],
            shard_key: None,
            update_filter: None,
            update_mode: None,
        });
        assert_strict_mode_success(request, collection).await;
    }

    async fn assert_strict_mode_error<R: StrictModeVerification>(
        request: R,
        collection: &Collection,
    ) {
        let strict_mode_config = collection.strict_mode_config().await.unwrap();
        let error = request
            .check_strict_mode(collection, &strict_mode_config)
            .await
            .expect_err("Expected strict mode error but got Ok() value");
        if !matches!(error, CollectionError::StrictMode { .. }) {
            panic!("Expected strict mode error but got {error:#}");
        }
    }

    async fn assert_strict_mode_error_contains<R: StrictModeVerification>(
        request: R,
        collection: &Collection,
        expected: &str,
    ) {
        let strict_mode_config = collection.strict_mode_config().await.unwrap();
        let error = request
            .check_strict_mode(collection, &strict_mode_config)
            .await
            .expect_err("Expected strict mode error but got Ok() value");
        let CollectionError::StrictMode { description } = &error else {
            panic!("Expected strict mode error but got {error:#}");
        };
        assert!(
            description.contains(expected),
            "Expected {expected:?} in strict mode error, got {description:?}",
        );
    }

    async fn assert_strict_mode_success<R: StrictModeVerification>(
        request: R,
        collection: &Collection,
    ) {
        let strict_mode_config = collection.strict_mode_config().await.unwrap();
        let res = request
            .check_strict_mode(collection, &strict_mode_config)
            .await;
        if let Err(CollectionError::StrictMode { description }) = res {
            panic!("Strict mode check should've passed but failed with error: {description:?}");
        } else if res.is_err() {
            panic!("Unexpected error");
        }
    }

    fn filter_fixture(key: &str) -> Filter {
        Filter::new_must(Condition::Field(FieldCondition::new_match(
            key.try_into().unwrap(),
            Match::new_value(ValueVariants::Integer(123)),
        )))
    }

    fn search_params_fixture(exact: bool) -> SearchParams {
        SearchParams {
            exact,
            ..SearchParams::default()
        }
    }

    fn discover_fixture(
        limit: Option<usize>,
        filter: Option<Filter>,
        search_params: Option<SearchParams>,
    ) -> DiscoverRequestInternal {
        DiscoverRequestInternal {
            limit: limit.unwrap_or(0),
            filter,
            params: search_params,
            target: None,
            context: None,
            offset: None,
            with_payload: None,
            with_vector: None,
            using: None,
            lookup_from: None,
        }
    }

    async fn fixture() -> Collection {
        let strict_mode_config = StrictModeConfig {
            enabled: Some(true),
            max_timeout: Some(3),
            max_query_limit: Some(4),
            unindexed_filtering_update: Some(false),
            unindexed_filtering_retrieve: Some(false),
            search_max_hnsw_ef: Some(3),
            search_allow_exact: Some(false),
            search_max_oversampling: Some(0.2),
            search_max_batchsize: Some(4),
            upsert_max_batchsize: Some(4),
            ..Default::default()
        };

        fixture_collection(&strict_mode_config).await
    }

    async fn fixture_collection(strict_mode_config: &StrictModeConfig) -> Collection {
        let wal_config = WalConfig::default();
        let collection_params = CollectionParams::empty();

        let config = CollectionConfigInternal {
            params: collection_params,
            optimizer_config: OptimizersConfig::fixture(),
            wal_config,
            hnsw_config: Default::default(),
            quantization_config: Default::default(),
            strict_mode_config: Some(strict_mode_config.clone()),
            uuid: None,
            metadata: None,
            created_at: None,
            rescoring_strategy: crate::config::RescoringStrategy::Auto,
        };

        let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
        let snapshots_path = Builder::new().prefix("test_snapshots").tempdir().unwrap();

        let collection_name = "test".to_string();

        let storage_config: SharedStorageConfig = SharedStorageConfig::default();
        let storage_config = Arc::new(storage_config);

        let collection = Collection::new(
            collection_name.clone(),
            0,
            collection_dir.path(),
            snapshots_path.path(),
            &config,
            storage_config.clone(),
            CollectionShardDistribution::all_local(None, 0),
            None,
            ChannelService::default(),
            dummy_on_replica_failure(),
            dummy_request_shard_transfer(),
            dummy_abort_shard_transfer(),
            None,
            None,
            ResourceBudget::default(),
            None,
        )
        .await
        .expect("Failed to create new fixture collection");

        collection
            .create_payload_index(
                INDEXED_KEY.parse().unwrap(),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
            )
            .measured(AmbientContext::new())
            .await
            .expect("failed to create payload index");

        collection
    }

    pub fn dummy_on_replica_failure() -> ChangePeerFromState {
        Arc::new(move |_peer_id, _shard_id, _from_state| {})
    }

    pub fn dummy_request_shard_transfer() -> RequestShardTransfer {
        Arc::new(move |_transfer| {})
    }

    pub fn dummy_abort_shard_transfer() -> AbortShardTransfer {
        Arc::new(|_transfer, _reason| {})
    }
}
