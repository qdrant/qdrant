use std::sync::Arc;
use std::time::{Duration, Instant};

use common::types::DeferredBehavior;
use futures::FutureExt as _;
use segment::data_types::facets::{FacetParams, FacetResponse};
use segment::data_types::modifier::Modifier;
use segment::data_types::query_context::QueryIdfStats;
use segment::data_types::vectors::VectorInternal;
use segment::types::*;
use shard::count::CountRequestInternal;
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;
use shard::search::CoreSearchRequestBatch;

use super::ShardReplicaSet;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::types::*;
use crate::operations::universal_query::planned_query::PlannedQuery;
use crate::operations::universal_query::shard_query::{
    MmrInternal, ScoringQuery, ShardPrefetch, ShardQueryRequest, ShardQueryResponse,
};
use crate::operations::verification::operation_rate_cost::BASE_COST;
use crate::shards::shard::{PeerId, Shard};

impl ShardReplicaSet {
    pub async fn scroll_by(
        &self,
        request: Arc<ScrollRequestInternal>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<RecordInternal>> {
        self.execute_and_resolve_read_operation(
            |shard| {
                let request = request.clone();
                let search_runtime = self.search_runtime.clone();

                async move { shard.scroll_by(request, &search_runtime, timeout).await }.boxed()
            },
            read_consistency,
            routing_token,
            local_only,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn local_scroll_by_id(
        &self,
        offset: Option<ExtendedPointId>,
        limit: usize,
        with_payload_interface: &WithPayloadInterface,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        read_consistency: Option<ReadConsistency>,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let with_payload_interface = Arc::new(with_payload_interface.clone());
        let with_vector = Arc::new(with_vector.clone());
        let filter = filter.map(|filter| Arc::new(filter.clone()));

        self.execute_and_resolve_read_operation(
            |shard| {
                let with_payload_interface = with_payload_interface.clone();
                let with_vector = with_vector.clone();
                let filter = filter.clone();
                let search_runtime = self.search_runtime.clone();

                async move {
                    shard
                        .local_scroll_by_id(
                            offset,
                            limit,
                            &with_payload_interface,
                            &with_vector,
                            filter.as_deref(),
                            &search_runtime,
                            timeout,
                            deferred_behavior,
                        )
                        .await
                }
                .boxed()
            },
            read_consistency,
            // Local-only read: replica routing does not apply.
            None,
            true,
        )
        .await
    }

    pub async fn core_search(
        &self,
        request: Arc<CoreSearchRequestBatch>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        self.core_search_with_idf(
            request,
            read_consistency,
            routing_token,
            local_only,
            timeout,
            None,
        )
        .await
    }

    pub async fn core_search_with_idf(
        &self,
        request: Arc<CoreSearchRequestBatch>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
        timeout: Option<Duration>,
        mut idf_stats: Option<Arc<QueryIdfStats>>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        if local_only {
            return self
                .execute_local_read_operation(|shard| {
                    let request = Arc::clone(&request);
                    let idf_stats = idf_stats.clone();
                    let search_runtime = self.search_runtime.clone();
                    async move {
                        shard
                            .core_search(request, &search_runtime, timeout, idf_stats)
                            .await
                    }
                    .boxed()
                })
                .await;
        }

        let start = Instant::now();
        let remotes = self.remotes.read().await;
        let (required_replicas, condition) =
            self.resolve_read_consistency_plan(read_consistency, &remotes)?;

        let mut aligned_peers: Option<Arc<Vec<PeerId>>> = None;
        if idf_stats.is_none() && required_replicas > 1 {
            let template = self.build_core_search_idf_template(&request).await;
            if !template.is_empty() {
                if routing_token.is_none() {
                    self.check_local_read_rate_admission("core_search", || {
                        request.searches.iter().map(|s| s.search_rate_cost()).sum()
                    })
                    .await?;
                }
                let align_timeout =
                    remaining_read_timeout(timeout, start, "collect_idf_statistics")?;
                if let Some((merged_idf, peers)) = self
                    .align_idf_statistics(
                        template,
                        required_replicas,
                        routing_token,
                        align_timeout,
                        &remotes,
                    )
                    .await?
                {
                    idf_stats = Some(merged_idf);
                    aligned_peers = Some(Arc::new(peers));
                }
            }
        }
        let remaining_timeout = remaining_read_timeout(timeout, start, "core_search")?;
        let empty_probe = Arc::new(QueryIdfStats::default());

        let result = self
            .execute_and_resolve_with_plan(
                |peer_id, shard| {
                    let request = Arc::clone(&request);
                    let idf_stats = idf_stats.clone();
                    let search_runtime = self.search_runtime.clone();
                    let needs_compat_probe = idf_stats.is_some()
                        && aligned_peers
                            .as_ref()
                            .is_some_and(|peers| !peers.contains(&peer_id));
                    let empty_probe = Arc::clone(&empty_probe);
                    async move {
                        let search_timeout = if needs_compat_probe {
                            let probe_timeout = remaining_read_timeout(
                                timeout,
                                start,
                                "collect_idf_statistics",
                            )?;
                            if shard
                                .collect_idf_statistics(
                                    empty_probe,
                                    &search_runtime,
                                    probe_timeout,
                                )
                                .await?
                                .is_none()
                            {
                                return Err(CollectionError::service_error(format!(
                                    "Peer {peer_id} does not support aligned IDF statistics"
                                )));
                            }
                            remaining_read_timeout(timeout, start, "core_search")?
                        } else {
                            remaining_timeout
                        };
                        shard
                            .core_search(request, &search_runtime, search_timeout, idf_stats)
                            .await
                    }
                    .boxed()
                },
                required_replicas,
                condition,
                routing_token,
                &remotes,
                aligned_peers.as_deref().map(Vec::as_slice),
            )
            .await;

        match result {
            Err(err)
                if err.is_transient()
                    && aligned_peers
                        .as_ref()
                        .is_some_and(|peers| self.has_readable_peer_outside(&remotes, peers)) =>
            {
                let fallback_timeout = remaining_read_timeout(timeout, start, "core_search")?;
                self.execute_and_resolve_with_plan(
                    |_peer_id, shard| {
                        let request = Arc::clone(&request);
                        let search_runtime = self.search_runtime.clone();
                        async move {
                            shard
                                .core_search(request, &search_runtime, fallback_timeout, None)
                                .await
                        }
                        .boxed()
                    },
                    required_replicas,
                    condition,
                    routing_token,
                    &remotes,
                    None,
                )
                .await
            }
            other => other,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn count(
        &self,
        request: Arc<CountRequestInternal>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
        local_only: bool,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<CountResult> {
        self.execute_and_resolve_read_operation(
            |shard| {
                let request = request.clone();
                let search_runtime = self.search_runtime.clone();
                async move {
                    shard
                        .count(request, &search_runtime, timeout, deferred_behavior)
                        .await
                }
                .boxed()
            },
            read_consistency,
            routing_token,
            local_only,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn retrieve(
        &self,
        request: Arc<PointRequestInternal>,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
        local_only: bool,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let with_payload = Arc::new(with_payload.clone());
        let with_vector = Arc::new(with_vector.clone());

        self.execute_and_resolve_read_operation(
            |shard| {
                let request = request.clone();
                let with_payload = with_payload.clone();
                let with_vector = with_vector.clone();
                let search_runtime = self.search_runtime.clone();

                async move {
                    shard
                        .retrieve(
                            request,
                            &with_payload,
                            &with_vector,
                            &search_runtime,
                            timeout,
                            DeferredBehavior::VisibleOnly,
                        )
                        .await
                }
                .boxed()
            },
            read_consistency,
            routing_token,
            local_only,
        )
        .await
    }

    pub async fn info(&self, local_only: bool) -> CollectionResult<CollectionInfo> {
        self.execute_read_operation(
            |shard| async move { shard.info().await }.boxed(),
            // Collection info read: replica routing does not apply.
            None,
            local_only,
        )
        .await
    }

    pub async fn count_local(
        &self,
        request: Arc<CountRequestInternal>,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Option<CountResult>> {
        let local = self.local.read().await;
        match &*local {
            None => Ok(None),
            Some(shard) => {
                let search_runtime = self.search_runtime.clone();
                Ok(Some(
                    shard
                        .get()
                        .count(request, &search_runtime, timeout, deferred_behavior)
                        .await?,
                ))
            }
        }
    }

    pub async fn query_batch(
        &self,
        requests: Arc<Vec<ShardQueryRequest>>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        self.query_batch_with_idf(
            requests,
            read_consistency,
            routing_token,
            local_only,
            timeout,
            None,
        )
        .await
    }

    pub async fn query_batch_with_idf(
        &self,
        requests: Arc<Vec<ShardQueryRequest>>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
        timeout: Option<Duration>,
        mut idf_stats: Option<Arc<QueryIdfStats>>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        if local_only {
            return self
                .execute_local_read_operation(|shard| {
                    let requests = Arc::clone(&requests);
                    let idf_stats = idf_stats.clone();
                    let search_runtime = self.search_runtime.clone();
                    async move {
                        shard
                            .query_batch(requests, &search_runtime, timeout, idf_stats)
                            .await
                    }
                    .boxed()
                })
                .await;
        }

        let start = Instant::now();
        let remotes = self.remotes.read().await;
        let (required_replicas, condition) =
            self.resolve_read_consistency_plan(read_consistency, &remotes)?;

        let mut aligned_peers: Option<Arc<Vec<PeerId>>> = None;
        if idf_stats.is_none() && required_replicas > 1 {
            let template = self.build_query_batch_idf_template(&requests).await;
            if !template.is_empty() {
                if routing_token.is_none() {
                    self.check_local_read_rate_admission("query_batch", || {
                        PlannedQuery::try_from(requests.as_ref().to_owned())
                            .map(|planned| {
                                planned
                                    .searches
                                    .iter()
                                    .map(|s| s.search_rate_cost())
                                    .chain(planned.scrolls.iter().map(|s| s.scroll_rate_cost()))
                                    .chain(planned.texts.iter().map(|t| t.text_rate_cost()))
                                    .sum()
                            })
                            .unwrap_or(BASE_COST)
                    })
                    .await?;
                }
                let align_timeout =
                    remaining_read_timeout(timeout, start, "collect_idf_statistics")?;
                if let Some((merged_idf, peers)) = self
                    .align_idf_statistics(
                        template,
                        required_replicas,
                        routing_token,
                        align_timeout,
                        &remotes,
                    )
                    .await?
                {
                    idf_stats = Some(merged_idf);
                    aligned_peers = Some(Arc::new(peers));
                }
            }
        }
        let remaining_timeout = remaining_read_timeout(timeout, start, "query_batch")?;
        let empty_probe = Arc::new(QueryIdfStats::default());

        let result = self
            .execute_and_resolve_with_plan(
                |peer_id, shard| {
                    let requests = Arc::clone(&requests);
                    let idf_stats = idf_stats.clone();
                    let search_runtime = self.search_runtime.clone();
                    let needs_compat_probe = idf_stats.is_some()
                        && aligned_peers
                            .as_ref()
                            .is_some_and(|peers| !peers.contains(&peer_id));
                    let empty_probe = Arc::clone(&empty_probe);
                    async move {
                        let search_timeout = if needs_compat_probe {
                            let probe_timeout = remaining_read_timeout(
                                timeout,
                                start,
                                "collect_idf_statistics",
                            )?;
                            if shard
                                .collect_idf_statistics(
                                    empty_probe,
                                    &search_runtime,
                                    probe_timeout,
                                )
                                .await?
                                .is_none()
                            {
                                return Err(CollectionError::service_error(format!(
                                    "Peer {peer_id} does not support aligned IDF statistics"
                                )));
                            }
                            remaining_read_timeout(timeout, start, "query_batch")?
                        } else {
                            remaining_timeout
                        };
                        shard
                            .query_batch(requests, &search_runtime, search_timeout, idf_stats)
                            .await
                    }
                    .boxed()
                },
                required_replicas,
                condition,
                routing_token,
                &remotes,
                aligned_peers.as_deref().map(Vec::as_slice),
            )
            .await;

        match result {
            Err(err)
                if err.is_transient()
                    && aligned_peers
                        .as_ref()
                        .is_some_and(|peers| self.has_readable_peer_outside(&remotes, peers)) =>
            {
                let fallback_timeout = remaining_read_timeout(timeout, start, "query_batch")?;
                self.execute_and_resolve_with_plan(
                    |_peer_id, shard| {
                        let requests = Arc::clone(&requests);
                        let search_runtime = self.search_runtime.clone();
                        async move {
                            shard
                                .query_batch(requests, &search_runtime, fallback_timeout, None)
                                .await
                        }
                        .boxed()
                    },
                    required_replicas,
                    condition,
                    routing_token,
                    &remotes,
                    None,
                )
                .await
            }
            other => other,
        }
    }

    /// Collect local IDF statistics on this peer's local shard (used by internal gRPC handler).
    pub async fn collect_idf_statistics_local(
        &self,
        query_idf: Arc<QueryIdfStats>,
        timeout: Option<Duration>,
    ) -> CollectionResult<QueryIdfStats> {
        let search_runtime = self.search_runtime.clone();
        let stats = self
            .execute_read_operation(
                |shard| {
                    let query_idf = Arc::clone(&query_idf);
                    let search_runtime = search_runtime.clone();
                    async move {
                        shard
                            .collect_idf_statistics(query_idf, &search_runtime, timeout)
                            .await
                    }
                    .boxed()
                },
                None,
                true,
            )
            .await?;
        Ok(stats.unwrap_or_else(|| query_idf.as_ref().clone()))
    }

    async fn build_core_search_idf_template(
        &self,
        batch: &CoreSearchRequestBatch,
    ) -> QueryIdfStats {
        let collection_config = self.collection_config.read().await;
        let check_idf_required = |vector_name: &VectorName| {
            collection_config
                .params
                .get_sparse_vector_params_opt(vector_name)
                .is_some_and(|params| params.modifier == Some(Modifier::Idf))
        };

        let mut idf_stats = QueryIdfStats::default();
        for search_request in &batch.searches {
            let idf_corpus = search_request
                .params
                .as_ref()
                .and_then(|params| params.idf.as_ref())
                .and_then(IdfParams::corpus);
            search_request
                .query
                .iterate_sparse(|vector_name, sparse_vector| {
                    if check_idf_required(vector_name) {
                        idf_stats.init_idf(vector_name, idf_corpus, &sparse_vector.indices);
                    }
                });
        }
        idf_stats
    }

    async fn build_query_batch_idf_template(
        &self,
        requests: &[ShardQueryRequest],
    ) -> QueryIdfStats {
        let collection_config = self.collection_config.read().await;
        let check_idf_required = |vector_name: &VectorName| {
            collection_config
                .params
                .get_sparse_vector_params_opt(vector_name)
                .is_some_and(|params| params.modifier == Some(Modifier::Idf))
        };

        let mut idf_stats = QueryIdfStats::default();
        for request in requests {
            collect_shard_query_idf(
                &mut idf_stats,
                &request.prefetches,
                request.query.as_ref(),
                request.params.as_ref(),
                &check_idf_required,
            );
        }
        idf_stats
    }

    fn has_readable_peer_outside(
        &self,
        remotes: &[crate::shards::remote_shard::RemoteShard],
        peers: &[PeerId],
    ) -> bool {
        (self.peer_is_readable(self.this_peer_id()) && !peers.contains(&self.this_peer_id()))
            || remotes.iter().any(|remote| {
                self.peer_is_readable(remote.peer_id) && !peers.contains(&remote.peer_id)
            })
    }

    async fn check_local_read_rate_admission<F>(
        &self,
        context: &str,
        cost_fn: F,
    ) -> CollectionResult<()>
    where
        F: FnOnce() -> usize,
    {
        if !self.peer_is_readable(self.this_peer_id()) {
            return Ok(());
        }
        let Ok(local_guard) = self.local.try_read() else {
            return Ok(());
        };
        if let Some(Shard::Local(local)) = local_guard.as_ref() {
            local
                .check_read_rate_limiter_available(context, cost_fn)
                .await?;
        }
        Ok(())
    }

    async fn align_idf_statistics(
        &self,
        template: QueryIdfStats,
        required_replicas: usize,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
        remotes: &[crate::shards::remote_shard::RemoteShard],
    ) -> CollectionResult<Option<(Arc<QueryIdfStats>, Vec<PeerId>)>> {
        let template = Arc::new(template);
        let replica_responses = self
            .execute_cluster_read_operation_with_peers(
                |_peer_id, shard| {
                    let template = Arc::clone(&template);
                    let search_runtime = self.search_runtime.clone();
                    async move {
                        shard
                            .collect_idf_statistics(template, &search_runtime, timeout)
                            .await
                    }
                    .boxed()
                },
                required_replicas,
                routing_token,
                Some(remotes),
                None,
            )
            .await?;

        let mut collected = Vec::with_capacity(replica_responses.len());
        let mut aligned_peers = Vec::with_capacity(replica_responses.len());
        for (peer_id, response) in replica_responses {
            let Some(stats) = response else {
                // At least one participating replica does not support IDF alignment yet
                // (e.g. rolling upgrade); fall back to replica-local IDF statistics.
                log::debug!(
                    "Skipping cross-replica IDF alignment for shard {}: peer {peer_id} does not support CollectIdfStatistics",
                    self.shard_id
                );
                return Ok(None);
            };
            aligned_peers.push(peer_id);
            collected.push(stats);
        }

        let Some(merged) = QueryIdfStats::merge_replica_stats_for_template(&template, &collected)
        else {
            return Ok(None);
        };

        Ok(Some((Arc::new(merged), aligned_peers)))
    }

    pub async fn facet(
        &self,
        request: Arc<FacetParams>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        self.execute_and_resolve_read_operation(
            |shard| {
                let request = request.clone();
                let search_runtime = self.search_runtime.clone();

                async move { shard.facet(request, &search_runtime, timeout).await }.boxed()
            },
            read_consistency,
            routing_token,
            local_only,
        )
        .await
    }
}

fn collect_shard_query_idf(
    idf_stats: &mut QueryIdfStats,
    prefetches: &[ShardPrefetch],
    query: Option<&ScoringQuery>,
    params: Option<&SearchParams>,
    check_idf_required: &impl Fn(&VectorName) -> bool,
) {
    for prefetch in prefetches {
        collect_shard_query_idf(
            idf_stats,
            &prefetch.prefetches,
            prefetch.query.as_ref(),
            prefetch.params.as_ref(),
            check_idf_required,
        );
    }

    let Some(scoring_query) = query else {
        return;
    };
    let idf_corpus = params
        .and_then(|params| params.idf.as_ref())
        .and_then(IdfParams::corpus);

    match scoring_query {
        ScoringQuery::Vector(query_enum) => {
            query_enum.iterate_sparse(|vector_name, sparse_vector| {
                if check_idf_required(vector_name) {
                    idf_stats.init_idf(vector_name, idf_corpus, &sparse_vector.indices);
                }
            });
        }
        ScoringQuery::Mmr(MmrInternal {
            vector: VectorInternal::Sparse(sparse_vector),
            using,
            lambda: _,
            candidates_limit: _,
        }) => {
            if check_idf_required(using) {
                idf_stats.init_idf(using, idf_corpus, &sparse_vector.indices);
            }
        }
        ScoringQuery::Mmr(MmrInternal {
            vector: VectorInternal::Dense(_) | VectorInternal::MultiDense(_),
            using: _,
            lambda: _,
            candidates_limit: _,
        })
        | ScoringQuery::Fusion(_)
        | ScoringQuery::OrderBy(_)
        | ScoringQuery::Sample(_)
        | ScoringQuery::Formula(_)
        | ScoringQuery::Text(_) => {}
    }
}

fn remaining_read_timeout(
    timeout: Option<Duration>,
    start: Instant,
    operation: &str,
) -> CollectionResult<Option<Duration>> {
    let Some(total_timeout) = timeout else {
        return Ok(None);
    };
    match total_timeout.checked_sub(start.elapsed()) {
        Some(remaining) if !remaining.is_zero() => Ok(Some(remaining)),
        Some(_) | None => Err(CollectionError::timeout(total_timeout, operation)),
    }
}

#[cfg(test)]
mod idf_consistency_tests {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use api::grpc::qdrant as grpc;
    use api::grpc::qdrant::points_internal_server::{PointsInternal, PointsInternalServer};
    use api::grpc::qdrant::qdrant_server::{Qdrant, QdrantServer};
    use common::ambient::{AmbientContext, AmbientFutureExt as _};
    use common::budget::ResourceBudget;
    use common::save_on_disk::SaveOnDisk;
    use segment::data_types::modifier::Modifier;
    use segment::data_types::vectors::{NamedQuery, VectorInternal};
    use segment::types::Distance;
    use shard::query::query_enum::QueryEnum;
    use shard::search::CoreSearchRequestBatch;
    use sparse::common::sparse_vector::SparseVector;
    use tempfile::Builder;
    use tokio::runtime::Handle;
    use tokio::sync::RwLock;
    use tokio_util::task::AbortOnDropHandle;
    use tonic::transport::server::TcpIncoming;
    use tonic::{Request, Response, Status};

    use super::*;
    use crate::collection::payload_index_schema::PayloadIndexSchema;
    use crate::common::adaptive_handle::AdaptiveSearchHandle;
    use crate::config::{CollectionConfigInternal, CollectionParams, WalConfig};
    use crate::operations::consistency_params::ReadConsistencyType;
    use crate::operations::conversions::{query_idf_stats_from_proto, query_idf_stats_to_proto};
    use crate::operations::point_ops::{
        PointInsertOperationsInternal, PointOperations, PointStructPersisted, VectorPersisted,
        VectorStructPersisted,
    };
    use crate::operations::shared_storage_config::SharedStorageConfig;
    use crate::operations::types::{CoreSearchRequest, SparseVectorParams, VectorsConfig};
    use crate::operations::vector_params_builder::VectorParamsBuilder;
    use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};
    use crate::optimizers_builder::OptimizersConfig;
    use crate::shards::channel_service::ChannelService;
    use crate::shards::local_shard::LocalShard;
    use crate::shards::replica_set::replica_set_state::ReplicaState;
    use crate::shards::resolve::{Resolve, ResolveCondition};
    use crate::shards::shard_trait::{ShardOperation, WaitUntil};

    const SPARSE_VEC: &str = "sparse";
    const TEST_COLLECTION: &str = "idf_consistency_test";
    const TEST_SHARD_ID: u32 = 0;
    const LOCAL_PEER_ID: u64 = 1;
    const REMOTE_PEER_ID: u64 = 2;

    #[derive(Clone)]
    struct LocalShardGrpcServer {
        shard: Arc<LocalShard>,
        search_runtime: AdaptiveSearchHandle,
        collect_idf_calls: Arc<AtomicUsize>,
        empty_probe_calls: Arc<AtomicUsize>,
        search_with_idf_calls: Arc<AtomicUsize>,
        reject_collect_idf_unimplemented: Arc<AtomicBool>,
        collect_idf_delay: Option<Duration>,
        query_delay: Option<Duration>,
    }

    #[tonic::async_trait]
    impl Qdrant for LocalShardGrpcServer {
        async fn health_check(
            &self,
            _request: Request<grpc::HealthCheckRequest>,
        ) -> Result<Response<grpc::HealthCheckReply>, Status> {
            Ok(Response::new(grpc::HealthCheckReply {
                title: "test".to_string(),
                version: "test".to_string(),
                commit: None,
            }))
        }
    }

    #[tonic::async_trait]
    impl PointsInternal for LocalShardGrpcServer {
        async fn upsert(
            &self,
            _request: Request<grpc::UpsertPointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn sync(
            &self,
            _request: Request<grpc::SyncPointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete(
            &self,
            _request: Request<grpc::DeletePointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn update_vectors(
            &self,
            _request: Request<grpc::UpdateVectorsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_vectors(
            &self,
            _request: Request<grpc::DeleteVectorsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn set_payload(
            &self,
            _request: Request<grpc::SetPayloadPointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn overwrite_payload(
            &self,
            _request: Request<grpc::SetPayloadPointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_payload(
            &self,
            _request: Request<grpc::DeletePayloadPointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn clear_payload(
            &self,
            _request: Request<grpc::ClearPayloadPointsInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn create_field_index(
            &self,
            _request: Request<grpc::CreateFieldIndexCollectionInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_field_index(
            &self,
            _request: Request<grpc::DeleteFieldIndexCollectionInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn create_vector_name(
            &self,
            _request: Request<grpc::CreateVectorNameInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_vector_name(
            &self,
            _request: Request<grpc::DeleteVectorNameInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn update_batch(
            &self,
            _request: Request<grpc::UpdateBatchInternal>,
        ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn scroll(
            &self,
            _request: Request<grpc::ScrollPointsInternal>,
        ) -> Result<Response<grpc::ScrollResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn count(
            &self,
            _request: Request<grpc::CountPointsInternal>,
        ) -> Result<Response<grpc::CountResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn recommend(
            &self,
            _request: Request<grpc::RecommendPointsInternal>,
        ) -> Result<Response<grpc::RecommendResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get(
            &self,
            _request: Request<grpc::GetPointsInternal>,
        ) -> Result<Response<grpc::GetResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn facet(
            &self,
            _request: Request<grpc::FacetCountsInternal>,
        ) -> Result<Response<grpc::FacetResponseInternal>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn core_search_batch(
            &self,
            request: Request<grpc::CoreSearchBatchPointsInternal>,
        ) -> Result<Response<grpc::SearchBatchResponse>, Status> {
            let grpc::CoreSearchBatchPointsInternal {
                search_points,
                timeout,
                idf_stats,
                ..
            } = request.into_inner();
            let searches: Vec<CoreSearchRequest> = search_points
                .into_iter()
                .map(CoreSearchRequest::try_from)
                .collect::<Result<_, _>>()?;
            let idf_stats = if self.reject_collect_idf_unimplemented.load(Ordering::SeqCst) {
                None
            } else {
                idf_stats
                    .map(query_idf_stats_from_proto)
                    .transpose()?
                    .map(Arc::new)
            };
            let res = self
                .shard
                .core_search(
                    Arc::new(CoreSearchRequestBatch { searches }),
                    &self.search_runtime,
                    timeout.map(Duration::from_secs),
                    idf_stats,
                )
                .measured(AmbientContext::new())
                .await
                .map_err(|err| Status::internal(err.to_string()))?;
            Ok(Response::new(grpc::SearchBatchResponse {
                result: res
                    .into_iter()
                    .map(|points| grpc::BatchResult {
                        result: points.into_iter().map(grpc::ScoredPoint::from).collect(),
                        error: None,
                    })
                    .collect(),
                time: 0.0,
                usage: None,
            }))
        }

        async fn query_batch(
            &self,
            request: Request<grpc::QueryBatchPointsInternal>,
        ) -> Result<Response<grpc::QueryBatchResponseInternal>, Status> {
            let grpc::QueryBatchPointsInternal {
                query_points,
                timeout,
                idf_stats,
                ..
            } = request.into_inner();
            let requests: Vec<ShardQueryRequest> = query_points
                .into_iter()
                .map(ShardQueryRequest::try_from)
                .collect::<Result<_, _>>()?;
            if let Some(delay) = self.query_delay {
                tokio::time::sleep(delay).await;
            }
            if idf_stats.is_some() {
                self.search_with_idf_calls.fetch_add(1, Ordering::SeqCst);
            }
            let idf_stats = if self.reject_collect_idf_unimplemented.load(Ordering::SeqCst) {
                None
            } else {
                idf_stats
                    .map(query_idf_stats_from_proto)
                    .transpose()?
                    .map(Arc::new)
            };
            let res = self
                .shard
                .query_batch(
                    Arc::new(requests),
                    &self.search_runtime,
                    timeout.map(Duration::from_secs),
                    idf_stats,
                )
                .measured(AmbientContext::new())
                .await
                .map_err(|err| Status::internal(err.to_string()))?;
            Ok(Response::new(grpc::QueryBatchResponseInternal {
                results: res
                    .into_iter()
                    .map(|response| grpc::QueryResultInternal {
                        intermediate_results: response
                            .into_iter()
                            .map(|points| grpc::IntermediateResult {
                                result: points.into_iter().map(grpc::ScoredPoint::from).collect(),
                            })
                            .collect(),
                    })
                    .collect(),
                time: 0.0,
                hardware_usage: None,
                inference_usage: None,
            }))
        }

        async fn collect_idf_statistics(
            &self,
            request: Request<grpc::CollectIdfStatisticsInternal>,
        ) -> Result<Response<grpc::CollectIdfStatisticsResponseInternal>, Status> {
            self.collect_idf_calls.fetch_add(1, Ordering::SeqCst);
            if self.reject_collect_idf_unimplemented.load(Ordering::SeqCst) {
                return Err(Status::unimplemented("old peer"));
            }
            let grpc::CollectIdfStatisticsInternal {
                idf_stats, timeout, ..
            } = request.into_inner();
            let query_idf = idf_stats
                .map(query_idf_stats_from_proto)
                .transpose()?
                .unwrap_or_default();
            if query_idf.is_empty() {
                self.empty_probe_calls.fetch_add(1, Ordering::SeqCst);
            } else if let Some(delay) = self.collect_idf_delay {
                tokio::time::sleep(delay).await;
            }
            let stats = self
                .shard
                .collect_idf_statistics(
                    Arc::new(query_idf),
                    &self.search_runtime,
                    timeout.map(Duration::from_secs),
                )
                .measured(AmbientContext::new())
                .await
                .map_err(|err| Status::internal(err.to_string()))?
                .unwrap_or_default();
            Ok(Response::new(grpc::CollectIdfStatisticsResponseInternal {
                idf_stats: Some(query_idf_stats_to_proto(&stats)),
                time: 0.0,
                hardware_usage: Some(grpc::HardwareUsage {
                    cpu: Some(7),
                    ..Default::default()
                }),
            }))
        }
    }

    fn make_sparse_idf_config() -> (CollectionConfigInternal, OptimizersConfig) {
        let collection_params = CollectionParams {
            vectors: VectorsConfig::Single(VectorParamsBuilder::new(2, Distance::Dot).build()),
            sparse_vectors: Some(BTreeMap::from([(
                SPARSE_VEC.to_owned(),
                SparseVectorParams {
                    index: None,
                    modifier: Some(Modifier::Idf),
                },
            )])),
            shard_number: NonZeroU32::new(1).unwrap(),
            replication_factor: NonZeroU32::new(2).unwrap(),
            write_consistency_factor: NonZeroU32::new(1).unwrap(),
            ..CollectionParams::empty()
        };
        let optimizers_config = OptimizersConfig::fixture();
        let config = CollectionConfigInternal {
            params: collection_params,
            optimizer_config: optimizers_config.clone(),
            wal_config: WalConfig {
                wal_capacity_mb: 1,
                wal_segments_ahead: 0,
                wal_retain_closed: 1,
            },
            hnsw_config: Default::default(),
            quantization_config: None,
            strict_mode_config: None,
            uuid: None,
            metadata: None,
            created_at: None,
            rescoring_strategy: crate::config::RescoringStrategy::Auto,
        };
        (config, optimizers_config)
    }

    fn sparse_upsert(points: &[(u64, &[u32], &[f32])]) -> OperationWithClockTag {
        let list = points
            .iter()
            .map(|(id, indices, values)| PointStructPersisted {
                id: (*id).into(),
                vector: VectorStructPersisted::Named(HashMap::from([(
                    SPARSE_VEC.to_owned(),
                    VectorPersisted::Sparse(
                        SparseVector::new(indices.to_vec(), values.to_vec()).unwrap(),
                    ),
                )])),
                payload: None,
            })
            .collect();
        OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
            PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(list)),
        ))
    }

    fn delete_points(ids: &[u64]) -> OperationWithClockTag {
        OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
            PointOperations::DeletePoints {
                ids: ids.iter().map(|&id| id.into()).collect(),
            },
        ))
    }

    #[tokio::test]
    async fn majority_sparse_idf_aligns_replica_statistics() {
        let local_dir = Builder::new().prefix("idf_local").tempdir().unwrap();
        let remote_dir = Builder::new().prefix("idf_remote").tempdir().unwrap();

        let (config, optimizers_config) = make_sparse_idf_config();
        let shared_config = Arc::new(RwLock::new(config.clone()));
        let search_runtime = AdaptiveSearchHandle::current_for_tests();

        // Build remote replica as a real LocalShard behind a loopback gRPC server.
        let remote_payload_schema: Arc<SaveOnDisk<PayloadIndexSchema>> = Arc::new(
            SaveOnDisk::load_or_init_default(remote_dir.path().join("payload-schema.json"))
                .unwrap(),
        );
        let remote_local_shard = Arc::new(
            LocalShard::build(
                TEST_SHARD_ID,
                TEST_COLLECTION.to_string(),
                remote_dir.path(),
                Arc::new(RwLock::new(config)),
                Arc::new(SharedStorageConfig::default()),
                remote_payload_schema,
                Handle::current(),
                search_runtime.clone(),
                ResourceBudget::default(),
                optimizers_config.clone(),
            )
            .await
            .unwrap(),
        );

        // Both replicas share identical visible points 1..=6.
        let shared_points: Vec<(u64, &[u32], &[f32])> = vec![
            (1, &[0, 1], &[1.0, 2.0]),
            (2, &[0, 2], &[1.5, 1.0]),
            (3, &[1, 2], &[1.0, 1.0]),
            (4, &[2, 3], &[1.0, 1.0]),
            (5, &[3, 4], &[1.0, 1.0]),
            (6, &[4, 5], &[1.0, 1.0]),
        ];

        // On remote replica, also insert and then delete extra points so its sparse inverted
        // index keeps tombstoned entries (different N and df while visible points are identical).
        let ghost_points: Vec<(u64, &[u32], &[f32])> = (100..115)
            .map(|id| (id, &[0u32, 1u32][..], &[1.0f32, 1.0f32][..]))
            .collect();
        remote_local_shard
            .update(sparse_upsert(&shared_points), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        remote_local_shard
            .update(sparse_upsert(&ghost_points), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let ghost_ids: Vec<u64> = (100..115).collect();
        remote_local_shard
            .update(delete_points(&ghost_ids), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let collect_idf_calls = Arc::new(AtomicUsize::new(0));
        let reject_unimplemented = Arc::new(AtomicBool::new(false));
        let grpc_server = LocalShardGrpcServer {
            shard: Arc::clone(&remote_local_shard),
            search_runtime: search_runtime.clone(),
            collect_idf_calls: Arc::clone(&collect_idf_calls),
            empty_probe_calls: Arc::new(AtomicUsize::new(0)),
            search_with_idf_calls: Arc::new(AtomicUsize::new(0)),
            reject_collect_idf_unimplemented: Arc::clone(&reject_unimplemented),
            collect_idf_delay: None,
            query_delay: None,
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote_addr = listener.local_addr().unwrap();
        let _server_handle = AbortOnDropHandle::new(tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(QdrantServer::new(grpc_server.clone()))
                .add_service(PointsInternalServer::new(grpc_server))
                .serve_with_incoming(TcpIncoming::from(listener)),
        ));

        let channel_service = ChannelService::default();
        channel_service.id_to_address.write().insert(
            REMOTE_PEER_ID,
            format!("http://{remote_addr}").parse().unwrap(),
        );

        let local_payload_schema: Arc<SaveOnDisk<PayloadIndexSchema>> = Arc::new(
            SaveOnDisk::load_or_init_default(local_dir.path().join("payload-schema.json")).unwrap(),
        );
        let replica_set = ShardReplicaSet::build(
            TEST_SHARD_ID,
            None,
            TEST_COLLECTION.to_string(),
            LOCAL_PEER_ID,
            true,
            HashSet::from([REMOTE_PEER_ID]),
            Arc::new(|_, _, _| {}),
            Arc::new(|_, _| {}),
            local_dir.path(),
            Arc::clone(&shared_config),
            optimizers_config,
            Arc::new(SharedStorageConfig::default()),
            local_payload_schema,
            channel_service,
            Handle::current(),
            search_runtime.clone(),
            ResourceBudget::default(),
            Some(ReplicaState::Active),
        )
        .await
        .unwrap();
        replica_set
            .set_replica_state(REMOTE_PEER_ID, ReplicaState::Active)
            .await
            .unwrap();

        // Populate local replica with ONLY the identical shared points (no tombstones).
        replica_set
            .update_local(
                sparse_upsert(&shared_points),
                WaitUntil::Visible,
                None,
                false,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap()
            .unwrap();

        let query_vec = SparseVector::new(vec![0, 1], vec![1.0, 2.0]).unwrap();
        let query_enum = QueryEnum::Nearest(NamedQuery {
            query: VectorInternal::Sparse(query_vec),
            using: Some(SPARSE_VEC.to_owned()),
        });

        let core_req = Arc::new(CoreSearchRequestBatch {
            searches: vec![CoreSearchRequest {
                query: query_enum.clone(),
                filter: None,
                params: None,
                limit: 10,
                offset: 0,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            }],
        });

        // Precondition (reproduces #11502): without aligned IDF stats, local & remote compute
        // different scores for the exact same points, so Resolve::resolve(Majority) drops them all.
        let unaligned_local = replica_set
            .core_search(Arc::clone(&core_req), None, None, true, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let unaligned_remote = remote_local_shard
            .core_search(Arc::clone(&core_req), &search_runtime, None, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        assert_eq!(unaligned_local[0].len(), 3);
        assert_eq!(unaligned_remote[0].len(), 3);
        assert!(
            (unaligned_local[0][0].score - unaligned_remote[0][0].score).abs() > 1e-2,
            "replicas must have diverging local IDF scores to exercise the bug: local={}, remote={}",
            unaligned_local[0][0].score,
            unaligned_remote[0][0].score,
        );
        let unaligned_resolved = Resolve::resolve(
            vec![unaligned_local, unaligned_remote],
            ResolveCondition::Majority,
        );
        assert!(
            unaligned_resolved[0].is_empty(),
            "without alignment, majority resolution drops all points: {unaligned_resolved:?}"
        );

        let shard_query = Arc::new(vec![ShardQueryRequest {
            prefetches: vec![],
            query: Some(ScoringQuery::Vector(query_enum)),
            filter: None,
            score_threshold: None,
            limit: 10,
            offset: 0,
            params: None,
            with_vector: WithVector::Bool(false),
            with_payload: WithPayloadInterface::Bool(false),
            with_prefetch_scores:
                segment::data_types::with_prefetch_scores::WithPrefetchScores::DISABLED,
        }]);

        // 1. Default consistency=1 does NOT incur any CollectIdfStatistics RPC.
        let default_res = replica_set
            .query_batch(Arc::clone(&shard_query), None, None, false, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        assert_eq!(default_res[0][0].len(), 3);
        assert_eq!(collect_idf_calls.load(Ordering::SeqCst), 0);

        // 2. query_batch with consistency=majority aligns IDF stats and preserves all 3 points.
        let majority = Some(ReadConsistency::Type(ReadConsistencyType::Majority));
        let query_res = replica_set
            .query_batch(Arc::clone(&shard_query), majority, None, false, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let query_ids: Vec<_> = query_res[0][0].iter().map(|p| p.id).collect();
        assert_eq!(query_ids, vec![1.into(), 3.into(), 2.into()]);
        assert_eq!(collect_idf_calls.load(Ordering::SeqCst), 1);

        // Verify remote CollectIdfStatistics hardware usage is accumulated on the caller.
        let hw_ctx = AmbientContext::new();
        let _ = replica_set
            .query_batch(Arc::clone(&shard_query), majority, None, false, None)
            .measured(hw_ctx.clone())
            .await
            .unwrap();
        assert!(
            hw_ctx.hw_data()[common::ambient::hw::HwMetric::Cpu] >= 7,
            "remote CollectIdfStatistics hardware usage must be accumulated: cpu={}",
            hw_ctx.hw_data()[common::ambient::hw::HwMetric::Cpu]
        );

        // 3. core_search with consistency=majority aligns IDF stats and matches query_batch scores.
        let search_res = replica_set
            .core_search(Arc::clone(&core_req), majority, None, false, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let search_ids: Vec<_> = search_res[0].iter().map(|p| p.id).collect();
        assert_eq!(search_ids, vec![1.into(), 3.into(), 2.into()]);
        assert_eq!(search_res[0][0].score, query_res[0][0][0].score);

        // 4. Genuine data divergence on point 1 is STILL rejected by resolve.rs score check.
        remote_local_shard
            .update(
                sparse_upsert(&[(1, &[0, 1], &[1.0, 5.0])]),
                WaitUntil::Visible,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let diverged_res = replica_set
            .query_batch(Arc::clone(&shard_query), majority, None, false, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let diverged_ids: Vec<_> = diverged_res[0][0].iter().map(|p| p.id).collect();
        assert_eq!(
            diverged_ids,
            vec![3.into(), 2.into()],
            "point 1 with genuinely different stored vector must still be rejected by majority"
        );

        // 5. Rolling-upgrade fallback: remote returning Unimplemented does not fail the query.
        reject_unimplemented.store(true, Ordering::SeqCst);
        let fallback_res = replica_set
            .query_batch(Arc::clone(&shard_query), majority, None, false, None)
            .measured(AmbientContext::new())
            .await
            .expect("Unimplemented CollectIdfStatistics must fall back cleanly");
        assert!(fallback_res[0][0].is_empty());

        // 6. Corpus-scoped sparse IDF with lossy proto Filter (GeoRadius f64 -> f32) aligns cleanly.
        reject_unimplemented.store(false, Ordering::SeqCst);
        let geo_payload = |id: u64| {
            let mut map = serde_json::Map::new();
            map.insert(
                "loc".to_string(),
                serde_json::json!({ "lat": 20.0, "lon": 10.0 }),
            );
            OperationWithClockTag::from(CollectionUpdateOperations::PayloadOperation(
                crate::operations::payload_ops::PayloadOps::SetPayload(
                    crate::operations::payload_ops::SetPayloadOp {
                        payload: Payload(map),
                        points: Some(vec![id.into()]),
                        filter: None,
                        key: None,
                    },
                ),
            ))
        };
        for id in [1u64, 2, 3] {
            replica_set
                .update_local(geo_payload(id), WaitUntil::Visible, None, false)
                .measured(AmbientContext::new())
                .await
                .unwrap();
            remote_local_shard
                .update(geo_payload(id), WaitUntil::Visible, None)
                .measured(AmbientContext::new())
                .await
                .unwrap();
        }
        // Re-align point 1 on remote so all 3 points match again.
        remote_local_shard
            .update(
                sparse_upsert(&[(1, &[0, 1], &[1.0, 2.0])]),
                WaitUntil::Visible,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let geo_corpus = Filter::new_must(Condition::Field(FieldCondition::new_geo_radius(
            segment::json_path::JsonPath::new("loc"),
            GeoRadius {
                center: GeoPoint::new_unchecked(10.0, 20.0),
                radius: 1000.1_f64.into(),
            },
        )));
        let corpus_query = Arc::new(vec![ShardQueryRequest {
            prefetches: vec![],
            query: Some(ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery {
                query: VectorInternal::Sparse(
                    SparseVector::new(vec![0, 1], vec![1.0, 1.0]).unwrap(),
                ),
                using: Some(SPARSE_VEC.to_owned()),
            }))),
            filter: None,
            score_threshold: None,
            limit: 10,
            offset: 0,
            params: Some(SearchParams {
                idf: Some(IdfParams::Corpus(IdfCorpusParams { corpus: geo_corpus })),
                ..Default::default()
            }),
            with_vector: WithVector::Bool(false),
            with_payload: WithPayloadInterface::Bool(false),
            with_prefetch_scores:
                segment::data_types::with_prefetch_scores::WithPrefetchScores::DISABLED,
        }]);
        let corpus_res = replica_set
            .query_batch(
                Arc::clone(&corpus_query),
                Some(ReadConsistency::Type(ReadConsistencyType::All)),
                None,
                false,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let corpus_ids: Vec<_> = corpus_res[0][0].iter().map(|p| p.id).collect();
        assert_eq!(
            corpus_ids,
            vec![1.into(), 2.into(), 3.into()],
            "GeoRadius corpus filter must stay aligned across proto f64->f32 conversion"
        );

        // 7. Read-rate limit admission check runs before IDF collection and charges only once.
        {
            let mut cfg = shared_config.write().await;
            cfg.strict_mode_config = Some(segment::types::StrictModeConfig {
                enabled: Some(true),
                read_rate_limit: Some(1),
                ..Default::default()
            });
        }
        let calls_before_admitted = collect_idf_calls.load(Ordering::SeqCst);
        let admitted_res = replica_set
            .query_batch(Arc::clone(&shard_query), majority, None, false, None)
            .measured(AmbientContext::new())
            .await
            .expect("first read within budget=1 must succeed (only 1 charge)");
        assert_eq!(admitted_res[0][0].len(), 3);
        assert_eq!(
            collect_idf_calls.load(Ordering::SeqCst),
            calls_before_admitted + 1
        );

        let calls_before_rejected = collect_idf_calls.load(Ordering::SeqCst);
        let rejected = replica_set
            .query_batch(Arc::clone(&shard_query), majority, None, false, None)
            .measured(AmbientContext::new())
            .await;
        assert!(
            matches!(rejected, Err(CollectionError::RateLimitExceeded { .. })),
            "second read with exhausted budget must be rejected: {rejected:?}"
        );
        assert_eq!(
            collect_idf_calls.load(Ordering::SeqCst),
            calls_before_rejected,
            "exhausted read-rate limit must reject before remote CollectIdfStatistics"
        );

        replica_set.stop_gracefully().await;
    }

    #[tokio::test]
    async fn factor_read_preserves_compatible_participants_during_rolling_upgrade() {
        const PEER_A: u64 = 1;
        const PEER_B: u64 = 2;
        const PEER_C: u64 = 3;

        let dir_a = Builder::new().prefix("idf_roll_a").tempdir().unwrap();
        let dir_b = Builder::new().prefix("idf_roll_b").tempdir().unwrap();
        let dir_c = Builder::new().prefix("idf_roll_c").tempdir().unwrap();

        let (config, optimizers_config) = make_sparse_idf_config();
        let shared_config = Arc::new(RwLock::new(config.clone()));
        let search_runtime = AdaptiveSearchHandle::current_for_tests();

        let build_remote_shard = |path: &std::path::Path| {
            let config = config.clone();
            let optimizers_config = optimizers_config.clone();
            let search_runtime = search_runtime.clone();
            let path = path.to_path_buf();
            async move {
                let schema: Arc<SaveOnDisk<PayloadIndexSchema>> = Arc::new(
                    SaveOnDisk::load_or_init_default(path.join("payload-schema.json")).unwrap(),
                );
                Arc::new(
                    LocalShard::build(
                        TEST_SHARD_ID,
                        TEST_COLLECTION.to_string(),
                        &path,
                        Arc::new(RwLock::new(config)),
                        Arc::new(SharedStorageConfig::default()),
                        schema,
                        Handle::current(),
                        search_runtime,
                        ResourceBudget::default(),
                        optimizers_config,
                    )
                    .await
                    .unwrap(),
                )
            }
        };

        let shard_b = build_remote_shard(dir_b.path()).await;
        let shard_c = build_remote_shard(dir_c.path()).await;

        let shared_points: Vec<(u64, &[u32], &[f32])> = vec![
            (1, &[0, 1], &[1.0, 2.0]),
            (2, &[0, 2], &[1.5, 1.0]),
            (3, &[1, 2], &[1.0, 1.0]),
            (4, &[2, 3], &[1.0, 1.0]),
            (5, &[3, 4], &[1.0, 1.0]),
            (6, &[4, 5], &[1.0, 1.0]),
        ];
        for s in [shard_b.as_ref(), shard_c.as_ref()] {
            s.update(sparse_upsert(&shared_points), WaitUntil::Visible, None)
                .measured(AmbientContext::new())
                .await
                .unwrap();
        }
        // Give upgraded remote B tombstoned deletes so B's local IDF differs from A and old peer C.
        let ghost_points: Vec<(u64, &[u32], &[f32])> = (100..115)
            .map(|id| (id, &[0u32, 1u32][..], &[1.0f32, 1.0f32][..]))
            .collect();
        shard_b
            .update(sparse_upsert(&ghost_points), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let ghost_ids: Vec<u64> = (100..115).collect();
        shard_b
            .update(delete_points(&ghost_ids), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let spawn_peer = |shard: Arc<LocalShard>, is_old_peer: bool| {
            let search_runtime = search_runtime.clone();
            async move {
                let search_with_idf_calls = Arc::new(AtomicUsize::new(0));
                let server = LocalShardGrpcServer {
                    shard,
                    search_runtime,
                    collect_idf_calls: Arc::new(AtomicUsize::new(0)),
                    empty_probe_calls: Arc::new(AtomicUsize::new(0)),
                    search_with_idf_calls: Arc::clone(&search_with_idf_calls),
                    reject_collect_idf_unimplemented: Arc::new(AtomicBool::new(is_old_peer)),
                    collect_idf_delay: None,
                    query_delay: None,
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let handle = AbortOnDropHandle::new(tokio::spawn(
                    tonic::transport::Server::builder()
                        .add_service(QdrantServer::new(server.clone()))
                        .add_service(PointsInternalServer::new(server))
                        .serve_with_incoming(TcpIncoming::from(listener)),
                ));
                let uri: tonic::transport::Uri = format!("http://{addr}").parse().unwrap();
                (uri, handle, search_with_idf_calls)
            }
        };

        let (uri_b, _handle_b, b_with_idf) = spawn_peer(Arc::clone(&shard_b), false).await;
        let (uri_c, _handle_c, c_with_idf) = spawn_peer(Arc::clone(&shard_c), true).await;

        let channel_service = ChannelService::default();
        {
            let mut addrs = channel_service.id_to_address.write();
            addrs.insert(PEER_B, uri_b);
            addrs.insert(PEER_C, uri_c);
        }

        let local_payload_schema: Arc<SaveOnDisk<PayloadIndexSchema>> = Arc::new(
            SaveOnDisk::load_or_init_default(dir_a.path().join("payload-schema.json")).unwrap(),
        );
        let replica_set = ShardReplicaSet::build(
            TEST_SHARD_ID,
            None,
            TEST_COLLECTION.to_string(),
            PEER_A,
            true,
            HashSet::from([PEER_B, PEER_C]),
            Arc::new(|_, _, _| {}),
            Arc::new(|_, _| {}),
            dir_a.path(),
            shared_config,
            optimizers_config,
            Arc::new(SharedStorageConfig::default()),
            local_payload_schema,
            channel_service,
            Handle::current(),
            search_runtime,
            ResourceBudget::default(),
            Some(ReplicaState::Active),
        )
        .await
        .unwrap();
        replica_set
            .set_replica_state(PEER_B, ReplicaState::Active)
            .await
            .unwrap();
        replica_set
            .set_replica_state(PEER_C, ReplicaState::Active)
            .await
            .unwrap();

        replica_set
            .update_local(
                sparse_upsert(&shared_points),
                WaitUntil::Visible,
                None,
                false,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let query_enum = QueryEnum::Nearest(NamedQuery {
            query: VectorInternal::Sparse(SparseVector::new(vec![0, 1], vec![1.0, 1.0]).unwrap()),
            using: Some(SPARSE_VEC.to_owned()),
        });
        let shard_query = Arc::new(vec![ShardQueryRequest {
            prefetches: vec![],
            query: Some(ScoringQuery::Vector(query_enum)),
            filter: None,
            score_threshold: None,
            limit: 10,
            offset: 0,
            params: None,
            with_vector: WithVector::Bool(false),
            with_payload: WithPayloadInterface::Bool(false),
            with_prefetch_scores:
                segment::data_types::with_prefetch_scores::WithPrefetchScores::DISABLED,
        }]);

        let factor2 = Some(ReadConsistency::Factor(2));

        // Deterministically select A+B (both ranked ahead of C) and verify that the aligned
        // factor-2 read runs on B with aligned IDF and returns all 3 points.
        let ab_token = (0u64..)
            .map(RoutingToken::from_seed)
            .find(|token| {
                token.peer_key(PEER_A) < token.peer_key(PEER_C)
                    && token.peer_key(PEER_B) < token.peer_key(PEER_C)
            })
            .unwrap();
        let b_before = b_with_idf.load(Ordering::SeqCst);
        let res = replica_set
            .query_batch(
                Arc::clone(&shard_query),
                factor2,
                Some(ab_token),
                false,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        assert_eq!(
            b_with_idf.load(Ordering::SeqCst),
            b_before + 1,
            "deterministic A+B factor-2 read must send aligned idf_stats to B"
        );
        assert_eq!(
            c_with_idf.load(Ordering::SeqCst),
            0,
            "older peer C must never receive aligned idf_stats"
        );
        let ids: Vec<_> = res[0][0].iter().map(|p| p.id).collect();
        assert_eq!(
            ids,
            vec![1.into(), 2.into(), 3.into()],
            "aligned A+B factor-2 read must return all 3 points"
        );

        // Deterministically select A+C (both ranked ahead of B) and verify older peer C falls
        // back to unaligned execution without receiving aligned IDF.
        let ac_token = (0u64..)
            .map(RoutingToken::from_seed)
            .find(|token| {
                token.peer_key(PEER_A) < token.peer_key(PEER_B)
                    && token.peer_key(PEER_C) < token.peer_key(PEER_B)
            })
            .unwrap();
        let b_before = b_with_idf.load(Ordering::SeqCst);
        replica_set
            .query_batch(
                Arc::clone(&shard_query),
                factor2,
                Some(ac_token),
                false,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        assert_eq!(
            b_with_idf.load(Ordering::SeqCst),
            b_before,
            "A+C factor-2 read should fall back to unaligned execution"
        );
        assert_eq!(
            c_with_idf.load(Ordering::SeqCst),
            0,
            "older peer C must never receive aligned idf_stats"
        );

        replica_set.stop_gracefully().await;
    }

    #[tokio::test]
    async fn aligned_search_hedges_to_spare_replica_when_participant_stalls() {
        const PEER_A: u64 = 1;
        const PEER_B: u64 = 2;
        const PEER_C: u64 = 3;

        let dir_a = Builder::new().prefix("idf_hedge_a").tempdir().unwrap();
        let dir_b = Builder::new().prefix("idf_hedge_b").tempdir().unwrap();
        let dir_c = Builder::new().prefix("idf_hedge_c").tempdir().unwrap();

        let (mut config, optimizers_config) = make_sparse_idf_config();
        // Enable fan-out hedging so spare replica C can race a stalled participant during search.
        config.params.read_fan_out_factor = Some(1);
        let shared_config = Arc::new(RwLock::new(config.clone()));
        let search_runtime = AdaptiveSearchHandle::current_for_tests();

        let build_remote_shard = |path: &std::path::Path| {
            let config = config.clone();
            let optimizers_config = optimizers_config.clone();
            let search_runtime = search_runtime.clone();
            let path = path.to_path_buf();
            async move {
                let schema: Arc<SaveOnDisk<PayloadIndexSchema>> = Arc::new(
                    SaveOnDisk::load_or_init_default(path.join("payload-schema.json")).unwrap(),
                );
                Arc::new(
                    LocalShard::build(
                        TEST_SHARD_ID,
                        TEST_COLLECTION.to_string(),
                        &path,
                        Arc::new(RwLock::new(config)),
                        Arc::new(SharedStorageConfig::default()),
                        schema,
                        Handle::current(),
                        search_runtime,
                        ResourceBudget::default(),
                        optimizers_config,
                    )
                    .await
                    .unwrap(),
                )
            }
        };

        let shard_b = build_remote_shard(dir_b.path()).await;
        let shard_c = build_remote_shard(dir_c.path()).await;

        let shared_points: Vec<(u64, &[u32], &[f32])> = vec![
            (1, &[0, 1], &[1.0, 2.0]),
            (2, &[0, 2], &[1.5, 1.0]),
            (3, &[1, 2], &[1.0, 1.0]),
            (4, &[2, 3], &[1.0, 1.0]),
            (5, &[3, 4], &[1.0, 1.0]),
            (6, &[4, 5], &[1.0, 1.0]),
        ];
        for s in [shard_b.as_ref(), shard_c.as_ref()] {
            s.update(sparse_upsert(&shared_points), WaitUntil::Visible, None)
                .measured(AmbientContext::new())
                .await
                .unwrap();
        }
        // Give remote C tombstoned deletes so A and C diverge unless C also receives aligned IDF.
        let ghost_points: Vec<(u64, &[u32], &[f32])> = (100..115)
            .map(|id| (id, &[0u32, 1u32][..], &[1.0f32, 1.0f32][..]))
            .collect();
        shard_c
            .update(sparse_upsert(&ghost_points), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
        let ghost_ids: Vec<u64> = (100..115).collect();
        shard_c
            .update(delete_points(&ghost_ids), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let spawn_peer = |shard: Arc<LocalShard>,
                          collect_idf_delay: Option<Duration>,
                          query_delay: Option<Duration>| {
            let search_runtime = search_runtime.clone();
            async move {
                let empty_probe_calls = Arc::new(AtomicUsize::new(0));
                let search_with_idf_calls = Arc::new(AtomicUsize::new(0));
                let server = LocalShardGrpcServer {
                    shard,
                    search_runtime,
                    collect_idf_calls: Arc::new(AtomicUsize::new(0)),
                    empty_probe_calls: Arc::clone(&empty_probe_calls),
                    search_with_idf_calls: Arc::clone(&search_with_idf_calls),
                    reject_collect_idf_unimplemented: Arc::new(AtomicBool::new(false)),
                    collect_idf_delay,
                    query_delay,
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let handle = AbortOnDropHandle::new(tokio::spawn(
                    tonic::transport::Server::builder()
                        .add_service(QdrantServer::new(server.clone()))
                        .add_service(PointsInternalServer::new(server))
                        .serve_with_incoming(TcpIncoming::from(listener)),
                ));
                let uri: tonic::transport::Uri = format!("http://{addr}").parse().unwrap();
                (uri, empty_probe_calls, search_with_idf_calls, handle)
            }
        };

        // B answers CollectIdfStatistics quickly, while C delays non-empty stats collection so
        // A+B deterministically supply alignment statistics and C remains a spare replica.
        // B then stalls on query_batch well past our 1s timeout.
        let (uri_b, _b_empty_probes, _b_with_idf, _handle_b) =
            spawn_peer(Arc::clone(&shard_b), None, Some(Duration::from_secs(5))).await;
        let (uri_c, c_empty_probes, c_with_idf, _handle_c) = spawn_peer(
            Arc::clone(&shard_c),
            Some(Duration::from_millis(200)),
            None,
        )
        .await;

        let channel_service = ChannelService::default();
        {
            let mut addrs = channel_service.id_to_address.write();
            addrs.insert(PEER_B, uri_b);
            addrs.insert(PEER_C, uri_c);
        }

        let local_payload_schema: Arc<SaveOnDisk<PayloadIndexSchema>> = Arc::new(
            SaveOnDisk::load_or_init_default(dir_a.path().join("payload-schema.json")).unwrap(),
        );
        let replica_set = ShardReplicaSet::build(
            TEST_SHARD_ID,
            None,
            TEST_COLLECTION.to_string(),
            PEER_A,
            true,
            HashSet::from([PEER_B, PEER_C]),
            Arc::new(|_, _, _| {}),
            Arc::new(|_, _| {}),
            dir_a.path(),
            shared_config,
            optimizers_config,
            Arc::new(SharedStorageConfig::default()),
            local_payload_schema,
            channel_service,
            Handle::current(),
            search_runtime,
            ResourceBudget::default(),
            Some(ReplicaState::Active),
        )
        .await
        .unwrap();
        replica_set
            .set_replica_state(PEER_B, ReplicaState::Active)
            .await
            .unwrap();
        replica_set
            .set_replica_state(PEER_C, ReplicaState::Active)
            .await
            .unwrap();

        replica_set
            .update_local(
                sparse_upsert(&shared_points),
                WaitUntil::Visible,
                None,
                false,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let query_enum = QueryEnum::Nearest(NamedQuery {
            query: VectorInternal::Sparse(SparseVector::new(vec![0, 1], vec![1.0, 1.0]).unwrap()),
            using: Some(SPARSE_VEC.to_owned()),
        });
        let shard_query = Arc::new(vec![ShardQueryRequest {
            prefetches: vec![],
            query: Some(ScoringQuery::Vector(query_enum)),
            filter: None,
            score_threshold: None,
            limit: 10,
            offset: 0,
            params: None,
            with_vector: WithVector::Bool(false),
            with_payload: WithPayloadInterface::Bool(false),
            with_prefetch_scores:
                segment::data_types::with_prefetch_scores::WithPrefetchScores::DISABLED,
        }]);

        // Even when B stalls for 5s during search, fan-out hedging reaches spare C and completes
        // well within the 1s timeout with aligned scores across A and C.
        let res = replica_set
            .query_batch(
                Arc::clone(&shard_query),
                Some(ReadConsistency::Factor(2)),
                None,
                false,
                Some(Duration::from_secs(1)),
            )
            .measured(AmbientContext::new())
            .await
            .expect("hedging to spare replica C must complete before timeout");
        let ids: Vec<_> = res[0][0].iter().map(|p| p.id).collect();
        assert_eq!(ids, vec![1.into(), 2.into(), 3.into()]);
        assert_eq!(
            c_empty_probes.load(Ordering::SeqCst),
            1,
            "spare replica C must receive an empty compatibility probe before aligned search"
        );
        assert_eq!(
            c_with_idf.load(Ordering::SeqCst),
            1,
            "spare replica C must execute the aligned search"
        );

        replica_set.stop_gracefully().await;
    }
}
