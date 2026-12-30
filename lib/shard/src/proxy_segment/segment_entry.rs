use std::cmp;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ahash::{AHashMap, AHashSet};
use common::types::{DeferredBehavior, TelemetryDetail};
use segment::common::Flusher;
use segment::common::operation_error::{OperationError, OperationResult, SegmentFailedState};
use segment::data_types::build_index_result::BuildFieldIndexResult;
use segment::data_types::facets::{FacetParams, FacetValue};
use segment::data_types::filter_user::FilterUser;
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::order_by::OrderValue;
use segment::data_types::query_context::{FormulaContext, QueryContext, SegmentQueryContext};
use segment::data_types::segment_record::{SegmentRecord, SegmentRecordRaw};
use segment::data_types::vector_name_config::VectorNameConfig;
use segment::data_types::vectors::{QueryVector, VectorInternal};
use segment::entry::StorageSegmentEntry;
use segment::entry::entry_point::{NonAppendableSegmentEntry, ReadSegmentEntry, SegmentEntry};
use segment::index::field_index::full_text_index::Bm25Params;
use segment::index::field_index::{CardinalityEstimation, FieldIndex};
use segment::json_path::JsonPath;
use segment::telemetry::SegmentTelemetry;
use segment::types::*;
use uuid::Uuid;

use super::{ProxyDeletedPoint, ProxyIndexChange, ProxySegment};
use crate::locked_segment::LockedSegment;

impl ProxySegment {
    /// Shared preamble of `retrieve` and `retrieve_raw`: strip any vector
    /// names that the proxy intends to delete or replace with a different
    /// schema, and drop proxy-deleted points, before delegating to the
    /// wrapped segment.
    fn redact_and_filter_for_retrieve<'a>(
        &self,
        with_vector: &'a WithVector,
        point_ids: &[PointIdType],
    ) -> (std::borrow::Cow<'a, WithVector>, Vec<PointIdType>) {
        let with_vector = self
            .pending_changes
            .vector_name_changes()
            .redact_with_vector(with_vector, &self.wrapped_config);
        let filtered_point_ids = point_ids
            .iter()
            .copied()
            .filter(|id| !self.pending_changes.deleted_points().contains_key(id))
            .collect();
        (with_vector, filtered_point_ids)
    }

    /// Restate the wrapped segment's info as the proxy's own: drop stale vector
    /// data, and net out the points and vectors the proxy has deleted.
    ///
    /// Takes the wrapped info rather than fetching it, so both
    /// [`SegmentEntry::info`] (which needs `index_schema`, and can fail) and
    /// [`SegmentEntry::size_info`] (which cannot) can share it.
    /// The wrapped segment's index schema with the pending index changes
    /// applied, as [`ReadSegmentEntry::get_indexed_fields`] applies them.
    /// Without this, collection info kept listing an index deleted while the
    /// segment was proxied, and left out one created then, until the
    /// optimization finished.
    fn pending_index_schema(
        &self,
        mut schema: HashMap<PayloadKeyType, PayloadIndexInfo>,
    ) -> HashMap<PayloadKeyType, PayloadIndexInfo> {
        for (field_name, change) in self.pending_changes.index_changes().iter_unordered() {
            let current = schema
                .get(field_name)
                .cloned()
                .and_then(|info| PayloadFieldSchema::try_from(info).ok());
            match change {
                ProxyIndexChange::Create(field_schema, _) => {
                    if current.as_ref() != Some(field_schema) {
                        // Not built here: the optimized segment indexes its points.
                        schema.insert(
                            field_name.to_owned(),
                            PayloadIndexInfo::new(field_schema.to_owned(), 0),
                        );
                    }
                }
                ProxyIndexChange::Delete(_) => {
                    schema.remove(field_name);
                }
                ProxyIndexChange::DeleteIfIncompatible(_, field_schema) => {
                    if current.is_some_and(|current| &current != field_schema) {
                        schema.remove(field_name);
                    }
                }
            }
        }
        schema
    }

    fn adjusted_info(&self, wrapped_info: SegmentInfo) -> SegmentInfo {
        // Remove vector-data entries for names that the proxy has deleted or
        // superseded with a different schema — their counts and size reflect
        // the old, stale storage and should not be surfaced.
        let mut vector_data = wrapped_info.vector_data;
        let mut removed_num_vectors = 0usize;
        let mut removed_num_indexed = 0usize;
        let mut removed_num_deleted = 0usize;
        vector_data.retain(|name, info| {
            if self
                .pending_changes
                .vector_name_changes()
                .is_wrapped_data_stale(name)
            {
                removed_num_vectors += info.num_vectors;
                removed_num_indexed += info.num_indexed_vectors;
                removed_num_deleted += info.num_deleted_vectors;
                false
            } else {
                true
            }
        });

        let vector_name_count = vector_data.len();
        let deleted_points_count = self.pending_changes.deleted_points().len();

        // Best estimate: start from wrapped aggregate, subtract what we just
        // removed (stale vectors) and what the proxy deleted (per-point
        // deletions × remaining vector names).
        let num_vectors = wrapped_info
            .num_vectors
            .saturating_sub(removed_num_vectors)
            .saturating_sub(deleted_points_count * vector_name_count);

        let num_indexed_vectors = if wrapped_info.segment_type == SegmentType::Indexed {
            wrapped_info
                .num_indexed_vectors
                .saturating_sub(removed_num_indexed)
                .saturating_sub(deleted_points_count * vector_name_count)
        } else {
            0
        };

        let num_deleted_vectors = wrapped_info
            .num_deleted_vectors
            .saturating_sub(removed_num_deleted)
            + deleted_points_count * vector_name_count;

        SegmentInfo {
            uuid: wrapped_info.uuid,
            segment_type: SegmentType::Special,
            num_vectors,
            num_indexed_vectors,
            num_points: self.available_point_count(),
            num_deferred_points: Some(self.deferred_point_count()),
            num_deleted_deferred_points: wrapped_info.num_deleted_deferred_points.map(
                |num_deleted_deferred_points| {
                    num_deleted_deferred_points.saturating_add(self.deleted_deferred_count)
                },
            ),
            num_deleted_vectors,
            vectors_size_bytes: wrapped_info.vectors_size_bytes,
            payloads_size_bytes: wrapped_info.payloads_size_bytes,
            ram_usage_bytes: wrapped_info.ram_usage_bytes,
            disk_usage_bytes: wrapped_info.disk_usage_bytes,
            is_appendable: false,
            index_schema: self.pending_index_schema(wrapped_info.index_schema),
            vector_data,
            payload_storage_io_backend: wrapped_info.payload_storage_io_backend,
            deferred_internal_id: wrapped_info.deferred_internal_id,
        }
    }

    /// The `points` not marked for deletion in this proxy.
    fn without_deleted_here(&self, points: &[PointAtOffset]) -> Vec<PointAtOffset> {
        let deleted_points = self.pending_changes.deleted_points();
        points
            .iter()
            .filter(|point| !deleted_points.contains_key(&point.id))
            .copied()
            .collect()
    }
}

impl ReadSegmentEntry for ProxySegment {
    fn is_proxy(&self) -> bool {
        true
    }

    fn point_version(&self, point_id: PointIdType) -> Option<SeqNumberType> {
        // Use wrapped segment version, if absent we have no version at all
        let wrapped_version = self.wrapped_segment.get().read().point_version(point_id)?;

        // Ignore point from wrapped segment if already marked for deletion with newer version
        // By `point_version` semantics we don't expect to get a version if the point
        // is deleted. This also prevents `move_if_exists` from moving an old point
        // into the write segment again.
        if self
            .pending_changes
            .deleted_points()
            .get(&point_id)
            .is_some_and(|delete| wrapped_version <= delete.local_version)
        {
            return None;
        }

        Some(wrapped_version)
    }

    fn search_batch(
        &self,
        vector_name: &VectorName,
        vectors: &[&QueryVector],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPoint>>> {
        // If the search target is a vector that the proxy queues for deletion
        // or schema replacement, the wrapped segment's storage is stale (or
        // would error on a dimensionality mismatch). Short-circuit to an
        // empty result-per-query batch — semantically the new vector has no
        // points indexed in this segment yet.
        if self
            .pending_changes
            .vector_name_changes()
            .is_wrapped_data_stale(vector_name)
        {
            return Ok(vec![Vec::new(); vectors.len()]);
        }

        // Strip any vector names that the proxy intends to delete or replace
        // with a different schema, so the wrapped segment doesn't return
        // stale data for them. `Cow::Borrowed` in the common case.
        let with_vector = self
            .pending_changes
            .vector_name_changes()
            .redact_with_vector(with_vector, &self.wrapped_config);
        let with_vector = with_vector.as_ref();

        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        // Some point might be deleted after temporary segment creation
        // We need to prevent them from being found by search request
        // That is why we need to pass additional filter for deleted points
        let do_update_filter = !self.pending_changes.deleted_points().is_empty();

        let wrapped_results = if do_update_filter {
            // If we are wrapping a segment with deleted points,
            // we can make this hack of replacing deleted_points of the wrapped_segment
            // with our proxied deleted_points, do avoid additional filter creation
            if let Some(deleted_points) = self.deleted_mask.as_ref() {
                let query_context_with_deleted =
                    query_context.fork().with_deleted_points(deleted_points);

                self.wrapped_segment.get().read().search_batch(
                    vector_name,
                    vectors,
                    with_payload,
                    with_vector,
                    filter.as_deref(),
                    top,
                    params,
                    &query_context_with_deleted,
                )?
            } else {
                let wrapped_filter = Self::add_deleted_points_condition_to_filter(
                    filter,
                    self.pending_changes.deleted_points().keys().copied(),
                );

                self.wrapped_segment.get().read().search_batch(
                    vector_name,
                    vectors,
                    with_payload,
                    with_vector,
                    Some(&wrapped_filter),
                    top,
                    params,
                    query_context,
                )?
            }
        } else {
            self.wrapped_segment.get().read().search_batch(
                vector_name,
                vectors,
                with_payload,
                with_vector,
                filter.as_deref(),
                top,
                params,
                query_context,
            )?
        };
        Ok(wrapped_results)
    }

    /// Resolved by the wrapped segment, in the view `search_batch` gives it: a search on a stale
    /// vector doesn't evaluate the filter, and the filter is redacted the same way. Proxy
    /// deletions are left out of the resolved points: `search_batch` still applies them on top,
    /// through the deleted mask or a `must_not` of their ids.
    ///
    /// The points are only guaranteed valid while the wrapped segment doesn't change. It doesn't
    /// while this proxy is installed and read-locked: changes reach it only through
    /// `propagate_to_wrapped`, which holds this proxy's write lock. A search still holding this
    /// proxy after it was unwrapped can see the wrapped segment change between this call and its
    /// search, and then search with points resolved just before the change.
    fn share_filter(
        &self,
        filter: &Filter,
        users: &[FilterUser<'_>],
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Option<Filter>> {
        let vector_name_changes = self.pending_changes.vector_name_changes();

        // `search_batch` returns nothing for these without evaluating the filter
        let users: Vec<FilterUser<'_>> = users
            .iter()
            .filter(|user| !vector_name_changes.is_wrapped_data_stale(user.vector_name))
            .copied()
            .collect();
        if users.len() < 2 {
            return Ok(None);
        }

        let filter = vector_name_changes.redact_filter(filter);

        self.wrapped_segment
            .get()
            .read()
            .share_filter(&filter, &users, query_context)
    }

    fn score_bm25(
        &self,
        field: PayloadKeyTypeRef,
        terms: &[String],
        params: Bm25Params,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        top: usize,
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Vec<ScoredPoint>> {
        // Like `search_batch` on a stale vector: the index the proxy presents
        // for `field` is not the wrapped one, and holds no points here yet.
        if self.is_wrapped_index_stale(field) {
            return Ok(Vec::new());
        }

        // Same exclusions as `search_batch`: redacted vector names, and points
        // deleted after the proxy was created. The text statistics in
        // `query_context` still count those points, as they do for every
        // proxy, see `fill_query_context`.
        let with_vector = self
            .pending_changes
            .vector_name_changes()
            .redact_with_vector(with_vector, &self.wrapped_config);
        let with_vector = with_vector.as_ref();

        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        let wrapped = self.wrapped_segment.get();
        let wrapped = wrapped.read();
        if self.pending_changes.deleted_points().is_empty() {
            return wrapped.score_bm25(
                field,
                terms,
                params,
                with_payload,
                with_vector,
                filter.as_deref(),
                top,
                query_context,
            );
        }
        if let Some(deleted_points) = self.deleted_mask.as_ref() {
            let query_context_with_deleted =
                query_context.fork().with_deleted_points(deleted_points);
            wrapped.score_bm25(
                field,
                terms,
                params,
                with_payload,
                with_vector,
                filter.as_deref(),
                top,
                &query_context_with_deleted,
            )
        } else {
            let wrapped_filter = Self::add_deleted_points_condition_to_filter(
                filter,
                self.pending_changes.deleted_points().keys().copied(),
            );
            wrapped.score_bm25(
                field,
                terms,
                params,
                with_payload,
                with_vector,
                Some(&wrapped_filter),
                top,
                query_context,
            )
        }
    }

    fn rescore_with_formula(
        &self,
        formula_ctx: Arc<FormulaContext>,
    ) -> OperationResult<Vec<ScoredPoint>> {
        // Run rescore in wrapped segment
        let wrapped_results = self
            .wrapped_segment
            .get()
            .read()
            .rescore_with_formula(formula_ctx)?;

        let result = {
            if self.pending_changes.deleted_points().is_empty() {
                wrapped_results
            } else {
                wrapped_results
                    .into_iter()
                    .filter(|point| {
                        !self
                            .pending_changes
                            .deleted_points()
                            .contains_key(&point.id)
                    })
                    .collect()
            }
        };

        Ok(result)
    }

    fn vector(
        &self,
        vector_name: &VectorName,
        point_id: PointIdType,
    ) -> OperationResult<Option<VectorInternal>> {
        self.vector_with_behavior(vector_name, point_id, DeferredBehavior::VisibleOnly)
    }

    fn vector_with_behavior(
        &self,
        vector_name: &VectorName,
        point_id: PointIdType,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Option<VectorInternal>> {
        // The proxy queues a delete or schema-superseding create for this
        // vector — the wrapped's stored data is no longer authoritative.
        // Treat the lookup as if the point had no value for this vector.
        // `all_vectors` enumerates names and skips `None`s, so this also
        // hides stale entries from the per-point vector dump.
        if self
            .pending_changes
            .vector_name_changes()
            .is_wrapped_data_stale(vector_name)
        {
            return Ok(None);
        }

        if self
            .pending_changes
            .deleted_points()
            .contains_key(&point_id)
        {
            Ok(None)
        } else {
            self.wrapped_segment.get().read().vector_with_behavior(
                vector_name,
                point_id,
                deferred_behavior,
            )
        }
    }

    fn all_vectors(&self, point_id: PointIdType) -> OperationResult<NamedVectors<'_>> {
        let mut result = NamedVectors::default();
        let wrapped = self.wrapped_segment.get();
        let wrapped_guard = wrapped.read();
        let config = wrapped_guard.config();

        // Tip: self.vector already handles dropped vector names
        let vector_names: Vec<_> = config
            .vector_data
            .keys()
            .chain(config.sparse_vector_data.keys())
            .cloned()
            .collect();

        // Must drop wrapped guard to prevent self-deadlock in `vector()` function below
        drop(wrapped_guard);

        for vector_name in vector_names {
            if let Some(vector) =
                self.vector_with_behavior(&vector_name, point_id, DeferredBehavior::VisibleOnly)?
            {
                result.insert(vector_name, vector);
            }
        }
        Ok(result)
    }

    fn payload(&self, point_id: PointIdType) -> OperationResult<Payload> {
        if self
            .pending_changes
            .deleted_points()
            .contains_key(&point_id)
        {
            Ok(Payload::default())
        } else {
            self.wrapped_segment.get().read().payload(point_id)
        }
    }

    fn retrieve(
        &self,
        point_ids: &[PointIdType],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecord>> {
        let (with_vector, filtered_point_ids) =
            self.redact_and_filter_for_retrieve(with_vector, point_ids);
        self.wrapped_segment.get().read().retrieve(
            &filtered_point_ids,
            with_payload,
            with_vector.as_ref(),
            is_stopped,
            deferred_behavior,
        )
    }

    /// Like [`Self::retrieve`]: the wrapped segment's records, with the vectors
    /// redacted and without the points marked for deletion here.
    fn retrieve_at(
        &self,
        points: &[PointAtOffset],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecord>> {
        let with_vector = self
            .pending_changes
            .vector_name_changes()
            .redact_with_vector(with_vector, &self.wrapped_config);
        let points = self.without_deleted_here(points);
        self.wrapped_segment.get().read().retrieve_at(
            &points,
            with_payload,
            with_vector.as_ref(),
            is_stopped,
            deferred_behavior,
        )
    }

    /// The wrapped segment's scores, without the points marked for deletion here.
    fn rescore_at(
        &self,
        vector_name: &VectorName,
        query_vector: &QueryVector,
        points: &[PointAtOffset],
        top: usize,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Vec<ScoredPoint>> {
        // Same as `search_batch`: the wrapped vector is being deleted or replaced, so it holds
        // no point of the new vector
        if self
            .pending_changes
            .vector_name_changes()
            .is_wrapped_data_stale(vector_name)
        {
            return Ok(Vec::new());
        }
        let with_vector = self
            .pending_changes
            .vector_name_changes()
            .redact_with_vector(with_vector, &self.wrapped_config);
        let points = self.without_deleted_here(points);
        self.wrapped_segment.get().read().rescore_at(
            vector_name,
            query_vector,
            &points,
            top,
            with_payload,
            with_vector.as_ref(),
            query_context,
        )
    }

    fn retrieve_raw(
        &self,
        point_ids: &[PointIdType],
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecordRaw>> {
        let (with_vector, filtered_point_ids) =
            self.redact_and_filter_for_retrieve(with_vector, point_ids);
        self.wrapped_segment.get().read().retrieve_raw(
            &filtered_point_ids,
            with_vector.as_ref(),
            is_stopped,
            deferred_behavior,
        )
    }

    fn read_filtered<'a>(
        &'a self,
        offset: Option<PointIdType>,
        limit: Option<usize>,
        filter: Option<&'a Filter>,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<PointIdType>> {
        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        if self.pending_changes.deleted_points().is_empty() {
            self.wrapped_segment.get().read().read_filtered(
                offset,
                limit,
                filter.as_deref(),
                is_stopped,
                deferred_behavior,
            )
        } else {
            let wrapped_filter = Self::add_deleted_points_condition_to_filter(
                filter,
                self.pending_changes.deleted_points().keys().copied(),
            );
            self.wrapped_segment.get().read().read_filtered(
                offset,
                limit,
                Some(&wrapped_filter),
                is_stopped,
                deferred_behavior,
            )
        }
    }

    fn read_ordered_filtered<'a>(
        &'a self,
        limit: Option<usize>,
        filter: Option<&'a Filter>,
        order_by: &'a segment::data_types::order_by::OrderBy,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Vec<(OrderValue, PointIdType)>> {
        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        let read_points = if self.pending_changes.deleted_points().is_empty() {
            self.wrapped_segment.get().read().read_ordered_filtered(
                limit,
                filter.as_deref(),
                order_by,
                is_stopped,
                deferred_behavior,
            )?
        } else {
            let wrapped_filter = Self::add_deleted_points_condition_to_filter(
                filter,
                self.pending_changes.deleted_points().keys().copied(),
            );
            self.wrapped_segment.get().read().read_ordered_filtered(
                limit,
                Some(&wrapped_filter),
                order_by,
                is_stopped,
                deferred_behavior,
            )?
        };
        Ok(read_points)
    }

    fn read_random_filtered<'a>(
        &'a self,
        limit: usize,
        filter: Option<&'a Filter>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointIdType>> {
        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        if self.pending_changes.deleted_points().is_empty() {
            self.wrapped_segment.get().read().read_random_filtered(
                limit,
                filter.as_deref(),
                is_stopped,
            )
        } else {
            let wrapped_filter = Self::add_deleted_points_condition_to_filter(
                filter,
                self.pending_changes.deleted_points().keys().copied(),
            );
            self.wrapped_segment.get().read().read_random_filtered(
                limit,
                Some(&wrapped_filter),
                is_stopped,
            )
        }
    }

    /// Read points in [from; to) range
    fn read_range(&self, from: Option<PointIdType>, to: Option<PointIdType>) -> Vec<PointIdType> {
        let read_points = self.wrapped_segment.get().read().read_range(from, to);
        if self.pending_changes.deleted_points().is_empty() {
            read_points
        } else {
            read_points
                .into_iter()
                .filter(|idx| !self.pending_changes.deleted_points().contains_key(idx))
                .collect()
        }
    }

    fn unique_values(
        &self,
        key: &JsonPath,
        filter: Option<&Filter>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<BTreeSet<FacetValue>> {
        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));
        let values =
            self.wrapped_segment
                .get()
                .read()
                .unique_values(key, filter.as_deref(), is_stopped)?;
        Ok(values)
    }

    fn facet(
        &self,
        request: &FacetParams,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashMap<FacetValue, usize>> {
        let filter = request
            .filter
            .as_ref()
            .map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        let hits = if self.pending_changes.deleted_points().is_empty() {
            match filter {
                // No filter, or filter unchanged — use original request as-is.
                None | Some(std::borrow::Cow::Borrowed(_)) => self
                    .wrapped_segment
                    .get()
                    .read()
                    .facet(request, is_stopped)?,
                // Filter was redacted — build a new request with the owned filter.
                Some(std::borrow::Cow::Owned(f)) => {
                    let new_request = FacetParams {
                        filter: Some(f),
                        ..request.clone()
                    };
                    self.wrapped_segment
                        .get()
                        .read()
                        .facet(&new_request, is_stopped)?
                }
            }
        } else {
            let wrapped_filter = Self::add_deleted_points_condition_to_filter(
                filter,
                self.pending_changes.deleted_points().keys().copied(),
            );
            let new_request = FacetParams {
                filter: Some(wrapped_filter),
                ..request.clone()
            };
            self.wrapped_segment
                .get()
                .read()
                .facet(&new_request, is_stopped)?
        };

        Ok(hits)
    }

    fn has_point(&self, point_id: PointIdType, deferred_behavior: DeferredBehavior) -> bool {
        !self
            .pending_changes
            .deleted_points()
            .contains_key(&point_id)
            && self
                .wrapped_segment
                .get()
                .read()
                .has_point(point_id, deferred_behavior)
    }

    fn has_points(
        &self,
        point_ids: &[PointIdType],
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashSet<PointIdType>> {
        let mut held = self
            .wrapped_segment
            .get()
            .read()
            .has_points(point_ids, deferred_behavior)?;
        let deleted_points = self.pending_changes.deleted_points();
        held.retain(|point_id| !deleted_points.contains_key(point_id));
        Ok(held)
    }

    /// Like [`Self::point_version`]: the wrapped segment's versions, without
    /// those already marked for deletion at a newer version.
    fn point_versions(
        &self,
        point_ids: &[PointIdType],
    ) -> OperationResult<AHashMap<PointIdType, SeqNumberType>> {
        let mut versions = self
            .wrapped_segment
            .get()
            .read()
            .point_versions(point_ids)?;
        let deleted_points = self.pending_changes.deleted_points();
        versions.retain(|point_id, version| {
            !deleted_points
                .get(point_id)
                .is_some_and(|delete| *version <= delete.local_version)
        });
        Ok(versions)
    }

    fn is_empty(&self) -> bool {
        self.wrapped_segment.get().read().is_empty()
    }

    fn available_point_count(&self) -> usize {
        let deleted_points_count = self.pending_changes.deleted_points().len();
        let wrapped_segment_count = self.wrapped_segment.get().read().available_point_count();
        wrapped_segment_count.saturating_sub(deleted_points_count)
    }

    fn available_point_count_without_deferred(&self) -> usize {
        let wrapped_segment_visible_count = self
            .wrapped_segment
            .get()
            .read()
            .available_point_count_without_deferred();

        // Amount of visible points that are deleted in this proxy.
        let deleted_visible = self
            .pending_changes
            .deleted_points()
            .len()
            .saturating_sub(self.deleted_deferred_count);

        wrapped_segment_visible_count.saturating_sub(deleted_visible)
    }

    fn deleted_point_count(&self) -> usize {
        self.wrapped_segment.get().read().deleted_point_count()
            + self.pending_changes.deleted_points().len()
    }

    fn available_vectors_size_in_bytes(&self, vector_name: &VectorName) -> OperationResult<usize> {
        // Stale vectors contribute zero bytes to the size estimate: the
        // wrapped's storage is doomed to be discarded by the optimiser, and
        // any new schema has no points indexed in this segment yet. Also
        // avoids calling into the wrapped with a name whose query may now
        // mean a different shape.
        if self
            .pending_changes
            .vector_name_changes()
            .is_wrapped_data_stale(vector_name)
        {
            return Ok(0);
        }

        let wrapped_segment = self.wrapped_segment.get();
        let wrapped_segment_guard = wrapped_segment.read();
        let wrapped_size = wrapped_segment_guard.available_vectors_size_in_bytes(vector_name)?;
        let wrapped_count = wrapped_segment_guard.available_point_count();
        drop(wrapped_segment_guard);

        let stored_points = wrapped_count;
        // because we don't know the exact size of deleted vectors, we assume that they are the same avg size as the wrapped ones
        if stored_points > 0 {
            let deleted_points_count = self.pending_changes.deleted_points().len();
            let available_points = stored_points.saturating_sub(deleted_points_count);
            Ok(
                ((wrapped_size as u128) * available_points as u128 / stored_points as u128)
                    as usize,
            )
        } else {
            Ok(0)
        }
    }

    fn max_available_vectors_size_in_bytes(&self) -> OperationResult<usize> {
        // Per-name sizes are adjusted for stale vectors and pending deletes, so take
        // the max over `available_vectors_size_in_bytes` rather than the wrapped's max.
        let mut max_size = 0;
        for vector_name in self.vector_names() {
            let inner_size = self.available_vectors_size_in_bytes(&vector_name)?;
            max_size = cmp::max(max_size, inner_size);
        }
        Ok(max_size)
    }

    fn estimate_point_count<'a>(
        &'a self,
        filter: Option<&'a Filter>,
    ) -> OperationResult<CardinalityEstimation> {
        let filter = filter.map(|f| self.pending_changes.vector_name_changes().redact_filter(f));

        let deleted_point_count = self
            .pending_changes
            .deleted_points()
            .len()
            .saturating_sub(self.deleted_deferred_count);

        let (wrapped_segment_est, total_wrapped_size) = {
            let wrapped_segment = self.wrapped_segment.get();
            let wrapped_segment_guard = wrapped_segment.read();
            (
                wrapped_segment_guard.estimate_point_count(filter.as_deref())?,
                wrapped_segment_guard.available_point_count_without_deferred(),
            )
        };

        let expected_deleted_count = if total_wrapped_size > 0 {
            (wrapped_segment_est.exp as f64
                * (deleted_point_count as f64 / total_wrapped_size as f64)) as usize
        } else {
            0
        };

        let CardinalityEstimation {
            primary_clauses,
            min,
            exp,
            max,
        } = wrapped_segment_est;

        Ok(CardinalityEstimation {
            primary_clauses,
            min: min.saturating_sub(deleted_point_count),
            exp: exp.saturating_sub(expected_deleted_count),
            max,
        })
    }

    fn segment_uuid(&self) -> Uuid {
        self.wrapped_segment.get().read().segment_uuid()
    }

    fn segment_type(&self) -> SegmentType {
        SegmentType::Special
    }

    fn size_info(&self) -> SegmentInfo {
        // Same proxy adjustments as `info`, over the wrapped segment's size
        // info. Uses `size_info` rather than `info` so it stays infallible:
        // only `info`'s `index_schema` can fail to compute.
        self.adjusted_info(self.wrapped_segment.get().read().size_info())
    }

    fn info(&self) -> OperationResult<SegmentInfo> {
        let wrapped_info = self.wrapped_segment.get().read().info()?;
        Ok(self.adjusted_info(wrapped_info))
    }

    fn config(&self) -> &SegmentConfig {
        &self.wrapped_config
    }

    fn is_appendable(&self) -> bool {
        false
    }

    fn get_indexed_fields(&self) -> HashMap<PayloadKeyType, PayloadFieldSchema> {
        let mut indexed_fields = self.wrapped_segment.get().read().get_indexed_fields();

        for (field_name, change) in self.pending_changes.index_changes().iter_unordered() {
            match change {
                ProxyIndexChange::Create(schema, _) => {
                    indexed_fields.insert(field_name.to_owned(), schema.to_owned());
                }
                ProxyIndexChange::Delete(_) => {
                    indexed_fields.remove(field_name);
                }
                ProxyIndexChange::DeleteIfIncompatible(_, schema) => {
                    if let Some(existing_schema) = indexed_fields.get(field_name)
                        && existing_schema != schema
                    {
                        indexed_fields.remove(field_name);
                    }
                }
            }
        }

        indexed_fields
    }

    fn vector_names(&self) -> Vec<VectorNameBuf> {
        self.wrapped_segment.get().read().vector_names()
    }

    fn get_telemetry_data(&self, detail: TelemetryDetail) -> OperationResult<SegmentTelemetry> {
        self.wrapped_segment.get().read().get_telemetry_data(detail)
    }

    fn fill_query_context(&self, query_context: &mut QueryContext) -> OperationResult<()> {
        // A text field whose wrapped index is stale contributes nothing, as it
        // scores nothing: its statistics are reverted to what they were before
        // the wrapped segment filled them.
        let stale_indexes_to_restore: Vec<_> = query_context
            .mut_text_stats()
            .iter()
            .filter(|(field, _)| self.is_wrapped_index_stale(field))
            .map(|(field, stats)| (field.clone(), stats.clone()))
            .collect();

        // Information from temporary segment is not too important for query context
        let filled = self
            .wrapped_segment
            .get()
            .read()
            .fill_query_context(query_context);

        // restore the text stats, so it is not affected by stalled indexes
        for (field, stats) in stale_indexes_to_restore {
            query_context.mut_text_stats().insert(field, stats);
        }
        filled
    }

    fn point_is_deferred(&self, point_id: PointIdType) -> bool {
        !self
            .pending_changes
            .deleted_points()
            .contains_key(&point_id)
            && self
                .wrapped_segment
                .get()
                .read()
                .point_is_deferred(point_id)
    }

    fn deferred_point_ids(&self) -> Vec<PointIdType> {
        let mut ids = self.wrapped_segment.get().read().deferred_point_ids();
        if self.deleted_deferred_count > 0 {
            ids.retain(|point_id| !self.pending_changes.deleted_points().contains_key(point_id));
        }
        ids
    }

    fn has_deferred_points(&self) -> bool {
        self.wrapped_segment.get().read().has_deferred_points()
    }

    fn deferred_point_count(&self) -> usize {
        self.wrapped_segment
            .get()
            .read()
            .deferred_point_count()
            .saturating_sub(self.deleted_deferred_count)
    }
}

impl StorageSegmentEntry for ProxySegment {
    fn version(&self) -> SeqNumberType {
        cmp::max(self.wrapped_segment.get().read().version(), self.version)
    }

    fn check_error(&self) -> Option<SegmentFailedState> {
        self.wrapped_segment.get().read().check_error()
    }

    fn persistent_version(&self) -> SeqNumberType {
        // Everything this proxy buffers at or below the persisted pending changes version is
        // durable in the pending changes log, on top of whatever the wrapped segment persisted
        // itself. Reporting it here is what allows the WAL to be acknowledged past operations
        // that only live in this proxy: on a restart the log is replayed onto the segment
        // instead of replaying the WAL.
        cmp::max(
            self.wrapped_segment.get().read().persistent_version(),
            self.pending_changes.persisted_version(),
        )
    }

    fn flusher(&self, force: bool, up_to: Option<SeqNumberType>) -> Option<Flusher> {
        let wrapped_flusher = self.wrapped_segment.get().read().flusher(force, up_to);
        let pending_changes_flusher = self.pending_changes.flusher(self.version, up_to);

        match (wrapped_flusher, pending_changes_flusher) {
            (None, None) => None,
            (wrapped_flusher, pending_changes_flusher) => Some(Box::new(move || {
                if let Some(wrapped_flusher) = wrapped_flusher {
                    wrapped_flusher()?;
                }
                if let Some(pending_changes_flusher) = pending_changes_flusher {
                    pending_changes_flusher()?;
                }
                Ok(())
            })),
        }
    }

    fn drop_data(self) -> OperationResult<()> {
        let ProxySegment {
            wrapped_segment,
            pending_changes,
            ..
        } = self;
        // Drop the pending changes first: this waits for any in-flight pending changes flusher,
        // so it cannot append to the segment directory while it is being deleted
        drop(pending_changes);
        wrapped_segment.drop_data()
    }

    fn data_path(&self) -> PathBuf {
        self.wrapped_segment.get().read().data_path()
    }
}

impl SegmentEntry for ProxySegment {
    fn upsert_point(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _vectors: NamedVectors,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Upsert is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn upsert_point_raw(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _vectors: &[(VectorNameBuf, Vec<u8>)],
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Upsert is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn upsert_moved_point(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _raw_vectors: &[(VectorNameBuf, Vec<u8>)],
        _updated_vectors: NamedVectors,
        _payload: &Payload,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Upsert is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn update_vectors(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _vectors: NamedVectors,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Update vectors is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn delete_vector(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _vector_name: &VectorName,
    ) -> OperationResult<bool> {
        // Print current stack trace for easier debugging of unexpected calls
        Err(OperationError::service_error(format!(
            "Delete vector is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn set_full_payload(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _full_payload: &Payload,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Set full payload is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn set_payload(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _payload: &Payload,
        _key: &Option<JsonPath>,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Set payload is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn delete_payload(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
        _key: PayloadKeyTypeRef,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Delete payload is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }

    fn clear_payload(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
    ) -> OperationResult<bool> {
        Err(OperationError::service_error(format!(
            "Clear payload is disabled for proxy segments: operation {op_num} on point {point_id}",
        )))
    }
}

impl NonAppendableSegmentEntry for ProxySegment {
    fn delete_point(
        &mut self,
        op_num: SeqNumberType,
        point_id: PointIdType,
    ) -> OperationResult<bool> {
        let mut was_deleted = false;
        let was_deferred_point;

        self.version = cmp::max(self.version, op_num);

        let point_offset = match &self.wrapped_segment {
            LockedSegment::Original(raw_segment) => {
                let (point_offset, is_deferred) = {
                    let read_segment = raw_segment.read();
                    (
                        read_segment.get_internal_id(point_id),
                        read_segment.point_is_deferred(point_id),
                    )
                };
                was_deferred_point = is_deferred;

                if point_offset.is_some() {
                    let prev = self.pending_changes.register_delete_point(
                        point_id,
                        ProxyDeletedPoint {
                            local_version: op_num,
                            operation_version: op_num,
                        },
                    );
                    was_deleted = prev.is_none();
                    if let Some(prev) = prev {
                        debug_assert!(
                            prev.operation_version < op_num,
                            "Overriding deleted flag {prev:?} with older op_num:{op_num}",
                        )
                    }
                }
                point_offset
            }
            LockedSegment::Proxy(proxy) => {
                let (has_point, is_deferred) = {
                    let read_proxy = proxy.read();
                    (
                        read_proxy.has_point(point_id, DeferredBehavior::WithDeferred),
                        read_proxy.point_is_deferred(point_id),
                    )
                };
                was_deferred_point = is_deferred;

                if has_point {
                    let prev = self.pending_changes.register_delete_point(
                        point_id,
                        ProxyDeletedPoint {
                            local_version: op_num,
                            operation_version: op_num,
                        },
                    );
                    was_deleted = prev.is_none();
                    if let Some(prev) = prev {
                        debug_assert!(
                            prev.operation_version < op_num,
                            "Overriding deleted flag {prev:?} with older op_num:{op_num}",
                        )
                    }
                }
                None
            }
        };

        self.set_deleted_offset(point_offset);

        // Increase delete counter for deferred point.
        if was_deleted && was_deferred_point {
            self.deleted_deferred_count += 1;
        }

        Ok(was_deleted)
    }

    fn delete_field_index(&mut self, op_num: u64, key: PayloadKeyTypeRef) -> OperationResult<bool> {
        if self.version() > op_num {
            return Ok(false);
        }

        self.version = cmp::max(self.version, op_num);

        // Store index change to later propagate to optimized/wrapped segment
        self.pending_changes
            .register_index_change(key.clone(), ProxyIndexChange::Delete(op_num));

        Ok(true)
    }

    fn delete_field_index_if_incompatible(
        &mut self,
        op_num: SeqNumberType,
        key: PayloadKeyTypeRef,
        field_schema: &PayloadFieldSchema,
    ) -> OperationResult<bool> {
        if self.version() > op_num {
            return Ok(false);
        }

        self.version = cmp::max(self.version, op_num);

        self.pending_changes.register_index_change(
            key.clone(),
            ProxyIndexChange::DeleteIfIncompatible(op_num, field_schema.clone()),
        );

        Ok(true)
    }

    fn build_field_index(
        &self,
        op_num: SeqNumberType,
        _key: PayloadKeyTypeRef,
        field_type: &PayloadFieldSchema,
    ) -> OperationResult<BuildFieldIndexResult> {
        if self.version() > op_num {
            return Ok(BuildFieldIndexResult::SkippedByVersion);
        }

        Ok(BuildFieldIndexResult::Built {
            indexes: vec![], // No actual index is built in proxy segment, they will be created later
            schema: field_type.clone(),
        })
    }

    fn apply_field_index(
        &mut self,
        op_num: SeqNumberType,
        key: PayloadKeyType,
        field_schema: PayloadFieldSchema,
        _field_index: Vec<FieldIndex>,
    ) -> OperationResult<bool> {
        if self.version() > op_num {
            return Ok(false);
        }

        self.version = cmp::max(self.version, op_num);

        // Store index change to later propagate to optimized/wrapped segment
        self.pending_changes
            .register_index_change(key, ProxyIndexChange::Create(field_schema, op_num));

        Ok(true)
    }

    fn create_vector_name(
        &mut self,
        op_num: SeqNumberType,
        vector_name: &VectorName,
        vector_config: &VectorNameConfig,
    ) -> OperationResult<bool> {
        if self.version() > op_num {
            return Ok(false);
        }

        self.version = cmp::max(self.version, op_num);

        // `register_vector_name_create` consults `wrapped_config` (and any earlier intent
        // recorded for this name) to compute `supersedes_wrapped`, so the
        // optimiser/propagator can clear stale wrapped storage when needed.
        self.pending_changes.register_vector_name_create(
            vector_name.to_owned(),
            vector_config.clone(),
            op_num,
            &self.wrapped_config,
        );

        Ok(true)
    }

    fn delete_vector_name(
        &mut self,
        op_num: SeqNumberType,
        vector_name: &VectorName,
    ) -> OperationResult<bool> {
        if self.version() > op_num {
            return Ok(false);
        }

        self.version = cmp::max(self.version, op_num);

        self.pending_changes
            .register_vector_name_delete(vector_name.to_owned(), op_num);

        Ok(true)
    }
}
