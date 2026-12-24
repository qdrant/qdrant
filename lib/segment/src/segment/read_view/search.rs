use std::sync::atomic::AtomicBool;

use ahash::AHashMap;
use common::bitvec::BitSliceExt as _;
use common::generic_consts::Random;
use common::iterator_ext::IteratorExt;
use common::types::{DeferredBehavior, PointOffsetType, ScoredPointOffset};
use smallvec::SmallVec;

use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::{check_query_vectors, check_stopped};
use crate::data_types::facets::FacetValue;
use crate::data_types::query_context::{
    IdfScopeStats, QueryContext, QueryIdfStats, SegmentQueryContext,
};
use crate::data_types::segment_record::{SegmentRecord, SegmentRecordRaw};
use crate::data_types::vectors::{QueryVector, VectorStructInternal};
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::full_text_index::{Bm25Accept, Bm25Params};
use crate::index::query_optimization::resolved_points::check_resolved_points;
use crate::index::{FilterCandidates, PayloadIndexRead, VectorIndexRead};
use crate::json_path::{JsonPath, JsonPathItem};
use crate::payload_storage::PayloadStorageRead;
use crate::segment::read_view::SegmentReadView;
use crate::segment::vector_data_read::VectorDataRead;
use crate::types::{
    ExtendedPointId, Filter, Payload, PayloadKeyTypeRef, PayloadSelector, PointAtOffset,
    PointIdType, RawPayload, ScoredPoint, ScoredPointLocation, SearchParams, VectorName,
    VectorNameBuf, WithPayload, WithVector,
};

impl<'s, TIdT, TPI, TPS, TVD> SegmentReadView<'s, TIdT, TPI, TPS, TVD>
where
    TIdT: IdTrackerRead,
    TPI: PayloadIndexRead,
    TPS: PayloadStorageRead,
    TVD: VectorDataRead,
{
    /// Reads records from the segment for the given external point IDs,
    /// optionally enriched with vectors and payload.
    pub fn retrieve(
        &self,
        point_ids: &[PointIdType],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecord>> {
        let mut resolved_ids = Vec::with_capacity(point_ids.len());
        let mut resolved_offsets = Vec::with_capacity(point_ids.len());
        self.id_tracker.resolve_external_ids(
            point_ids.iter().copied(),
            deferred_behavior,
            |point_id, offset| {
                resolved_ids.push(point_id);
                resolved_offsets.push(offset);
            },
        )?;
        self.retrieve_resolved(
            &resolved_ids,
            &resolved_offsets,
            with_payload,
            with_vector,
            is_stopped,
        )
    }

    /// Records of `points`, read by their offsets without looking their ids up.
    /// A point the segment no longer holds there at its version (deleted,
    /// rewritten, or deferred where `deferred_behavior` hides it) is left out.
    pub fn retrieve_at(
        &self,
        points: &[PointAtOffset],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecord>> {
        let (resolved_ids, resolved_offsets): (Vec<_>, Vec<_>) = self
            .points_held_at(points, deferred_behavior)?
            .map(|point| (point.id, point.offset))
            .unzip();
        self.retrieve_resolved(
            &resolved_ids,
            &resolved_offsets,
            with_payload,
            with_vector,
            is_stopped,
        )
    }

    /// The `points` this segment still holds at their offset and version: not deleted, not
    /// rewritten, and not deferred where `deferred_behavior` hides it.
    pub(super) fn points_held_at<'a>(
        &self,
        points: &'a [PointAtOffset],
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<impl Iterator<Item = &'a PointAtOffset>> {
        let cutoff = deferred_behavior.apply(self.deferred_internal_id());
        let mut versions = AHashMap::with_capacity(points.len());
        self.id_tracker.internal_versions_batch(
            points.iter().map(|point| point.offset),
            |offset, version| {
                versions.insert(offset, version);
            },
        )?;
        Ok(points.iter().filter(move |point| {
            let PointAtOffset {
                id: _,
                offset,
                version,
            } = **point;
            !cutoff.is_some_and(|cutoff| offset >= cutoff)
                && !self.id_tracker.is_deleted_point(offset)
                && versions.get(&offset) == Some(&version)
        }))
    }

    /// Builds the records for points whose internal offsets the caller already
    /// holds, e.g. search post-processing, where the offsets come straight from
    /// the vector index.
    ///
    /// `resolved_ids` and `resolved_offsets` are parallel arrays: each id is read
    /// from the offset at the same index. The caller owns visibility — every pair
    /// it passes is read as given.
    fn retrieve_resolved(
        &self,
        resolved_ids: &[PointIdType],
        resolved_offsets: &[PointOffsetType],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecord>> {
        debug_assert_eq!(resolved_ids.len(), resolved_offsets.len());

        // One blank record per resolved point; `vectors` is `Some` only when
        // vectors were requested, so the `WithVector::Bool(false)` path needs
        // no cleanup.
        let mut records: AHashMap<ExtendedPointId, SegmentRecord> = resolved_ids
            .iter()
            .map(|&id| {
                let record = SegmentRecord {
                    id,
                    vectors: with_vector.is_enabled().then(SmallVec::new),
                    payload: None,
                };
                (id, record)
            })
            .collect();

        for vector_name in self.requested_vector_names(with_vector) {
            let keys = resolved_keys(resolved_ids, resolved_offsets, is_stopped);
            self.vectors_by_offsets(vector_name, keys, |id, _offset, vector| {
                if let Some(record) = records.get_mut(&id) {
                    record
                        .vectors
                        .as_mut()
                        .expect("vectors is Some whenever vector names are requested")
                        .push((vector_name.clone(), vector));
                }
            })?;
        }

        let payloads =
            self.requested_payloads(resolved_ids, resolved_offsets, with_payload, is_stopped)?;
        for (id, payload) in payloads {
            if let Some(record) = records.get_mut(&id) {
                record.payload = Some(payload);
            }
        }

        Ok(records)
    }

    /// Byte-blob analogue of [`Self::retrieve`]: vectors and payload are read as
    /// storage-native bytes to avoid a lossy round-trip of the former and a
    /// parse-then-encode round-trip of the latter. A caller that needs the
    /// parsed payload decodes it itself, see [`RawPayload::decode`].
    pub fn retrieve_raw(
        &self,
        point_ids: &[PointIdType],
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
        deferred_behavior: DeferredBehavior,
    ) -> OperationResult<AHashMap<ExtendedPointId, SegmentRecordRaw>> {
        let mut resolved_ids = Vec::with_capacity(point_ids.len());
        let mut resolved_offsets = Vec::with_capacity(point_ids.len());
        self.id_tracker.resolve_external_ids(
            point_ids.iter().copied(),
            deferred_behavior,
            |point_id, offset| {
                resolved_ids.push(point_id);
                resolved_offsets.push(offset);
            },
        )?;

        // One blank record per resolved point; `vectors` is `Some` only when
        // vectors were requested, so the `WithVector::Bool(false)` path needs
        // no cleanup.
        let mut records: AHashMap<ExtendedPointId, SegmentRecordRaw> = resolved_ids
            .iter()
            .map(|&id| {
                let record = SegmentRecordRaw {
                    id,
                    vectors: with_vector.is_enabled().then(SmallVec::new),
                    payload: None,
                };
                (id, record)
            })
            .collect();

        for vector_name in self.requested_vector_names(with_vector) {
            let keys = resolved_keys(&resolved_ids, &resolved_offsets, is_stopped);
            self.vector_bytes_by_offsets(vector_name, keys, |id, _offset, bytes| {
                if let Some(record) = records.get_mut(&id) {
                    record
                        .vectors
                        .as_mut()
                        .expect("vectors is Some whenever vector names are requested")
                        .push((vector_name.clone(), bytes));
                }
            })?;
        }

        let payloads = self.requested_payloads_raw(&resolved_ids, &resolved_offsets, is_stopped)?;
        for (id, payload) in payloads {
            if let Some(record) = records.get_mut(&id) {
                record.payload = Some(payload);
            }
        }

        Ok(records)
    }

    /// The vector names retrieval must read for the given `with_vector`:
    /// all of them, a selection, or none.
    fn requested_vector_names<'a>(
        &'a self,
        with_vector: &'a WithVector,
    ) -> impl Iterator<Item = &'a VectorNameBuf> {
        let (all, selected) = match with_vector {
            WithVector::Bool(true) => (Some(self.vector_data.keys()), None),
            WithVector::Bool(false) => (None, None),
            WithVector::Selector(names) => (None, Some(names.iter())),
        };
        all.into_iter()
            .flatten()
            .chain(selected.into_iter().flatten())
    }

    /// Reads each resolved point's (selected) payload, reusing the
    /// already-resolved offsets. Empty when payload wasn't requested.
    fn requested_payloads(
        &self,
        resolved_ids: &[ExtendedPointId],
        resolved_offsets: &[PointOffsetType],
        with_payload: &WithPayload,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<(ExtendedPointId, Payload)>> {
        if !with_payload.enable {
            return Ok(Vec::new());
        }

        if let Some(payloads) = self.try_read_payloads_from_index(
            resolved_ids,
            resolved_offsets,
            with_payload,
            is_stopped,
        )? {
            return Ok(payloads);
        }

        let mut payloads = Vec::with_capacity(resolved_ids.len());
        let point_offsets = resolved_keys(resolved_ids, resolved_offsets, is_stopped);

        self.read_payloads::<Random, _>(point_offsets, |point_id, payload| {
            check_stopped(is_stopped)?;

            let payload = match &with_payload.payload_selector {
                Some(selector) => selector.process(payload),
                None => payload,
            };

            payloads.push((point_id, payload));

            Ok(())
        })?;

        Ok(payloads)
    }

    /// Attempts to satisfy a single-key `from_index` payload request from compatible
    /// keyword/integer field indexes, falling back to payload storage for points
    /// without indexed values on that key.
    ///
    /// Points with an explicit `null` element in a mixed array (e.g. `["alpha", null]`)
    /// fall back via `NullIndex`. Other mixed-array element types (such as booleans,
    /// floats, or objects) only trigger fallback when an index covering those types
    /// exists on the field; otherwise only the indexed keyword/integer values are returned.
    fn try_read_payloads_from_index(
        &self,
        resolved_ids: &[ExtendedPointId],
        resolved_offsets: &[PointOffsetType],
        with_payload: &WithPayload,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Option<Vec<(ExtendedPointId, Payload)>>> {
        let Some(key) = single_wildcard_group_key(with_payload) else {
            return Ok(None);
        };
        let Some(payload_selector) = &with_payload.payload_selector else {
            return Ok(None);
        };
        let Some(mut values_by_point) =
            self.payload_index
                .read_facet_values(key, resolved_offsets, is_stopped)?
        else {
            return Ok(None);
        };

        let mut payloads = Vec::with_capacity(resolved_ids.len());
        let mut fallback = Vec::new();
        for (point_id, offset) in resolved_keys(resolved_ids, resolved_offsets, is_stopped) {
            // `value_to_integer` saturates `u64` values >= 2^63 (e.g. 9223372036854775808) to
            // `i64::MAX`, so fall back to storage whenever `i64::MAX` appears to keep exact `GroupId`s.
            if let Some(values) = values_by_point.remove(&offset).filter(|values| {
                !values.is_empty()
                    && !values
                        .iter()
                        .any(|v| matches!(v, FacetValue::Int(i64::MAX)))
            }) {
                payloads.push((point_id, build_payload_for_path(key, values)));
            } else {
                fallback.push((point_id, offset));
            }
        }
        if !fallback.is_empty() {
            self.read_payloads::<Random, _>(
                fallback.into_iter().stop_if(is_stopped),
                |point_id, payload| {
                    check_stopped(is_stopped)?;
                    payloads.push((point_id, payload_selector.process(payload)));
                    Ok(())
                },
            )?;
        }

        Ok(Some(payloads))
    }

    /// Raw analogue of [`Self::requested_payloads`]: reads each resolved point's
    /// payload as stored, without parsing it. Points with no stored payload are
    /// skipped, so a missing entry means "no payload" rather than "empty
    /// payload".
    fn requested_payloads_raw(
        &self,
        resolved_ids: &[ExtendedPointId],
        resolved_offsets: &[PointOffsetType],
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<(ExtendedPointId, RawPayload)>> {
        let mut payloads = Vec::with_capacity(resolved_ids.len());
        let point_offsets = resolved_keys(resolved_ids, resolved_offsets, is_stopped);

        self.read_payloads_raw::<Random, _>(point_offsets, |point_id, bytes| {
            check_stopped(is_stopped)?;

            if let Some(bytes) = bytes {
                payloads.push((point_id, RawPayload::from_storage_bytes(bytes.to_vec())));
            }

            Ok(())
        })?;

        Ok(payloads)
    }

    /// Converts raw `ScoredPointOffset` search results into user-facing
    /// `ScoredPoint`s. Deferred points are filtered out.
    pub fn process_search_result(
        &self,
        internal_result: Vec<ScoredPointOffset>,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<ScoredPoint>> {
        let mut external_ids = AHashMap::with_capacity(internal_result.len());
        self.id_tracker.external_ids_batch(
            internal_result.iter().map(|scored| scored.idx),
            |internal_id, external_id| {
                external_ids.insert(internal_id, external_id);
            },
        )?;

        // Deferred versions never reach post-processing — they are excluded in the
        // search path itself — so the offsets the index reports are read as they are.
        debug_assert!(
            {
                let cutoff = DeferredBehavior::VisibleOnly.apply(self.deferred_internal_id());
                internal_result
                    .iter()
                    .all(|scored| !cutoff.is_some_and(|cutoff| scored.idx >= cutoff))
            },
            "search returned a deferred point, which a query must not see",
        );

        let (point_ids, scored_offsets): (Vec<_>, Vec<_>) = internal_result
            .into_iter()
            .filter_map(|scored_point_offset| {
                let point_id = external_ids.get(&scored_point_offset.idx).copied();
                // This can happen if a point was modified between retrieving and post-processing,
                // but this function locks the segment so it can't be modified during execution.
                debug_assert!(
                    point_id.is_some(),
                    "Point with internal ID {} not found in id tracker",
                    scored_point_offset.idx,
                );
                point_id.map(|id| (id, scored_point_offset))
            })
            .unzip();

        // The offsets ride along from the index, so no per-point external->internal
        // lookup happens on the search path.
        let point_offsets: Vec<_> = scored_offsets.iter().map(|scored| scored.idx).collect();
        let mut segment_records = self.retrieve_resolved(
            &point_ids,
            &point_offsets,
            with_payload,
            with_vector,
            is_stopped,
        )?;

        let mut versions = AHashMap::with_capacity(scored_offsets.len());
        self.id_tracker.internal_versions_batch(
            scored_offsets.iter().map(|scored| scored.idx),
            |internal_id, version| {
                versions.insert(internal_id, version);
            },
        )?;

        let mut results = Vec::with_capacity(point_ids.len());

        for (point_id, scored_offset) in point_ids.into_iter().zip(scored_offsets) {
            let ScoredPointOffset {
                idx,
                score: point_score,
            } = scored_offset;

            let record = segment_records.remove(&point_id);

            // It is still possible for scored points to have duplicates for some reason, so we
            // probably don't want to return error in release mode. We also don't want to copy all
            // data just to handle this unexpected case.
            let Some(record) = record else {
                debug_assert!(
                    false,
                    "Record for point ID {point_id} not found during search result processing"
                );
                continue;
            };

            let point_version = versions.get(&idx).copied().ok_or_else(|| {
                OperationError::service_error(format!(
                    "Corrupter id_tracker, no version for point {point_id}"
                ))
            })?;

            let SegmentRecord {
                id,
                vectors,
                payload,
            } = record;

            results.push(ScoredPoint {
                id,
                version: point_version,
                score: point_score,
                payload,
                vector: vectors.map(VectorStructInternal::from),
                shard_key: None,
                order_value: None,
                location: Some(ScoredPointLocation {
                    segment: self.segment_uuid,
                    offset: idx,
                }),
                prefetch: None,
            });
        }

        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_batch(
        &self,
        vector_name: &VectorName,
        query_vectors: &[&QueryVector],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        query_context: &SegmentQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPoint>>> {
        let _scope = query_context.handoff().enter_guard();
        check_query_vectors(vector_name, query_vectors, self.segment_config)?;
        if let Some(filter) = filter {
            check_resolved_points(filter, self.segment_uuid)?;
        }
        let vector_data = self
            .vector_data
            .get(vector_name)
            .ok_or_else(|| OperationError::vector_name_not_exists(vector_name))?;
        let idf_corpus = params
            .and_then(|params| params.idf.as_ref())
            .and_then(|idf| idf.corpus());
        let vector_query_context = query_context
            .get_vector_context(vector_name, idf_corpus)
            .with_max_sparse_dims(params.and_then(|params| params.max_sparse_dims));
        let internal_results = vector_data.vector_index().search(
            query_vectors,
            filter,
            top,
            params,
            &vector_query_context,
        )?;

        check_stopped(&vector_query_context.is_stopped())?;

        internal_results
            .into_iter()
            .map(|internal_result| {
                self.process_search_result(
                    internal_result,
                    with_payload,
                    with_vector,
                    &vector_query_context.is_stopped(),
                )
            })
            .collect()
    }

    /// Rank this segment's points by BM25 over the text index of `field` and
    /// return the `top` best, highest first.
    ///
    /// `terms` must already be tokenized by the field's tokenizer. Their `IDF`
    /// and the average document length come from the text statistics
    /// `query_context` was filled with, over every segment of the shard, so a
    /// point scores the same whichever segment holds it. A point is scored only
    /// if a query sees it: not deleted (by the id tracker, or by the context's
    /// deleted points in its place), not deferred, not shadowed, and matching
    /// `filter`. A segment without a text index on `field` scores nothing.
    #[allow(clippy::too_many_arguments)]
    pub fn score_bm25(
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
        let _scope = query_context.handoff().enter_guard();
        let context = query_context.get_text_context(field).ok_or_else(|| {
            OperationError::service_error(format!(
                "no text statistics were gathered for field {field}",
            ))
        })?;
        let (cutoff, deleted, shadowed) = self.id_tracker.point_mappings().visible_scan_masks();
        let deleted = context.deleted_points().unwrap_or(deleted);
        let visible = |point_id: PointOffsetType| {
            let bit = point_id as usize;
            cutoff.is_none_or(|cutoff| point_id < cutoff)
                && !deleted.get_bit(bit).unwrap_or(false)
                && !shadowed.get_bit(bit).unwrap_or(false)
        };
        let filter_builder = filter
            .map(|filter| move || self.payload_index.filter_context_for_serial_checks(filter));
        let mut accept = Bm25Accept::new(&visible, None);
        if let Some(filter_builder) = &filter_builder {
            accept = accept.with_filter_builder(filter_builder);
        }

        let list;
        if let Some(filter) = filter {
            // The candidates of the filter's indexed clauses, unchecked: when the filter has
            // more conditions, BM25 checks them only on the candidates that contain a query
            // term, as its walk would, since a check can read the payload.
            list = |budget: usize| -> OperationResult<Option<FilterCandidates>> {
                let cardinality = self.payload_index.estimate_cardinality(filter)?;
                let cost = self.payload_index.materialization_cost(&cardinality)?;
                if cardinality.max.max(cost) > budget {
                    return Ok(None);
                }
                self.payload_index.filter_candidates(
                    filter,
                    &cardinality,
                    budget,
                    context.is_stopped(),
                    DeferredBehavior::VisibleOnly,
                )
            };
            accept = accept.with_filtered_points(&list);
        }

        let internal_result = self
            .payload_index
            .score_bm25(field, terms, &context, params, &accept, top)?;

        check_stopped(context.is_stopped())?;

        self.process_search_result(
            internal_result,
            with_payload,
            with_vector,
            context.is_stopped(),
        )
    }

    pub fn fill_query_context(&self, query_context: &mut QueryContext) -> OperationResult<()> {
        query_context.add_available_point_count(self.available_point_count_without_deferred());
        let handoff = query_context.handoff().clone();
        let _scope = handoff.enter_guard();
        let is_stopped = query_context.is_stopped_handle();

        let QueryIdfStats { scopes } = query_context.mut_idf_stats();

        for scope in scopes.iter_mut() {
            let IdfScopeStats {
                corpus,
                idf,
                indexed_vectors,
            } = scope;

            for (vector_name, idf) in idf.iter_mut() {
                if let Some(vector_data) = self.vector_data.get(vector_name) {
                    let document_count = vector_data.vector_index().fill_idf_statistics(
                        idf,
                        corpus.as_ref(),
                        &is_stopped,
                    )?;

                    if let Some(count) = indexed_vectors.get_mut(vector_name) {
                        *count += document_count;
                    } else {
                        indexed_vectors.insert(vector_name.clone(), document_count);
                    }
                }
            }
        }

        for (field, stats) in query_context.mut_text_stats().iter_mut() {
            self.payload_index
                .fill_text_statistics(field, stats, &is_stopped)?;
        }
        Ok(())
    }
}

/// Resolved `(external id, offset)` keys for a vector reader, wired to the
/// stop signal.
fn resolved_keys<'a>(
    resolved_ids: &'a [ExtendedPointId],
    resolved_offsets: &'a [PointOffsetType],
    is_stopped: &'a AtomicBool,
) -> impl Iterator<Item = (ExtendedPointId, PointOffsetType)> + 'a {
    resolved_ids
        .iter()
        .copied()
        .zip(resolved_offsets.iter().copied())
        .stop_if(is_stopped)
}

fn single_wildcard_group_key(with_payload: &WithPayload) -> Option<&JsonPath> {
    if !with_payload.from_index {
        return None;
    }
    let Some(PayloadSelector::Include(include)) = &with_payload.payload_selector else {
        return None;
    };
    let [key] = include.include.as_slice() else {
        return None;
    };
    (*key == key.wildcard_indices()).then_some(key)
}

fn facet_value_to_json(value: &FacetValue) -> serde_json::Value {
    match value {
        FacetValue::Keyword(s) => serde_json::Value::String(s.clone()),
        &FacetValue::Int(i) => serde_json::Value::from(i),
        FacetValue::Uuid(u) => serde_json::Value::String(uuid::Uuid::from_u128(*u).to_string()),
        &FacetValue::Bool(b) => serde_json::Value::Bool(b),
    }
}

/// Builds a minimal `Payload` holding sorted, deduplicated `values` at `key`
/// (`key` must already have wildcard indices).
fn build_payload_for_path(key: &JsonPath, mut values: Vec<FacetValue>) -> Payload {
    debug_assert!(!values.is_empty());
    values.sort_unstable();
    values.dedup();
    let mut json_values: Vec<serde_json::Value> = values.iter().map(facet_value_to_json).collect();

    let (rest, mut current) = if key.rest.last() == Some(&JsonPathItem::WildcardIndex) {
        (
            &key.rest[..key.rest.len() - 1],
            serde_json::Value::Array(json_values),
        )
    } else {
        let leaf = if json_values.len() == 1 {
            json_values.pop().unwrap()
        } else {
            serde_json::Value::Array(json_values)
        };
        (key.rest.as_slice(), leaf)
    };

    for item in rest.iter().rev() {
        current = match item {
            JsonPathItem::Key(k) => {
                let mut map = serde_json::Map::with_capacity(1);
                map.insert(k.clone(), current);
                serde_json::Value::Object(map)
            }
            JsonPathItem::WildcardIndex | JsonPathItem::Index(_) => {
                serde_json::Value::Array(vec![current])
            }
        };
    }

    let mut root = serde_json::Map::with_capacity(1);
    root.insert(key.first_key.clone(), current);
    Payload::from(root)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::atomic::AtomicBool;

    use blobstore::Blob as _;
    use common::ambient;
    use common::types::DeferredBehavior;
    use rstest::rstest;
    use sparse::common::sparse_vector::SparseVector;
    use tempfile::Builder;

    use crate::common::operation_error::OperationError;
    use crate::data_types::named_vectors::NamedVectors;
    use crate::data_types::segment_record::SegmentRecordRaw;
    use crate::data_types::vectors::VectorInternal;
    use crate::entry::entry_point::{
        NonAppendableSegmentEntry as _, ReadSegmentEntry as _, SegmentEntry as _,
    };
    use crate::index::sparse_index::sparse_index_config::{SparseIndexConfig, SparseIndexType};
    use crate::json_path::JsonPath;
    use crate::segment::Segment;
    use crate::segment::read_view::SegmentReadView;
    use crate::segment_constructor::build_segment;
    use crate::types::{
        Distance, Indexes, Payload, PayloadFieldSchema, PayloadSchemaType, PayloadSelector,
        PayloadSelectorInclude, SegmentConfig, SparseVectorDataConfig, SparseVectorStorageType,
        VectorDataConfig, VectorStorageType, WithPayload, WithVector,
    };
    use crate::vector_storage::sparse::StoredSparseVector;

    const DENSE_NAME: &str = "dense";
    const SPARSE_NAME: &str = "sparse";
    const DIM: usize = 4;

    /// Two-point segment for the retrieve equivalence tests: point 1 has the
    /// dense + sparse vectors and a payload, point 2 only the dense vector and
    /// no payload. Returns the segment and point 1's payload.
    fn build_two_point_segment(path: &Path) -> (Segment, Payload) {
        let config = SegmentConfig {
            vector_data: HashMap::from([(
                DENSE_NAME.to_owned(),
                VectorDataConfig {
                    size: DIM,
                    distance: Distance::Dot,
                    storage_type: VectorStorageType::default(),
                    index: Indexes::Plain {},
                    quantization_config: None,
                    multivector_config: None,
                    datatype: None,
                },
            )]),
            sparse_vector_data: HashMap::from([(
                SPARSE_NAME.to_owned(),
                SparseVectorDataConfig {
                    index: SparseIndexConfig::new(Some(1), SparseIndexType::MutableRam, None, None),
                    storage_type: SparseVectorStorageType::Mmap,
                    modifier: None,
                },
            )]),
            payload_storage_type: Default::default(),
            id_tracker_memory: None,
        };
        let (mut segment, _) = build_segment(path, &config, None, true).unwrap();
        let _scope = ambient::test_guard();

        // Point 1: dense + sparse vectors, with payload.
        let sparse = SparseVector::new(vec![1, 5, 42], vec![0.5, 1.5, 2.5]).unwrap();
        let mut vectors = NamedVectors::default();
        vectors.insert(
            DENSE_NAME.to_owned(),
            VectorInternal::Dense(vec![0.1, 0.2, 0.3, 0.4]),
        );
        vectors.insert(SPARSE_NAME.to_owned(), VectorInternal::Sparse(sparse));
        segment.upsert_point(100, 1.into(), vectors).unwrap();
        let payload: Payload = serde_json::from_str(r#"{"city": "Berlin", "count": 3}"#).unwrap();
        segment.set_full_payload(101, 1.into(), &payload).unwrap();

        // Point 2: dense vector only, no payload.
        let mut vectors = NamedVectors::default();
        vectors.insert(
            DENSE_NAME.to_owned(),
            VectorInternal::Dense(vec![1.0, 2.0, 3.0, 4.0]),
        );
        segment.upsert_point(102, 2.into(), vectors).unwrap();

        (segment, payload)
    }

    /// The payload of a raw record in parsed form, whichever representation it
    /// carries. Empty and absent payloads both read as `None`: a point without
    /// payload has nothing stored at all, while the parsed form reports it as
    /// empty.
    fn raw_record_payload(record: &SegmentRecordRaw) -> Option<Payload> {
        let payload = record
            .payload
            .as_ref()?
            .decode()
            .expect("stored blob must be valid json");
        (!payload.is_empty()).then_some(payload)
    }

    /// [`SegmentReadView::retrieve`] and [`SegmentReadView::retrieve_raw`]
    /// have hand-duplicated bodies — this guards them against drifting apart:
    /// both must return the same records (ids, payloads, vector names), and
    /// the raw storage-native bytes must decode to exactly the vectors
    /// `retrieve` returns. Covers every `with_vector` shape — the payload is not
    /// optional on the raw side, so it is always requested from both;
    /// `expected_point1_vectors` pins how many vectors the fully-vectored point
    /// must come back with.
    #[rstest]
    #[case::all_vectors(WithVector::Bool(true), 2)]
    #[case::no_vectors(WithVector::Bool(false), 0)]
    #[case::empty_selector(WithVector::Selector(vec![]), 0)]
    #[case::dense_selector(WithVector::Selector(vec![DENSE_NAME.to_owned()]), 1)]
    #[case::sparse_then_dense_selector(
        WithVector::Selector(vec![SPARSE_NAME.to_owned(), DENSE_NAME.to_owned()]),
        2
    )]
    #[case::duplicate_name_selector(
        WithVector::Selector(vec![DENSE_NAME.to_owned(), DENSE_NAME.to_owned()]),
        2
    )]
    fn test_retrieve_and_retrieve_raw_equivalence(
        #[case] with_vector: WithVector,
        #[case] expected_point1_vectors: usize,
    ) {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (segment, payload) = build_two_point_segment(dir.path());
        let _scope = ambient::test_guard();

        // Id 3 does not exist; both functions must skip it the same way.
        let point_ids = [1.into(), 2.into(), 3.into()];
        let with_payload = WithPayload::from(true);
        // Expectation derived independently of the `needs_vectors` helper the
        // functions under test share.
        let vectors_requested = match &with_vector {
            WithVector::Bool(true) | WithVector::Selector(_) => true,
            WithVector::Bool(false) => false,
        };

        let is_stopped = AtomicBool::new(false);

        let records = segment
            .retrieve(
                &point_ids,
                &with_payload,
                &with_vector,
                &is_stopped,
                DeferredBehavior::VisibleOnly,
            )
            .unwrap();
        let raw_records = segment
            .retrieve_raw(
                &point_ids,
                &with_vector,
                &is_stopped,
                DeferredBehavior::VisibleOnly,
            )
            .unwrap();

        assert_eq!(records.len(), 2);
        assert_eq!(records.len(), raw_records.len());

        // Sanity beyond equivalence, so the loop below can't pass vacuously:
        // the fully-populated point must carry the requested vectors/payload.
        let point1 = records.get(&1.into()).expect("point 1 must be retrieved");
        if vectors_requested {
            let point1_vectors = point1.vectors.as_ref().expect("vectors requested");
            assert_eq!(point1_vectors.len(), expected_point1_vectors);
        }
        assert_eq!(point1.payload.as_ref(), Some(&payload));
        let raw_point1 = raw_records
            .get(&1.into())
            .expect("raw point 1 must be retrieved");
        assert_eq!(raw_record_payload(raw_point1).as_ref(), Some(&payload));
        assert_eq!(
            raw_point1.payload.as_ref().map(|raw| &raw.payload_bytes),
            Some(&payload.to_bytes()),
            "the blob must be the payload exactly as the storage keeps it",
        );

        for (id, record) in &records {
            let raw_record = raw_records.get(id).expect("raw record for the same id");
            assert_eq!(record.id, raw_record.id);
            assert_eq!(
                record.payload.clone().filter(|payload| !payload.is_empty()),
                raw_record_payload(raw_record),
            );

            if !vectors_requested {
                assert!(record.vectors.is_none(), "vectors were not requested");
                assert!(raw_record.vectors.is_none(), "vectors were not requested");
                continue;
            }

            let vectors = record.vectors.as_ref().expect("vectors requested");
            let raw_vectors = raw_record.vectors.as_ref().expect("vectors requested");
            assert_eq!(
                vectors.len(),
                raw_vectors.len(),
                "point {id} must have the same vector names in both results",
            );

            // Both functions read vector names in the same order.
            for ((name, vector), (raw_name, bytes)) in vectors.iter().zip(raw_vectors) {
                assert_eq!(name, raw_name);
                let decoded = match name.as_str() {
                    DENSE_NAME => VectorInternal::Dense(
                        bytes
                            .as_chunks::<{ size_of::<f32>() }>()
                            .0
                            .iter()
                            .map(|chunk| f32::from_ne_bytes(*chunk))
                            .collect(),
                    ),
                    SPARSE_NAME => VectorInternal::Sparse(
                        StoredSparseVector::decode_untrusted_bytes(bytes).unwrap(),
                    ),
                    other => panic!("unexpected vector name {other}"),
                };
                assert_eq!(vector, &decoded, "vector {name} of point {id} must match");
            }
        }
    }

    /// A selector naming a vector the segment doesn't have must fail with the
    /// exact same error from both functions — the two bodies hit different
    /// storage readers, so one erroring while the other silently skips is the
    /// kind of drift this guards against.
    #[test]
    fn test_retrieve_and_retrieve_raw_unknown_vector_name_error() {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (segment, _payload) = build_two_point_segment(dir.path());

        let is_stopped = AtomicBool::new(false);

        let point_ids = [1.into()];
        let with_payload = WithPayload {
            enable: false,
            payload_selector: None,
            from_index: false,
        };
        let with_vector = WithVector::Selector(vec!["unknown".to_owned()]);

        let err = segment
            .retrieve(
                &point_ids,
                &with_payload,
                &with_vector,
                &is_stopped,
                DeferredBehavior::VisibleOnly,
            )
            .err()
            .expect("retrieve of an unknown vector name must fail");
        let raw_err = segment
            .retrieve_raw(
                &point_ids,
                &with_vector,
                &is_stopped,
                DeferredBehavior::VisibleOnly,
            )
            .err()
            .expect("retrieve_raw of an unknown vector name must fail");

        assert_eq!(err, raw_err);
        assert_eq!(err, OperationError::vector_name_not_exists("unknown"));
    }

    /// A deleted named vector must be skipped by both functions. This is the
    /// one behavior the two vector readers (`vectors_by_offsets` vs
    /// `vector_bytes_by_offsets`) implement independently at the storage
    /// layer, so it gets its own equivalence check.
    #[test]
    fn test_retrieve_and_retrieve_raw_deleted_vector_equivalence() {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (mut segment, _payload) = build_two_point_segment(dir.path());
        let _scope = ambient::test_guard();

        let is_stopped = AtomicBool::new(false);

        assert!(segment.delete_vector(103, 1.into(), DENSE_NAME).unwrap());

        let point_ids = [1.into(), 2.into()];
        let with_payload = WithPayload {
            enable: false,
            payload_selector: None,
            from_index: false,
        };
        let with_vector = WithVector::Bool(true);

        let records = segment
            .retrieve(
                &point_ids,
                &with_payload,
                &with_vector,
                &is_stopped,
                DeferredBehavior::VisibleOnly,
            )
            .unwrap();
        let raw_records = segment
            .retrieve_raw(
                &point_ids,
                &with_vector,
                &is_stopped,
                DeferredBehavior::VisibleOnly,
            )
            .unwrap();

        assert_eq!(records.len(), 2);
        assert_eq!(records.len(), raw_records.len());

        // Point 1's dense vector is deleted: only the sparse one remains, and
        // its raw bytes still decode to the vector `retrieve` returns.
        let point1_vectors = records
            .get(&1.into())
            .and_then(|record| record.vectors.as_deref())
            .expect("vectors requested");
        let raw_point1_vectors = raw_records
            .get(&1.into())
            .and_then(|record| record.vectors.as_deref())
            .expect("vectors requested");
        let [(name, vector)] = point1_vectors else {
            panic!("expected exactly the sparse vector, got {point1_vectors:?}");
        };
        let [(raw_name, bytes)] = raw_point1_vectors else {
            panic!("expected exactly the sparse vector in the raw result");
        };
        assert_eq!(name, SPARSE_NAME);
        assert_eq!(raw_name, SPARSE_NAME);
        let decoded =
            VectorInternal::Sparse(StoredSparseVector::decode_untrusted_bytes(bytes).unwrap());
        assert_eq!(vector, &decoded);

        // Point 2 is untouched: same vector names in both results.
        let point2_names: Vec<_> = records
            .get(&2.into())
            .and_then(|record| record.vectors.as_deref())
            .expect("vectors requested")
            .iter()
            .map(|(name, _)| name)
            .collect();
        let raw_point2_names: Vec<_> = raw_records
            .get(&2.into())
            .and_then(|record| record.vectors.as_deref())
            .expect("vectors requested")
            .iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(point2_names, raw_point2_names);
        assert!(point2_names.contains(&&DENSE_NAME.to_owned()));
    }

    fn retrieve_counting_payload_reads(
        segment: &Segment,
        point_ids: &[crate::types::PointIdType],
        with_payload: &WithPayload,
    ) -> (
        ahash::AHashMap<
            crate::types::ExtendedPointId,
            crate::data_types::segment_record::SegmentRecord,
        >,
        usize,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use ahash::AHashMap;
        use common::generic_consts::AccessPattern;
        use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};

        use crate::common::operation_error::OperationResult;
        use crate::data_types::facets::FacetValue;
        use crate::data_types::query_context::{TextFieldStats, TextQueryContext};
        use crate::index::field_index::full_text_index::{Bm25Accept, Bm25Params};
        use crate::index::field_index::numeric_index::NumericFieldIndexRead;
        use crate::index::field_index::{CardinalityEstimation, FacetIndex, PayloadBlockCondition};
        use crate::index::query_optimization::filter_io::FilterIo;
        use crate::index::query_optimization::optimized_filter::OptimizedFilter;
        use crate::index::query_optimization::rescore_formula::FormulaScorer;
        use crate::index::query_optimization::rescore_formula::parsed_formula::ParsedFormula;
        use crate::index::{FilterCandidates, PayloadIndexRead};
        use crate::telemetry::PayloadIndexTelemetry;
        use crate::types::{Filter, PayloadKeyType, PayloadKeyTypeRef};

        struct CountingPayloadIndex<'a, I>(&'a I, &'a AtomicUsize);

        impl<I: PayloadIndexRead> PayloadIndexRead for CountingPayloadIndex<'_, I> {
            fn indexed_fields(&self) -> HashMap<PayloadKeyType, PayloadFieldSchema> {
                self.0.indexed_fields()
            }

            fn estimate_cardinality(
                &self,
                query: &Filter,
            ) -> OperationResult<CardinalityEstimation> {
                self.0.estimate_cardinality(query)
            }

            fn materialization_cost(
                &self,
                estimation: &CardinalityEstimation,
            ) -> OperationResult<usize> {
                self.0.materialization_cost(estimation)
            }

            fn filter_io(
                &self,
                filter: &Filter,
                estimation: &CardinalityEstimation,
            ) -> Option<FilterIo> {
                self.0.filter_io(filter, estimation)
            }

            fn estimate_nested_cardinality(
                &self,
                query: &Filter,
                nested_path: &JsonPath,
            ) -> OperationResult<CardinalityEstimation> {
                self.0.estimate_nested_cardinality(query, nested_path)
            }

            fn query_points(
                &self,
                filter: &Filter,
                is_stopped: &AtomicBool,
            ) -> OperationResult<Vec<PointOffsetType>> {
                self.0.query_points(filter, is_stopped)
            }

            fn indexed_points(&self, field: PayloadKeyTypeRef) -> OperationResult<usize> {
                self.0.indexed_points(field)
            }

            fn filter_context<'a>(
                &'a self,
                filter: &'a Filter,
            ) -> OperationResult<OptimizedFilter<'a>> {
                self.0.filter_context(filter)
            }

            fn filter_context_for_serial_checks<'a>(
                &'a self,
                filter: &'a Filter,
            ) -> OperationResult<OptimizedFilter<'a>> {
                self.0.filter_context_for_serial_checks(filter)
            }

            fn numeric_index_for(
                &self,
                key: &PayloadKeyType,
            ) -> Option<impl NumericFieldIndexRead + '_> {
                self.0.numeric_index_for(key)
            }

            fn facet_index_for(&self, key: &JsonPath) -> Option<impl FacetIndex + '_> {
                self.0.facet_index_for(key)
            }

            fn read_facet_values(
                &self,
                key: &JsonPath,
                points: &[PointOffsetType],
                is_stopped: &AtomicBool,
            ) -> OperationResult<Option<AHashMap<PointOffsetType, Vec<FacetValue>>>> {
                self.0.read_facet_values(key, points, is_stopped)
            }

            fn fill_text_statistics(
                &self,
                field: PayloadKeyTypeRef,
                stats: &mut TextFieldStats,
                is_stopped: &AtomicBool,
            ) -> OperationResult<()> {
                self.0.fill_text_statistics(field, stats, is_stopped)
            }

            fn score_bm25(
                &self,
                field: PayloadKeyTypeRef,
                terms: &[String],
                context: &TextQueryContext<'_>,
                params: Bm25Params,
                accept: &Bm25Accept<'_, '_>,
                limit: usize,
            ) -> OperationResult<Vec<ScoredPointOffset>> {
                self.0
                    .score_bm25(field, terms, context, params, accept, limit)
            }

            fn get_telemetry_data(&self) -> OperationResult<Vec<PayloadIndexTelemetry>> {
                self.0.get_telemetry_data()
            }

            fn formula_scorer<'q>(
                &'q self,
                parsed_formula: &'q ParsedFormula,
                prefetches_scores: &'q [AHashMap<PointOffsetType, ScoreType>],
                queried_points: &ahash::AHashSet<PointOffsetType>,
            ) -> OperationResult<FormulaScorer<'q>> {
                self.0
                    .formula_scorer(parsed_formula, prefetches_scores, queried_points)
            }

            fn iter_filtered_points_first<'a>(
                &'a self,
                filter: &'a Filter,
                query_cardinality: &'a CardinalityEstimation,
                is_stopped: &'a AtomicBool,
                deferred_behavior: DeferredBehavior,
                first: Option<usize>,
            ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
                self.0.iter_filtered_points_first(
                    filter,
                    query_cardinality,
                    is_stopped,
                    deferred_behavior,
                    first,
                )
            }

            fn filter_candidates(
                &self,
                filter: &Filter,
                query_cardinality: &CardinalityEstimation,
                max_points: usize,
                is_stopped: &AtomicBool,
                deferred_behavior: DeferredBehavior,
            ) -> OperationResult<Option<FilterCandidates>> {
                self.0.filter_candidates(
                    filter,
                    query_cardinality,
                    max_points,
                    is_stopped,
                    deferred_behavior,
                )
            }

            fn for_each_payload_block(
                &self,
                field: PayloadKeyTypeRef,
                threshold: usize,
                f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
            ) -> OperationResult<()> {
                self.0.for_each_payload_block(field, threshold, f)
            }

            fn get_payload(&self, point_id: PointOffsetType) -> OperationResult<Payload> {
                self.1.fetch_add(1, Ordering::Relaxed);
                self.0.get_payload(point_id)
            }

            fn get_payload_sequential(
                &self,
                point_id: PointOffsetType,
            ) -> OperationResult<Payload> {
                self.1.fetch_add(1, Ordering::Relaxed);
                self.0.get_payload_sequential(point_id)
            }

            fn read_payloads<P: AccessPattern, U: common::universal_io::UserData>(
                &self,
                point_ids: impl Iterator<Item = (U, PointOffsetType)>,
                mut callback: impl FnMut(U, Payload) -> OperationResult<()>,
            ) -> OperationResult<()> {
                self.0
                    .read_payloads::<P, _>(point_ids, |user_data, payload| {
                        self.1.fetch_add(1, Ordering::Relaxed);
                        callback(user_data, payload)
                    })
            }

            fn read_payloads_raw<P: AccessPattern, U: common::universal_io::UserData>(
                &self,
                point_ids: impl Iterator<Item = (U, PointOffsetType)>,
                callback: impl FnMut(U, Option<&[u8]>) -> OperationResult<()>,
            ) -> OperationResult<()> {
                self.0.read_payloads_raw::<P, _>(point_ids, callback)
            }
        }

        let is_stopped = AtomicBool::new(false);
        let id_tracker = segment.id_tracker.borrow();
        let payload_index = segment.payload_index.borrow();
        let payload_storage = segment.payload_storage.borrow();
        let read_count = AtomicUsize::new(0);
        let mut records = None;

        payload_index.with_view(|index_view| {
            let counting_index = CountingPayloadIndex(&index_view, &read_count);
            let view = SegmentReadView {
                id_tracker: &*id_tracker,
                payload_index: &counting_index,
                payload_storage: &*payload_storage,
                vector_data: &segment.vector_data,
                segment_config: &segment.segment_config,
                appendable_flag: segment.appendable_flag,
                segment_uuid: segment.segment_uuid(),
            };
            records = Some(
                view.retrieve(
                    point_ids,
                    with_payload,
                    &WithVector::Bool(false),
                    &is_stopped,
                    DeferredBehavior::VisibleOnly,
                )
                .unwrap(),
            );
        });

        (records.unwrap(), read_count.load(Ordering::Relaxed))
    }

    #[test]
    fn test_retrieve_from_index_avoids_payload_storage_for_keyword_and_int() {
        use crate::data_types::index::IntegerIndexParams;
        use crate::types::{PayloadContainer as _, PayloadSchemaParams};

        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (mut segment, _) = build_two_point_segment(dir.path());
        let _scope = ambient::test_guard();

        // Point 1: keyword, negative int, nested array keyword, and a float on a keyword-indexed field.
        let p1: Payload = serde_json::from_str(
            r#"{
                "tag": "alpha",
                "num": -7,
                "num_range": 10,
                "items": [{"k": "x"}, {"k": "y"}],
                "mixed": "hello",
                "flag": true,
                "uid": "550e8400-e29b-41d4-a716-446655440000"
            }"#,
        )
        .unwrap();
        // Point 2: multi-value keyword, large positive int, and a float fallback on `mixed`.
        let p2: Payload = serde_json::from_str(
            r#"{
                "tag": ["beta", "gamma"],
                "num": 42,
                "num_range": 20,
                "items": [{"k": "z"}],
                "mixed": 3.5,
                "flag": false,
                "uid": "550e8400-e29b-41d4-a716-446655440001"
            }"#,
        )
        .unwrap();
        segment.set_full_payload(200, 1.into(), &p1).unwrap();
        segment.set_full_payload(201, 2.into(), &p2).unwrap();

        segment
            .create_field_index(
                202,
                &JsonPath::new("tag"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
        segment
            .create_field_index(
                203,
                &JsonPath::new("num"),
                Some(&PayloadFieldSchema::FieldParams(
                    PayloadSchemaParams::Integer(IntegerIndexParams {
                        lookup: Some(true),
                        range: Some(false),
                        ..Default::default()
                    }),
                )),
            )
            .unwrap();
        segment
            .create_field_index(
                204,
                &JsonPath::new("num_range"),
                Some(&PayloadFieldSchema::FieldParams(
                    PayloadSchemaParams::Integer(IntegerIndexParams {
                        lookup: Some(false),
                        range: Some(true),
                        ..Default::default()
                    }),
                )),
            )
            .unwrap();
        segment
            .create_field_index(
                205,
                &JsonPath::new("items[].k"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
        segment
            .create_field_index(
                206,
                &JsonPath::new("mixed"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
        segment
            .create_field_index(
                207,
                &JsonPath::new("flag"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Bool)),
            )
            .unwrap();
        segment
            .create_field_index(
                208,
                &JsonPath::new("uid"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Uuid)),
            )
            .unwrap();

        let is_stopped = AtomicBool::new(false);

        for (field, expect_storage_reads) in [
            ("tag", 0usize),
            ("num", 0usize),
            ("num_range", 2usize),
            ("items[].k", 0usize),
            ("mixed", 1usize),
            ("flag", 2usize),
            ("uid", 2usize),
            ("items[0].k", 2usize),
        ] {
            let key = JsonPath::new(field);
            let with_payload_index = WithPayload {
                enable: true,
                payload_selector: Some(PayloadSelector::Include(PayloadSelectorInclude::new(
                    vec![key.clone()],
                ))),
                from_index: true,
            };
            let with_payload_storage = WithPayload {
                enable: true,
                payload_selector: Some(PayloadSelector::Include(PayloadSelectorInclude::new(
                    vec![key.clone()],
                ))),
                from_index: false,
            };

            let (got, read_count) = retrieve_counting_payload_reads(
                &segment,
                &[1.into(), 2.into()],
                &with_payload_index,
            );

            assert_eq!(
                read_count, expect_storage_reads,
                "unexpected payload storage reads for field {field}"
            );

            let baseline = segment
                .retrieve(
                    &[1.into(), 2.into()],
                    &with_payload_storage,
                    &WithVector::Bool(false),
                    &is_stopped,
                    DeferredBehavior::VisibleOnly,
                )
                .unwrap();
            for pid in [1.into(), 2.into()] {
                let expected_vals: Vec<_> = baseline[&pid]
                    .payload
                    .as_ref()
                    .unwrap()
                    .get_value(&key)
                    .iter()
                    .cloned()
                    .collect();
                let got_vals: Vec<_> = got[&pid]
                    .payload
                    .as_ref()
                    .unwrap()
                    .get_value(&key)
                    .iter()
                    .cloned()
                    .collect();
                let flatten = |vals: Vec<&serde_json::Value>| -> Vec<serde_json::Value> {
                    vals.into_iter()
                        .flat_map(|v| match v {
                            serde_json::Value::Array(arr) => arr.clone(),
                            other @ (serde_json::Value::Null
                            | serde_json::Value::Bool(_)
                            | serde_json::Value::Number(_)
                            | serde_json::Value::String(_)
                            | serde_json::Value::Object(_)) => vec![other.clone()],
                        })
                        .collect()
                };
                assert_eq!(
                    flatten(got_vals),
                    flatten(expected_vals),
                    "value mismatch for field {field} on point {pid:?}"
                );
            }
        }
    }

    #[test]
    fn test_retrieve_from_index_stopped_before_iteration_returns_empty() {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (mut segment, _) = build_two_point_segment(dir.path());
        let _scope = ambient::test_guard();

        let p1: Payload = serde_json::from_str(r#"{"tag": "alpha"}"#).unwrap();
        segment.set_full_payload(200, 1.into(), &p1).unwrap();
        segment
            .create_field_index(
                201,
                &JsonPath::new("tag"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();

        let with_payload_index = WithPayload {
            enable: true,
            payload_selector: Some(PayloadSelector::Include(PayloadSelectorInclude::new(vec![
                JsonPath::new("tag"),
            ]))),
            from_index: true,
        };
        let with_payload_storage = WithPayload {
            from_index: false,
            ..with_payload_index.clone()
        };
        let is_stopped = AtomicBool::new(true);
        let id_tracker = segment.id_tracker.borrow();
        let payload_index = segment.payload_index.borrow();
        let payload_storage = segment.payload_storage.borrow();

        payload_index.with_view(|index_view| {
            let view = SegmentReadView {
                id_tracker: &*id_tracker,
                payload_index: &index_view,
                payload_storage: &*payload_storage,
                vector_data: &segment.vector_data,
                segment_config: &segment.segment_config,
                appendable_flag: segment.appendable_flag,
                segment_uuid: segment.segment_uuid(),
            };
            let indexed_res = view
                .retrieve(
                    &[1.into()],
                    &with_payload_index,
                    &WithVector::Bool(false),
                    &is_stopped,
                    DeferredBehavior::VisibleOnly,
                )
                .unwrap();
            let storage_res = view
                .retrieve(
                    &[1.into()],
                    &with_payload_storage,
                    &WithVector::Bool(false),
                    &is_stopped,
                    DeferredBehavior::VisibleOnly,
                )
                .unwrap();
            assert_eq!(indexed_res.len(), 1);
            assert!(indexed_res[&1.into()].payload.is_none());
            assert_eq!(storage_res.len(), 1);
            assert!(storage_res[&1.into()].payload.is_none());
        });
    }

    #[test]
    fn test_retrieve_from_index_matches_unindexed_group_keys_and_mixed_facet_fallback() {
        let indexed_dir = Builder::new().prefix("indexed").tempdir().unwrap();
        let bool_dir = Builder::new().prefix("bool_helper").tempdir().unwrap();
        let unindexed_dir = Builder::new().prefix("unindexed").tempdir().unwrap();
        let (mut indexed_seg, _) = build_two_point_segment(indexed_dir.path());
        let (mut bool_seg, _) = build_two_point_segment(bool_dir.path());
        let (mut unindexed_seg, _) = build_two_point_segment(unindexed_dir.path());
        let _scope = ambient::test_guard();

        let p1: Payload = serde_json::from_str(
            r#"{
                "tag": ["alpha"],
                "arr": ["b", "a", "b"],
                "mixed_idx": ["a", true],
                "mixed_null": ["alpha", null],
                "mixed_bool": ["alpha", true]
            }"#,
        )
        .unwrap();
        let p2: Payload = serde_json::from_str(
            r#"{
                "tag": "beta",
                "arr": ["c"],
                "mixed_idx": "only_kw",
                "mixed_null": "only_kw",
                "mixed_bool": "only_kw"
            }"#,
        )
        .unwrap();

        for (seg, p1, p2) in [
            (&mut indexed_seg, &p1, &p2),
            (&mut bool_seg, &p1, &p2),
            (&mut unindexed_seg, &p1, &p2),
        ] {
            seg.set_full_payload(200, 1.into(), p1).unwrap();
            seg.set_full_payload(201, 2.into(), p2).unwrap();
        }
        for (op, field) in [
            (202, "tag"),
            (203, "arr"),
            (204, "mixed_idx"),
            (205, "mixed_null"),
            (206, "mixed_bool"),
        ] {
            indexed_seg
                .create_field_index(
                    op,
                    &JsonPath::new(field),
                    Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
                )
                .unwrap();
        }
        bool_seg
            .create_field_index(
                207,
                &JsonPath::new("mixed_idx"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Bool)),
            )
            .unwrap();
        let bool_indexes = bool_seg
            .payload_index
            .borrow_mut()
            .field_indexes
            .remove(&JsonPath::new("mixed_idx"))
            .unwrap()
            .into_iter()
            .filter(|idx| matches!(idx, crate::index::field_index::FieldIndex::BoolIndex(_)));
        indexed_seg
            .payload_index
            .borrow_mut()
            .field_indexes
            .get_mut(&JsonPath::new("mixed_idx"))
            .unwrap()
            .extend(bool_indexes);

        use crate::types::PayloadContainer as _;

        let is_stopped = AtomicBool::new(false);
        for (field, expect_storage_reads) in [
            ("tag", 0usize),
            ("arr", 0usize),
            ("mixed_idx", 1usize),
            ("mixed_null", 1usize),
        ] {
            let key = JsonPath::new(field);
            let with_payload = WithPayload {
                enable: true,
                payload_selector: Some(PayloadSelector::Include(PayloadSelectorInclude::new(
                    vec![key.clone()],
                ))),
                from_index: true,
            };
            let (indexed_res, read_count) =
                retrieve_counting_payload_reads(&indexed_seg, &[1.into(), 2.into()], &with_payload);
            assert_eq!(
                read_count, expect_storage_reads,
                "unexpected payload storage reads for field {field}"
            );
            let unindexed_res = unindexed_seg
                .retrieve(
                    &[1.into(), 2.into()],
                    &with_payload,
                    &WithVector::Bool(false),
                    &is_stopped,
                    DeferredBehavior::VisibleOnly,
                )
                .unwrap();
            if field == "arr" {
                // Unindexed storage reads preserve the original payload without sorting/deduping.
                assert_eq!(
                    unindexed_res[&1.into()].payload.as_ref().unwrap().0["arr"],
                    serde_json::json!(["b", "a", "b"]),
                );
            }
            for pid in [1.into(), 2.into()] {
                let mut indexed_vals = indexed_res[&pid]
                    .payload
                    .as_ref()
                    .unwrap()
                    .get_value(&key)
                    .into_iter()
                    .flat_map(|v| match v {
                        serde_json::Value::Array(arr) => arr.clone(),
                        other => vec![other.clone()],
                    })
                    .collect::<Vec<_>>();
                let mut unindexed_vals = unindexed_res[&pid]
                    .payload
                    .as_ref()
                    .unwrap()
                    .get_value(&key)
                    .into_iter()
                    .flat_map(|v| match v {
                        serde_json::Value::Array(arr) => arr.clone(),
                        other => vec![other.clone()],
                    })
                    .collect::<Vec<_>>();
                indexed_vals.sort_by_key(|v| v.to_string());
                indexed_vals.dedup();
                unindexed_vals.sort_by_key(|v| v.to_string());
                unindexed_vals.dedup();
                assert_eq!(
                    indexed_vals, unindexed_vals,
                    "group key mismatch for field {field} point {pid:?}"
                );
            }
        }

        // Mixed array without a bool index reads only the indexed keyword value.
        let mixed_bool_payload = WithPayload {
            enable: true,
            payload_selector: Some(PayloadSelector::Include(PayloadSelectorInclude::new(vec![
                JsonPath::new("mixed_bool"),
            ]))),
            from_index: true,
        };
        let (mixed_bool_res, mixed_bool_reads) = retrieve_counting_payload_reads(
            &indexed_seg,
            &[1.into(), 2.into()],
            &mixed_bool_payload,
        );
        assert_eq!(mixed_bool_reads, 0);
        assert_eq!(
            mixed_bool_res[&1.into()].payload.as_ref().unwrap().0["mixed_bool"],
            serde_json::json!("alpha"),
        );
    }

    #[test]
    fn test_read_facet_values_respects_is_stopped() {
        use std::sync::atomic::AtomicUsize;

        use crate::index::PayloadIndexRead;
        use crate::index::field_index::FacetIndex as _;

        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (mut segment, _) = build_two_point_segment(dir.path());
        let _scope = ambient::test_guard();

        let p1: Payload = serde_json::from_str(r#"{"tag": "alpha"}"#).unwrap();
        let p2: Payload = serde_json::from_str(r#"{"tag": "beta"}"#).unwrap();
        segment.set_full_payload(200, 1.into(), &p1).unwrap();
        segment.set_full_payload(201, 2.into(), &p2).unwrap();
        segment
            .create_field_index(
                202,
                &JsonPath::new("tag"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();

        let payload_index = segment.payload_index.borrow();
        let key = JsonPath::new("tag");
        let stopped = AtomicBool::new(true);
        payload_index.with_view(|view| {
            let map = view
                .read_facet_values(&key, &[0, 1], &stopped)
                .unwrap()
                .unwrap();
            assert!(map.is_empty());
        });

        // Also check mid-iteration stopping through FacetIndex::for_points_values + stop_if.
        let active = AtomicBool::new(false);
        let visited = AtomicUsize::new(0);
        payload_index.with_view(|view| {
            use common::iterator_ext::IteratorExt as _;

            let facet_idx = view.facet_index_for(&key).unwrap();
            facet_idx
                .for_points_values([0, 1].into_iter().stop_if(&active), |_offset, _vals| {
                    visited.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    active.store(true, std::sync::atomic::Ordering::Relaxed);
                })
                .unwrap();
        });
        assert_eq!(visited.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn test_retrieve_from_index_preserves_large_u64_group_keys() {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let (mut segment, _) = build_two_point_segment(dir.path());
        let _scope = ambient::test_guard();

        let p1: Payload = serde_json::from_str(r#"{"g": 9223372036854775807}"#).unwrap();
        let p2: Payload = serde_json::from_str(r#"{"g": 9223372036854775808}"#).unwrap();
        segment.set_full_payload(200, 1.into(), &p1).unwrap();
        segment.set_full_payload(201, 2.into(), &p2).unwrap();
        segment
            .create_field_index(
                202,
                &JsonPath::new("g"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Integer)),
            )
            .unwrap();

        let with_payload = WithPayload {
            enable: true,
            payload_selector: Some(PayloadSelector::Include(PayloadSelectorInclude::new(vec![
                JsonPath::new("g"),
            ]))),
            from_index: true,
        };
        let (res, read_count) =
            retrieve_counting_payload_reads(&segment, &[1.into(), 2.into()], &with_payload);
        assert_eq!(read_count, 2);
        assert_eq!(
            res[&1.into()].payload.as_ref().unwrap().0["g"],
            serde_json::json!(9223372036854775807_u64),
        );
        assert_eq!(
            res[&2.into()].payload.as_ref().unwrap().0["g"],
            serde_json::json!(9223372036854775808_u64),
        );
    }
}
