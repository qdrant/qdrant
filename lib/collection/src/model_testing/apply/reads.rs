use std::collections::HashMap;
use std::num::NonZeroU32;

use ahash::{AHashMap, AHashSet};
use api::rest::RecommendStrategy;
use common::ambient::{AmbientContext, AmbientFutureExt};
use segment::common::reciprocal_rank_fusion::DEFAULT_RRF_K;
use segment::data_types::facets::{FacetParams, FacetValue};
use segment::data_types::modifier::Modifier;
use segment::data_types::order_by::{Direction, OrderBy, OrderByInterface, OrderValue};
use segment::data_types::vectors::{
    MultiDenseVectorInternal, NamedQuery, VectorInternal, VectorStructInternal,
};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::index::field_index::full_text_index::Bm25Params;
use segment::index::field_index::full_text_index::tokenizers::Tokenizer;
use segment::types::{
    Payload, PayloadSchemaParams, PointIdType, ScoredPoint, SearchParams, SegmentType, Slice,
    VectorNameBuf, WithPayload, WithPayloadInterface, WithVector,
};
use serde_json::Value;
use shard::locked_segment::LockedSegment;
use shard::query::query_enum::QueryEnum;
use shard::query::text::TextScoringQuery;
use shard::query::{FusionInternal, ScoringQuery, ShardPrefetch, ShardQueryRequest};
use shard::scroll::ScrollRequestInternal;
use shard::segment_holder::SegmentId;
use sparse::common::sparse_vector::SparseVector;

use super::super::op::{
    FilterExpr, FusionKind, ModelFilter, NamedVectors, Prefetch, QUERY_TEXT_ALL, ScrollFilter,
    canonical_sparse, dense_diff, dense_matches, has_num, is_empty_filter, is_empty_matches,
    is_null_filter, is_null_matches, match_has_id_filter, match_has_vector_filter,
    match_num_and_slice_filter, match_num_filter, match_slice_filter, match_tag_filter,
    match_url_prefix_filter, num_matches, optional_read_filter, passes_read_filters, tag_matches,
    url_prefix_matches,
};
use super::super::{Model, VectorValue};
use crate::collection::Collection;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::{
    CoreSearchRequest, CountRequestInternal, PointRequestInternal, RecommendExample,
    RecommendRequestInternal, UsingVector,
};
use crate::recommendations::recommend_by;

/// Assert two id sets are equal; on failure, panic with only the symmetric difference
/// instead of dumping both full sets (much friendlier when sets have hundreds of entries).
fn assert_id_sets_eq(
    returned: &AHashSet<PointIdType>,
    expected: &AHashSet<PointIdType>,
    ctx: &str,
) {
    if returned == expected {
        return;
    }
    let missing: Vec<_> = expected.difference(returned).copied().collect();
    let extra: Vec<_> = returned.difference(expected).copied().collect();
    panic!(
        "{ctx}: id-set mismatch (returned {} ids, expected {}); \
         missing from returned: {missing:?}; \
         extra in returned: {extra:?}",
        returned.len(),
        expected.len(),
    );
}

/// Compare a returned `HashMap<VectorName, VectorInternal>` against the model's `NamedVectors`.
/// `ctx` is the originating op name (e.g. "RetrieveRandom" / "RetrieveExisting"), prefixed
/// into every assertion message so failures point at the exact op variant.
pub(super) fn assert_named_vectors_match(
    returned: &HashMap<VectorNameBuf, VectorInternal>,
    expected: &NamedVectors,
    id: PointIdType,
    ctx: &str,
) {
    // Returned names should be a subset of expected (vectors may have been deleted from a point;
    // the engine returns whatever is currently present).
    for (name, ret_vec) in returned {
        let exp = expected.get(name).unwrap_or_else(|| {
            panic!("{ctx} for {id:?} returned vector `{name}` that the model doesn't have")
        });
        match (ret_vec, exp) {
            (VectorInternal::Dense(a), VectorValue::Dense(b)) => {
                assert!(
                    dense_matches(name, a, b),
                    "{ctx}: dense vector `{name}` value divergence for id {id:?}: \
                     engine {a:?}, model {b:?}; {}",
                    dense_diff(a, b),
                );
            }
            (VectorInternal::Sparse(a), VectorValue::Sparse(b)) => {
                assert_eq!(
                    &canonical_sparse(a),
                    b,
                    "{ctx}: sparse vector `{name}` mismatch for id {id:?}",
                );
            }
            (VectorInternal::MultiDense(a), VectorValue::MultiDense(b)) => {
                // Internal stores `{ flattened_vectors, dim }`; un-flatten into rows for
                // direct comparison against the model's `Vec<Vec<f32>>`.
                assert!(
                    a.dim > 0 && a.flattened_vectors.len() % a.dim == 0,
                    "{ctx}: multi-dense vector `{name}` has malformed internal shape for id {id:?}",
                );
                let returned_rows: Vec<Vec<f32>> = a
                    .flattened_vectors
                    .chunks(a.dim)
                    .map(<[f32]>::to_vec)
                    .collect();
                assert_eq!(
                    &returned_rows, b,
                    "{ctx}: multi-dense vector `{name}` mismatch for id {id:?}",
                );
            }
            (other_a, other_b) => panic!(
                "{ctx}: vector type mismatch for `{name}` id {id:?}: engine returned {other_a:?}, \
                 model has {other_b:?}",
            ),
        }
    }
    // Each model-side vector should also appear in the returned map.
    for name in expected.keys() {
        assert!(
            returned.contains_key(name),
            "{ctx} for {id:?} is missing vector `{name}` that the model has",
        );
    }
}

pub(super) async fn apply_retrieve(
    collection: &Collection,
    model: &Model,
    ids: &[PointIdType],
    ctx: &str,
) {
    let records = collection
        .retrieve(
            PointRequestInternal {
                ids: ids.to_vec(),
                with_payload: Some(WithPayloadInterface::Bool(true)),
                with_vector: WithVector::Bool(true),
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("{ctx} failed: {e:?}"));
    let returned: AHashSet<PointIdType> = records.iter().map(|r| r.id).collect();
    for id in ids {
        let in_model = model.contains_key(id);
        let in_returned = returned.contains(id);
        assert_eq!(
            in_model, in_returned,
            "{ctx} membership mismatch for id {id:?}: model={in_model}, returned={in_returned}"
        );
    }
    for record in &records {
        let entry = model
            .get(&record.id)
            .unwrap_or_else(|| panic!("{ctx} returned unknown id {:?}", record.id));
        let named = match record.vector.as_ref().expect("retrieve vector missing") {
            VectorStructInternal::Named(m) => m,
            other @ (VectorStructInternal::Single(_) | VectorStructInternal::MultiDense(_)) => {
                panic!("{ctx}: expected Named vector struct, got {other:?}")
            }
        };
        assert_named_vectors_match(named, &entry.vectors, record.id, ctx);
        let actual_payload = record.payload.clone().unwrap_or_default();
        assert_eq!(
            &actual_payload, &entry.payload,
            "{ctx} payload mismatch for id {:?}",
            record.id,
        );
    }
}

/// Retrieve with `with_payload`/`with_vector` *selectors* and assert the engine returns exactly
/// the selected subset of payload + vectors for each (existing) id.
pub(super) async fn apply_retrieve_selective(
    collection: &Collection,
    model: &Model,
    ids: &[PointIdType],
    with_payload: &WithPayloadInterface,
    with_vector: &WithVector,
) {
    let records = collection
        .retrieve(
            PointRequestInternal {
                ids: ids.to_vec(),
                with_payload: Some(with_payload.clone()),
                with_vector: with_vector.clone(),
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("RetrieveSelective failed");

    let returned: AHashSet<PointIdType> = records.iter().map(|r| r.id).collect();
    for id in ids {
        let in_model = model.contains_key(id);
        let in_returned = returned.contains(id);
        assert_eq!(
            in_model, in_returned,
            "RetrieveSelective membership mismatch for id {id:?}: model={in_model}, returned={in_returned}"
        );
    }

    let payload_enabled = with_payload.is_required();
    // Reuse the engine's own selector processing so the expected payload matches exactly,
    // regardless of include/exclude pattern semantics.
    let payload_proc = WithPayload::from(with_payload.clone());

    for record in &records {
        let entry = model
            .get(&record.id)
            .unwrap_or_else(|| panic!("RetrieveSelective returned unknown id {:?}", record.id));

        // ── payload ──
        if payload_enabled {
            let mut expected = entry.payload.clone();
            if let Some(selector) = &payload_proc.payload_selector {
                expected = selector.process(expected);
            }
            let actual = record.payload.clone().unwrap_or_default();
            assert_eq!(
                actual, expected,
                "RetrieveSelective payload mismatch for id {:?} (with_payload={with_payload:?})",
                record.id,
            );
        } else {
            assert!(
                record.payload.is_none(),
                "RetrieveSelective returned payload for id {:?} despite with_payload={with_payload:?}",
                record.id,
            );
        }

        // ── vectors ──
        match with_vector {
            WithVector::Bool(false) => {
                assert!(
                    record.vector.is_none(),
                    "RetrieveSelective returned vectors for id {:?} despite with_vector=false",
                    record.id,
                );
            }
            WithVector::Bool(true) => {
                let named = expect_named(record, "RetrieveSelective");
                assert_named_vectors_match(named, &entry.vectors, record.id, "RetrieveSelective");
            }
            WithVector::Selector(names) => {
                // Expected = the requested names that the point actually has populated.
                let expected: NamedVectors = entry
                    .vectors
                    .iter()
                    .filter(|(name, _)| names.contains(*name))
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect();
                if expected.is_empty() {
                    // Engine returns no vector struct (or an empty one) when none of the
                    // requested names are present on the point.
                    if let Some(VectorStructInternal::Named(m)) = record.vector.as_ref() {
                        assert!(
                            m.is_empty(),
                            "RetrieveSelective(selector) returned {:?} for id {:?} but model expected none",
                            m.keys().collect::<Vec<_>>(),
                            record.id,
                        );
                    }
                } else {
                    let named = expect_named(record, "RetrieveSelective");
                    assert_named_vectors_match(
                        named,
                        &expected,
                        record.id,
                        "RetrieveSelective(selector)",
                    );
                }
            }
        }
    }
}

/// Extract the `Named` vector struct from a record, panicking on the unexpected single/multi forms.
fn expect_named<'a>(
    record: &'a shard::retrieve::record_internal::RecordInternal,
    ctx: &str,
) -> &'a HashMap<VectorNameBuf, VectorInternal> {
    match record.vector.as_ref().expect("retrieve vector missing") {
        VectorStructInternal::Named(m) => m,
        other @ (VectorStructInternal::Single(_) | VectorStructInternal::MultiDense(_)) => {
            panic!("{ctx}: expected Named vector struct, got {other:?}")
        }
    }
}

/// The model-side candidate set + size expectation shared by `Search` and `Query`: a point is a
/// candidate iff it has the queried vector populated *and* passes the optional `num` filter; the
/// engine should return at most `limit` of them.
pub(super) fn nearest_candidates(
    model: &Model,
    vector_name: &str,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
    limit: usize,
) -> (AHashSet<PointIdType>, usize) {
    let candidates: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| entry.vectors.contains_key(vector_name))
        .filter(|(_, entry)| passes_read_filters(&entry.payload, filter_num, filter_url_prefix))
        .map(|(id, _)| *id)
        .collect();
    let expected_len = limit.min(candidates.len());
    (candidates, expected_len)
}

/// Whether a nearest query should match the candidate set *exactly* (top-k) rather than being a
/// mere upper bound. Only an exact scan over dense / multi-dense vectors qualifies:
/// - dense `exact=true`: exact scan → exactly top-k;
/// - dense `exact=false` (HNSW): recall < 1.0 or a restrictive filter may return fewer;
/// - sparse: the effective candidate set is "points with non-zero overlap", data-dependent and
///   smaller, so it's only ever an upper bound;
/// - multi-dense (MaxSim) over an exact scan returns every candidate, so it joins the strict path.
fn nearest_is_strict(exact: bool, query: &VectorValue) -> bool {
    exact && matches!(query, VectorValue::Dense(_) | VectorValue::MultiDense(_))
}

/// Per-result membership invariants shared by `Search` and `Query`: every returned id must exist
/// in the model, have the queried vector populated, and (when filtering) match the `num` filter.
/// `label` is the originating op name, prefixed into failure messages.
pub(super) fn assert_nearest_results_valid(
    results_ids: impl IntoIterator<Item = PointIdType>,
    model: &Model,
    vector_name: &str,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
    label: &str,
) {
    for id in results_ids {
        let entry = model
            .get(&id)
            .unwrap_or_else(|| panic!("{label} returned unknown id {id:?}"));
        assert!(
            entry.vectors.contains_key(vector_name),
            "{label} returned id {id:?} that doesn't have vector `{vector_name}`",
        );
        assert!(
            passes_read_filters(&entry.payload, filter_num, filter_url_prefix),
            "{label}(filter num={filter_num:?}, url_prefix={filter_url_prefix:?}) returned id {id:?} that does not match",
        );
    }
}

/// The full strict/upper-bound size check shared by `Search` and `Query`, including the rich
/// diagnostic probes (retrieve / count / scroll / retry) emitted on a strict-mode mismatch.
///
/// `label` distinguishes the originating API in messages. `retry_ids` is the id set from a second
/// run of the *same* API the caller just issued (so the API-specific request stays at the call
/// site); it's used only to report whether a mismatch is deterministic or flapping.
#[allow(clippy::too_many_arguments)]
async fn assert_nearest_size_invariant(
    collection: &Collection,
    label: &str,
    returned_ids: &AHashSet<PointIdType>,
    retry_ids: &AHashSet<PointIdType>,
    candidates: &AHashSet<PointIdType>,
    expected_len: usize,
    strict: bool,
    vector_name: &str,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
    limit: usize,
) {
    if !strict {
        assert!(
            returned_ids.len() <= expected_len,
            "{label}(approx, name={vector_name}, filter_num={filter_num:?}, filter_url_prefix={filter_url_prefix:?}) returned {} points, expected at most {expected_len}",
            returned_ids.len(),
        );
        return;
    }
    if returned_ids.len() == expected_len {
        return;
    }

    let mut missing: Vec<_> = candidates.difference(returned_ids).copied().collect();
    let mut extra: Vec<_> = returned_ids.difference(candidates).copied().collect();
    missing.sort();
    extra.sort();

    // Follow-up probes before panicking — classify the bug.
    //   1. Does Retrieve see the missing point(s)?
    //   2. Does CountByFilter see the right count?
    //   3. Does scroll(filter) agree with the model's candidate set?
    //   4. Did the retry give the same wrong answer (consistent vs flapping)?
    let probe_retrieve = collection
        .retrieve(
            PointRequestInternal {
                ids: missing.clone(),
                with_payload: Some(WithPayloadInterface::Bool(true)),
                with_vector: WithVector::Bool(true),
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await;
    let retrieved_summary = match probe_retrieve {
        Ok(records) => records
            .iter()
            .map(|r| {
                let has_vec =
                    r.vector
                        .as_ref()
                        .and_then(|v| match v {
                            VectorStructInternal::Named(m) => Some(m.contains_key(vector_name)),
                            VectorStructInternal::Single(_)
                            | VectorStructInternal::MultiDense(_) => None,
                        })
                        .unwrap_or(false);
                let has_num = r
                    .payload
                    .as_ref()
                    .is_some_and(|p| passes_read_filters(p, filter_num, filter_url_prefix));
                format!("{:?}{{vec:{has_vec}, filter_match:{has_num}}}", r.id)
            })
            .collect::<Vec<_>>()
            .join(", "),
        Err(e) => format!("retrieve failed: {e:?}"),
    };

    let probe_count = collection
        .count(
            CountRequestInternal {
                filter: optional_read_filter(filter_num, filter_url_prefix),
                exact: true,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await;
    let count_summary = match probe_count {
        Ok(c) => format!("{}", c.count),
        Err(e) => format!("err: {e:?}"),
    };

    // Scroll by the same filter — gives us the exact id list the engine thinks matches.
    // If this set differs from the model's `candidates`, the payload index is out of sync.
    let probe_scroll = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(usize::MAX),
                filter: optional_read_filter(filter_num, filter_url_prefix),
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: WithVector::Bool(false),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await;
    let scroll_summary = match probe_scroll {
        Ok(s) => {
            let mut engine_ids: Vec<PointIdType> = s.points.iter().map(|r| r.id).collect();
            engine_ids.sort();
            let engine_set: AHashSet<_> = engine_ids.iter().copied().collect();
            let mut ghost: Vec<_> = engine_set.difference(candidates).copied().collect();
            let mut missing_from_engine: Vec<_> =
                candidates.difference(&engine_set).copied().collect();
            ghost.sort();
            missing_from_engine.sort();
            format!(
                "engine has {} ids matching filter; ghost (engine but not model): {ghost:?}; \
                 missing from engine (in model but not engine scroll): {missing_from_engine:?}",
                engine_ids.len(),
            )
        }
        Err(e) => format!("err: {e:?}"),
    };

    let still_missing: Vec<_> = missing
        .iter()
        .filter(|id| !retry_ids.contains(id))
        .copied()
        .collect();
    let retry_summary = format!(
        "retry returned {} points, still missing: {still_missing:?}",
        retry_ids.len(),
    );

    panic!(
        "{label}(exact, name={vector_name}, filter_num={filter_num:?}, filter_url_prefix={filter_url_prefix:?}, limit={limit}) returned \
         {} points, expected {expected_len} (candidates: {}); \
         missing from result: {missing:?}; extra in result: {extra:?}\n\
         PROBE: retrieve(missing) = [{retrieved_summary}]\n\
         PROBE: count(filter) = {count_summary} (model says {})\n\
         PROBE: scroll(filter) — {scroll_summary}\n\
         PROBE: {retry_summary}",
        returned_ids.len(),
        candidates.len(),
        candidates.len(),
    );
}

/// Sparse nearest scores must equal the model's dot product exactly. Generated sparse values
/// come from {0.25, 0.5, 0.75, 1.0} with at most 6 nonzeros, so every product and partial sum is
/// a multiple of 1/16 and representable in f32: the sum is exact in any order. This catches
/// stale postings left in the sparse index, which add to a point's score or make a point with
/// no overlap a hit.
///
/// With the IDF modifier each term also has a weight that depends on the postings of the whole
/// shard, which the model does not track. The weights are positive, so what remains is that a
/// score is above zero exactly when the vectors share a term.
async fn assert_sparse_scores(
    collection: &Collection,
    returned: &[(PointIdType, f32)],
    model: &Model,
    vector_name: &str,
    query: &VectorValue,
    label: &str,
) {
    let VectorValue::Sparse(query) = query else {
        return;
    };
    // Not the setting drawn for the run: a recreated vector name comes back without IDF.
    let idf = collection
        .collection_config
        .read()
        .await
        .params
        .sparse_vectors
        .as_ref()
        .and_then(|params| params.get(vector_name))
        .is_some_and(|params| params.modifier == Some(Modifier::Idf));
    for &(id, score) in returned {
        // Membership is checked by `assert_nearest_results_valid`.
        let Some(VectorValue::Sparse(stored)) = model
            .get(&id)
            .and_then(|entry| entry.vectors.get(vector_name))
        else {
            continue;
        };
        let expected = sparse_dot(query, stored);
        if idf {
            assert!(
                score.is_finite() && score >= 0.0 && (score > 0.0) == (expected > 0.0),
                "{label}(sparse with IDF, name={vector_name}) id {id:?} scored {score}, model dot \
                 product is {expected}; query: {query:?}; stored: {stored:?}",
            );
            continue;
        }
        assert_eq!(
            score, expected,
            "{label}(sparse, name={vector_name}) id {id:?} scored {score}, model dot product is \
             {expected}; query: {query:?}; stored: {stored:?}",
        );
    }
}

fn sparse_dot(a: &SparseVector, b: &SparseVector) -> f32 {
    a.indices
        .iter()
        .zip(&a.values)
        .filter_map(|(index, value)| {
            let position = b.indices.iter().position(|other| other == index)?;
            Some(value * b.values[position])
        })
        // `fold` from +0.0: `f32::sum` starts at -0.0, which prints confusingly in failures.
        .fold(0.0, |acc, product| acc + product)
}

pub(super) fn nearest_internal_query(query: &VectorValue) -> VectorInternal {
    match query {
        VectorValue::Dense(v) => VectorInternal::Dense(v.clone()),
        VectorValue::Sparse(s) => VectorInternal::Sparse(s.clone()),
        VectorValue::MultiDense(matrix) => VectorInternal::MultiDense(
            MultiDenseVectorInternal::try_from_matrix(matrix.clone()).expect("non-empty matrix"),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_search(
    collection: &Collection,
    model: &Model,
    vector_name: &str,
    query: &VectorValue,
    limit: usize,
    exact: bool,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) {
    let run = async || {
        let named_query = NamedQuery::new(nearest_internal_query(query), vector_name);
        collection
            .search(
                CoreSearchRequest {
                    query: QueryEnum::Nearest(named_query),
                    filter: optional_read_filter(filter_num, filter_url_prefix),
                    params: Some(SearchParams {
                        exact,
                        ..Default::default()
                    }),
                    limit,
                    offset: 0,
                    with_payload: None,
                    with_vector: None,
                    score_threshold: None,
                },
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .expect("search failed")
            .iter()
            .map(|r| (r.id, r.score))
            .collect::<Vec<_>>()
    };

    let returned = run().await;
    let returned_ids: AHashSet<PointIdType> = returned.iter().map(|(id, _)| *id).collect();
    let (candidates, expected_len) =
        nearest_candidates(model, vector_name, filter_num, filter_url_prefix, limit);
    let strict = nearest_is_strict(exact, query);

    // Only re-run for the diagnostic comparison when we're about to fail the strict check.
    let retry_ids = if strict && returned_ids.len() != expected_len {
        run().await.into_iter().map(|(id, _)| id).collect()
    } else {
        AHashSet::new()
    };
    assert_nearest_size_invariant(
        collection,
        "search",
        &returned_ids,
        &retry_ids,
        &candidates,
        expected_len,
        strict,
        vector_name,
        filter_num,
        filter_url_prefix,
        limit,
    )
    .await;
    assert_nearest_results_valid(
        returned_ids,
        model,
        vector_name,
        filter_num,
        filter_url_prefix,
        "search",
    );
    assert_sparse_scores(collection, &returned, model, vector_name, query, "search").await;
}

/// Basic coverage of the Query API. Issues a plain Nearest query (no prefetch/fusion) via
/// `collection.query`. Shares the exact same invariant checks as [`apply_search`] (candidate set,
/// strict top-k vs. upper bound, per-result membership, and the diagnostic probes on failure) — the
/// only difference is the request goes through the unified query entrypoint. Dense scores are
/// float-flaky so we never compare them; sparse scores are exact without IDF (see
/// [`assert_sparse_scores`]).
#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_query(
    collection: &Collection,
    model: &Model,
    vector_name: &str,
    query: &VectorValue,
    limit: usize,
    exact: bool,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) {
    let run = async || {
        let named_query = NamedQuery::new(nearest_internal_query(query), vector_name);
        collection
            .query(
                ShardQueryRequest {
                    prefetches: vec![],
                    query: Some(ScoringQuery::Vector(QueryEnum::Nearest(named_query))),
                    filter: optional_read_filter(filter_num, filter_url_prefix),
                    score_threshold: None,
                    limit,
                    offset: 0,
                    params: Some(SearchParams {
                        exact,
                        ..Default::default()
                    }),
                    with_vector: WithVector::Bool(false),
                    with_payload: WithPayloadInterface::Bool(false),
                    with_prefetch_scores: WithPrefetchScores::DISABLED,
                },
                None,
                None,
                ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .expect("query failed")
            .iter()
            .map(|r| (r.id, r.score))
            .collect::<Vec<_>>()
    };

    let returned = run().await;
    let returned_ids: AHashSet<PointIdType> = returned.iter().map(|(id, _)| *id).collect();
    let (candidates, expected_len) =
        nearest_candidates(model, vector_name, filter_num, filter_url_prefix, limit);
    let strict = nearest_is_strict(exact, query);

    let retry_ids = if strict && returned_ids.len() != expected_len {
        run().await.into_iter().map(|(id, _)| id).collect()
    } else {
        AHashSet::new()
    };
    assert_nearest_size_invariant(
        collection,
        "query",
        &returned_ids,
        &retry_ids,
        &candidates,
        expected_len,
        strict,
        vector_name,
        filter_num,
        filter_url_prefix,
        limit,
    )
    .await;
    assert_nearest_results_valid(
        returned_ids,
        model,
        vector_name,
        filter_num,
        filter_url_prefix,
        "query",
    );
    assert_sparse_scores(collection, &returned, model, vector_name, query, "query").await;
}

/// Coverage of the Query API's `prefetch` + fusion path (the plain `Query` op only does a top-level
/// Nearest). Each prefetch is an independent Nearest source; the outer query fuses their union with
/// RRF or DBSF, then the optional outer `num` filter applies on top.
///
/// Fusion ranking is score-based and approximate (and which points land in each prefetch's top-k is
/// score-dependent), so the oracle is upper-bound only — like the approximate `Search`/`Query`
/// path: every returned id must be some prefetch's candidate (its vector populated + that
/// prefetch's filter) *and* pass the outer filter, and the result size can't exceed the
/// outer-filtered union capped at `limit`. Scores and order are never checked.
pub(super) async fn apply_query_fusion(
    collection: &Collection,
    model: &Model,
    prefetches: &[Prefetch],
    fusion: FusionKind,
    limit: usize,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) {
    let shard_prefetches = prefetches
        .iter()
        .map(|p| {
            let named_query = NamedQuery::new(nearest_internal_query(&p.query), &p.vector_name);
            ShardPrefetch {
                prefetches: vec![],
                query: Some(ScoringQuery::Vector(QueryEnum::Nearest(named_query))),
                limit: p.limit,
                params: None,
                filter: p.filter_num.map(match_num_filter),
                score_threshold: None,
            }
        })
        .collect();
    let fusion_internal = match fusion {
        FusionKind::Rrf => FusionInternal::Rrf {
            k: DEFAULT_RRF_K,
            weights: None,
        },
        FusionKind::Dbsf => FusionInternal::Dbsf { weights: None },
    };
    let returned = collection
        .query(
            ShardQueryRequest {
                prefetches: shard_prefetches,
                query: Some(ScoringQuery::Fusion(fusion_internal)),
                filter: optional_read_filter(filter_num, filter_url_prefix),
                score_threshold: None,
                limit,
                offset: 0,
                params: None,
                with_vector: WithVector::Bool(false),
                with_payload: WithPayloadInterface::Bool(false),
                with_prefetch_scores: WithPrefetchScores::DISABLED,
            },
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("query fusion failed");
    // Collect ids as a Vec first so we can assert fusion actually deduplicated overlapping prefetch
    // hits — collapsing straight into a set would silently hide an engine returning a point twice.
    let returned_vec: Vec<PointIdType> = returned.iter().map(|r| r.id).collect();
    let returned_ids: AHashSet<PointIdType> = returned_vec.iter().copied().collect();
    assert_eq!(
        returned_vec.len(),
        returned_ids.len(),
        "query_fusion(fusion={fusion:?}, filter_num={filter_num:?}, filter_url_prefix={filter_url_prefix:?}) returned duplicate ids",
    );

    // Two independent upper bounds on the fused result, both narrowed by the outer `limit`:
    // - it's a subset of the outer-filtered union of every prefetch's candidates;
    // - it's no larger than the sum of per-prefetch caps (each prefetch returns at most
    //   `min(p.limit, |its candidates|)` points, and fusion only dedups that union smaller).
    // `nearest_candidates` hands back exactly that per-prefetch cap as its second element.
    let mut union: AHashSet<PointIdType> = AHashSet::new();
    let mut prefetch_cap = 0usize;
    for p in prefetches {
        let (candidates, cap) =
            nearest_candidates(model, &p.vector_name, p.filter_num, None, p.limit);
        prefetch_cap += cap;
        union.extend(candidates);
    }
    union.retain(|id| {
        model
            .get(id)
            .is_some_and(|e| passes_read_filters(&e.payload, filter_num, filter_url_prefix))
    });
    let expected_len = limit.min(union.len()).min(prefetch_cap);
    assert!(
        returned_ids.len() <= expected_len,
        "query_fusion(fusion={fusion:?}, filter_num={filter_num:?}, filter_url_prefix={filter_url_prefix:?}) returned {} points, expected at most {expected_len}",
        returned_ids.len(),
    );

    for id in &returned_ids {
        let entry = model
            .get(id)
            .unwrap_or_else(|| panic!("query_fusion returned unknown id {id:?}"));
        let is_prefetch_candidate = prefetches.iter().any(|p| {
            entry.vectors.contains_key(&p.vector_name)
                && p.filter_num.is_none_or(|n| num_matches(&entry.payload, n))
        });
        assert!(
            is_prefetch_candidate,
            "query_fusion returned id {id:?} matching no prefetch source",
        );
        assert!(
            passes_read_filters(&entry.payload, filter_num, filter_url_prefix),
            "query_fusion(outer filter num={filter_num:?}, url_prefix={filter_url_prefix:?}) returned id {id:?} that does not match",
        );
    }
}

pub(super) async fn apply_count_by_num(collection: &Collection, model: &Model, num: i64) {
    let actual = collection
        .count(
            CountRequestInternal {
                filter: Some(match_num_filter(num)),
                exact: true,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("count by filter failed")
        .count;
    let expected = model
        .values()
        .filter(|entry| num_matches(&entry.payload, num))
        .count();
    assert_eq!(actual, expected, "count(num=={num}) mismatch");
}

pub(super) async fn apply_count_by_slice(
    collection: &Collection,
    model: &Model,
    total: NonZeroU32,
    index: u32,
) {
    let actual = collection
        .count(
            CountRequestInternal {
                filter: Some(match_slice_filter(total, index)),
                exact: true,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("count by slice failed")
        .count;
    let slice = Slice { total, index };
    let expected = model.keys().filter(|id| slice.check(**id)).count();
    assert_eq!(
        actual, expected,
        "count(slice total={total} index={index}) mismatch"
    );
}

/// Map a model payload value to its facet representation. Only the facetable JSON kinds the
/// soak produces for `num`/`b` are handled (integer, bool).
fn facet_value_of(value: &serde_json::Value) -> Option<FacetValue> {
    match value {
        serde_json::Value::Bool(b) => Some(FacetValue::Bool(*b)),
        serde_json::Value::Number(n) => n.as_i64().map(FacetValue::Int),
        serde_json::Value::Null
        | serde_json::Value::String(_)
        | serde_json::Value::Array(_)
        | serde_json::Value::Object(_) => None,
    }
}

pub(super) async fn apply_facet(
    collection: &Collection,
    model: &Model,
    key: &str,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) {
    // `limit` is set well above any field's cardinality (`num` is 0..100, `b` is 2) so `exact`
    // facet returns every value with a nonzero count and nothing is truncated — letting us
    // compare the full per-value count map to the model.
    const FACET_LIMIT: usize = 1024;

    let response = collection
        .facet(
            FacetParams {
                key: key.parse().unwrap(),
                limit: FACET_LIMIT,
                filter: optional_read_filter(filter_num, filter_url_prefix),
                exact: true,
            },
            ShardSelectorInternal::All,
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("facet failed");

    // Compare every hit, zero counts included: a value whose points were all deleted or changed
    // must not be reported, even with count 0.
    let actual: HashMap<FacetValue, usize> = response
        .hits
        .into_iter()
        .map(|hit| (hit.value, hit.count))
        .collect();

    let mut expected: HashMap<FacetValue, usize> = HashMap::new();
    for entry in model.values() {
        if !passes_read_filters(&entry.payload, filter_num, filter_url_prefix) {
            continue;
        }
        if let Some(value) = entry.payload.0.get(key).and_then(facet_value_of) {
            *expected.entry(value).or_insert(0) += 1;
        }
    }

    assert_eq!(
        actual, expected,
        "facet(key={key}, filter_num={filter_num:?}, filter_url_prefix={filter_url_prefix:?}) mismatch",
    );
}

pub(super) async fn apply_scroll_filtered_by_num(collection: &Collection, model: &Model, num: i64) {
    let scroll = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(usize::MAX),
                filter: Some(match_num_filter(num)),
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: WithVector::Bool(false),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("scroll(filtered) failed");
    let returned: AHashSet<PointIdType> = scroll.points.iter().map(|r| r.id).collect();
    let expected: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| num_matches(&entry.payload, num))
        .map(|(id, _)| *id)
        .collect();
    assert_id_sets_eq(&returned, &expected, &format!("scroll(num=={num})"));
}

pub(super) async fn apply_count_by_tag(collection: &Collection, model: &Model, tag: &str) {
    let actual = collection
        .count(
            CountRequestInternal {
                filter: Some(match_tag_filter(tag)),
                exact: true,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("count by tag failed")
        .count;
    let expected = model
        .values()
        .filter(|entry| tag_matches(&entry.payload, tag))
        .count();
    assert_eq!(actual, expected, "count(tag=={tag:?}) mismatch");
}

pub(super) async fn apply_scroll_filtered_by_tag(
    collection: &Collection,
    model: &Model,
    tag: &str,
) {
    let scroll = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(usize::MAX),
                filter: Some(match_tag_filter(tag)),
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: WithVector::Bool(false),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("scroll(filtered by tag) failed");
    let returned: AHashSet<PointIdType> = scroll.points.iter().map(|r| r.id).collect();
    let expected: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| tag_matches(&entry.payload, tag))
        .map(|(id, _)| *id)
        .collect();
    assert_id_sets_eq(&returned, &expected, &format!("scroll(tag=={tag:?})"));
}

pub(super) async fn apply_count_matching(
    collection: &Collection,
    model: &Model,
    model_filter: &impl ModelFilter,
) {
    let actual = collection
        .count(
            CountRequestInternal {
                filter: Some(model_filter.filter()),
                exact: true,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("count({model_filter:?}) failed: {e:?}"))
        .count;
    let expected = model
        .values()
        .filter(|entry| model_filter.matches(&entry.payload))
        .count();
    assert_eq!(actual, expected, "count({model_filter:?}) mismatch");
}

pub(super) async fn apply_scroll_matching(
    collection: &Collection,
    model: &Model,
    model_filter: &impl ModelFilter,
) {
    let scroll = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(usize::MAX),
                filter: Some(model_filter.filter()),
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: WithVector::Bool(false),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("scroll({model_filter:?}) failed: {e:?}"));
    let returned: AHashSet<PointIdType> = scroll.points.iter().map(|r| r.id).collect();
    let expected: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| model_filter.matches(&entry.payload))
        .map(|(id, _)| *id)
        .collect();
    assert_id_sets_eq(&returned, &expected, &format!("scroll({model_filter:?})"));
}

pub(super) async fn apply_scroll_paged(
    collection: &Collection,
    model: &Model,
    limit: usize,
    filter: &ScrollFilter,
) {
    let engine_filter = match filter {
        ScrollFilter::None => None,
        ScrollFilter::Num(num) => Some(match_num_filter(*num)),
        ScrollFilter::Tag(tag) => Some(match_tag_filter(tag)),
        ScrollFilter::UrlPrefix(prefix) => Some(match_url_prefix_filter(prefix)),
        ScrollFilter::HasId(ids) => Some(match_has_id_filter(ids)),
        ScrollFilter::HasVector(name) => Some(match_has_vector_filter(name)),
        ScrollFilter::Slice { total, index } => Some(match_slice_filter(*total, *index)),
        ScrollFilter::NumAndSlice { num, total, index } => {
            Some(match_num_and_slice_filter(*num, *total, *index))
        }
        ScrollFilter::IsEmpty(key) => Some(is_empty_filter(key)),
        ScrollFilter::IsNull(key) => Some(is_null_filter(key)),
    };
    // Precompute the `has_id` set once so the per-point predicate is O(1).
    let has_id_set: AHashSet<PointIdType> = match filter {
        ScrollFilter::HasId(ids) => ids.iter().copied().collect(),
        ScrollFilter::None
        | ScrollFilter::Num(_)
        | ScrollFilter::Tag(_)
        | ScrollFilter::UrlPrefix(_)
        | ScrollFilter::HasVector(_)
        | ScrollFilter::Slice { .. }
        | ScrollFilter::NumAndSlice { .. }
        | ScrollFilter::IsEmpty(_)
        | ScrollFilter::IsNull(_) => AHashSet::new(),
    };
    let expected: AHashSet<PointIdType> = model
        .iter()
        .filter(|(id, entry)| match filter {
            ScrollFilter::None => true,
            ScrollFilter::Num(num) => num_matches(&entry.payload, *num),
            ScrollFilter::Tag(tag) => tag_matches(&entry.payload, tag),
            ScrollFilter::UrlPrefix(prefix) => url_prefix_matches(&entry.payload, prefix),
            ScrollFilter::HasId(_) => has_id_set.contains(*id),
            ScrollFilter::HasVector(name) => entry.vectors.contains_key(name),
            ScrollFilter::Slice { total, index } => Slice {
                total: *total,
                index: *index,
            }
            .check(**id),
            ScrollFilter::NumAndSlice { num, total, index } => {
                num_matches(&entry.payload, *num)
                    && Slice {
                        total: *total,
                        index: *index,
                    }
                    .check(**id)
            }
            ScrollFilter::IsEmpty(key) => is_empty_matches(&entry.payload, key),
            ScrollFilter::IsNull(key) => is_null_matches(&entry.payload, key),
        })
        .map(|(id, _)| *id)
        .collect();

    // Walk pages following `next_page_offset`, accumulating ids and asserting no id repeats.
    let mut seen: AHashSet<PointIdType> = AHashSet::new();
    let mut offset: Option<PointIdType> = None;
    // Upper bound on iterations: at least one point consumed per page, plus slack for the final
    // empty page. Guards against an infinite loop if the cursor ever fails to advance.
    let max_pages = expected.len() + 2;
    let mut pages = 0;
    loop {
        let scroll = collection
            .scroll_by(
                ScrollRequestInternal {
                    offset,
                    limit: Some(limit),
                    filter: engine_filter.clone(),
                    with_payload: Some(WithPayloadInterface::Bool(false)),
                    with_vector: WithVector::Bool(false),
                    order_by: None,
                },
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .expect("scroll(paged) failed");

        assert!(
            scroll.points.len() <= limit,
            "scroll(paged, limit={limit}) returned a page of {} points (> limit)",
            scroll.points.len(),
        );
        for record in &scroll.points {
            assert!(
                seen.insert(record.id),
                "scroll(paged) returned duplicate id {:?} across pages",
                record.id,
            );
        }

        pages += 1;
        assert!(
            pages <= max_pages + 1,
            "scroll(paged, limit={limit}) did not terminate after {pages} pages (cursor stuck?)",
        );

        match scroll.next_page_offset {
            Some(next) => offset = Some(next),
            None => break,
        }
    }

    assert_id_sets_eq(
        &seen,
        &expected,
        &format!("scroll(paged, filter={filter:?})"),
    );
}

pub(super) async fn apply_scroll_ordered(
    collection: &Collection,
    model: &Model,
    direction: Direction,
) {
    let scroll = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(usize::MAX),
                filter: None,
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: WithVector::Bool(false),
                order_by: Some(OrderByInterface::Struct(OrderBy {
                    key: "num".parse().unwrap(),
                    direction: Some(direction),
                    start_from: None,
                })),
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .expect("scroll(ordered) failed");

    // Pull (id, num) pairs from order_value on each record.
    let returned: Vec<(PointIdType, i64)> = scroll
        .points
        .iter()
        .map(|r| {
            let n = match r.order_value.as_ref().expect("order_value missing") {
                OrderValue::Int(i) => *i,
                other @ OrderValue::Float(_) => {
                    panic!("unexpected order_value variant: {other:?}")
                }
            };
            (r.id, n)
        })
        .collect();

    // 1. order_value must match the model's `num` for each returned id.
    for (id, n) in &returned {
        let entry = model.get(id).expect("ordered scroll returned unknown id");
        let model_num = entry
            .payload
            .0
            .get("num")
            .and_then(|v| v.as_i64())
            .expect("ordered scroll returned id without `num`");
        assert_eq!(
            *n, model_num,
            "ordered scroll order_value disagrees with model for id {id:?}",
        );
    }

    // 2. Returned order_values must be monotonic.
    for w in returned.windows(2) {
        let ok = match direction {
            Direction::Asc => w[0].1 <= w[1].1,
            Direction::Desc => w[0].1 >= w[1].1,
        };
        assert!(
            ok,
            "ordered scroll not monotonic ({direction:?}): {} then {}",
            w[0].1, w[1].1,
        );
    }

    // 3. Every model point with a `num` must appear in the result.
    let returned_ids: AHashSet<PointIdType> = returned.iter().map(|(id, _)| *id).collect();
    let expected_ids: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| has_num(&entry.payload))
        .map(|(id, _)| *id)
        .collect();
    assert_id_sets_eq(&returned_ids, &expected_ids, "ordered scroll");
}

pub(super) async fn apply_recommend(
    collection: &Collection,
    model: &Model,
    positive: &[PointIdType],
    negative: &[PointIdType],
    limit: usize,
    strategy: RecommendStrategy,
    vector_name: &str,
) {
    let results = recommend_by(
        RecommendRequestInternal {
            positive: positive
                .iter()
                .map(|id| RecommendExample::PointId(*id))
                .collect(),
            negative: negative
                .iter()
                .map(|id| RecommendExample::PointId(*id))
                .collect(),
            limit,
            strategy: Some(strategy),
            using: Some(UsingVector::Name(vector_name.to_string())),
            ..Default::default()
        },
        collection,
        |_name| async { unreachable!("no cross-collection lookup in this test") },
        None,
        None,
        ShardSelectorInternal::All,
        None,
    )
    .measured(AmbientContext::new())
    .await
    .expect("recommend failed");

    let excluded: AHashSet<PointIdType> = positive.iter().chain(negative.iter()).copied().collect();
    // Candidate points must (a) not be excluded and (b) have the requested vector populated.
    let candidate_count = model
        .iter()
        .filter(|(id, _)| !excluded.contains(id))
        .filter(|(_, entry)| entry.vectors.contains_key(vector_name))
        .count();
    let expected_len = limit.min(candidate_count);
    // `recommend_by` defaults to `params: None` which lowers to an approximate search; we only
    // assert an upper bound.
    assert!(
        results.len() <= expected_len,
        "recommend(name={vector_name}, {strategy:?}) returned {} points, expected at most {}",
        results.len(),
        expected_len,
    );
    for record in &results {
        let entry = model.get(&record.id).unwrap_or_else(|| {
            panic!(
                "recommend({strategy:?}) returned unknown id {:?}",
                record.id
            )
        });
        assert!(
            entry.vectors.contains_key(vector_name),
            "recommend returned id {:?} that doesn't have vector `{vector_name}`",
            record.id,
        );
        assert!(
            !excluded.contains(&record.id),
            "recommend({strategy:?}) returned excluded id {:?}",
            record.id,
        );
    }
}

/// A `t` document as BM25 counts it: the term frequencies and length of the string values of `t`,
/// as the field's tokenizer splits them. An array's values make one document, the boundaries
/// between them not counted. Any other value (`SetPayloadByKey` can make `t` an object) holds no
/// terms.
///
/// The tokenizer is the engine's, built from the field's params: a stemmer or a stopword list is
/// not something to reimplement here, and the tokenizers have tests of their own. What this checks
/// is everything after tokenization.
struct TextDoc {
    tf: AHashMap<String, u32>,
    len: u32,
}

fn text_doc(payload: &Payload, tokenizer: &Tokenizer) -> TextDoc {
    let strings: Vec<&str> = match payload.0.get("t") {
        Some(Value::String(text)) => vec![text.as_str()],
        Some(Value::Array(values)) => values.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let mut tf = AHashMap::new();
    let mut len = 0;
    for value in strings {
        tokenizer.tokenize_doc(value, |token| {
            *tf.entry(token.into_owned()).or_default() += 1;
            len += 1;
        });
    }
    TextDoc { tf, len }
}

/// The tokenizer of `t`'s text index, from the collection's payload schema.
fn text_tokenizer(collection: &Collection) -> Tokenizer {
    let schema = collection
        .payload_key_index_schema(&"t".parse().unwrap())
        .expect("`t` is indexed eagerly");
    let PayloadSchemaParams::Text(params) = schema.expand().into_owned() else {
        panic!("`t` is indexed as {schema:?}, not as text");
    };
    Tokenizer::new_from_text_index_params(&params)
}

/// What a document's BM25 score depends on, once the shard's statistics are fixed: each query
/// term's frequency and the document length. `k1 = 0` keeps only whether a term is present, and
/// `k1 = 0` or `b = 0` drops the length.
fn bm25_features(doc: &TextDoc, terms: &[String], params: Bm25Params) -> (Vec<u32>, u32) {
    let tf = terms
        .iter()
        .map(|term| {
            let tf = doc.tf.get(term).copied().unwrap_or(0);
            if params.k1 == 0.0 { tf.min(1) } else { tf }
        })
        .collect();
    let len = if params.k1 == 0.0 || params.b == 0.0 {
        0
    } else {
        doc.len
    };
    (tf, len)
}

fn scores_match(a: f32, b: f32) -> bool {
    (a - b).abs() <= 1e-4 * a.abs().max(b.abs()).max(1.0)
}

/// BM25 over `t` through the query API.
///
/// Across the collection and on each shard alone: every result is a live match, appears once,
/// and ranks best first, and every match comes back when they fit. On each shard, where one
/// gather serves every segment, the score is a function of the document: equal term frequencies
/// and length score the same, and a document with at least another's frequencies and no more
/// length does not score lower. Neither needs the statistics, so both hold while the optimizer
/// runs.
///
/// Across queries, which only holds while the statistics stay put: each shard's ranking is taken
/// before and after the others, and when the two agree and the shard holds the same segments at
/// both ends, the top `top_k` of a shard are the top of its full ranking (what the scorer's pruning
/// must get right) and the collection's top `limit` is the merge of the shards'. Equal rankings
/// alone are not enough: when an optimization or a snapshot ends, the points of its temp segment
/// move into another segment, and a query that listed both before the move and reads them after it
/// counts those points twice, for that one query. With `no_proxies` (the optimizer off, and no
/// snapshot proxying segments) they must agree, and the statistics are exactly the model's: no
/// segment keeps deleted points in its postings, and no proxy counts a moved point twice. So there
/// every score is also checked against BM25 by definition, over the model's documents in that
/// shard, unless append-only mutations left tombstones the index still counts.
#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_query_text(
    collection: &Collection,
    model: &Model,
    text: &str,
    limit: usize,
    top_k: usize,
    params: Bm25Params,
    no_proxies: bool,
    filter_num: Option<i64>,
    filter_url_prefix: Option<&str>,
) {
    // Query terms count once: the scorer deduplicates them. Tokenized as the shard does.
    let tokenizer = text_tokenizer(collection);
    let mut terms: Vec<String> = Vec::new();
    tokenizer.tokenize_ranking_query(text, |token| terms.push(token.into_owned()));
    terms.sort();
    terms.dedup();
    let docs: AHashMap<PointIdType, TextDoc> = model
        .iter()
        .map(|(id, entry)| (*id, text_doc(&entry.payload, &tokenizer)))
        .collect();
    let matches: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| passes_read_filters(&entry.payload, filter_num, filter_url_prefix))
        .filter(|(id, _)| terms.iter().any(|term| docs[*id].tf.contains_key(term)))
        .map(|(id, _)| *id)
        .collect();

    let run = async |shards: ShardSelectorInternal, limit: usize| {
        collection
            .query(
                ShardQueryRequest {
                    prefetches: vec![],
                    query: Some(ScoringQuery::Text(TextScoringQuery {
                        field: "t".parse().unwrap(),
                        text: text.to_owned(),
                        params,
                    })),
                    filter: optional_read_filter(filter_num, filter_url_prefix),
                    score_threshold: None,
                    limit,
                    offset: 0,
                    params: None,
                    with_vector: WithVector::Bool(false),
                    with_payload: WithPayloadInterface::Bool(false),
                    with_prefetch_scores: WithPrefetchScores::DISABLED,
                },
                None,
                None,
                shards,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap_or_else(|e| panic!("text query {text:?} failed: {e:?}"))
    };
    let ctx = format!(
        "text query {text:?} (limit={limit}, top_k={top_k}, {params:?}, filter_num={filter_num:?}, \
         filter_url_prefix={filter_url_prefix:?})",
    );
    let shard_count = collection
        .collection_config
        .read()
        .await
        .params
        .shard_number
        .get();

    let mut segments_before = Vec::with_capacity(shard_count as usize);
    let mut exact_stats_before = Vec::with_capacity(shard_count as usize);
    let mut before = Vec::with_capacity(shard_count as usize);
    for shard_id in 0..shard_count {
        segments_before.push(shard_segments(collection, shard_id).await);
        exact_stats_before.push(exact_stats_layout(collection, shard_id).await);
        before.push(run(ShardSelectorInternal::ShardId(shard_id), QUERY_TEXT_ALL).await);
    }
    let points = run(ShardSelectorInternal::All, limit).await;
    // Several cuts, since pruning goes wrong at small ones.
    let mut cuts = vec![1, top_k, 10];
    cuts.sort_unstable();
    cuts.dedup();
    let mut tops = Vec::with_capacity(shard_count as usize);
    for shard_id in 0..shard_count {
        let mut shard_tops = Vec::with_capacity(cuts.len());
        for &cut in &cuts {
            shard_tops.push((
                cut,
                run(ShardSelectorInternal::ShardId(shard_id), cut).await,
            ));
        }
        tops.push(shard_tops);
    }
    let mut after = Vec::with_capacity(shard_count as usize);
    let mut exact_stats_after = Vec::with_capacity(shard_count as usize);
    let mut segments_after = Vec::with_capacity(shard_count as usize);
    for shard_id in 0..shard_count {
        after.push(run(ShardSelectorInternal::ShardId(shard_id), QUERY_TEXT_ALL).await);
        exact_stats_after.push(exact_stats_layout(collection, shard_id).await);
        segments_after.push(shard_segments(collection, shard_id).await);
    }

    // Across the collection. Exactly the matches only below the undersampling threshold: from
    // there the collection splits the limit across shards by an estimate, which can fall short of
    // one shard's matches on a large id pool.
    check_ranked_matches(&points, &matches, &ctx);
    assert!(
        points.len() <= limit,
        "{ctx}: {} results over the limit",
        points.len()
    );
    if matches.len() <= limit && limit < Collection::SHARD_QUERY_SUBSAMPLING_LIMIT {
        assert_eq!(
            points.len(),
            matches.len(),
            "{ctx}: every match fits in the limit, so every match must come back",
        );
    }

    let mut from_shards = AHashSet::new();
    let mut stable = true;
    for shard_id in 0..shard_count {
        let shard_ctx = format!("{ctx} on shard {shard_id}");
        let full = &before[shard_id as usize];
        check_ranked_matches(full, &matches, &shard_ctx);
        check_ranked_matches(&after[shard_id as usize], &matches, &shard_ctx);
        for (_, top) in &tops[shard_id as usize] {
            check_ranked_matches(top, &matches, &shard_ctx);
        }
        check_score_follows_features(full, &docs, &terms, params, &shard_ctx);
        check_bm25_fit(full, &docs, &terms, params, &shard_ctx);
        from_shards.extend(full.iter().map(|point| point.id));

        let shard_stable = same_scores(full, &after[shard_id as usize]);
        assert!(
            shard_stable || !no_proxies,
            "{shard_ctx}: the same query scored differently twice with no proxy in the shard",
        );
        let shard_stable =
            shard_stable && segments_before[shard_id as usize] == segments_after[shard_id as usize];
        stable &= shard_stable;
        if shard_stable {
            for (cut, top) in &tops[shard_id as usize] {
                check_top_k(top, full, *cut, &shard_ctx);
            }
        }
        // Check exact scores only if the statistics match the model and did not change during the
        // queries: either nothing can change them, or segments and scores are the same at both ends.
        let exact_stats = &exact_stats_before[shard_id as usize];
        let unchanged = *exact_stats == exact_stats_after[shard_id as usize];
        if exact_stats.is_some() && (no_proxies || (unchanged && shard_stable)) {
            let shard_docs = shard_point_ids(collection, shard_id).await;
            check_scores_by_definition(full, &docs, &shard_docs, &terms, params, &shard_ctx);
        }
    }
    if matches.len() <= QUERY_TEXT_ALL {
        assert_eq!(
            from_shards, matches,
            "{ctx}: the shards together return every match"
        );
    }
    if stable && limit < Collection::SHARD_QUERY_SUBSAMPLING_LIMIT {
        check_merge(&points, &before, limit, &ctx);
    }
}

/// Every result is a live match and appears once, and scores never increase.
fn check_ranked_matches(points: &[ScoredPoint], matches: &AHashSet<PointIdType>, ctx: &str) {
    let mut seen = AHashSet::with_capacity(points.len());
    for point in points {
        assert!(
            matches.contains(&point.id),
            "{ctx}: point {} is not a live match (deleted, filtered out, or holds no query term)",
            point.id,
        );
        assert!(
            seen.insert(point.id),
            "{ctx}: point {} returned twice",
            point.id
        );
    }
    for pair in points.windows(2) {
        assert!(
            pair[0].score >= pair[1].score,
            "{ctx}: scores increase from point {} ({}) to point {} ({})",
            pair[0].id,
            pair[0].score,
            pair[1].id,
            pair[1].score,
        );
    }
}

/// On one shard, the score is a function of what BM25 reads off the document: equal features
/// score the same, and features that dominate (every term at least as frequent, and the document
/// no longer) do not score lower. IDF is never negative, and each term's contribution rises with
/// its frequency and falls with the length, so both hold whatever the statistics are.
fn check_score_follows_features(
    points: &[ScoredPoint],
    docs: &AHashMap<PointIdType, TextDoc>,
    terms: &[String],
    params: Bm25Params,
    ctx: &str,
) {
    let mut by_features: HashMap<(Vec<u32>, u32), (PointIdType, f32)> = HashMap::new();
    for point in points {
        let features = bm25_features(&docs[&point.id], terms, params);
        let (first, score) = *by_features
            .entry(features.clone())
            .or_insert((point.id, point.score));
        assert!(
            scores_match(point.score, score),
            "{ctx}: points {first} and {} have the same term frequencies and length {features:?} \
             but score {score} and {}",
            point.id,
            point.score,
        );
    }
    let classes: Vec<_> = by_features.into_iter().collect();
    for ((tf_a, len_a), (id_a, score_a)) in &classes {
        for ((tf_b, len_b), (id_b, score_b)) in &classes {
            let dominates = len_a <= len_b && tf_a.iter().zip(tf_b).all(|(a, b)| a >= b);
            assert!(
                !dominates || *score_a >= *score_b || scores_match(*score_a, *score_b),
                "{ctx}: point {id_a} ({tf_a:?}, length {len_a}) scores {score_a}, below point \
                 {id_b} ({tf_b:?}, length {len_b}) at {score_b}, though its terms are at least as \
                 frequent and it is no longer",
            );
        }
    }
}

/// Every score of one shard's ranking is `sum over terms of idf(t) * g(tf, len)`, for one IDF per
/// term and one average length, whatever the statistics are: the shard's gather serves every
/// segment. The points holding a single query term pin both down: two of them with the same `tf`
/// and different lengths give `b / avgdl`, since the ratio of their scores is linear in it, which
/// every term's own pair must agree on, and then that term's IDF. Every point whose terms all have
/// an IDF must then fit. Checks each point's term frequencies and length where the model cannot
/// reproduce the statistics, so on immutable and on-disk segments too.
fn check_bm25_fit(
    points: &[ScoredPoint],
    docs: &AHashMap<PointIdType, TextDoc>,
    terms: &[String],
    params: Bm25Params,
    ctx: &str,
) {
    let (k1, b) = (f64::from(params.k1), f64::from(params.b));
    if k1 == 0.0 || b == 0.0 || terms.is_empty() {
        return;
    }
    let observed: Vec<(Vec<f64>, f64, f64, PointIdType)> = points
        .iter()
        .map(|point| {
            let doc = &docs[&point.id];
            let tf = terms
                .iter()
                .map(|term| f64::from(doc.tf.get(term).copied().unwrap_or(0)))
                .collect();
            (tf, f64::from(doc.len), f64::from(point.score), point.id)
        })
        .filter(|(_, _, score, _)| *score > 0.0)
        .collect();
    let g = |tf: f64, len: f64, x: f64| tf * (k1 + 1.0) / (tf + k1 * (1.0 - b) + k1 * len * x);

    // Per term, the best-conditioned pair of points holding only it: the same frequency, lengths as
    // far apart as they get.
    struct Pair {
        tf: f64,
        len_a: f64,
        score_a: f64,
        id_a: PointIdType,
        len_b: f64,
        score_b: f64,
        id_b: PointIdType,
    }
    let pairs: Vec<Option<Pair>> = (0..terms.len())
        .map(|term| {
            let alone: Vec<_> = observed
                .iter()
                .filter(|(tf, ..)| {
                    tf.iter()
                        .enumerate()
                        .all(|(at, tf)| (at == term) == (*tf > 0.0))
                })
                .collect();
            alone
                .iter()
                .flat_map(|a| alone.iter().map(move |b| (*a, *b)))
                .filter(|(a, b)| a.0[term] == b.0[term] && a.1 < b.1)
                .max_by(|(a, b), (c, d)| (b.1 - a.1).total_cmp(&(d.1 - c.1)))
                .map(|(a, b)| Pair {
                    tf: a.0[term],
                    len_a: a.1,
                    score_a: a.2,
                    id_a: a.3,
                    len_b: b.1,
                    score_b: b.2,
                    id_b: b.3,
                })
        })
        .collect();

    // score_a / score_b = (base + k1 len_b x) / (base + k1 len_a x), base = tf + k1 (1 - b).
    let solve = |pair: &Pair| {
        let base = pair.tf + k1 * (1.0 - b);
        let ratio = pair.score_a / pair.score_b;
        base * (ratio - 1.0) / (k1 * (pair.len_b - ratio * pair.len_a))
    };
    let Some(reference) = pairs
        .iter()
        .flatten()
        .max_by(|a, b| (a.len_b - a.len_a).total_cmp(&(b.len_b - b.len_a)))
    else {
        return;
    };
    let x = solve(reference);
    assert!(
        x.is_finite() && x > 0.0,
        "{ctx}: points {} and {} hold one query term {} times at lengths {} and {} and score {} \
         and {}, which no average length explains",
        reference.id_a,
        reference.id_b,
        reference.tf,
        reference.len_a,
        reference.len_b,
        reference.score_a,
        reference.score_b,
    );
    let idf: Vec<Option<f64>> = pairs
        .iter()
        .map(|pair| {
            pair.as_ref()
                .map(|pair| pair.score_a / g(pair.tf, pair.len_a, x))
        })
        .collect();

    for (tf, len, score, id) in &observed {
        let Some(expected) = tf
            .iter()
            .zip(&idf)
            .map(|(tf, idf)| {
                if *tf == 0.0 {
                    Some(0.0)
                } else {
                    idf.map(|idf| idf * g(*tf, *len, x))
                }
            })
            .sum::<Option<f64>>()
        else {
            continue;
        };
        assert!(
            (score - expected).abs() <= 1e-3 * score.abs().max(expected.abs()),
            "{ctx}: point {id} (term frequencies {tf:?}, length {len}) scores {score}, where the \
             IDF {idf:?} and average length {} that the single-term points imply give {expected}",
            b / x,
        );
    }
}

/// Whether two rankings of the same shard gave every point the same score, so the statistics did
/// not move between them.
fn same_scores(a: &[ScoredPoint], b: &[ScoredPoint]) -> bool {
    let b: AHashMap<PointIdType, f32> = b.iter().map(|point| (point.id, point.score)).collect();
    a.len() == b.len()
        && a.iter().all(|point| {
            b.get(&point.id)
                .is_some_and(|score| scores_match(point.score, *score))
        })
}

/// A shard's top `top_k` are the top of its full ranking: as many as it has, the same scores rank
/// by rank, and each point with the score the full ranking gives it. Ties may be broken
/// differently, so ids are compared through their scores.
fn check_top_k(top: &[ScoredPoint], full: &[ScoredPoint], top_k: usize, ctx: &str) {
    assert_eq!(
        top.len(),
        full.len().min(top_k),
        "{ctx}: the top {top_k} holds {} of the {} matches",
        top.len(),
        full.len(),
    );
    let full_scores: AHashMap<PointIdType, f32> =
        full.iter().map(|point| (point.id, point.score)).collect();
    for (rank, (point, expected)) in top.iter().zip(full).enumerate() {
        assert!(
            scores_match(point.score, expected.score),
            "{ctx}: rank {rank} of the top {top_k} scores {} (point {}), where the full ranking \
             has {} (point {})",
            point.score,
            point.id,
            expected.score,
            expected.id,
        );
        assert!(
            scores_match(point.score, full_scores[&point.id]),
            "{ctx}: point {} scores {} in the top {top_k} and {} in the full ranking",
            point.id,
            point.score,
            full_scores[&point.id],
        );
    }
}

/// The collection's top `limit` is the merge of the shards' rankings: the same scores rank by
/// rank.
fn check_merge(points: &[ScoredPoint], shards: &[Vec<ScoredPoint>], limit: usize, ctx: &str) {
    let mut merged: Vec<f32> = shards.iter().flatten().map(|point| point.score).collect();
    merged.sort_by(|a, b| b.total_cmp(a));
    merged.truncate(limit);
    assert_eq!(
        points.len(),
        merged.len(),
        "{ctx}: the collection returned {} points where the shards' merge has {}",
        points.len(),
        merged.len(),
    );
    for (rank, (point, expected)) in points.iter().zip(&merged).enumerate() {
        assert!(
            scores_match(point.score, *expected),
            "{ctx}: rank {rank} of the collection scores {} (point {}), where the shards' merge \
             has {expected}",
            point.score,
            point.id,
        );
    }
}

/// The segments of one shard, and whether each is behind a proxy. Unchanged over a series of
/// queries, no points moved between segments under them.
async fn shard_segments(collection: &Collection, shard_id: u32) -> Option<Vec<(SegmentId, bool)>> {
    let holder = collection.shards_holder.read().await;
    let segments = holder
        .get_shard(shard_id)?
        .local_segments_for_test()
        .await?;
    let segments = segments.read();
    let mut ids: Vec<_> = segments
        .iter()
        .map(|(id, segment)| (id, matches!(segment, LockedSegment::Proxy(_))))
        .collect();
    ids.sort_unstable();
    Some(ids)
}

/// One shard's segments as `(id, appendable, available points)`, when its text statistics are
/// exactly the model's: no proxy (which would count a moved point twice), and no deleted point in
/// an immutable or on-disk segment (which masks the point but keeps its postings, so `df` counts
/// it), nor, under append-only mutations, in any segment (a tombstone never reaches the text
/// index, so `N`, `df` and the token total keep counting it until the segment is rebuilt). `None`
/// otherwise. Compared before and after the queries, so a layout that changed in between does not
/// count.
async fn exact_stats_layout(
    collection: &Collection,
    shard_id: u32,
) -> Option<Vec<(SegmentId, bool, usize)>> {
    let holder = collection.shards_holder.read().await;
    let segments = holder
        .get_shard(shard_id)?
        .local_segments_for_test()
        .await?;
    let segments = segments.read();
    let append_only = common::flags::feature_flags().append_only_mutations;
    let mut layout = Vec::new();
    for (id, segment) in segments.iter() {
        let segment = segment.get();
        let segment = segment.read();
        if segment.segment_type() == SegmentType::Special {
            return None;
        }
        let appendable = segment.is_appendable();
        if (!appendable || append_only) && segment.deleted_point_count() > 0 {
            return None;
        }
        layout.push((id, appendable, segment.available_point_count()));
    }
    layout.sort_unstable();
    Some(layout)
}

/// Every point one shard holds, found by scrolling it alone.
async fn shard_point_ids(collection: &Collection, shard_id: u32) -> Vec<PointIdType> {
    collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(usize::MAX),
                filter: None,
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: WithVector::Bool(false),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::ShardId(shard_id),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("scrolling shard {shard_id} failed: {e:?}"))
        .points
        .into_iter()
        .map(|record| record.id)
        .collect()
}

/// Every score of one shard's ranking is BM25 by definition over the model's documents in that
/// shard: `N` and the average length over those holding a term, `df` over those holding each query
/// term, IDF clamped at zero.
fn check_scores_by_definition(
    points: &[ScoredPoint],
    docs: &AHashMap<PointIdType, TextDoc>,
    shard_ids: &[PointIdType],
    terms: &[String],
    params: Bm25Params,
    ctx: &str,
) {
    let shard_docs: Vec<&TextDoc> = shard_ids
        .iter()
        .map(|id| &docs[id])
        .filter(|doc| doc.len > 0)
        .collect();
    let n = shard_docs.len() as f64;
    let avg_len = shard_docs.iter().map(|doc| f64::from(doc.len)).sum::<f64>() / n;
    let idf: Vec<f64> = terms
        .iter()
        .map(|term| {
            let df = shard_docs
                .iter()
                .filter(|doc| doc.tf.contains_key(term))
                .count() as f64;
            ((n - df + 0.5) / (df + 0.5) + 1.0).ln().max(0.0)
        })
        .collect();
    let (k1, b) = (f64::from(params.k1), f64::from(params.b));
    for point in points {
        let doc = &docs[&point.id];
        let expected: f64 = terms
            .iter()
            .zip(&idf)
            .map(|(term, idf)| {
                let tf = f64::from(doc.tf.get(term).copied().unwrap_or(0));
                if tf == 0.0 {
                    return 0.0;
                }
                let norm = 1.0 - b + b * f64::from(doc.len) / avg_len;
                idf * tf * (k1 + 1.0) / (tf + k1 * norm)
            })
            .sum();
        assert!(
            scores_match(point.score, expected as f32),
            "{ctx}: point {} (terms {:?}, length {}) scores {}, where BM25 over the shard's {} \
             documents (average length {avg_len}, IDF {idf:?}) gives {expected}",
            point.id,
            terms
                .iter()
                .map(|term| doc.tf.get(term).copied().unwrap_or(0))
                .collect::<Vec<_>>(),
            doc.len,
            point.score,
            shard_docs.len(),
        );
    }
}

/// Nearest search restricted by a generated boolean filter. Every result has the vector and
/// matches the filter in the model, and an exact scan returns exactly `limit` of the candidates
/// (or all of them). Scores are not compared, like in `Search`.
pub(super) async fn apply_search_by_expr(
    collection: &Collection,
    model: &Model,
    vector_name: &str,
    query: &VectorValue,
    limit: usize,
    exact: bool,
    expr: &FilterExpr,
) {
    let ctx = format!("search_by_expr(name={vector_name}, exact={exact}, limit={limit}, {expr:?})");
    let named_query = NamedQuery::new(nearest_internal_query(query), vector_name);
    let results: Vec<PointIdType> = collection
        .search(
            CoreSearchRequest {
                query: QueryEnum::Nearest(named_query),
                filter: Some(expr.filter()),
                params: Some(SearchParams {
                    exact,
                    ..Default::default()
                }),
                limit,
                offset: 0,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_or_else(|e| panic!("{ctx} failed: {e:?}"))
        .iter()
        .map(|r| r.id)
        .collect();

    let candidates: AHashSet<PointIdType> = model
        .iter()
        .filter(|(_, entry)| entry.vectors.contains_key(vector_name))
        .filter(|(_, entry)| expr.matches(&entry.payload))
        .map(|(id, _)| *id)
        .collect();
    let returned: AHashSet<PointIdType> = results.iter().copied().collect();
    assert_eq!(
        returned.len(),
        results.len(),
        "{ctx}: an id is returned twice"
    );
    let mut extra: Vec<_> = returned.difference(&candidates).copied().collect();
    extra.sort();
    assert!(
        extra.is_empty(),
        "{ctx}: returned ids that do not match in the model: {extra:?}",
    );
    let expected_len = limit.min(candidates.len());
    if nearest_is_strict(exact, query) {
        let mut missing: Vec<_> = candidates.difference(&returned).copied().collect();
        missing.sort();
        assert_eq!(
            results.len(),
            expected_len,
            "{ctx}: {} candidates in the model, not returned: {missing:?}",
            candidates.len(),
        );
    } else {
        assert!(
            results.len() <= expected_len,
            "{ctx}: returned {} points, expected at most {expected_len}",
            results.len(),
        );
    }
}
