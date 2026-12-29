#![cfg_attr(not(feature = "testing"), allow(unused_imports))]
// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use atomic_refcell::AtomicRefCell;
use common::types::PointOffsetType;
use uuid::Uuid;

use crate::common::operation_error::OperationResult;
use crate::common::utils::{IndexesMap, check_is_empty, check_is_null};
use crate::data_types::index::TextIndexParams;
use crate::id_tracker::{IdTrackerEnum, IdTrackerRead};
use crate::index::field_index::full_text_index::FullTextIndex;
use crate::index::field_index::full_text_index::tokenizers::{Tokenizer, TokenizerTextKind};
use crate::index::field_index::geo_index::GeoIndex;
use crate::index::field_index::map_index::MapIndex;
use crate::index::field_index::numeric_index::{
    NumericIndex, NumericIndexIntoInnerValue, NumericIndexValue,
};
use crate::index::field_index::{FieldIndexRead, ValueIndexer};
use crate::payload_storage::PayloadStorageRead;
use crate::payload_storage::condition_checker::ValueChecker;
use crate::payload_storage::payload_storage_enum::PayloadStorageEnum;
use crate::types::{
    AnyVariants, CheckGeoPoint, Condition, DateTimePayloadType, FieldCondition, Filter,
    FloatPayloadType, GeoPoint, IntPayloadType, IsEmptyCondition, IsNullCondition, Match, MatchAny,
    MatchExcept, MatchPhrase, MatchPrefix, MatchSubstring, MatchText, MatchTextAny, MatchValue,
    MinShould, OwnedPayloadRef, Payload, PayloadContainer, PayloadFieldSchema, PayloadKeyType,
    PayloadSchemaParams, PointIdType, RangeInterface, UuidIntType, ValueVariants, VectorNameBuf,
};
use crate::vector_storage::{VectorStorageEnum, VectorStorageRead};

fn check_condition<F>(checker: &F, condition: &Condition) -> bool
where
    F: Fn(&Condition) -> bool,
{
    match condition {
        Condition::Filter(filter) => check_filter(checker, filter),
        Condition::Field(_)
        | Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::Nested(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => checker(condition),
    }
}

pub fn check_filter<F>(checker: &F, filter: &Filter) -> bool
where
    F: Fn(&Condition) -> bool,
{
    check_should(checker, &filter.should)
        && check_min_should(checker, &filter.min_should)
        && check_must(checker, &filter.must)
        && check_must_not(checker, &filter.must_not)
}

fn check_should<F>(checker: &F, should: &Option<Vec<Condition>>) -> bool
where
    F: Fn(&Condition) -> bool,
{
    let check = |x| check_condition(checker, x);
    match should {
        None => true,
        Some(conditions) => conditions.iter().any(check),
    }
}

fn check_min_should<F>(checker: &F, min_should: &Option<MinShould>) -> bool
where
    F: Fn(&Condition) -> bool,
{
    let check = |x| check_condition(checker, x);
    match min_should {
        None => true,
        Some(MinShould {
            conditions,
            min_count,
        }) => {
            conditions
                .iter()
                .filter(|cond| check(cond))
                .take(*min_count)
                .count()
                == *min_count
        }
    }
}

fn check_must<F>(checker: &F, must: &Option<Vec<Condition>>) -> bool
where
    F: Fn(&Condition) -> bool,
{
    let check = |x| check_condition(checker, x);
    match must {
        None => true,
        Some(conditions) => conditions.iter().all(check),
    }
}

fn check_must_not<F>(checker: &F, must: &Option<Vec<Condition>>) -> bool
where
    F: Fn(&Condition) -> bool,
{
    let check = |x| !check_condition(checker, x);
    match must {
        None => true,
        Some(conditions) => conditions.iter().all(check),
    }
}

pub fn select_nested_indexes<'a, R, FI>(
    nested_path: &PayloadKeyType,
    field_indexes: &'a AHashMap<PayloadKeyType, R>,
) -> AHashMap<PayloadKeyType, &'a Vec<FI>>
where
    FI: FieldIndexRead,
    R: AsRef<Vec<FI>>,
{
    let nested_indexes: AHashMap<_, _> = field_indexes
        .iter()
        .filter_map(|(key, indexes)| {
            key.strip_prefix(nested_path)
                .map(|key| (key, indexes.as_ref()))
        })
        .collect();
    nested_indexes
}

pub fn check_payload<'a, R, FI>(
    get_payload: Box<dyn Fn() -> OwnedPayloadRef<'a> + 'a>,
    id_tracker: Option<&IdTrackerEnum>,
    vector_storages: &HashMap<VectorNameBuf, Arc<AtomicRefCell<VectorStorageEnum>>>,
    query: &Filter,
    point_id: PointOffsetType,
    field_indexes: &AHashMap<PayloadKeyType, R>,
) -> bool
where
    FI: FieldIndexRead,
    R: AsRef<Vec<FI>>,
{
    let checker = |condition: &Condition| match condition {
        Condition::Field(field_condition) => check_field_condition(
            field_condition,
            get_payload().deref(),
            field_indexes,

        )
        .unwrap(/* TODO(uio): handle errors */),
        Condition::IsEmpty(is_empty) => check_is_empty_condition(is_empty, get_payload().deref()),
        Condition::IsNull(is_null) => check_is_null_condition(is_null, get_payload().deref()),
        Condition::HasId(has_id) => id_tracker
            .and_then(|id_tracker| id_tracker.external_id(point_id))
            .is_some_and(|id| has_id.has_id.contains(&id)),
        Condition::HasVector(has_vector) => {
            if let Some(vector_storage) = vector_storages.get(&has_vector.has_vector) {
                !vector_storage.borrow().is_deleted_vector(point_id)
            } else {
                false
            }
        }
        Condition::Nested(nested) => {
            let nested_path = nested.array_key();
            let nested_indexes = select_nested_indexes(&nested_path, field_indexes);
            get_payload()
                .get_value(&nested_path)
                .iter()
                .filter_map(|value| value.as_object())
                .any(|object| {
                    check_payload(
                        Box::new(|| OwnedPayloadRef::from(object)),
                        None,            // HasId check in nested fields is not supported
                        &HashMap::new(), // HasVector check in nested fields is not supported
                        &nested.nested.filter,
                        point_id,
                        &nested_indexes,
                    )
                })
        }

        Condition::Slice(slice_condition) => id_tracker
            .and_then(|id_tracker| id_tracker.external_id(point_id))
            .is_some_and(|external_id| slice_condition.slice.check(external_id)),

        Condition::CustomIdChecker(cond) => id_tracker
            .and_then(|id_tracker| id_tracker.external_id(point_id))
            .is_some_and(|point_id| cond.0.check(point_id)),

        Condition::ResolvedPoints(resolved) => resolved.points().contains(point_id),

        Condition::Filter(_) => unreachable!(),
    };

    check_filter(&checker, query)
}

pub fn check_is_empty_condition(
    is_empty: &IsEmptyCondition,
    payload: &impl PayloadContainer,
) -> bool {
    check_is_empty(payload.get_value(&is_empty.is_empty.key).iter().copied())
}

pub fn check_is_null_condition(is_null: &IsNullCondition, payload: &impl PayloadContainer) -> bool {
    check_is_null(payload.get_value(&is_null.is_null.key).iter().copied())
}

pub fn check_field_condition<R, FI>(
    field_condition: &FieldCondition,
    payload: &impl PayloadContainer,
    field_indexes: &AHashMap<PayloadKeyType, R>,
) -> OperationResult<bool>
where
    FI: FieldIndexRead,
    R: AsRef<Vec<FI>>,
{
    let field_values = payload.get_value(&field_condition.key);
    let field_indexes = field_indexes.get(&field_condition.key);

    if field_values.is_empty() {
        return Ok(field_condition.check_empty());
    }

    // This covers a case, when a field index affects the result of the condition.
    if let Some(field_indexes) = field_indexes {
        for p in field_values {
            let mut index_checked = false;
            for index in field_indexes.as_ref() {
                if let Some(index_check_res) = index.special_check_condition(field_condition, p)? {
                    if index_check_res {
                        // If at least one object matches the condition, we can return true
                        return Ok(true);
                    }
                    index_checked = true;
                    // If index check of the condition returned something, we don't need to check
                    // other indexes
                    break;
                }
            }
            if !index_checked {
                // If none of the indexes returned anything, we need to check the condition
                // against the payload
                if field_condition.check(p) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    } else {
        // Fallback to regular condition check if there are no indexes for the field
        Ok(field_values.into_iter().any(|p| field_condition.check(p)))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IndexCheckMode {
    /// Top-level query: mirrors `StructPayloadIndexReadView::condition_converter`
    /// using full index `condition_checker` semantics (including per-element grouping
    /// when a text schema has `params.nested`).
    TopLevel,
    /// Inside `Condition::Nested` when all nested conditions are served by per-element
    /// indexes of that array: mirrors `NestedElementChecker`.
    NestedElement,
    /// Inside `Condition::Nested` fallback: mirrors `check_payload` / `check_field_condition`,
    /// which only invokes `special_check_condition` (`FullTextIndex` only).
    NestedPayloadFallback,
}

/// Evaluates `filter` against an in-memory point that has not yet been written to a segment,
/// mirroring `StructPayloadIndex` query semantics for the segment's indexed field schemas.
pub fn check_in_memory_point_filter(
    filter: &Filter,
    point_id: PointIdType,
    payload: &Payload,
    has_vector: &dyn Fn(&str) -> bool,
    indexed_fields: &HashMap<PayloadKeyType, PayloadFieldSchema>,
) -> bool {
    let schema_refs: AHashMap<PayloadKeyType, &PayloadFieldSchema> =
        indexed_fields.iter().map(|(k, v)| (k.clone(), v)).collect();
    check_in_memory_filter_inner(
        filter,
        Some(point_id),
        payload,
        Some(has_vector),
        &schema_refs,
        // Top-level empty `should: Some([])` is treated as unconstrained by `optimizer.rs`.
        true,
        IndexCheckMode::TopLevel,
    )
}

fn check_in_memory_filter_inner(
    filter: &Filter,
    point_id: Option<PointIdType>,
    payload: &impl PayloadContainer,
    has_vector: Option<&dyn Fn(&str) -> bool>,
    indexed_fields: &AHashMap<PayloadKeyType, &PayloadFieldSchema>,
    empty_should_matches_all: bool,
    mode: IndexCheckMode,
) -> bool {
    let checker = |condition: &Condition| match condition {
        Condition::Field(field_condition) => {
            check_in_memory_field_condition(field_condition, payload, indexed_fields, mode)
        }
        Condition::IsEmpty(is_empty) => {
            let key = &is_empty.is_empty.key;
            if mode != IndexCheckMode::NestedPayloadFallback && indexed_fields.contains_key(key) {
                check_in_memory_field_condition(
                    &FieldCondition::new_is_empty(key.clone(), true),
                    payload,
                    indexed_fields,
                    mode,
                )
            } else {
                check_is_empty_condition(is_empty, payload)
            }
        }
        Condition::IsNull(is_null) => {
            let key = &is_null.is_null.key;
            if mode != IndexCheckMode::NestedPayloadFallback && indexed_fields.contains_key(key) {
                check_in_memory_field_condition(
                    &FieldCondition::new_is_null(key.clone(), true),
                    payload,
                    indexed_fields,
                    mode,
                )
            } else {
                check_is_null_condition(is_null, payload)
            }
        }
        Condition::HasId(has_id) => point_id.is_some_and(|id| has_id.has_id.contains(&id)),
        Condition::HasVector(hv) => has_vector.is_some_and(|check| check(&hv.has_vector)),
        Condition::Nested(nested) => {
            let nested_path = nested.array_key();
            let nested_fields: AHashMap<PayloadKeyType, &PayloadFieldSchema> = indexed_fields
                .iter()
                .filter_map(|(key, &schema)| key.strip_prefix(&nested_path).map(|k| (k, schema)))
                .collect();
            let nested_mode = if mode != IndexCheckMode::NestedPayloadFallback
                && nested_filter_uses_element_indexes(
                    &nested_path,
                    &nested.nested.filter,
                    &nested_fields,
                ) {
                IndexCheckMode::NestedElement
            } else {
                IndexCheckMode::NestedPayloadFallback
            };
            payload
                .get_value(&nested_path)
                .iter()
                .filter_map(|value| value.as_object())
                .any(|object| {
                    check_in_memory_filter_inner(
                        &nested.nested.filter,
                        None,
                        object,
                        None,
                        &nested_fields,
                        // Inside `nested`, an empty `should: Some([])` matches no element
                        // (matches `struct_payload_index::read_view::nested`).
                        false,
                        nested_mode,
                    )
                })
        }
        Condition::Slice(slice_condition) => {
            point_id.is_some_and(|id| slice_condition.slice.check(id))
        }
        Condition::CustomIdChecker(cond) => point_id.is_some_and(|id| cond.0.check(id)),
        Condition::ResolvedPoints(_) => false,
        Condition::Filter(_) => unreachable!(),
    };

    check_filter_with_empty_should(&checker, filter, empty_should_matches_all)
}

/// Mirrors `StructPayloadIndexReadView::nested_element_checker`: returns `true` iff every
/// condition in `filter` is served by a per-element index of `nested_path` (with at least
/// one field/is_empty/is_null condition providing an element map).
fn nested_filter_uses_element_indexes(
    nested_path: &PayloadKeyType,
    filter: &Filter,
    nested_fields: &AHashMap<PayloadKeyType, &PayloadFieldSchema>,
) -> bool {
    let mut has_field_condition = false;
    nested_element_filter_covered(nested_path, filter, nested_fields, &mut has_field_condition)
        && has_field_condition
}

fn nested_element_filter_covered(
    nested_path: &PayloadKeyType,
    filter: &Filter,
    nested_fields: &AHashMap<PayloadKeyType, &PayloadFieldSchema>,
    has_field_condition: &mut bool,
) -> bool {
    let has_nested_schema = |key: &PayloadKeyType| {
        nested_fields
            .get(key)
            .filter(|schema| {
                schema.nested().map(PayloadKeyType::array_key).as_ref() == Some(nested_path)
            })
            .copied()
    };

    filter.iter_conditions().all(|condition| match condition {
        Condition::Field(fc) if fc.values_count.is_none() => {
            let served = has_nested_schema(&fc.key).is_some_and(|schema| {
                dispatch_indexed_field_condition(
                    fc,
                    schema,
                    IndexCheckMode::NestedElement,
                    None::<(&Payload, &[&serde_json::Value])>,
                )
                .is_some()
            });
            *has_field_condition |= served;
            served
        }
        Condition::Field(_) | Condition::Nested(_) => false,
        Condition::IsEmpty(c) => {
            let served = has_nested_schema(&c.is_empty.key).is_some();
            *has_field_condition |= served;
            served
        }
        Condition::IsNull(c) => {
            let served = has_nested_schema(&c.is_null.key).is_some();
            *has_field_condition |= served;
            served
        }
        Condition::Filter(sub) => {
            nested_element_filter_covered(nested_path, sub, nested_fields, has_field_condition)
        }
        Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => true,
    })
}

fn check_filter_with_empty_should<F>(
    checker: &F,
    filter: &Filter,
    empty_should_matches_all: bool,
) -> bool
where
    F: Fn(&Condition) -> bool,
{
    let check_cond = |cond: &Condition| match cond {
        Condition::Filter(sub) => {
            check_filter_with_empty_should(checker, sub, empty_should_matches_all)
        }
        Condition::Field(_)
        | Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::Nested(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => checker(cond),
    };

    let should_ok = match &filter.should {
        None => true,
        Some(conditions) if conditions.is_empty() && empty_should_matches_all => true,
        Some(conditions) => conditions.iter().any(check_cond),
    };
    let min_should_ok = match &filter.min_should {
        None => true,
        Some(MinShould {
            conditions,
            min_count,
        }) => {
            conditions
                .iter()
                .filter(|cond| check_cond(cond))
                .take(*min_count)
                .count()
                == *min_count
        }
    };
    let must_ok = filter
        .must
        .as_ref()
        .is_none_or(|conditions| conditions.iter().all(check_cond));
    let must_not_ok = filter
        .must_not
        .as_ref()
        .is_none_or(|conditions| conditions.iter().all(|cond| !check_cond(cond)));

    should_ok && min_should_ok && must_ok && must_not_ok
}

fn check_in_memory_field_condition(
    field_condition: &FieldCondition,
    payload: &impl PayloadContainer,
    indexed_fields: &AHashMap<PayloadKeyType, &PayloadFieldSchema>,
    mode: IndexCheckMode,
) -> bool {
    let field_values = payload.get_value(&field_condition.key);

    if mode == IndexCheckMode::NestedPayloadFallback {
        if field_values.is_empty() {
            return field_condition.check_empty();
        }
        let text_params =
            indexed_fields
                .get(&field_condition.key)
                .and_then(|s| match s.expand().as_ref() {
                    PayloadSchemaParams::Text(params) => Some(params.clone()),
                    PayloadSchemaParams::Keyword(_)
                    | PayloadSchemaParams::Integer(_)
                    | PayloadSchemaParams::Float(_)
                    | PayloadSchemaParams::Geo(_)
                    | PayloadSchemaParams::Bool(_)
                    | PayloadSchemaParams::Datetime(_)
                    | PayloadSchemaParams::Uuid(_) => None,
                });
        for p in field_values {
            let special = text_params
                .as_ref()
                .zip(field_condition.r#match.as_ref())
                .and_then(|(params, cond_match)| check_text_payload_match(cond_match, p, params));
            match special {
                Some(true) => return true,
                Some(false) => {}
                None if field_condition.check(p) => return true,
                None => {}
            }
        }
        return false;
    }

    // Mirrors `field_condition_checker`: consult indexes (primary, then `NullIndex`)
    // before falling back to payload `ValueChecker`, even when `field_values` is empty.
    if let Some(&schema) = indexed_fields.get(&field_condition.key)
        && let Some(indexed_result) = dispatch_indexed_field_condition(
            field_condition,
            schema,
            mode,
            Some((payload, field_values.as_slice())),
        )
    {
        return indexed_result;
    }

    if field_values.is_empty() {
        return field_condition.check_empty();
    }
    field_values.into_iter().any(|p| field_condition.check(p))
}

/// Unified index eligibility + evaluation mirroring `index_selector` order (primary index(es),
/// then `NullIndex`). When `eval` is `None`, only checks whether an index serves `field_condition`.
fn dispatch_indexed_field_condition(
    field_condition: &FieldCondition,
    schema: &PayloadFieldSchema,
    mode: IndexCheckMode,
    eval: Option<(&impl PayloadContainer, &[&serde_json::Value])>,
) -> Option<bool> {
    let cond_match = field_condition.r#match.as_ref();
    let cond_range = field_condition.range.as_ref();
    let vals = eval.map(|(_, vals)| vals);

    let expanded = schema.expand();
    let primary = match expanded.as_ref() {
        PayloadSchemaParams::Text(params) => cond_match
            .filter(|m| matches!(m, Match::Text(_) | Match::TextAny(_) | Match::Phrase(_)))
            .map(|m| {
                eval.is_none_or(|(payload, field_values)| {
                    if mode == IndexCheckMode::TopLevel
                        && let Some(nested) = params.nested.as_ref()
                        && let array_key = nested.array_key()
                        && let Some(relative_path) = field_condition.key.strip_prefix(&array_key)
                    {
                        return payload
                            .get_value(&array_key)
                            .into_iter()
                            .filter_map(|v| v.as_object())
                            .any(|object| {
                                let elem_values = relative_path.value_get(object);
                                !elem_values.is_empty()
                                    && check_text_index_match(m, elem_values.as_slice(), params)
                            });
                    }
                    check_text_index_match(m, field_values, params)
                })
            }),
        PayloadSchemaParams::Keyword(_) => {
            cond_match.and_then(|m| check_keyword_index_match(m, vals))
        }
        PayloadSchemaParams::Uuid(_) => cond_match.and_then(|m| check_uuid_index_match(m, vals)),
        PayloadSchemaParams::Integer(params) => {
            // `index_selector` places `IntMapIndex` (lookup) before `IntIndex` (range).
            let lookup = params
                .lookup
                .unwrap_or(true)
                .then_some(cond_match)
                .flatten()
                .and_then(|m| check_integer_map_index_match(m, vals));
            lookup.or_else(|| {
                (params.range.unwrap_or(true) && cond_range.is_some()).then(|| {
                    vals.is_none_or(|v| {
                        check_numeric_range::<IntPayloadType, IntPayloadType>(
                            cond_range.unwrap(),
                            v,
                        )
                    })
                })
            })
        }
        PayloadSchemaParams::Float(_) => cond_range.map(|r| {
            vals.is_none_or(|v| check_numeric_range::<FloatPayloadType, FloatPayloadType>(r, v))
        }),
        PayloadSchemaParams::Datetime(_) => cond_range.map(|r| {
            vals.is_none_or(|v| check_numeric_range::<IntPayloadType, DateTimePayloadType>(r, v))
        }),
        PayloadSchemaParams::Geo(_) => check_geo_index(field_condition, vals),
        PayloadSchemaParams::Bool(_) => match cond_match {
            Some(Match::Value(MatchValue {
                value: ValueVariants::Bool(expected),
            })) => Some(vals.is_none_or(|field_values| {
                field_values.iter().any(|v| match v {
                    serde_json::Value::Bool(b) => b == expected,
                    serde_json::Value::Array(items) => {
                        items.iter().any(|item| item.as_bool() == Some(*expected))
                    }
                    serde_json::Value::Null
                    | serde_json::Value::Number(_)
                    | serde_json::Value::String(_)
                    | serde_json::Value::Object(_) => false,
                })
            })),
            _ => None,
        },
    };

    let eval_null = |check: &dyn Fn(&[&serde_json::Value]) -> bool| {
        eval.is_none_or(|(payload, field_values)| {
            if mode == IndexCheckMode::TopLevel
                && let Some(nested) = expanded.nested()
                && let array_key = nested.array_key()
                && let Some(relative_path) = field_condition.key.strip_prefix(&array_key)
            {
                return payload
                    .get_value(&array_key)
                    .into_iter()
                    .filter_map(|v| v.as_object())
                    .any(|object| check(relative_path.value_get(object).as_slice()));
            }
            check(field_values)
        })
    };

    primary
        .or_else(|| {
            field_condition
                .is_empty
                .map(|expected| eval_null(&|v| check_is_empty(v.iter().copied()) == expected))
        })
        .or_else(|| {
            field_condition
                .is_null
                .map(|expected| eval_null(&|v| check_is_null(v.iter().copied()) == expected))
        })
}

fn check_geo_index(
    field_condition: &FieldCondition,
    eval: Option<&[&serde_json::Value]>,
) -> Option<bool> {
    let any_point = |vals: &[&serde_json::Value], pred: &dyn Fn(&GeoPoint) -> bool| {
        vals.iter()
            .any(|v| <GeoIndex as ValueIndexer>::get_values(v).iter().any(pred))
    };
    if let Some(radius) = field_condition.geo_radius {
        return Some(eval.is_none_or(|vals| any_point(vals, &|pt| radius.check_point(pt))));
    }
    if let Some(bbox) = field_condition.geo_bounding_box {
        return Some(eval.is_none_or(|vals| any_point(vals, &|pt| bbox.check_point(pt))));
    }
    if let Some(polygon) = field_condition.geo_polygon.as_ref() {
        return Some(eval.is_none_or(|vals| {
            let converted = polygon.convert();
            any_point(vals, &|pt| converted.check_point(pt))
        }));
    }
    None
}

fn check_numeric_range<T, P>(range: &RangeInterface, field_values: &[&serde_json::Value]) -> bool
where
    T: NumericIndexValue,
    Vec<T>: blobstore::Blob,
    NumericIndex<T, P>: ValueIndexer<ValueType = P> + NumericIndexIntoInnerValue<T, P>,
{
    let typed_range = match range {
        RangeInterface::Float(float_range) => T::from_f64_range(*float_range),
        RangeInterface::DateTime(datetime_range) => {
            datetime_range.map(|dt| T::from_u128(dt.timestamp() as u128))
        }
    };
    field_values.iter().any(|v| {
        <NumericIndex<T, P> as ValueIndexer>::get_values(v)
            .into_iter()
            .any(|val| typed_range.check_range(NumericIndex::<T, P>::into_inner_value(val)))
    })
}

/// Mirrors `FullTextIndex::check_payload_match` on the nested payload fallback path:
/// each extracted string is checked independently and `Phrase` runs even when
/// `params.phrase_matching` is `false` (with detached gaps inserted unconditionally).
fn check_text_payload_match(
    cond_match: &Match,
    payload_value: &serde_json::Value,
    params: &TextIndexParams,
) -> Option<bool> {
    if !matches!(
        cond_match,
        Match::Text(_) | Match::TextAny(_) | Match::Phrase(_)
    ) {
        return None;
    }
    let strings = <FullTextIndex as ValueIndexer>::get_values(payload_value);
    let tokenizer = Tokenizer::new_from_text_index_params(params);
    Some(
        strings
            .iter()
            .any(|s| check_text_tokens(cond_match, &tokenizer, true, std::slice::from_ref(s))),
    )
}

fn check_text_index_match(
    cond_match: &Match,
    field_values: &[&serde_json::Value],
    params: &TextIndexParams,
) -> bool {
    let phrase_matching = params.phrase_matching.unwrap_or(false);
    if matches!(cond_match, Match::Phrase(_)) && !phrase_matching {
        return false;
    }
    let strings: Vec<String> = field_values
        .iter()
        .flat_map(|v| <FullTextIndex as ValueIndexer>::get_values(v))
        .collect();
    if strings.is_empty() {
        return false;
    }
    let tokenizer = Tokenizer::new_from_text_index_params(params);
    check_text_tokens(cond_match, &tokenizer, phrase_matching, &strings)
}

fn check_text_tokens(
    cond_match: &Match,
    tokenizer: &Tokenizer,
    phrase_matching: bool,
    strings: &[String],
) -> bool {
    let document = FullTextIndex::tokenize_document(tokenizer, phrase_matching, strings);
    if document.tokens.is_empty() {
        return false;
    }
    match cond_match {
        Match::Text(MatchText { text }) => {
            let mut query_tokens = Vec::new();
            tokenizer.tokenize(TokenizerTextKind::Query, text, |t| {
                query_tokens.push(t.into_owned());
            });
            if query_tokens.is_empty() {
                false
            } else {
                let doc_set: AHashSet<&str> = document.tokens.iter().map(AsRef::as_ref).collect();
                query_tokens.iter().all(|q| doc_set.contains(q.as_str()))
            }
        }
        Match::TextAny(MatchTextAny { text_any }) => {
            let mut query_tokens = AHashSet::new();
            tokenizer.tokenize(TokenizerTextKind::Query, text_any, |t| {
                query_tokens.insert(t.into_owned());
            });
            !query_tokens.is_empty()
                && document
                    .tokens
                    .iter()
                    .any(|t| query_tokens.contains(t.as_ref()))
        }
        Match::Phrase(MatchPhrase { phrase }) => {
            let mut phrase_tokens = Vec::new();
            tokenizer.tokenize(TokenizerTextKind::Phrase, phrase, |t| {
                phrase_tokens.push(t.into_owned());
            });
            !phrase_tokens.is_empty()
                && document.tokens.windows(phrase_tokens.len()).any(|window| {
                    window
                        .iter()
                        .zip(&phrase_tokens)
                        .all(|(doc, q)| doc.as_ref() == q.as_str())
                })
        }
        Match::Value(_)
        | Match::Prefix(_)
        | Match::Substring(_)
        | Match::Any(_)
        | Match::Except(_) => false,
    }
}

fn check_keyword_index_match(
    cond_match: &Match,
    eval: Option<&[&serde_json::Value]>,
) -> Option<bool> {
    let any_str = |vals: &[&serde_json::Value], pred: &dyn Fn(&str) -> bool| {
        vals.iter()
            .flat_map(|v| <MapIndex<str> as ValueIndexer>::get_values(v))
            .any(|s| pred(s.as_str()))
    };
    match cond_match {
        Match::Value(MatchValue {
            value: ValueVariants::String(expected),
        }) => Some(eval.is_none_or(|v| any_str(v, &|s| s == expected.as_str()))),
        Match::Prefix(MatchPrefix { prefix }) => {
            Some(eval.is_none_or(|v| any_str(v, &|s| s.starts_with(prefix))))
        }
        Match::Substring(MatchSubstring { substring }) => {
            Some(eval.is_none_or(|v| any_str(v, &|s| s.contains(substring))))
        }
        Match::Any(MatchAny {
            any: AnyVariants::Strings(list),
        }) => Some(eval.is_none_or(|v| any_str(v, &|s| list.contains(s)))),
        Match::Except(MatchExcept {
            except: AnyVariants::Strings(list),
        }) => Some(eval.is_none_or(|v| any_str(v, &|s| !list.contains(s)))),
        Match::Value(_)
        | Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Any(_)
        | Match::Except(_) => None,
    }
}

fn check_uuid_index_match(cond_match: &Match, eval: Option<&[&serde_json::Value]>) -> Option<bool> {
    let any_uuid = |vals: &[&serde_json::Value], pred: &dyn Fn(u128) -> bool| {
        vals.iter()
            .flat_map(|v| <MapIndex<UuidIntType> as ValueIndexer>::get_values(v))
            .any(pred)
    };
    match cond_match {
        Match::Value(MatchValue {
            value: ValueVariants::String(expected),
        }) => {
            let expected = Uuid::parse_str(expected).ok()?.as_u128();
            Some(eval.is_none_or(|v| any_uuid(v, &|u| u == expected)))
        }
        Match::Any(MatchAny {
            any: AnyVariants::Strings(list),
        }) => {
            let parsed: AHashSet<u128> = list
                .iter()
                .map(|s| Uuid::parse_str(s).ok().map(|u| u.as_u128()))
                .collect::<Option<_>>()?;
            Some(eval.is_none_or(|v| any_uuid(v, &|u| parsed.contains(&u))))
        }
        Match::Except(MatchExcept {
            except: AnyVariants::Strings(list),
        }) => {
            let parsed: AHashSet<u128> = list
                .iter()
                .map(|s| Uuid::parse_str(s).ok().map(|u| u.as_u128()))
                .collect::<Option<_>>()?;
            Some(eval.is_none_or(|v| any_uuid(v, &|u| !parsed.contains(&u))))
        }
        Match::Value(_)
        | Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Prefix(_)
        | Match::Substring(_)
        | Match::Any(_)
        | Match::Except(_) => None,
    }
}

fn check_integer_map_index_match(
    cond_match: &Match,
    eval: Option<&[&serde_json::Value]>,
) -> Option<bool> {
    let any_int = |vals: &[&serde_json::Value], pred: &dyn Fn(IntPayloadType) -> bool| {
        vals.iter()
            .flat_map(|v| <MapIndex<IntPayloadType> as ValueIndexer>::get_values(v))
            .any(pred)
    };
    match cond_match {
        Match::Value(MatchValue {
            value: ValueVariants::Integer(expected),
        }) => Some(eval.is_none_or(|v| any_int(v, &|n| n == *expected))),
        Match::Any(MatchAny {
            any: AnyVariants::Integers(list),
        }) => Some(eval.is_none_or(|v| any_int(v, &|n| list.contains(&n)))),
        Match::Except(MatchExcept {
            except: AnyVariants::Integers(list),
        }) => Some(eval.is_none_or(|v| any_int(v, &|n| !list.contains(&n)))),
        Match::Value(_)
        | Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Prefix(_)
        | Match::Substring(_)
        | Match::Any(_)
        | Match::Except(_) => None,
    }
}

/// Only used for testing
#[cfg(feature = "testing")]
pub struct SimpleConditionChecker {
    payload_storage: Arc<AtomicRefCell<PayloadStorageEnum>>,
    id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
    vector_storages: HashMap<VectorNameBuf, Arc<AtomicRefCell<VectorStorageEnum>>>,
    empty_payload: Payload,
}

#[cfg(feature = "testing")]
impl SimpleConditionChecker {
    pub fn new(
        payload_storage: Arc<AtomicRefCell<PayloadStorageEnum>>,
        id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
        vector_storages: HashMap<VectorNameBuf, Arc<AtomicRefCell<VectorStorageEnum>>>,
    ) -> Self {
        SimpleConditionChecker {
            payload_storage,
            id_tracker,
            vector_storages,
            empty_payload: Default::default(),
        }
    }
}

#[cfg(feature = "testing")]
impl SimpleConditionChecker {
    pub fn check(&self, point_id: PointOffsetType, query: &Filter) -> bool {
        let payload_storage_guard = self.payload_storage.borrow();

        let payload_ref_cell: RefCell<Option<OwnedPayloadRef>> = RefCell::new(None);
        let id_tracker = self.id_tracker.borrow();

        let vector_storages = &self.vector_storages;

        check_payload(
            Box::new(|| {
                if payload_ref_cell.borrow().is_none() {
                    let payload_ptr = match payload_storage_guard.deref() {
                        PayloadStorageEnum::InMemory(s) => s.payload_ptr(point_id).map(Into::into),
                        PayloadStorageEnum::Mmap(s) => {
                            let payload = s.get(point_id).unwrap_or_else(|err| {
                                panic!("Payload storage is corrupted: {err}")
                            });
                            Some(OwnedPayloadRef::from(payload))
                        }
                        #[cfg(target_os = "linux")]
                        PayloadStorageEnum::IoUring(s) => {
                            let payload = s.get(point_id).unwrap_or_else(|err| {
                                panic!("Payload storage is corrupted: {err}")
                            });
                            Some(OwnedPayloadRef::from(payload))
                        }
                    };

                    payload_ref_cell
                        .replace(payload_ptr.or_else(|| Some((&self.empty_payload).into())));
                }
                payload_ref_cell.borrow().as_ref().cloned().unwrap()
            }),
            Some(id_tracker.deref()),
            vector_storages,
            query,
            point_id,
            &IndexesMap::new(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::str::FromStr;

    use ahash::AHashSet;
    use common::ambient;
    use tempfile::Builder;
    use uuid::Uuid;

    use super::*;
    use crate::data_types::index::{TextIndexParams, TextIndexType, TokenizerType};
    use crate::id_tracker::in_memory_id_tracker::InMemoryIdTracker;
    use crate::id_tracker::{IdTracker, IdTrackerEnum};
    use crate::index::field_index::full_text_index::FullTextIndex;
    use crate::index::field_index::{FieldIndex, ValueIndexer};
    use crate::json_path::JsonPath;
    use crate::payload_json;
    use crate::payload_storage::PayloadStorage;
    use crate::payload_storage::in_memory_payload_storage::InMemoryPayloadStorage;
    use crate::types::{
        Condition, DateTimeWrapper, FieldCondition, GeoBoundingBox, GeoPoint, MatchTextAny, Nested,
        NestedCondition, PayloadField, PointIdType, Range, Slice, SliceCondition, ValuesCount,
    };

    #[test]
    fn test_condition_checker() {
        let payload = payload_json! {
            "location": {
                "lon": 13.404954,
                "lat": 52.520008,
            },
            "price": 499.90,
            "amount": 10,
            "rating": vec![3, 7, 9, 9],
            "color": "red",
            "has_delivery": true,
            "shipped_at": "2020-02-15T00:00:00Z",
            "parts": [],
            "packaging": null,
            "not_null": [true],
            "null_array": [null, 1],
        };

        let mut payload_storage: PayloadStorageEnum =
            PayloadStorageEnum::InMemory(InMemoryPayloadStorage::default());
        let mut id_tracker = InMemoryIdTracker::new();

        id_tracker.set_link(0.into(), 0).unwrap();
        id_tracker.set_link(1.into(), 1).unwrap();
        id_tracker.set_link(2.into(), 2).unwrap();
        id_tracker.set_link(10.into(), 10).unwrap();
        payload_storage.overwrite(0, &payload).unwrap();

        let payload_checker = SimpleConditionChecker::new(
            Arc::new(AtomicRefCell::new(payload_storage)),
            Arc::new(AtomicRefCell::new(IdTrackerEnum::InMemoryIdTracker(
                id_tracker,
            ))),
            HashMap::new(),
        );

        let is_empty_condition = Filter::new_must(Condition::IsEmpty(IsEmptyCondition {
            is_empty: PayloadField {
                key: JsonPath::new("price"),
            },
        }));
        assert!(!payload_checker.check(0, &is_empty_condition));

        let is_empty_condition = Filter::new_must(Condition::IsEmpty(IsEmptyCondition {
            is_empty: PayloadField {
                key: JsonPath::new("something_new"),
            },
        }));
        assert!(payload_checker.check(0, &is_empty_condition));

        let is_empty_condition = Filter::new_must(Condition::IsEmpty(IsEmptyCondition {
            is_empty: PayloadField {
                key: JsonPath::new("parts"),
            },
        }));
        assert!(payload_checker.check(0, &is_empty_condition));

        let is_empty_condition = Filter::new_must(Condition::IsEmpty(IsEmptyCondition {
            is_empty: PayloadField {
                key: JsonPath::new("not_null"),
            },
        }));
        assert!(!payload_checker.check(0, &is_empty_condition));

        let is_null_condition = Filter::new_must(Condition::IsNull(IsNullCondition {
            is_null: PayloadField {
                key: JsonPath::new("amount"),
            },
        }));
        assert!(!payload_checker.check(0, &is_null_condition));

        let is_null_condition = Filter::new_must(Condition::IsNull(IsNullCondition {
            is_null: PayloadField {
                key: JsonPath::new("parts"),
            },
        }));
        assert!(!payload_checker.check(0, &is_null_condition));

        let is_null_condition = Filter::new_must(Condition::IsNull(IsNullCondition {
            is_null: PayloadField {
                key: JsonPath::new("something_else"),
            },
        }));
        assert!(!payload_checker.check(0, &is_null_condition));

        let is_null_condition = Filter::new_must(Condition::IsNull(IsNullCondition {
            is_null: PayloadField {
                key: JsonPath::new("packaging"),
            },
        }));
        assert!(payload_checker.check(0, &is_null_condition));

        let is_null_condition = Filter::new_must(Condition::IsNull(IsNullCondition {
            is_null: PayloadField {
                key: JsonPath::new("not_null"),
            },
        }));
        assert!(!payload_checker.check(0, &is_null_condition));

        let is_null_condition = Filter::new_must(Condition::IsNull(IsNullCondition {
            is_null: PayloadField {
                key: JsonPath::new("null_array"),
            },
        }));
        assert!(payload_checker.check(0, &is_null_condition));

        let match_red = Condition::Field(FieldCondition::new_match(
            JsonPath::new("color"),
            "red".to_owned().into(),
        ));
        let match_blue = Condition::Field(FieldCondition::new_match(
            JsonPath::new("color"),
            "blue".to_owned().into(),
        ));
        let shipped_in_february = Condition::Field(FieldCondition::new_datetime_range(
            JsonPath::new("shipped_at"),
            Range::from_bounds(
                DateTimeWrapper::from_str("2020-02-01T00:00:00Z").unwrap()
                    ..DateTimeWrapper::from_str("2020-03-01T00:00:00Z").unwrap(),
            ),
        ));
        let shipped_in_march = Condition::Field(FieldCondition::new_datetime_range(
            JsonPath::new("shipped_at"),
            Range::from_bounds(
                DateTimeWrapper::from_str("2020-03-01T00:00:00Z").unwrap()
                    ..DateTimeWrapper::from_str("2020-04-01T00:00:00Z").unwrap(),
            ),
        ));
        let with_delivery = Condition::Field(FieldCondition::new_match(
            JsonPath::new("has_delivery"),
            true.into(),
        ));

        let many_value_count_condition =
            Filter::new_must(Condition::Field(FieldCondition::new_values_count(
                JsonPath::new("rating"),
                ValuesCount::from_bounds(10..),
            )));
        assert!(!payload_checker.check(0, &many_value_count_condition));

        let few_value_count_condition =
            Filter::new_must(Condition::Field(FieldCondition::new_values_count(
                JsonPath::new("rating"),
                ValuesCount::from_bounds(..5),
            )));
        assert!(payload_checker.check(0, &few_value_count_condition));

        let in_berlin = Condition::Field(FieldCondition::new_geo_bounding_box(
            JsonPath::new("location"),
            GeoBoundingBox {
                top_left: GeoPoint::new_unchecked(13.08835, 52.67551),
                bottom_right: GeoPoint::new_unchecked(13.76116, 52.33826),
            },
        ));

        let in_moscow = Condition::Field(FieldCondition::new_geo_bounding_box(
            JsonPath::new("location"),
            GeoBoundingBox {
                top_left: GeoPoint::new_unchecked(37.0366, 56.1859),
                bottom_right: GeoPoint::new_unchecked(38.2532, 55.317),
            },
        ));

        let with_bad_rating = Condition::Field(FieldCondition::new_range(
            JsonPath::new("rating"),
            Range::from_bounds_float(..=5.0),
        ));

        let query = Filter::new_must(match_red.clone());
        assert!(payload_checker.check(0, &query));

        let query = Filter::new_must(match_blue.clone());
        assert!(!payload_checker.check(0, &query));

        let query = Filter::new_must_not(match_blue.clone());
        assert!(payload_checker.check(0, &query));

        let query = Filter::new_must_not(match_red.clone());
        assert!(!payload_checker.check(0, &query));

        let query = Filter {
            should: Some(vec![match_red.clone(), match_blue.clone()]),
            min_should: None,
            must: Some(vec![with_delivery.clone(), in_berlin.clone()]),
            must_not: None,
        };
        assert!(payload_checker.check(0, &query));

        let query = Filter {
            should: Some(vec![match_red.clone(), match_blue.clone()]),
            min_should: None,
            must: Some(vec![with_delivery, in_moscow.clone()]),
            must_not: None,
        };
        assert!(!payload_checker.check(0, &query));

        let query = Filter {
            should: Some(vec![
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_red.clone(), in_moscow.clone()]),
                    must_not: None,
                }),
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_blue.clone(), in_berlin.clone()]),
                    must_not: None,
                }),
            ]),
            min_should: None,
            must: None,
            must_not: None,
        };
        assert!(!payload_checker.check(0, &query));

        let query = Filter {
            should: Some(vec![
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_blue.clone(), in_moscow.clone()]),
                    must_not: None,
                }),
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_red.clone(), in_berlin.clone()]),
                    must_not: None,
                }),
            ]),
            min_should: None,
            must: None,
            must_not: None,
        };
        assert!(payload_checker.check(0, &query));

        let query = Filter::new_must_not(with_bad_rating);
        assert!(!payload_checker.check(0, &query));

        // min_should
        let query = Filter::new_min_should(MinShould {
            conditions: vec![match_blue.clone(), in_moscow.clone()],
            min_count: 1,
        });
        assert!(!payload_checker.check(0, &query));

        let query = Filter::new_min_should(MinShould {
            conditions: vec![match_red.clone(), in_berlin.clone(), in_moscow.clone()],
            min_count: 2,
        });
        assert!(payload_checker.check(0, &query));

        let query = Filter::new_min_should(MinShould {
            conditions: vec![
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_blue, in_moscow]),
                    must_not: None,
                }),
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_red, in_berlin]),
                    must_not: None,
                }),
            ],
            min_count: 1,
        });
        assert!(payload_checker.check(0, &query));

        // DateTime payload index
        let query = Filter::new_must(shipped_in_february);
        assert!(payload_checker.check(0, &query));

        let query = Filter::new_must(shipped_in_march);
        assert!(!payload_checker.check(0, &query));

        // id Filter
        let ids: AHashSet<_> = vec![1, 2, 3].into_iter().map(u64::into).collect();

        let query = Filter::new_must_not(Condition::HasId(ids.into()));
        assert!(!payload_checker.check(2, &query));

        let ids: AHashSet<_> = vec![1, 2, 3].into_iter().map(u64::into).collect();

        let query = Filter::new_must_not(Condition::HasId(ids.into()));
        assert!(payload_checker.check(10, &query));

        let ids: AHashSet<_> = vec![1, 2, 3].into_iter().map(u64::into).collect();

        let query = Filter::new_must(Condition::HasId(ids.into()));
        assert!(payload_checker.check(2, &query));
    }

    #[test]
    fn test_slice_condition_checker() {
        let payload_storage: PayloadStorageEnum =
            PayloadStorageEnum::InMemory(InMemoryPayloadStorage::default());
        let mut id_tracker = InMemoryIdTracker::new();

        let external_ids: Vec<PointIdType> = (0..100_u64)
            .map(PointIdType::NumId)
            .chain((0..100_u128).map(|seed| {
                PointIdType::Uuid(Uuid::from_u128(
                    seed.wrapping_mul(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210),
                ))
            }))
            .collect();
        for (offset, external_id) in external_ids.iter().enumerate() {
            id_tracker
                .set_link(*external_id, offset as PointOffsetType)
                .unwrap();
        }

        let payload_checker = SimpleConditionChecker::new(
            Arc::new(AtomicRefCell::new(payload_storage)),
            Arc::new(AtomicRefCell::new(IdTrackerEnum::InMemoryIdTracker(
                id_tracker,
            ))),
            HashMap::new(),
        );

        let total = NonZeroU32::new(5).unwrap();
        let slice_filter = |index| {
            Filter::new_must(Condition::Slice(SliceCondition {
                slice: Slice { total, index },
            }))
        };

        for offset in 0..external_ids.len() as PointOffsetType {
            // Each point matches exactly one of the disjoint slices
            let matching: Vec<u32> = (0..total.get())
                .filter(|&index| payload_checker.check(offset, &slice_filter(index)))
                .collect();
            assert_eq!(matching.len(), 1, "point {offset} matched {matching:?}");

            // must_not inverts membership
            let inverted = Filter::new_must_not(Condition::Slice(SliceCondition {
                slice: Slice {
                    total,
                    index: matching[0],
                },
            }));
            assert!(!payload_checker.check(offset, &inverted));
        }

        // On 200 uniformly hashed ids every slice gets some points
        for index in 0..total.get() {
            assert!(
                (0..external_ids.len() as PointOffsetType)
                    .any(|offset| payload_checker.check(offset, &slice_filter(index))),
            );
        }
    }

    /// Regression test for <https://github.com/qdrant/qdrant/issues/8936>
    ///
    /// Verifies that `MatchTextAny` inside a `NestedCondition` uses the
    /// full-text index tokenizer and does NOT fall back to substring matching.
    /// Before the fix, "good" would incorrectly match "goodness" in the
    /// nested path because `special_check_condition` didn't handle
    /// `Match::TextAny`.
    #[test]
    fn test_nested_match_text_any_uses_full_text_index() {
        let _scope = ambient::test_guard();

        // --- build payloads with nested objects ---
        // Point 0: nested title "goodness only" (should NOT match "good cheap")
        // Point 1: nested title "cheap hardware" (SHOULD match "good cheap")
        // Point 2: nested title "neutral text"  (should NOT match)
        let payloads = [
            payload_json! {
                "items": [{"title": "goodness only"}],
            },
            payload_json! {
                "items": [{"title": "cheap hardware"}],
            },
            payload_json! {
                "items": [{"title": "neutral text"}],
            },
        ];

        // --- build a full-text index for "items.title" ---
        let temp_dir = Builder::new()
            .prefix("test_nested_text_any")
            .tempdir()
            .unwrap();
        let config = TextIndexParams {
            memory: None,
            r#type: TextIndexType::Text,
            tokenizer: TokenizerType::Word,
            min_token_len: None,
            max_token_len: None,
            lowercase: Some(true),
            on_disk: None,
            phrase_matching: None,
            stopwords: None,
            stemmer: None,
            ascii_folding: None,
            enable_hnsw: None,
            scoring: None,
            nested: None,
        };

        let mut ft_index =
            FullTextIndex::new_gridstore(temp_dir.path().to_path_buf(), config, true)
                .unwrap()
                .unwrap();

        // Index each point's nested title value
        let nested_titles = ["goodness only", "cheap hardware", "neutral text"];
        for (idx, title) in nested_titles.iter().enumerate() {
            ft_index
                .add_many(idx as u32, vec![title.to_string()])
                .unwrap();
        }

        // The key must include the `[]` wildcard so that
        // `select_nested_indexes` can strip the `items[]` prefix and pass the
        // index under key `title` into the nested `check_payload`.
        let field_indexes: IndexesMap = AHashMap::from([(
            JsonPath::new("items[].title"),
            vec![FieldIndex::FullTextIndex(ft_index)],
        )]);

        // --- build the nested MatchTextAny filter ---
        let nested_filter = Filter::new_must(Condition::Nested(NestedCondition::new(Nested {
            key: JsonPath::new("items"),
            filter: Filter::new_must(Condition::Field(FieldCondition::new_match(
                JsonPath::new("title"),
                crate::types::Match::TextAny(MatchTextAny {
                    text_any: "good cheap".to_string(),
                }),
            ))),
        })));

        // --- run check_payload for each point ---
        let results: Vec<bool> = (0..3)
            .map(|point_id| {
                let payload = &payloads[point_id as usize];
                check_payload(
                    Box::new(|| payload.into()),
                    None,
                    &HashMap::new(),
                    &nested_filter,
                    point_id,
                    &field_indexes,
                )
            })
            .collect();

        // Point 0 ("goodness only"): must NOT match — "good" is not a token in "goodness"
        assert!(
            !results[0],
            "Point 0 ('goodness only') must not match text_any('good cheap') — \
             'good' is a substring of 'goodness' but not a whole token"
        );
        // Point 1 ("cheap hardware"): must match — "cheap" is an exact token
        assert!(
            results[1],
            "Point 1 ('cheap hardware') must match text_any('good cheap')"
        );
        // Point 2 ("neutral text"): must NOT match
        assert!(
            !results[2],
            "Point 2 ('neutral text') must not match text_any('good cheap')"
        );
    }
}
