//! Facet and `order_by` on a field whose index the proxy presents but the
//! wrapped segment does not have.
//!
//! An index created while a segment is being optimized is only recorded as a
//! pending change on its proxy (see `apply_field_index`), and is built on the
//! optimized segment when it replaces the proxy. Until then the proxy reports
//! the index in `get_indexed_fields`, so the collection accepts a facet or an
//! `order_by` on the field, but the wrapped segment has no index to answer it
//! and fails with `MissingMapIndexForFacet` or `MissingRangeIndexForOrderBy`.
//!
//! The wrapped segment's payloads are frozen while it is proxied, so these
//! reads scan them instead. Values are extracted with the `ValueIndexer` of the
//! index that will be built, so the answer is the one that index gives.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::AtomicBool;

use common::types::DeferredBehavior;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::facets::{FacetParams, FacetValue};
use segment::data_types::order_by::{Direction, OrderBy, OrderValue};
use segment::entry::entry_point::ReadSegmentEntry;
use segment::index::field_index::ValueIndexer;
use segment::index::field_index::bool_index::BoolIndex;
use segment::index::field_index::map_index::MapIndex;
use segment::index::field_index::numeric_index::NumericIndex;
use segment::json_path::JsonPath;
use segment::types::{
    DateTimePayloadType, Filter, FloatPayloadType, IntPayloadType, Payload, PayloadContainer,
    PayloadFieldSchema, PayloadSchemaParams, PayloadSchemaType, PointIdType, UuidIntType,
};
use serde_json::Value;

use super::ProxySegment;

impl ProxySegment {
    /// The index the proxy presents for `key`, if the wrapped segment does not
    /// hold that index: `Some(None)` when the proxy presents no index at all.
    pub(super) fn pending_index(&self, key: &JsonPath) -> Option<Option<PayloadFieldSchema>> {
        if !self.is_wrapped_index_stale(key) {
            return None;
        }
        Some(self.get_indexed_fields().remove(key))
    }

    /// Payloads of the points this proxy still holds that match `filter`.
    fn scan_payloads(
        &self,
        filter: Option<&Filter>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<(PointIdType, Payload)>> {
        self.read_filtered(
            None,
            None,
            filter,
            is_stopped,
            DeferredBehavior::VisibleOnly,
        )?
        .into_iter()
        .map(|id| Ok((id, self.payload(id)?)))
        .collect()
    }

    pub(super) fn facet_by_scan(
        &self,
        request: &FacetParams,
        schema: Option<&PayloadFieldSchema>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<HashMap<FacetValue, usize>> {
        let schema = facet_schema(&request.key, schema)?;
        let mut counts = HashMap::new();
        for (_, payload) in self.scan_payloads(request.filter.as_ref(), is_stopped)? {
            for value in facet_values(&request.key, schema, &payload) {
                *counts.entry(value).or_insert(0) += 1;
            }
        }
        Ok(counts)
    }

    pub(super) fn unique_values_by_scan(
        &self,
        key: &JsonPath,
        filter: Option<&Filter>,
        schema: Option<&PayloadFieldSchema>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<BTreeSet<FacetValue>> {
        let schema = facet_schema(key, schema)?;
        let mut values = BTreeSet::new();
        for (_, payload) in self.scan_payloads(filter, is_stopped)? {
            values.extend(facet_values(key, schema, &payload));
        }
        Ok(values)
    }

    pub(super) fn read_ordered_by_scan(
        &self,
        limit: Option<usize>,
        filter: Option<&Filter>,
        order_by: &OrderBy,
        schema: Option<&PayloadFieldSchema>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<(OrderValue, PointIdType)>> {
        let key = &order_by.key;
        let kind = range_kind(key, schema)?;
        let start = order_by.start_from();
        let direction = order_by.direction();
        let mut hits = Vec::new();
        for (id, payload) in self.scan_payloads(filter, is_stopped)? {
            for value in order_values(kind, &payload.get_value(key)) {
                let from_start = match direction {
                    Direction::Asc => value >= start,
                    Direction::Desc => value <= start,
                };
                if from_start {
                    hits.push((value, id));
                }
            }
        }
        match direction {
            Direction::Asc => hits.sort_unstable(),
            Direction::Desc => hits.sort_unstable_by(|a, b| b.cmp(a)),
        }
        hits.truncate(limit.unwrap_or(usize::MAX));
        Ok(hits)
    }
}

/// The schema a facet can be answered with, as `facet_index_for` requires a
/// map or bool index: anything else is refused as the segment refuses it.
fn facet_schema<'a>(
    key: &JsonPath,
    schema: Option<&'a PayloadFieldSchema>,
) -> OperationResult<&'a PayloadFieldSchema> {
    schema
        .filter(|schema| schema.supports_match() && schema.nested().is_none())
        .ok_or_else(|| OperationError::MissingMapIndexForFacet {
            key: key.to_string(),
        })
}

/// The distinct values one point contributes to a facet, extracted as the
/// map or bool index on `schema` extracts them.
fn facet_values(
    key: &JsonPath,
    schema: &PayloadFieldSchema,
    payload: &Payload,
) -> BTreeSet<FacetValue> {
    let values = payload.get_value(key);
    let values: &[&Value] = &values;
    match schema.kind() {
        PayloadSchemaType::Keyword => MapIndex::<str>::flatten_values(values)
            .into_iter()
            .map(FacetValue::Keyword)
            .collect(),
        PayloadSchemaType::Integer => MapIndex::<IntPayloadType>::flatten_values(values)
            .into_iter()
            .map(FacetValue::Int)
            .collect(),
        PayloadSchemaType::Uuid => MapIndex::<UuidIntType>::flatten_values(values)
            .into_iter()
            .map(FacetValue::Uuid)
            .collect(),
        PayloadSchemaType::Bool => BoolIndex::flatten_values(values)
            .into_iter()
            .map(FacetValue::Bool)
            .collect(),
        // `facet_schema` admits only schemas that support `match`.
        PayloadSchemaType::Float
        | PayloadSchemaType::Geo
        | PayloadSchemaType::Text
        | PayloadSchemaType::Datetime => BTreeSet::new(),
    }
}

#[derive(Clone, Copy)]
enum RangeKind {
    Integer,
    Float,
    Datetime,
}

/// The numeric index an `order_by` can read, as `filtered_read_by_value_stream`
/// requires one with range support: anything else is refused as the segment
/// refuses it.
fn range_kind(key: &JsonPath, schema: Option<&PayloadFieldSchema>) -> OperationResult<RangeKind> {
    let kind = match schema {
        Some(PayloadFieldSchema::FieldType(PayloadSchemaType::Integer)) => Some(RangeKind::Integer),
        Some(PayloadFieldSchema::FieldType(PayloadSchemaType::Float)) => Some(RangeKind::Float),
        Some(PayloadFieldSchema::FieldType(PayloadSchemaType::Datetime)) => {
            Some(RangeKind::Datetime)
        }
        Some(PayloadFieldSchema::FieldParams(params)) if params.nested().is_none() => {
            match params {
                PayloadSchemaParams::Integer(p) => {
                    p.range.unwrap_or(true).then_some(RangeKind::Integer)
                }
                PayloadSchemaParams::Float(_) => Some(RangeKind::Float),
                PayloadSchemaParams::Datetime(_) => Some(RangeKind::Datetime),
                PayloadSchemaParams::Keyword(_)
                | PayloadSchemaParams::Geo(_)
                | PayloadSchemaParams::Text(_)
                | PayloadSchemaParams::Bool(_)
                | PayloadSchemaParams::Uuid(_) => None,
            }
        }
        Some(_) | None => None,
    };
    kind.ok_or_else(|| OperationError::MissingRangeIndexForOrderBy {
        key: key.to_string(),
    })
}

/// Every value one point contributes to an ordered read, as the numeric index
/// stores it: datetimes as their timestamp, which `OrderBy::start_from` uses.
fn order_values(kind: RangeKind, values: &[&Value]) -> Vec<OrderValue> {
    match kind {
        RangeKind::Integer => {
            NumericIndex::<IntPayloadType, IntPayloadType>::flatten_values(values)
                .into_iter()
                .map(OrderValue::Int)
                .collect()
        }
        RangeKind::Float => {
            NumericIndex::<FloatPayloadType, FloatPayloadType>::flatten_values(values)
                .into_iter()
                .map(OrderValue::Float)
                .collect()
        }
        RangeKind::Datetime => {
            NumericIndex::<IntPayloadType, DateTimePayloadType>::flatten_values(values)
                .into_iter()
                .map(|datetime| OrderValue::Int(datetime.timestamp()))
                .collect()
        }
    }
}
