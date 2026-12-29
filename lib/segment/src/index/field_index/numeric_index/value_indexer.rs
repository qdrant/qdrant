use std::str::FromStr;
use std::sync::atomic::AtomicBool;

use ahash::{AHashMap, AHashSet};
use common::types::PointOffsetType;
use serde_json::{Number, Value};
use uuid::Uuid;

use super::numeric_index_read::NumericIndexRead;
use super::storage::NumericIndexInner;
use super::{Encodable, NumericIndex, NumericIndexIntoInnerValue};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::utils::MultiValue;
use crate::index::field_index::ValueIndexer;
use crate::index::field_index::numeric_point::Numericable;
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::field_index::utils::value_to_integer;
use crate::index::query_optimization::rescore_formula::value_retriever::VariableRetrieverFn;
use crate::types::{
    DateTimePayloadType, FloatPayloadType, IntPayloadType, UuidIntType, UuidPayloadType,
};

impl ValueIndexer for NumericIndex<IntPayloadType, IntPayloadType> {
    type ValueType = IntPayloadType;

    fn add_many(
        &mut self,
        id: PointOffsetType,
        values: Vec<IntPayloadType>,
    ) -> OperationResult<()> {
        match &mut self.inner {
            NumericIndexInner::Mutable(index) => index.add_many_to_list(id, values),
            NumericIndexInner::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable numeric index",
            )),
            NumericIndexInner::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to on-disk numeric index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<IntPayloadType> {
        value_to_integer(value)
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.inner.remove_point(id)
    }
}

impl NumericIndexIntoInnerValue<IntPayloadType, IntPayloadType>
    for NumericIndex<IntPayloadType, IntPayloadType>
{
    fn into_inner_value(value: IntPayloadType) -> IntPayloadType {
        value
    }
}

impl ValueIndexer for NumericIndex<IntPayloadType, DateTimePayloadType> {
    type ValueType = DateTimePayloadType;

    fn add_many(
        &mut self,
        id: PointOffsetType,
        values: Vec<DateTimePayloadType>,
    ) -> OperationResult<()> {
        match &mut self.inner {
            NumericIndexInner::Mutable(index) => {
                index.add_many_to_list(id, values.into_iter().map(Self::into_inner_value).collect())
            }
            NumericIndexInner::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable numeric index",
            )),
            NumericIndexInner::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to mmap numeric index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<DateTimePayloadType> {
        DateTimePayloadType::from_str(value.as_str()?).ok()
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.inner.remove_point(id)
    }
}

impl NumericIndexIntoInnerValue<IntPayloadType, DateTimePayloadType>
    for NumericIndex<IntPayloadType, DateTimePayloadType>
{
    fn into_inner_value(value: DateTimePayloadType) -> IntPayloadType {
        value.timestamp()
    }
}

impl ValueIndexer for NumericIndex<FloatPayloadType, FloatPayloadType> {
    type ValueType = FloatPayloadType;

    fn add_many(
        &mut self,
        id: PointOffsetType,
        values: Vec<FloatPayloadType>,
    ) -> OperationResult<()> {
        match &mut self.inner {
            NumericIndexInner::Mutable(index) => index.add_many_to_list(id, values),
            NumericIndexInner::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable numeric index",
            )),
            NumericIndexInner::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to mmap numeric index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<FloatPayloadType> {
        value.as_f64()
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.inner.remove_point(id)
    }
}

impl NumericIndexIntoInnerValue<FloatPayloadType, FloatPayloadType>
    for NumericIndex<FloatPayloadType, FloatPayloadType>
{
    fn into_inner_value(value: FloatPayloadType) -> FloatPayloadType {
        value
    }
}

impl ValueIndexer for NumericIndex<UuidIntType, UuidPayloadType> {
    type ValueType = UuidPayloadType;

    fn add_many(
        &mut self,
        id: PointOffsetType,
        values: Vec<Self::ValueType>,
    ) -> OperationResult<()> {
        match &mut self.inner {
            NumericIndexInner::Mutable(index) => {
                let values: Vec<u128> = values.iter().map(|i| i.as_u128()).collect();
                index.add_many_to_list(id, values)
            }
            NumericIndexInner::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable numeric index",
            )),
            NumericIndexInner::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to mmap numeric index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<Self::ValueType> {
        Uuid::parse_str(value.as_str()?).ok()
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.inner.remove_point(id)
    }
}

impl NumericIndexIntoInnerValue<UuidIntType, UuidPayloadType>
    for NumericIndex<UuidIntType, UuidPayloadType>
{
    fn into_inner_value(value: UuidPayloadType) -> UuidIntType {
        value.as_u128()
    }
}

// Per-(T, U) value retrievers — produce a closure that maps a point id
// to its indexed values as JSON `Value`s. The conversion is U-specific
// (the second type param), so each numeric variant has its own inherent
// impl. `FieldIndex::value_retriever` dispatches here per variant.

impl NumericIndex<IntPayloadType, IntPayloadType> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever(&self.inner, self.is_cold(), queried_points, |v| {
            Some(Value::Number(Number::from(v)))
        })
    }
}

impl NumericIndex<IntPayloadType, DateTimePayloadType> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever(&self.inner, self.is_cold(), queried_points, |v| {
            serde_json::to_value(DateTimePayloadType::from_timestamp(v)?).ok()
        })
    }
}

impl NumericIndex<FloatPayloadType, FloatPayloadType> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever(&self.inner, self.is_cold(), queried_points, |v| {
            Some(Value::Number(Number::from_f64(v)?))
        })
    }
}

impl NumericIndex<UuidIntType, UuidPayloadType> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever(&self.inner, self.is_cold(), queried_points, |value| {
            Some(Value::String(UuidPayloadType::from_u128(value).to_string()))
        })
    }
}

pub(super) fn value_retriever<'a, T, I>(
    index: &'a I,
    cold: bool,
    queried_points: &AHashSet<PointOffsetType>,
    to_json: impl Fn(T) -> Option<Value> + Copy + 'a,
) -> OperationResult<VariableRetrieverFn<'a>>
where
    T: Encodable + Numericable + Default + StoredValue,
    I: NumericIndexRead<T>,
{
    let read = move |point_id| -> OperationResult<MultiValue<Value>> {
        Ok(index
            .get_values(point_id)?
            .into_iter()
            .flatten()
            .filter_map(to_json)
            .collect())
    };
    if !cold {
        return Ok(Box::new(read));
    }
    let mut values: AHashMap<_, MultiValue<T>> = (queried_points.iter())
        .map(|&point_id| (point_id, MultiValue::new()))
        .collect();
    let items = queried_points.iter().map(|&point_id| (point_id, point_id));
    index.for_each_value(items, &AtomicBool::new(false), |point_id, value| {
        values.entry(point_id).or_default().push(value);
    })?;
    Ok(Box::new(move |point_id| match values.get(&point_id) {
        Some(point_values) => Ok(point_values.iter().copied().filter_map(to_json).collect()),
        None => read(point_id),
    }))
}
