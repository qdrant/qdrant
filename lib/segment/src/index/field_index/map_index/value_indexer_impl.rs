use ahash::{AHashMap, AHashSet};
use blobstore::Blob;
use common::persisted_hashmap::Key;
use common::types::PointOffsetType;
use common::universal_io::UniversalRead;
use serde_json::{Number, Value};
use uuid::Uuid;

use super::MapIndex;
use super::key::MapIndexKey;
use super::on_disk_map_index::OnDiskMapIndex;
use super::read_only::ReadOnlyMapIndex;
use super::read_ops::MapIndexRead;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::utils::MultiValue;
use crate::index::field_index::utils::value_to_integer;
use crate::index::field_index::{NOT_STOPPABLE, ValueIndexer};
use crate::index::query_optimization::rescore_formula::value_retriever::VariableRetrieverFn;
use crate::types::{IntPayloadType, UuidIntType, UuidPayloadType};

impl ValueIndexer for MapIndex<str> {
    type ValueType = String;

    fn add_many(&mut self, id: PointOffsetType, values: Vec<String>) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.add_many_to_map(id, values),
            MapIndex::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable map index",
            )),
            MapIndex::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to on-disk map index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<String> {
        if let Value::String(keyword) = value {
            return Some(keyword.to_owned());
        }
        None
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.remove_point(id)
    }
}

impl ValueIndexer for MapIndex<IntPayloadType> {
    type ValueType = IntPayloadType;

    fn add_many(
        &mut self,
        id: PointOffsetType,
        values: Vec<IntPayloadType>,
    ) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.add_many_to_map(id, values),
            MapIndex::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable map index",
            )),
            MapIndex::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to mmap map index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<IntPayloadType> {
        value_to_integer(value)
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.remove_point(id)
    }
}

impl ValueIndexer for MapIndex<UuidIntType> {
    type ValueType = UuidIntType;

    fn add_many(
        &mut self,
        id: PointOffsetType,
        values: Vec<Self::ValueType>,
    ) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.add_many_to_map(id, values),
            MapIndex::Immutable(_) => Err(OperationError::service_error(
                "Can't add values to immutable map index",
            )),
            MapIndex::OnDisk(_) => Err(OperationError::service_error(
                "Can't add values to mmap map index",
            )),
        }
    }

    fn get_value(value: &Value) -> Option<Self::ValueType> {
        Some(Uuid::parse_str(value.as_str()?).ok()?.as_u128())
    }

    fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        self.remove_point(id)
    }
}

// Per-K value retrievers — produce a closure that maps a point id to its
// indexed keyword/int/uuid values as JSON `Value`s. The conversion is
// K-specific, so each `MapIndex` and `ReadOnlyMapIndex` specialization has
// its own inherent `value_retriever` method that delegates to one of the
// per-K free functions below. `FieldIndex::value_retriever` /
// `ReadOnlyFieldIndex::value_retriever` dispatch here per variant.

impl MapIndex<str> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever_str(self, cold_on_disk(self), queried_points)
    }
}

impl MapIndex<IntPayloadType> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever_int(self, cold_on_disk(self), queried_points)
    }
}

impl MapIndex<UuidIntType> {
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever_uuid(self, cold_on_disk(self), queried_points)
    }
}

impl<S: UniversalRead> ReadOnlyMapIndex<str, S>
where
    Vec<<str as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever_str(self, read_only_cold_on_disk(self), queried_points)
    }
}

impl<S: UniversalRead> ReadOnlyMapIndex<IntPayloadType, S>
where
    Vec<<IntPayloadType as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever_int(self, read_only_cold_on_disk(self), queried_points)
    }
}

impl<S: UniversalRead> ReadOnlyMapIndex<UuidIntType, S>
where
    Vec<<UuidIntType as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub fn value_retriever<'a>(
        &'a self,
        queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<VariableRetrieverFn<'a>> {
        value_retriever_uuid(self, read_only_cold_on_disk(self), queried_points)
    }
}

// Shared per-K bodies, parameterized over `T: MapIndexRead<N>` so a single
// implementation serves both `MapIndex<N>` and `ReadOnlyMapIndex<N, S>`.

fn value_retriever_str<'a, T: MapIndexRead<'a, str> + 'a, S: UniversalRead>(
    index: &'a T,
    cold: Option<&OnDiskMapIndex<str, S>>,
    queried_points: &AHashSet<PointOffsetType>,
) -> OperationResult<VariableRetrieverFn<'a>> {
    value_retriever(index, cold, queried_points, |v| {
        serde_json::to_value(v).ok()
    })
}

fn value_retriever_int<'a, T: MapIndexRead<'a, IntPayloadType> + 'a, S: UniversalRead>(
    index: &'a T,
    cold: Option<&OnDiskMapIndex<IntPayloadType, S>>,
    queried_points: &AHashSet<PointOffsetType>,
) -> OperationResult<VariableRetrieverFn<'a>> {
    value_retriever(index, cold, queried_points, |v| {
        Some(Value::Number(Number::from(*v)))
    })
}

fn value_retriever_uuid<'a, T: MapIndexRead<'a, UuidIntType> + 'a, S: UniversalRead>(
    index: &'a T,
    cold: Option<&OnDiskMapIndex<UuidIntType, S>>,
    queried_points: &AHashSet<PointOffsetType>,
) -> OperationResult<VariableRetrieverFn<'a>> {
    value_retriever(index, cold, queried_points, |value| {
        Some(Value::String(
            UuidPayloadType::from_u128(*value).to_string(),
        ))
    })
}

/// See [`FieldIndexRead::value_retriever`](crate::index::field_index::FieldIndexRead::value_retriever).
/// With `cold` set, the values of all `queried_points` are read now, in one
/// batched read, and the closure only looks them up; without it, the closure
/// reads each point from `index` when asked.
fn value_retriever<'a, N, T, S>(
    index: &'a T,
    cold: Option<&OnDiskMapIndex<N, S>>,
    queried_points: &AHashSet<PointOffsetType>,
    to_json: impl Fn(&N) -> Option<Value> + 'a,
) -> OperationResult<VariableRetrieverFn<'a>>
where
    N: MapIndexKey + Key + ?Sized + 'a,
    T: MapIndexRead<'a, N> + 'a,
    S: UniversalRead,
{
    let Some(cold) = cold else {
        return Ok(Box::new(move |point_id| {
            Ok(index
                .get_values(point_id)?
                .into_iter()
                .flatten()
                .filter_map(|value| to_json(&value))
                .collect())
        }));
    };
    let mut values = AHashMap::with_capacity(queried_points.len());
    cold.for_points_values(
        queried_points.iter().copied(),
        // `formula_scorer` takes no stop flag. The points are the formula's rescored
        // candidates, bounded by the prefetch limits.
        &NOT_STOPPABLE,
        |point_id, point_values| {
            let point_values: MultiValue<_> =
                point_values.filter_map(|value| to_json(&value)).collect();
            values.insert(point_id, point_values);
        },
    )?;
    Ok(Box::new(move |point_id| Ok(values[&point_id].clone())))
}

fn cold_on_disk<N: MapIndexKey + ?Sized>(index: &MapIndex<N>) -> Option<&OnDiskMapIndex<N>>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    match index {
        MapIndex::OnDisk(index) if index.is_cold() => Some(index),
        MapIndex::Mutable(_) | MapIndex::Immutable(_) | MapIndex::OnDisk(_) => None,
    }
}

fn read_only_cold_on_disk<N: MapIndexKey + ?Sized, S: UniversalRead>(
    index: &ReadOnlyMapIndex<N, S>,
) -> Option<&OnDiskMapIndex<N, S>>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    match index {
        ReadOnlyMapIndex::OnDisk(index) if index.is_cold() => Some(index),
        ReadOnlyMapIndex::Appendable(_)
        | ReadOnlyMapIndex::Immutable(_)
        | ReadOnlyMapIndex::OnDisk(_) => None,
    }
}
