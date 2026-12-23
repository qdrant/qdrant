use ahash::{AHashMap, AHashSet};
use common::types::PointOffsetType;
use serde_json::Value;

use crate::common::operation_error::OperationResult;
use crate::common::utils::MultiValue;
use crate::index::field_index::FieldIndexRead;
use crate::index::query_optimization::payload_provider::PayloadProvider;
use crate::index::query_optimization::rescore_formula::value_retriever::VariableRetrieverFn;
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::types::PayloadContainer;

pub(super) fn variable_retriever<'a, 'q, P, F>(
    indices: &'a AHashMap<JsonPath, Vec<F>>,
    json_path: &JsonPath,
    payload_provider: PayloadProvider<P>,
    queried_points: &AHashSet<PointOffsetType>,
) -> OperationResult<VariableRetrieverFn<'q>>
where
    P: PayloadStorageRead + 'q,
    F: FieldIndexRead,
    'a: 'q,
{
    let indexed = match indices.get(json_path) {
        Some(indices) => {
            let mut found = None;
            for index in indices {
                if let Some(retriever) = index.value_retriever(queried_points)? {
                    found = Some(retriever);
                    break;
                }
            }
            found
        }
        None => None,
    };

    // TODO(scoreboost): optimize by reusing the same payload for all variables?
    Ok(indexed.unwrap_or_else(|| {
        // if the variable is not found in the index, try to find it in the payload
        let key = json_path.clone();
        payload_variable_retriever(payload_provider, key)
    }))
}

fn payload_variable_retriever<'a, P: PayloadStorageRead + 'a>(
    payload_provider: PayloadProvider<P>,
    json_path: JsonPath,
) -> VariableRetrieverFn<'a> {
    let retriever_fn = move |point_id: PointOffsetType| {
        // `with_payload_field` panics on a read error rather than returning it.
        let values =
            payload_provider.with_payload_field(point_id, &json_path.first_key, |payload| {
                let values = payload.get_value_cloned(&json_path);

                if json_path.has_wildcard_suffix() {
                    return values;
                }

                // Not using array wildcard `[]` on a key which has an array value will return the whole
                // array as one value, let's flatten the array if that is the case.
                //
                // This is the same thing we do for indexing payload values
                let mut multi_value = MultiValue::new();
                for value in values {
                    if let Value::Array(array) = value {
                        multi_value.extend(array);
                    } else {
                        multi_value.push(value);
                    }
                }
                multi_value
            });
        Ok(values)
    };
    Box::new(retriever_fn)
}

#[cfg(test)]
#[cfg(feature = "testing")]
mod tests {
    use std::sync::Arc;

    use ahash::{AHashMap, AHashSet};
    use atomic_refcell::AtomicRefCell;
    use common::ambient;
    use common::bitvec::BitVec;
    use serde_json::{Value, from_value, json};

    use super::variable_retriever;
    use crate::common::utils::MultiValue;
    use crate::index::field_index::geo_index::GeoIndex;
    use crate::index::field_index::numeric_index::NumericIndex;
    use crate::index::field_index::{FieldIndex, FieldIndexBuilderTrait};
    use crate::index::query_optimization::payload_provider::PayloadProvider;
    use crate::payload_storage::PayloadStorage;
    use crate::payload_storage::in_memory_payload_storage::InMemoryPayloadStorage;
    use crate::payload_storage::payload_storage_enum::PayloadStorageEnum;
    use crate::payload_storage::payload_storage_impl::PayloadStorageImpl;
    use crate::types::{Memory, Payload};

    /// Populate the storage with some payload maps containing numbers and geo points.
    fn fixture_payload_provider(
        mut storage: PayloadStorageEnum,
    ) -> PayloadProvider<PayloadStorageEnum> {
        // For point id 0: a payload with a numeric value.
        let payload0: Payload = from_value(json!({
            "value": 42
        }))
        .unwrap();

        // For point id 1: a payload with a geo point.
        let payload1: Payload = from_value(json!({
            "location": {
                "lat": 10.0,
                "lon": 20.0
            }
        }))
        .unwrap();

        // For point id 2: a payload containing both a number and a geo point.
        let payload2: Payload = from_value(json!({
            "value": [99, 55],
            "location": {
                "lat": 15.5,
                "lon": 25.5
            }
        }))
        .unwrap();

        // For point id 3: a payload with an array of 1 number, and an array of 1 geo point.
        let payload3: Payload = from_value(json!({
            "value": [42.5],
            "location": [{
                "lat": 16.5,
                "lon": 26.5
            }]
        }))
        .unwrap();

        // Insert the payloads into the storage.
        for (id, payload) in (0..).zip([payload0, payload1, payload2, payload3]) {
            storage.overwrite(id, &payload).unwrap();
        }

        PayloadProvider::new(Arc::new(AtomicRefCell::new(storage)))
    }

    #[test]
    fn test_variable_retriever_from_payload() {
        let _scope = ambient::test_guard();

        let in_memory = PayloadStorageEnum::InMemory(InMemoryPayloadStorage::default());
        check_variable_retriever_from_payload(fixture_payload_provider(in_memory));

        // Unlike the in-memory storage, parses only the field of the variable
        let dir = tempfile::tempdir().unwrap();
        let mmap: PayloadStorageImpl =
            PayloadStorageImpl::open_or_create(dir.path().to_path_buf(), false).unwrap();
        check_variable_retriever_from_payload(fixture_payload_provider(mmap.into()));
    }

    fn check_variable_retriever_from_payload(
        payload_provider: PayloadProvider<PayloadStorageEnum>,
    ) {
        // No indices — pick FieldIndex as the concrete F for type inference.
        let no_indices: AHashMap<_, Vec<FieldIndex>> = Default::default();

        // Test retrieving a number from the payload.
        let retriever = variable_retriever(
            &no_indices,
            &"value".try_into().unwrap(),
            payload_provider.clone(),
            &AHashSet::new(),
        )
        .unwrap();
        for id in 0..=3 {
            let value = retriever(id).unwrap();
            match id {
                0 => assert_eq!(value, [json!(42)].into()),
                1 => assert_eq!(value, MultiValue::<Value>::new()),
                2 => assert_eq!(value, [json!(99), json!(55)].into()),
                3 => assert_eq!(value, [json!(42.5)].into()),
                _ => unreachable!(),
            }
        }

        // Test retrieving a geo point from the payload.
        let retriever = variable_retriever(
            &no_indices,
            &"location".try_into().unwrap(),
            payload_provider.clone(),
            &AHashSet::new(),
        )
        .unwrap();
        for id in 0..=3 {
            let value = retriever(id).unwrap();
            match id {
                0 => assert_eq!(value, MultiValue::<Value>::new()),
                1 => assert_eq!(value, [json!({ "lat": 10.0, "lon": 20.0 })].into()),
                2 => assert_eq!(value, [json!({ "lat": 15.5, "lon": 25.5 })].into()),
                3 => assert_eq!(value, [json!({ "lat": 16.5, "lon": 26.5 })].into()),
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn test_variable_retriever_from_index() {
        // Empty payload provider.
        let payload_provider = PayloadProvider::new(Arc::new(AtomicRefCell::new(
            PayloadStorageEnum::InMemory(InMemoryPayloadStorage::default()),
        )));
        let _scope = ambient::test_guard();
        // No deletions in this test — sized to comfortably exceed the
        // stored deletion bitslice for the few points added below.
        let deleted_points = BitVec::repeat(false, 64);

        // Create a field index for a number.
        let dir = tempfile::tempdir().unwrap();
        let mut builder = NumericIndex::builder_mmap(dir.path(), Memory::Pinned, &deleted_points);
        builder.add_point(0, &[&42.into()]).unwrap();
        builder.add_point(1, &[]).unwrap();
        builder.add_point(2, &[&99.into(), &55.into()]).unwrap();
        let numeric_index = builder.finalize().unwrap();
        let numeric_index = FieldIndex::IntIndex(numeric_index);

        // Create a field index for a geo point.
        let dir = tempfile::tempdir().unwrap();
        let mut builder = GeoIndex::builder_mmap(dir.path(), Memory::Pinned, &deleted_points);

        builder.add_point(0, &[]).unwrap();
        builder
            .add_point(1, &[&json!({ "lat": 10.0, "lon": 20.0})])
            .unwrap();
        builder
            .add_point(2, &[&json!({"lat": 15.5, "lon": 25.5})])
            .unwrap();
        let geo_index = builder.finalize().unwrap();
        let geo_index = FieldIndex::GeoIndex(geo_index);

        // Create a field index for datetime
        let dir = tempfile::tempdir().unwrap();
        let mut builder = NumericIndex::builder_mmap(dir.path(), Memory::Pinned, &deleted_points);

        builder
            .add_point(0, &[&json!("2023-01-01T00:00:00Z")])
            .unwrap();
        builder
            .add_point(1, &[&json!("2023-01-02"), &json!("2023-01-03T00:00:00Z")])
            .unwrap();
        builder.add_point(2, &[]).unwrap();
        let datetime_index = builder.finalize().unwrap();
        let datetime_index = FieldIndex::DatetimeIndex(datetime_index);

        let mut indices = AHashMap::new();
        indices.insert("value".try_into().unwrap(), vec![numeric_index]);
        indices.insert("location".try_into().unwrap(), vec![geo_index]);
        indices.insert("creation".try_into().unwrap(), vec![datetime_index]);

        // Test retrieving a number from the index.
        let retriever = variable_retriever(
            &indices,
            &"value".try_into().unwrap(),
            payload_provider.clone(),
            &AHashSet::new(),
        )
        .unwrap();
        for id in 0..=2 {
            let value = retriever(id).unwrap();
            match id {
                0 => assert_eq!(value, [json!(42)].into()),
                1 => assert_eq!(value, MultiValue::<Value>::new()),
                2 => assert_eq!(value, [json!(99), json!(55)].into()),
                _ => unreachable!(),
            }
        }

        // Test retrieving a geo point from the index.
        let retriever = variable_retriever(
            &indices,
            &"location".try_into().unwrap(),
            payload_provider.clone(),
            &AHashSet::new(),
        )
        .unwrap();
        for id in 0..=2 {
            let value = retriever(id).unwrap();
            match id {
                0 => assert_eq!(value, MultiValue::<Value>::new()),
                1 => assert_eq!(value, [json!({ "lat": 10.0, "lon": 20.0 })].into()),
                2 => assert_eq!(value, [json!({ "lat": 15.5, "lon": 25.5 })].into()),
                _ => unreachable!(),
            }
        }

        // Test retrieving a datetime from the index.
        let retriever = variable_retriever(
            &indices,
            &"creation".try_into().unwrap(),
            payload_provider.clone(),
            &AHashSet::new(),
        )
        .unwrap();
        for id in 0..=2 {
            let value = retriever(id).unwrap();
            match id {
                0 => assert_eq!(value, [json!("2023-01-01T00:00:00Z")].into()),
                1 => assert_eq!(
                    value,
                    [json!("2023-01-02T00:00:00Z"), json!("2023-01-03T00:00:00Z")].into()
                ),
                2 => assert_eq!(value, MultiValue::<Value>::new()),
                _ => unreachable!(),
            }
        }
    }
}
