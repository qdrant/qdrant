//! Reject sparse vector values that the collection's sparse storage can't keep,
//! before the operation is written to the WAL.
//!
//! Float16 storage would turn values beyond ±65504 into infinity, so they are
//! reported to the client instead of being stored.

use std::collections::BTreeMap;

use collection::operations::point_ops::{
    BatchVectorStructPersisted, PointInsertOperationsInternal, VectorPersisted,
    VectorStructPersisted,
};
use collection::operations::types::SparseVectorParams;
use collection::operations::vector_ops::PointVectorsPersisted;
use segment::types::{VectorNameBuf, VectorStorageDatatype};
use segment::vector_storage::sparse::SparseStorageDatatype;
use storage::content_manager::errors::StorageError;

pub type SparseVectorsConfig = BTreeMap<VectorNameBuf, SparseVectorParams>;

/// Check the sparse vectors of an upsert operation.
pub fn validate_sparse_upsert_values(
    operation: &PointInsertOperationsInternal,
    sparse_vectors: Option<&SparseVectorsConfig>,
) -> Result<(), StorageError> {
    let restricted = restricted_vectors(sparse_vectors)?;
    if restricted.is_empty() {
        return Ok(());
    }

    match operation {
        PointInsertOperationsInternal::PointsBatch(batch) => match &batch.vectors {
            BatchVectorStructPersisted::Single(_) | BatchVectorStructPersisted::MultiDense(_) => {}
            BatchVectorStructPersisted::Named(named_vectors) => {
                for (name, vectors) in named_vectors {
                    for vector in vectors {
                        check_vector(name, vector, &restricted)?;
                    }
                }
            }
        },
        PointInsertOperationsInternal::PointsList(points) => {
            for point in points {
                check_vector_struct(&point.vector, &restricted)?;
            }
        }
    }
    Ok(())
}

/// Check the sparse vectors of an update-vectors operation.
pub fn validate_sparse_update_values(
    points: &[PointVectorsPersisted],
    sparse_vectors: Option<&SparseVectorsConfig>,
) -> Result<(), StorageError> {
    let restricted = restricted_vectors(sparse_vectors)?;
    if restricted.is_empty() {
        return Ok(());
    }

    for point in points {
        check_vector_struct(&point.vector, &restricted)?;
    }
    Ok(())
}

/// Sparse vectors whose storage can't keep every value, with that storage's datatype.
/// Empty for collections that store all sparse vectors as float32.
fn restricted_vectors(
    sparse_vectors: Option<&SparseVectorsConfig>,
) -> Result<Vec<(&str, SparseStorageDatatype)>, StorageError> {
    let mut restricted = Vec::new();
    for (name, params) in sparse_vectors.into_iter().flatten() {
        let Some(datatype) = params.datatype else {
            continue; // unset means float32
        };
        let datatype = SparseStorageDatatype::try_from(VectorStorageDatatype::from(datatype))
            .map_err(|err| StorageError::service_error(err.to_string()))?;
        match datatype {
            SparseStorageDatatype::Float32 => {}
            SparseStorageDatatype::Float16 => restricted.push((name.as_str(), datatype)),
        }
    }
    Ok(restricted)
}

fn check_vector_struct(
    vector: &VectorStructPersisted,
    restricted: &[(&str, SparseStorageDatatype)],
) -> Result<(), StorageError> {
    match vector {
        VectorStructPersisted::Single(_) | VectorStructPersisted::MultiDense(_) => Ok(()),
        VectorStructPersisted::Named(named_vectors) => {
            for (name, vector) in named_vectors {
                check_vector(name, vector, restricted)?;
            }
            Ok(())
        }
    }
}

fn check_vector(
    name: &str,
    vector: &VectorPersisted,
    restricted: &[(&str, SparseStorageDatatype)],
) -> Result<(), StorageError> {
    let values = match vector {
        VectorPersisted::Dense(_) | VectorPersisted::MultiDense(_) => return Ok(()),
        VectorPersisted::Sparse(sparse_vector) => &sparse_vector.values,
    };
    let Some(&(_, datatype)) = restricted
        .iter()
        .find(|(restricted_name, _)| *restricted_name == name)
    else {
        return Ok(());
    };

    match values.iter().find(|value| !datatype.can_store(**value)) {
        Some(value) => Err(StorageError::bad_input(format!(
            "Sparse vector `{name}` is stored as float16, which can't hold value {value}: \
             values must be finite and within ±65504",
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use collection::operations::point_ops::{BatchPersisted, PointStructPersisted};
    use collection::operations::types::Datatype;
    use segment::types::ExtendedPointId;

    use super::*;

    const F16: &str = "f16";
    const F32: &str = "f32";

    fn config() -> SparseVectorsConfig {
        let params = |datatype| SparseVectorParams {
            index: None,
            modifier: None,
            datatype,
        };
        BTreeMap::from([
            (F16.to_owned(), params(Some(Datatype::Float16))),
            (F32.to_owned(), params(None)),
        ])
    }

    /// A sparse vector holding `value`. Built from JSON, then set in place, since
    /// infinities and NaN can't be written in JSON.
    fn sparse(value: f32) -> VectorPersisted {
        let mut vector: VectorPersisted =
            serde_json::from_value(serde_json::json!({"indices": [1, 7], "values": [0.5, 0.0]}))
                .unwrap();
        match &mut vector {
            VectorPersisted::Sparse(sparse_vector) => sparse_vector.values[1] = value,
            VectorPersisted::Dense(_) | VectorPersisted::MultiDense(_) => {
                unreachable!("built as sparse")
            }
        }
        vector
    }

    fn named(name: &str, value: f32) -> VectorStructPersisted {
        VectorStructPersisted::Named(HashMap::from([(name.to_owned(), sparse(value))]))
    }

    fn upsert_list(name: &str, value: f32) -> PointInsertOperationsInternal {
        PointInsertOperationsInternal::PointsList(vec![PointStructPersisted {
            id: ExtendedPointId::NumId(1),
            vector: named(name, value),
            payload: None,
        }])
    }

    #[test]
    fn rejects_values_float16_storage_cant_keep() {
        let config = config();
        for value in [70000.0, -65520.0, f32::INFINITY, f32::NAN] {
            let err = validate_sparse_upsert_values(&upsert_list(F16, value), Some(&config));
            assert!(err.is_err(), "{value} should be rejected");
        }
        let points = [PointVectorsPersisted {
            id: ExtendedPointId::NumId(1),
            vector: named(F16, 70000.0),
        }];
        assert!(validate_sparse_update_values(&points, Some(&config)).is_err());
    }

    #[test]
    fn accepts_values_within_float16_range() {
        let config = config();
        for value in [65504.0, -65504.0, 65519.0, 1.0e-8] {
            let result = validate_sparse_upsert_values(&upsert_list(F16, value), Some(&config));
            assert!(result.is_ok(), "{value} should be accepted");
        }
    }

    /// Float32 storage and collections without float16 sparse vectors are unchanged.
    #[test]
    fn float32_vectors_are_not_checked() {
        let config = config();
        for value in [70000.0, f32::INFINITY] {
            assert!(validate_sparse_upsert_values(&upsert_list(F32, value), Some(&config)).is_ok());
            assert!(validate_sparse_upsert_values(&upsert_list(F16, value), None).is_ok());
        }
    }

    #[test]
    fn checks_named_batches() {
        let batch = PointInsertOperationsInternal::PointsBatch(BatchPersisted {
            ids: vec![ExtendedPointId::NumId(1)],
            vectors: BatchVectorStructPersisted::Named(HashMap::from([(
                F16.to_owned(),
                vec![sparse(70000.0)],
            )])),
            payloads: None,
        });
        assert!(validate_sparse_upsert_values(&batch, Some(&config())).is_err());
    }
}
