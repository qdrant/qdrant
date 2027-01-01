use collection::operations::point_ops::{
    BatchVectorStructPersisted, PointInsertOperationsInternal, VectorPersisted,
    VectorStructPersisted,
};
use collection::operations::types::VectorsConfig;
use collection::operations::vector_ops::PointVectorsPersisted;
use segment::data_types::vectors::DEFAULT_VECTOR_NAME;
use storage::content_manager::errors::StorageError;

/// Validate vector dimensions in an upsert operation against the collection config.
///
/// This performs an early O(n) check before the operation is written to WAL,
/// ensuring that dimension mismatches are reported even for async (wait=false) operations.
pub fn validate_vector_dimensions(
    operation: &PointInsertOperationsInternal,
    vectors_config: &VectorsConfig,
) -> Result<(), StorageError> {
    match operation {
        PointInsertOperationsInternal::PointsBatch(batch) => {
            validate_batch_vectors(&batch.vectors, vectors_config)?;
        }
        PointInsertOperationsInternal::PointsList(points) => {
            for point in points {
                validate_point_vectors(&point.vector, vectors_config)?;
            }
        }
    }
    Ok(())
}

/// Validate vector dimensions in an update-vectors operation against the collection config.
///
/// This performs an early O(n) check before the operation is written to WAL,
/// ensuring that dimension mismatches are reported even for async (wait=false) operations.
pub fn validate_update_vector_dimensions(
    points: &[PointVectorsPersisted],
    vectors_config: &VectorsConfig,
) -> Result<(), StorageError> {
    for point in points {
        validate_point_vectors(&point.vector, vectors_config)?;
    }
    Ok(())
}

fn validate_batch_vectors(
    batch_vectors: &BatchVectorStructPersisted,
    vectors_config: &VectorsConfig,
) -> Result<(), StorageError> {
    match batch_vectors {
        BatchVectorStructPersisted::Single(vectors) => {
            let Some(params) = vectors_config.get_params(DEFAULT_VECTOR_NAME) else {
                return Ok(());
            };
            let expected_dim = params.size.get() as usize;
            for vector in vectors {
                if vector.len() != expected_dim {
                    return Err(StorageError::bad_input(format!(
                        "Vector dimension error: expected dim: {expected_dim}, got {}",
                        vector.len()
                    )));
                }
            }
        }
        BatchVectorStructPersisted::MultiDense(vectors) => {
            let Some(params) = vectors_config.get_params(DEFAULT_VECTOR_NAME) else {
                return Ok(());
            };
            let expected_dim = params.size.get() as usize;
            for multi_vec in vectors {
                for vector in multi_vec {
                    if vector.len() != expected_dim {
                        return Err(StorageError::bad_input(format!(
                            "Vector dimension error: expected dim: {expected_dim}, got {}",
                            vector.len()
                        )));
                    }
                }
            }
        }
        BatchVectorStructPersisted::Named(named_vectors) => {
            for (name, vectors) in named_vectors {
                let Some(params) = vectors_config.get_params(name) else {
                    continue;
                };
                let expected_dim = params.size.get() as usize;
                for vector in vectors {
                    validate_single_vector_dim(vector, name, expected_dim)?;
                }
            }
        }
    }
    Ok(())
}

fn validate_point_vectors(
    vector: &VectorStructPersisted,
    vectors_config: &VectorsConfig,
) -> Result<(), StorageError> {
    match vector {
        VectorStructPersisted::Single(vec) => {
            let Some(params) = vectors_config.get_params(DEFAULT_VECTOR_NAME) else {
                return Ok(());
            };
            let expected_dim = params.size.get() as usize;
            if vec.len() != expected_dim {
                return Err(StorageError::bad_input(format!(
                    "Vector dimension error: expected dim: {expected_dim}, got {}",
                    vec.len()
                )));
            }
        }
        VectorStructPersisted::MultiDense(multi_vec) => {
            let Some(params) = vectors_config.get_params(DEFAULT_VECTOR_NAME) else {
                return Ok(());
            };
            let expected_dim = params.size.get() as usize;
            for vec in multi_vec {
                if vec.len() != expected_dim {
                    return Err(StorageError::bad_input(format!(
                        "Vector dimension error: expected dim: {expected_dim}, got {}",
                        vec.len()
                    )));
                }
            }
        }
        VectorStructPersisted::Named(named_vectors) => {
            for (name, vector) in named_vectors {
                let Some(params) = vectors_config.get_params(name) else {
                    continue;
                };
                let expected_dim = params.size.get() as usize;
                validate_single_vector_dim(vector, name, expected_dim)?;
            }
        }
    }
    Ok(())
}

fn validate_single_vector_dim(
    vector: &VectorPersisted,
    name: &str,
    expected_dim: usize,
) -> Result<(), StorageError> {
    match vector {
        VectorPersisted::Dense(vec) => {
            if vec.len() != expected_dim {
                return Err(StorageError::bad_input(format!(
                    "Vector dimension error: expected dim: {expected_dim}, got {} for vector '{name}'",
                    vec.len()
                )));
            }
        }
        VectorPersisted::MultiDense(multi_vec) => {
            for vec in multi_vec {
                if vec.len() != expected_dim {
                    return Err(StorageError::bad_input(format!(
                        "Vector dimension error: expected dim: {expected_dim}, got {} for vector '{name}'",
                        vec.len()
                    )));
                }
            }
        }
        VectorPersisted::Sparse(_) => {
            // Sparse vectors don't have a fixed dimension, skip validation
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use collection::operations::types::VectorsConfig;
    use collection::operations::vector_params_builder::VectorParamsBuilder;
    use segment::types::{Distance, PointIdType};

    use super::*;

    fn single_config(dim: u64) -> VectorsConfig {
        VectorsConfig::Single(VectorParamsBuilder::new(dim, Distance::Cosine).build())
    }

    fn named_config(entries: Vec<(&str, u64)>) -> VectorsConfig {
        let map = entries
            .into_iter()
            .map(|(name, dim)| {
                (
                    name.to_string(),
                    VectorParamsBuilder::new(dim, Distance::Cosine).build(),
                )
            })
            .collect();
        VectorsConfig::Multi(map)
    }

    #[test]
    fn update_vectors_single_dimension_validation() {
        let config = single_config(4);

        let valid = vec![PointVectorsPersisted {
            id: PointIdType::NumId(1),
            vector: VectorStructPersisted::Single(vec![0.1, 0.2, 0.3, 0.4]),
        }];
        assert!(validate_update_vector_dimensions(&valid, &config).is_ok());

        let wrong_dim = vec![
            PointVectorsPersisted {
                id: PointIdType::NumId(1),
                vector: VectorStructPersisted::Single(vec![0.1, 0.2, 0.3, 0.4]),
            },
            PointVectorsPersisted {
                id: PointIdType::NumId(2),
                vector: VectorStructPersisted::Single(vec![0.1, 0.2]),
            },
        ];
        let err = validate_update_vector_dimensions(&wrong_dim, &config).unwrap_err();
        assert!(matches!(err, StorageError::BadInput { .. }));
        assert!(err.to_string().contains("expected dim: 4, got 2"));

        let empty = vec![PointVectorsPersisted {
            id: PointIdType::NumId(3),
            vector: VectorStructPersisted::Single(vec![]),
        }];
        let err = validate_update_vector_dimensions(&empty, &config).unwrap_err();
        assert!(err.to_string().contains("expected dim: 4, got 0"));
    }

    #[test]
    fn update_vectors_multidense_dimension_validation() {
        let config = single_config(2);

        let valid = vec![PointVectorsPersisted {
            id: PointIdType::NumId(1),
            vector: VectorStructPersisted::MultiDense(vec![vec![1.0, 2.0], vec![3.0, 4.0]]),
        }];
        assert!(validate_update_vector_dimensions(&valid, &config).is_ok());

        let wrong_dim = vec![PointVectorsPersisted {
            id: PointIdType::NumId(1),
            vector: VectorStructPersisted::MultiDense(vec![
                vec![1.0, 2.0, 3.0],
                vec![4.0, 5.0, 6.0],
            ]),
        }];
        let err = validate_update_vector_dimensions(&wrong_dim, &config).unwrap_err();
        assert!(err.to_string().contains("expected dim: 2, got 3"));
    }

    #[test]
    fn update_vectors_named_and_sparse_validation() {
        let config = named_config(vec![("dense", 4)]);

        let mut named = HashMap::new();
        named.insert(
            "dense".to_string(),
            VectorPersisted::Dense(vec![0.1, 0.2, 0.3, 0.4]),
        );
        named.insert(
            "sparse".to_string(),
            serde_json::from_str::<VectorPersisted>(r#"{"indices":[0,2],"values":[1.0,2.0]}"#)
                .unwrap(),
        );
        let valid = vec![PointVectorsPersisted {
            id: PointIdType::NumId(1),
            vector: VectorStructPersisted::Named(named),
        }];
        assert!(validate_update_vector_dimensions(&valid, &config).is_ok());

        let mut bad_named = HashMap::new();
        bad_named.insert("dense".to_string(), VectorPersisted::Dense(vec![0.1, 0.2]));
        let invalid = vec![PointVectorsPersisted {
            id: PointIdType::NumId(1),
            vector: VectorStructPersisted::Named(bad_named),
        }];
        let err = validate_update_vector_dimensions(&invalid, &config).unwrap_err();
        assert!(
            err.to_string()
                .contains("expected dim: 4, got 2 for vector 'dense'")
        );
    }
}
