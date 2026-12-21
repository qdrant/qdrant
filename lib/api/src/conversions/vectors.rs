use segment::common::operation_error::OperationError;
use segment::data_types::vectors::{
    DenseVector, MultiDenseVector, MultiDenseVectorInternal, NamedVectorStruct, VectorInternal,
    VectorStructInternal,
};
use sparse::common::sparse_vector::SparseVector;
use tonic::Status;

use crate::grpc::qdrant as grpc;
use crate::grpc::vector::Vector;
use crate::rest::schema as rest;

fn convert_to_plain_multi_vector(
    data: Vec<f32>,
    vectors_count: usize,
) -> Result<MultiDenseVector, OperationError> {
    if vectors_count == 0 || data.is_empty() {
        return Err(OperationError::validation_error(format!(
            "Empty multi-vector data with vectors count: {vectors_count}"
        )));
    }

    let dim = data.len() / vectors_count;
    if dim * vectors_count != data.len() {
        return Err(OperationError::validation_error(format!(
            "Data length is not divisible by vectors count. Data length: {}, vectors count: {vectors_count}",
            data.len(),
        )));
    }

    Ok(data.chunks(dim).map(<[f32]>::to_vec).collect())
}

impl TryFrom<rest::VectorOutput> for grpc::VectorOutput {
    type Error = OperationError;

    fn try_from(value: rest::VectorOutput) -> Result<Self, Self::Error> {
        let vector = match value {
            rest::VectorOutput::Dense(dense) => {
                let internal_vector = VectorInternal::from(dense);
                grpc::VectorOutput::from(internal_vector)
            }
            rest::VectorOutput::Sparse(sparse) => {
                let internal_vector = VectorInternal::from(sparse);
                grpc::VectorOutput::from(internal_vector)
            }
            rest::VectorOutput::MultiDense(multi) => {
                let internal_vector = VectorInternal::try_from(multi)?;
                grpc::VectorOutput::from(internal_vector)
            }
        };
        Ok(vector)
    }
}

impl TryFrom<rest::VectorStructOutput> for grpc::VectorsOutput {
    type Error = OperationError;

    fn try_from(
        vector_struct: crate::rest::schema::VectorStructOutput,
    ) -> Result<Self, Self::Error> {
        let vectors = match vector_struct {
            crate::rest::schema::VectorStructOutput::Single(dense) => {
                let vector = VectorInternal::from(dense);
                Self {
                    vectors_options: Some(grpc::vectors_output::VectorsOptions::Vector(
                        grpc::VectorOutput::from(vector),
                    )),
                }
            }
            crate::rest::schema::VectorStructOutput::MultiDense(vector) => {
                let vector = VectorInternal::try_from(vector)?;
                Self {
                    vectors_options: Some(grpc::vectors_output::VectorsOptions::Vector(
                        grpc::VectorOutput::from(vector),
                    )),
                }
            }
            crate::rest::schema::VectorStructOutput::Named(vectors) => {
                let vectors: Result<_, _> = vectors
                    .into_iter()
                    .map(|(name, vector)| grpc::VectorOutput::try_from(vector).map(|v| (name, v)))
                    .collect();

                Self {
                    vectors_options: Some(grpc::vectors_output::VectorsOptions::Vectors(
                        grpc::NamedVectorsOutput { vectors: vectors? },
                    )),
                }
            }
        };
        Ok(vectors)
    }
}

impl From<VectorInternal> for grpc::VectorOutput {
    fn from(vector: VectorInternal) -> Self {
        let vector = match vector {
            VectorInternal::Dense(vector) => {
                grpc::vector_output::Vector::Dense(grpc::DenseVector { data: vector })
            }
            VectorInternal::Sparse(SparseVector { indices, values }) => {
                grpc::vector_output::Vector::Sparse(grpc::SparseVector { values, indices })
            }
            VectorInternal::MultiDense(multivector_internal) => {
                grpc::vector_output::Vector::MultiDense(grpc::MultiDenseVector {
                    vectors: multivector_internal
                        .into_multi_vectors()
                        .into_iter()
                        .map(|v| grpc::DenseVector { data: v })
                        .collect(),
                })
            }
        };

        #[expect(deprecated)]
        Self {
            data: vec![],
            indices: None,
            vectors_count: None,
            vector: Some(vector),
        }
    }
}

impl From<VectorStructInternal> for grpc::VectorsOutput {
    fn from(vector_struct: VectorStructInternal) -> Self {
        match vector_struct {
            VectorStructInternal::Single(vector) => {
                let vector = VectorInternal::from(vector);
                Self {
                    vectors_options: Some(grpc::vectors_output::VectorsOptions::Vector(
                        grpc::VectorOutput::from(vector),
                    )),
                }
            }
            VectorStructInternal::MultiDense(vector) => {
                let vector = VectorInternal::from(vector);
                Self {
                    vectors_options: Some(grpc::vectors_output::VectorsOptions::Vector(
                        grpc::VectorOutput::from(vector),
                    )),
                }
            }
            VectorStructInternal::Named(vectors) => Self {
                vectors_options: Some(grpc::vectors_output::VectorsOptions::Vectors(
                    grpc::NamedVectorsOutput {
                        vectors: vectors
                            .into_iter()
                            .map(|(name, vector)| (name, grpc::VectorOutput::from(vector)))
                            .collect(),
                    },
                )),
            },
        }
    }
}

impl TryFrom<grpc::Vectors> for rest::VectorStruct {
    type Error = Status;

    fn try_from(vectors: grpc::Vectors) -> Result<Self, Self::Error> {
        let grpc::Vectors { vectors_options } = vectors;
        match vectors_options {
            Some(vectors_options) => Ok(match vectors_options {
                grpc::vectors::VectorsOptions::Vector(vector) => {
                    #[expect(deprecated)]
                    let grpc::Vector {
                        data,
                        indices,
                        vectors_count,
                        vector,
                    } = vector;

                    if let Some(vector) = vector {
                        return match vector {
                            grpc::vector::Vector::Dense(dense) => {
                                let grpc::DenseVector { data } = dense;
                                Ok(rest::VectorStruct::Single(data))
                            }
                            grpc::vector::Vector::Sparse(_sparse) => {
                                return Err(Status::invalid_argument(
                                    "Sparse vector must be named".to_string(),
                                ));
                            }
                            grpc::vector::Vector::MultiDense(multi) => {
                                let grpc::MultiDenseVector { vectors } = multi;
                                Ok(rest::VectorStruct::MultiDense(
                                    vectors.into_iter().map(|v| v.data).collect(),
                                ))
                            }
                            grpc::vector::Vector::Document(document) => Ok(
                                rest::VectorStruct::Document(rest::Document::try_from(document)?),
                            ),
                            grpc::vector::Vector::Image(image) => {
                                Ok(rest::VectorStruct::Image(rest::Image::try_from(image)?))
                            }
                            grpc::vector::Vector::Object(object) => Ok(rest::VectorStruct::Object(
                                rest::InferenceObject::try_from(object)?,
                            )),
                        };
                    }

                    if indices.is_some() {
                        return Err(Status::invalid_argument(
                            "Sparse vector must be named".to_string(),
                        ));
                    }
                    if let Some(vectors_count) = vectors_count {
                        let multi = convert_to_plain_multi_vector(data, vectors_count as usize)
                            .map_err(|err| {
                                Status::invalid_argument(format!(
                                    "Unable to convert to multi-dense vector: {err}"
                                ))
                            })?;

                        rest::VectorStruct::MultiDense(multi)
                    } else {
                        rest::VectorStruct::Single(data)
                    }
                }
                grpc::vectors::VectorsOptions::Vectors(vectors) => {
                    let grpc::NamedVectors { vectors } = vectors;
                    let named_vectors: Result<_, _> = vectors
                        .into_iter()
                        .map(|(k, v)| rest::Vector::try_from(v).map(|res| (k, res)))
                        .collect();

                    rest::VectorStruct::Named(named_vectors?)
                }
            }),
            None => Err(Status::invalid_argument("No Vector Provided")),
        }
    }
}

impl TryFrom<grpc::Vector> for rest::Vector {
    type Error = Status;

    fn try_from(vector: grpc::Vector) -> Result<Self, Self::Error> {
        #[expect(deprecated)]
        let grpc::Vector {
            data,
            indices,
            vectors_count,
            vector,
        } = vector;

        if let Some(vector) = vector {
            return match vector {
                grpc::vector::Vector::Dense(dense) => {
                    let grpc::DenseVector { data } = dense;
                    Ok(rest::Vector::Dense(data))
                }
                grpc::vector::Vector::Sparse(sparse) => Ok(rest::Vector::Sparse(
                    sparse::common::sparse_vector::SparseVector::from(sparse),
                )),
                grpc::vector::Vector::MultiDense(multi) => {
                    let grpc::MultiDenseVector { vectors } = multi;
                    Ok(rest::Vector::MultiDense(
                        vectors.into_iter().map(|v| v.data).collect(),
                    ))
                }
                grpc::vector::Vector::Document(document) => {
                    Ok(rest::Vector::Document(rest::Document::try_from(document)?))
                }
                grpc::vector::Vector::Image(image) => {
                    Ok(rest::Vector::Image(rest::Image::try_from(image)?))
                }
                grpc::vector::Vector::Object(object) => Ok(rest::Vector::Object(
                    rest::InferenceObject::try_from(object)?,
                )),
            };
        }

        if let Some(indices) = indices {
            let grpc::SparseIndices { data: data_indices } = indices;
            return Ok(rest::Vector::Sparse(SparseVector {
                values: data,
                indices: data_indices,
            }));
        }

        if let Some(vectors_count) = vectors_count {
            let multi =
                convert_to_plain_multi_vector(data, vectors_count as usize).map_err(|err| {
                    Status::invalid_argument(format!(
                        "Unable to convert to multi-dense vector: {err}"
                    ))
                })?;
            Ok(rest::Vector::MultiDense(multi))
        } else {
            Ok(rest::Vector::Dense(data))
        }
    }
}

impl grpc::MultiDenseVector {
    pub fn into_matrix(self) -> Vec<Vec<f32>> {
        self.vectors.into_iter().map(|v| v.data).collect()
    }
}

impl TryFrom<grpc::VectorOutput> for VectorInternal {
    type Error = OperationError;

    #[expect(deprecated)]
    fn try_from(vector: grpc::VectorOutput) -> Result<Self, Self::Error> {
        let grpc::VectorOutput {
            data,
            indices,
            vectors_count,
            vector,
        } = vector;

        if let Some(vector) = vector {
            return match vector {
                grpc::vector_output::Vector::Dense(dense) => {
                    let grpc::DenseVector { data } = dense;
                    Ok(VectorInternal::Dense(data))
                }
                grpc::vector_output::Vector::Sparse(sparse) => Ok(VectorInternal::Sparse(
                    sparse::common::sparse_vector::SparseVector::from(sparse),
                )),
                grpc::vector_output::Vector::MultiDense(multi) => Ok(VectorInternal::MultiDense(
                    MultiDenseVectorInternal::try_from_matrix(multi.into_matrix())?,
                )),
            };
        }

        if let Some(indices) = indices {
            let grpc::SparseIndices { data: data_indices } = indices;
            return Ok(VectorInternal::Sparse(SparseVector {
                values: data,
                indices: data_indices,
            }));
        }

        if let Some(vectors_count) = vectors_count {
            let dim = data.len() / vectors_count as usize;
            let multi = MultiDenseVectorInternal::try_from_flatten(data, dim)?;
            Ok(VectorInternal::MultiDense(multi))
        } else {
            Ok(VectorInternal::Dense(data))
        }
    }
}

impl TryFrom<grpc::VectorsOutput> for VectorStructInternal {
    type Error = OperationError;

    #[expect(deprecated)]
    fn try_from(vectors_output: grpc::VectorsOutput) -> Result<Self, Self::Error> {
        let grpc::VectorsOutput { vectors_options } = vectors_output;
        match vectors_options {
            Some(vectors_options) => Ok(match vectors_options {
                grpc::vectors_output::VectorsOptions::Vector(vector) => {
                    let grpc::VectorOutput {
                        data,
                        indices,
                        vectors_count,
                        vector,
                    } = vector;

                    if let Some(vector) = vector {
                        return match vector {
                            grpc::vector_output::Vector::Dense(dense) => {
                                let grpc::DenseVector { data } = dense;
                                Ok(VectorStructInternal::Single(data))
                            }
                            grpc::vector_output::Vector::Sparse(_sparse) => {
                                return Err(OperationError::validation_error(
                                    "Sparse vector must be named",
                                ));
                            }
                            grpc::vector_output::Vector::MultiDense(multi) => {
                                Ok(VectorStructInternal::MultiDense(
                                    MultiDenseVectorInternal::try_from_matrix(multi.into_matrix())?,
                                ))
                            }
                        };
                    }

                    if indices.is_some() {
                        return Err(OperationError::validation_error(
                            "Sparse vector must be named",
                        ));
                    }

                    if let Some(vectors_count) = vectors_count {
                        let dim = data.len() / vectors_count as usize;
                        let multi = MultiDenseVectorInternal::try_from_flatten(data, dim)?;
                        VectorStructInternal::MultiDense(multi)
                    } else {
                        VectorStructInternal::Single(data)
                    }
                }
                grpc::vectors_output::VectorsOptions::Vectors(vectors) => {
                    let grpc::NamedVectorsOutput { vectors } = vectors;
                    let named_vectors: Result<_, _> = vectors
                        .into_iter()
                        .map(|(k, v)| VectorInternal::try_from(v).map(|res| (k, res)))
                        .collect();

                    VectorStructInternal::Named(named_vectors?)
                }
            }),
            None => Err(OperationError::validation_error("No Vector Provided")),
        }
    }
}

impl From<VectorInternal> for grpc::Vector {
    fn from(vector: VectorInternal) -> Self {
        let vector = match vector {
            VectorInternal::Dense(vector) => {
                grpc::vector::Vector::Dense(grpc::DenseVector { data: vector })
            }
            VectorInternal::Sparse(SparseVector { indices, values }) => {
                grpc::vector::Vector::Sparse(grpc::SparseVector { values, indices })
            }
            VectorInternal::MultiDense(multivector_internal) => {
                grpc::vector::Vector::MultiDense(grpc::MultiDenseVector {
                    vectors: multivector_internal
                        .into_multi_vectors()
                        .into_iter()
                        .map(|v| grpc::DenseVector { data: v })
                        .collect(),
                })
            }
        };

        #[expect(deprecated)]
        Self {
            data: vec![],
            indices: None,
            vectors_count: None,
            vector: Some(vector),
        }
    }
}

impl From<VectorStructInternal> for grpc::Vectors {
    fn from(vector_struct: VectorStructInternal) -> Self {
        match vector_struct {
            VectorStructInternal::Single(vector) => {
                let vector = VectorInternal::from(vector);
                Self {
                    vectors_options: Some(grpc::vectors::VectorsOptions::Vector(
                        grpc::Vector::from(vector),
                    )),
                }
            }
            VectorStructInternal::MultiDense(vector) => {
                let vector = VectorInternal::from(vector);
                Self {
                    vectors_options: Some(grpc::vectors::VectorsOptions::Vector(
                        grpc::Vector::from(vector),
                    )),
                }
            }
            VectorStructInternal::Named(vectors) => Self {
                vectors_options: Some(grpc::vectors::VectorsOptions::Vectors(grpc::NamedVectors {
                    vectors: vectors
                        .into_iter()
                        .map(|(name, vector)| (name, grpc::Vector::from(vector)))
                        .collect(),
                })),
            },
        }
    }
}

impl TryFrom<grpc::Vector> for VectorInternal {
    type Error = Status;

    fn try_from(vector: grpc::Vector) -> Result<Self, Self::Error> {
        #[expect(deprecated)]
        let grpc::Vector {
            data,
            indices,
            vectors_count,
            vector,
        } = vector;

        if let Some(vector) = vector {
            return match vector {
                Vector::Dense(dense) => {
                    let grpc::DenseVector { data } = dense;
                    Ok(VectorInternal::Dense(data))
                }
                Vector::Sparse(sparse) => Ok(VectorInternal::Sparse(
                    sparse::common::sparse_vector::SparseVector::from(sparse),
                )),
                Vector::MultiDense(multi_dense) => Ok(VectorInternal::MultiDense(
                    MultiDenseVectorInternal::try_from_matrix(multi_dense.into_matrix()).map_err(
                        |e| Status::invalid_argument(format!("Malformed multi-dense vector: {e}")),
                    )?,
                )),
                Vector::Document(_) => Err(Status::invalid_argument(
                    "Document can't be converted to VectorInternal".to_string(),
                )),
                Vector::Image(_) => Err(Status::invalid_argument(
                    "Image can't be converted to VectorInternal".to_string(),
                )),
                Vector::Object(_) => Err(Status::invalid_argument(
                    "Object can't be converted to VectorInternal".to_string(),
                )),
            };
        }

        // sparse vector
        if let Some(indices) = indices {
            let grpc::SparseIndices { data: data_indices } = indices;
            return Ok(VectorInternal::Sparse(
                SparseVector::new(data_indices, data).map_err(|e| {
                    Status::invalid_argument(format!(
                        "Sparse indices does not match sparse vector conditions: {e}"
                    ))
                })?,
            ));
        }

        // multi vector
        if let Some(vector_count) = vectors_count {
            if vector_count == 0 {
                return Err(Status::invalid_argument(
                    "Vector count should be greater than 0",
                ));
            }
            let dim = data.len() / vector_count as usize;
            let multi = MultiDenseVectorInternal::new(data, dim);
            return Ok(VectorInternal::MultiDense(multi));
        }

        // dense vector
        Ok(VectorInternal::Dense(data))
    }
}

impl From<grpc::DenseVector> for DenseVector {
    fn from(value: grpc::DenseVector) -> Self {
        let grpc::DenseVector { data } = value;
        data
    }
}

impl From<DenseVector> for grpc::DenseVector {
    fn from(value: DenseVector) -> Self {
        Self { data: value }
    }
}

impl From<SparseVector> for grpc::SparseVector {
    fn from(value: SparseVector) -> Self {
        let SparseVector { indices, values } = value;

        Self { values, indices }
    }
}

impl From<grpc::SparseVector> for SparseVector {
    fn from(value: grpc::SparseVector) -> Self {
        let grpc::SparseVector { indices, values } = value;

        Self { indices, values }
    }
}

impl From<MultiDenseVectorInternal> for grpc::MultiDenseVector {
    fn from(value: MultiDenseVectorInternal) -> Self {
        let vectors = value
            .into_multi_vectors()
            .into_iter()
            .map(grpc::DenseVector::from)
            .collect();
        Self { vectors }
    }
}

impl From<grpc::MultiDenseVector> for MultiDenseVectorInternal {
    /// Uses the equivalent of [`MultiDenseVectorInternal::new_unchecked`], but rewritten to avoid collecting twice
    fn from(value: grpc::MultiDenseVector) -> Self {
        let grpc::MultiDenseVector { vectors } = value;
        let dim = vectors[0].data.len();
        let inner_vector = vectors.into_iter().flat_map(DenseVector::from).collect();
        Self {
            flattened_vectors: inner_vector,
            dim,
        }
    }
}

impl From<VectorInternal> for grpc::RawVector {
    fn from(value: VectorInternal) -> Self {
        use crate::grpc::qdrant::raw_vector::Variant;

        let variant = match value {
            VectorInternal::Dense(vector) => Variant::Dense(grpc::DenseVector::from(vector)),
            VectorInternal::Sparse(vector) => Variant::Sparse(grpc::SparseVector::from(vector)),
            VectorInternal::MultiDense(vector) => {
                Variant::MultiDense(grpc::MultiDenseVector::from(vector))
            }
        };

        Self {
            variant: Some(variant),
        }
    }
}

impl TryFrom<grpc::RawVector> for VectorInternal {
    type Error = Status;

    fn try_from(value: grpc::RawVector) -> Result<Self, Self::Error> {
        use crate::grpc::qdrant::raw_vector::Variant;
        let grpc::RawVector { variant } = value;
        let variant =
            variant.ok_or_else(|| Status::invalid_argument("No vector variant provided"))?;

        let vector = match variant {
            Variant::Dense(dense) => VectorInternal::Dense(DenseVector::from(dense)),
            Variant::Sparse(sparse) => {
                VectorInternal::Sparse(sparse::common::sparse_vector::SparseVector::from(sparse))
            }
            Variant::MultiDense(multi_dense) => VectorInternal::MultiDense(
                MultiDenseVectorInternal::try_from_matrix(multi_dense.into_matrix()).map_err(
                    |e| Status::invalid_argument(format!("Malformed multi-dense vector: {e}")),
                )?,
            ),
        };

        Ok(vector)
    }
}

impl From<NamedVectorStruct> for grpc::RawVector {
    fn from(value: NamedVectorStruct) -> Self {
        Self::from(value.to_vector())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_vector_with_empty_multi_dense_is_rejected() {
        let raw = grpc::RawVector {
            variant: Some(grpc::raw_vector::Variant::MultiDense(
                grpc::MultiDenseVector { vectors: vec![] },
            )),
        };

        assert_eq!(
            VectorInternal::try_from(raw).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );
    }

    #[test]
    fn multi_dense_vector_splits_in_order() {
        let flattened = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0];
        let expected = vec![vec![1.0, 2.0], vec![3.0, 4.0], vec![5.0, 6.0]];

        let multi = MultiDenseVectorInternal::new(flattened.clone(), 2);
        assert_eq!(multi.clone().into_multi_vectors(), expected);

        let grpc_vectors: Vec<_> = grpc::MultiDenseVector::from(multi)
            .vectors
            .into_iter()
            .map(|vector| vector.data)
            .collect();
        assert_eq!(grpc_vectors, expected);

        assert_eq!(
            convert_to_plain_multi_vector(flattened, 3).unwrap(),
            expected
        );
    }
}
