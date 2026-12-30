use std::borrow::Cow;

use crate::data_types::named_vectors::CowMultiVector;
use crate::data_types::primitive::PrimitiveVectorElement;
use crate::data_types::vectors::{
    DenseVector, MultiDenseVectorInternal, VectorElementType, VectorElementTypeByte,
    VectorElementTypeHalf,
};
use crate::spaces::metric::Metric;
use crate::spaces::simple::{CosineMetric, DotProductMetric, EuclidMetric, ManhattanMetric};
use crate::types::{Distance, QuantizationConfig, VectorStorageDatatype};

/// Turns the vectors of a query into what [`quantization::EncodedVectors::encode_query`] takes,
/// as the original vectors were turned before they were quantized.
///
/// The datatype and the metric matter only here, once per query, so they are behind function
/// pointers. As type parameters they would compile all scorers and their constructors, for each
/// encoding, storage and kind of query, 12 times over.
pub(super) struct QueryPreprocessor<'a> {
    quantization_config: &'a QuantizationConfig,
    element_size: usize,
    dense: fn(DenseVector, &QuantizationConfig) -> DenseVector,
    multi_dense: fn(MultiDenseVectorInternal, &QuantizationConfig) -> DenseVector,
}

impl<'a> QueryPreprocessor<'a> {
    pub fn new(
        quantization_config: &'a QuantizationConfig,
        distance: Distance,
        datatype: VectorStorageDatatype,
    ) -> Self {
        match datatype {
            // A TurboQuant source is dequantized to `f32` before re-quantization,
            // so its query is preprocessed as `VectorElementType` like Float32.
            VectorStorageDatatype::Float32
            | VectorStorageDatatype::Turbo1
            | VectorStorageDatatype::Turbo2
            | VectorStorageDatatype::Turbo4
            | VectorStorageDatatype::Turbo8
            | VectorStorageDatatype::Turbo16 => {
                Self::with_element::<VectorElementType>(quantization_config, distance)
            }
            VectorStorageDatatype::Uint8 => {
                Self::with_element::<VectorElementTypeByte>(quantization_config, distance)
            }
            VectorStorageDatatype::Float16 => {
                Self::with_element::<VectorElementTypeHalf>(quantization_config, distance)
            }
        }
    }

    fn with_element<TElement>(
        quantization_config: &'a QuantizationConfig,
        distance: Distance,
    ) -> Self
    where
        TElement: PrimitiveVectorElement,
        CosineMetric: Metric<TElement>,
        EuclidMetric: Metric<TElement>,
        DotProductMetric: Metric<TElement>,
        ManhattanMetric: Metric<TElement>,
    {
        match distance {
            Distance::Cosine => Self::with_metric::<TElement, CosineMetric>(quantization_config),
            Distance::Euclid => Self::with_metric::<TElement, EuclidMetric>(quantization_config),
            Distance::Dot => Self::with_metric::<TElement, DotProductMetric>(quantization_config),
            Distance::Manhattan => {
                Self::with_metric::<TElement, ManhattanMetric>(quantization_config)
            }
        }
    }

    fn with_metric<TElement, TMetric>(quantization_config: &'a QuantizationConfig) -> Self
    where
        TElement: PrimitiveVectorElement,
        TMetric: Metric<TElement>,
    {
        Self {
            quantization_config,
            element_size: size_of::<TElement>(),
            dense: preprocess_dense::<TElement, TMetric>,
            multi_dense: preprocess_multi_dense::<TElement, TMetric>,
        }
    }

    /// Size of an element of the original vectors.
    pub fn element_size(&self) -> usize {
        self.element_size
    }

    pub fn dense(&self, vector: DenseVector) -> DenseVector {
        (self.dense)(vector, self.quantization_config)
    }

    /// The flattened vectors, quantization-preprocessed as one.
    pub fn multi_dense(&self, vector: MultiDenseVectorInternal) -> DenseVector {
        (self.multi_dense)(vector, self.quantization_config)
    }

    /// The flattened vectors, each quantization-preprocessed on its own.
    pub fn multi_dense_by_vector(&self, vector: &MultiDenseVectorInternal) -> DenseVector {
        let mut preprocessed = Vec::with_capacity(vector.flattened_vectors.len());
        for inner_vector in vector.multi_vectors() {
            preprocessed.extend_from_slice(&self.dense(inner_vector.to_vec()));
        }
        preprocessed
    }
}

fn preprocess_dense<TElement, TMetric>(
    vector: DenseVector,
    quantization_config: &QuantizationConfig,
) -> DenseVector
where
    TElement: PrimitiveVectorElement,
    TMetric: Metric<TElement>,
{
    let preprocessed = TMetric::preprocess(vector);
    let original = TElement::slice_from_float_cow(Cow::Owned(preprocessed));
    TElement::quantization_preprocess(quantization_config, TMetric::distance(), original)
        .into_owned()
}

fn preprocess_multi_dense<TElement, TMetric>(
    vector: MultiDenseVectorInternal,
    quantization_config: &QuantizationConfig,
) -> DenseVector
where
    TElement: PrimitiveVectorElement,
    TMetric: Metric<TElement>,
{
    let mut preprocessed = Vec::with_capacity(vector.flattened_vectors.len());
    for slice in vector.multi_vectors() {
        preprocessed.extend_from_slice(&TMetric::preprocess(slice.to_vec()));
    }
    let preprocessed = MultiDenseVectorInternal::new(preprocessed, vector.dim);
    let original = TElement::from_float_multivector(CowMultiVector::Owned(preprocessed)).to_owned();
    TElement::quantization_preprocess(
        quantization_config,
        TMetric::distance(),
        Cow::Owned(original.flattened_vectors),
    )
    .into_owned()
}
