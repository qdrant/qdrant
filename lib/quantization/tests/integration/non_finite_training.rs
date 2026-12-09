//! Training on vectors with NaN, infinite or very large values must still write metadata that
//! loads back. The metadata is JSON, which stores a non-finite float as `null` and then fails to
//! read it, so one such vector used to make every rebuild of the quantization fail.

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::AtomicBool;

    use quantization::encoded_storage::{TestEncodedStorage, TestEncodedStorageBuilder};
    use quantization::encoded_vectors::{DistanceType, VectorParameters};
    use quantization::encoded_vectors_binary::{self, EncodedVectorsBin, Encoding, QueryEncoding};
    use quantization::encoded_vectors_pq::{self, EncodedVectorsPQ};
    use quantization::encoded_vectors_u8::{self, EncodedVectorsU8, ScalarQuantizationMethod};
    use tempfile::Builder;

    const DIM: usize = 8;

    /// Two vector counts: below and above the PQ centroid count (256), and below and above the
    /// minimum for a scalar quantile (127).
    const COUNTS: [usize; 2] = [2, 300];

    const DISTANCES: [DistanceType; 4] = [
        DistanceType::Cosine,
        DistanceType::Dot,
        DistanceType::L1,
        DistanceType::L2,
    ];

    fn normal_vectors(count: usize) -> Vec<Vec<f32>> {
        (0..count)
            .map(|i| {
                (0..DIM)
                    .map(|j| ((i * DIM + j) % 7) as f32 / 7.0 - 0.5)
                    .collect()
            })
            .collect()
    }

    /// Data sets with values that break training if they are not handled.
    fn poisoned_data(count: usize) -> Vec<(&'static str, Vec<Vec<f32>>)> {
        let with_first = |name, values: &[f32]| {
            let mut vectors = normal_vectors(count);
            vectors[0][..values.len()].copy_from_slice(values);
            (name, vectors)
        };
        let mut far_apart = normal_vectors(count);
        far_apart[0][0] = 3e38;
        far_apart[1][0] = -3e38;
        vec![
            with_first("one NaN", &[f32::NAN]),
            with_first("one +inf", &[f32::INFINITY]),
            with_first("one -inf", &[f32::NEG_INFINITY]),
            with_first("NaN vector", &[f32::NAN; DIM]),
            // alpha * alpha overflows in scalar quantization
            with_first("one 3e21", &[3e21]),
            // max - min overflows in scalar quantization
            with_first("3e38 and -3e38 in one vector", &[3e38, -3e38]),
            // stddev overflows in binary quantization stats when there are few vectors
            ("3e38 and -3e38 in two vectors", far_apart),
            ("only NaN", vec![vec![f32::NAN; DIM]; count]),
        ]
    }

    fn vector_parameters(distance_type: DistanceType) -> VectorParameters {
        VectorParameters {
            dim: DIM,
            deprecated_count: None,
            distance_type,
            invert: false,
        }
    }

    fn for_each_case(mut test: impl FnMut(&str, &[Vec<f32>], DistanceType, &Path)) {
        for count in COUNTS {
            for (name, vectors) in poisoned_data(count) {
                for distance in DISTANCES {
                    let dir = Builder::new().prefix("non_finite").tempdir().unwrap();
                    let case = format!("{name}, {count} vectors, {distance:?}");
                    test(&case, &vectors, distance, dir.path());
                }
            }
        }
    }

    #[test]
    fn scalar_metadata_loads_back() {
        for_each_case(|case, vectors, distance, dir| {
            for quantile in [None, Some(0.99)] {
                let data_path = dir.join("data.bin");
                let meta_path = dir.join("meta.json");
                let vector_parameters = vector_parameters(distance);
                let size = encoded_vectors_u8::get_quantized_vector_size(&vector_parameters);
                EncodedVectorsU8::encode(
                    vectors.iter(),
                    std::iter::repeat_n(true, vectors.len()),
                    TestEncodedStorageBuilder::new(Some(&data_path), size),
                    &vector_parameters,
                    quantile,
                    ScalarQuantizationMethod::Int8,
                    Some(&meta_path),
                    &AtomicBool::new(false),
                )
                .unwrap_or_else(|err| panic!("{case}, quantile {quantile:?}: encode: {err}"));
                EncodedVectorsU8::<TestEncodedStorage>::load(
                    &common::universal_io::MmapFs,
                    TestEncodedStorage::from_file(&data_path, size).unwrap(),
                    &meta_path,
                )
                .unwrap_or_else(|err| panic!("{case}, quantile {quantile:?}: load: {err}"));
            }
        });
    }

    #[test]
    fn product_metadata_loads_back() {
        for_each_case(|case, vectors, distance, dir| {
            let chunk_size = 2;
            let data_path = dir.join("data.bin");
            let meta_path = dir.join("meta.json");
            let vector_parameters = vector_parameters(distance);
            let size =
                encoded_vectors_pq::get_quantized_vector_size(&vector_parameters, chunk_size);
            EncodedVectorsPQ::encode(
                vectors.iter(),
                std::iter::repeat_n(true, vectors.len()),
                TestEncodedStorageBuilder::new(Some(&data_path), size),
                &vector_parameters,
                chunk_size,
                1,
                Some(&meta_path),
                &AtomicBool::new(false),
            )
            .unwrap_or_else(|err| panic!("{case}: encode: {err}"));
            EncodedVectorsPQ::<TestEncodedStorage>::load(
                &common::universal_io::MmapFs,
                TestEncodedStorage::from_file(&data_path, size).unwrap(),
                &meta_path,
            )
            .unwrap_or_else(|err| panic!("{case}: load: {err}"));
        });
    }

    #[test]
    fn binary_metadata_loads_back() {
        let encodings = [
            (Encoding::TwoBits, QueryEncoding::SameAsStorage),
            (Encoding::OneAndHalfBits, QueryEncoding::SameAsStorage),
            (Encoding::OneBit, QueryEncoding::Scalar8bits),
        ];
        for_each_case(|case, vectors, distance, dir| {
            for (encoding, query_encoding) in encodings {
                let data_path = dir.join("data.bin");
                let meta_path = dir.join("meta.json");
                let size = encoded_vectors_binary::get_quantized_vector_size_from_params::<u8>(
                    DIM, encoding,
                );
                EncodedVectorsBin::<u8, _>::encode(
                    vectors.iter(),
                    std::iter::repeat_n(true, vectors.len()),
                    TestEncodedStorageBuilder::new(Some(&data_path), size),
                    &vector_parameters(distance),
                    encoding,
                    query_encoding,
                    Some(&meta_path),
                    &AtomicBool::new(false),
                )
                .unwrap_or_else(|err| panic!("{case}, {encoding:?}: encode: {err}"));
                EncodedVectorsBin::<u8, TestEncodedStorage>::load(
                    &common::universal_io::MmapFs,
                    TestEncodedStorage::from_file(&data_path, size).unwrap(),
                    &meta_path,
                )
                .unwrap_or_else(|err| panic!("{case}, {encoding:?}: load: {err}"));
            }
        });
    }
}
