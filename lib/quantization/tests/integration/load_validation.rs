#[cfg(test)]
mod tests {
    use std::panic::AssertUnwindSafe;
    use std::sync::atomic::AtomicBool;

    use common::ambient;
    use common::typelevel::True;
    use quantization::encoded_storage::{TestEncodedStorage, TestEncodedStorageBuilder};
    use quantization::encoded_vectors::{DistanceType, EncodedVectors, VectorParameters};
    use quantization::encoded_vectors_binary::{EncodedVectorsBin, Encoding, QueryEncoding};
    use quantization::encoded_vectors_u8::{EncodedVectorsU8, ScalarQuantizationMethod};
    use quantization::{encoded_vectors_binary, encoded_vectors_u8};
    use tempfile::Builder;

    /// Scoring checks that each encoded vector is at least as large as the metadata expects.
    /// `load` performs a stricter, exact-size check for storage-derived vectors once at load time.
    /// This verifies that a storage whose vector stride does not exactly match the metadata is
    /// rejected at load time instead of reaching the hot path and reading out of bounds.
    #[test]
    fn load_requires_storage_vector_size_to_match_metadata() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();

        let vectors_count = 4;
        let vector_dim = 256;
        let vector_parameters = VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        };
        let vector_data: Vec<Vec<f32>> = (0..vectors_count)
            .map(|i| vec![i as f32; vector_dim])
            .collect();

        let data_path = dir.path().join("data.bin");
        let meta_path = dir.path().join("meta.json");
        let quantized_vector_size =
            encoded_vectors_u8::get_quantized_vector_size(&vector_parameters);
        EncodedVectorsU8::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vectors_count),
            TestEncodedStorageBuilder::new(Some(data_path.as_path()), quantized_vector_size),
            &vector_parameters,
            None,
            ScalarQuantizationMethod::Int8,
            Some(meta_path.as_path()),
            &AtomicBool::new(false),
        )
        .unwrap();

        let try_load = |stride: usize| {
            EncodedVectorsU8::<TestEncodedStorage>::load(
                &common::universal_io::MmapFs,
                TestEncodedStorage::from_file(data_path.as_path(), stride).unwrap(),
                meta_path.as_path(),
            )
        };

        // Loading with the exact stride succeeds.
        try_load(quantized_vector_size).unwrap();

        // Loading with a stride that does not exactly match the metadata must be rejected,
        // whether it is smaller or larger than expected. Both strides still divide the data
        // file, so they pass the storage's own divisibility check and only our load-time
        // consistency check catches the mismatch.
        for stride in [quantized_vector_size / 2, quantized_vector_size * 2] {
            match try_load(stride) {
                Ok(_) => panic!(
                    "loading a storage with vector stride {stride} should fail, \
                     metadata expects {quantized_vector_size}"
                ),
                Err(err) => assert!(
                    matches!(&err, common::universal_io::UniversalIoError::Io(e) if e.kind() == std::io::ErrorKind::InvalidData),
                    "unexpected error: {err:?}",
                ),
            }
        }
    }

    /// Regression test for BBP-827 (vulnerability 1): heap out-of-bounds read via crafted
    /// quantization metadata in a malicious snapshot.
    ///
    /// A snapshot's `quantized.meta.json` is attacker-controlled. The scalar-quantization SIMD
    /// scoring functions use `metadata.actual_dim` as the iteration count for raw pointer
    /// arithmetic over each stored vector (e.g. `impl_score_dot(q_ptr, v_ptr, actual_dim)`). If
    /// `actual_dim` is inflated far beyond the real vector size, every score reads heap memory
    /// past the end of the (small) stored vector — leaking adjacent heap data into scores, or
    /// crashing outright for large enough values.
    ///
    /// This crafts that malicious snapshot: a storage honestly encoded for dimension 128 whose
    /// `quantized.meta.json` is then patched to claim a far larger `actual_dim`, exactly as an
    /// attacker would inside the snapshot archive. It asserts that `load` rejects the inconsistent
    /// storage, so search queries can never reach the out-of-bounds read.
    #[test]
    fn bbp_827_load_rejects_inflated_actual_dim() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();

        let vectors_count = 4;
        let vector_dim = 128;
        let vector_parameters = VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Cosine,
            invert: false,
        };
        let vector_data: Vec<Vec<f32>> = (0..vectors_count)
            .map(|i| vec![i as f32; vector_dim])
            .collect();

        let data_path = dir.path().join("data.bin");
        let meta_path = dir.path().join("quantized.meta.json");
        let quantized_vector_size =
            encoded_vectors_u8::get_quantized_vector_size(&vector_parameters);
        EncodedVectorsU8::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vectors_count),
            TestEncodedStorageBuilder::new(Some(data_path.as_path()), quantized_vector_size),
            &vector_parameters,
            None,
            ScalarQuantizationMethod::Int8,
            Some(meta_path.as_path()),
            &AtomicBool::new(false),
        )
        .unwrap();

        let load = || {
            EncodedVectorsU8::<TestEncodedStorage>::load(
                &common::universal_io::MmapFs,
                TestEncodedStorage::from_file(data_path.as_path(), quantized_vector_size).unwrap(),
                meta_path.as_path(),
            )
        };

        // The honest snapshot loads fine.
        load().unwrap();

        // Sanity check: the encoded metadata records the real dimension under `actual_dim`. This
        // guards against the field being renamed, which would silently make the patch below (and
        // thus this regression test) a no-op.
        let original = fs_err::read_to_string(&meta_path).unwrap();
        let metadata: serde_json::Value = serde_json::from_str(&original).unwrap();
        assert_eq!(metadata["actual_dim"].as_u64(), Some(vector_dim as u64));

        let patch_actual_dim = |actual_dim: u64| {
            let contents = fs_err::read_to_string(&meta_path).unwrap();
            let mut metadata: serde_json::Value = serde_json::from_str(&contents).unwrap();
            metadata["actual_dim"] = serde_json::Value::from(actual_dim);
            fs_err::write(&meta_path, serde_json::to_string(&metadata).unwrap()).unwrap();
        };

        // Each stored vector is only `quantized_vector_size` bytes, but the patched metadata
        // claims `actual_dim` per vector — so scoring would iterate `actual_dim` times over that
        // small buffer, reading well past its allocation. `8192` is the report's score-inflation
        // value; `10_000_000` is its crash value. Both must be rejected at load time.
        for inflated_actual_dim in [8192, 10_000_000] {
            patch_actual_dim(inflated_actual_dim);
            match load() {
                Ok(_) => panic!(
                    "malicious snapshot with actual_dim={inflated_actual_dim} was accepted — \
                     heap OOB read is reachable (BBP-827 regression)"
                ),
                Err(err) => assert!(
                    matches!(&err, common::universal_io::UniversalIoError::Io(e) if e.kind() == std::io::ErrorKind::InvalidData),
                    "unexpected error: {err:?}",
                ),
            }
        }
    }

    /// Load-time validation only inspects the first record, so scoring must not trust the length
    /// of the record it is given. A short record must panic instead of being read out of bounds.
    #[test]
    fn score_bytes_rejects_short_record() {
        let _scope = ambient::test_guard();

        let vector_dim = 128;
        let vector_parameters = VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        };
        let vector_data: Vec<Vec<f32>> = (0..2).map(|i| vec![i as f32; vector_dim]).collect();

        let quantized_vector_size =
            encoded_vectors_u8::get_quantized_vector_size(&vector_parameters);
        let encoded = EncodedVectorsU8::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vector_data.len()),
            TestEncodedStorageBuilder::new(None, quantized_vector_size),
            &vector_parameters,
            None,
            ScalarQuantizationMethod::Int8,
            None,
            &AtomicBool::new(false),
        )
        .unwrap();

        let query = encoded.encode_query(&vec![0.5; vector_dim]);
        let record = encoded.get_quantized_vector(1).to_vec();
        assert_eq!(record.len(), quantized_vector_size);

        // The full record scores fine.
        encoded.score_bytes(True, &query, &record);

        for len in [0, 1, quantized_vector_size - 1] {
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                encoded.score_bytes(True, &query, &record[..len])
            }));
            assert!(
                result.is_err(),
                "scoring a {len} byte record must panic, expected {quantized_vector_size} bytes",
            );
        }
    }

    /// Scoring reads `actual_dim` elements of the encoded query, which only holds the padded
    /// query dimension. Metadata whose dimension is smaller than its `actual_dim` must be
    /// rejected at load time, even if the storage matches `actual_dim`.
    #[test]
    fn load_rejects_actual_dim_not_matching_dim() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();

        let vectors_count = 4;
        let vector_dim = 128;
        let vector_parameters = VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        };
        let vector_data: Vec<Vec<f32>> = (0..vectors_count)
            .map(|i| vec![i as f32; vector_dim])
            .collect();

        let data_path = dir.path().join("data.bin");
        let meta_path = dir.path().join("quantized.meta.json");
        let quantized_vector_size =
            encoded_vectors_u8::get_quantized_vector_size(&vector_parameters);
        EncodedVectorsU8::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vectors_count),
            TestEncodedStorageBuilder::new(Some(data_path.as_path()), quantized_vector_size),
            &vector_parameters,
            None,
            ScalarQuantizationMethod::Int8,
            Some(meta_path.as_path()),
            &AtomicBool::new(false),
        )
        .unwrap();

        let load = || {
            EncodedVectorsU8::<TestEncodedStorage>::load(
                &common::universal_io::MmapFs,
                TestEncodedStorage::from_file(data_path.as_path(), quantized_vector_size).unwrap(),
                meta_path.as_path(),
            )
        };
        load().unwrap();

        // Shrink the dimension only, so `actual_dim` and the storage still match.
        let contents = fs_err::read_to_string(&meta_path).unwrap();
        let mut metadata: serde_json::Value = serde_json::from_str(&contents).unwrap();
        assert_eq!(metadata["actual_dim"].as_u64(), Some(vector_dim as u64));
        metadata["vector_parameters"]["dim"] = serde_json::Value::from(vector_dim / 2);
        fs_err::write(&meta_path, serde_json::to_string(&metadata).unwrap()).unwrap();

        match load() {
            Ok(_) => panic!("metadata with dimension smaller than its actual dim was accepted"),
            Err(err) => assert!(
                matches!(&err, common::universal_io::UniversalIoError::Io(e) if e.kind() == std::io::ErrorKind::InvalidData),
                "unexpected error: {err:?}",
            ),
        }
    }

    /// Scoring reads `actual_dim` elements of the encoded query, so encoding a query with a
    /// dimension other than the one the vectors were encoded with must panic.
    #[test]
    #[should_panic(expected = "query dimension does not match the scalar quantized vectors")]
    fn scalar_encode_query_rejects_wrong_dimension() {
        let vector_dim = 128;
        let vector_parameters = VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        };
        let vector_data: Vec<Vec<f32>> = (0..2).map(|i| vec![i as f32; vector_dim]).collect();

        let encoded = EncodedVectorsU8::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vector_data.len()),
            TestEncodedStorageBuilder::new(
                None,
                encoded_vectors_u8::get_quantized_vector_size(&vector_parameters),
            ),
            &vector_parameters,
            None,
            ScalarQuantizationMethod::Int8,
            None,
            &AtomicBool::new(false),
        )
        .unwrap();

        encoded.encode_query(&vec![0.5; vector_dim / 2]);
    }

    /// Binary scoring reads the encoded query as far as a stored vector reaches, so encoding a
    /// query with a dimension other than the one the vectors were encoded with must panic, in
    /// release builds too.
    #[test]
    #[should_panic(expected = "query dimension does not match the binary quantized vectors")]
    fn binary_encode_query_rejects_wrong_dimension() {
        let vector_dim = 128;
        let vector_parameters = VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        };
        let vector_data: Vec<Vec<f32>> = (0..2).map(|i| vec![i as f32; vector_dim]).collect();

        let encoded = EncodedVectorsBin::<u128, _>::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vector_data.len()),
            TestEncodedStorageBuilder::new(
                None,
                encoded_vectors_binary::get_quantized_vector_size_from_params::<u128>(
                    vector_dim,
                    Encoding::OneBit,
                ),
            ),
            &vector_parameters,
            Encoding::OneBit,
            QueryEncoding::SameAsStorage,
            None,
            &AtomicBool::new(false),
        )
        .unwrap();

        encoded.encode_query(&vec![0.5; vector_dim / 2]);
    }
}
