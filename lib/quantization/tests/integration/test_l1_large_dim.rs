#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use common::ambient;
    use quantization::encoded_storage::{TestEncodedStorage, TestEncodedStorageBuilder};
    use quantization::encoded_vectors::{DistanceType, EncodedVectors, VectorParameters};
    use quantization::encoded_vectors_u8::{
        self, EncodedQueryU8, EncodedVectorsU8, ScalarQuantizationMethod,
    };

    type Encoded = EncodedVectorsU8<TestEncodedStorage>;

    // 528 has a total difference above 2^16, while both SIMD lane accumulators are still
    // below it. 8320 overflows the 16-bit lane accumulators of all three kernels. 8330
    // exercises a dimension padded to the 16-byte alignment.
    const DIMS: [usize; 3] = [528, 8320, 8330];

    /// Two vectors at the extremes of the code range and a query at the upper extreme:
    /// every actual dimension has the largest possible code difference, 127.
    fn encode_l1(dim: usize) -> (Encoded, EncodedQueryU8, Vec<u8>, Vec<u8>) {
        let vector_data = vec![vec![0.0f32; dim], vec![1.0f32; dim]];
        let query = vec![1.0f32; dim];
        let vector_parameters = VectorParameters {
            dim,
            deprecated_count: None,
            distance_type: DistanceType::L1,
            invert: false,
        };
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
        let query_u8 = encoded.encode_query(&query);
        let first = encoded.get_quantized_vector(0).into_owned();
        let second = encoded.get_quantized_vector(1).into_owned();
        (encoded, query_u8, first, second)
    }

    fn check(
        score: fn(&Encoded, &EncodedQueryU8, &[u8]) -> f32,
        score_internal: fn(&Encoded, u32, u32) -> f32,
    ) {
        for dim in DIMS {
            let (encoded, query, first, second) = encode_l1(dim);

            let want = encoded.score_point_simple(&query, &first);
            assert!(
                (want - dim as f32).abs() < 1.0,
                "scalar reference is wrong for dim={dim}: {want}"
            );
            let got = score(&encoded, &query, &first);
            assert_eq!(got, want, "dim={dim}, score_bytes");

            let want_internal = encoded.score_point_simple_internal(0, 1);
            let got_internal = score_internal(&encoded, 0, 1);
            assert_eq!(
                got_internal, want_internal,
                "dim={dim}, score_internal"
            );

            let got_reversed = score(&encoded, &query, &second);
            let want_reversed = encoded.score_point_simple(&query, &second);
            assert_eq!(got_reversed, want_reversed, "dim={dim}, reversed query");
        }
    }

    #[test]
    fn test_l1_large_dim_dispatch_matches_simple() {
        let _scope = ambient::test_guard();
        for dim in DIMS {
            let (encoded, query, first, _) = encode_l1(dim);
            let want = encoded.score_point_simple(&query, &first);
            let got = encoded.score(&query, &first);
            assert_eq!(got, want, "dim={dim}, score");

            let want_internal = encoded.score_point_simple_internal(0, 1);
            let got_internal = encoded.score_internal(0, 1);
            assert_eq!(got_internal, want_internal, "dim={dim}, score_internal");
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_l1_large_dim_sse_matches_simple() {
        if !is_x86_feature_detected!("sse4.1") {
            println!("sse4.1 test skipped");
            return;
        }
        check(Encoded::score_point_sse, Encoded::score_point_sse_internal);
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_l1_large_dim_avx_matches_simple() {
        if !(is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma")) {
            println!("avx2 test skipped");
            return;
        }
        check(Encoded::score_point_avx, Encoded::score_point_avx_internal);
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_l1_large_dim_avx_vnni_matches_simple() {
        if !is_x86_feature_detected!("avxvnni") {
            println!("avxvnni test skipped");
            return;
        }
        check(
            Encoded::score_point_avx_vnni,
            Encoded::score_point_avx_vnni_internal,
        );
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_l1_large_dim_avx512_vnni_matches_simple() {
        if !(is_x86_feature_detected!("avx512vnni") && is_x86_feature_detected!("avx512bw")) {
            println!("avx512vnni test skipped");
            return;
        }
        check(
            Encoded::score_point_avx512_vnni,
            Encoded::score_point_avx512_vnni_internal,
        );
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    #[test]
    fn test_l1_large_dim_neon_matches_simple() {
        if !std::arch::is_aarch64_feature_detected!("neon") {
            println!("neon test skipped");
            return;
        }
        check(Encoded::score_point_neon, Encoded::score_point_neon_internal);
    }
}
