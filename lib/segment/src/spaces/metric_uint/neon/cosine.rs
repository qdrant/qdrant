use std::arch::aarch64::*;

#[target_feature(enable = "neon")]
#[allow(clippy::missing_safety_doc)]
pub unsafe fn neon_cosine_similarity_bytes(v1: &[u8], v2: &[u8]) -> f32 {
    if std::arch::is_aarch64_feature_detected!("dotprod") {
        return unsafe { neon_cosine_similarity_bytes_udot(v1, v2) };
    }
    unsafe { neon_cosine_similarity_bytes_baseline(v1, v2) }
}

/// ARMv8.2-A `udot` (`dotprod`) kernel for `uint8` cosine similarity: 32 bytes
/// per iteration across paired dot/norm accumulators, bit-equal to
/// [`neon_cosine_similarity_bytes_baseline`].
///
/// # Safety
/// The CPU must support `neon` and `dotprod`.
#[target_feature(enable = "neon,dotprod")]
pub unsafe fn neon_cosine_similarity_bytes_udot(v1: &[u8], v2: &[u8]) -> f32 {
    debug_assert!(v1.len() == v2.len());
    let mut ptr1: *const u8 = v1.as_ptr();
    let mut ptr2: *const u8 = v2.as_ptr();

    unsafe {
        let mut dot0 = vdupq_n_u32(0);
        let mut dot1 = vdupq_n_u32(0);
        let mut norm1_0 = vdupq_n_u32(0);
        let mut norm1_1 = vdupq_n_u32(0);
        let mut norm2_0 = vdupq_n_u32(0);
        let mut norm2_1 = vdupq_n_u32(0);
        let mut rem = v1.len();

        while rem >= 32 {
            let a0 = vld1q_u8(ptr1);
            let b0 = vld1q_u8(ptr2);
            let a1 = vld1q_u8(ptr1.add(16));
            let b1 = vld1q_u8(ptr2.add(16));
            dot0 = vdotq_u32(dot0, a0, b0);
            norm1_0 = vdotq_u32(norm1_0, a0, a0);
            norm2_0 = vdotq_u32(norm2_0, b0, b0);
            dot1 = vdotq_u32(dot1, a1, b1);
            norm1_1 = vdotq_u32(norm1_1, a1, a1);
            norm2_1 = vdotq_u32(norm2_1, b1, b1);
            ptr1 = ptr1.add(32);
            ptr2 = ptr2.add(32);
            rem -= 32;
        }
        if rem >= 16 {
            let a0 = vld1q_u8(ptr1);
            let b0 = vld1q_u8(ptr2);
            dot0 = vdotq_u32(dot0, a0, b0);
            norm1_0 = vdotq_u32(norm1_0, a0, a0);
            norm2_0 = vdotq_u32(norm2_0, b0, b0);
            ptr1 = ptr1.add(16);
            ptr2 = ptr2.add(16);
            rem -= 16;
        }

        let mut dot_product = vaddvq_u32(vaddq_u32(dot0, dot1)) as f32;
        let mut norm1 = vaddvq_u32(vaddq_u32(norm1_0, norm1_1)) as f32;
        let mut norm2 = vaddvq_u32(vaddq_u32(norm2_0, norm2_1)) as f32;

        if rem != 0 {
            let mut remainder_dot_product = 0;
            let mut remainder_norm1 = 0;
            let mut remainder_norm2 = 0;
            for _ in 0..rem {
                let a = i32::from(*ptr1);
                let b = i32::from(*ptr2);
                ptr1 = ptr1.add(1);
                ptr2 = ptr2.add(1);
                remainder_dot_product += a * b;
                remainder_norm1 += a * a;
                remainder_norm2 += b * b;
            }
            dot_product += remainder_dot_product as f32;
            norm1 += remainder_norm1 as f32;
            norm2 += remainder_norm2 as f32;
        }

        let denominator = norm1 * norm2;
        if denominator == 0.0 {
            return 0.0;
        }

        dot_product / denominator.sqrt()
    }
}

#[target_feature(enable = "neon")]
unsafe fn neon_cosine_similarity_bytes_baseline(v1: &[u8], v2: &[u8]) -> f32 {
    debug_assert!(v1.len() == v2.len());
    let mut ptr1: *const u8 = v1.as_ptr();
    let mut ptr2: *const u8 = v2.as_ptr();

    unsafe {
        let mut mul1 = vdupq_n_u32(0);
        let mut mul2 = vdupq_n_u32(0);
        let mut norm11 = vdupq_n_u32(0);
        let mut norm12 = vdupq_n_u32(0);
        let mut norm21 = vdupq_n_u32(0);
        let mut norm22 = vdupq_n_u32(0);
        let len = v1.len();
        for _ in 0..len / 16 {
            let p1 = vld1q_u8(ptr1);
            let p2 = vld1q_u8(ptr2);
            ptr1 = ptr1.add(16);
            ptr2 = ptr2.add(16);

            let p1_low = vget_low_u8(p1);
            let p1_high = vget_high_u8(p1);
            let p2_low = vget_low_u8(p2);
            let p2_high = vget_high_u8(p2);

            let mul_low = vmull_u8(p1_low, p2_low);
            let mul_high = vmull_u8(p1_high, p2_high);
            mul1 = vpadalq_u16(mul1, mul_low);
            mul2 = vpadalq_u16(mul2, mul_high);

            let mul_low = vmull_u8(p1_low, p1_low);
            let mul_high = vmull_u8(p1_high, p1_high);
            norm11 = vpadalq_u16(norm11, mul_low);
            norm12 = vpadalq_u16(norm12, mul_high);

            let mul_low = vmull_u8(p2_low, p2_low);
            let mul_high = vmull_u8(p2_high, p2_high);
            norm21 = vpadalq_u16(norm21, mul_low);
            norm22 = vpadalq_u16(norm22, mul_high);
        }
        let mut dot_product = vaddvq_u32(vaddq_u32(mul1, mul2)) as f32;
        let mut norm1 = vaddvq_u32(vaddq_u32(norm11, norm12)) as f32;
        let mut norm2 = vaddvq_u32(vaddq_u32(norm21, norm22)) as f32;

        let remainder = len % 16;
        if remainder != 0 {
            let mut remainder_dot_product = 0;
            let mut remainder_norm1 = 0;
            let mut remainder_norm2 = 0;
            for _ in 0..remainder {
                let v1 = *ptr1;
                let v2 = *ptr2;
                ptr1 = ptr1.add(1);
                ptr2 = ptr2.add(1);
                remainder_dot_product += i32::from(v1) * i32::from(v2);
                remainder_norm1 += i32::from(v1) * i32::from(v1);
                remainder_norm2 += i32::from(v2) * i32::from(v2);
            }
            dot_product += remainder_dot_product as f32;
            norm1 += remainder_norm1 as f32;
            norm2 += remainder_norm2 as f32;
        }

        let denominator = norm1 * norm2;
        if denominator == 0.0 {
            return 0.0;
        }

        dot_product / denominator.sqrt()
    }
}

#[cfg(test)]
mod tests {
    use std::arch::is_aarch64_feature_detected;

    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::spaces::metric_uint::simple_cosine::cosine_similarity_bytes;

    #[test]
    fn test_spaces_neon() {
        if is_aarch64_feature_detected!("neon") {
            let v1: Vec<u8> = vec![
                255, 255, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 255, 255,
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 255, 255, 0, 1, 2, 3,
                4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 255, 255, 0, 1, 2, 3, 4, 5, 6, 7,
                8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 255, 255, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                11, 12, 13, 14, 15, 16, 17,
            ];
            let v2: Vec<u8> = vec![
                255, 255, 0, 254, 253, 252, 251, 250, 249, 248, 247, 246, 245, 244, 243, 242, 241,
                240, 239, 238, 255, 255, 255, 254, 253, 252, 251, 250, 249, 248, 247, 246, 245,
                244, 243, 242, 241, 240, 239, 238, 255, 255, 255, 254, 253, 252, 251, 250, 249,
                248, 247, 246, 245, 244, 243, 242, 241, 240, 239, 238, 255, 255, 255, 254, 253,
                252, 251, 250, 249, 248, 247, 246, 245, 244, 243, 242, 241, 240, 239, 238, 255,
                255, 255, 254, 253, 252, 251, 250, 249, 248, 247, 246, 245, 244, 243, 242, 241,
                240, 239, 238,
            ];

            let dot_simd = unsafe { neon_cosine_similarity_bytes(&v1, &v2) };
            let dot = cosine_similarity_bytes(&v1, &v2);
            assert_eq!(dot_simd, dot);
        } else {
            println!("neon test skipped");
        }
    }

    #[test]
    fn test_zero_neon() {
        if is_aarch64_feature_detected!("neon") {
            let v1: Vec<u8> = vec![0, 0, 0, 0, 0, 0, 0, 0];
            let v2: Vec<u8> = vec![255, 255, 0, 254, 253, 252, 251, 250];

            let dot_simd = unsafe { neon_cosine_similarity_bytes(&v1, &v2) };
            assert_eq!(dot_simd, 0.0);

            let dot_simd = unsafe { neon_cosine_similarity_bytes(&v2, &v1) };
            assert_eq!(dot_simd, 0.0);

            let dot_simd = unsafe { neon_cosine_similarity_bytes(&v1, &v1) };
            assert_eq!(dot_simd, 0.0);
        } else {
            println!("neon test skipped");
        }
    }

    #[test]
    fn test_cosine_udot_matches_baseline_and_scalar() {
        if !is_aarch64_feature_detected!("dotprod") {
            println!("dotprod test skipped");
            return;
        }

        let mut rng = StdRng::seed_from_u64(42);
        for dim in [
            0, 1, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 100, 128, 255, 256, 384, 768,
            1024, 1536, 4096,
        ] {
            let rand_a: Vec<u8> = (0..dim).map(|_| rng.random()).collect();
            let rand_b: Vec<u8> = (0..dim).map(|_| rng.random()).collect();
            let zeros = vec![0u8; dim];
            let max = vec![255u8; dim];

            for (label, a, b) in [
                ("random", &rand_a, &rand_b),
                ("zero_left", &zeros, &max),
                ("zero_right", &max, &zeros),
                ("zero_both", &zeros, &zeros),
                ("max", &max, &max),
            ] {
                let baseline = unsafe { neon_cosine_similarity_bytes_baseline(a, b) };
                let udot = unsafe { neon_cosine_similarity_bytes_udot(a, b) };
                let dispatched = unsafe { neon_cosine_similarity_bytes(a, b) };
                let scalar = cosine_similarity_bytes(a, b);
                assert_eq!(
                    udot.to_bits(),
                    baseline.to_bits(),
                    "{label} dim={dim}: udot={udot} vs baseline={baseline}"
                );
                assert_eq!(
                    dispatched.to_bits(),
                    baseline.to_bits(),
                    "{label} dim={dim}: dispatched={dispatched} vs baseline={baseline}"
                );
                assert_eq!(
                    udot.to_bits(),
                    scalar.to_bits(),
                    "{label} dim={dim}: udot={udot} vs scalar={scalar}"
                );
            }
        }
    }
}
