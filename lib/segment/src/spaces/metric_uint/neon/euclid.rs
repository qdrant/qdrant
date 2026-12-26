use std::arch::aarch64::*;

#[target_feature(enable = "neon")]
#[allow(clippy::missing_safety_doc)]
pub unsafe fn neon_euclid_similarity_bytes(v1: &[u8], v2: &[u8]) -> f32 {
    if std::arch::is_aarch64_feature_detected!("dotprod") {
        return unsafe { neon_euclid_similarity_bytes_udot(v1, v2) };
    }
    unsafe { neon_euclid_similarity_bytes_baseline(v1, v2) }
}

/// ARMv8.2-A `udot` (`dotprod`) kernel for `uint8` squared Euclidean distance:
/// 64 bytes per iteration (`vabdq_u8` + `vdotq_u32` across four accumulators),
/// bit-equal to [`neon_euclid_similarity_bytes_baseline`].
///
/// # Safety
/// The CPU must support `neon` and `dotprod`.
#[target_feature(enable = "neon,dotprod")]
pub unsafe fn neon_euclid_similarity_bytes_udot(v1: &[u8], v2: &[u8]) -> f32 {
    debug_assert!(v1.len() == v2.len());
    let mut ptr1: *const u8 = v1.as_ptr();
    let mut ptr2: *const u8 = v2.as_ptr();

    unsafe {
        let mut acc0 = vdupq_n_u32(0);
        let mut acc1 = vdupq_n_u32(0);
        let mut acc2 = vdupq_n_u32(0);
        let mut acc3 = vdupq_n_u32(0);
        let mut rem = v1.len();

        while rem >= 64 {
            let d0 = vabdq_u8(vld1q_u8(ptr1), vld1q_u8(ptr2));
            let d1 = vabdq_u8(vld1q_u8(ptr1.add(16)), vld1q_u8(ptr2.add(16)));
            let d2 = vabdq_u8(vld1q_u8(ptr1.add(32)), vld1q_u8(ptr2.add(32)));
            let d3 = vabdq_u8(vld1q_u8(ptr1.add(48)), vld1q_u8(ptr2.add(48)));
            acc0 = vdotq_u32(acc0, d0, d0);
            acc1 = vdotq_u32(acc1, d1, d1);
            acc2 = vdotq_u32(acc2, d2, d2);
            acc3 = vdotq_u32(acc3, d3, d3);
            ptr1 = ptr1.add(64);
            ptr2 = ptr2.add(64);
            rem -= 64;
        }
        while rem >= 16 {
            let d0 = vabdq_u8(vld1q_u8(ptr1), vld1q_u8(ptr2));
            acc0 = vdotq_u32(acc0, d0, d0);
            ptr1 = ptr1.add(16);
            ptr2 = ptr2.add(16);
            rem -= 16;
        }

        let mut score = vaddvq_u32(vaddq_u32(vaddq_u32(acc0, acc1), vaddq_u32(acc2, acc3))) as f32;

        if rem != 0 {
            let mut remainder_score = 0;
            for _ in 0..rem {
                let a = i32::from(*ptr1);
                let b = i32::from(*ptr2);
                ptr1 = ptr1.add(1);
                ptr2 = ptr2.add(1);
                let diff = a - b;
                remainder_score += diff * diff;
            }
            score += remainder_score as f32;
        }

        -score
    }
}

#[target_feature(enable = "neon")]
unsafe fn neon_euclid_similarity_bytes_baseline(v1: &[u8], v2: &[u8]) -> f32 {
    debug_assert!(v1.len() == v2.len());
    let mut ptr1: *const u8 = v1.as_ptr();
    let mut ptr2: *const u8 = v2.as_ptr();

    unsafe {
        let mut mul1 = vdupq_n_u32(0);
        let mut mul2 = vdupq_n_u32(0);
        let len = v1.len();
        for _ in 0..len / 16 {
            let p1 = vld1q_u8(ptr1);
            let p2 = vld1q_u8(ptr2);
            ptr1 = ptr1.add(16);
            ptr2 = ptr2.add(16);

            let abs_diff = vabdq_u8(p1, p2);
            let abs_diff_low = vget_low_u8(abs_diff);
            let abs_diff_high = vget_high_u8(abs_diff);

            let mul_low = vmull_u8(abs_diff_low, abs_diff_low);
            let mul_high = vmull_u8(abs_diff_high, abs_diff_high);

            mul1 = vpadalq_u16(mul1, mul_low);
            mul2 = vpadalq_u16(mul2, mul_high);
        }
        let mut score = vaddvq_u32(vaddq_u32(mul1, mul2)) as f32;

        let remainder = len % 16;
        if remainder != 0 {
            let mut remainder_score = 0;
            for _ in 0..remainder {
                let v1 = i32::from(*ptr1);
                let v2 = i32::from(*ptr2);
                ptr1 = ptr1.add(1);
                ptr2 = ptr2.add(1);
                let diff = v1 - v2;
                remainder_score += diff * diff;
            }
            score += remainder_score as f32;
        }

        -score
    }
}

#[cfg(test)]
mod tests {
    use std::arch::is_aarch64_feature_detected;

    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::spaces::metric_uint::simple_euclid::euclid_similarity_bytes;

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

            let dot_simd = unsafe { neon_euclid_similarity_bytes(&v1, &v2) };
            let dot = euclid_similarity_bytes(&v1, &v2);
            assert_eq!(dot_simd, dot);
        } else {
            println!("neon test skipped");
        }
    }

    #[test]
    fn test_euclid_udot_matches_baseline_and_scalar() {
        if !is_aarch64_feature_detected!("dotprod") {
            println!("dotprod test skipped");
            return;
        }

        let mut rng = StdRng::seed_from_u64(42);
        for dim in [
            0, 1, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 79, 80, 96, 100, 127, 128, 129,
            255, 256, 384, 768, 1024, 1536, 4096,
        ] {
            let rand_a: Vec<u8> = (0..dim).map(|_| rng.random()).collect();
            let rand_b: Vec<u8> = (0..dim).map(|_| rng.random()).collect();
            let zeros = vec![0u8; dim];
            let max = vec![255u8; dim];

            for (label, a, b) in [
                ("random", &rand_a, &rand_b),
                ("identical", &rand_a, &rand_a),
                ("max_diff", &zeros, &max),
            ] {
                let baseline = unsafe { neon_euclid_similarity_bytes_baseline(a, b) };
                let udot = unsafe { neon_euclid_similarity_bytes_udot(a, b) };
                let dispatched = unsafe { neon_euclid_similarity_bytes(a, b) };
                let scalar = euclid_similarity_bytes(a, b);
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
                // Scalar negates in i32 (+0.0) while NEON negates in f32 (-0.0) when distance is 0.
                assert_eq!(
                    udot, scalar,
                    "{label} dim={dim}: udot={udot} vs scalar={scalar}"
                );
            }
        }
    }
}
