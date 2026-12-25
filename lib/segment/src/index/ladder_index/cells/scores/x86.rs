use std::arch::x86_64::*;

use super::super::codes::DIR_CELLS;
use super::{LINE, Weights};

/// The sums of the products of the levels of every code of `bytes` bytes with the weights.
///
/// The levels are within 63 and the weights within 127, so the sums of four products fit 16 bits.
#[target_feature(enable = "avx2")]
pub(super) fn avx2(
    codes: &[u8],
    bytes: usize,
    lines: &[Weights],
    levels: &[u8; DIR_CELLS],
    mut each: impl FnMut(i32),
) {
    let load = |bytes: &[u8; LINE]| {
        // SAFETY: 32 bytes.
        unsafe { _mm256_loadu_si256(bytes.as_ptr().cast()) }
    };
    let table = load(&std::array::from_fn(|i| levels[i % DIR_CELLS]));
    let (field, ones) = (_mm256_set1_epi8(3), _mm256_set1_epi16(1));
    let products = |fields: __m256i, weights: &[i8; LINE]| {
        let levels = _mm256_shuffle_epi8(table, _mm256_and_si256(fields, field));
        _mm256_maddubs_epi16(levels, load(bytemuck::cast_ref(weights)))
    };
    for code in codes.chunks_exact(bytes) {
        let mut acc = _mm256_setzero_si256();
        for (line, [first, second, third, fourth]) in code.chunks(LINE).zip(lines) {
            let mut padded = [0u8; LINE];
            let line = load(<&[u8; LINE]>::try_from(line).unwrap_or_else(|_| {
                padded[..line.len()].copy_from_slice(line);
                &padded
            }));
            let low = _mm256_add_epi16(
                products(line, first),
                products(_mm256_srli_epi16::<2>(line), second),
            );
            let high = _mm256_add_epi16(
                products(_mm256_srli_epi16::<4>(line), third),
                products(_mm256_srli_epi16::<6>(line), fourth),
            );
            let sums =
                _mm256_add_epi32(_mm256_madd_epi16(low, ones), _mm256_madd_epi16(high, ones));
            acc = _mm256_add_epi32(acc, sums);
        }
        let half = _mm_add_epi32(
            _mm256_castsi256_si128(acc),
            _mm256_extracti128_si256::<1>(acc),
        );
        let pair = _mm_add_epi32(half, _mm_unpackhi_epi64(half, half));
        let sum = _mm_add_epi32(pair, _mm_shuffle_epi32::<1>(pair));
        each(_mm_cvtsi128_si32(sum));
    }
}
