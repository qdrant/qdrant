use std::arch::x86_64::*;

use super::{BLOCK, Block, ByteRows, Line, Rows, Scores};

/// The scores of the rows `ra` of `a` for a block. All rows have as many lines as those of `a`.
#[target_feature(enable = "avx512f,avx512bw,avx512dq,avx512vl,avx512vnni")]
pub(super) fn vnni(a: &ByteRows, ra: Rows, block: &Block, out: &mut [Scores]) {
    assert!(block.rows.iter().all(|row| row.len() == a.lines));
    let flip = _mm512_set1_epi8(i8::MIN);
    // SAFETY: arrays of eight values.
    let (scale, sum) = unsafe {
        (
            _mm256_loadu_ps(block.scale.as_ptr()),
            _mm256_loadu_si256(block.sum.as_ptr().cast()),
        )
    };
    let excess = _mm256_slli_epi32::<7>(sum);
    for (i, out) in out.iter_mut().enumerate() {
        let r = ra.at(i);
        let mut acc = [_mm512_setzero_si512(); BLOCK];
        for (l, q) in a.row(r).iter().enumerate() {
            // SAFETY: a `Line` is 64 aligned bytes, and the rows of the block have `a.lines` lines.
            unsafe {
                let q = _mm512_xor_si512(_mm512_load_si512(q.0.as_ptr().cast()), flip);
                for (acc, row) in acc.iter_mut().zip(&block.rows) {
                    let line = row.get_unchecked(l).0.as_ptr().cast();
                    *acc = _mm512_dpbusd_epi32(*acc, q, _mm512_load_si512(line));
                }
            }
        }
        let sums = _mm256_sub_epi32(sum_each(acc), excess);
        let scale = _mm256_mul_ps(_mm256_set1_ps(a.stats[r].scale), scale);
        // SAFETY: eight values.
        unsafe {
            _mm256_storeu_ps(
                out.as_mut_ptr(),
                _mm256_mul_ps(_mm256_cvtepi32_ps(sums), scale),
            );
        }
    }
}

/// The horizontal sums of eight registers in one of eight values.
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512dq,avx512vl")]
fn sum_each(acc: [__m512i; BLOCK]) -> __m256i {
    let pair = |x: __m512i, y: __m512i| {
        _mm512_add_epi32(_mm512_unpacklo_epi32(x, y), _mm512_unpackhi_epi32(x, y))
    };
    let four = |x: __m512i, y: __m512i| {
        _mm512_add_epi32(_mm512_unpacklo_epi64(x, y), _mm512_unpackhi_epi64(x, y))
    };
    let low = four(pair(acc[0], acc[1]), pair(acc[2], acc[3]));
    let high = four(pair(acc[4], acc[5]), pair(acc[6], acc[7]));
    let half = _mm512_add_epi32(
        _mm512_shuffle_i32x4::<0b10_00_10_00>(low, high),
        _mm512_shuffle_i32x4::<0b11_01_11_01>(low, high),
    );
    let (x, y) = (
        _mm512_castsi512_si256(half),
        _mm512_extracti64x4_epi64::<1>(half),
    );
    _mm256_add_epi32(
        _mm256_permute2x128_si256::<0x20>(x, y),
        _mm256_permute2x128_si256::<0x31>(x, y),
    )
}

/// `a . b` for every row as `|a| . (b with the sign of a)`: the bytes are within 127, so two
/// products fit 16 bits.
#[target_feature(enable = "avx2")]
pub(super) fn avx2(a: &[Line], rows: &[&[Line]], sums: &mut [i32; BLOCK]) {
    let ones = _mm256_set1_epi16(1);
    for (sum, row) in sums.iter_mut().zip(rows) {
        let mut acc = [_mm256_setzero_si256(); 2];
        for (q, d) in a.iter().zip(*row) {
            for (k, acc) in acc.iter_mut().enumerate() {
                // SAFETY: 32 aligned bytes at `32 k` of a line of 64.
                let (x, y) = unsafe {
                    (
                        _mm256_load_si256(q.0.as_ptr().add(32 * k).cast()),
                        _mm256_load_si256(d.0.as_ptr().add(32 * k).cast()),
                    )
                };
                let pairs = _mm256_maddubs_epi16(_mm256_abs_epi8(x), _mm256_sign_epi8(y, x));
                *acc = _mm256_add_epi32(*acc, _mm256_madd_epi16(pairs, ones));
            }
        }
        let all = _mm256_add_epi32(acc[0], acc[1]);
        let half = _mm_add_epi32(
            _mm256_castsi256_si128(all),
            _mm256_extracti128_si256::<1>(all),
        );
        let quarter = _mm_add_epi32(half, _mm_shuffle_epi32::<0b0100_1110>(half));
        *sum = _mm_cvtsi128_si32(_mm_add_epi32(
            quarter,
            _mm_shuffle_epi32::<0b0000_0001>(quarter),
        ));
    }
}
