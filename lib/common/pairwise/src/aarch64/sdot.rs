//! Tile for the code types by `sdot`: 8 rows by 12 columns of signed bytes, as the u8 tile, each
//! lane summing the 4 products of one step of 4 depth values. Exact.
//!
//! `sdot` multiplies signed bytes by signed bytes, so both sides hold the code values as they
//! are, −128 included, without the offset and correction that x86's `vpdpbusd` needs. Both sides
//! are unpacked once ([`Unpacking::Whole`]) into `[step][lane][STEP]` bytes: the 8-bit grid by
//! flipping the top bit of its `value + 128`, codebook codes by table lookups (`tbl`).
//!
//! Values are at most 128 in magnitude, so a product at most 2¹⁴, and the i32 accumulators hold
//! [`MAX_CODES`](crate::codes::MAX_CODES) values with sums of at most 2³⁰.

use std::arch::aarch64::*;

use crate::blocked::{Micro, Unpacking};
use crate::codes::{Codebook, Codes2, Codes4, Codes8};
use crate::operands::KernelElem;
use crate::scratch::Plain;

const MR: usize = 8;
const NR: usize = 12;
/// Depth values per step.
const STEP: usize = 4;

/// An element type of the `sdot` tile.
pub(crate) trait Sdot: KernelElem + Plain {
    /// Values per element.
    const VALUES: usize;
    /// Elements per cell of the packed layout.
    const KU: usize;
    /// What the lookups need, in registers.
    type Tables: Copy;

    /// # Safety
    ///
    /// The CPU must support NEON.
    unsafe fn tables(param: Self::Param<'_>) -> Self::Tables;

    /// Writes the values of a packed panel of `lanes` lanes and `kc` elements to `dst`,
    /// `[step][lane][STEP]`, with the values missing from the last step 0.
    ///
    /// # Safety
    ///
    /// `panel` must be valid for the packed panel, `dst` for `lanes · STEP` bytes per step,
    /// `kc` a multiple of [`Self::KU`], and `lanes` a multiple of 4 and at least 8. The CPU must
    /// support NEON.
    unsafe fn unpack(t: Self::Tables, kc: usize, lanes: usize, panel: *const u8, dst: *mut i8);
}

/// Steps of `kc` elements.
#[inline(always)]
const fn steps<U: Sdot>(kc: usize) -> usize {
    (kc * U::VALUES).div_ceil(STEP)
}

/// First lanes of the windows of 8 that cover `lanes`. Unless `lanes` is a multiple of 8, the
/// last window overlaps the one before and writes its lanes again with the same values.
#[inline(always)]
fn windows(lanes: usize) -> impl Iterator<Item = usize> {
    debug_assert!(lanes >= 8 && lanes.is_multiple_of(4));
    (0..lanes).step_by(8).map(move |l| l.min(lanes - 8))
}

/// `value + 128` stored, one step per cell.
impl Sdot for Codes8 {
    const VALUES: usize = 1;
    const KU: usize = STEP;
    type Tables = ();

    unsafe fn tables((): ()) {}

    /// The packed layout is `[step][lane][STEP]` already, padded with the value 0: only the
    /// top bits flip.
    #[inline(always)]
    unsafe fn unpack((): (), kc: usize, lanes: usize, panel: *const u8, dst: *mut i8) {
        // SAFETY: `kc · lanes` bytes on both sides, a multiple of 16 as `kc` is one of 4
        unsafe {
            let flip = vdupq_n_u8(0x80);
            for i in (0..kc * lanes).step_by(16) {
                let x = veorq_u8(vld1q_u8(panel.add(i)), flip);
                vst1q_s8(dst.add(i), vreinterpretq_s8_u8(x));
            }
        }
    }
}

/// Low and high nibbles of the bytes of `x`.
#[target_feature(enable = "neon")]
#[inline]
fn nibbles(x: uint8x16_t) -> (uint8x16_t, uint8x16_t) {
    (vandq_u8(x, vdupq_n_u8(0x0F)), vshrq_n_u8::<4>(x))
}

/// The steps of 8 lanes of 4-bit codes, from the two elements of each: `x` holds the first
/// element of lanes 0..8 in bytes 0..8, the second in bytes 8..16. Lanes 0..4, then 4..8,
/// each its codes in order.
#[target_feature(enable = "neon")]
#[inline]
fn quads4(x: uint8x16_t, values: int8x16_t) -> [int8x16_t; 2] {
    let (lo, hi) = nibbles(x);
    let (lo, hi) = (vqtbl1q_s8(values, lo), vqtbl1q_s8(values, hi));
    // The codes of the first elements, then of the second ones, two per lane
    let first = vreinterpretq_s16_s8(vzip1q_s8(lo, hi));
    let second = vreinterpretq_s16_s8(vzip2q_s8(lo, hi));
    [
        vreinterpretq_s8_s16(vzip1q_s16(first, second)),
        vreinterpretq_s8_s16(vzip2q_s16(first, second)),
    ]
}

/// Two elements per step, one per cell, since a padding element would be codes of nonzero
/// values.
impl Sdot for Codes4 {
    const VALUES: usize = 2;
    const KU: usize = 1;
    type Tables = int8x16_t;

    unsafe fn tables(codebook: Codebook) -> int8x16_t {
        // SAFETY: 16 values
        unsafe { vld1q_s8(codebook.values.as_ptr()) }
    }

    /// `[element][lane]` packed.
    #[inline(always)]
    unsafe fn unpack(values: int8x16_t, kc: usize, lanes: usize, panel: *const u8, dst: *mut i8) {
        // SAFETY: elements `2s` and `2s + 1` of the window's 8 lanes within the panel, and
        // `8 · STEP` bytes of step `s` from the window's first lane within `dst`. The second
        // element of the last step is read only if it exists.
        unsafe {
            for s in 0..kc.div_ceil(2) {
                let first = panel.add(2 * s * lanes);
                let both = 2 * s + 1 < kc;
                for l in windows(lanes) {
                    let a = vld1_u8(first.add(l));
                    let b = if both {
                        vld1_u8(first.add(lanes + l))
                    } else {
                        vdup_n_u8(0)
                    };
                    let mut quads = quads4(vcombine_u8(a, b), values);
                    if !both {
                        // The second element's two values of each lane are missing
                        let first = vreinterpretq_s8_u32(vdupq_n_u32(0xFFFF));
                        quads = quads.map(|q| vandq_s8(q, first));
                    }
                    let dst = dst.add(lanes * STEP * s + STEP * l);
                    vst1q_s8(dst, quads[0]);
                    vst1q_s8(dst.add(16), quads[1]);
                }
            }
        }
    }
}

/// The value of the first and the second code of each nibble.
#[derive(Clone, Copy)]
pub(crate) struct Tables2 {
    first: int8x16_t,
    second: int8x16_t,
}

/// The steps of 8 lanes of 2-bit codes, one byte each. Lanes 0..4, then 4..8, each its codes
/// in order.
#[target_feature(enable = "neon")]
#[inline]
fn quads2(x: uint8x8_t, t: Tables2) -> [int8x16_t; 2] {
    let lo = vand_u8(x, vdup_n_u8(0x0F));
    let hi = vshr_n_u8::<4>(x);
    // Per lane its low nibble, holding codes 0 and 1, then its high one, codes 2 and 3
    let n = vcombine_u8(vzip1_u8(lo, hi), vzip2_u8(lo, hi));
    let first = vqtbl1q_s8(t.first, n);
    let second = vqtbl1q_s8(t.second, n);
    [vzip1q_s8(first, second), vzip2q_s8(first, second)]
}

/// One element per step and per cell.
impl Sdot for Codes2 {
    const VALUES: usize = 4;
    const KU: usize = 1;
    type Tables = Tables2;

    unsafe fn tables(codebook: Codebook) -> Tables2 {
        // SAFETY: 16 values each
        unsafe {
            Tables2 {
                first: vld1q_s8(codebook.first.as_ptr()),
                second: vld1q_s8(codebook.second.as_ptr()),
            }
        }
    }

    /// `[element][lane]` packed.
    #[inline(always)]
    unsafe fn unpack(t: Tables2, kc: usize, lanes: usize, panel: *const u8, dst: *mut i8) {
        // SAFETY: element `s` of the window's 8 lanes within the panel, and `8 · STEP` bytes
        // of step `s` from the window's first lane within `dst`
        unsafe {
            for s in 0..kc {
                for l in windows(lanes) {
                    let [q0, q1] = quads2(vld1_u8(panel.add(lanes * s + l)), t);
                    let dst = dst.add(lanes * STEP * s + STEP * l);
                    vst1q_s8(dst, q0);
                    vst1q_s8(dst.add(16), q1);
                }
            }
        }
    }
}

/// [`tile`] for one element type.
pub(super) struct SdotTile<U>(std::marker::PhantomData<U>);

impl<U: Sdot> Micro for SdotTile<U> {
    type E = U;
    type Acc = i32;
    type Operand = i8;
    const UNPACK: usize = U::VALUES;
    const UNPACK_ROWS: Unpacking = Unpacking::Whole;
    const UNPACK_COLS: Unpacking = Unpacking::Whole;
    const MR: usize = MR;
    const NR: usize = NR;
    const KU: usize = U::KU;
    /// The u8 tile's slice of 1024 values
    const KC: usize = 1024 / U::VALUES;
    const MC: usize = 48;
    /// As for the u8 tile
    const NC: usize = 132;

    #[inline(always)]
    fn unpacked_lane(kc: usize) -> usize {
        steps::<U>(kc) * STEP
    }

    #[inline(always)]
    unsafe fn unpack(kc: usize, panel: *const U, rows: bool, dst: *mut i8, param: U::Param<'_>) {
        let lanes = if rows { MR } else { NR };
        // SAFETY: forwarded from the caller, with the lanes of the side
        unsafe { U::unpack(U::tables(param), kc, lanes, panel.cast(), dst) }
    }

    #[inline(always)]
    unsafe fn tile(
        kc: usize,
        a: *const i8,
        b: *const i8,
        c: *mut i32,
        ldc: usize,
        acc: bool,
        _: U::Param<'_>,
        _: usize,
    ) {
        // SAFETY: forwarded from the caller, the same contract
        unsafe { tile(steps::<U>(kc), a, b, c, ldc, acc) }
    }

    #[inline(always)]
    unsafe fn transpose8x8(src: *const u32, ss: usize, dst: *mut u32, ds: usize) {
        // SAFETY: forwarded from the caller, the same contract
        unsafe { super::gemm::transpose8x8(src, ss, dst, ds) }
    }
}

/// `acc + Σ₄ b · a[lane]` per lane, over the 4 bytes of each 32-bit lane: one `sdot` by
/// element.
#[target_feature(enable = "neon,dotprod")]
#[inline]
fn dot_lane(acc: int32x4_t, b: int8x16_t, a: int8x16_t, lane: usize) -> int32x4_t {
    match lane {
        0 => vdotq_laneq_s32::<0>(acc, b, a),
        1 => vdotq_laneq_s32::<1>(acc, b, a),
        2 => vdotq_laneq_s32::<2>(acc, b, a),
        _ => vdotq_laneq_s32::<3>(acc, b, a),
    }
}

/// See [`Micro::tile`]: 8 rows by 12 columns over `steps` steps, starting from `c` if `acc`.
/// Per step 5 loads serve 24 `sdot` by element, each multiplying a vector of 4 columns by one
/// row's 4 values, so rows need no broadcasts.
#[target_feature(enable = "neon,dotprod")]
#[inline]
unsafe fn tile(steps: usize, a: *const i8, b: *const i8, c: *mut i32, ldc: usize, acc: bool) {
    const V: usize = NR / 4;
    // SAFETY: per step `MR · STEP` bytes of `a` and `NR · STEP` of `b`, `steps` steps, and
    // `NR` values of each of the `MR` rows of `c`: all within the panels and the tile, from the
    // caller, who also checked the dot product instructions.
    unsafe {
        let mut sums = [[vdupq_n_s32(0); V]; MR];
        if acc {
            for (r, sums) in sums.iter_mut().enumerate() {
                for (v, sum) in sums.iter_mut().enumerate() {
                    *sum = vld1q_s32(c.add(r * ldc + 4 * v));
                }
            }
        }
        let (mut a, mut b) = (a, b);
        for _ in 0..steps {
            let bv: [_; V] = std::array::from_fn(|v| vld1q_s8(b.add(16 * v)));
            let av: [_; MR / 4] = std::array::from_fn(|h| vld1q_s8(a.add(16 * h)));
            for (r, sums) in sums.iter_mut().enumerate() {
                for (sum, &bv) in sums.iter_mut().zip(&bv) {
                    *sum = dot_lane(*sum, bv, av[r / 4], r % 4);
                }
            }
            a = a.add(MR * STEP);
            b = b.add(NR * STEP);
        }
        for (r, sums) in sums.iter().enumerate() {
            for (v, &sum) in sums.iter().enumerate() {
                vst1q_s32(c.add(r * ldc + 4 * v), sum);
            }
        }
    }
}
