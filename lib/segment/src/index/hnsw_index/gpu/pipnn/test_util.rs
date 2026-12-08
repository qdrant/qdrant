//! Helpers of the GPU PiPNN tests.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock};

use common::types::{PointOffsetType, ScoredPointOffset};
use quantization::DuplicateKey;
use rand::RngExt as _;
use rand::rngs::StdRng;

use super::rows::RowReader;
use super::vectors::{GpuBuildVectors, VALUE_BYTES, VramLimits};
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::gpu::GPU_TIMEOUT;
use crate::index::hnsw_index::pipnn::vectors::{
    BitCodeReader, ByteCodeReader, ByteCodeScore, F32Metric, F32ScoreForm, F32VectorReader,
};

/// Stored rows of the prune tests.
pub(crate) const PRUNE_ROWS: usize = 2000;
/// The row of the prune tests with a NaN, the last.
pub(crate) const NAN_ROW: PointOffsetType = PRUNE_ROWS as PointOffsetType - 1;
/// Points of the prune tests.
pub(crate) const PRUNE_POINTS: usize = 300;

/// Integer components: every dot product, combine, and comparison is exact on both sides,
/// fused or not, so the GPU's links must equal the CPU's, ties included.
#[derive(Clone, Copy, Debug)]
pub(crate) enum IntegerData {
    /// ±1, standing in for binary quantization.
    PlusMinusOne,
    /// ±1 uploaded as binary codes, as binary quantization is. No row has a NaN.
    SignBits,
    /// -128..=127 uploaded as scalar codes: scalar quantization's are 0..=127, TurboQuant's
    /// rows take them all. No row has a NaN.
    CodeBytes,
    /// 0..=15, standing in for u8.
    ZeroToFifteen,
    /// −3..=3: few distinct vectors at a small dim, so exact duplicates and ties.
    MinusThreeToThree,
}

impl IntegerData {
    /// `PRUNE_ROWS` rows of `dim` components; `NAN_ROW` has a NaN in component 0, except as
    /// codes, which have none.
    pub fn prune_rows(self, dim: usize, rng: &mut StdRng) -> Vec<Vec<f32>> {
        let mut rows: Vec<Vec<f32>> = (0..PRUNE_ROWS)
            .map(|_| {
                (0..dim)
                    .map(|_| match self {
                        IntegerData::PlusMinusOne | IntegerData::SignBits => {
                            (rng.random_range(0..2) * 2 - 1) as f32
                        }
                        IntegerData::CodeBytes => rng.random_range(-128..=127) as f32,
                        IntegerData::ZeroToFifteen => rng.random_range(0..=15) as f32,
                        IntegerData::MinusThreeToThree => rng.random_range(-3..=3) as f32,
                    })
                    .collect()
            })
            .collect();
        match self.test_rows() {
            TestRows::Halves => rows[NAN_ROW as usize][0] = f32::NAN,
            TestRows::Bits | TestRows::Bytes => {}
        }
        rows
    }

    pub fn test_rows(self) -> TestRows {
        match self {
            IntegerData::SignBits => TestRows::Bits,
            IntegerData::CodeBytes => TestRows::Bytes,
            IntegerData::PlusMinusOne
            | IntegerData::ZeroToFifteen
            | IntegerData::MinusThreeToThree => TestRows::Halves,
        }
    }
}

/// `value` as the GPU stores it, rounded to a half float: test vectors made of such values are
/// the same on both sides, so that the CPU is a reference of the kernels.
pub(crate) fn stored(value: f32) -> f32 {
    half::f16::from_f32(value).to_f32()
}

/// The f32 dot product of two rows, the reference of the kernels on integer data.
pub(crate) fn dot(a: &[f32], b: &[f32]) -> f32 {
    std::iter::zip(a, b).map(|(x, y)| x * y).sum()
}

/// The reservoir scores of the candidates of a prune test.
#[derive(Clone, Copy, Debug)]
pub(crate) enum CandidateScores {
    /// The pair score of the point and the candidate.
    Real,
    /// Drawn from {0, −1, −2, −4, −5}: the lattice of the pair scores of dim-2 Euclid on
    /// −3..=3 (−‖a − b‖²), so that pair scores often equal them.
    Lattice,
}

/// The candidates of `PRUNE_POINTS` distinct points as a reservoir would give them: best first,
/// ties to the lower id. Point `i` has `[0, 1, 2, 15, 16, 17, max − 1, max][i % 8]`
/// candidates (at most max) for `i < 80`, else 0..=max at random, drawn without repetition from
/// the other rows but `NAN_ROW`. `NAN_ROW` then replaces the last candidate of the points
/// `i % 10 == 0` that have candidates, scored 1 above their best (first in the list), and of the
/// points `i % 10 == 1`, at the median score of their list: a reservoir never holds a NaN score,
/// but a NaN vector gives NaN pair scores.
pub(crate) fn candidate_lists(
    rows: &[Vec<f32>],
    values: &[f32],
    form: F32ScoreForm,
    max_candidates: usize,
    scores: CandidateScores,
    rng: &mut StdRng,
) -> Vec<Vec<ScoredPointOffset>> {
    const LATTICE: [f32; 5] = [0.0, -1.0, -2.0, -4.0, -5.0];
    let points = rand::seq::index::sample(rng, NAN_ROW as usize, PRUNE_POINTS).into_vec();
    let counts = [0, 1, 2, 15, 16, 17, max_candidates - 1, max_candidates]
        .map(|count| count.min(max_candidates));
    points
        .into_iter()
        .enumerate()
        .map(|(i, point)| {
            let count = match i {
                0..80 => counts[i % 8],
                _ => rng.random_range(0..=max_candidates),
            };
            let mut list: Vec<ScoredPointOffset> =
                rand::seq::index::sample(rng, NAN_ROW as usize, count + 1)
                    .into_iter()
                    .filter(|&candidate| candidate != point)
                    .take(count)
                    .map(|candidate| ScoredPointOffset {
                        idx: candidate as PointOffsetType,
                        score: match scores {
                            CandidateScores::Real => form.score(
                                dot(&rows[point], &rows[candidate]),
                                values[point],
                                values[candidate],
                            ),
                            CandidateScores::Lattice => LATTICE[rng.random_range(0..LATTICE.len())],
                        },
                    })
                    .collect();
            let by_score = |a: &ScoredPointOffset, b: &ScoredPointOffset| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap()
                    .then(a.idx.cmp(&b.idx))
            };
            list.sort_by(by_score);
            if let (0 | 1, Some(&best)) = (i % 10, list.first()) {
                let score = match i % 10 {
                    0 => best.score + 1.0,
                    _ => list[list.len() / 2].score,
                };
                *list.last_mut().unwrap() = ScoredPointOffset {
                    idx: NAN_ROW,
                    score,
                };
                list.sort_by(by_score);
            }
            list
        })
        .collect()
}

static TEST_DEVICE: LazyLock<Arc<gpu::Device>> = LazyLock::new(|| {
    let instance = gpu::GPU_TEST_INSTANCE.clone();
    gpu::Device::new(instance.clone(), &instance.physical_devices()[0]).unwrap()
});

pub(crate) fn test_device() -> Arc<gpu::Device> {
    TEST_DEVICE.clone()
}

/// A reader over rows in memory.
pub(crate) struct RowsReader<'a>(pub &'a [Vec<f32>]);

impl F32VectorReader for RowsReader<'_> {
    fn dim(&self) -> usize {
        self.0[0].len()
    }

    fn count(&self) -> usize {
        self.0.len()
    }

    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[f32], DuplicateKey<'_>),
    ) -> OperationResult<()> {
        // Reversed, so that no caller can rely on the order.
        for (i, &id) in ids.iter().enumerate().rev() {
            f(i, &self.0[id as usize], DuplicateKey::Values);
        }
        Ok(())
    }
}

/// Rows of ±1 as binary codes: a set bit for +1, in bytes padded to 16 (a store word of binary
/// quantization), which leaves padding bits and bytes for the kernels to ignore.
pub(crate) struct SignRowsReader<'a>(pub &'a [Vec<f32>]);

impl BitCodeReader for SignRowsReader<'_> {
    fn bits(&self) -> usize {
        self.0[0].len()
    }

    fn code_bytes(&self) -> usize {
        self.bits().div_ceil(8).next_multiple_of(16)
    }

    fn count(&self) -> usize {
        self.0.len()
    }

    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8]),
    ) -> OperationResult<()> {
        // In reverse, as a reader may deliver in any order
        for (i, &id) in ids.iter().enumerate().rev() {
            let mut code = vec![0u8; self.code_bytes()];
            for (bit, &sign) in self.0[id as usize].iter().enumerate() {
                assert!(sign == 1.0 || sign == -1.0, "a sign row holds ±1");
                if sign > 0.0 {
                    code[bit / 8] |= 1 << (bit % 8);
                }
            }
            f(i, &code);
        }
        Ok(())
    }
}

/// Rows of -128..=127 as scalar codes that score as `form` scores the rows: a byte per component,
/// zero-padded to 16 as scalar quantization pads, with the offsets and the score constants
/// that make `multiplier * dot + (offset_a - shift) + offset_b` the form's score.
pub(crate) struct ByteRowsReader<'a> {
    pub rows: &'a [Vec<f32>],
    pub form: F32ScoreForm,
}

impl ByteCodeReader for ByteRowsReader<'_> {
    fn dim(&self) -> usize {
        self.rows[0].len().next_multiple_of(16)
    }

    fn count(&self) -> usize {
        self.rows.len()
    }

    fn score(&self) -> ByteCodeScore {
        match self.form.metric {
            F32Metric::Dot => ByteCodeScore {
                multiplier: 1.0,
                shift: -self.form.offset,
            },
            F32Metric::Euclid => ByteCodeScore {
                multiplier: 2.0,
                shift: 0.0,
            },
            F32Metric::CosineInvNorms => panic!("scalar codes have no product of values"),
        }
    }

    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8], f32),
    ) -> OperationResult<()> {
        // In reverse, as a reader may deliver in any order
        for (i, &id) in ids.iter().enumerate().rev() {
            let row = &self.rows[id as usize];
            let mut code = vec![0u8; self.dim()];
            for (byte, &value) in std::iter::zip(&mut code, row) {
                assert!(
                    value == f32::from(value as i8),
                    "a byte row holds -128..=127"
                );
                *byte = (value as i8).cast_unsigned();
            }
            let offset = match self.form.metric {
                F32Metric::Dot => 0.0,
                F32Metric::Euclid => -self.form.vector_value(row),
                F32Metric::CosineInvNorms => panic!("scalar codes have no product of values"),
            };
            f(i, &code, offset);
        }
        Ok(())
    }
}

/// How the rows of a test are uploaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TestRows {
    /// As half floats.
    Halves,
    /// Rows of ±1 as binary codes, see [`SignRowsReader`].
    Bits,
    /// Rows of -128..=127 as scalar codes, see [`ByteRowsReader`].
    Bytes,
}

/// The rows uploaded by the code of `GpuBuildVectors::new`.
pub(crate) fn vectors_from_rows(
    rows: &[Vec<f32>],
    form: F32ScoreForm,
    limits: VramLimits,
) -> GpuBuildVectors {
    vectors_from_test_rows(TestRows::Halves, rows, form, limits)
}

/// The rows uploaded as `kind` by the code of `GpuBuildVectors::new`.
pub(crate) fn vectors_from_test_rows(
    kind: TestRows,
    rows: &[Vec<f32>],
    form: F32ScoreForm,
    limits: VramLimits,
) -> GpuBuildVectors {
    let (halves, signs, bytes) = (
        RowsReader(rows),
        SignRowsReader(rows),
        ByteRowsReader { rows, form },
    );
    let reader = match kind {
        TestRows::Halves => RowReader::Halves(&halves, form),
        TestRows::Bits => RowReader::Bits(&signs, form),
        TestRows::Bytes => RowReader::Bytes(&bytes),
    };
    GpuBuildVectors::from_rows(reader, test_device(), limits, 0, &AtomicBool::new(false))
        .unwrap()
        .expect("the rows fit")
}

/// The limits of the device, with no share limit.
pub(crate) fn unlimited() -> VramLimits {
    VramLimits {
        share_bytes: u64::MAX,
        ..VramLimits::of_device(&test_device())
    }
}

/// The padded row of vector `id` as half floats, and its first value.
pub(crate) fn download_row(vectors: &GpuBuildVectors, id: usize) -> (Vec<f32>, f32) {
    let (bytes, value) = download_row_bytes(vectors, id);
    let row = bytes
        .as_chunks::<{ size_of::<u16>() }>()
        .0
        .iter()
        .map(|&bits| half::f16::from_bits(u16::from_ne_bytes(bits)).to_f32())
        .collect();
    (row, value)
}

/// The bytes of the padded row of vector `id`, and its first value.
pub(crate) fn download_row_bytes(vectors: &GpuBuildVectors, id: usize) -> (Vec<u8>, f32) {
    let device = vectors.device().clone();
    let row_bytes = vectors.row_bytes();
    let buffer = id / vectors.rows_per_buffer();
    let row_in_buffer = id % vectors.rows_per_buffer();
    let rows_out = gpu::Buffer::new(
        device.clone(),
        "test row",
        gpu::BufferType::GpuToCpu,
        row_bytes,
    )
    .unwrap();
    let value_out = gpu::Buffer::new(
        device.clone(),
        "test value",
        gpu::BufferType::GpuToCpu,
        VALUE_BYTES,
    )
    .unwrap();
    let mut context = gpu::Context::new(device).unwrap();
    context
        .copy_gpu_buffer(
            vectors.buffers()[buffer].clone(),
            rows_out.clone(),
            row_in_buffer * row_bytes,
            0,
            row_bytes,
        )
        .unwrap();
    context
        .copy_gpu_buffer(
            vectors.values().clone(),
            value_out.clone(),
            id * VALUE_BYTES,
            0,
            VALUE_BYTES,
        )
        .unwrap();
    context.run().unwrap();
    context.wait_finish(GPU_TIMEOUT).unwrap();
    let row = rows_out.download_vec::<u8>(0, row_bytes).unwrap();
    let value = value_out.download_vec::<f32>(0, 1).unwrap()[0];
    (row, value)
}

/// 1e-4 relative to the score, to the sum of the squared norms for Euclid (where the score is
/// their difference), and to 1.
pub(crate) fn tolerance(form: F32ScoreForm, value_a: f32, value_b: f32, score: f32) -> f32 {
    let scale = match form.metric {
        F32Metric::Euclid => score.abs().max(value_a + value_b),
        F32Metric::Dot | F32Metric::CosineInvNorms => score.abs(),
    };
    1e-4 * scale.max(1.0)
}

/// `got` has the length of `want` and no column twice, its scores equal those of `want` rank by rank within `tol`,
/// and every pick of `got` scores within `tol` of what `score_of` gives its column.
pub(crate) fn assert_rows_match(
    got: &[(u32, f32)],
    want: &[(u32, f32)],
    score_of: impl Fn(u32) -> f32,
    tol: impl Fn(f32) -> f32,
) {
    assert_eq!(got.len(), want.len(), "got {got:?}, want {want:?}");
    let columns: std::collections::HashSet<u32> = got.iter().map(|&(col, _)| col).collect();
    assert_eq!(columns.len(), got.len(), "a column twice in {got:?}");
    for (rank, (&(col, score), &(_, want_score))) in got.iter().zip(want).enumerate() {
        assert!(
            (score - want_score).abs() <= tol(want_score),
            "rank {rank}: got score {score}, want {want_score}"
        );
        let actual = score_of(col);
        assert!(
            (score - actual).abs() <= tol(actual),
            "rank {rank}: column {col} scores {actual}, got {score}"
        );
    }
}
