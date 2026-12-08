//! Every vector of a build, uploaded once to VRAM as zero-padded rows, plus the values of each
//! vector that its score takes.
//!
//! The rows are those of the matrix scorer for TurboQuant, binary or scalar codes where the
//! source has them, otherwise half floats, see [`RowFormat`].

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::ambient;
use common::reason::reason;
use common::types::PointOffsetType;
use half::slice::{HalfBitsSliceExt as _, HalfFloatSliceExt as _};
use rayon::prelude::*;
use zerocopy::IntoBytes as _;

use super::rows::{RowFormat, RowReader, RowScore, TurboRowsOf, turbo_rows_of};
use crate::common::operation_error::{
    CancelledError, OperationError, OperationResult, check_process_stopped,
};
use crate::index::hnsw_index::gpu::gpu_vector_storage::UPLOAD_CHUNK_SIZE;
use crate::index::hnsw_index::gpu::{GPU_TIMEOUT, get_gpu_builds_per_device};
use crate::index::hnsw_index::pipnn::vectors::{
    BitCodeReader, ByteCodeReader, F32Metric, F32ScoreForm, F32VectorReader, IndexBuildVectors,
    TurboRowReader,
};

/// Elements per stage of the tile kernel: rows are zero-padded to a multiple of it.
pub(crate) const STAGE_FLOATS: usize = 16;
/// Floats of the values of a vector: whatever its score takes, the others 0 (see
/// [`RowScore`]). A `vec4` of the kernels.
pub(crate) const VALUE_FLOATS: usize = 4;
/// The most vectors may lose as half floats, as the square of the length of their difference
/// from them relative to their own: 2⁻¹⁶, a length off by 2⁻⁸. Half floats of ordinary values
/// are off by 2⁻¹¹ at most; values below their range lose about all of it.
///
/// Taken over all the vectors ([`HalfLoss`]), since scores compare the vectors with each
/// other: a few tiny vectors among ordinary ones lose nothing that matters, a dataset of
/// tiny values loses everything (one with a few ordinary vectors too, which this sum doesn't
/// see). And over each vector where the score divides by its
/// length ([`F32Metric::CosineInvNorms`]), which is then all the vector has.
const HALF_LOSS_SQ: f64 = 1.0 / 65536.0;

/// The least normal half float, 2⁻¹⁴. The ones below it are subnormal: exact on the CPU, but
/// a GPU is free to flush them to zero, so they count as lost.
const HALF_MIN_NORMAL: f64 = 1.0 / 16384.0;

/// What the vectors of an upload lose as half floats: the squares of the lengths of their
/// differences from them, and of their own lengths, summed over the finite vectors. In f64:
/// the squares of values this small are below f32.
#[derive(Default)]
struct HalfLoss {
    lost_and_norm: parking_lot::Mutex<(f64, f64)>,
}

impl HalfLoss {
    fn add(&self, lost: f64, norm: f64) {
        let mut sums = self.lost_and_norm.lock();
        sums.0 += lost;
        sums.1 += norm;
    }

    /// Whether the vectors lost more than [`HALF_LOSS_SQ`] of themselves.
    #[must_use]
    fn exceeds(&self) -> bool {
        let (lost, norm) = *self.lost_and_norm.lock();
        lost > HALF_LOSS_SQ * norm
    }
}

/// Bytes of the values of a vector.
pub(crate) const VALUE_BYTES: usize = VALUE_FLOATS * size_of::<f32>();
/// The values of a vector.
type Values = [f32; VALUE_FLOATS];
/// Storage buffers the kernels bind besides the vector buffers.
pub(crate) const OTHER_STORAGE_BINDINGS: usize = 11;
/// Rows one rayon task reads and converts at a time. Not measured or tuned to a machine: a
/// round number of rows large enough that a task's own costs (its id list, its block, two writes
/// into the staging buffers) are small next to reading its rows, and small enough that a chunk
/// of `UPLOAD_CHUNK_SIZE` bytes splits into tasks for several threads (32,768 / padded dim of
/// them, rounded up: 22 at 1,536 floats).
const TASK_ROWS: usize = 512;

/// What a build may take from a device.
#[derive(Clone, Copy, Debug)]
pub(crate) struct VramLimits {
    /// What this build may hold in VRAM: min(budget / builds per device, available).
    pub share_bytes: u64,
    /// Largest single buffer: min(maxStorageBufferRange, maxMemoryAllocationSize).
    pub max_buffer_bytes: u64,
    /// min(maxPerStageDescriptorStorageBuffers, maxDescriptorSetStorageBuffers): a kernel's one
    /// stage and its pipeline layout hold the same bindings.
    pub max_storage_bindings: usize,
}

impl VramLimits {
    #[must_use]
    pub fn of_device(device: &gpu::Device) -> Self {
        let memory = device.memory_budget();
        let builds = get_gpu_builds_per_device().max(1) as u64;
        Self {
            share_bytes: (memory.budget_bytes() / builds).min(memory.available_bytes()),
            max_buffer_bytes: (device.max_buffer_size() as u64)
                .min(device.max_memory_allocation_size() as u64),
            max_storage_bindings: device
                .max_per_stage_descriptor_storage_buffers()
                .min(device.max_descriptor_set_storage_buffers()),
        }
    }
}

/// Why an upload stopped.
enum UploadFailure {
    /// Stopped, or a failed read: `GpuBuildVectors::new` returns it.
    Operation(OperationError),
    /// A GPU error: `GpuBuildVectors::new` falls back to the CPU.
    Gpu(gpu::GpuError),
    /// A finite value beyond the half floats, or values too small for them (see
    /// [`HALF_LOSS_SQ`]): `GpuBuildVectors::new` falls back to the CPU.
    OutOfRange,
}

impl From<OperationError> for UploadFailure {
    fn from(error: OperationError) -> Self {
        Self::Operation(error)
    }
}

impl From<gpu::GpuError> for UploadFailure {
    fn from(error: gpu::GpuError) -> Self {
        Self::Gpu(error)
    }
}

impl From<CancelledError> for UploadFailure {
    fn from(error: CancelledError) -> Self {
        Self::Operation(OperationError::from(error))
    }
}

/// All vectors of a build in VRAM, ids `0..count` indexing the rows directly.
pub(crate) struct GpuBuildVectors {
    device: Arc<gpu::Device>,
    score: RowScore,
    count: usize,
    format: RowFormat,
    rows_per_buffer: usize,
    buffers: Vec<Arc<gpu::Buffer>>,
    values: Arc<gpu::Buffer>,
    working_budget_bytes: u64,
    max_buffer_bytes: u64,
}

impl GpuBuildVectors {
    /// `Ok(None)` (logged) without a score form or rows the kernels take, when vectors +
    /// `reserve_bytes` exceed the share, when the vector buffers + `OTHER_STORAGE_BINDINGS`
    /// exceed `max_storage_bindings`, when half floats can't hold the values
    /// ([`UploadFailure::OutOfRange`]), or when an allocation or upload fails. `Err` only when
    /// stopped or on a failed read.
    pub fn new(
        source: IndexBuildVectors<'_>,
        device: Arc<gpu::Device>,
        limits: VramLimits,
        reserve_bytes: u64,
        stopped: &AtomicBool,
    ) -> OperationResult<Option<Self>> {
        let Some(form) = source.f32_score_form() else {
            log::debug!("GPU PiPNN: the vectors have no f32 score form");
            return Ok(None);
        };
        match turbo_rows_of(source) {
            TurboRowsOf::Rows(reader) => {
                let rows = RowReader::Turbo(&*reader);
                return Self::from_rows(rows, device, limits, reserve_bytes, stopped);
            }
            TurboRowsOf::TooLarge => {
                log::debug!("GPU PiPNN: the angular table of the vectors is too large");
                return Ok(None);
            }
            TurboRowsOf::NotTurbo => {}
        }
        if let Some(reader) = source.bit_code_reader() {
            let rows = RowReader::Bits(&*reader, form);
            return Self::from_rows(rows, device, limits, reserve_bytes, stopped);
        }
        if let Some(reader) = source.byte_code_reader() {
            let rows = RowReader::Bytes(&*reader);
            return Self::from_rows(rows, device, limits, reserve_bytes, stopped);
        }
        let Some(reader) = source.f32_reader() else {
            log::debug!("GPU PiPNN: the vectors have no f32 reader");
            return Ok(None);
        };
        let rows = RowReader::Halves(&*reader, form);
        Self::from_rows(rows, device, limits, reserve_bytes, stopped)
    }

    /// [`Self::new`] on a reader of the rows.
    pub(crate) fn from_rows(
        reader: RowReader<'_>,
        device: Arc<gpu::Device>,
        limits: VramLimits,
        reserve_bytes: u64,
        stopped: &AtomicBool,
    ) -> OperationResult<Option<Self>> {
        check_process_stopped(stopped)?;
        let timer = Instant::now();
        let count = reader.count();
        let format = reader.format();
        if count == 0 || format.elements() == 0 {
            log::debug!("GPU PiPNN: no vectors to upload ({count} of {format:?})");
            return Ok(None);
        }

        let row_bytes = format.row_bytes();
        let Some(rows_per_buffer) =
            usize::try_from(limits.max_buffer_bytes / row_bytes as u64).ok()
        else {
            return Ok(None);
        };
        let vectors_bytes = (count as u64).checked_mul(row_bytes as u64);
        let values_bytes = count as u64 * VALUE_BYTES as u64;
        let Some(vectors_bytes) = vectors_bytes else {
            log::warn!("GPU PiPNN: the vectors overflow 64 bits");
            return Ok(None);
        };
        if rows_per_buffer == 0 || values_bytes > limits.max_buffer_bytes {
            log::warn!(
                "GPU PiPNN: a row of {row_bytes} bytes or the {values_bytes} bytes of values \
                 exceed the largest buffer of {} bytes",
                limits.max_buffer_bytes,
            );
            return Ok(None);
        }
        let needed = vectors_bytes
            .saturating_add(values_bytes)
            .saturating_add(reserve_bytes);
        if needed > limits.share_bytes {
            log::warn!(
                "GPU PiPNN: {needed} bytes needed, this build's share of VRAM is {} bytes",
                limits.share_bytes,
            );
            return Ok(None);
        }
        let buffers_count = count.div_ceil(rows_per_buffer);
        if buffers_count.saturating_add(OTHER_STORAGE_BINDINGS) > limits.max_storage_bindings {
            log::warn!(
                "GPU PiPNN: {buffers_count} vector buffers and {OTHER_STORAGE_BINDINGS} others \
                 exceed the {} storage bindings of a shader stage",
                limits.max_storage_bindings,
            );
            return Ok(None);
        }

        let buffers = match Self::allocate(&device, count, rows_per_buffer, row_bytes) {
            Ok(buffers) => buffers,
            Err(error) => {
                log::warn!("GPU PiPNN: allocating the vectors failed: {error:?}");
                return Ok(None);
            }
        };
        let (vector_buffers, values) = buffers;
        let this = Self {
            device,
            score: reader.score(),
            count,
            format,
            rows_per_buffer,
            buffers: vector_buffers,
            values,
            working_budget_bytes: limits.share_bytes - vectors_bytes - values_bytes,
            max_buffer_bytes: limits.max_buffer_bytes,
        };

        match this.upload(reader, stopped) {
            Ok(()) => {}
            Err(UploadFailure::Operation(error)) => return Err(error),
            Err(UploadFailure::Gpu(error)) => {
                log::warn!("GPU PiPNN: uploading the vectors failed: {error:?}");
                return Ok(None);
            }
            Err(UploadFailure::OutOfRange) => {
                log::warn!(
                    "GPU PiPNN: the vectors have values beyond the range of half floats, or too \
                     small for them",
                );
                return Ok(None);
            }
        }
        log::debug!(
            "GPU PiPNN: uploaded {count} vectors as {format:?}, {vectors_bytes} bytes in {} \
             buffers, in {:?}",
            this.buffers.len(),
            timer.elapsed(),
        );
        Ok(Some(this))
    }

    fn allocate(
        device: &Arc<gpu::Device>,
        count: usize,
        rows_per_buffer: usize,
        row_bytes: usize,
    ) -> gpu::GpuResult<(Vec<Arc<gpu::Buffer>>, Arc<gpu::Buffer>)> {
        let buffers = (0..count.div_ceil(rows_per_buffer))
            .map(|index| {
                let rows = rows_per_buffer.min(count - index * rows_per_buffer);
                gpu::Buffer::new(
                    device.clone(),
                    "PiPNN vectors",
                    gpu::BufferType::Storage,
                    rows * row_bytes,
                )
            })
            .collect::<gpu::GpuResult<Vec<_>>>()?;
        let values = gpu::Buffer::new(
            device.clone(),
            "PiPNN vector values",
            gpu::BufferType::Storage,
            count * VALUE_BYTES,
        )?;
        Ok((buffers, values))
    }

    /// Reads the rows in chunks through a staging buffer into the vector and value buffers.
    fn upload(&self, reader: RowReader<'_>, stopped: &AtomicBool) -> Result<(), UploadFailure> {
        let row_bytes = self.row_bytes();
        let chunk_rows = (UPLOAD_CHUNK_SIZE as u64)
            .min(self.max_buffer_bytes)
            .div_euclid(row_bytes as u64)
            .max(1) as usize;
        let chunk_rows = chunk_rows.min(self.count);

        let rows_staging = gpu::Buffer::new(
            self.device.clone(),
            "PiPNN vectors upload staging",
            gpu::BufferType::CpuToGpu,
            chunk_rows * row_bytes,
        )?;
        let values_staging = gpu::Buffer::new(
            self.device.clone(),
            "PiPNN values upload staging",
            gpu::BufferType::CpuToGpu,
            chunk_rows * VALUE_BYTES,
        )?;
        let mut context = gpu::Context::new(self.device.clone())?;
        let loss = HalfLoss::default();

        for first in (0..self.count).step_by(chunk_rows) {
            check_process_stopped(stopped)?;
            let rows = chunk_rows.min(self.count - first);
            self.fill_staging(
                reader,
                first,
                rows,
                &rows_staging,
                &values_staging,
                &loss,
                stopped,
            )?;

            // A chunk may straddle the borders of the vector buffers.
            let mut row = first;
            while row < first + rows {
                let buffer = row / self.rows_per_buffer;
                let end = (first + rows).min((buffer + 1) * self.rows_per_buffer);
                context.copy_gpu_buffer(
                    rows_staging.clone(),
                    self.buffers[buffer].clone(),
                    (row - first) * row_bytes,
                    (row - buffer * self.rows_per_buffer) * row_bytes,
                    (end - row) * row_bytes,
                )?;
                row = end;
            }
            context.copy_gpu_buffer(
                values_staging.clone(),
                self.values.clone(),
                0,
                first * VALUE_BYTES,
                rows * VALUE_BYTES,
            )?;
            context.run()?;
            context.wait_finish(GPU_TIMEOUT)?;
        }
        if loss.exceeds() {
            return Err(UploadFailure::OutOfRange);
        }
        Ok(())
    }

    /// Reads rows `first..first + rows` in parallel into the staging buffers, each vector at its
    /// own index whatever order the reader delivers them in. Adds what half floats lose of
    /// them to `loss`.
    #[expect(clippy::too_many_arguments)]
    fn fill_staging(
        &self,
        reader: RowReader<'_>,
        first: usize,
        rows: usize,
        rows_staging: &gpu::Buffer,
        values_staging: &gpu::Buffer,
        loss: &HalfLoss,
        stopped: &AtomicBool,
    ) -> Result<(), UploadFailure> {
        let starts: Vec<usize> = (0..rows).step_by(TASK_ROWS).collect();
        starts.par_iter().try_for_each(|&start| {
            check_process_stopped(stopped)?;
            // The slot is thread-local: each task takes its own.
            let _scope = ambient::unmeasured_guard(reason("Internal operation"));
            let task_rows = TASK_ROWS.min(rows - start);
            let ids: Vec<PointOffsetType> = (first + start..first + start + task_rows)
                .map(|id| id as PointOffsetType)
                .collect();
            let at = start * self.row_bytes();
            let values = match reader {
                RowReader::Halves(reader, form) => {
                    let (block, values) = self.half_rows(reader, form, &ids, loss)?;
                    rows_staging.upload(block.as_bytes(), at)?;
                    values
                }
                RowReader::Bits(reader, _) => {
                    let (block, values) = self.bit_rows(reader, &ids)?;
                    rows_staging.upload(block.as_slice(), at)?;
                    values
                }
                RowReader::Bytes(reader) => {
                    let (block, values) = self.byte_rows(reader, &ids)?;
                    rows_staging.upload(block.as_slice(), at)?;
                    values
                }
                RowReader::Turbo(reader) => {
                    let (block, values) = self.turbo_rows(reader, &ids)?;
                    rows_staging.upload(block.as_slice(), at)?;
                    values
                }
            };
            values_staging.upload(values.as_bytes(), start * VALUE_BYTES)?;
            Ok(())
        })
    }

    /// The rows of `ids` as half floats, and their values.
    fn half_rows(
        &self,
        reader: &dyn F32VectorReader,
        form: F32ScoreForm,
        ids: &[PointOffsetType],
        loss: &HalfLoss,
    ) -> Result<(Vec<u16>, Vec<Values>), UploadFailure> {
        let dim = reader.dim();
        let elements = self.format.elements();
        let mut block = vec![0u16; ids.len() * elements];
        let mut values = vec![Values::default(); ids.len()];
        // The vector as the GPU scores it: rounded to half floats.
        let mut rounded = vec![0.0f32; dim];
        let mut wrong_dim = false;
        let mut out_of_range = false;
        let (mut rows_lost, mut rows_norm) = (0.0f64, 0.0f64);
        // A row the reader skips would stay zero
        let mut delivered = 0;
        reader.for_each_in_batch(ids, &mut |i, vector, _| {
            delivered += 1;
            if vector.len() == dim {
                let halves: &mut [half::f16] = block[i * elements..][..dim].reinterpret_cast_mut();
                halves.convert_from_f32_slice(vector);
                halves.convert_to_f32_slice(&mut rounded);
                let (mut lost, mut norm) = (0.0f64, 0.0f64);
                for (rounded, value) in rounded.iter().zip(vector) {
                    out_of_range |= rounded.is_infinite() && value.is_finite();
                    let (rounded, value) = (f64::from(*rounded), f64::from(*value));
                    // A GPU may read a subnormal half float as zero
                    let read = if rounded.abs() < HALF_MIN_NORMAL {
                        0.0
                    } else {
                        rounded
                    };
                    lost += (read - value) * (read - value);
                    norm += value * value;
                }
                // Values too small for half floats round to zero, or to a few bits
                match form.metric {
                    F32Metric::CosineInvNorms => out_of_range |= lost > HALF_LOSS_SQ * norm,
                    F32Metric::Dot | F32Metric::Euclid => {}
                }
                // A vector with an infinite or NaN value is scored as it is
                if lost.is_finite() && norm.is_finite() {
                    rows_lost += lost;
                    rows_norm += norm;
                }
                values[i][0] = form.vector_value(&rounded);
            } else {
                wrong_dim = true;
            }
        })?;
        if wrong_dim {
            return Err(UploadFailure::Operation(OperationError::service_error(
                "a vector's length differs from the reader's dim",
            )));
        }
        if out_of_range {
            return Err(UploadFailure::OutOfRange);
        }
        loss.add(rows_lost, rows_norm);
        Self::check_delivered(delivered, ids.len())?;
        Ok((block, values))
    }

    /// The rows of `ids` as binary codes, and their values: zeros, since the score of two
    /// codes takes no per-vector value.
    fn bit_rows(
        &self,
        reader: &dyn BitCodeReader,
        ids: &[PointOffsetType],
    ) -> Result<(Vec<u8>, Vec<Values>), UploadFailure> {
        let code_bytes = reader.code_bytes();
        let row_bytes = self.row_bytes();
        let mut block = vec![0u8; ids.len() * row_bytes];
        let mut wrong_size = false;
        // A row the reader skips would stay zero
        let mut delivered = 0;
        reader.for_each_in_batch(ids, &mut |i, code| {
            delivered += 1;
            if code.len() == code_bytes && code_bytes <= row_bytes {
                block[i * row_bytes..][..code_bytes].copy_from_slice(code);
            } else {
                wrong_size = true;
            }
        })?;
        if wrong_size {
            return Err(UploadFailure::Operation(OperationError::service_error(
                "a code's size differs from the reader's",
            )));
        }
        Self::check_delivered(delivered, ids.len())?;
        Ok((block, vec![Values::default(); ids.len()]))
    }

    /// The rows of `ids` as scalar codes, and their values: the offsets the codes are stored
    /// with.
    fn byte_rows(
        &self,
        reader: &dyn ByteCodeReader,
        ids: &[PointOffsetType],
    ) -> Result<(Vec<u8>, Vec<Values>), UploadFailure> {
        let dim = reader.dim();
        let row_bytes = self.row_bytes();
        let mut block = vec![0u8; ids.len() * row_bytes];
        let mut values = vec![Values::default(); ids.len()];
        let mut wrong_size = false;
        // A row the reader skips would stay zero
        let mut delivered = 0;
        reader.for_each_in_batch(ids, &mut |i, code, offset| {
            delivered += 1;
            if code.len() == dim && dim <= row_bytes {
                block[i * row_bytes..][..dim].copy_from_slice(code);
                values[i][0] = offset;
            } else {
                wrong_size = true;
            }
        })?;
        if wrong_size {
            return Err(UploadFailure::Operation(OperationError::service_error(
                "a code's size differs from the reader's",
            )));
        }
        Self::check_delivered(delivered, ids.len())?;
        Ok((block, values))
    }

    /// The rows of `ids` as TurboQuant's matrix scorer multiplies them, and their values:
    /// scale, squared length, and correction.
    fn turbo_rows(
        &self,
        reader: &dyn TurboRowReader,
        ids: &[PointOffsetType],
    ) -> Result<(Vec<u8>, Vec<Values>), UploadFailure> {
        let stored_bytes = match self.format {
            RowFormat::Bits {
                bits: _,
                code_bytes,
            } => code_bytes,
            RowFormat::Bytes { dim } => dim,
            RowFormat::Halves { dim: _ } => {
                return Err(UploadFailure::Operation(OperationError::service_error(
                    "TurboQuant rows are bits or bytes",
                )));
            }
        };
        let row_bytes = self.row_bytes();
        let mut block = vec![0u8; ids.len() * row_bytes];
        let mut values = vec![Values::default(); ids.len()];
        let mut wrong_size = false;
        // A row the reader skips would stay zero
        let mut delivered = 0;
        reader.for_each_in_batch(ids, &mut |i, row, row_values| {
            delivered += 1;
            if row.len() == stored_bytes && stored_bytes <= row_bytes {
                block[i * row_bytes..][..stored_bytes].copy_from_slice(row);
                values[i] = [
                    row_values.scale,
                    row_values.l2_sq,
                    row_values.correction,
                    0.0,
                ];
            } else {
                wrong_size = true;
            }
        })?;
        if wrong_size {
            return Err(UploadFailure::Operation(OperationError::service_error(
                "a row's size differs from the reader's",
            )));
        }
        Self::check_delivered(delivered, ids.len())?;
        Ok((block, values))
    }

    fn check_delivered(delivered: usize, rows: usize) -> Result<(), UploadFailure> {
        if delivered == rows {
            Ok(())
        } else {
            Err(UploadFailure::Operation(OperationError::service_error(
                format!("the reader delivered {delivered} vectors of {rows}"),
            )))
        }
    }

    pub fn device(&self) -> &Arc<gpu::Device> {
        &self.device
    }

    pub fn score(&self) -> &RowScore {
        &self.score
    }

    /// Stored vectors, deleted included.
    pub fn count(&self) -> usize {
        self.count
    }

    pub fn format(&self) -> RowFormat {
        self.format
    }

    pub fn row_bytes(&self) -> usize {
        self.format.row_bytes()
    }

    /// Pieces of 8 bytes per row, as the kernels read them.
    pub fn row_pieces(&self) -> usize {
        self.format.row_pieces()
    }

    /// The bytes of a row of `dim` half floats, zero-padded to a multiple of `STAGE_FLOATS`.
    #[cfg(test)]
    #[must_use]
    pub fn row_bytes_of_dim(dim: usize) -> usize {
        RowFormat::Halves { dim }.row_bytes()
    }

    pub fn rows_per_buffer(&self) -> usize {
        self.rows_per_buffer
    }

    pub fn buffers(&self) -> &[Arc<gpu::Buffer>] {
        &self.buffers
    }

    /// [`VALUE_FLOATS`] per vector: first what its score form takes (0.0 for Dot), or for
    /// scalar codes the offset of the code; for TurboQuant the scale, squared length, and
    /// correction.
    pub fn values(&self) -> &Arc<gpu::Buffer> {
        &self.values
    }

    /// The share minus the vectors and the values.
    pub fn working_budget_bytes(&self) -> u64 {
        self.working_budget_bytes
    }

    pub fn max_buffer_bytes(&self) -> u64 {
        self.max_buffer_bytes
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};
    use rand_distr::StandardNormal;
    use rstest::rstest;

    use super::*;
    use crate::data_types::vectors::VectorRef;
    use crate::index::hnsw_index::gpu::pipnn::test_util::{
        download_row, download_row_bytes, stored, test_device, unlimited, vectors_from_rows,
    };
    use crate::types::{Distance, QuantizationConfig, ScalarQuantizationConfig};
    use crate::vector_storage::dense::volatile_dense_vector_storage::{
        new_volatile_dense_byte_vector_storage, new_volatile_dense_vector_storage,
    };
    use crate::vector_storage::quantized::quantized_vectors::{
        QuantizedVectors, QuantizedVectorsStorageType,
    };
    use crate::vector_storage::{VectorStorage as _, VectorStorageEnum};

    const POINTS: usize = 1300;

    enum Kind {
        F32Euclid,
        U8Cosine,
        ScalarDot,
    }

    #[expect(deprecated, reason = "always_ram")]
    fn scalar_config() -> QuantizationConfig {
        ScalarQuantizationConfig {
            r#type: Default::default(),
            quantile: None,
            always_ram: None,
            memory: None,
        }
        .into()
    }

    fn storage_of(kind: &Kind, dim: usize) -> VectorStorageEnum {
        let mut rng = StdRng::seed_from_u64(7);
        let mut storage = match kind {
            Kind::F32Euclid => new_volatile_dense_vector_storage(dim, Distance::Euclid),
            Kind::U8Cosine => new_volatile_dense_byte_vector_storage(dim, Distance::Cosine),
            Kind::ScalarDot => new_volatile_dense_vector_storage(dim, Distance::Dot),
        };
        for id in 0..POINTS {
            let vector: Vec<f32> = match kind {
                Kind::U8Cosine => (0..dim).map(|_| rng.random_range(1..=255) as f32).collect(),
                Kind::F32Euclid | Kind::ScalarDot => {
                    (0..dim).map(|_| rng.sample(StandardNormal)).collect()
                }
            };
            storage
                .insert_vector(id as PointOffsetType, VectorRef::from(&vector))
                .unwrap();
        }
        storage
    }

    #[rstest]
    #[case::f32_euclid(Kind::F32Euclid, 37)]
    #[case::u8_cosine(Kind::U8Cosine, 1)]
    fn uploads_rows_as_the_reader_reads_them(#[case] kind: Kind, #[case] stored_dim: usize) {
        let storage = storage_of(&kind, stored_dim);
        let source = IndexBuildVectors::Original(&storage);

        let vectors = GpuBuildVectors::new(
            source,
            test_device(),
            unlimited(),
            0,
            &AtomicBool::new(false),
        )
        .unwrap()
        .expect("the vectors fit");
        assert_eq!(vectors.count(), POINTS);

        let reader = source.f32_reader().unwrap();
        let dim = reader.dim();
        assert_eq!(dim, stored_dim);
        assert_eq!(
            vectors.format().elements(),
            dim.next_multiple_of(STAGE_FLOATS)
        );
        let form = source.f32_score_form().unwrap();
        let ids: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        let mut expected = vec![Vec::new(); POINTS];
        reader
            .for_each_in_batch(&ids, &mut |i, vector, _| expected[i] = vector.to_vec())
            .unwrap();
        for (id, want) in expected.iter().enumerate() {
            // Rounded to half floats, and the value is that of the rounded vector.
            let want: Vec<f32> = want.iter().map(|&x| stored(x)).collect();
            let (row, value) = download_row(&vectors, id);
            assert_eq!(&row[..dim], want.as_slice(), "row {id}");
            assert!(row[dim..].iter().all(|&x| x == 0.0), "padding of row {id}");
            assert_eq!(value, form.vector_value(&want), "value {id}");
        }
    }

    /// Scalar quantization is uploaded as its codes, padding included, with the offset of
    /// each code as its value.
    #[test]
    fn uploads_scalar_codes_as_they_are_stored() {
        let stored_dim = 100;
        let storage = storage_of(&Kind::ScalarDot, stored_dim);
        let dir = tempfile::tempdir().unwrap();
        let quantized = QuantizedVectors::create(
            &storage,
            &scalar_config(),
            QuantizedVectorsStorageType::Immutable,
            dir.path(),
            1,
            &AtomicBool::new(false),
        )
        .unwrap();
        let source = IndexBuildVectors::Quantized(&quantized);

        let vectors = GpuBuildVectors::new(
            source,
            test_device(),
            unlimited(),
            0,
            &AtomicBool::new(false),
        )
        .unwrap()
        .expect("the vectors fit");
        assert_eq!(vectors.count(), POINTS);

        let reader = source.byte_code_reader().unwrap();
        // The quantizer pads its codes
        let dim = reader.dim();
        assert!(dim >= stored_dim);
        assert_eq!(vectors.format(), RowFormat::Bytes { dim },);
        assert_eq!(vectors.score(), &RowScore::Scalar(reader.score()));
        let ids: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        let mut expected = vec![(Vec::new(), 0.0); POINTS];
        reader
            .for_each_in_batch(&ids, &mut |i, code, offset| {
                expected[i] = (code.to_vec(), offset);
            })
            .unwrap();
        for (id, (code, offset)) in expected.iter().enumerate() {
            let (row, value) = download_row_bytes(&vectors, id);
            assert_eq!(&row[..dim], code.as_slice(), "row {id}");
            assert!(row[dim..].iter().all(|&x| x == 0), "padding of row {id}");
            assert_eq!(value, *offset, "value {id}");
        }
    }

    #[test]
    fn splits_rows_over_buffers() {
        let rows: Vec<Vec<f32>> = (0..10)
            .map(|id| (0..20).map(|j| (id * 100 + j) as f32).collect())
            .collect();
        let form = F32ScoreForm {
            metric: F32Metric::Euclid,
            offset: 0.0,
        };
        let row_bytes = 32 * size_of::<half::f16>();
        let limits = VramLimits {
            max_buffer_bytes: 3 * row_bytes as u64 + 1,
            ..unlimited()
        };
        let vectors = vectors_from_rows(&rows, form, limits);
        assert_eq!(vectors.rows_per_buffer(), 3);
        let sizes: Vec<usize> = vectors.buffers().iter().map(|b| b.size()).collect();
        assert_eq!(sizes, [3, 3, 3, 1].map(|rows| rows * row_bytes));
        for id in [2, 3, 5, 6, 9] {
            let (row, value) = download_row(&vectors, id);
            assert_eq!(&row[..20], rows[id].as_slice());
            assert!(row[20..].iter().all(|&x| x == 0.0));
            assert_eq!(value, form.vector_value(&rows[id]));
        }
    }

    /// A finite value that no half float holds leaves the build to the CPU; an infinite or NaN
    /// one is stored as it is.
    #[test]
    fn values_beyond_half_floats_give_none() {
        let form = F32ScoreForm {
            metric: F32Metric::Dot,
            offset: 0.0,
        };
        let upload = |value: f32| {
            let rows = vec![vec![1.0, value, 3.0]; 4];
            GpuBuildVectors::from_rows(
                RowReader::Halves(
                    &crate::index::hnsw_index::gpu::pipnn::test_util::RowsReader(&rows),
                    form,
                ),
                test_device(),
                unlimited(),
                0,
                &AtomicBool::new(false),
            )
            .unwrap()
        };
        assert!(upload(65504.0).is_some());
        assert!(upload(1e5).is_none());
        assert!(upload(-1e5).is_none());
        assert!(upload(f32::INFINITY).is_some());
        assert!(upload(f32::NAN).is_some());
    }

    /// A vector of values below what half floats hold, which would be scored as about zero,
    /// leaves the build to the CPU; values that small beside ordinary ones don't.
    #[test]
    fn values_below_half_floats_give_none() {
        let form = F32ScoreForm {
            metric: F32Metric::Dot,
            offset: 0.0,
        };
        let upload_rows = |rows: Vec<Vec<f32>>, metric: F32Metric| {
            GpuBuildVectors::from_rows(
                RowReader::Halves(
                    &crate::index::hnsw_index::gpu::pipnn::test_util::RowsReader(&rows),
                    F32ScoreForm {
                        metric,
                        offset: form.offset,
                    },
                ),
                test_device(),
                unlimited(),
                0,
                &AtomicBool::new(false),
            )
            .unwrap()
        };
        let upload = |row: [f32; 3]| upload_rows(vec![row.to_vec(); 4], form.metric);
        assert!(upload([1e-9, -2e-9, 3e-9]).is_none());
        // Subnormal half floats: a few bits each
        assert!(upload([1e-6, -2e-6, 3e-6]).is_none());
        // Subnormal half floats that are exact: a GPU may still read them as zeros
        assert!(upload([2f32.powi(-20), 2f32.powi(-19), -2f32.powi(-18)]).is_none());
        // The least normal half float is kept
        assert!(upload([2f32.powi(-14), 2f32.powi(-13), -2f32.powi(-12)]).is_some());
        // Squares below f32
        assert!(upload([1e-25, -2e-25, 3e-25]).is_none());
        assert!(upload([1.0, 1e-9, -3.0]).is_some());
        assert!(upload([1e-3, -2e-3, 3e-3]).is_some());
        assert!(upload([0.0, 0.0, 0.0]).is_some());

        // A tiny vector among ordinary ones loses nothing next to them, unless the score
        // divides by its length
        let mixed = || {
            vec![
                vec![1.0, 2.0, 3.0],
                vec![1e-6, -2e-6, 3e-6],
                vec![-1.0, 0.5, 2.0],
            ]
        };
        assert!(upload_rows(mixed(), F32Metric::Dot).is_some());
        assert!(upload_rows(mixed(), F32Metric::Euclid).is_some());
        assert!(upload_rows(mixed(), F32Metric::CosineInvNorms).is_none());

        // Wherever the tiny vector is among the read tasks, and whatever else is there
        let mut many = vec![vec![1.0, 2.0, 3.0]; 2 * TASK_ROWS];
        many.push(vec![1e-6, -2e-6, 3e-6]);
        assert!(upload_rows(many, F32Metric::Dot).is_some());
        let mut tiny = vec![vec![1e-6, -2e-6, 3e-6]; TASK_ROWS];
        tiny.push(vec![f32::NAN, 1.0, f32::INFINITY]);
        assert!(upload_rows(tiny, F32Metric::Dot).is_none());
    }

    #[test]
    fn too_little_vram_gives_none() {
        let storage = storage_of(&Kind::F32Euclid, 37);
        let source = IndexBuildVectors::Original(&storage);
        let stopped = AtomicBool::new(false);
        let padded_row_bytes = 48 * size_of::<half::f16>();
        let needed = POINTS as u64 * (padded_row_bytes + VALUE_BYTES) as u64 + 1000;
        let new = |limits: VramLimits| {
            GpuBuildVectors::new(source, test_device(), limits, 1000, &stopped).unwrap()
        };

        let fits = VramLimits {
            share_bytes: needed,
            ..unlimited()
        };
        let vectors = new(fits).expect("fits exactly");
        let buffers = vectors.buffers().len();

        let below = VramLimits {
            share_bytes: needed - 1,
            ..unlimited()
        };
        assert!(new(below).is_none());

        let few_bindings = VramLimits {
            max_storage_bindings: buffers + OTHER_STORAGE_BINDINGS - 1,
            ..unlimited()
        };
        assert!(new(few_bindings).is_none());
    }

    #[test]
    fn stops_during_upload() {
        let storage = storage_of(&Kind::F32Euclid, 37);
        let stopped = AtomicBool::new(false);
        stopped.store(true, Ordering::Relaxed);
        let result = GpuBuildVectors::new(
            IndexBuildVectors::Original(&storage),
            test_device(),
            unlimited(),
            0,
            &stopped,
        );
        assert!(matches!(result, Err(OperationError::Cancelled { .. })));
    }
}
