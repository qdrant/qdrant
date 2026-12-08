//! One prune launch: a batch of points pruned on the GPU against the resident vectors.
//!
//! The launcher's buffers hold `batch_points` points of `max_candidates` candidates, allocated
//! once. A batch is uploaded in its own submission (`lib/gpu` has no transfer-to-compute
//! barrier); one compute submission then prunes each point, reading its candidates' vectors
//! from the vector buffers, and copies the picked positions into a host-visible buffer. The host checks each
//! position and maps it to the id it uploaded, on the current rayon pool.

use std::sync::Arc;

use common::types::PointOffsetType;
use rayon::prelude::*;

use super::launch::Dispatch;
use super::layout::{HostMirror, MIN_BUFFER_BYTES, word};
use super::prune_kernels::{PRUNE_BINDINGS, PruneBinding, PruneKernels};
use super::vectors::GpuBuildVectors;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::gpu::GPU_TIMEOUT;
use crate::index::hnsw_index::pipnn::prune_backend::PruneBatch;
use crate::vector_storage::matrix_scorer::NO_PICK;

/// Words of the prune's parameters: candidates, points, `level_m`, 0. As `Params` in
/// `pipnn_common.comp` with `PIPNN_PRUNE`.
const PARAMS_WORDS: usize = 4;

/// Most candidate slots of a batch: 65,536 points of 64 candidates. The device would take
/// more, but the host builds the next batch while the device prunes one (see `pipnn::prune`),
/// so only the first batch of a level is waited for, and the build's progress and its stop
/// flag advance per batch. A batch costs two submissions, far below what its points do.
const MAX_BATCH_CANDIDATES: usize = 1 << 22;

/// Where a prune buffer has a host-visible twin of its size.
fn host_mirror(binding: PruneBinding) -> HostMirror {
    match binding {
        PruneBinding::Candidates
        | PruneBinding::Params
        | PruneBinding::Firsts
        | PruneBinding::Scores => HostMirror::Upload,
        PruneBinding::Links => HostMirror::Download,
        PruneBinding::Values => HostMirror::None,
    }
}

/// The bytes of a prune buffer of `bytes` and of its host-visible twin, if it has one.
fn with_host_mirror(binding: PruneBinding, bytes: u64) -> u64 {
    match host_mirror(binding) {
        HostMirror::None => bytes,
        HostMirror::Upload | HostMirror::Download => bytes.saturating_mul(2),
    }
}

/// What one prune launch may hold, computed without the GPU: every buffer ≤ max_buffer_bytes,
/// their sum with the host-visible twins ≤ budget_bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PruneCapacity {
    max_buffer_bytes: u64,
    budget_bytes: u64,
    max_candidates: usize,
    level_m: usize,
}

impl PruneCapacity {
    #[must_use]
    pub fn new(
        max_buffer_bytes: u64,
        budget_bytes: u64,
        max_candidates: usize,
        level_m: usize,
    ) -> Self {
        Self {
            max_buffer_bytes,
            budget_bytes,
            max_candidates,
            level_m,
        }
    }

    /// The capacity of a launch on `vectors`: their largest buffer, their working budget.
    #[must_use]
    pub fn of(vectors: &GpuBuildVectors, max_candidates: usize, level_m: usize) -> Self {
        Self::new(
            vectors.max_buffer_bytes(),
            vectors.working_budget_bytes(),
            max_candidates,
            level_m,
        )
    }

    /// Bytes of the buffer at `binding` for `points` points (`None` for the vectors' values,
    /// which aren't one).
    fn buffer_bytes(&self, binding: PruneBinding, points: usize) -> Option<u64> {
        let word = size_of::<u32>() as u64;
        let points = points as u64;
        let candidates = points.saturating_mul(self.max_candidates as u64);
        let bytes = match binding {
            PruneBinding::Values => return None,
            PruneBinding::Candidates | PruneBinding::Scores => candidates.saturating_mul(word),
            PruneBinding::Params => PARAMS_WORDS as u64 * word,
            PruneBinding::Firsts => points.saturating_add(1).saturating_mul(word),
            PruneBinding::Links => points
                .saturating_mul(self.level_m as u64)
                .saturating_mul(word),
        };
        Some(bytes.max(MIN_BUFFER_BYTES))
    }

    /// (largest launch buffer, all launch buffers with their host twins) in bytes for `points`
    /// points of `max_candidates` candidates: candidate ids and scores 4 B per slot; firsts 4 B
    /// per point + 4; links 4 B × level_m per point; params 16 B; each at least
    /// MIN_BUFFER_BYTES; host twins of the candidates, scores, firsts, params (upload) and
    /// links (download).
    #[must_use]
    pub fn bytes(&self, points: usize) -> (u64, u64) {
        PruneBinding::ALL
            .into_iter()
            .filter_map(|binding| Some((binding, self.buffer_bytes(binding, points)?)))
            .fold((0, 0), |(largest, total), (binding, bytes)| {
                (
                    largest.max(bytes),
                    total.saturating_add(with_host_mirror(binding, bytes)),
                )
            })
    }

    fn fits(&self, points: usize) -> bool {
        let (largest, total) = self.bytes(points);
        largest <= self.max_buffer_bytes && total <= self.budget_bytes
    }

    /// Most points whose buffers fit: largest ≤ max_buffer_bytes, all ≤ budget, and at most
    /// MAX_BATCH_CANDIDATES candidate slots. 0 if one point doesn't fit. A binary search up to
    /// the bound of the candidates' buffers.
    #[must_use]
    pub fn max_points(&self) -> usize {
        if !self.fits(1) {
            return 0;
        }
        // The bound of the candidates' buffers (4 B per slot), or the starts' (4 B per point)
        // without candidates. Every buffer grows with the points, so the points that fit are a
        // prefix: the most are in `fitting..=above`.
        let per_point = (self.max_candidates.max(1) as u64).saturating_mul(size_of::<u32>() as u64);
        let most = usize::try_from(self.max_buffer_bytes / per_point).unwrap_or(usize::MAX);
        let (mut fitting, mut above) = (
            1,
            most.min(MAX_BATCH_CANDIDATES / self.max_candidates.max(1))
                .max(1),
        );
        while fitting < above {
            let middle = fitting + (above - fitting).div_ceil(2);
            if self.fits(middle) {
                fitting = middle;
            } else {
                above = middle - 1;
            }
        }
        fitting
    }
}

/// The links of a batch's points as the kernel picked them: `level_m` positions per point into
/// its candidates, in selection order, `NO_PICK` padded.
#[derive(Debug)]
pub(crate) struct PrunePicks {
    level_m: usize,
    positions: Vec<u32>,
}

impl PrunePicks {
    /// Each point's candidates at the picked positions. Err if a position isn't below the
    /// point's candidate count, positions don't strictly rise, a pick follows a NO_PICK, or a point
    /// with candidates (and `level_m` ≥ 1) doesn't start with position 0: its first candidate is
    /// always selected.
    pub fn links(&self, batch: &PruneBatch) -> OperationResult<Vec<Vec<PointOffsetType>>> {
        let level_m = self.level_m;
        let points = batch.points();
        if batch.level_m() != level_m
            || batch.points().checked_mul(level_m) != Some(self.positions.len())
        {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: {} prune picks of {level_m} per point for {points} points of {}",
                self.positions.len(),
                batch.level_m(),
            )));
        }
        (0..points)
            .into_par_iter()
            .map(|i| {
                let (ids, _) = batch.candidates(i);
                let slots = &self.positions[i * level_m..(i + 1) * level_m];
                let picked = slots
                    .iter()
                    .position(|&position| position == NO_PICK)
                    .unwrap_or(level_m);
                let (picks, rest) = slots.split_at(picked);
                let first_missing = !ids.is_empty() && picks.first() != Some(&0);
                if rest.iter().any(|&position| position != NO_PICK)
                    || !picks.is_sorted_by(|a, b| a < b)
                    || first_missing
                {
                    return Err(OperationError::service_error(format!(
                        "GPU PiPNN: invalid prune picks {slots:?} of a point",
                    )));
                }
                picks
                    .iter()
                    .map(|&position| {
                        ids.get(position as usize).copied().ok_or_else(|| {
                            OperationError::service_error(format!(
                                "GPU PiPNN: prune pick {position} of a point of {} candidates",
                                ids.len(),
                            ))
                        })
                    })
                    .collect()
            })
            .collect()
    }
}

pub(crate) struct PruneLauncher {
    vectors: Arc<GpuBuildVectors>,
    kernels: Arc<PruneKernels>,
    /// One context for every launch.
    context: gpu::Context,
    buffers: PruneBuffers,
    /// Most points of a batch.
    batch_points: usize,
    /// Most candidates of a point, at most `kernels.slots()`.
    max_candidates: usize,
    level_m: usize,
    /// Most workgroups along x of a dispatch: maxComputeWorkGroupCount[0], or less in tests.
    max_dispatch_width: usize,
}

impl PruneLauncher {
    /// Allocates the buffers of `batch_points` (≥ 1) points of at most `max_candidates`
    /// (≤ kernels.slots()) candidates and `level_m` links, once, and their descriptor set.
    /// Err if they exceed the largest buffer or the working budget of `vectors`, or on a GPU
    /// error.
    pub fn new(
        vectors: Arc<GpuBuildVectors>,
        kernels: Arc<PruneKernels>,
        batch_points: usize,
        max_candidates: usize,
        level_m: usize,
    ) -> OperationResult<Self> {
        if batch_points == 0 || max_candidates > kernels.slots() {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: a prune launcher of {batch_points} points of {max_candidates} \
                 candidates on kernels of {} slots",
                kernels.slots(),
            )));
        }
        let capacity = PruneCapacity::of(&vectors, max_candidates, level_m);
        let (largest, total) = capacity.bytes(batch_points);
        if largest > vectors.max_buffer_bytes() || total > vectors.working_budget_bytes() {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: the prune buffers of {batch_points} points ({total} bytes, the \
                 largest {largest}) exceed the limits",
            )));
        }
        let buffers = PruneBuffers::new(&vectors, &kernels, &capacity, batch_points)?;
        let context = gpu::Context::new(vectors.device().clone())?;
        Ok(Self {
            vectors,
            kernels,
            context,
            buffers,
            batch_points,
            max_candidates,
            level_m,
            max_dispatch_width: usize::MAX,
        })
    }

    /// Prunes one batch: upload in its own submission, then prune → barrier → copy the links
    /// to the host twin, one submission, `wait_finish(GPU_TIMEOUT)`.
    /// A batch without points gives empty picks without a launch. Err without running for
    /// more than `batch_points` points, a point with more than `max_candidates` candidates,
    /// another `level_m`, a candidate id ≥ `vectors.count()`, or an offset beyond 32 bits; Err
    /// on any GPU error. Don't run again after an Err: a submission that timed out may still be
    /// pending in its context.
    pub fn run(&mut self, batch: &PruneBatch) -> OperationResult<PrunePicks> {
        let data = self.prune_data(batch)?;
        let points = batch.points();
        if points == 0 {
            return Ok(PrunePicks {
                level_m: self.level_m,
                positions: Vec::new(),
            });
        }
        let dispatch = Dispatch {
            width: self.vectors.device().max_compute_work_group_count()[0]
                .min(self.max_dispatch_width)
                .max(1),
        };
        self.buffers.upload(&mut self.context, batch, &data)?;
        self.buffers.prune(
            &mut self.context,
            &self.kernels,
            points,
            points * self.level_m,
            dispatch,
        )?;
        let positions = self
            .buffers
            .host(PruneBinding::Links)?
            .download_vec(0, points * self.level_m)?;
        Ok(PrunePicks {
            level_m: self.level_m,
            positions,
        })
    }

    /// Tests only: dispatches wider than `groups` workgroups go into two dimensions.
    #[cfg(test)]
    pub fn set_max_dispatch_width(&mut self, groups: usize) {
        self.max_dispatch_width = groups;
    }

    /// Checks `batch` against the launcher, and what it uploads besides its ids and scores.
    fn prune_data(&self, batch: &PruneBatch) -> OperationResult<PruneData> {
        let points = batch.points();
        if points > self.batch_points || batch.level_m() != self.level_m {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: a prune batch of {points} points of {} links on a launcher of {} \
                 points of {} links",
                batch.level_m(),
                self.batch_points,
                self.level_m,
            )));
        }
        if let Some(i) = (0..points).find(|&i| batch.candidates(i).0.len() > self.max_candidates) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: a point of a prune batch has {} candidates, the launcher takes {}",
                batch.candidates(i).0.len(),
                self.max_candidates,
            )));
        }
        if let Some(&id) = batch
            .ids()
            .iter()
            .find(|&&id| id as usize >= self.vectors.count())
        {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: candidate {id} of a prune batch is past the {} stored vectors",
                self.vectors.count(),
            )));
        }
        let firsts = batch
            .firsts()
            .iter()
            .map(|&first| word(first))
            .collect::<OperationResult<Vec<u32>>>()?;
        let params = [
            word(batch.ids().len())?,
            word(points)?,
            word(self.level_m)?,
            0,
        ];
        Ok(PruneData { firsts, params })
    }
}

/// What a batch uploads besides its candidate ids and scores, as the kernels read it.
struct PruneData {
    firsts: Vec<u32>,
    params: [u32; PARAMS_WORDS],
}

/// The buffers of a prune launcher, by binding, and the descriptor set that binds them.
struct PruneBuffers {
    /// A device buffer per binding, the vectors' values at `PruneBinding::Values`.
    device: Vec<Arc<gpu::Buffer>>,
    /// The host-visible twin of each binding that has one.
    host: Vec<Option<Arc<gpu::Buffer>>>,
    descriptor_set: Arc<gpu::DescriptorSet>,
}

impl PruneBuffers {
    fn new(
        vectors: &GpuBuildVectors,
        kernels: &PruneKernels,
        capacity: &PruneCapacity,
        points: usize,
    ) -> OperationResult<Self> {
        let gpu_device = vectors.device();
        let mut device = Vec::with_capacity(PRUNE_BINDINGS);
        let mut host = Vec::with_capacity(PRUNE_BINDINGS);
        for binding in PruneBinding::ALL {
            let Some(bytes) = capacity.buffer_bytes(binding, points) else {
                device.push(vectors.values().clone());
                host.push(None);
                continue;
            };
            let bytes = usize::try_from(bytes).map_err(|_| {
                OperationError::service_error("GPU PiPNN: a prune buffer exceeds the address space")
            })?;
            let name = format!("PiPNN prune {binding:?}");
            let new = |name: String, buffer_type| {
                gpu::Buffer::new(gpu_device.clone(), name, buffer_type, bytes)
            };
            device.push(new(name.clone(), gpu::BufferType::Storage)?);
            host.push(match host_mirror(binding) {
                HostMirror::None => None,
                HostMirror::Upload => {
                    Some(new(format!("{name} upload"), gpu::BufferType::CpuToGpu)?)
                }
                HostMirror::Download => {
                    Some(new(format!("{name} download"), gpu::BufferType::GpuToCpu)?)
                }
            });
        }

        let mut builder = gpu::DescriptorSet::builder(kernels.layout().clone());
        for (index, buffer) in device.iter().enumerate() {
            builder = builder.add_storage_buffer(index, buffer.clone());
        }
        for (b, buffer) in vectors.buffers().iter().enumerate() {
            builder = builder.add_storage_buffer(PRUNE_BINDINGS + b, buffer.clone());
        }
        Ok(Self {
            device,
            host,
            descriptor_set: builder.build()?,
        })
    }

    fn device(&self, binding: PruneBinding) -> &Arc<gpu::Buffer> {
        &self.device[binding.index()]
    }

    fn host(&self, binding: PruneBinding) -> OperationResult<&Arc<gpu::Buffer>> {
        self.host[binding.index()].as_ref().ok_or_else(|| {
            OperationError::service_error(format!(
                "GPU PiPNN: no host buffer for the prune's {binding:?}",
            ))
        })
    }

    /// Uploads the batch's candidates, their scores, the starts, and the parameters, in its own
    /// submission.
    fn upload(
        &self,
        context: &mut gpu::Context,
        batch: &PruneBatch,
        data: &PruneData,
    ) -> OperationResult<()> {
        self.upload_words(context, PruneBinding::Candidates, batch.ids())?;
        self.upload_words(context, PruneBinding::Scores, batch.scores())?;
        self.upload_words(context, PruneBinding::Firsts, &data.firsts)?;
        self.upload_words(context, PruneBinding::Params, &data.params)?;
        context.run()?;
        context.wait_finish(GPU_TIMEOUT)?;
        Ok(())
    }

    /// Writes `words` into the host twin of `binding` and records the copy into its buffer.
    fn upload_words<T>(
        &self,
        context: &mut gpu::Context,
        binding: PruneBinding,
        words: &[T],
    ) -> OperationResult<()>
    where
        T: zerocopy::IntoBytes + zerocopy::Immutable,
    {
        let staging = self.host(binding)?;
        staging.upload(words, 0)?;
        context.copy_gpu_buffer(
            staging.clone(),
            self.device(binding).clone(),
            0,
            0,
            size_of_val(words),
        )?;
        Ok(())
    }

    /// Prunes `points` points and copies their `positions` into the host twin of the links, in
    /// one submission.
    fn prune(
        &self,
        context: &mut gpu::Context,
        kernels: &PruneKernels,
        points: usize,
        positions: usize,
        dispatch: Dispatch,
    ) -> OperationResult<()> {
        let set = std::slice::from_ref(&self.descriptor_set);
        context.bind_pipeline(kernels.prune_pipeline().clone(), set)?;
        dispatch.groups(context, points)?;
        let links = self.device(PruneBinding::Links);
        context.barrier_buffers(std::slice::from_ref(links))?;
        context.copy_gpu_buffer(
            links.clone(),
            self.host(PruneBinding::Links)?.clone(),
            0,
            0,
            positions * size_of::<u32>(),
        )?;
        context.run()?;
        context.wait_finish(GPU_TIMEOUT)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common::types::{PointOffsetType, ScoredPointOffset};
    use rand::SeedableRng as _;
    use rand::rngs::StdRng;
    use rstest::rstest;

    use super::*;
    use crate::index::hnsw_index::gpu::pipnn::prune_kernels::{
        PruneKernels, prune_fits_device, prune_slots,
    };
    use crate::index::hnsw_index::gpu::pipnn::rows::RowReader;
    use crate::index::hnsw_index::gpu::pipnn::test_util::{
        ByteRowsReader, CandidateScores, IntegerData, PRUNE_POINTS, SignRowsReader, TestRows,
        candidate_lists, dot, unlimited, vectors_from_test_rows,
    };
    use crate::index::hnsw_index::gpu::pipnn::vectors::{GpuBuildVectors, VramLimits};
    use crate::index::hnsw_index::pipnn::prune_backend::{PruneBatch, heuristic_links};
    use crate::index::hnsw_index::pipnn::vectors::{F32Metric, F32ScoreForm};
    use crate::vector_storage::matrix_scorer::NO_PICK;

    #[test]
    fn capacity_fits_its_limits() {
        // (max buffer bytes, budget bytes, max candidates, level_m), and the points where the
        // case is pinned
        let cases = [
            (
                PruneCapacity::new(4_294_967_295, 15_000_000_000, 64, 32),
                Some(MAX_BATCH_CANDIDATES / 64),
            ),
            (PruneCapacity::new(1 << 20, 1 << 20, 40, 4), None),
            (
                PruneCapacity::new(2 * 64 * 4 - 1, u64::MAX, 64, 32),
                Some(1),
            ),
            (PruneCapacity::new(1 << 32, 100, 64, 32), Some(0)),
        ];
        for (capacity, pinned) in cases {
            let PruneCapacity {
                max_buffer_bytes,
                budget_bytes,
                max_candidates,
                level_m: _,
            } = capacity;
            let points = capacity.max_points();
            if points > 0 {
                let (largest, total) = capacity.bytes(points);
                assert!(largest <= max_buffer_bytes, "{capacity:?}: {points} points");
                assert!(total <= budget_bytes, "{capacity:?}: {points} points");
            }
            let (largest, total) = capacity.bytes(points + 1);
            assert!(
                largest > max_buffer_bytes
                    || total > budget_bytes
                    || (points + 1) * max_candidates > MAX_BATCH_CANDIDATES,
                "{capacity:?}: {} points fit too",
                points + 1,
            );
            if let Some(pinned) = pinned {
                assert_eq!(points, pinned, "{capacity:?}");
            }
        }
    }

    #[test]
    fn bad_picks_are_errors() {
        let candidates = [7, 3, 12].map(|idx| ScoredPointOffset {
            idx,
            score: -(idx as f32),
        });
        let mut list = candidates.to_vec();
        list.sort_by(|a, b| b.score.total_cmp(&a.score));
        let ids: Vec<PointOffsetType> = list.iter().map(|candidate| candidate.idx).collect();
        let batch = PruneBatch::from_lists(vec![list, Vec::new()], 2);
        let picks = |positions: [u32; 4]| PrunePicks {
            level_m: 2,
            positions: positions.to_vec(),
        };

        assert_eq!(
            picks([0, 2, NO_PICK, NO_PICK]).links(&batch).unwrap(),
            vec![vec![ids[0], ids[2]], Vec::new()],
        );
        for positions in [
            // Not below the point's 3 candidates
            [3, NO_PICK, NO_PICK, NO_PICK],
            // Falling, repeated
            [1, 0, NO_PICK, NO_PICK],
            [1, 1, NO_PICK, NO_PICK],
            // A pick after NO_PICK
            [NO_PICK, 1, NO_PICK, NO_PICK],
            // The first candidate isn't picked
            [1, 2, NO_PICK, NO_PICK],
            [NO_PICK, NO_PICK, NO_PICK, NO_PICK],
            // A pick of a point without candidates
            [0, NO_PICK, 0, NO_PICK],
        ] {
            assert!(
                picks(positions).links(&batch).is_err(),
                "positions {positions:?}",
            );
        }
    }

    fn form(metric: F32Metric) -> F32ScoreForm {
        let offset = match metric {
            F32Metric::Dot => 37.0,
            F32Metric::CosineInvNorms | F32Metric::Euclid => 0.0,
        };
        F32ScoreForm { metric, offset }
    }

    /// Kernel against the CPU heuristic on the same batches, with pair scores of exact integer
    /// dot products: the links must be equal, ties included.
    #[rstest]
    #[case::dot_bq_like(
        F32Metric::Dot,
        IntegerData::PlusMinusOne,
        37,
        64,
        32,
        CandidateScores::Real,
        None
    )]
    #[case::binary_codes(
        F32Metric::Dot,
        IntegerData::SignBits,
        37,
        64,
        32,
        CandidateScores::Real,
        None
    )]
    // More than one stage of words, over 4 vector buffers
    #[case::binary_codes_split_buffers(
        F32Metric::Dot,
        IntegerData::SignBits,
        1100,
        48,
        16,
        CandidateScores::Real,
        Some(500)
    )]
    #[case::scalar_codes(
        F32Metric::Dot,
        IntegerData::CodeBytes,
        37,
        64,
        32,
        CandidateScores::Real,
        None
    )]
    // More than one stage of words, over 4 vector buffers
    #[case::scalar_codes_split_buffers(
        F32Metric::Euclid,
        IntegerData::CodeBytes,
        300,
        48,
        16,
        CandidateScores::Real,
        Some(500)
    )]
    #[case::cosine_u8_like(
        F32Metric::CosineInvNorms,
        IntegerData::ZeroToFifteen,
        300,
        64,
        16,
        CandidateScores::Real,
        None
    )]
    // At dim 1 there are only 7 distinct vectors: exact duplicates reach the tie rule, and a
    // point keeps at most 3 links.
    #[case::euclid_odd_slots(
        F32Metric::Euclid,
        IntegerData::MinusThreeToThree,
        1,
        40,
        2,
        CandidateScores::Real,
        None
    )]
    #[case::euclid_given_scores(
        F32Metric::Euclid,
        IntegerData::MinusThreeToThree,
        2,
        32,
        6,
        CandidateScores::Lattice,
        None
    )]
    // One point per batch, its candidates over 6 vector buffers: the fewest rows per buffer
    // whose bytes still hold the values of every row, which are one buffer
    #[case::dot_split_buffers(
        F32Metric::Dot,
        IntegerData::PlusMinusOne,
        37,
        64,
        32,
        CandidateScores::Real,
        Some(334)
    )]
    #[case::xhigh_slots(
        F32Metric::Euclid,
        IntegerData::MinusThreeToThree,
        37,
        96,
        32,
        CandidateScores::Real,
        None
    )]
    // The register blocks of 1 × 1 (16 slots) and 5 × 5 (80 slots) per invocation
    #[case::min_slots(
        F32Metric::Euclid,
        IntegerData::MinusThreeToThree,
        2,
        16,
        4,
        CandidateScores::Lattice,
        None
    )]
    #[case::odd_block_slots(
        F32Metric::Dot,
        IntegerData::PlusMinusOne,
        300,
        80,
        24,
        CandidateScores::Real,
        None
    )]
    // 128 slots need 65,536 B of shared memory: refused where a device has less (e.g. 48 KiB),
    // else the 8 × 8 register block against the CPU
    #[case::max_slots(
        F32Metric::Euclid,
        IntegerData::MinusThreeToThree,
        37,
        128,
        32,
        CandidateScores::Real,
        None
    )]
    fn gpu_prune_matches_the_cpu_heuristic(
        #[case] metric: F32Metric,
        #[case] data: IntegerData,
        #[case] dim: usize,
        #[case] max_candidates: usize,
        #[case] level_m: usize,
        #[case] scores: CandidateScores,
        #[case] max_buffer_rows: Option<usize>,
    ) {
        let mut rng = StdRng::seed_from_u64((dim * 1000 + max_candidates * 10 + level_m) as u64);
        let rows = data.prune_rows(dim, &mut rng);
        let form = form(metric);
        let values: Vec<f32> = rows.iter().map(|row| form.vector_value(row)).collect();
        let row_bytes = match data.test_rows() {
            TestRows::Halves => GpuBuildVectors::row_bytes_of_dim(dim),
            TestRows::Bits => RowReader::Bits(&SignRowsReader(&rows), form)
                .format()
                .row_bytes(),
            TestRows::Bytes => {
                let reader = ByteRowsReader { rows: &rows, form };
                RowReader::Bytes(&reader).format().row_bytes()
            }
        };
        let limits = match max_buffer_rows {
            Some(buffer_rows) => VramLimits {
                max_buffer_bytes: (buffer_rows * row_bytes) as u64 + 1,
                ..unlimited()
            },
            None => unlimited(),
        };
        let vectors = Arc::new(vectors_from_test_rows(
            data.test_rows(),
            &rows,
            form,
            limits,
        ));
        if let Some(buffer_rows) = max_buffer_rows {
            assert_eq!(vectors.buffers().len(), rows.len().div_ceil(buffer_rows));
        }
        let slots = prune_slots(max_candidates).unwrap();
        if !prune_fits_device(vectors.device(), slots) {
            assert!(PruneKernels::new(&vectors, slots).is_err());
            return;
        }
        let kernels = Arc::new(PruneKernels::new(&vectors, slots).unwrap());
        let batch_points = PruneCapacity::of(&vectors, max_candidates, level_m)
            .max_points()
            .min(150);
        let mut launcher =
            PruneLauncher::new(vectors, kernels, batch_points, max_candidates, level_m).unwrap();
        // Batches of more than 7 points dispatch in two dimensions
        launcher.set_max_dispatch_width(7);

        let lists = candidate_lists(&rows, &values, form, max_candidates, scores, &mut rng);
        let score = |a: PointOffsetType, b: PointOffsetType| {
            let (a, b) = (a as usize, b as usize);
            form.score(dot(&rows[a], &rows[b]), values[a], values[b])
        };
        let (mut dropped, mut full) = (false, false);
        for range in [0..150, 150..171, 171..PRUNE_POINTS] {
            for chunk in lists[range].chunks(batch_points) {
                let batch = PruneBatch::from_lists(chunk.to_vec(), level_m);
                let expected = heuristic_links(&batch, score);
                assert_eq!(
                    launcher.run(&batch).unwrap().links(&batch).unwrap(),
                    expected
                );
                for (i, links) in expected.iter().enumerate() {
                    dropped |= !batch.candidates(i).0.starts_with(links);
                    full |= links.len() == level_m;
                }
            }
        }
        assert!(dropped, "no point dropped a candidate");
        if level_m <= 6 {
            assert!(full, "no point reached level_m");
        }
    }
}
