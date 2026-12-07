//! One launch: a batch of jobs scored on the GPU against the resident vectors.
//!
//! The host lays the launch out ([`LaunchData`]) and uploads it in its own submission (`lib/gpu`
//! has no transfer-to-compute barrier); one compute submission then gathers the vectors into
//! the slab, scores the tiles, merges each row's partial lists, and copies the picks into
//! host-visible buffers. Nothing here touches rayon: a caller may hold a lock around it.

use std::sync::Arc;

use common::types::PointOffsetType;
use parking_lot::Mutex;
use zerocopy::FromBytes as _;

use super::capacity::LaunchCapacity;
use super::kernels::{Binding, Kernels, WORKGROUP};
use super::layout::{BufferBytes, HostMirror, LaunchCounts, LaunchData};
use super::vectors::{GpuBuildVectors, OTHER_STORAGE_BINDINGS};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::gpu::GPU_TIMEOUT;
use crate::vector_storage::matrix_scorer::{MatrixCols, NO_PICK, RawPicks};

#[derive(Clone, Copy, Debug)]
pub(crate) struct LaunchJob<'a> {
    pub rows: &'a [PointOffsetType],
    pub cols: MatrixCols<'a>,
}

/// The host-visible buffers one launch's picks are copied into.
struct ResultHost {
    cols: Arc<gpu::Buffer>,
    scores: Arc<gpu::Buffer>,
}

/// The result buffers no launch's picks hold: a launch takes one, its picks give it back.
type ResultHosts = Arc<Mutex<Vec<ResultHost>>>;

/// Picks of every row of a launch, job after job, `k` slots per row, `NO_PICK` padded,
/// columns as positions within the job's columns.
///
/// Read where the launch copied them, in host-visible buffers of their own: the next launch
/// copies into others, so a launch's picks stay readable while the next one runs. Dropping the
/// picks gives the buffers back to the launcher.
pub(crate) struct LaunchPicks {
    k: usize,
    /// `Some` until dropped.
    host: Option<ResultHost>,
    hosts: ResultHosts,
    /// Tests only: see [`Self::break_first_pick`].
    #[cfg(test)]
    broken_first_pick: bool,
}

impl Drop for LaunchPicks {
    fn drop(&mut self) {
        if let Some(host) = self.host.take() {
            self.hosts.lock().push(host);
        }
    }
}

impl LaunchPicks {
    /// Gives `f` rows `first_row..first_row + rows` of the launch, read in place. The buffers
    /// are locked while `f` runs.
    pub fn with_raw<R>(
        &self,
        first_row: usize,
        rows: usize,
        f: impl FnOnce(RawPicks<'_>) -> R,
    ) -> OperationResult<R> {
        let host = self
            .host
            .as_ref()
            .ok_or_else(|| OperationError::service_error("GPU PiPNN: picks without buffers"))?;
        let word = size_of::<u32>();
        let bytes = first_row * self.k * word..(first_row + rows) * self.k * word;
        let misaligned = || OperationError::service_error("GPU PiPNN: misaligned picks");
        let k = self.k;
        host.cols.read(bytes.clone(), |cols| {
            let cols = <[u32]>::ref_from_bytes(cols).map_err(|_| misaligned())?;
            host.scores.read(bytes, |scores| {
                let scores = <[f32]>::ref_from_bytes(scores).map_err(|_| misaligned())?;
                Ok(f(RawPicks::new(rows, k, cols, scores)))
            })?
        })?
    }

    /// Whether the picks of rows `first_row..first_row + rows` that a job of `k` reads (the
    /// first `k` slots of each row, up to the first `NO_PICK`) are all below `cols`.
    pub fn cols_below(
        &self,
        first_row: usize,
        rows: usize,
        k: usize,
        cols: usize,
    ) -> OperationResult<bool> {
        #[cfg(test)]
        if self.broken_first_pick && first_row == 0 && rows > 0 {
            return Ok(false);
        }
        let host = self
            .host
            .as_ref()
            .ok_or_else(|| OperationError::service_error("GPU PiPNN: picks without buffers"))?;
        let word = size_of::<u32>();
        let bytes = first_row * self.k * word..(first_row + rows) * self.k * word;
        host.cols.read(bytes, |slots| {
            let slots = <[u32]>::ref_from_bytes(slots)
                .map_err(|_| OperationError::service_error("GPU PiPNN: misaligned picks"))?;
            Ok(slots.chunks_exact(self.k).all(|row| {
                row.iter()
                    .take(k)
                    .take_while(|&&col| col != NO_PICK)
                    .all(|&col| (col as usize) < cols)
            }))
        })?
    }

    /// Tests only: the first pick of the launch counts as a column no job has, as a
    /// misbehaving driver might write.
    #[cfg(test)]
    pub fn break_first_pick(&mut self) {
        self.broken_first_pick = true;
    }
}

pub(crate) struct Launcher {
    vectors: Arc<GpuBuildVectors>,
    kernels: Arc<Kernels>,
    /// One context for every launch.
    context: gpu::Context,
    /// The buffers of the launches so far, `None` before the first.
    buffers: Option<LaunchBuffers>,
    /// Host-visible result buffers that no picks hold.
    result_hosts: ResultHosts,
    /// Most workgroups along x of a dispatch: maxComputeWorkGroupCount[0], or less in tests.
    max_dispatch_width: usize,
    /// Tests only: how many times the launch buffers were allocated or reallocated.
    #[cfg(test)]
    allocations: usize,
}

impl Launcher {
    pub fn new(vectors: Arc<GpuBuildVectors>, kernels: Arc<Kernels>) -> OperationResult<Self> {
        let context = gpu::Context::new(vectors.device().clone())?;
        Ok(Self {
            vectors,
            kernels,
            context,
            buffers: None,
            result_hosts: ResultHosts::default(),
            max_dispatch_width: usize::MAX,
            #[cfg(test)]
            allocations: 0,
        })
    }

    /// Jobs must fit one `LaunchCapacity` and hold at least one row in total.
    ///
    /// After an `Err`, don't run the launcher again: a submission that timed out may still be
    /// pending in its context.
    pub fn run(&mut self, jobs: &[LaunchJob<'_>]) -> OperationResult<LaunchPicks> {
        let (tile, k) = (self.kernels.tile(), self.kernels.k());
        let counts = LaunchCounts::of_jobs(jobs, tile, k);
        if counts.result_rows == 0 {
            return Err(OperationError::service_error(
                "GPU PiPNN: a launch without rows",
            ));
        }
        if !LaunchCapacity::new(&self.vectors, tile, k).fits_counts(&counts) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: {} jobs of {} rows exceed one launch",
                jobs.len(),
                counts.result_rows,
            )));
        }
        let data = LaunchData::new(jobs, tile, k, self.vectors.count())?;
        let needed = BufferBytes::of_counts(&counts, self.vectors.row_bytes(), k);
        self.grow_buffers(&needed)?;
        let buffers = self
            .buffers
            .as_ref()
            .ok_or_else(|| OperationError::service_error("GPU PiPNN: no launch buffers"))?;
        let dispatch = Dispatch {
            width: self.vectors.device().max_compute_work_group_count()[0]
                .min(self.max_dispatch_width)
                .max(1),
        };

        // Of the size of the device's result buffers, so that the launches of a call, which
        // share them, share the host's too. Smaller ones are of launches before a growth.
        let result_bytes = buffers.device(Binding::ResultCols).size();
        let free = {
            let mut hosts = self.result_hosts.lock();
            hosts.retain(|host| host.cols.size() == result_bytes);
            hosts.pop()
        };
        let host = match free {
            Some(host) => host,
            None => {
                let new = |name: &str| {
                    gpu::Buffer::new(
                        self.vectors.device().clone(),
                        name,
                        gpu::BufferType::GpuToCpu,
                        result_bytes,
                    )
                };
                ResultHost {
                    cols: new("PiPNN launch ResultCols download")?,
                    scores: new("PiPNN launch ResultScores download")?,
                }
            }
        };
        // From here on the picks own the buffers, and give them back when dropped.
        let picks = LaunchPicks {
            k,
            host: Some(host),
            hosts: self.result_hosts.clone(),
            #[cfg(test)]
            broken_first_pick: false,
        };
        let Some(host) = &picks.host else {
            return Err(OperationError::service_error(
                "GPU PiPNN: picks without buffers",
            ));
        };

        buffers.upload(&mut self.context, &data)?;
        buffers.score(
            &mut self.context,
            &self.kernels,
            &counts,
            self.vectors.row_pieces(),
            host,
            dispatch,
        )?;
        Ok(picks)
    }

    /// Tests only: dispatches wider than `groups` workgroups go into two dimensions.
    #[cfg(test)]
    pub fn set_max_dispatch_width(&mut self, groups: usize) {
        self.max_dispatch_width = groups;
    }

    /// Tests only: how many times the launch buffers were allocated or reallocated.
    #[cfg(test)]
    pub fn allocations(&self) -> usize {
        self.allocations
    }

    /// Grows the launch buffers to `bytes` as a launch does (see [`Self::grow_buffers`]):
    /// `bytes` are the largest buffers of a call's launches, so that none of them reallocates.
    /// Does nothing if `bytes` alone exceed the working budget, or a buffer the most one may
    /// hold: each launch then grows the buffers to what it needs.
    pub(super) fn reserve(&mut self, bytes: &BufferBytes) -> OperationResult<()> {
        let max_buffer_bytes = self.vectors.max_buffer_bytes();
        let each_fits = Binding::ALL
            .into_iter()
            .filter_map(|binding| bytes.get(binding))
            .all(|size| size <= max_buffer_bytes);
        if !each_fits || bytes.total() > self.vectors.working_budget_bytes() {
            return Ok(());
        }
        self.grow_buffers(bytes)
    }

    /// Grows the launch buffers to `needed`, and keeps larger ones, unless keeping them would
    /// exceed the working budget: then each is cut to `needed`, which must fit it. A buffer of
    /// another size is released before its replacement is allocated.
    fn grow_buffers(&mut self, needed: &BufferBytes) -> OperationResult<()> {
        let sizes = match &self.buffers {
            Some(buffers) => {
                let grown = BufferBytes::new(|binding| {
                    let current = buffers.device(binding).size() as u64;
                    needed.get(binding).map(|bytes| bytes.max(current))
                });
                if grown.total() <= self.vectors.working_budget_bytes() {
                    grown
                } else {
                    *needed
                }
            }
            None => *needed,
        };
        if let Some(buffers) = &self.buffers
            && Binding::ALL.into_iter().all(|binding| {
                sizes
                    .get(binding)
                    .is_none_or(|bytes| buffers.device(binding).size() as u64 == bytes)
            })
        {
            return Ok(());
        }
        #[cfg(test)]
        {
            self.allocations += 1;
        }

        // Release what changes before allocating its replacement
        let kept: Vec<Option<BufferPair>> = match self.buffers.take() {
            Some(LaunchBuffers {
                device,
                host,
                descriptor_set,
            }) => {
                drop(descriptor_set);
                std::iter::zip(Binding::ALL, std::iter::zip(device, host))
                    .map(|(binding, (device, host))| {
                        let size = Some(device.size() as u64);
                        (sizes.get(binding) == size).then_some((device, host))
                    })
                    .collect()
            }
            None => Vec::from(Binding::ALL.map(|_| None)),
        };
        let mut device = Vec::with_capacity(OTHER_STORAGE_BINDINGS);
        let mut host = Vec::with_capacity(OTHER_STORAGE_BINDINGS);
        for (binding, kept) in std::iter::zip(Binding::ALL, kept) {
            let (device_buffer, host_buffer) = match (sizes.get(binding), kept) {
                (None, _) => (self.vectors.values().clone(), None),
                (Some(_), Some(pair)) => pair,
                (Some(bytes), None) => self.allocate(binding, bytes)?,
            };
            device.push(device_buffer);
            host.push(host_buffer);
        }

        let mut builder = gpu::DescriptorSet::builder(self.kernels.layout().clone());
        for (index, buffer) in device.iter().enumerate() {
            builder = builder.add_storage_buffer(index, buffer.clone());
        }
        for (b, buffer) in self.vectors.buffers().iter().enumerate() {
            builder = builder.add_storage_buffer(OTHER_STORAGE_BINDINGS + b, buffer.clone());
        }
        self.buffers = Some(LaunchBuffers {
            device,
            host,
            descriptor_set: builder.build()?,
        });
        Ok(())
    }

    /// A launch buffer of `bytes` for `binding`, and its host-visible twin if it has one.
    fn allocate(&self, binding: Binding, bytes: u64) -> OperationResult<BufferPair> {
        let bytes = usize::try_from(bytes).map_err(|_| {
            OperationError::service_error("GPU PiPNN: a launch buffer exceeds the address space")
        })?;
        let gpu_device = self.vectors.device();
        let name = format!("PiPNN launch {binding:?}");
        let new = |name: String, buffer_type| {
            gpu::Buffer::new(gpu_device.clone(), name, buffer_type, bytes)
        };
        let device = new(name.clone(), gpu::BufferType::Storage)?;
        let host = match HostMirror::of(binding) {
            HostMirror::None => None,
            HostMirror::Upload => Some(new(format!("{name} upload"), gpu::BufferType::CpuToGpu)?),
            // Each launch's picks hold their own, see `ResultHost`
            HostMirror::Download => None,
        };
        Ok((device, host))
    }
}

/// A launch buffer and its host-visible twin, if it has one.
type BufferPair = (Arc<gpu::Buffer>, Option<Arc<gpu::Buffer>>);

/// The buffers of a launch, by binding, and the descriptor set that binds them.
struct LaunchBuffers {
    /// A device buffer per binding, the vectors' values at `Binding::Values`.
    device: Vec<Arc<gpu::Buffer>>,
    /// The host-visible twin of each binding that has one.
    host: Vec<Option<Arc<gpu::Buffer>>>,
    descriptor_set: Arc<gpu::DescriptorSet>,
}

impl LaunchBuffers {
    fn device(&self, binding: Binding) -> &Arc<gpu::Buffer> {
        &self.device[binding.index()]
    }

    fn host(&self, binding: Binding) -> OperationResult<&Arc<gpu::Buffer>> {
        self.host[binding.index()].as_ref().ok_or_else(|| {
            OperationError::service_error(format!(
                "GPU PiPNN: no host buffer for the launch's {binding:?}",
            ))
        })
    }

    /// Uploads the launch's data, in its own submission.
    fn upload(&self, context: &mut gpu::Context, data: &LaunchData) -> OperationResult<()> {
        for binding in Binding::ALL {
            let Some(words) = data.upload(binding) else {
                continue;
            };
            let staging = self.host(binding)?;
            staging.upload(words, 0)?;
            context.copy_gpu_buffer(
                staging.clone(),
                self.device(binding).clone(),
                0,
                0,
                size_of_val(words),
            )?;
        }
        context.run()?;
        context.wait_finish(GPU_TIMEOUT)?;
        Ok(())
    }

    /// Gathers, scores the tiles, merges, and copies the picks into the host buffers, in one
    /// submission.
    fn score(
        &self,
        context: &mut gpu::Context,
        kernels: &Kernels,
        counts: &LaunchCounts,
        row_pieces: usize,
        result: &ResultHost,
        dispatch: Dispatch,
    ) -> OperationResult<()> {
        let set = std::slice::from_ref(&self.descriptor_set);
        let slab_pieces = counts.slab_rows * row_pieces;
        context.bind_pipeline(kernels.gather_pipeline().clone(), set)?;
        dispatch.groups(context, slab_pieces.div_ceil(WORKGROUP))?;
        context.barrier_buffers(&[
            self.device(Binding::Slab).clone(),
            self.device(Binding::SlabValues).clone(),
        ])?;
        context.bind_pipeline(kernels.tile_pipeline().clone(), set)?;
        dispatch.groups(context, counts.tiles)?;
        context.barrier_buffers(&[
            self.device(Binding::PartialScores).clone(),
            self.device(Binding::PartialCols).clone(),
        ])?;
        context.bind_pipeline(kernels.merge_pipeline().clone(), set)?;
        dispatch.groups(context, counts.result_rows.div_ceil(WORKGROUP))?;
        let results = [Binding::ResultScores, Binding::ResultCols];
        context.barrier_buffers(&results.map(|binding| self.device(binding).clone()))?;
        let result_bytes = counts.result_rows * kernels.k() * size_of::<u32>();
        for (binding, host) in [
            (Binding::ResultScores, &result.scores),
            (Binding::ResultCols, &result.cols),
        ] {
            context.copy_gpu_buffer(
                self.device(binding).clone(),
                host.clone(),
                0,
                0,
                result_bytes,
            )?;
        }
        context.run()?;
        context.wait_finish(GPU_TIMEOUT)?;
        Ok(())
    }
}

/// How a number of workgroups is dispatched.
#[derive(Clone, Copy, Debug)]
pub(super) struct Dispatch {
    /// Most workgroups along x; more go into rows of this width. Each kernel finds its index
    /// as `gl_WorkGroupID.y * gl_NumWorkGroups.x + gl_WorkGroupID.x` and skips those past its
    /// count.
    pub(super) width: usize,
}

impl Dispatch {
    pub(super) fn groups(self, context: &mut gpu::Context, groups: usize) -> OperationResult<()> {
        if groups == 0 {
            return Ok(());
        }
        let (x, y) = if groups <= self.width {
            (groups, 1)
        } else {
            (self.width, groups.div_ceil(self.width))
        };
        // Fails past maxComputeWorkGroupCount[1]
        context.dispatch(x, y, 1)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common::types::PointOffsetType;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom as _;
    use rand::{RngExt as _, SeedableRng as _};
    use rand_distr::StandardNormal;
    use rstest::rstest;

    use super::*;
    use crate::index::hnsw_index::gpu::pipnn::kernels::{Kernels, Multiply, Tile, TileSize};
    use crate::index::hnsw_index::gpu::pipnn::test_util::{
        TestRows, assert_rows_match, stored, tolerance, unlimited, vectors_from_rows,
        vectors_from_test_rows,
    };
    use crate::index::hnsw_index::gpu::pipnn::vectors::{GpuBuildVectors, VramLimits};
    use crate::index::hnsw_index::pipnn::vectors::{F32Metric, F32ScoreForm};
    use crate::vector_storage::matrix_scorer::{MatrixCols, MatrixPicks};

    /// Stored vectors of the tests that sample their jobs from them.
    const STORED: usize = 2000;

    /// A row's picks: column positions and scores, best first.
    type Row = Vec<(u32, f32)>;

    /// What the rows hold.
    #[derive(Clone, Copy, Debug)]
    enum Data {
        /// ±1, standing in for binary quantization: integer dot products, exact in f32.
        PlusMinusOne,
        /// ±1 uploaded as binary codes, as binary quantization is.
        SignBits,
        /// 0..=127 uploaded as scalar codes, as scalar quantization is: integer dot
        /// products, exact in f32 at the dims of the tests.
        CodeBytes,
        /// Small non-negative integers, standing in for u8: exact dot products, and the
        /// same two products with the inverse norms on both sides, so exact scores.
        SmallIntegers,
        /// Normal f32: scores equal up to rounding.
        Normal,
    }

    impl Data {
        fn rows(self, count: usize, dim: usize, rng: &mut StdRng) -> Vec<Vec<f32>> {
            (0..count)
                .map(|_| {
                    (0..dim)
                        .map(|_| match self {
                            Data::PlusMinusOne | Data::SignBits => {
                                (rng.random_range(0..2) * 2 - 1) as f32
                            }
                            Data::CodeBytes => rng.random_range(0..=127) as f32,
                            Data::SmallIntegers => rng.random_range(0..=15) as f32,
                            Data::Normal => stored(rng.sample(StandardNormal)),
                        })
                        .collect()
                })
                .collect()
        }

        /// Whether the GPU must give exactly the reference's picks, ties included, and not
        /// only scores within the tolerance.
        fn exact(self) -> bool {
            match self {
                Data::PlusMinusOne | Data::SignBits | Data::CodeBytes | Data::SmallIntegers => true,
                Data::Normal => false,
            }
        }

        fn test_rows(self) -> TestRows {
            match self {
                Data::SignBits => TestRows::Bits,
                Data::CodeBytes => TestRows::Bytes,
                Data::PlusMinusOne | Data::SmallIntegers | Data::Normal => TestRows::Halves,
            }
        }
    }

    fn form(metric: F32Metric) -> F32ScoreForm {
        let offset = match metric {
            F32Metric::Dot => 37.0,
            F32Metric::CosineInvNorms | F32Metric::Euclid => 0.0,
        };
        F32ScoreForm { metric, offset }
    }

    fn sorted_ids(rng: &mut StdRng, count: usize) -> Vec<PointOffsetType> {
        let mut ids: Vec<PointOffsetType> = rand::seq::index::sample(rng, STORED, count)
            .into_iter()
            .map(|id| id as PointOffsetType)
            .collect();
        ids.sort_unstable();
        ids
    }

    fn score(rows: &[Vec<f32>], values: &[f32], form: F32ScoreForm, a: u32, b: u32) -> f32 {
        let (a, b) = (a as usize, b as usize);
        let dot: f32 = std::iter::zip(&rows[a], &rows[b]).map(|(x, y)| x * y).sum();
        form.score(dot, values[a], values[b])
    }

    fn cols_of<'a>(job: &LaunchJob<'a>) -> &'a [PointOffsetType] {
        match job.cols {
            MatrixCols::Rows => job.rows,
            MatrixCols::Other(cols) => cols,
        }
    }

    /// The `k` best columns of each row of `job` from f32 dot products, by the CPU's rules:
    /// best first, ties to the lower position, NaN never, and for `Rows` not the row itself
    /// (by position).
    fn brute_force(
        rows_by_id: &[Vec<f32>],
        values: &[f32],
        form: F32ScoreForm,
        job: &LaunchJob<'_>,
        k: usize,
    ) -> Vec<Row> {
        let cols = cols_of(job);
        let skip_self = match job.cols {
            MatrixCols::Rows => true,
            MatrixCols::Other(_) => false,
        };
        job.rows
            .iter()
            .enumerate()
            .map(|(r, &row)| {
                let mut row_picks: Row = cols
                    .iter()
                    .enumerate()
                    .filter(|&(c, _)| !(skip_self && c == r))
                    .map(|(c, &col)| (c as u32, score(rows_by_id, values, form, row, col)))
                    .filter(|(_, score)| !score.is_nan())
                    .collect();
                row_picks.sort_by(|(col_a, a), (col_b, b)| {
                    b.partial_cmp(a).unwrap().then(col_a.cmp(col_b))
                });
                row_picks.truncate(k);
                row_picks
            })
            .collect()
    }

    /// The tile a test compiles the kernels for.
    #[derive(Clone, Copy, Debug)]
    enum TestTile {
        /// The device's pick: the largest that fits, on its matrix hardware if it has any.
        Device,
        /// The largest that fits, multiplied staged: the CPU's order of additions.
        Staged,
        /// The smallest, which fits every device that has a tile.
        Small,
    }

    /// Kernels for `tile` and `k`, and a launcher on `vectors`.
    fn launcher(vectors: GpuBuildVectors, tile: TestTile, k: usize) -> Launcher {
        let vectors = Arc::new(vectors);
        let device_tile = Tile::for_device(vectors.device(), vectors.format())
            .expect("the test device has a tile");
        let tile = match tile {
            TestTile::Device => device_tile,
            TestTile::Staged => {
                Tile::staged_for_device(vectors.device()).expect("the test device has a tile")
            }
            TestTile::Small => Tile::staged(TileSize::Rows64Cols64),
        };
        let kernels = Arc::new(Kernels::new(&vectors, tile, k).unwrap());
        Launcher::new(vectors, kernels).unwrap()
    }

    /// Runs `jobs` in one launch, checks every row against [`brute_force`], and returns the
    /// GPU's rows per job.
    fn check_launch(
        launcher: &mut Launcher,
        rows: &[Vec<f32>],
        form: F32ScoreForm,
        k: usize,
        jobs: &[LaunchJob<'_>],
        data: Data,
    ) -> Vec<Vec<Row>> {
        let values: Vec<f32> = rows.iter().map(|row| form.vector_value(row)).collect();
        let picks = launcher.run(jobs).unwrap();
        let mut first_row = 0;
        let mut result = Vec::new();
        for (j, job) in jobs.iter().enumerate() {
            // Through `fill_raw`, which checks best first, ties to the lower column, no NaN.
            let mut job_picks = MatrixPicks::new(k, job.rows.len());
            picks
                .with_raw(first_row, job.rows.len(), |raw| job_picks.fill_raw(0, &raw))
                .unwrap();
            first_row += job.rows.len();

            let cols = cols_of(job);
            let max_col_value = cols
                .iter()
                .map(|&col| values[col as usize])
                .fold(0.0, f32::max);
            let want = brute_force(rows, &values, form, job, k);
            let got: Vec<Row> = (0..job.rows.len())
                .map(|r| {
                    let (cols, scores) = job_picks.row(r);
                    std::iter::zip(cols.iter().copied(), scores.iter().copied()).collect()
                })
                .collect();
            for (r, (got_row, want_row)) in std::iter::zip(&got, &want).enumerate() {
                let row = job.rows[r];
                // Not left to the tolerance: a row scores itself about as well as a near copy
                match job.cols {
                    MatrixCols::Rows => assert!(
                        got_row.iter().all(|&(c, _)| c as usize != r),
                        "job {j}, row {r} picks itself: {got_row:?}"
                    ),
                    MatrixCols::Other(_) => {}
                }
                assert_rows_match(
                    got_row,
                    want_row,
                    |c| score(rows, &values, form, row, cols[c as usize]),
                    |score| tolerance(form, values[row as usize], max_col_value, score),
                );
                // The matrix hardware adds floats in its own order, and not always exactly.
                let exact_sums = match (launcher.kernels.tile().multiply(), data.test_rows()) {
                    (Multiply::Staged, _) | (Multiply::Cooperative(_), TestRows::Bytes) => true,
                    (Multiply::Cooperative(_), TestRows::Halves | TestRows::Bits) => false,
                };
                if data.exact() && exact_sums {
                    assert_eq!(got_row, want_row, "job {j}, row {r}");
                }
            }
            result.push(got);
        }
        result
    }

    #[rstest]
    #[case::dot_1(F32Metric::Dot, Data::PlusMinusOne, 1, 1, TestTile::Device)]
    #[case::dot_37(F32Metric::Dot, Data::PlusMinusOne, 37, 4, TestTile::Device)]
    #[case::dot_300(F32Metric::Dot, Data::PlusMinusOne, 300, 10, TestTile::Device)]
    #[case::cosine_1(
        F32Metric::CosineInvNorms,
        Data::SmallIntegers,
        1,
        16,
        TestTile::Device
    )]
    #[case::cosine_37(
        F32Metric::CosineInvNorms,
        Data::SmallIntegers,
        37,
        1,
        TestTile::Device
    )]
    #[case::cosine_300(
        F32Metric::CosineInvNorms,
        Data::SmallIntegers,
        300,
        4,
        TestTile::Device
    )]
    #[case::euclid_1(F32Metric::Euclid, Data::Normal, 1, 10, TestTile::Device)]
    #[case::euclid_37(F32Metric::Euclid, Data::Normal, 37, 16, TestTile::Device)]
    #[case::euclid_300(F32Metric::Euclid, Data::Normal, 300, 1, TestTile::Device)]
    // Staged, whatever the device picks: exact on the integer data
    #[case::dot_300_staged(F32Metric::Dot, Data::PlusMinusOne, 300, 10, TestTile::Staged)]
    #[case::cosine_37_staged(
        F32Metric::CosineInvNorms,
        Data::SmallIntegers,
        37,
        4,
        TestTile::Staged
    )]
    #[case::euclid_300_staged(F32Metric::Euclid, Data::Normal, 300, 16, TestTile::Staged)]
    // The 64 x 64 tile (4 invocations per row in its scan), whatever the device picks
    #[case::dot_37_small_tile(F32Metric::Dot, Data::PlusMinusOne, 37, 16, TestTile::Small)]
    #[case::cosine_300_small_tile(
        F32Metric::CosineInvNorms,
        Data::SmallIntegers,
        300,
        10,
        TestTile::Small
    )]
    #[case::euclid_1_small_tile(F32Metric::Euclid, Data::Normal, 1, 4, TestTile::Small)]
    // Binary codes: less than a word, padding within a word, and more than one stage
    #[case::bits_1(F32Metric::Dot, Data::SignBits, 1, 10, TestTile::Device)]
    #[case::bits_37(F32Metric::Dot, Data::SignBits, 37, 16, TestTile::Device)]
    #[case::bits_300(F32Metric::Dot, Data::SignBits, 300, 1, TestTile::Device)]
    #[case::bits_1100(F32Metric::Dot, Data::SignBits, 1100, 10, TestTile::Device)]
    #[case::bits_600_small_tile(F32Metric::Dot, Data::SignBits, 600, 4, TestTile::Small)]
    #[case::bytes_1(F32Metric::Dot, Data::CodeBytes, 1, 10, TestTile::Device)]
    #[case::bytes_37(F32Metric::Dot, Data::CodeBytes, 37, 16, TestTile::Device)]
    #[case::bytes_300(F32Metric::Dot, Data::CodeBytes, 300, 1, TestTile::Device)]
    #[case::bytes_euclid_300(F32Metric::Euclid, Data::CodeBytes, 300, 10, TestTile::Device)]
    #[case::bytes_euclid_100_small_tile(
        F32Metric::Euclid,
        Data::CodeBytes,
        100,
        4,
        TestTile::Small
    )]
    fn launch_matches_brute_force(
        #[case] metric: F32Metric,
        #[case] data: Data,
        #[case] dim: usize,
        #[case] k: usize,
        #[case] tile: TestTile,
    ) {
        let mut rng = StdRng::seed_from_u64(dim as u64 * 100 + k as u64);
        let rows_by_id = data.rows(STORED, dim, &mut rng);
        let form = form(metric);
        let vectors = vectors_from_test_rows(data.test_rows(), &rows_by_id, form, unlimited());
        let mut launcher = launcher(vectors, tile, k);

        let leaves: Vec<Vec<PointOffsetType>> = [1, 2, 63, 64, 65, 130, 1024]
            .into_iter()
            .map(|points| sorted_ids(&mut rng, points))
            .collect();
        let mut others = Vec::new();
        for rows in [1, 129, 300] {
            for cols in [1, 64, 65, 1000] {
                others.push((sorted_ids(&mut rng, rows), sorted_ids(&mut rng, cols)));
            }
        }
        let mut jobs: Vec<LaunchJob<'_>> = leaves
            .iter()
            .map(|rows| LaunchJob {
                rows,
                cols: MatrixCols::Rows,
            })
            .chain(others.iter().map(|(rows, cols)| LaunchJob {
                rows,
                cols: MatrixCols::Other(cols),
            }))
            .collect();
        // Both kinds in a launch, a few launches that fit
        jobs.shuffle(&mut rng);
        let capacity = LaunchCapacity::new(&launcher.vectors, launcher.kernels.tile(), k);
        let mut launch: Vec<LaunchJob<'_>> = Vec::new();
        for job in jobs {
            let rows: usize = launch.iter().map(|job| job.rows.len()).sum();
            launch.push(job);
            if launch.len() > 1 && (rows + job.rows.len() > STORED / 2 || !capacity.fits(&launch)) {
                launch.pop();
                check_launch(&mut launcher, &rows_by_id, form, k, &launch, data);
                launch = vec![job];
            }
        }
        check_launch(&mut launcher, &rows_by_id, form, k, &launch, data);
    }

    #[test]
    fn launch_skips_nan_and_scores_zero_vectors() {
        const NAN_ID: PointOffsetType = 5;
        const ZERO_ID: PointOffsetType = 9;
        let mut rng = StdRng::seed_from_u64(5);
        let dim = 37;
        let mut rows: Vec<Vec<f32>> = (0..40)
            .map(|_| (0..dim).map(|_| rng.random_range(1..=15) as f32).collect())
            .collect();
        rows[NAN_ID as usize][3] = f32::NAN;
        rows[ZERO_ID as usize] = vec![0.0; dim];
        let form = form(F32Metric::CosineInvNorms);
        // At least the columns of every job, so that every admissible column is picked
        let k = 16;
        let mut launcher = launcher(
            vectors_from_rows(&rows, form, unlimited()),
            TestTile::Device,
            k,
        );

        let leaf = [0, 2, NAN_ID, ZERO_ID, 11, 14, 20, 27, 31, 38];
        let others = [NAN_ID, ZERO_ID, 12];
        let leaders = [1, NAN_ID, ZERO_ID, 20, 33];
        let jobs = [
            LaunchJob {
                rows: &leaf,
                cols: MatrixCols::Rows,
            },
            LaunchJob {
                rows: &others,
                cols: MatrixCols::Other(&leaders),
            },
        ];
        let got = check_launch(&mut launcher, &rows, form, k, &jobs, Data::SmallIntegers);

        for (job, job_rows) in std::iter::zip(&jobs, &got) {
            let cols = cols_of(job);
            let self_col = match job.cols {
                MatrixCols::Rows => 1,
                MatrixCols::Other(_) => 0,
            };
            for (&row, picks) in std::iter::zip(job.rows, job_rows) {
                for &(col, score) in picks {
                    assert_ne!(cols[col as usize], NAN_ID, "row {row} picks the NaN vector");
                    assert!(!score.is_nan(), "row {row} picks a NaN score");
                    if row == ZERO_ID || cols[col as usize] == ZERO_ID {
                        assert_eq!(score, 0.0, "row {row} against column {col}");
                    }
                }
                let admissible = match row {
                    NAN_ID => 0,
                    // All but the NaN vector and, in a leaf, the row itself
                    _ => cols.len() - 1 - self_col,
                };
                assert_eq!(picks.len(), admissible, "picks of row {row}");
            }
        }
    }

    #[test]
    fn launch_reads_rows_across_split_buffers() {
        let mut rng = StdRng::seed_from_u64(3);
        let dim = 20;
        let rows = Data::Normal.rows(12, dim, &mut rng);
        let form = form(F32Metric::Euclid);
        let row_bytes = GpuBuildVectors::row_bytes_of_dim(dim);
        let limits = VramLimits {
            max_buffer_bytes: 3 * row_bytes as u64 + 1,
            ..unlimited()
        };
        let vectors = vectors_from_rows(&rows, form, limits);
        assert_eq!(vectors.rows_per_buffer(), 3);
        let k = 2;
        // Staged: the cooperative kernel pads the slab past these buffers.
        let mut launcher = launcher(vectors, TestTile::Staged, k);

        // A launch's buffers are as limited: its slab holds 3 rows.
        for leaf in [[2, 3, 4], [5, 6, 9], [0, 8, 11]] {
            let job = LaunchJob {
                rows: &leaf,
                cols: MatrixCols::Rows,
            };
            check_launch(&mut launcher, &rows, form, k, &[job], Data::Normal);
        }
    }

    #[test]
    fn launch_dispatches_in_two_dimensions() {
        let mut rng = StdRng::seed_from_u64(4);
        let rows = Data::Normal.rows(STORED, 37, &mut rng);
        let form = form(F32Metric::Euclid);
        let k = 10;
        let mut launcher = launcher(
            vectors_from_rows(&rows, form, unlimited()),
            TestTile::Device,
            k,
        );
        launcher.set_max_dispatch_width(3);

        // More than 3 tiles, and more than 3 × 256 result rows for the merge
        let leaf = sorted_ids(&mut rng, 1024);
        let others = sorted_ids(&mut rng, 300);
        let leaders = sorted_ids(&mut rng, 65);
        let jobs = [
            LaunchJob {
                rows: &leaf,
                cols: MatrixCols::Rows,
            },
            LaunchJob {
                rows: &others,
                cols: MatrixCols::Other(&leaders),
            },
        ];
        check_launch(&mut launcher, &rows, form, k, &jobs, Data::Normal);
    }
}
