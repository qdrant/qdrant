//! The compute kernels of GPU PiPNN: gather, tile, and merge (`gpu/shaders/pipnn_*.comp`),
//! compiled per phase `k` for the layout of the resident vectors, and what every PiPNN kernel
//! shares (the prune's are in `prune_kernels.rs`).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use super::layout::JOB_WORDS;
use super::vectors::{GpuBuildVectors, OTHER_STORAGE_BINDINGS, STAGE_FLOATS};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::gpu::shader_builder::{ShaderBuilder, ShaderBuilderParameters};
use crate::index::hnsw_index::pipnn::vectors::F32Metric;
use crate::vector_storage::matrix_scorer::NO_PICK;

/// Largest `k` the tile kernel keeps in registers (a design limit of the kernel).
pub(crate) const MAX_GPU_K: usize = 16;
/// Invocations per workgroup of every kernel (the prototype's layout).
pub(crate) const WORKGROUP: usize = 256;

/// Tile sizes in rows × columns, largest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tile {
    Rows128Cols64,
    Rows64Cols64,
}

impl Tile {
    const LARGEST_FIRST: [Tile; 2] = [Tile::Rows128Cols64, Tile::Rows64Cols64];

    /// The first tile whose shared memory fits maxComputeSharedMemorySize; None if none fits or
    /// the device allows fewer than WORKGROUP invocations (maxComputeWorkGroupInvocations,
    /// maxComputeWorkGroupSize[0], and where `lib/gpu` requires a subgroup size,
    /// maxComputeWorkgroupSubgroups subgroups of it).
    #[must_use]
    pub fn for_device(device: &gpu::Device) -> Option<Tile> {
        Self::LARGEST_FIRST
            .into_iter()
            .find(|tile| tile.fits_device(device, MAX_GPU_K))
    }

    /// Whether the device runs the kernels of this tile at `k` within its limits.
    fn fits_device(self, device: &gpu::Device, k: usize) -> bool {
        workgroup_fits_device(device)
            && self.shared_words(k) * size_of::<u32>() <= device.max_compute_shared_memory_size()
    }

    pub fn rows(self) -> usize {
        match self {
            Tile::Rows128Cols64 => 128,
            Tile::Rows64Cols64 => 64,
        }
    }

    pub fn cols(self) -> usize {
        match self {
            Tile::Rows128Cols64 | Tile::Rows64Cols64 => 64,
        }
    }

    /// 32-bit words of shared memory the tile kernel declares at `k`: its stage (a block of
    /// `STAGE_FLOATS` floats of every row and column, row strides padded by 4), its score tile
    /// (rows of `cols + 1`), or the lists of its final merge (scores and columns), whichever is
    /// largest. `pipnn_tile.comp` checks its use against it.
    pub(super) fn shared_words(self, k: usize) -> usize {
        let (rows, cols) = (self.rows(), self.cols());
        let stage = STAGE_FLOATS * (rows + 4) + STAGE_FLOATS * (cols + 4);
        let scores = rows * (cols + 1);
        let merge = 2 * rows * k;
        stage.max(scores).max(merge)
    }
}

/// Whether the device runs a workgroup of WORKGROUP invocations along x, as every PiPNN kernel
/// does: maxComputeWorkGroupInvocations, maxComputeWorkGroupSize[0], and where `lib/gpu`
/// requires a subgroup size, maxComputeWorkgroupSubgroups subgroups of it.
#[must_use]
pub(super) fn workgroup_fits_device(device: &gpu::Device) -> bool {
    // With a dynamic subgroup size, `lib/gpu` requires `subgroup_size()` of every pipeline,
    // and Vulkan then limits a workgroup to that many invocations per subgroup times
    // maxComputeWorkgroupSubgroups (VUID-VkPipelineShaderStageCreateInfo-pNext-02756).
    let subgroups_hold_a_workgroup = !device.is_dynamic_subgroup_size()
        || device
            .subgroup_size()
            .saturating_mul(device.max_compute_workgroup_subgroups())
            >= WORKGROUP;
    device.max_compute_work_group_invocations() >= WORKGROUP
        && device.max_compute_work_group_size()[0] >= WORKGROUP
        && subgroups_hold_a_workgroup
}

/// The storage buffers of the kernels besides the vector buffers, which follow at
/// `OTHER_STORAGE_BINDINGS + b`. Bound in this order, at `Binding::index`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Binding {
    /// One f32 per stored vector, of `GpuBuildVectors`.
    Values,
    /// The point id of each slab row.
    SlabIds,
    /// The vectors of the launch, one padded row per slab row.
    Slab,
    /// The value of each slab row.
    SlabValues,
    /// `JOB_WORDS` words per job, then the job of each result row.
    Jobs,
    /// (job, row tile, column tile, 0) per tile.
    Tiles,
    /// `k` slots per (row, column tile) of each job.
    PartialScores,
    PartialCols,
    /// `k` slots per row of the launch.
    ResultScores,
    ResultCols,
    /// Slab rows, tiles, result rows, and where the jobs of the result rows start in `Jobs`.
    Params,
}

impl Binding {
    /// Every binding, in binding order.
    pub const ALL: [Binding; OTHER_STORAGE_BINDINGS] = [
        Binding::Values,
        Binding::SlabIds,
        Binding::Slab,
        Binding::SlabValues,
        Binding::Jobs,
        Binding::Tiles,
        Binding::PartialScores,
        Binding::PartialCols,
        Binding::ResultScores,
        Binding::ResultCols,
        Binding::Params,
    ];

    pub fn index(self) -> usize {
        self as usize
    }

    /// The define that gives the shaders this binding.
    fn define(self) -> &'static str {
        match self {
            Binding::Values => "BINDING_VALUES",
            Binding::SlabIds => "BINDING_SLAB_IDS",
            Binding::Slab => "BINDING_SLAB",
            Binding::SlabValues => "BINDING_SLAB_VALUES",
            Binding::Jobs => "BINDING_JOBS",
            Binding::Tiles => "BINDING_TILES",
            Binding::PartialScores => "BINDING_PARTIAL_SCORES",
            Binding::PartialCols => "BINDING_PARTIAL_COLS",
            Binding::ResultScores => "BINDING_RESULT_SCORES",
            Binding::ResultCols => "BINDING_RESULT_COLS",
            Binding::Params => "BINDING_PARAMS",
        }
    }
}

/// The three pipelines of one phase `k` (1..=MAX_GPU_K).
pub(crate) struct Kernels {
    gather_pipeline: Arc<gpu::Pipeline>,
    tile_pipeline: Arc<gpu::Pipeline>,
    merge_pipeline: Arc<gpu::Pipeline>,
    /// Every binding of the three, the vector buffers included.
    layout: Arc<gpu::DescriptorSetLayout>,
    tile: Tile,
    k: usize,
}

impl Kernels {
    /// Compiles the kernels for the layout and score form of `vectors`.
    pub fn new(vectors: &GpuBuildVectors, tile: Tile, k: usize) -> OperationResult<Self> {
        if !(1..=MAX_GPU_K).contains(&k) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN kernels keep 1 to {MAX_GPU_K} picks per row, not {k}",
            )));
        }
        let device = vectors.device();
        if !tile.fits_device(device, k) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: the kernels of {tile:?} at k = {k} exceed the limits of the device",
            )));
        }
        let timer = Instant::now();
        let layout = (0..OTHER_STORAGE_BINDINGS + vectors.buffers().len())
            .fold(gpu::DescriptorSetLayout::builder(), |builder, binding| {
                builder.add_storage_buffer(binding)
            })
            .build(device.clone())?;
        let parameters = KernelParameters::tile(vectors, tile, k)?;
        let pipeline =
            |code: &str, name: &str| compile_pipeline(device, &layout, &parameters, code, name);
        let gather_pipeline = pipeline(
            include_str!("../shaders/pipnn_gather.comp"),
            "pipnn_gather.comp",
        )?;
        let tile_pipeline = pipeline(
            include_str!("../shaders/pipnn_tile.comp"),
            "pipnn_tile.comp",
        )?;
        let merge_pipeline = pipeline(
            include_str!("../shaders/pipnn_merge.comp"),
            "pipnn_merge.comp",
        )?;
        log::debug!(
            "GPU PiPNN: kernels for k = {k}, {tile:?}, compiled in {:?}",
            timer.elapsed(),
        );
        Ok(Self {
            gather_pipeline,
            tile_pipeline,
            merge_pipeline,
            layout,
            tile,
            k,
        })
    }

    pub fn tile(&self) -> Tile {
        self.tile
    }

    pub fn k(&self) -> usize {
        self.k
    }

    pub(super) fn gather_pipeline(&self) -> &Arc<gpu::Pipeline> {
        &self.gather_pipeline
    }

    pub(super) fn tile_pipeline(&self) -> &Arc<gpu::Pipeline> {
        &self.tile_pipeline
    }

    pub(super) fn merge_pipeline(&self) -> &Arc<gpu::Pipeline> {
        &self.merge_pipeline
    }

    pub(super) fn layout(&self) -> &Arc<gpu::DescriptorSetLayout> {
        &self.layout
    }
}

/// A compute pipeline of a PiPNN kernel on `layout`. Every PiPNN kernel compiles at shaderc's
/// `Zero`: its `Performance` optimizer is slow on the unrolled tile kernel (about 0.4 s
/// measured on one machine), for each phase `k` of every build; at `Zero` the kernels compile in
/// milliseconds and run nearly as fast.
pub(super) fn compile_pipeline(
    device: &Arc<gpu::Device>,
    layout: &Arc<gpu::DescriptorSetLayout>,
    parameters: &KernelParameters,
    code: &str,
    name: &str,
) -> OperationResult<Arc<gpu::Pipeline>> {
    let shader = ShaderBuilder::new(device.clone())
        .with_optimization(gpu::ShaderOptimization::Zero)
        .with_shader_code(code)
        .with_parameters(parameters)
        .build(name)?;
    Ok(gpu::Pipeline::builder()
        .add_descriptor_set_layout(0, layout.clone())
        .add_shader(shader)
        .build(device.clone())?)
}

/// The defines and includes of a kernel.
pub(super) struct KernelParameters {
    defines: HashMap<String, Option<String>>,
    includes: HashMap<String, String>,
}

impl KernelParameters {
    /// What every PiPNN kernel shares: the defines WORKGROUP, PADDED_DIM, STAGE_FLOATS,
    /// ROWS_PER_BUFFER, NO_PICK, SCORE_OFFSET, and the metric; the includes `pipnn_common.comp`,
    /// and `pipnn_vectors.comp` with the vector buffers bound from `first_vector_binding` on.
    pub(super) fn shared(
        vectors: &GpuBuildVectors,
        first_vector_binding: usize,
    ) -> OperationResult<Self> {
        let rows_per_buffer = u32::try_from(vectors.rows_per_buffer()).map_err(|_| {
            OperationError::service_error("GPU PiPNN: rows per vector buffer exceed 32 bits")
        })?;
        let form = vectors.form();
        let metric = match form.metric {
            F32Metric::Dot => "METRIC_DOT",
            F32Metric::CosineInvNorms => "METRIC_COSINE_INV_NORMS",
            F32Metric::Euclid => "METRIC_EUCLID",
        };
        let mut parameters = Self {
            defines: HashMap::from([(metric.to_owned(), None)]),
            includes: HashMap::from([
                (
                    "pipnn_common.comp".to_owned(),
                    include_str!("../shaders/pipnn_common.comp").to_owned(),
                ),
                (
                    "pipnn_vectors.comp".to_owned(),
                    vector_buffers_glsl(first_vector_binding, vectors.buffers().len()),
                ),
            ]),
        };
        parameters
            .define("WORKGROUP", WORKGROUP)
            .define("PADDED_DIM", vectors.padded_dim())
            .define("STAGE_FLOATS", STAGE_FLOATS)
            .define("ROWS_PER_BUFFER", format!("{rows_per_buffer}u"))
            .define("NO_PICK", format!("{NO_PICK:#010x}u"))
            // The offset's exact bits
            .define(
                "SCORE_OFFSET",
                format!("uintBitsToFloat({:#010x}u)", form.offset.to_bits()),
            );
        Ok(parameters)
    }

    /// The shared parameters and those of the gather, tile, and merge kernels of `tile` at `k`.
    fn tile(vectors: &GpuBuildVectors, tile: Tile, k: usize) -> OperationResult<Self> {
        let mut parameters = Self::shared(vectors, OTHER_STORAGE_BINDINGS)?;
        parameters
            .define("TR", tile.rows())
            .define("TC", tile.cols())
            .define("KTOP", k)
            .define("SHARED_WORDS", tile.shared_words(k))
            .define("JOB_WORDS", JOB_WORDS);
        for binding in Binding::ALL {
            parameters.define(binding.define(), binding.index());
        }
        Ok(parameters)
    }

    /// Defines `name` as `value`.
    pub(super) fn define(&mut self, name: &str, value: impl ToString) -> &mut Self {
        self.defines
            .insert(name.to_owned(), Some(value.to_string()));
        self
    }
}

impl ShaderBuilderParameters for KernelParameters {
    fn shader_includes(&self) -> HashMap<String, String> {
        self.includes.clone()
    }

    fn shader_defines(&self) -> HashMap<String, Option<String>> {
        self.defines.clone()
    }
}

/// Each vector buffer as its own block, bound from `first_binding` on, and
/// `read_vector(buffer, index)`, which picks the block by a static `if` chain (no dynamic
/// indexing of buffer arrays).
fn vector_buffers_glsl(first_binding: usize, buffers: usize) -> String {
    let blocks: String = (0..buffers)
        .map(|b| {
            let binding = first_binding + b;
            format!(
                "layout(set = 0, binding = {binding}) readonly restrict buffer Vectors{b} {{ \
                 vec4 data[]; }} vectors{b};\n"
            )
        })
        .collect();
    let last = buffers.saturating_sub(1);
    let chain: String = (0..last)
        .map(|b| format!("    if (which == {b}u) return vectors{b}.data[index];\n"))
        .collect();
    format!(
        "{blocks}vec4 read_vector(uint which, uint index) {{\n{chain}    \
         return vectors{last}.data[index];\n}}\n"
    )
}
