//! The compute kernels of GPU PiPNN: gather, tile, and merge (`gpu/shaders/pipnn_*.comp`),
//! compiled per phase `k` for the layout of the resident vectors, and what every PiPNN kernel
//! shares (the prune's are in `prune_kernels.rs`).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use super::layout::JOB_WORDS;
use super::rows::{RowFormat, RowScore, TurboCentroid, TurboScore};
use super::vectors::{GpuBuildVectors, OTHER_STORAGE_BINDINGS, STAGE_FLOATS};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::gpu::shader_builder::{ShaderBuilder, ShaderBuilderParameters};
use crate::index::hnsw_index::pipnn::vectors::{ByteCodeScore, F32Metric};
use crate::vector_storage::matrix_scorer::NO_PICK;

/// Largest `k` the tile kernel keeps in registers (a design limit of the kernel).
pub(crate) const MAX_GPU_K: usize = 16;
/// Invocations per workgroup of every kernel (the prototype's layout).
pub(crate) const WORKGROUP: usize = 256;

/// The tile of the tile kernel: its size, and how the kernel multiplies it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tile {
    size: TileSize,
    multiply: Multiply,
}

/// Tile sizes in rows × columns, largest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TileSize {
    Rows128Cols64,
    Rows64Cols64,
}

/// How the tile kernel multiplies a tile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Multiply {
    /// Fused multiply-adds per invocation, on floats staged through shared memory
    /// (`pipnn_tile.comp`): every device, and the CPU's order of additions.
    Staged,
    /// Cooperative matrices on the device's matrix hardware (`pipnn_tile_coop.comp`): of half
    /// floats accumulated in f32, or of signed bytes accumulated in 32-bit integers, exactly.
    Cooperative(Grid),
}

/// How the subgroups of a workgroup split a tile: `rows × cols` parts, a subgroup each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Grid {
    rows: usize,
    cols: usize,
    subgroup: usize,
}

impl TileSize {
    const LARGEST_FIRST: [TileSize; 2] = [TileSize::Rows128Cols64, TileSize::Rows64Cols64];

    fn rows(self) -> usize {
        match self {
            TileSize::Rows128Cols64 => 128,
            TileSize::Rows64Cols64 => 64,
        }
    }

    fn cols(self) -> usize {
        match self {
            TileSize::Rows128Cols64 | TileSize::Rows64Cols64 => 64,
        }
    }

    /// The parts the subgroups of `subgroup` invocations split a tile of this size into for
    /// the cooperative kernel; `None` if they don't split it into whole 16 × 16 matrices.
    /// Parts near 32 × 32, the fastest measured on one NVIDIA card (64 × 32 with four
    /// subgroups: larger parts were slower there).
    fn grid(self, subgroup: usize) -> Option<Grid> {
        if subgroup == 0 || !WORKGROUP.is_multiple_of(subgroup) {
            return None;
        }
        let (rows, cols) = match (self, WORKGROUP / subgroup) {
            (TileSize::Rows128Cols64, 8) => (4, 2),
            (TileSize::Rows128Cols64, 4) | (TileSize::Rows64Cols64, 4) => (2, 2),
            (TileSize::Rows64Cols64, 8) => (2, 4),
            (TileSize::Rows128Cols64 | TileSize::Rows64Cols64, _) => return None,
        };
        Some(Grid {
            rows,
            cols,
            subgroup,
        })
    }
}

impl Tile {
    /// The largest tile the device multiplies on its matrix hardware (cooperative matrices of
    /// half floats into f32 for rows of half floats, of signed bytes into 32-bit integers for
    /// rows of bytes), otherwise the largest it multiplies staged: there is no matrix
    /// hardware for counting bits. `None`
    /// if no tile's shared memory fits maxComputeSharedMemorySize or the device allows fewer
    /// than WORKGROUP invocations (maxComputeWorkGroupInvocations, maxComputeWorkGroupSize[0],
    /// and where `lib/gpu` requires a subgroup size, maxComputeWorkgroupSubgroups subgroups of
    /// it).
    #[must_use]
    pub fn for_device(device: &gpu::Device, format: RowFormat) -> Option<Tile> {
        let fitting = |tile: &Tile| tile.fits_device(device, MAX_GPU_K);
        // The cooperative kernel gives each subgroup a part of the tile: they must be full
        let matrix_hardware = device.has_full_subgroups()
            && match format {
                RowFormat::Halves { dim: _ } => device.has_cooperative_matrix_f16(),
                RowFormat::Bytes { dim: _ } => device.has_cooperative_matrix_i8(),
                RowFormat::Bits {
                    bits: _,
                    code_bytes: _,
                } => false,
            };
        let cooperative = TileSize::LARGEST_FIRST
            .into_iter()
            .filter(|_| matrix_hardware)
            .filter_map(|size| {
                let multiply = Multiply::Cooperative(size.grid(device.subgroup_size())?);
                Some(Tile { size, multiply })
            })
            .find(fitting);
        cooperative.or_else(|| Self::staged_for_device(device))
    }

    /// The largest tile the device multiplies staged, see [`Self::for_device`].
    #[must_use]
    pub fn staged_for_device(device: &gpu::Device) -> Option<Tile> {
        TileSize::LARGEST_FIRST
            .into_iter()
            .map(Tile::staged)
            .find(|tile| tile.fits_device(device, MAX_GPU_K))
    }

    /// A tile of `size` multiplied staged.
    #[must_use]
    pub fn staged(size: TileSize) -> Tile {
        Tile {
            size,
            multiply: Multiply::Staged,
        }
    }

    /// Whether the device runs the kernels of this tile at `k` within its limits.
    fn fits_device(self, device: &gpu::Device, k: usize) -> bool {
        workgroup_fits_device(device)
            && self.shared_words(k) * size_of::<u32>() <= device.max_compute_shared_memory_size()
    }

    pub fn rows(self) -> usize {
        self.size.rows()
    }

    pub fn cols(self) -> usize {
        self.size.cols()
    }

    pub fn multiply(self) -> Multiply {
        self.multiply
    }

    /// Rows the slab is allocated past its last. The cooperative kernel reads whole blocks of
    /// 16 rows, so up to a tile's rows or columns past the last job's
    /// (`pipnn_tile_coop.comp`); the staged one reads none.
    pub fn slab_pad_rows(self) -> usize {
        match self.multiply {
            Multiply::Staged => 0,
            Multiply::Cooperative(_) => self.rows().max(self.cols()),
        }
    }

    /// 32-bit words of shared memory the tile kernel declares at `k`, which the kernel checks
    /// its use against. Staged: its stage (a block of `STAGE_FLOATS` floats of every row and
    /// column, row strides padded by 4), its score tile (rows of `cols + 1`), or the lists of
    /// its final merge (scores and columns), whichever is largest. Cooperative: the dot
    /// products of the tile, the values of its columns, and the columns of the lists of its
    /// final merge.
    pub(super) fn shared_words(self, k: usize) -> usize {
        let (rows, cols) = (self.rows(), self.cols());
        match self.multiply {
            Multiply::Staged => {
                let stage = STAGE_FLOATS * (rows + 4) + STAGE_FLOATS * (cols + 4);
                let scores = rows * (cols + 1);
                let merge = 2 * rows * k;
                stage.max(scores).max(merge)
            }
            Multiply::Cooperative(_) => rows * cols + cols + rows * k,
        }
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
    /// The values of each stored vector, of `GpuBuildVectors`.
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
        let pipeline = |code: &str, name: &str| {
            compile_pipeline(
                device,
                &layout,
                &parameters,
                code,
                name,
                gpu::Subgroups::Any,
            )
        };
        let gather_pipeline = pipeline(
            include_str!("../shaders/pipnn_gather.comp"),
            "pipnn_gather.comp",
        )?;
        let tile_pipeline = match tile.multiply() {
            Multiply::Staged => pipeline(
                include_str!("../shaders/pipnn_tile.comp"),
                "pipnn_tile.comp",
            )?,
            Multiply::Cooperative(_) => compile_pipeline(
                device,
                &layout,
                &parameters,
                include_str!("../shaders/pipnn_tile_coop.comp"),
                "pipnn_tile_coop.comp",
                gpu::Subgroups::Full,
            )?,
        };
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
    subgroups: gpu::Subgroups,
) -> OperationResult<Arc<gpu::Pipeline>> {
    let shader = ShaderBuilder::new(device.clone())
        .with_optimization(gpu::ShaderOptimization::Zero)
        .with_shader_code(code)
        .with_parameters(parameters)
        .build(name)?;
    Ok(gpu::Pipeline::builder()
        .add_descriptor_set_layout(0, layout.clone())
        .add_shader(shader)
        .with_subgroups(subgroups)
        .build(device.clone())?)
}

/// How the kernels divide the sum of two TurboQuant rows by a constant. A device's own
/// quotient isn't the correctly rounded one of the CPU.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Quotient {
    /// The product with the reciprocal as a double (TURBO_RCP): it is within 2⁻⁵² of the
    /// quotient, relatively, and the quotient of two floats is at least 2⁻⁴⁹ away from where
    /// the rounding to a float changes, so the product rounds to the float the CPU has.
    DoubleReciprocal,
    /// The device's division by TURBO_DIV, where it has no doubles: a score may be a few
    /// floats off the CPU's.
    Float,
}

/// The defines and includes of a kernel.
pub(super) struct KernelParameters {
    defines: HashMap<String, Option<String>>,
    includes: HashMap<String, String>,
}

impl KernelParameters {
    /// What every PiPNN kernel shares: the defines WORKGROUP, PADDED_DIM, STAGE_FLOATS,
    /// ROWS_PER_BUFFER, NO_PICK, for rows of code bits ELEM_BITS and CODE_BITS, for rows of
    /// bytes ELEM_BYTES, and those of the score ([`Self::score`]); the includes
    /// `pipnn_common.comp`,
    /// and `pipnn_vectors.comp` with the vector buffers bound from `first_vector_binding` on.
    pub(super) fn shared(
        vectors: &GpuBuildVectors,
        first_vector_binding: usize,
    ) -> OperationResult<Self> {
        let rows_per_buffer = u32::try_from(vectors.rows_per_buffer()).map_err(|_| {
            OperationError::service_error("GPU PiPNN: rows per vector buffer exceed 32 bits")
        })?;
        let mut parameters = Self {
            defines: HashMap::new(),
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
            .define("PADDED_DIM", vectors.format().elements())
            .define("STAGE_FLOATS", STAGE_FLOATS)
            .define("ROWS_PER_BUFFER", format!("{rows_per_buffer}u"))
            .define("NO_PICK", format!("{NO_PICK:#010x}u"));
        match vectors.format() {
            RowFormat::Halves { dim: _ } => {}
            RowFormat::Bits {
                bits,
                code_bytes: _,
            } => {
                parameters.define("ELEM_BITS", 1).define("CODE_BITS", bits);
            }
            RowFormat::Bytes { dim: _ } => {
                parameters.define("ELEM_BYTES", 1);
            }
        }
        let quotient = if vectors.device().has_double_precision() {
            Quotient::DoubleReciprocal
        } else {
            Quotient::Float
        };
        parameters.score(vectors.score(), vectors.format(), quotient)?;
        Ok(parameters)
    }

    /// The defines of `combine` in `pipnn_common.comp` for `score`, floats by their exact
    /// bits, and for TurboQuant's angular scores the include `pipnn_turbo.comp` with their
    /// table.
    ///
    /// TurboQuant divides the sum of some rows by a constant, and a device's own quotient
    /// isn't the correctly rounded one of the CPU, see [`Quotient`].
    ///
    /// An error if the score isn't one of rows of `format`: the kernels take the bits of a
    /// sign score, and the size of the angular table, from the format.
    fn score(
        &mut self,
        score: &RowScore,
        format: RowFormat,
        quotient: Quotient,
    ) -> OperationResult<()> {
        let float = |value: f32| format!("uintBitsToFloat({:#010x}u)", value.to_bits());
        let divisor = |parameters: &mut Self, div: f32| match quotient {
            Quotient::DoubleReciprocal => {
                let bits = (1.0 / f64::from(div)).to_bits();
                let reciprocal = format!(
                    "packDouble2x32(uvec2({:#010x}u, {:#010x}u))",
                    bits as u32,
                    (bits >> 32) as u32,
                );
                parameters.define("TURBO_RCP", reciprocal);
            }
            Quotient::Float => {
                parameters.define("TURBO_DIV", float(div));
            }
        };
        // The bits of a row of sign bits, which the kernels count the differing ones of
        let sign_bits = || match format {
            RowFormat::Bits {
                bits,
                code_bytes: _,
            } => Ok(bits),
            RowFormat::Halves { dim: _ } | RowFormat::Bytes { dim: _ } => {
                Err(OperationError::service_error(format!(
                    "GPU PiPNN: a score of sign bits for rows of {format:?}",
                )))
            }
        };
        // The scores of the dot product of bytes take rows of bytes
        let byte_rows = || match format {
            RowFormat::Bytes { dim: _ } => Ok(()),
            RowFormat::Halves { dim: _ }
            | RowFormat::Bits {
                bits: _,
                code_bytes: _,
            } => Err(OperationError::service_error(format!(
                "GPU PiPNN: a score of bytes for rows of {format:?}",
            ))),
        };
        match score {
            RowScore::Form(form) => {
                // Rows of bits have no per-vector values, so they support Dot (`dot + offset`)
                // and Euclid (`2 * (dot - CODE_BITS) = -4 * differing_bits`), not CosineInvNorms.
                let fits = match (format, form.metric) {
                    (
                        RowFormat::Halves { dim: _ },
                        F32Metric::Dot | F32Metric::CosineInvNorms | F32Metric::Euclid,
                    ) => true,
                    (
                        RowFormat::Bits {
                            bits: _,
                            code_bytes: _,
                        },
                        F32Metric::Dot | F32Metric::Euclid,
                    ) => true,
                    (
                        RowFormat::Bits {
                            bits: _,
                            code_bytes: _,
                        },
                        F32Metric::CosineInvNorms,
                    )
                    | (
                        RowFormat::Bytes { dim: _ },
                        F32Metric::Dot | F32Metric::CosineInvNorms | F32Metric::Euclid,
                    ) => false,
                };
                if !fits {
                    return Err(OperationError::service_error(format!(
                        "GPU PiPNN: the score {form:?} for rows of {format:?}",
                    )));
                }
                let metric = match form.metric {
                    F32Metric::Dot => "METRIC_DOT",
                    F32Metric::CosineInvNorms => "METRIC_COSINE_INV_NORMS",
                    F32Metric::Euclid => "METRIC_EUCLID",
                };
                self.define(metric, 1)
                    .define("SCORE_OFFSET", float(form.offset));
            }
            RowScore::Scalar(ByteCodeScore { multiplier, shift }) => {
                byte_rows()?;
                self.define("SCORE_SCALAR", 1)
                    .define("CODE_MULTIPLIER", float(*multiplier))
                    .define("CODE_SHIFT", float(*shift));
            }
            RowScore::Turbo(TurboScore {
                centroid_dot,
                l2,
                invert,
            }) => {
                self.define("SCORE_TURBO", 1);
                if *l2 {
                    self.define("TURBO_L2", 1);
                }
                if *invert {
                    self.define("TURBO_INVERT", 1);
                }
                match centroid_dot {
                    // The kernels' `CODE_BITS - 2 * differing` is the `bits - 2 * differing`
                    // of the score only if the bits of a row are those of its code
                    TurboCentroid::Signs { bits, centroid_sq } => {
                        let row_bits = sign_bits()?;
                        if *bits != row_bits as f32 {
                            return Err(OperationError::service_error(format!(
                                "GPU PiPNN: a score of {bits} sign bits for rows of {row_bits}",
                            )));
                        }
                        self.define("TURBO_SIGNS", 1)
                            .define("TURBO_CENTROID_SQ", float(*centroid_sq));
                    }
                    TurboCentroid::AngularSigns {
                        dim,
                        cos_by_differing,
                    } => {
                        // The kernels index the table by the differing bits of two rows
                        let row_bits = sign_bits()?;
                        if cos_by_differing.len() != row_bits + 1 {
                            return Err(OperationError::service_error(format!(
                                "GPU PiPNN: an angular table of {} entries for rows of \
                                 {row_bits} bits",
                                cos_by_differing.len(),
                            )));
                        }
                        self.define("TURBO_ANGULAR", 1)
                            .define("TURBO_DIM", float(*dim));
                        // The bits of the floats: `uintBitsToFloat` isn't a constant
                        // expression, so the table can't hold the floats themselves
                        let table: Vec<String> = cos_by_differing
                            .iter()
                            .map(|cos| format!("{:#010x}u", cos.to_bits()))
                            .collect();
                        self.includes.insert(
                            "pipnn_turbo.comp".to_owned(),
                            format!(
                                "const uint TURBO_COS_BITS[{}] = uint[](\n{}\n);\n",
                                table.len(),
                                table.join(",\n"),
                            ),
                        );
                    }
                    TurboCentroid::Scaled { div } => {
                        byte_rows()?;
                        self.define("TURBO_SCALED", 1);
                        divisor(self, *div);
                    }
                    TurboCentroid::Sum => {
                        byte_rows()?;
                        self.define("TURBO_SUM", 1);
                    }
                    TurboCentroid::Corrected { div, mm } => {
                        byte_rows()?;
                        self.define("TURBO_CORRECTED", 1)
                            .define("TURBO_MM", float(*mm));
                        divisor(self, *div);
                    }
                }
            }
        }
        Ok(())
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
        match tile.multiply() {
            Multiply::Staged => {}
            Multiply::Cooperative(Grid {
                rows,
                cols,
                subgroup,
            }) => {
                parameters
                    .define("GRID_ROWS", rows)
                    .define("GRID_COLS", cols)
                    .define("SUBGROUP", subgroup);
            }
        }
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
                 uvec2 data[]; }} vectors{b};\n"
            )
        })
        .collect();
    let last = buffers.saturating_sub(1);
    let chain: String = (0..last)
        .map(|b| format!("    if (which == {b}u) return vectors{b}.data[index];\n"))
        .collect();
    format!(
        "{blocks}uvec2 read_vector(uint which, uint index) {{\n{chain}    \
         return vectors{last}.data[index];\n}}\n"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::hnsw_index::gpu::pipnn::rows::TurboScore;
    use crate::index::hnsw_index::pipnn::vectors::F32ScoreForm;

    const BITS: RowFormat = RowFormat::Bits {
        bits: 64,
        code_bytes: 8,
    };
    const BYTES: RowFormat = RowFormat::Bytes { dim: 64 };
    const HALVES: RowFormat = RowFormat::Halves { dim: 64 };

    fn turbo(centroid_dot: TurboCentroid) -> RowScore {
        RowScore::Turbo(TurboScore {
            centroid_dot,
            l2: false,
            invert: false,
        })
    }

    fn form(metric: F32Metric) -> RowScore {
        RowScore::Form(F32ScoreForm {
            metric,
            offset: 0.0,
        })
    }

    /// The defines of `score` for rows of `format`, or its error.
    fn defines(
        score: &RowScore,
        format: RowFormat,
        quotient: Quotient,
    ) -> OperationResult<HashMap<String, Option<String>>> {
        let mut parameters = KernelParameters {
            defines: HashMap::new(),
            includes: HashMap::new(),
        };
        parameters.score(score, format, quotient)?;
        Ok(parameters.defines)
    }

    /// The quotient of a TurboQuant score is a product with a double where the device has
    /// doubles, a division where it doesn't.
    #[test]
    fn quotient_defines() {
        for score in [
            turbo(TurboCentroid::Scaled { div: 3.0 }),
            turbo(TurboCentroid::Corrected { div: 3.0, mm: 1.0 }),
        ] {
            assert!(score.divides());
            let doubles = defines(&score, BYTES, Quotient::DoubleReciprocal).unwrap();
            assert!(doubles.contains_key("TURBO_RCP") && !doubles.contains_key("TURBO_DIV"));
            let floats = defines(&score, BYTES, Quotient::Float).unwrap();
            assert!(floats.contains_key("TURBO_DIV") && !floats.contains_key("TURBO_RCP"));
        }
        for score in [
            turbo(TurboCentroid::Sum),
            form(F32Metric::Dot),
            RowScore::Scalar(ByteCodeScore {
                multiplier: 1.0,
                shift: 0.0,
            }),
        ] {
            assert!(!score.divides());
        }
    }

    /// A score that isn't one of rows of the format is an error, not a kernel that reads
    /// what the rows don't hold.
    #[test]
    fn score_must_fit_the_rows() {
        let quotient = Quotient::DoubleReciprocal;
        let signs = |bits| {
            turbo(TurboCentroid::Signs {
                bits,
                centroid_sq: 1.0,
            })
        };
        let angular = |entries| {
            turbo(TurboCentroid::AngularSigns {
                dim: 64.0,
                cos_by_differing: vec![0.5; entries],
            })
        };
        let scalar = RowScore::Scalar(ByteCodeScore {
            multiplier: 1.0,
            shift: 0.0,
        });

        assert!(defines(&signs(64.0), BITS, quotient).is_ok());
        assert!(defines(&signs(56.0), BITS, quotient).is_err());
        assert!(defines(&signs(64.0), BYTES, quotient).is_err());
        assert!(defines(&angular(65), BITS, quotient).is_ok());
        assert!(defines(&angular(64), BITS, quotient).is_err());
        assert!(defines(&angular(65), HALVES, quotient).is_err());

        assert!(defines(&scalar, BYTES, quotient).is_ok());
        assert!(defines(&scalar, BITS, quotient).is_err());
        assert!(defines(&turbo(TurboCentroid::Sum), BYTES, quotient).is_ok());
        assert!(defines(&turbo(TurboCentroid::Sum), HALVES, quotient).is_err());
        assert!(defines(&turbo(TurboCentroid::Scaled { div: 2.0 }), BITS, quotient).is_err());

        assert!(defines(&form(F32Metric::Euclid), HALVES, quotient).is_ok());
        assert!(defines(&form(F32Metric::Dot), BITS, quotient).is_ok());
        assert!(defines(&form(F32Metric::Euclid), BITS, quotient).is_ok());
        assert!(defines(&form(F32Metric::CosineInvNorms), BITS, quotient).is_err());
        assert!(defines(&form(F32Metric::Dot), BYTES, quotient).is_err());
    }
}
