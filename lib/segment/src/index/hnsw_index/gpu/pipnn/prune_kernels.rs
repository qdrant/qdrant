//! The kernels of the GPU prune: the gather (`pipnn_gather.comp`) and the prune
//! (`pipnn_prune.comp`), compiled per slot count for the layout of the resident vectors.

use std::sync::Arc;
use std::time::Instant;

use super::kernels::{KernelParameters, compile_pipeline, workgroup_fits_device};
use super::vectors::{GpuBuildVectors, OTHER_STORAGE_BINDINGS, STAGE_FLOATS};
use crate::common::operation_error::{OperationError, OperationResult};

/// Most candidate slots of the prune kernel: an 8 × 8 block of pair scores per invocation of
/// the 16 × 16 grid (a design limit of its registers, as MAX_GPU_K). 112 and 128 slots need
/// 50,176 B and 65,536 B of shared memory: a device with 48 KiB fits at most 96 slots.
pub(crate) const MAX_PRUNE_SLOTS: usize = 128;
/// Storage buffers of the prune kernels besides the vector buffers, which follow at
/// `PRUNE_BINDINGS + b`. At most OTHER_STORAGE_BINDINGS (const assert), so the binding check
/// of `GpuBuildVectors::new` covers it.
pub(crate) const PRUNE_BINDINGS: usize = 8;
const _: () = assert!(PRUNE_BINDINGS <= OTHER_STORAGE_BINDINGS);

/// Candidate slots per row and column of the grid: the slots are a multiple of it.
const GRID: usize = 16;

/// Slots for `max_candidates`: rounded up to a multiple of 16, `None` above MAX_PRUNE_SLOTS or
/// at 0.
#[must_use]
pub(crate) fn prune_slots(max_candidates: usize) -> Option<usize> {
    let slots = max_candidates.checked_next_multiple_of(GRID)?;
    (1..=MAX_PRUNE_SLOTS).contains(&slots).then_some(slots)
}

/// 32-bit words of shared memory: max(STAGE_FLOATS × (slots + 4), slots × slots), the stage
/// and the pair scores aliased. 64 slots: 16,384 B (Vulkan's guaranteed minimum); 96: 36,864 B;
/// 112: 50,176 B; 128: 65,536 B.
#[must_use]
pub(crate) fn prune_shared_words(slots: usize) -> usize {
    let stage = STAGE_FLOATS * (slots + 4);
    let pair_scores = slots * slots;
    stage.max(pair_scores)
}

/// Workgroup limits as `Tile::fits_device` (through `workgroup_fits_device`) and
/// `prune_shared_words(slots) × 4 ≤ maxComputeSharedMemorySize`.
#[must_use]
pub(crate) fn prune_fits_device(device: &gpu::Device, slots: usize) -> bool {
    workgroup_fits_device(device)
        && prune_shared_words(slots) * size_of::<u32>() <= device.max_compute_shared_memory_size()
}

/// The storage buffers of the prune kernels besides the vector buffers. Bound in this order, at
/// `PruneBinding::index`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PruneBinding {
    /// One f32 per stored vector, of `GpuBuildVectors`.
    Values,
    /// The candidate ids of the batch, point after point: the point id of each slab row.
    SlabIds,
    /// The candidates' vectors, one padded row per slab row.
    Slab,
    /// The value of each slab row.
    SlabValues,
    /// Slab rows, points, `level_m`, 0.
    Params,
    /// `points + 1` entries: where each point's candidates start in the slab, then the end.
    Firsts,
    /// The reservoir score of each slab row.
    Scores,
    /// `level_m` positions per point.
    Links,
}

impl PruneBinding {
    /// Every binding, in binding order.
    pub const ALL: [PruneBinding; PRUNE_BINDINGS] = [
        PruneBinding::Values,
        PruneBinding::SlabIds,
        PruneBinding::Slab,
        PruneBinding::SlabValues,
        PruneBinding::Params,
        PruneBinding::Firsts,
        PruneBinding::Scores,
        PruneBinding::Links,
    ];

    pub fn index(self) -> usize {
        self as usize
    }

    /// The define that gives the shaders this binding, as `Binding`'s.
    fn define(self) -> &'static str {
        match self {
            PruneBinding::Values => "BINDING_VALUES",
            PruneBinding::SlabIds => "BINDING_SLAB_IDS",
            PruneBinding::Slab => "BINDING_SLAB",
            PruneBinding::SlabValues => "BINDING_SLAB_VALUES",
            PruneBinding::Params => "BINDING_PARAMS",
            PruneBinding::Firsts => "BINDING_FIRSTS",
            PruneBinding::Scores => "BINDING_SCORES",
            PruneBinding::Links => "BINDING_LINKS",
        }
    }
}

/// The two pipelines of the prune at one slot count.
pub(crate) struct PruneKernels {
    gather_pipeline: Arc<gpu::Pipeline>,
    prune_pipeline: Arc<gpu::Pipeline>,
    /// Every binding of the two, the vector buffers included.
    layout: Arc<gpu::DescriptorSetLayout>,
    slots: usize,
}

impl PruneKernels {
    /// Compiles the gather (the shared gather shader with this layout's bindings) and the prune kernel.
    /// Err if `slots` isn't a multiple of 16 in 16..=MAX_PRUNE_SLOTS or the device doesn't fit it.
    pub fn new(vectors: &GpuBuildVectors, slots: usize) -> OperationResult<Self> {
        if prune_slots(slots) != Some(slots) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: the prune kernel takes a multiple of {GRID} up to {MAX_PRUNE_SLOTS} \
                 candidate slots, not {slots}",
            )));
        }
        let device = vectors.device();
        if !prune_fits_device(device, slots) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: the prune kernel of {slots} slots exceeds the limits of the device",
            )));
        }
        let timer = Instant::now();
        let layout = (0..PRUNE_BINDINGS + vectors.buffers().len())
            .fold(gpu::DescriptorSetLayout::builder(), |builder, binding| {
                builder.add_storage_buffer(binding)
            })
            .build(device.clone())?;
        let mut parameters = KernelParameters::shared(vectors, PRUNE_BINDINGS)?;
        parameters
            .define("PIPNN_PRUNE", 1)
            .define("SLOTS", slots)
            .define("MAX_SLOTS", MAX_PRUNE_SLOTS)
            .define("SHARED_WORDS", prune_shared_words(slots));
        for binding in PruneBinding::ALL {
            parameters.define(binding.define(), binding.index());
        }
        let pipeline =
            |code: &str, name: &str| compile_pipeline(device, &layout, &parameters, code, name);
        let gather_pipeline = pipeline(
            include_str!("../shaders/pipnn_gather.comp"),
            "pipnn_gather.comp",
        )?;
        let prune_pipeline = pipeline(
            include_str!("../shaders/pipnn_prune.comp"),
            "pipnn_prune.comp",
        )?;
        log::debug!(
            "GPU PiPNN: prune kernels for {slots} slots compiled in {:?}",
            timer.elapsed(),
        );
        Ok(Self {
            gather_pipeline,
            prune_pipeline,
            layout,
            slots,
        })
    }

    pub fn slots(&self) -> usize {
        self.slots
    }

    pub(super) fn gather_pipeline(&self) -> &Arc<gpu::Pipeline> {
        &self.gather_pipeline
    }

    pub(super) fn prune_pipeline(&self) -> &Arc<gpu::Pipeline> {
        &self.prune_pipeline
    }

    pub(super) fn layout(&self) -> &Arc<gpu::DescriptorSetLayout> {
        &self.layout
    }
}
