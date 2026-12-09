//! Temporary vectors a graph build scores in place of the segment's own, with the
//! `turbo8_graph_building` feature flag: a Turbo8 copy of dense float32 vectors. Both the main
//! graph and the payload blocks are built from it; it is deleted when the build ends, and
//! searches score the segment's own vectors. It applies to builds with `low` or `medium`
//! indexing effort and vectors of more than 300 dimensions.

use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;

use common::flags::FeatureFlags;
use common::generic_consts::{Random, Sequential};
use common::mmap::AdviceSetting;
use common::types::PointOffsetType;
use log::debug;
use quantization::turboquant::quantization::TurboQuantizer;
use rayon::prelude::*;
use tempfile::TempDir;

use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::vectors::VectorRef;
use crate::types::{Distance, IndexingEffort, VectorStorageDatatype};
use crate::vector_storage::multi_dense::appendable_mmap_multi_dense_vector_storage::open_appendable_memmap_vector_storage;
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;
use crate::vector_storage::{
    TurboScoring as _, VectorStorage as _, VectorStorageEnum, VectorStorageRead as _,
};

/// The fewest dimensions Turbo8 graph building applies to: vectors of 300 dimensions or fewer
/// build no faster from Turbo8.
const TURBO8_MIN_DIM: usize = 301;

/// Prefix of the temporary directory next to the index that holds the build vectors.
const DIR_PREFIX: &str = "build_vectors_";

/// Vectors a Turbo8 copy encodes per parallel step before writing them in order.
const COPY_BATCH: usize = 16_384;

/// What a graph build scores of dense float32 vectors without quantization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BuildDatatype {
    /// The vectors themselves.
    Float32,
    /// A temporary Turbo8 copy of the vectors.
    Turbo8,
}

impl BuildDatatype {
    /// The datatype for a build with `effort`: Turbo8 if the `turbo8_graph_building` feature flag
    /// is on and `effort` is `low` or `medium`.
    pub fn select(feature_flags: &FeatureFlags, effort: IndexingEffort) -> Self {
        if !feature_flags.turbo8_graph_building {
            return Self::Float32;
        }
        match effort {
            IndexingEffort::Low | IndexingEffort::Medium => Self::Turbo8,
            IndexingEffort::High | IndexingEffort::XHigh => Self::Float32,
        }
    }
}

/// A Turbo8 copy of the vectors, which a graph build scores in place of the segment's own. The
/// temporary directory comes last, so that it is deleted after the vectors in it are closed.
pub(super) struct BuildVectors {
    storage: VectorStorageEnum,
    _dir: TempDir,
}

impl BuildVectors {
    /// The Turbo8 copy `build_datatype` asks for to build the graph of `storage` from, prepared
    /// in a temporary directory next to `index_path`. `None` to build from the segment's own
    /// vectors: see [`applicable`].
    pub fn prepare(
        build_datatype: BuildDatatype,
        index_path: &Path,
        storage: &VectorStorageEnum,
        quantized: Option<&QuantizedVectors>,
        max_threads: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<Option<Self>> {
        let Some(dim) = applicable(build_datatype, storage, quantized) else {
            return Ok(None);
        };

        let parent = index_path.parent().unwrap_or(index_path);
        let dir = TempDir::with_prefix_in(DIR_PREFIX, parent)?;
        let copy = copy_turbo8(storage, dim, dir.path(), max_threads, stopped)?;
        debug!(
            "building the graph of {} {dim}d vectors from a Turbo8 copy",
            storage.total_vector_count(),
        );
        Ok(Some(Self {
            storage: copy,
            _dir: dir,
        }))
    }

    /// The vector storage and quantized vectors a build scores: the Turbo8 copy in place of
    /// `storage` and `quantized`, or those if `build_vectors` is `None`. The copy replaces the
    /// quantized vectors too, so that its own vectors are scored.
    pub fn select<'a>(
        build_vectors: Option<&'a Self>,
        storage: &'a VectorStorageEnum,
        quantized: Option<&'a QuantizedVectors>,
    ) -> (&'a VectorStorageEnum, Option<&'a QuantizedVectors>) {
        match build_vectors {
            None => (storage, quantized),
            Some(Self { storage, _dir: _ }) => (storage, None),
        }
    }
}

/// What a remote build that falls back needs to build from the build vectors, as a local build
/// would have: it prepares them only then. They go to `slot`, which outlives the builders that
/// borrow them.
#[derive(Clone, Copy)]
#[cfg_attr(
    not(feature = "remote-indexing"),
    expect(dead_code, reason = "only remote builds fall back")
)]
pub(super) struct FallbackBuildVectors<'a> {
    pub slot: &'a OnceLock<BuildVectors>,
    pub build_datatype: BuildDatatype,
    pub index_path: &'a Path,
    pub vector_storage: &'a VectorStorageEnum,
    pub quantized: Option<&'a QuantizedVectors>,
}

#[cfg_attr(
    not(feature = "remote-indexing"),
    expect(dead_code, reason = "only remote builds fall back")
)]
impl<'a> FallbackBuildVectors<'a> {
    /// The vector storage and quantized vectors to build from, see [`BuildVectors::select`],
    /// with the build vectors prepared in `slot` on `max_threads` threads. `None` if the build
    /// datatype doesn't apply.
    pub fn prepare(
        self,
        max_threads: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<Option<(&'a VectorStorageEnum, Option<&'a QuantizedVectors>)>> {
        let slot: &'a OnceLock<BuildVectors> = self.slot;
        let build_vectors = match slot.get() {
            Some(build_vectors) => build_vectors,
            None => {
                let Some(build_vectors) = BuildVectors::prepare(
                    self.build_datatype,
                    self.index_path,
                    self.vector_storage,
                    self.quantized,
                    max_threads,
                    stopped,
                )?
                else {
                    return Ok(None);
                };
                slot.get_or_init(|| build_vectors)
            }
        };
        Ok(Some(BuildVectors::select(
            Some(build_vectors),
            self.vector_storage,
            self.quantized,
        )))
    }
}

/// The dimension of the vectors if a build of `storage` scores a Turbo8 copy of them for
/// `build_datatype`, as a local build does and a remote build sends. `None` (logged) to build
/// from the segment's own vectors: for [`BuildDatatype::Float32`], quantized vectors, Manhattan
/// distance, a storage that isn't dense float32 or is empty, or fewer than [`TURBO8_MIN_DIM`]
/// dimensions.
pub(super) fn applicable(
    build_datatype: BuildDatatype,
    storage: &VectorStorageEnum,
    quantized: Option<&QuantizedVectors>,
) -> Option<usize> {
    match build_datatype {
        BuildDatatype::Float32 => return None,
        BuildDatatype::Turbo8 => {}
    }
    if quantized.is_some() {
        debug!("Turbo8 graph building skipped: the vectors are quantized");
        return None;
    }
    if turbo8_scores_slowly(storage.distance()) {
        debug!(
            "Turbo8 graph building skipped: Turbo8 scores {:?} distances slower than float32",
            storage.distance(),
        );
        return None;
    }
    let Some(dim) = dense_float32_dim(storage) else {
        debug!(
            "Turbo8 graph building skipped: {:?} storage with {} vectors",
            storage.datatype(),
            storage.total_vector_count(),
        );
        return None;
    };
    if dim < TURBO8_MIN_DIM {
        debug!("Turbo8 graph building skipped: {dim} dimensions, fewer than {TURBO8_MIN_DIM}");
        return None;
    }
    Some(dim)
}

/// Whether Turbo8 scores pairs of `distance` slower than float32 does: for Manhattan it
/// dequantizes both vectors and rotates them back for every score.
fn turbo8_scores_slowly(distance: Distance) -> bool {
    match distance {
        Distance::Manhattan => true,
        Distance::Cosine | Distance::Euclid | Distance::Dot => false,
    }
}

/// The dimension of `storage` if it holds dense float32 vectors, `None` otherwise or if empty.
fn dense_float32_dim(storage: &VectorStorageEnum) -> Option<usize> {
    if storage.total_vector_count() == 0 {
        return None;
    }
    match storage.datatype() {
        VectorStorageDatatype::Float32 => {}
        VectorStorageDatatype::Float16
        | VectorStorageDatatype::Uint8
        | VectorStorageDatatype::Turbo4
        | VectorStorageDatatype::Turbo8
        | VectorStorageDatatype::Turbo16 => return None,
    }
    match storage.get_vector::<Sequential>(0).as_vec_ref() {
        VectorRef::Dense(vector) => Some(vector.len()),
        VectorRef::Sparse(_) | VectorRef::MultiDense(_) => None,
    }
}

/// Copy the vectors of `source` into a new appendable Turbo8 storage in `dir`. Deleted vectors
/// are copied and deleted too, although a build reads its deleted flags elsewhere. Vectors are
/// encoded on `max_threads` threads, in batches written in key order, with the same bytes as
/// inserting one vector at a time.
fn copy_turbo8(
    source: &VectorStorageEnum,
    dim: usize,
    dir: &Path,
    max_threads: usize,
    stopped: &AtomicBool,
) -> OperationResult<VectorStorageEnum> {
    let mut copy = open_appendable_memmap_vector_storage(
        VectorStorageDatatype::Turbo8,
        dir,
        dim,
        source.distance(),
        AdviceSetting::Global,
        true,
    )?;
    let pool = rayon::ThreadPoolBuilder::new()
        .thread_name(|idx| format!("build-vectors-{idx}"))
        .num_threads(max_threads.max(1))
        .build()?;
    let total = source.total_vector_count();
    for start in (0..total).step_by(COPY_BATCH) {
        check_process_stopped(stopped)?;
        let end = (start + COPY_BATCH).min(total);
        let encoded = {
            let quantizer = turbo_quantizer(&copy)?;
            pool.install(|| {
                (start..end)
                    .into_par_iter()
                    .map_init(
                        || vec![0.0; quantizer.get_padded_dim()],
                        |buffer, key| match source
                            .get_vector::<Random>(key as PointOffsetType)
                            .as_vec_ref()
                        {
                            VectorRef::Dense(dense) => Ok(quantizer.quantize(dense, buffer)),
                            VectorRef::Sparse(_) | VectorRef::MultiDense(_) => Err(
                                OperationError::service_error("Turbo8 copy of a non-dense vector"),
                            ),
                        },
                    )
                    .collect::<OperationResult<Vec<_>>>()
            })?
        };
        for (key, bytes) in (start..end).zip(&encoded) {
            let key = key as PointOffsetType;
            copy.insert_vector_bytes(key, bytes)?;
            if source.is_deleted_vector(key) {
                copy.delete_vector(key)?;
            }
        }
    }
    Ok(copy)
}

/// The quantizer of a dense Turbo appendable storage, which encodes its vectors.
fn turbo_quantizer(storage: &VectorStorageEnum) -> OperationResult<&TurboQuantizer> {
    let VectorStorageEnum::DenseTurboAppendableMemmap(storage) = storage else {
        return Err(OperationError::service_error(
            "Turbo8 copy is not a dense Turbo appendable storage",
        ));
    };
    Ok(storage.quantizer())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use common::mmap::AdviceSetting;
    use tempfile::Builder;

    use super::*;
    use crate::types::{Distance, VectorStorageDatatype};
    use crate::vector_storage::multi_dense::appendable_mmap_multi_dense_vector_storage::open_appendable_memmap_vector_storage;

    #[test]
    fn prepare_ignores_non_float32_storage() {
        let _scope = common::ambient::test_guard();
        let dir = Builder::new().prefix("float16").tempdir().unwrap();
        let mut storage = open_appendable_memmap_vector_storage(
            VectorStorageDatatype::Float16,
            dir.path(),
            TURBO8_MIN_DIM,
            Distance::Dot,
            AdviceSetting::Global,
            true,
        )
        .unwrap();
        for key in 0..3 {
            storage
                .insert_vector(key, VectorRef::from(&[1.0; TURBO8_MIN_DIM][..]))
                .unwrap();
        }
        let index_path = dir.path().join("index");
        let prepared = BuildVectors::prepare(
            BuildDatatype::Turbo8,
            &index_path,
            &storage,
            None,
            1,
            &AtomicBool::new(false),
        )
        .unwrap();
        assert!(prepared.is_none());
    }

    /// No Turbo8 copy, locally or for a remote build, for Manhattan distance (Turbo8 scores it by
    /// dequantizing both vectors, far slower than float32) or for fewer than `TURBO8_MIN_DIM`
    /// dimensions.
    #[test]
    fn applicable_skips_manhattan_and_300_dims() {
        let _scope = common::ambient::test_guard();
        let dir = Builder::new().prefix("manhattan").tempdir().unwrap();
        let storage = |distance, dim: usize| {
            let mut storage = open_appendable_memmap_vector_storage(
                VectorStorageDatatype::Float32,
                &dir.path().join(format!("{distance:?}_{dim}")),
                dim,
                distance,
                AdviceSetting::Global,
                true,
            )
            .unwrap();
            for key in 0..3 {
                storage
                    .insert_vector(key, VectorRef::from(vec![1.0; dim].as_slice()))
                    .unwrap();
            }
            storage
        };
        let cosine = storage(Distance::Cosine, TURBO8_MIN_DIM);
        let manhattan = storage(Distance::Manhattan, TURBO8_MIN_DIM);
        let narrow = storage(Distance::Cosine, TURBO8_MIN_DIM - 1);
        assert_eq!(
            applicable(BuildDatatype::Turbo8, &cosine, None),
            Some(TURBO8_MIN_DIM),
        );
        assert_eq!(applicable(BuildDatatype::Turbo8, &narrow, None), None);
        assert_eq!(applicable(BuildDatatype::Float32, &cosine, None), None);
        assert_eq!(applicable(BuildDatatype::Turbo8, &manhattan, None), None);
    }
}
