//! Vectors served in another encoding than the storage's: a build with the `turbo8_graph_building`
//! feature flag sends the indexer Turbo8 codes of its float32 vectors, encoded range by range as
//! the indexer reads them.

use common::generic_consts::Sequential;
use common::types::PointOffsetType;
use once_cell::sync::OnceCell;
use quantization::turboquant::TQBits;
use quantization::turboquant::quantization::TurboQuantizer;
use rayon::ThreadPool;
use rayon::prelude::*;

use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::vectors::VectorRef;
use crate::index::hnsw_index::hnsw::build_thread_pool;
use crate::types::Distance;
use crate::vector_storage::turbo::shared::{build_quantizer, quantized_vector_size};
use crate::vector_storage::{VectorStorageEnum, VectorStorageRead as _};

/// Encodes float32 vectors as Turbo8, with the bytes a Turbo8 storage of them holds: those of
/// the local build's Turbo8 copy, and those the indexer recreates a Turbo8 storage from.
pub(crate) struct RangeEncoder {
    quantizer: TurboQuantizer,
    code_size: usize,
    threads: usize,
    /// Created on the first range: a task the indexer never reads starts no threads.
    pool: OnceCell<ThreadPool>,
}

impl RangeEncoder {
    /// Turbo8 codes of `dim`-dimensional vectors of `distance`, encoded on `threads` threads.
    pub fn turbo8(dim: usize, distance: Distance, threads: usize) -> Self {
        Self {
            quantizer: build_quantizer(dim, distance, TQBits::Bits8),
            code_size: quantized_vector_size(dim, distance, TQBits::Bits8),
            threads: threads.max(1),
            pool: OnceCell::new(),
        }
    }

    /// Size of every code, in bytes.
    pub fn code_size(&self) -> usize {
        self.code_size
    }

    /// The codes of `points` of `storage`, in order, encoded in parallel.
    pub fn encode(
        &self,
        storage: &VectorStorageEnum,
        points: &[PointOffsetType],
    ) -> OperationResult<Vec<Vec<u8>>> {
        let pool = self
            .pool
            .get_or_try_init(|| build_thread_pool(self.threads))?;
        pool.install(|| {
            points
                .par_iter()
                .map_init(
                    || vec![0.0; self.quantizer.get_padded_dim()],
                    |buffer, &point| match storage.get_vector::<Sequential>(point).as_vec_ref() {
                        VectorRef::Dense(dense) => Ok(self.quantizer.quantize(dense, buffer)),
                        VectorRef::Sparse(_) | VectorRef::MultiDense(_) => Err(
                            OperationError::service_error("Turbo8 encoding of a non-dense vector"),
                        ),
                    },
                )
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use common::mmap::AdviceSetting;
    use rand::SeedableRng as _;
    use rand::rngs::StdRng;
    use rstest::rstest;
    use tempfile::Builder;

    use super::*;
    use crate::data_types::vectors::VectorRef;
    use crate::fixtures::payload_fixtures::random_vector;
    use crate::types::VectorStorageDatatype;
    use crate::vector_storage::VectorStorage as _;
    use crate::vector_storage::multi_dense::appendable_mmap_multi_dense_vector_storage::open_appendable_memmap_vector_storage;

    const DIM: usize = 20;

    /// The codes are the bytes a Turbo8 storage keeps for the same vectors: what the local
    /// build's Turbo8 copy holds, and what the indexer recreates its storage from.
    #[rstest]
    fn encodes_as_a_turbo8_storage(
        #[values(Distance::Cosine, Distance::Euclid, Distance::Dot)] distance: Distance,
    ) {
        let _scope = common::ambient::test_guard();
        let dir = Builder::new().prefix("range_encoder").tempdir().unwrap();
        let open = |datatype, name: &str| {
            open_appendable_memmap_vector_storage(
                datatype,
                &dir.path().join(name),
                DIM,
                distance,
                AdviceSetting::Global,
                true,
            )
            .unwrap()
        };
        let mut float32 = open(VectorStorageDatatype::Float32, "float32");
        let mut turbo8 = open(VectorStorageDatatype::Turbo8, "turbo8");
        let mut rng = StdRng::seed_from_u64(42);
        for key in 0..40 {
            let vector = random_vector(&mut rng, DIM);
            float32
                .insert_vector(key, VectorRef::from(&vector[..]))
                .unwrap();
            turbo8
                .insert_vector(key, VectorRef::from(&vector[..]))
                .unwrap();
        }

        let encoder = RangeEncoder::turbo8(DIM, distance, 2);
        let points: Vec<PointOffsetType> = vec![0, 3, 7, 39];
        let codes = encoder.encode(&float32, &points).unwrap();
        assert_eq!(codes.len(), points.len());
        for (&point, code) in points.iter().zip(&codes) {
            assert_eq!(code.len(), encoder.code_size());
            let stored = turbo8.vector_bytes_opt::<Sequential>(point).unwrap();
            assert_eq!(Some(code), stored.as_ref());
        }
        // A 4-byte scale per vector, and the length for Euclid
        let extras = match distance {
            Distance::Cosine | Distance::Dot => 4,
            Distance::Euclid => 8,
            Distance::Manhattan => unreachable!("not tested"),
        };
        assert_eq!(encoder.code_size(), DIM + extras);
    }
}
