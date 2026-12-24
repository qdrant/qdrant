use common::types::PointOffsetType;

use crate::data_types::vectors::{
    QueryVector, VectorElementType, VectorElementTypeByte, VectorElementTypeHalf, VectorInternal,
};
use crate::types::VectorStorageDatatype;
use crate::vector_storage::DenseChunkReads;

/// Minimum bytes of vector data between two neighboring ids of a chunk for the second one to
/// start a new read stream.
///
/// Hardware prefetchers typically follow a stream of reads only within a 4 KiB page. A vector a
/// page or more past the previous one starts a new stream, which the blocked kernels serve
/// better (they interleave the vectors and prefetch each one's next block); a closer one
/// continues the stream, and the one-vector kernel is as fast or faster. Measured with f32
/// vectors of 100, 768 and 1536 dimensions, the break-even was 0.5 to 1.3 KB skipped per vector
/// on AMD Zen 5 and 1.3 to 4.5 KB on Zen 3; one page is at or above both.
const NEW_STREAM_SKIP_BYTES: u64 = 4096;

/// How a filtered plain search picks the scoring path of a chunk: by how far apart its vectors
/// lie in storage.
///
/// A filter's ids come in storage order (posting lists, a scan over all ids) or spread over the
/// whole segment (a range index, which yields its ids value by value), in any density, and
/// sometimes in runs of consecutive ids (points inserted together). A chunk is scattered when at
/// least half of its vectors start a new read stream: a run of consecutive ids with a jump in
/// the middle stays on the regular path.
///
/// This picks the kernel only. The storage's own check on the same ids
/// (`is_read_with_prefetch_efficient`) still picks its read pattern.
#[derive(Clone, Copy, Debug)]
pub(super) enum ChunkSpread {
    /// Every chunk goes to [`crate::vector_storage::RawScorer::score_points`]: the queries, the
    /// datatype or the storage have no blocked kernels.
    Sequential,
    /// Scattered chunks go to [`crate::vector_storage::RawScorer::score_points_scattered`].
    /// Scorers without a faster path for scattered reads (Euclid, Manhattan, multivectors) score
    /// them one by one there.
    ByGap {
        /// Ids skipped between two neighboring ids that start a new read stream.
        min_skipped_ids: u64,
    },
}

impl ChunkSpread {
    /// The rule for `queries` over a storage of `datatype` that reads `chunk_reads`, scored on
    /// the original vectors (a quantized search is always [`ChunkSpread::Sequential`]).
    ///
    /// Only nearest-vector queries of dense float32, float16 and uint8 vectors have blocked
    /// kernels, and they need a storage that reads several vectors at once. A stored vector has
    /// the query's dimension.
    #[must_use]
    pub fn new(
        queries: &[&QueryVector],
        datatype: VectorStorageDatatype,
        chunk_reads: DenseChunkReads,
    ) -> Self {
        match chunk_reads {
            DenseChunkReads::Chunks => {}
            DenseChunkReads::OneAtATime => return ChunkSpread::Sequential,
        }
        let element_bytes = match datatype {
            VectorStorageDatatype::Float32 => size_of::<VectorElementType>(),
            VectorStorageDatatype::Float16 => size_of::<VectorElementTypeHalf>(),
            VectorStorageDatatype::Uint8 => size_of::<VectorElementTypeByte>(),
            VectorStorageDatatype::Turbo1
            | VectorStorageDatatype::Turbo2
            | VectorStorageDatatype::Turbo4
            | VectorStorageDatatype::Turbo8
            | VectorStorageDatatype::Turbo16 => return ChunkSpread::Sequential,
        };
        let dim = queries.iter().find_map(|query| match query {
            QueryVector::Nearest(VectorInternal::Dense(vector)) => Some(vector.len()),
            QueryVector::Nearest(VectorInternal::Sparse(_) | VectorInternal::MultiDense(_))
            | QueryVector::RecommendBestScore(_)
            | QueryVector::RecommendSumScores(_)
            | QueryVector::Discover(_)
            | QueryVector::Context(_)
            | QueryVector::FeedbackNaive(_) => None,
        });
        match dim {
            Some(dim) if dim > 0 => ChunkSpread::ByGap {
                min_skipped_ids: NEW_STREAM_SKIP_BYTES.div_ceil((dim * element_bytes) as u64),
            },
            Some(_) | None => ChunkSpread::Sequential,
        }
    }

    /// Whether a chunk of `ids`, in the order they are scored, is scattered: at least half of
    /// the neighboring pairs lie a page of vector data or more apart.
    #[inline]
    #[must_use]
    pub fn is_scattered(self, ids: &[PointOffsetType]) -> bool {
        match self {
            ChunkSpread::Sequential => false,
            ChunkSpread::ByGap { min_skipped_ids } => {
                let pairs = ids.len().saturating_sub(1);
                let jumps = ids
                    .windows(2)
                    .filter(|pair| u64::from(pair[0].abs_diff(pair[1])) > min_skipped_ids)
                    .count();
                pairs > 0 && 2 * jumps >= pairs
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use sparse::common::sparse_vector::SparseVector;

    use super::*;
    use crate::vector_storage::query::RecoQuery;

    fn spread(dim: usize) -> ChunkSpread {
        let query = QueryVector::Nearest(VectorInternal::Dense(vec![0.0; dim]));
        ChunkSpread::new(
            &[&query],
            VectorStorageDatatype::Float32,
            DenseChunkReads::Chunks,
        )
    }

    /// 100-d float32 (400 bytes): a vector starts a new stream from 11 skipped ids (4400 bytes)
    #[test]
    fn scattered_when_most_pairs_jump_a_page() {
        let spread = spread(100);
        let strided = |stride: u32| (0..64).map(|i| i * stride).collect::<Vec<_>>();
        assert!(!spread.is_scattered(&strided(1)));
        assert!(!spread.is_scattered(&strided(11)));
        assert!(spread.is_scattered(&strided(12)));
        // Spread over the segment in any order, as a range index yields them
        assert!(spread.is_scattered(&[9000, 17, 4000, 650_000, 300]));
        // Two runs of consecutive ids, far apart: one jump in 63 pairs
        let runs: Vec<u32> = (0..32).chain(100_000..100_032).collect();
        assert!(!spread.is_scattered(&runs));
        // Half of the 4 pairs jump
        assert!(spread.is_scattered(&[0, 1, 100, 101, 200]));
        assert!(!spread.is_scattered(&[7]));
        assert!(!spread.is_scattered(&[]));
        // 1536-d float32 (6 KiB): one skipped id is already more than a page
        let wide = self::spread(1536);
        assert!(wide.is_scattered(&strided(2)));
        assert!(!wide.is_scattered(&strided(1)));
    }

    #[test]
    fn only_dense_nearest_queries_on_chunked_storages() {
        let dense = QueryVector::Nearest(VectorInternal::Dense(vec![0.0; 100]));
        let sparse = QueryVector::Nearest(VectorInternal::Sparse(
            SparseVector::new(vec![1], vec![1.0]).unwrap(),
        ));
        let reco = QueryVector::RecommendBestScore(RecoQuery::new(
            vec![VectorInternal::Dense(vec![0.0; 100])],
            vec![],
        ));
        let half = VectorStorageDatatype::Float16;
        let chunks = DenseChunkReads::Chunks;
        // 100 * 2 bytes: a new stream from 21 skipped ids
        assert!(matches!(
            ChunkSpread::new(&[&dense], half, chunks),
            ChunkSpread::ByGap {
                min_skipped_ids: 21
            }
        ));
        // A batch with one dense nearest query among others
        assert!(matches!(
            ChunkSpread::new(&[&reco, &dense], half, chunks),
            ChunkSpread::ByGap {
                min_skipped_ids: 21
            }
        ));
        assert!(matches!(
            ChunkSpread::new(&[&sparse, &reco], half, chunks),
            ChunkSpread::Sequential
        ));
        assert!(matches!(
            ChunkSpread::new(&[&dense], VectorStorageDatatype::Turbo8, chunks),
            ChunkSpread::Sequential
        ));
        assert!(matches!(
            ChunkSpread::new(&[&dense], half, DenseChunkReads::OneAtATime),
            ChunkSpread::Sequential
        ));
    }
}
