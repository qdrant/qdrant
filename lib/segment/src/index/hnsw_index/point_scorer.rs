use std::sync::atomic::AtomicBool;

use common::bitmap_scan::BatchedBitmapScan;
use common::bitvec::BitSlice;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::generic_consts::Random;
use common::top_k::TopK;
use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use smallvec::SmallVec;

use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::vectors::QueryVector;
use crate::index::hnsw_index::chunk_spread::ChunkSpread;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::vector_storage::common::VECTOR_READ_BATCH_SIZE;
use crate::vector_storage::quantized::quantized_query_scorer::InternalScorerUnsupported;
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectorsRead;
use crate::vector_storage::query_scorer::QueryScorerBytes;
use crate::vector_storage::{
    InternalScoreEquivalence, NotDeletedChecker, RawScorer, RawScorerBuilder, VectorStorageRead,
};
#[cfg(feature = "testing")]
use crate::vector_storage::{VectorStorageEnum, new_raw_scorer};

/// Scorers composition:
///
/// ```plaintext
///                                                               Metric
///                                                              ┌─────────────┐
///                                                              │ - Cosine    │
///  FilteredScorer      RawScorer          QueryScorer          │ - Dot       │
/// ┌─────────────────┐ ┌───────────────┐   ┌────────────────┐ ┌─┤ - Euclidean │
/// │ RawScorer ◄─────┼─┤ QueryScorer ◄─┼───│ Metric ◄───────┼─┘ └─────────────┘
/// │                 │ └───────────────┘   │                │    - Vector Distance
/// │ ConditionChecker│  - Access patterns  │ Query  ◄───────┼─┐
/// │                 │                     │                │ │  Query
/// │ deleted_points  │                     │ TVectorStorage │ │ ┌──────────────────┐
/// │ deleted_vectors │                     └────────────────┘ └─┤ - RecoQuery      │
/// └─────────────────┘                                          │ - DiscoverQuery  │
///                                                              │ - ContextQuery   │
///                                                              └──────────────────┘
///                                                              - Scoring logic
///                                                              - Complex queries
/// ```
///
/// The `BatchFilteredSearcher` contains an array of `RawScorer`s, a common filter and certain parameters.
///
/// ```plaintext
/// BatchFilteredSearcher  RawScorer
///  ┌─────────────────┐  ┌───────────────┐
///  │ [RawScorer] ◄───┼──┤ QueryScorer ◄─┼── (ditto)
///  │                 │  └───────────────┘
///  │ ConditionChecker│
///  └─────────────────┘
/// ```
pub struct FilteredScorer<'a> {
    raw_scorer: Box<dyn RawScorer + 'a>,
    filters: ScorerFilters<'a>,
    /// Temporary buffer for scores.
    scores_buffer: Vec<ScoreType>,
}

pub struct ScorerFilters<'a> {
    filter_context: Option<OptimizedFilter<'a>>,
    deleted: NotDeletedChecker<'a>,
}

/// Scores points given by their position in `to_global` with a scorer over segment ids.
struct RemappedRawScorer<'a> {
    inner: Box<dyn RawScorer + 'a>,
    to_global: &'a [PointOffsetType],
}

impl RemappedRawScorer<'_> {
    /// Maps `points` to segment ids, a chunk at a time, and scores each chunk with `score` on the
    /// inner scorer.
    fn score_remapped(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
        score: impl Fn(&dyn RawScorer, &[PointOffsetType], &mut [ScoreType]) -> OperationResult<()>,
    ) -> OperationResult<()> {
        let mut global = [0; VECTOR_READ_BATCH_SIZE];
        for (points, scores) in points
            .chunks(VECTOR_READ_BATCH_SIZE)
            .zip(scores.chunks_mut(VECTOR_READ_BATCH_SIZE))
        {
            let global = &mut global[..points.len()];
            for (global, &local) in global.iter_mut().zip(points) {
                *global = self.to_global[local as usize];
            }
            score(self.inner.as_ref(), global, scores)?;
        }
        Ok(())
    }
}

impl RawScorer for RemappedRawScorer<'_> {
    fn score_points(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        self.score_remapped(points, scores, |inner, points, scores| {
            inner.score_points(points, scores)
        })
    }

    fn score_points_scattered(
        &self,
        points: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        self.score_remapped(points, scores, |inner, points, scores| {
            inner.score_points_scattered(points, scores)
        })
    }

    fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType {
        self.inner.score_internal(
            self.to_global[point_a as usize],
            self.to_global[point_b as usize],
        )
    }

    fn scorer_bytes(&self) -> Option<&dyn QueryScorerBytes> {
        // Graph building scores by id only.
        None
    }

    fn internal_score_equivalence(&self) -> InternalScoreEquivalence {
        self.inner.internal_score_equivalence()
    }
}

impl<'a> ScorerFilters<'a> {
    pub fn new(
        filter_context: Option<OptimizedFilter<'a>>,
        deleted: NotDeletedChecker<'a>,
    ) -> Self {
        ScorerFilters {
            filter_context,
            deleted,
        }
    }

    /// Return true if vector satisfies current search context for given point:
    /// exists, not deleted, and satisfies filter context.
    pub fn check_vector(&self, point_id: PointOffsetType) -> bool {
        self.deleted.check_infallible(point_id)
            && self
                .filter_context
                .as_ref()
                .is_none_or(|f| f.check_infallible(point_id))
    }
}

impl ConditionChecker for ScorerFilters<'_> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        Ok(self.deleted.check(point_id)?
            && match &self.filter_context {
                Some(f) => f.check(point_id)?,
                None => true,
            })
    }

    fn check_infallible(&self, point_id: PointOffsetType) -> bool {
        self.check_vector(point_id)
    }

    #[inline]
    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        rest: Rest,
    ) -> OperationResult<usize> {
        let Self {
            filter_context,
            deleted,
        } = self;
        match select {
            Select::Matches => {
                let n = deleted.check_batched(ids, Select::Matches, rest)?;
                match filter_context {
                    Some(f) => f.check_batched(&mut ids[..n], Select::Matches, rest),
                    None => Ok(n),
                }
            }
            Select::NonMatches => {
                let deleted_rest = rest.keep_if(filter_context.is_some());
                let mut f = deleted.check_batched(ids, Select::NonMatches, deleted_rest)?;
                if let Some(filter) = filter_context {
                    f += filter.check_batched(&mut ids[f..], Select::NonMatches, rest)?;
                }
                Ok(f)
            }
        }
    }
}

pub struct FilteredBytesScorer<'a> {
    pub(super) scorer_bytes: &'a dyn QueryScorerBytes,
    pub(super) filters: &'a ScorerFilters<'a>,
}

impl<'a> FilteredBytesScorer<'a> {
    pub fn score_points(
        &self,
        points: &mut Vec<(PointOffsetType, &[u8])>,
        limit: usize,
    ) -> impl Iterator<Item = ScoredPointOffset> {
        points.retain(|(point_id, _)| self.filters.check_vector(*point_id));
        if limit != 0 {
            points.truncate(limit);
        }

        points.iter().map(|&(idx, bytes)| ScoredPointOffset {
            idx,
            score: self.scorer_bytes.score_bytes(bytes),
        })
    }
}

impl<'a> FilteredScorer<'a> {
    /// Create a new filtered scorer.
    ///
    /// If present, `quantized_vectors` will be used for scoring, otherwise `vectors` will be used.
    pub fn new<V, Q>(
        query: QueryVector,
        vectors: &'a V,
        quantized_vectors: Option<&'a Q>,
        filter_context: Option<OptimizedFilter<'a>>,
        point_deleted: &'a BitSlice,
    ) -> OperationResult<Self>
    where
        V: VectorStorageRead + RawScorerBuilder,
        Q: QuantizedVectorsRead,
    {
        let raw_scorer = match quantized_vectors {
            Some(quantized_vectors) => quantized_vectors.raw_scorer(query)?,
            None => vectors.build_raw_scorer(query)?,
        };
        Ok(FilteredScorer {
            raw_scorer,
            filters: ScorerFilters::new(filter_context, vectors.not_deleted_checker(point_deleted)),
            scores_buffer: Vec::new(),
        })
    }

    /// Scorer against stored point `point_id`, for graph building. `not_deleted` tells which
    /// points it may return: a build passes its own flags, not necessarily those of `vectors`.
    pub fn new_internal<V, Q>(
        point_id: PointOffsetType,
        vectors: &'a V,
        quantized_vectors: Option<&'a Q>,
        filter_context: Option<OptimizedFilter<'a>>,
        not_deleted: NotDeletedChecker<'a>,
    ) -> OperationResult<Self>
    where
        V: VectorStorageRead + RawScorerBuilder,
        Q: QuantizedVectorsRead,
    {
        let raw_scorer = match quantized_vectors {
            // Quantizations that can't score from their codes alone, such as PQ, score a copy of
            // the stored vector as a query.
            Some(quantized_vectors) => quantized_vectors.raw_internal_scorer(point_id).or_else(
                |InternalScorerUnsupported| {
                    let query = vectors.get_vector::<Random>(point_id);
                    quantized_vectors.raw_scorer(QueryVector::from(query.as_vec_ref()))
                },
            )?,
            None => vectors.build_raw_internal_scorer(point_id)?,
        };
        Ok(FilteredScorer {
            raw_scorer,
            filters: ScorerFilters::new(filter_context, not_deleted),
            scores_buffer: Vec::new(),
        })
    }

    /// Scorer for a payload block built in its own id space: point ids are positions in
    /// `to_global`, which maps them to segment ids, and `block_deleted` holds one flag per block
    /// point. Scores are those of [`Self::new_internal`] for the same segment points.
    pub fn new_block_scorer<V, Q>(
        point_id: PointOffsetType,
        to_global: &'a [PointOffsetType],
        vectors: &'a V,
        quantized_vectors: Option<&'a Q>,
        block_deleted: &'a BitSlice,
    ) -> OperationResult<Self>
    where
        V: VectorStorageRead + RawScorerBuilder,
        Q: QuantizedVectorsRead,
    {
        let block_not_deleted = NotDeletedChecker {
            point_deleted: block_deleted,
            vec_deleted: block_deleted,
        };
        let scorer = Self::new_internal(
            point_id,
            vectors,
            quantized_vectors,
            None,
            block_not_deleted,
        )?;
        Ok(FilteredScorer {
            raw_scorer: Box::new(RemappedRawScorer {
                inner: scorer.raw_scorer,
                to_global,
            }),
            filters: ScorerFilters::new(None, block_not_deleted),
            scores_buffer: Vec::new(),
        })
    }

    /// Create a new filtered scorer for testing purposes.
    ///
    /// # Panics
    ///
    /// Panics if [`new_raw_scorer`] fails.
    #[cfg(feature = "testing")]
    pub fn new_for_test(
        vector: QueryVector,
        vector_storage: &'a VectorStorageEnum,
        point_deleted: &'a BitSlice,
    ) -> Self {
        FilteredScorer {
            raw_scorer: new_raw_scorer(vector, vector_storage).unwrap(),
            filters: ScorerFilters::new(None, vector_storage.not_deleted_checker(point_deleted)),
            scores_buffer: Vec::new(),
        }
    }

    pub fn raw_scorer(&self) -> &dyn RawScorer {
        self.raw_scorer.as_ref()
    }

    /// Contract on whether `score_point` / `score_points` match `score_internal(point_id, other)`
    /// under `OrderedFloat` equality for the internal point this scorer was created for.
    #[must_use]
    pub fn internal_score_equivalence(&self) -> InternalScoreEquivalence {
        self.raw_scorer.internal_score_equivalence()
    }

    pub fn filters(&self) -> &ScorerFilters<'a> {
        &self.filters
    }

    /// Return [`FilteredBytesScorer`] if the underlying scorer supports it.
    pub fn scorer_bytes(&self) -> Option<FilteredBytesScorer<'_>> {
        Some(FilteredBytesScorer {
            scorer_bytes: self.raw_scorer.scorer_bytes()?,
            filters: &self.filters,
        })
    }

    /// Filters and calculates scores for the given slice of points IDs.
    ///
    /// For performance reasons this method mutates `point_ids`.
    ///
    /// # Arguments
    ///
    /// * `point_ids` - list of points to score.
    ///   **Warning**: This input will be wrecked during the execution.
    /// * `limit` - limits the number of points to process after filtering.
    ///   `0` means no limit.
    #[inline(always)]
    pub fn score_points(
        &mut self,
        point_ids: &mut Vec<PointOffsetType>,
        limit: usize,
    ) -> OperationResult<impl Iterator<Item = ScoredPointOffset>> {
        self.retain_matches(point_ids, limit)?;
        self.score_points_unfiltered(point_ids)
    }

    /// Filters `point_ids` as [`Self::score_points`] does, without a limit, and scores the rest
    /// with [`RawScorer::score_points`]: rescoring keeps the regular path, not the blocked kernels
    /// of [`RawScorer::score_points_scattered`].
    ///
    /// **Warning**: `point_ids` will be wrecked during the execution.
    pub fn rescore_points(
        &mut self,
        point_ids: &mut Vec<PointOffsetType>,
    ) -> OperationResult<impl Iterator<Item = ScoredPointOffset>> {
        self.retain_matches(point_ids, 0)?;

        if self.scores_buffer.len() < point_ids.len() {
            self.scores_buffer.resize(point_ids.len(), 0.0);
        }

        self.raw_scorer
            .score_points(point_ids, &mut self.scores_buffer[..point_ids.len()])?;

        Ok(std::iter::zip(point_ids.iter(), &self.scores_buffer)
            .map(|(&idx, &score)| ScoredPointOffset { idx, score }))
    }

    /// Keeps the points of `point_ids` that pass the filters, at most `limit` of them (`0`: no
    /// limit).
    #[inline(always)]
    fn retain_matches(
        &self,
        point_ids: &mut Vec<PointOffsetType>,
        limit: usize,
    ) -> OperationResult<()> {
        let mut n = self
            .filters
            .check_batched(point_ids, Select::Matches, Rest::Discard)?;
        if limit != 0 {
            n = n.min(limit);
        }
        point_ids.truncate(n);
        Ok(())
    }

    /// Scores `point_ids` as points far apart in the storage
    /// ([`RawScorer::score_points_scattered`]): this scorer scores HNSW neighbors, in search
    /// (also filtered and ACORN), graph building and healing.
    pub fn score_points_unfiltered(
        &mut self,
        point_ids: &[PointOffsetType],
    ) -> OperationResult<impl Iterator<Item = ScoredPointOffset>> {
        if self.scores_buffer.len() < point_ids.len() {
            self.scores_buffer.resize(point_ids.len(), 0.0);
        }

        self.raw_scorer
            .score_points_scattered(point_ids, &mut self.scores_buffer[..point_ids.len()])?;

        Ok(std::iter::zip(point_ids, &self.scores_buffer)
            .map(|(&idx, &score)| ScoredPointOffset { idx, score }))
    }

    pub fn score_point(&self, point_id: PointOffsetType) -> OperationResult<ScoreType> {
        self.raw_scorer.score_point(point_id)
    }

    pub fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType {
        self.raw_scorer.score_internal(point_a, point_b)
    }
}

// We keep each scorer with its queue to reduce allocations and improve data locality.
struct BatchSearch<'a> {
    raw_scorer: Box<dyn RawScorer + 'a>,
    top_k: TopK,
}

pub struct BatchFilteredSearcher<'a> {
    scorer_batch: SmallVec<[BatchSearch<'a>; 1]>,
    filters: ScorerFilters<'a>,
    /// Scoring path of the chunks of [`Self::peek_top_iter`]
    spread: ChunkSpread,
}

impl<'a> BatchFilteredSearcher<'a> {
    /// Create a new batch filtered searcher.
    ///
    /// If present, `quantized_vectors` will be used for scoring, otherwise `vectors` will be used.
    pub fn new<V, Q>(
        queries: &[&QueryVector],
        vectors: &'a V,
        quantized_vectors: Option<&'a Q>,
        filter_context: Option<OptimizedFilter<'a>>,
        top: usize,
        point_deleted: &'a BitSlice,
    ) -> OperationResult<Self>
    where
        V: VectorStorageRead + RawScorerBuilder,
        Q: QuantizedVectorsRead,
    {
        let scorer_batch = queries
            .iter()
            .map(|&query| {
                let query = query.to_owned();
                let raw_scorer = match quantized_vectors {
                    Some(quantized_vectors) => quantized_vectors.raw_scorer(query),
                    None => vectors.build_raw_scorer(query),
                };
                let top_k = TopK::new(top);
                raw_scorer.map(|raw_scorer| BatchSearch { raw_scorer, top_k })
            })
            .collect::<Result<_, _>>()?;
        let filters =
            ScorerFilters::new(filter_context, vectors.not_deleted_checker(point_deleted));
        // Quantized scorers have no blocked kernels
        let spread = match quantized_vectors {
            Some(_) => ChunkSpread::Sequential,
            None => ChunkSpread::new(queries, vectors.datatype(), vectors.dense_chunk_reads()),
        };
        Ok(Self {
            scorer_batch,
            filters,
            spread,
        })
    }

    /// Create a new batched filtered searcher for testing purposes.
    ///
    /// # Panics
    ///
    /// Panics if [`new_raw_scorer`] fails.
    #[cfg(feature = "testing")]
    pub fn new_for_test(
        vectors: &[QueryVector],
        vector_storage: &'a VectorStorageEnum,
        point_deleted: &'a BitSlice,
        top: usize,
    ) -> Self {
        let scorer_batch = vectors
            .iter()
            .map(|vector| {
                let raw_scorer = new_raw_scorer(vector.to_owned(), vector_storage).unwrap();
                BatchSearch {
                    raw_scorer,
                    top_k: TopK::new(top),
                }
            })
            .collect();
        let queries: Vec<&QueryVector> = vectors.iter().collect();
        Self {
            scorer_batch,
            filters: ScorerFilters::new(None, vector_storage.not_deleted_checker(point_deleted)),
            spread: ChunkSpread::new(
                &queries,
                vector_storage.datatype(),
                vector_storage.dense_chunk_reads(),
            ),
        }
    }

    /// Iterator over every internal point ID that isn't soft-deleted in this
    /// searcher's `point_deleted` bitslice.
    ///
    /// Does not apply deferred-point filtering — wrap with
    /// `PointMappingsRefEnum::filter_deferred_and_deleted` (or compose otherwise) before
    /// passing to [`Self::peek_top_iter`] when deferred awareness is needed.
    ///
    /// The returned iterator borrows the underlying bitslice (lifetime `'a`),
    /// independent of `&self`, so it can be composed and then passed into
    /// `peek_top_iter(self, ...)` which consumes the searcher.
    pub fn iter_not_deleted(&self) -> impl Iterator<Item = PointOffsetType> + 'a {
        self.filters
            .deleted
            .point_deleted
            .iter_zeros()
            .map(|p| p as PointOffsetType)
    }

    /// Score every non-deleted point without deferred filtering.
    ///
    /// Production paths compose `iter_not_deleted` with
    /// `PointMappingsRefEnum::filter_deferred_and_deleted` and call
    /// [`Self::peek_top_iter`] directly.
    #[cfg(feature = "testing")]
    pub fn peek_top_all(
        self,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        let iter = self.iter_not_deleted();
        self.peek_top_iter(iter, is_stopped)
    }

    /// Full-scan counterpart of [`Self::peek_top_iter`]: scores every point that
    /// is unflagged in the deletion bitmaps and in `mapping_deleted` / `shadowed`,
    /// and below `cutoff` (when `Some`). Callers obtain those three arguments from
    /// `PointMappingsRefEnum::visible_scan_masks`; the word-wise harvest via
    /// [`BatchedBitmapScan`] is what makes this beat the per-id iterator path on
    /// full scans over mostly-live segments.
    pub fn peek_top_visible(
        self,
        cutoff: Option<PointOffsetType>,
        mapping_deleted: &BitSlice,
        shadowed: &BitSlice,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        // A whole harvested 64-point block must fit into one scoring chunk.
        const { assert!(VECTOR_READ_BATCH_SIZE >= 64) };

        // A scan over the ids in storage order: always the regular path
        let Self {
            mut scorer_batch,
            filters,
            spread: _,
        } = self;

        // Ignore points without an entry in `point_deleted` (absent entries count as
        // deleted, see `NotDeletedChecker`) and points at or above the deferred cutoff.
        let mut point_count = filters.deleted.point_deleted.len();
        if let Some(cutoff) = cutoff {
            point_count = point_count.min(cutoff as usize);
        }

        let mut scan = BatchedBitmapScan::new(
            point_count,
            [
                filters.deleted.point_deleted,
                filters.deleted.vec_deleted,
                mapping_deleted,
                shadowed,
            ],
        );

        let mut chunk = [0; VECTOR_READ_BATCH_SIZE];
        let mut scores_buffer = [0.0; VECTOR_READ_BATCH_SIZE];
        loop {
            let n = scan.next_chunk(&mut chunk);
            if n == 0 {
                break;
            }
            check_process_stopped(is_stopped)?;
            score_chunk(
                &filters,
                &mut scorer_batch,
                &mut chunk[..n],
                &mut scores_buffer,
            )?;
        }

        let results = scorer_batch
            .into_iter()
            .map(|BatchSearch { top_k, .. }| top_k.into_vec())
            .collect();
        Ok(results)
    }

    /// This function expects deferred points to be already filtered from the iterator.
    pub fn peek_top_iter(
        mut self,
        mut points: impl Iterator<Item = PointOffsetType>,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        // Reuse the same buffer for all chunks, to avoid reallocation
        let mut chunk = [0; VECTOR_READ_BATCH_SIZE];
        let mut scores_buffer = [0.0; VECTOR_READ_BATCH_SIZE];

        loop {
            check_process_stopped(is_stopped)?;

            let mut chunk_size = 0;
            for point_id in &mut points {
                check_process_stopped(is_stopped)?;

                if !self.filters.check_vector(point_id) {
                    continue;
                }
                chunk[chunk_size] = point_id;
                chunk_size += 1;
                if chunk_size == VECTOR_READ_BATCH_SIZE {
                    break;
                }
            }

            if chunk_size == 0 {
                break;
            }

            // A filter's ids come in storage order or spread over the segment (a range index)
            let scattered = self.spread.is_scattered(&chunk[..chunk_size]);

            // Switching the loops improves batching performance, but slightly degrades single-query performance.
            for BatchSearch { raw_scorer, top_k } in &mut self.scorer_batch {
                let (ids, scores) = (&chunk[..chunk_size], &mut scores_buffer[..chunk_size]);
                if scattered {
                    raw_scorer.score_points_scattered(ids, scores)?;
                } else {
                    raw_scorer.score_points(ids, scores)?;
                }

                for i in 0..chunk_size {
                    top_k.push(ScoredPointOffset {
                        idx: chunk[i],
                        score: scores_buffer[i],
                    });
                }
            }
        }

        let results = self
            .scorer_batch
            .into_iter()
            .map(|BatchSearch { top_k, .. }| top_k.into_vec())
            .collect();
        Ok(results)
    }
}

/// Score one harvested chunk against every scorer and push into its queue.
/// Applies `filter_context` if present; the deletion bitmaps were already folded into the harvest masks by the caller.
fn score_chunk(
    filters: &ScorerFilters<'_>,
    scorer_batch: &mut [BatchSearch<'_>],
    chunk: &mut [PointOffsetType],
    scores_buffer: &mut [ScoreType; VECTOR_READ_BATCH_SIZE],
) -> OperationResult<()> {
    let n = match &filters.filter_context {
        Some(f) => f.check_batched(chunk, Select::Matches, Rest::Discard)?,
        None => chunk.len(),
    };
    let chunk = &chunk[..n];
    if chunk.is_empty() {
        return Ok(());
    }
    for BatchSearch { raw_scorer, top_k } in scorer_batch {
        raw_scorer.score_points(chunk, &mut scores_buffer[..chunk.len()])?;
        for i in 0..chunk.len() {
            top_k.push(ScoredPointOffset {
                idx: chunk[i],
                score: scores_buffer[i],
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::bitvec::{BitSliceExt as _, BitVec};
    use quantization::turboquant::TQBits;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::data_types::vectors::{MultiDenseVectorInternal, VectorElementType, VectorRef};
    use crate::types::{
        Distance, MultiVectorConfig, QuantizationConfig, TurboQuantBitSize,
        TurboQuantQuantizationConfig, TurboQuantization,
    };
    use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
    use crate::vector_storage::multi_dense::volatile_multi_dense_vector_storage::new_volatile_multi_dense_vector_storage;
    use crate::vector_storage::quantized::quantized_vectors::{
        QuantizedVectors, QuantizedVectorsStorageType,
    };
    use crate::vector_storage::turbo::appendable_turbo_vector_storage::open_appendable_turbo_vector_storage;
    use crate::vector_storage::turbo::multi_turbo::appendable_mmap_multi_turbo_vector_storage::open_appendable_turbo_multi_vector_storage;
    use crate::vector_storage::{DEFAULT_STOPPED, VectorStorage as _, VectorStorageEnum};

    fn random_mask(rng: &mut StdRng, len: usize, rate: f64) -> BitVec {
        let mut mask = BitVec::repeat(false, len);
        for i in 0..len {
            if rng.random_bool(rate) {
                mask.set(i, true);
            }
        }
        mask
    }

    /// [`BatchFilteredSearcher::peek_top_visible`] must reproduce the iterator
    /// path exactly for every combination of deletion bitmaps (including
    /// lengths that are not word multiples and differ from the point count),
    /// extra masks, and deferred cutoff.
    #[test]
    fn peek_top_visible_matches_iter_reference() {
        const TOTAL: usize = 300;
        const DIM: usize = 4;
        const TOP: usize = 20;

        let mut rng = StdRng::seed_from_u64(42);
        let _scope = ambient::test_guard();

        let mut storage = new_volatile_dense_vector_storage(DIM, Distance::Dot);
        for i in 0..TOTAL {
            let vector: Vec<f32> = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
            storage
                .insert_vector(i as PointOffsetType, vector.as_slice().into())
                .unwrap();
        }
        for i in 0..TOTAL {
            if rng.random_bool(0.15) {
                storage.delete_vector(i as PointOffsetType).unwrap();
            }
        }

        let queries: Vec<QueryVector> = (0..2)
            .map(|_| {
                let v: Vec<f32> = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
                v.as_slice().into()
            })
            .collect();

        let empty = BitVec::new();
        let all_live = BitVec::repeat(false, TOTAL);
        let mut dead_prefix = BitVec::repeat(false, TOTAL);
        for i in 0..200 {
            dead_prefix.set(i, true);
        }

        // (point_deleted, mapping_deleted, shadowed, cutoff)
        let cases: Vec<(BitVec, BitVec, BitVec, Option<PointOffsetType>)> = vec![
            // All alive, no extra bitmaps, no cutoff — the fully-live block
            // fast path.
            (all_live.clone(), empty.clone(), empty.clone(), None),
            // Empty point_deleted bitmap: everything counts as deleted.
            (BitVec::new(), empty.clone(), empty.clone(), None),
            // Random deletions everywhere; extra bitmaps shorter and longer
            // than the point count.
            (
                random_mask(&mut rng, TOTAL, 0.3),
                random_mask(&mut rng, 100, 0.5),
                random_mask(&mut rng, 400, 0.2),
                None,
            ),
            // point_deleted shorter than the storage: tail points excluded.
            (
                random_mask(&mut rng, 250, 0.1),
                empty.clone(),
                empty.clone(),
                None,
            ),
            // Deferred cutoff mid-word, at zero, and beyond the range.
            (
                random_mask(&mut rng, TOTAL, 0.2),
                random_mask(&mut rng, TOTAL, 0.1),
                empty.clone(),
                Some(150),
            ),
            (all_live.clone(), empty.clone(), empty.clone(), Some(0)),
            (all_live.clone(), empty.clone(), empty.clone(), Some(1000)),
            // Exactly one word.
            (
                random_mask(&mut rng, 64, 0.4),
                empty.clone(),
                empty.clone(),
                None,
            ),
            // Long fully-dead stretch before the live region.
            (dead_prefix, empty.clone(), empty.clone(), None),
        ];

        for (case_idx, (point_deleted, mapping_deleted, shadowed, cutoff)) in
            cases.iter().enumerate()
        {
            let visible =
                BatchFilteredSearcher::new_for_test(&queries, &storage, point_deleted, TOP)
                    .peek_top_visible(*cutoff, mapping_deleted, shadowed, &DEFAULT_STOPPED)
                    .unwrap();

            // Reference: the same visibility predicate applied id by id
            // through the iterator path (`peek_top_iter` re-checks the
            // deletion bitmaps itself via `check_vector`).
            let bound = cutoff.map_or(usize::MAX, |c| c as usize);
            let ids = (0..TOTAL as PointOffsetType).filter(|&id| {
                (id as usize) < bound
                    && !mapping_deleted.get_bit(id as usize).unwrap_or(false)
                    && !shadowed.get_bit(id as usize).unwrap_or(false)
            });
            let reference =
                BatchFilteredSearcher::new_for_test(&queries, &storage, point_deleted, TOP)
                    .peek_top_iter(ids, &DEFAULT_STOPPED)
                    .unwrap();

            assert_eq!(visible, reference, "case {case_idx}");
        }
    }

    /// Where the build's vectors are TurboQuant codes.
    #[derive(Clone, Copy, Debug)]
    enum TurboVectors {
        /// TurboQuant quantization of dense f32 vectors
        Quantized(TurboQuantBitSize),
        /// TurboQuant quantization of multivectors
        MultiQuantized(TurboQuantBitSize),
        /// A dense Turbo datatype storage
        Datatype(TQBits),
        /// A multivector Turbo datatype storage
        MultiDatatype(TQBits),
    }

    /// The build scores from a stored point exactly as `score_internal` scores two stored points:
    /// TurboQuant codes against codes, never an original vector against codes.
    #[rstest::rstest]
    fn internal_scorer_scores_turbo_codes_symmetrically(
        #[values(
            TurboVectors::Quantized(TurboQuantBitSize::Bits1),
            TurboVectors::Quantized(TurboQuantBitSize::Bits2),
            TurboVectors::Quantized(TurboQuantBitSize::Bits4),
            TurboVectors::Quantized(TurboQuantBitSize::Bits8),
            TurboVectors::MultiQuantized(TurboQuantBitSize::Bits4),
            TurboVectors::Datatype(TQBits::Bits4),
            TurboVectors::Datatype(TQBits::Bits8),
            TurboVectors::Datatype(TQBits::Bits16),
            TurboVectors::MultiDatatype(TQBits::Bits8)
        )]
        vectors: TurboVectors,
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid, Distance::Manhattan)]
        distance: Distance,
    ) {
        const POINTS: usize = 80;
        const DIM: usize = 48;
        const INNER: usize = 3;

        let _scope = ambient::test_guard();
        let mut rng = StdRng::seed_from_u64(42);
        let dir = tempfile::tempdir().unwrap();
        let multi_config = MultiVectorConfig::default();
        let mut storage = match vectors {
            TurboVectors::Quantized(_) => new_volatile_dense_vector_storage(DIM, distance),
            TurboVectors::MultiQuantized(_) => {
                new_volatile_multi_dense_vector_storage(DIM, distance, multi_config)
            }
            TurboVectors::Datatype(bits) => {
                VectorStorageEnum::DenseTurboAppendableMemmap(Box::new(
                    open_appendable_turbo_vector_storage(dir.path(), DIM, distance, bits, true)
                        .unwrap(),
                ))
            }
            TurboVectors::MultiDatatype(bits) => VectorStorageEnum::MultiDenseTurbo(Box::new(
                open_appendable_turbo_multi_vector_storage(
                    dir.path(),
                    DIM,
                    distance,
                    bits,
                    multi_config,
                    true,
                )
                .unwrap(),
            )),
        };
        let mut random_vector = || -> Vec<f32> {
            let vector = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
            distance.preprocess_vector::<VectorElementType>(vector)
        };
        for id in 0..POINTS as PointOffsetType {
            match vectors {
                TurboVectors::Quantized(_) | TurboVectors::Datatype(_) => {
                    let vector = random_vector();
                    storage.insert_vector(id, VectorRef::from(&vector)).unwrap();
                }
                TurboVectors::MultiQuantized(_) | TurboVectors::MultiDatatype(_) => {
                    let flattened: Vec<f32> = (0..INNER).flat_map(|_| random_vector()).collect();
                    let multivector = MultiDenseVectorInternal::new(flattened, DIM);
                    storage
                        .insert_vector(id, VectorRef::from(&multivector))
                        .unwrap();
                }
            }
        }
        let quantization_bits = match vectors {
            TurboVectors::Quantized(bits) | TurboVectors::MultiQuantized(bits) => Some(bits),
            TurboVectors::Datatype(_) | TurboVectors::MultiDatatype(_) => None,
        };
        #[expect(deprecated, reason = "always_ram")]
        let quantized = quantization_bits.map(|bits| {
            let config = QuantizationConfig::Turbo(TurboQuantization {
                turbo: TurboQuantQuantizationConfig {
                    always_ram: None,
                    memory: None,
                    bits: Some(bits),
                },
            });
            QuantizedVectors::create(
                &storage,
                &config,
                QuantizedVectorsStorageType::Immutable,
                &dir.path().join("quantized"),
                1,
                &DEFAULT_STOPPED,
            )
            .unwrap()
        });

        let deleted = BitVec::repeat(false, POINTS);
        let ids: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        for point in [0, 13] {
            let scorer = FilteredScorer::new_internal(
                point,
                &storage,
                quantized.as_ref(),
                None,
                storage.not_deleted_checker(&deleted),
            )
            .unwrap();
            assert_eq!(
                scorer.internal_score_equivalence(),
                InternalScoreEquivalence::Equivalent,
            );
            let mut scores = vec![0.0; POINTS];
            scorer.raw_scorer.score_points(&ids, &mut scores).unwrap();
            for (&id, &score) in ids.iter().zip(&scores) {
                // Equal values: the sums of a multivector may differ in the sign of a zero
                let internal = scorer.raw_scorer.score_internal(point, id);
                assert!(
                    score == internal,
                    "{vectors:?}, {distance:?}, point {point}, id {id}: {score} != {internal}",
                );
            }
        }
    }

    #[test]
    fn internal_scorer_matches_score_internal_for_stored_vectors() {
        use crate::spaces::metric::Metric;
        use crate::spaces::simple::CosineMetric;
        use crate::types::{
            BinaryQuantizationConfig, CompressionRatio, Memory, ProductQuantizationConfig,
            ScalarQuantizationConfig, ScalarType,
        };
        use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_byte_vector_storage;
        use crate::vector_storage::multi_dense::volatile_multi_dense_vector_storage::new_volatile_multi_dense_vector_storage_half;

        let _scope = ambient::test_guard();
        let dir = tempfile::tempdir().unwrap();

        let assert_internal_parity =
            |storage: &VectorStorageEnum, quantized: Option<&QuantizedVectors>, label: &str| {
                let count = storage.total_vector_count();
                let deleted = BitVec::repeat(false, count);
                let ids: Vec<PointOffsetType> = (0..count as PointOffsetType).collect();
                for &point in &ids {
                    let scorer = FilteredScorer::new_internal(
                        point,
                        storage,
                        quantized,
                        None,
                        storage.not_deleted_checker(&deleted),
                    )
                    .unwrap();
                    assert_eq!(
                        scorer.internal_score_equivalence(),
                        InternalScoreEquivalence::Equivalent,
                        "{label}: expected Equivalent",
                    );
                    let mut scores = vec![0.0; count];
                    scorer.raw_scorer.score_points(&ids, &mut scores).unwrap();
                    for (&id, &score) in ids.iter().zip(&scores) {
                        let internal = scorer.raw_scorer.score_internal(point, id);
                        assert!(
                            score == internal,
                            "{label}: point {point}, id {id}: {score} != {internal}",
                        );
                    }
                }
            };

        // 1. Unquantized dense Float32 + Cosine:
        //    - 1,536-D AVX re-normalization counterexample (`1.5` at index 0, `0.00035` at
        //      subsequent multiples of 32, normalized once via `CosineMetric::preprocess`),
        //    - a non-unit vector inserted directly without normalization,
        //    - and reference vectors to score against.
        let mut avx_drift = vec![0.0f32; 1536];
        avx_drift[0] = 1.5;
        for idx in (32..1536).step_by(32) {
            avx_drift[idx] = 0.00035;
        }
        let avx_drift = <CosineMetric as Metric<f32>>::preprocess(avx_drift);
        let mut non_unit = vec![0.0f32; 1536];
        non_unit[0] = 3.0;
        non_unit[32] = 4.0;
        let mut basis_0 = vec![0.0f32; 1536];
        basis_0[0] = 1.0;
        let mut basis_32 = vec![0.0f32; 1536];
        basis_32[32] = 1.0;

        let mut f32_dense = new_volatile_dense_vector_storage(1536, Distance::Cosine);
        f32_dense
            .insert_vector(0, VectorRef::from(&avx_drift))
            .unwrap();
        f32_dense
            .insert_vector(1, VectorRef::from(&non_unit))
            .unwrap();
        f32_dense
            .insert_vector(2, VectorRef::from(&basis_0))
            .unwrap();
        f32_dense
            .insert_vector(3, VectorRef::from(&basis_32))
            .unwrap();
        assert_internal_parity(&f32_dense, None, "dense f32 cosine");

        // External `FilteredScorer::new` must report Divergent conservatively.
        let deleted_4 = BitVec::repeat(false, 4);
        let external_scorer = FilteredScorer::new(
            QueryVector::from(avx_drift.clone()),
            &f32_dense,
            None::<&QuantizedVectors>,
            None,
            &deleted_4,
        )
        .unwrap();
        assert_eq!(
            external_scorer.internal_score_equivalence(),
            InternalScoreEquivalence::Divergent,
        );

        // `new_block_scorer` with a non-identity `to_global` mapping must forward `Equivalent`
        // and preserve local-ID batch `score_points == score_internal` parity.
        let to_global: [PointOffsetType; 3] = [3, 0, 1];
        let block_deleted = BitVec::repeat(false, to_global.len());
        let local_ids: Vec<PointOffsetType> = (0..to_global.len() as PointOffsetType).collect();
        for (local_idx, &global_id) in to_global.iter().enumerate() {
            let block_scorer = FilteredScorer::new_block_scorer(
                global_id,
                &to_global,
                &f32_dense,
                None::<&QuantizedVectors>,
                &block_deleted,
            )
            .unwrap();
            assert_eq!(
                block_scorer.internal_score_equivalence(),
                InternalScoreEquivalence::Equivalent,
            );
            let mut scores = vec![0.0; local_ids.len()];
            block_scorer
                .raw_scorer
                .score_points(&local_ids, &mut scores)
                .unwrap();
            for (&local_other, &score) in local_ids.iter().zip(&scores) {
                let internal = block_scorer
                    .raw_scorer
                    .score_internal(local_idx as PointOffsetType, local_other);
                assert!(
                    score == internal,
                    "block f32 cosine: local {local_idx} (global {global_id}), other {local_other}: {score} != {internal}",
                );
            }
        }

        // 2. Unquantized multi-dense Float32 + Cosine (1,536-D AVX drift row + orthogonal row)
        let mut f32_multi = new_volatile_multi_dense_vector_storage(
            1536,
            Distance::Cosine,
            MultiVectorConfig::default(),
        );
        let m_avx = MultiDenseVectorInternal::try_from(vec![avx_drift, basis_32.clone()]).unwrap();
        let m_ref = MultiDenseVectorInternal::try_from(vec![basis_0, basis_32]).unwrap();
        f32_multi.insert_vector(0, VectorRef::from(&m_avx)).unwrap();
        f32_multi.insert_vector(1, VectorRef::from(&m_ref)).unwrap();
        assert_internal_parity(&f32_multi, None, "multi-dense f32 cosine");

        // 3. In-memory multi-dense Float16 + Cosine with known f16 lane-shift vector
        let a = 0.50023f32;
        let b = (1.0f32 - 3.0 * a * a).sqrt();
        let v0 = vec![a, a, a, b];
        let v1 = vec![0.0, 0.0, 0.0, 1.0];
        let mut f16_multi = new_volatile_multi_dense_vector_storage_half(
            4,
            Distance::Cosine,
            MultiVectorConfig::default(),
        );
        let mf16_0 =
            MultiDenseVectorInternal::try_from(vec![v0, vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
        let mf16_1 = MultiDenseVectorInternal::try_from(vec![v1]).unwrap();
        f16_multi
            .insert_vector(0, VectorRef::from(&mf16_0))
            .unwrap();
        f16_multi
            .insert_vector(1, VectorRef::from(&mf16_1))
            .unwrap();
        assert_internal_parity(&f16_multi, None, "multi-dense f16 cosine");

        // 4. Unquantized Uint8 + Cosine
        let mut u8_dense = new_volatile_dense_byte_vector_storage(4, Distance::Cosine);
        u8_dense
            .insert_vector(0, VectorRef::from(&[10.0, 20.0, 30.0, 40.0][..]))
            .unwrap();
        u8_dense
            .insert_vector(1, VectorRef::from(&[5.0, 15.0, 25.0, 35.0][..]))
            .unwrap();
        u8_dense
            .insert_vector(2, VectorRef::from(&[255.0, 0.0, 128.0, 64.0][..]))
            .unwrap();
        assert_internal_parity(&u8_dense, None, "dense u8 cosine");

        // 5. Quantized SQ8, BQ, and PQ over dense Float32 + Cosine
        const Q_DIM: usize = 32;
        const Q_POINTS: usize = 32;
        let mut rng = StdRng::seed_from_u64(123);
        let mut q_storage = new_volatile_dense_vector_storage(Q_DIM, Distance::Cosine);
        for id in 0..Q_POINTS as PointOffsetType {
            let v: Vec<f32> = (0..Q_DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
            let v = Distance::Cosine.preprocess_vector::<VectorElementType>(v);
            q_storage.insert_vector(id, VectorRef::from(&v)).unwrap();
        }

        #[expect(deprecated, reason = "always_ram")]
        let sq8_config = QuantizationConfig::from(ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: Some(0.99),
            always_ram: None,
            memory: Some(Memory::Pinned),
        });
        let sq8 = QuantizedVectors::create(
            &q_storage,
            &sq8_config,
            QuantizedVectorsStorageType::Immutable,
            &dir.path().join("sq8"),
            1,
            &DEFAULT_STOPPED,
        )
        .unwrap();
        assert_internal_parity(&q_storage, Some(&sq8), "quantized SQ8");

        // Also verify `new_block_scorer` with non-identity `to_global` on certified SQ8
        let q_to_global: [PointOffsetType; 4] = [17, 3, 29, 0];
        let q_block_deleted = BitVec::repeat(false, q_to_global.len());
        let q_local_ids: Vec<PointOffsetType> = (0..q_to_global.len() as PointOffsetType).collect();
        let sq8_block_scorer = FilteredScorer::new_block_scorer(
            q_to_global[0],
            &q_to_global,
            &q_storage,
            Some(&sq8),
            &q_block_deleted,
        )
        .unwrap();
        assert_eq!(
            sq8_block_scorer.internal_score_equivalence(),
            InternalScoreEquivalence::Equivalent,
        );
        let mut sq8_block_scores = vec![0.0; q_local_ids.len()];
        sq8_block_scorer
            .raw_scorer
            .score_points(&q_local_ids, &mut sq8_block_scores)
            .unwrap();
        for (&local_other, &score) in q_local_ids.iter().zip(&sq8_block_scores) {
            let internal = sq8_block_scorer.raw_scorer.score_internal(0, local_other);
            assert!(
                score == internal,
                "block SQ8: local 0, other {local_other}: {score} != {internal}",
            );
        }

        #[expect(deprecated, reason = "always_ram")]
        let bq_config = QuantizationConfig::from(BinaryQuantizationConfig {
            always_ram: None,
            memory: Some(Memory::Pinned),
            encoding: None,
            query_encoding: None,
        });
        let bq = QuantizedVectors::create(
            &q_storage,
            &bq_config,
            QuantizedVectorsStorageType::Immutable,
            &dir.path().join("bq"),
            1,
            &DEFAULT_STOPPED,
        )
        .unwrap();
        assert_internal_parity(&q_storage, Some(&bq), "quantized BQ");

        #[expect(deprecated, reason = "always_ram")]
        let pq_config = QuantizationConfig::from(ProductQuantizationConfig {
            compression: CompressionRatio::X4,
            always_ram: None,
            memory: Some(Memory::Pinned),
        });
        let pq = QuantizedVectors::create(
            &q_storage,
            &pq_config,
            QuantizedVectorsStorageType::Immutable,
            &dir.path().join("pq"),
            1,
            &DEFAULT_STOPPED,
        )
        .unwrap();
        let q_deleted = BitVec::repeat(false, Q_POINTS);
        let pq_internal_scorer = FilteredScorer::new_internal(
            0,
            &q_storage,
            Some(&pq),
            None,
            q_storage.not_deleted_checker(&q_deleted),
        )
        .unwrap();
        assert_eq!(
            pq_internal_scorer.internal_score_equivalence(),
            InternalScoreEquivalence::Divergent,
        );
        let pq_block_scorer = FilteredScorer::new_block_scorer(
            q_to_global[0],
            &q_to_global,
            &q_storage,
            Some(&pq),
            &q_block_deleted,
        )
        .unwrap();
        assert_eq!(
            pq_block_scorer.internal_score_equivalence(),
            InternalScoreEquivalence::Divergent,
        );
    }
}
