use std::borrow::Cow;
use std::cell::Cell;
use std::path::PathBuf;
use std::slice;

use ahash::HashMapExt as _;
use common::ambient::hw::HwMetric;
use common::mmap::Flusher;
use common::typelevel::False;
use common::types::{PointOffsetType, ScoreType};
use quantization::encoded_vectors_binary::{BitsStoreType, EncodedVectorsBin};
use quantization::encoded_vectors_tq::EncodedVectorsTQ;
use quantization::{
    DistanceType, EncodedStorage, EncodedVectors, EncodedVectorsPQ, EncodedVectorsU8,
    EncodedVectorsWrite,
};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::{TypedMultiDenseVectorRef, VectorElementType};
use crate::types::{MultiVectorComparator, MultiVectorConfig};
use crate::vector_storage::query_scorer::quantized_euclidean_max_sim;

mod live_reload;
mod offsets;

pub use offsets::{
    MultivectorOffsetsStorageChunked, MultivectorOffsetsStorageChunkedRead,
    MultivectorOffsetsStorageMmap, MultivectorOffsetsStorageRam,
};

#[derive(
    Copy,
    Clone,
    Debug,
    Default,
    PartialEq,
    Deserialize,
    Serialize,
    bytemuck::Pod,
    bytemuck::Zeroable,
)]
#[repr(C)]
pub struct MultivectorOffset {
    pub start: PointOffsetType,
    pub count: PointOffsetType,
}

pub trait MultivectorOffsets {
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset;
}

#[allow(clippy::len_without_is_empty)]
pub trait MultivectorOffsetsStorage: Sized {
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset;

    /// Invoke `callback(index, offset)` for each `ids[index]`, in order.
    fn for_each_offset(
        &self,
        ids: &[PointOffsetType],
        callback: impl FnMut(usize, MultivectorOffset),
    ) -> OperationResult<()>;

    fn len(&self) -> usize;

    fn files(&self) -> Vec<PathBuf>;

    fn immutable_files(&self) -> Vec<PathBuf>;

    fn heap_size_bytes(&self) -> usize;
}

pub trait MultivectorOffsetsStorageWrite: MultivectorOffsetsStorage {
    fn upsert_offset(
        &mut self,
        id: PointOffsetType,
        offset: MultivectorOffset,
    ) -> std::io::Result<()>;

    fn flusher(&self) -> Flusher;
}

/// Transform only the winning score of each query row, before adding the rows.
/// Compute the transform once when the storage is created or reopened.
#[derive(Clone, Copy)]
pub(super) enum MaxSimMetric {
    Raw,
    Euclid,
    BinaryEuclid { dim: f32 },
}

impl MaxSimMetric {
    fn from_distance(distance: DistanceType) -> Self {
        if distance == DistanceType::L2 {
            Self::Euclid
        } else {
            Self::Raw
        }
    }

    #[inline]
    fn contribution(self, score: ScoreType) -> ScoreType {
        match self {
            Self::Raw => score,
            Self::Euclid => quantized_euclidean_max_sim(score),
            // Binary L2 returns dim - 2h for h differing bits. In the +/-1
            // representation the squared distance is 4h.
            Self::BinaryEuclid { dim } => -(2.0 * (dim - score)).max(0.0).sqrt(),
        }
    }
}

impl<S: EncodedStorage> From<&EncodedVectorsU8<S>> for MaxSimMetric {
    fn from(storage: &EncodedVectorsU8<S>) -> Self {
        Self::from_distance(storage.distance_type())
    }
}

impl<S: EncodedStorage> From<&EncodedVectorsPQ<S>> for MaxSimMetric {
    fn from(storage: &EncodedVectorsPQ<S>) -> Self {
        Self::from_distance(storage.get_metadata().vector_parameters.distance_type)
    }
}

impl<S: EncodedStorage> From<&EncodedVectorsTQ<S>> for MaxSimMetric {
    fn from(storage: &EncodedVectorsTQ<S>) -> Self {
        Self::from_distance(storage.get_metadata().vector_parameters.distance_type)
    }
}

impl<B: BitsStoreType, S: EncodedStorage> From<&EncodedVectorsBin<B, S>> for MaxSimMetric {
    fn from(storage: &EncodedVectorsBin<B, S>) -> Self {
        let params = storage.get_vector_parameters();
        if params.distance_type == DistanceType::L2 {
            Self::BinaryEuclid {
                dim: params.dim as f32,
            }
        } else {
            Self::Raw
        }
    }
}

pub struct QuantizedMultivectorStorage<QuantizedStorage, TMultivectorOffsetsStorage>
where
    QuantizedStorage: EncodedVectors,
    TMultivectorOffsetsStorage: MultivectorOffsetsStorage,
{
    quantized_storage: QuantizedStorage,
    offsets: TMultivectorOffsetsStorage,
    dim: usize,
    multi_vector_config: MultiVectorConfig,
    metric: MaxSimMetric,
}

pub type DynScore<'a, Query> = dyn Fn(&Vec<Query>) -> ScoreType + 'a;

impl<QuantizedStorage, TMultivectorOffsetsStorage>
    QuantizedMultivectorStorage<QuantizedStorage, TMultivectorOffsetsStorage>
where
    QuantizedStorage: EncodedVectors,
    TMultivectorOffsetsStorage: MultivectorOffsetsStorage,
{
    pub fn storage(&self) -> &QuantizedStorage {
        &self.quantized_storage
    }

    pub fn storage_mut(&mut self) -> &mut QuantizedStorage {
        &mut self.quantized_storage
    }

    pub fn offsets_storage(&self) -> &TMultivectorOffsetsStorage {
        &self.offsets
    }

    pub fn offsets_storage_mut(&mut self) -> &mut TMultivectorOffsetsStorage {
        &mut self.offsets
    }

    pub(super) fn new(
        dim: usize,
        quantized_storage: QuantizedStorage,
        offsets: TMultivectorOffsetsStorage,
        multi_vector_config: MultiVectorConfig,
    ) -> Self
    where
        for<'a> MaxSimMetric: From<&'a QuantizedStorage>,
    {
        Self {
            metric: MaxSimMetric::from(&quantized_storage),
            quantized_storage,
            offsets,
            dim,
            multi_vector_config,
        }
    }

    #[inline]
    pub fn score_points_batch<F>(
        &self,
        point_ids: &[PointOffsetType],
        scorer: F,
        scores: &mut [ScoreType],
    ) -> OperationResult<()>
    where
        F: Fn(&DynScore<QuantizedStorage::EncodedQuery>) -> ScoreType,
    {
        self.score_points_batch_with_metric(point_ids, scorer, scores, self.metric)
    }

    pub(super) fn metric(&self) -> MaxSimMetric {
        self.metric
    }

    #[inline]
    pub(super) fn score_points_batch_with_metric<F>(
        &self,
        point_ids: &[PointOffsetType],
        scorer: F,
        scores: &mut [ScoreType],
        metric: MaxSimMetric,
    ) -> OperationResult<()>
    where
        F: Fn(&DynScore<QuantizedStorage::EncodedQuery>) -> ScoreType,
    {
        debug_assert_eq!(point_ids.len(), scores.len());

        if QuantizedStorage::is_in_ram_or_mmap() {
            // This function is optimized of in-ram access
            // it doesn't do extra mem copies and assume reference access
            self.score_points_batch_in_mem_like(point_ids, scorer, scores, metric)
        } else {
            // Optimized for remote access from external storage,
            // does memory copy, but minimizes assessed to external storage
            self.score_points_batch_uring_like(point_ids, scorer, scores, metric)
        }
    }

    #[inline]
    fn score_points_batch_in_mem_like<F>(
        &self,
        point_ids: &[PointOffsetType],
        scorer: F,
        scores: &mut [ScoreType],
        metric: MaxSimMetric,
    ) -> OperationResult<()>
    where
        F: Fn(&DynScore<QuantizedStorage::EncodedQuery>) -> ScoreType,
    {
        match self.multi_vector_config.comparator {
            MultiVectorComparator::MaxSim => (),
        }

        // `scorer` takes an infallible closure, so a failed read is kept here
        // and returned once the point it failed on is scored.
        let failed = Cell::new(None);
        for (index, &point_id) in point_ids.iter().enumerate() {
            scores[index] = scorer(&|query| {
                self.score_point_max_similarity(query, point_id, metric)
                    .unwrap_or_else(|err| {
                        failed.set(Some(err));
                        ScoreType::NEG_INFINITY
                    })
            });
            if let Some(err) = failed.take() {
                return Err(err);
            }
        }
        Ok(())
    }

    #[inline]
    fn score_points_batch_uring_like<F>(
        &self,
        point_ids: &[PointOffsetType],
        scorer: F,
        scores: &mut [ScoreType],
        metric: MaxSimMetric,
    ) -> OperationResult<()>
    where
        F: Fn(&DynScore<QuantizedStorage::EncodedQuery>) -> ScoreType,
    {
        match self.multi_vector_config.comparator {
            MultiVectorComparator::MaxSim => (),
        }

        self.for_each_in_multi_batch(point_ids, |index, multi_vector| {
            scores[index] =
                scorer(&|query| self.score_vector_max_similarity(query, multi_vector, metric));
        })
    }

    /// Read the quantized sub-vectors for a batch of multi-vector points and hand
    /// each point's complete multi-vector to `callback`.
    ///
    /// Every point is a multi-vector: a run of `count` quantized sub-vectors stored
    /// contiguously in `quantized_storage`, starting at `MultivectorOffset::start`.
    /// To read them in one batched pass we:
    ///
    /// 1. resolve each point's offset and flatten every sub-vector into
    ///    `sub_vector_offsets` (one storage offset per sub-vector), keeping the
    ///    index-aligned `owners` array that records, per sub-vector, which point it
    ///    belongs to and how long that point's multi-vector is;
    /// 2. read all sub-vectors in a single batched pass and regroup them back into
    ///    per-point multi-vectors before invoking `callback(point_index, &[..])`.
    fn for_each_in_multi_batch(
        &self,
        point_ids: &[PointOffsetType],
        mut callback: impl FnMut(usize, &[Cow<'_, [u8]>]),
    ) -> OperationResult<()> {
        debug_assert!(point_ids.len() <= u32::MAX as usize);

        /// Identifies, for a single sub-vector read, the multi-vector it is part of.
        #[derive(Copy, Clone)]
        struct SubVectorOwner {
            /// Position within `point_ids` of the point this sub-vector belongs to
            /// (also the slot `callback` reports this point's result to).
            point_index: u32,
            /// Number of sub-vectors that make up this point's multi-vector, i.e. how
            /// many reads must be regrouped before the multi-vector is complete.
            multi_vector_len: u32,
        }

        // Flattened reads: `sub_vector_offsets[i]` is the storage offset of the i-th
        // sub-vector to read, and `owners[i]` says which point owns it. The two arrays
        // grow together and stay index-aligned.
        let mut owners = Vec::with_capacity(point_ids.len());
        let mut sub_vector_offsets = Vec::with_capacity(point_ids.len());

        self.offsets
            .for_each_offset(point_ids, |point_index, offset| {
                for _ in 0..offset.count {
                    owners.push(SubVectorOwner {
                        point_index: point_index as u32,
                        multi_vector_len: offset.count,
                    });
                }

                sub_vector_offsets.extend(offset.start..offset.start + offset.count);
            })?;

        let mul = usize::from(self.quantized_storage.is_cold()); // Reads from RAM don't count as IO.
        HwMetric::VectorIoRead.bump(sub_vector_offsets.len() * self.quantized_vector_size() * mul);

        // Reads may complete in any order, so we buffer each point's sub-vectors
        // (keyed by `point_index`) and emit the multi-vector once all of them have
        // arrived — `owners[sub_vector_index]` maps every read back to its point
        // regardless of completion order. Single-sub-vector points skip the buffer
        // (and the owning copy it would require) and are emitted directly.
        let mut partial_multi_vectors: ahash::HashMap<u32, SmallVec<[Cow<'_, [u8]>; 4]>> =
            ahash::HashMap::new();

        self.quantized_storage.for_each_batch(
            &sub_vector_offsets,
            |sub_vector_index, sub_vector| {
                let SubVectorOwner {
                    point_index,
                    multi_vector_len,
                } = owners[sub_vector_index];

                if multi_vector_len == 1 {
                    // The whole multi-vector is this one sub-vector: hand it directly
                    // without buffering, no copy.
                    callback(point_index as _, slice::from_ref(&sub_vector));
                    return;
                }

                // This sub-vector must outlive the reads of the point's remaining
                // sub-vectors, so it has to be owned. `into_owned` takes the Vec
                // directly when the backend already returned an owned buffer (as the
                // io_uring-like backends this path targets do) — only a borrowed Cow
                // (e.g. mmap) would copy here, and that case doesn't reach this path.
                let buffer = partial_multi_vectors.entry(point_index).or_default();
                buffer.push(Cow::Owned(sub_vector.into_owned()));

                if buffer.len() == multi_vector_len as usize {
                    // Last sub-vector of this point arrived. Remove the buffer to take
                    // ownership of the completed multi-vector (and keep the map empty
                    // once every point is emitted), then hand it to the callback.
                    let multi_vector = partial_multi_vectors
                        .remove(&point_index)
                        .expect("multi-vector buffered");
                    callback(point_index as _, &multi_vector);
                }
            },
        )?;

        debug_assert!(partial_multi_vectors.is_empty());
        Ok(())
    }

    /// Custom `score_max_similarity` implementation for quantized vectors.
    /// Efficient for io_uring storage implementation.
    fn score_vector_max_similarity(
        &self,
        query: &[QuantizedStorage::EncodedQuery],
        multi_vector: &[Cow<'_, [u8]>],
        metric: MaxSimMetric,
    ) -> ScoreType {
        let mut sum = 0.0;

        for inner_query in query {
            let mut max_sim = ScoreType::NEG_INFINITY;

            // manual `max_by` for performance
            for vector in multi_vector {
                let sim = self.quantized_storage.score(inner_query, vector);

                if max_sim < sim {
                    max_sim = sim;
                }
            }

            sum += metric.contribution(max_sim);
        }

        sum
    }

    /// Custom `score_max_similarity` implementation for quantized vectors.
    /// Efficient for in-RAM and mmap storage implementations.
    fn score_point_max_similarity(
        &self,
        query: &[QuantizedStorage::EncodedQuery],
        point_id: PointOffsetType,
        metric: MaxSimMetric,
    ) -> OperationResult<ScoreType> {
        let mut offset = MultivectorOffset::default();
        self.offsets
            .for_each_offset(slice::from_ref(&point_id), |_, found| offset = found)?;
        let offsets: SmallVec<[_; 8]> = (offset.start..offset.start + offset.count).collect();

        let mut max_sim: SmallVec<[_; 8]> = SmallVec::new();
        max_sim.resize(query.len(), ScoreType::NEG_INFINITY);

        self.quantized_storage
            .for_each_batch(&offsets, |_, vector| {
                for (query_idx, query) in query.iter().enumerate() {
                    let sim = self.quantized_storage.score(query, &vector);

                    if max_sim[query_idx] < sim {
                        max_sim[query_idx] = sim;
                    }
                }
            })?;

        Ok(max_sim
            .into_iter()
            .map(|score| metric.contribution(score))
            .sum())
    }

    /// Custom `score_max_similarity` implementation for quantized vectors
    fn score_internal_max_similarity(
        &self,
        vector_a_index: PointOffsetType,
        vector_b_index: PointOffsetType,
    ) -> ScoreType {
        let offset_a = self.offsets.get_offset(vector_a_index);
        let offset_b = self.offsets.get_offset(vector_b_index);
        let mut sum = 0.0;
        for a in 0..offset_a.count {
            let mut max_sim = ScoreType::NEG_INFINITY;
            // manual `max_by` for performance
            for b in 0..offset_b.count {
                let sim = self
                    .quantized_storage
                    .score_internal(offset_a.start + a, offset_b.start + b);
                if sim > max_sim {
                    max_sim = sim;
                }
            }
            sum += self.metric.contribution(max_sim);
        }
        sum
    }

    pub fn inner_storage(&self) -> &QuantizedStorage {
        &self.quantized_storage
    }

    pub fn inner_vector_offset(&self, id: PointOffsetType) -> MultivectorOffset {
        self.offsets.get_offset(id)
    }

    pub fn vectors_count(&self) -> usize {
        self.offsets.len()
    }
}

impl<QuantizedStorage, TMultivectorOffsetsStorage> EncodedVectors
    for QuantizedMultivectorStorage<QuantizedStorage, TMultivectorOffsetsStorage>
where
    QuantizedStorage: EncodedVectors,
    TMultivectorOffsetsStorage: MultivectorOffsetsStorage,
{
    // TODO(colbert): refactor `EncodedVectors` to support multi vector storage after quantization migration
    type EncodedQuery = Vec<QuantizedStorage::EncodedQuery>;

    fn is_in_ram_or_mmap() -> bool {
        QuantizedStorage::is_in_ram_or_mmap()
    }

    fn is_cold(&self) -> bool {
        self.quantized_storage.is_cold()
    }

    fn encode_query(&self, query: &[VectorElementType]) -> Vec<QuantizedStorage::EncodedQuery> {
        let multi_vector = TypedMultiDenseVectorRef {
            dim: self.dim,
            flattened_vectors: query,
        };
        multi_vector
            .multi_vectors()
            .map(|inner_vector| self.quantized_storage.encode_query(inner_vector))
            .collect()
    }

    fn for_each_batch(
        &self,
        _: &[PointOffsetType],
        _: impl FnMut(usize, Cow<'_, [u8]>),
    ) -> std::io::Result<()> {
        unimplemented!("quantized multi-vector storage does not support `for_each_batch`");
    }

    fn score(&self, _: &Self::EncodedQuery, _: &[u8]) -> f32 {
        unimplemented!("quantized multi-vector storage does not support `score`");
    }

    fn score_points(
        &self,
        query: &Vec<QuantizedStorage::EncodedQuery>,
        offsets: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> std::io::Result<()> {
        self.score_points_batch(offsets, |score| score(query), scores)
            .map_err(std::io::Error::other)
    }

    fn score_internal(&self, i: PointOffsetType, j: PointOffsetType) -> ScoreType {
        match self.multi_vector_config.comparator {
            MultiVectorComparator::MaxSim => self.score_internal_max_similarity(i, j),
        }
    }

    fn quantized_vector_size(&self) -> usize {
        self.quantized_storage.quantized_vector_size()
    }

    fn encode_internal_vector(
        &self,
        id: PointOffsetType,
    ) -> Option<Vec<QuantizedStorage::EncodedQuery>> {
        let offset = self.offsets.get_offset(id);
        let mut query = Vec::with_capacity(offset.count as usize);
        for i in 0..offset.count {
            let internal_id = offset.start + i;
            query.push(self.quantized_storage.encode_internal_vector(internal_id)?)
        }
        Some(query)
    }

    fn vectors_count(&self) -> usize {
        self.offsets.len()
    }

    fn files(&self) -> Vec<PathBuf> {
        let mut files = self.quantized_storage.files();
        files.extend(self.offsets.files());
        files
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        let mut files = self.quantized_storage.immutable_files();
        files.extend(self.offsets.immutable_files());
        files
    }

    fn heap_size_bytes(&self) -> usize {
        let Self {
            quantized_storage,
            offsets,
            dim: _,
            multi_vector_config: _,
            metric: _,
        } = self;

        quantized_storage.heap_size_bytes() + offsets.heap_size_bytes()
    }

    type SupportsBytes = False;
    fn score_bytes(&self, enabled: Self::SupportsBytes, _: &Self::EncodedQuery, _: &[u8]) -> f32 {
        match enabled {}
    }
}

impl<QuantizedStorage, TMultivectorOffsetsStorage> EncodedVectorsWrite
    for QuantizedMultivectorStorage<QuantizedStorage, TMultivectorOffsetsStorage>
where
    QuantizedStorage: EncodedVectorsWrite,
    TMultivectorOffsetsStorage: MultivectorOffsetsStorageWrite,
{
    fn upsert_vector(&mut self, id: PointOffsetType, vector: &[f32]) -> std::io::Result<()> {
        let multi_vector = TypedMultiDenseVectorRef {
            dim: self.dim,
            flattened_vectors: vector,
        };

        let inner_vectors_count = self.quantized_storage.vectors_count() as PointOffsetType;
        let offset = if (id as usize) < self.offsets.len() {
            let old_offset = self.offsets.get_offset(id);
            if multi_vector.vectors_count() <= old_offset.count as usize {
                // If the new vector has less or equal number of inner vectors, we can reuse the old offset
                MultivectorOffset {
                    start: old_offset.start,
                    count: multi_vector.vectors_count() as PointOffsetType,
                }
            } else {
                // Otherwise, we need allocate a new offset
                MultivectorOffset {
                    start: inner_vectors_count,
                    count: multi_vector.vectors_count() as PointOffsetType,
                }
            }
        } else {
            MultivectorOffset {
                start: inner_vectors_count,
                count: multi_vector.vectors_count() as PointOffsetType,
            }
        };

        for (i, inner_vector) in multi_vector.multi_vectors().enumerate() {
            self.quantized_storage
                .upsert_vector(offset.start + i as PointOffsetType, inner_vector)?;
        }
        self.offsets.upsert_offset(id, offset)?;
        Ok(())
    }

    fn flusher(&self) -> Flusher {
        let quantized_storage_flusher = self.quantized_storage.flusher();
        let offsets_flusher = self.offsets.flusher();
        Box::new(move || {
            quantized_storage_flusher()?;
            offsets_flusher()?;
            Ok(())
        })
    }
}

impl<QuantizedStorage, TMultivectorOffsetsStorage> MultivectorOffsets
    for QuantizedMultivectorStorage<QuantizedStorage, TMultivectorOffsetsStorage>
where
    QuantizedStorage: EncodedVectors,
    TMultivectorOffsetsStorage: MultivectorOffsetsStorage,
{
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset {
        self.offsets.get_offset(idx)
    }
}
