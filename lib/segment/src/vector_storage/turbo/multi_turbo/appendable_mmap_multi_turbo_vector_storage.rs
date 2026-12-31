//! TurboQuant-backed multivector storage.
//!
//! [`AppendableMmapMultiTurboVectorStorage`] is the multivector counterpart of the dense
//! TurboQuant storages: a *primary* storage that keeps only TQ-encoded inner
//! vectors, per-point offsets and deletion state. Multivectors are always stored
//! in the appendable chunked layout, so — unlike the dense storage — there is a
//! single backend and no layout split.
//!
//! It intentionally implements only `VectorStorageRead` + `VectorStorage` +
//! `MultiTQVectorStorage`, **not** `MultiVectorStorageRead<T>`.

use std::borrow::Cow;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use common::ambient::hw::HwMetric;
use common::bitvec::BitSlice;
use common::generic_consts::{AccessPattern, Random, Sequential};
use common::mmap::AdviceSetting;
use common::types::{PointOffsetType, ScoreType};
use common::universal_io::{MmapFile, MmapFs, Populate, UserData};
use quantization::turboquant::quantization::TurboQuantizer;
use quantization::turboquant::{EncodedQueryTQ, TQBits};
use quantization::{EncodedStorage, EncodedStorageWrite};
use smallvec::{SmallVec, smallvec};

use super::super::shared::{self, DELETED_DIR_PATH, VECTORS_DIR_PATH};
use crate::common::Flusher;
use crate::common::flags::FlagsMode;
use crate::common::flags::bitvec_flags::BitvecFlags;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::named_vectors::{CowMultiVector, CowVector};
use crate::data_types::vectors::{
    DenseVector, MultiDenseVectorInternal, TypedMultiDenseVector, TypedMultiDenseVectorRef,
    VectorElementType, VectorRef,
};
use crate::spaces::metric::Metric;
use crate::spaces::simple::{CosineMetric, DotProductMetric, EuclidMetric, ManhattanMetric};
use crate::types::{Distance, MultiVectorConfig, VectorStorageDatatype};
use crate::vector_storage::chunked_vectors::ChunkedVectors;
use crate::vector_storage::multi_dense::appendable_mmap_multi_dense_vector_storage::MultivectorMmapOffset;
use crate::vector_storage::quantized::quantized_chunked_mmap_storage::QuantizedChunkedStorage;
use crate::vector_storage::query_scorer::quantized_euclidean_max_sim;
use crate::vector_storage::{
    MultiTQVectorStorage, MultiTQVectorStorageRead, TurboMultiScoring, VectorOffsetType,
    VectorStorage, VectorStorageRead,
};

pub(crate) const OFFSETS_DIR_PATH: &str = "tq_offsets";

/// Multivector storage for TurboQuant encoded inner vectors.
pub struct AppendableMmapMultiTurboVectorStorage {
    /// Flat inner-vector space: one fixed-size encoded record per inner vector.
    storage: QuantizedChunkedStorage<MmapFile>,

    /// Maps each point to its record range in the inner space.
    offsets: ChunkedVectors<MultivectorMmapOffset, MmapFile>,

    /// Quantizer used to de/quantize.
    quantizer: TurboQuantizer,

    /// Persisted flags marking which points are soft-deleted.
    deleted: BitvecFlags<MmapFile>,
    /// Number of points currently flagged as deleted.
    deleted_count: usize,
    /// Points that own no records (see [`Self::insert_empty`]). Always deleted.
    empty_count: usize,

    /// Distance used for scoring / query preprocessing.
    distance: Distance,
    /// Original (un-padded) inner vector dimensionality.
    dim: usize,

    multi_vector_config: MultiVectorConfig,

    /// Reusable scratch buffer for `TurboQuantizer::quantize`, sized to the padded dimension.
    quantization_buffer: Vec<f64>,
}

impl std::fmt::Debug for AppendableMmapMultiTurboVectorStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            dim,
            distance,
            offsets,
            deleted_count,
            empty_count: _,
            storage: _,
            quantizer: _,
            deleted: _,
            multi_vector_config: _,
            quantization_buffer: _,
        } = self;
        f.debug_struct("AppendableMmapMultiTurboVectorStorage")
            .field("dim", dim)
            .field("distance", distance)
            .field("total_vector_count", &offsets.len())
            .field("deleted_count", deleted_count)
            .finish_non_exhaustive()
    }
}

/// Open (create-or-load) an appendable TurboQuant multivector storage backed by chunked mmap files.
pub fn open_appendable_turbo_multi_vector_storage(
    path: &Path,
    dim: usize,
    distance: Distance,
    bits: TQBits,
    multi_vector_config: MultiVectorConfig,
    in_ram: bool,
) -> OperationResult<AppendableMmapMultiTurboVectorStorage> {
    fs_err::create_dir_all(path)?;

    let populate = Populate::from(in_ram);

    let quantizer = shared::build_quantizer(dim, distance, bits);

    let storage = QuantizedChunkedStorage::new(
        MmapFs,
        &path.join(VECTORS_DIR_PATH),
        quantizer.quantized_size(),
        in_ram,
    )?;

    let offsets: ChunkedVectors<MultivectorMmapOffset, MmapFile> = ChunkedVectors::open(
        MmapFs,
        &path.join(OFFSETS_DIR_PATH),
        1,
        AdviceSetting::Global,
        populate,
    )?;

    let deleted = BitvecFlags::open_or_create(
        MmapFs,
        &path.join(DELETED_DIR_PATH),
        FlagsMode::from_feature_flags(),
        populate,
    )?;
    let deleted_count = deleted.count_trues();
    // Empty slots are always deleted, so only the deleted points need a look
    let empty_count = deleted
        .iter_trues()
        .filter(|&key| {
            offsets
                .get::<Sequential>(key as VectorOffsetType)
                .is_some_and(|record| record.first().is_some_and(|offset| offset.count == 0))
        })
        .count();

    let quantization_buffer = vec![0.0; quantizer.get_padded_dim()];

    Ok(AppendableMmapMultiTurboVectorStorage {
        storage,
        offsets,
        quantizer,
        deleted,
        deleted_count,
        empty_count,
        distance,
        dim,
        multi_vector_config,
        quantization_buffer,
    })
}

impl AppendableMmapMultiTurboVectorStorage {
    /// Offset record for `key`, if the point exists.
    fn get_offset<P: AccessPattern>(&self, key: PointOffsetType) -> Option<MultivectorMmapOffset> {
        let record = self.offsets.get::<P>(key as VectorOffsetType)?;
        let &[offset] = record.as_ref() else {
            debug_assert!(
                false,
                "multi-vector offsets are stored as vectors of length 1"
            );
            return None;
        };
        Some(offset)
    }

    /// Set the deleted flag for `key`, keeping `deleted_count` in sync, and return the previous state.
    /// Guards on the point count, not the inner record count.
    fn set_deleted(&mut self, key: PointOffsetType, deleted: bool) -> bool {
        if !deleted && self.offsets.len() <= key as usize {
            return false;
        }

        let previous = self.deleted.set(key, deleted);
        match (previous, deleted) {
            (false, true) => self.deleted_count += 1,
            (true, false) => self.deleted_count -= 1,
            _ => {}
        }
        previous
    }

    /// Point `key` at `offset`, keeping `empty_count` in sync.
    fn set_offset(
        &mut self,
        key: PointOffsetType,
        offset: MultivectorMmapOffset,
    ) -> OperationResult<()> {
        let was_empty = self
            .get_offset::<Random>(key)
            .is_some_and(|previous| previous.count == 0);
        let is_empty = offset.count == 0;
        self.offsets.insert(key as VectorOffsetType, &[offset])?;
        // Counted only once the offset is written: a failed write leaves the
        // offset as it was, and a retry must see the counter as it was too.
        match (was_empty, is_empty) {
            // Saturating: an empty slot whose deleted flag was lost in a crash
            // (offsets are flushed first) is not counted at open
            (true, false) => self.empty_count = self.empty_count.saturating_sub(1),
            (false, true) => self.empty_count += 1,
            (true, true) | (false, false) => {}
        }
        Ok(())
    }

    /// Give `key` a slot without a vector: an offset entry that owns no
    /// records, flagged deleted. A point without this vector takes only its
    /// offset entry, where a placeholder would take a full record.
    pub(crate) fn insert_empty(&mut self, key: PointOffsetType) -> OperationResult<()> {
        self.set_offset(key, MultivectorMmapOffset::default())?;
        self.set_deleted(key, true);
        Ok(())
    }

    /// Decode one inner record into `out`: dequantize, rotate back, drop the padding tail.
    fn dequantize_inner_into(&self, encoded: &[u8], out: &mut Vec<VectorElementType>) {
        let mut dequantized = self.quantizer.dequantize::<f64>(encoded);
        self.quantizer.apply_inverse_rotation(&mut dequantized);
        out.extend(
            dequantized[..self.dim]
                .iter()
                .map(|&x| x as VectorElementType),
        );
    }

    pub fn point_inner_vectors_count(&self, key: PointOffsetType) -> usize {
        self.get_offset::<Random>(key)
            .map_or(0, |offset| offset.count as usize)
    }

    pub fn get_inner_dense_for_requantization(
        &self,
        key: PointOffsetType,
        keep_rotated: bool,
    ) -> Vec<DenseVector> {
        let Some(offset) = self.get_offset::<Random>(key) else {
            return Vec::new();
        };
        (offset.offset..offset.offset + offset.count)
            .map(|inner_id| {
                let encoded = self.storage.get_vector_data(inner_id);
                if keep_rotated {
                    // No inverse rotation — dequantize straight into `f32`,
                    // skipping the intermediate `Vec<f64>` (rotation needs an
                    // `f64` buffer).
                    let mut dequantized = self.quantizer.dequantize::<VectorElementType>(&encoded);
                    dequantized.truncate(self.dim);
                    dequantized
                } else {
                    let mut dequantized = self.quantizer.dequantize::<f64>(&encoded);
                    self.quantizer.apply_inverse_rotation(&mut dequantized);
                    dequantized[..self.dim]
                        .iter()
                        .map(|&x| x as VectorElementType)
                        .collect()
                }
            })
            .collect()
    }

    /// Decode the full multivector behind an offset record.
    fn dequantize_multi(&self, offset: MultivectorMmapOffset) -> CowVector<'_> {
        let records = self
            .storage
            .get_many::<Random>(offset.offset, offset.count as usize)
            .expect("Multivector not found");
        self.dequantize_records(&records)
    }

    /// Decode concatenated encoded records (the
    /// [`MultiTQVectorStorage::get_multi_tq`] form) into a multivector.
    fn dequantize_records(&self, records: &[u8]) -> CowVector<'_> {
        let record_size = self.quantizer.quantized_size();
        let mut flattened = Vec::with_capacity(records.len() / record_size * self.dim);
        for encoded in records.chunks_exact(record_size) {
            self.dequantize_inner_into(encoded, &mut flattened);
        }
        CowVector::MultiDense(CowMultiVector::Owned(TypedMultiDenseVector {
            flattened_vectors: flattened,
            dim: self.dim,
        }))
    }

    /// Two-pass batched read for records. First offsets, then vectors.
    pub fn for_each_record_range<P: AccessPattern, U: Copy + UserData>(
        &self,
        keys: impl IntoIterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, PointOffsetType, &[u8]),
    ) -> OperationResult<()> {
        let offset_keys = keys
            .into_iter()
            .map(|(user_data, key)| ((user_data, key), key, 1));

        let mut ranges = Vec::with_capacity(offset_keys.size_hint().0);
        self.offsets
            .for_each_vector::<P, _>(offset_keys, |(user_data, key), record| {
                let &[offset] = record.as_ref() else {
                    unreachable!("multi-vector offsets are stored as vectors of length 1");
                };
                ranges.push(((user_data, key), offset.offset, offset.count));
                Ok(())
            })?;

        self.storage
            .for_each_many::<P, _>(ranges.into_iter(), |(user_data, key), records| {
                callback(user_data, key, records.as_ref());
                Ok(())
            })
    }

    /// Record range for upserting `count` records at `key`: reuse the existing
    /// range in place when the new count fits its capacity, else allocate a
    /// fresh range at the end.
    fn record_range_for_upsert(
        &self,
        key: PointOffsetType,
        count: PointOffsetType,
    ) -> MultivectorMmapOffset {
        let mut offset = self
            .offsets
            .get::<Random>(key as VectorOffsetType)
            .map(|x| x.first().copied().unwrap_or_default())
            .unwrap_or_default();

        if count > offset.capacity {
            offset = MultivectorMmapOffset {
                offset: self.storage.vectors_count() as PointOffsetType,
                count,
                capacity: count,
            };
        } else {
            offset.count = count;
        }
        offset
    }

    /// Encode and upsert one multivector at `key`.
    fn insert_multi(
        &mut self,
        key: PointOffsetType,
        multi_vector: TypedMultiDenseVectorRef<'_, VectorElementType>,
    ) -> OperationResult<()> {
        assert_eq!(multi_vector.dim, self.dim);

        let count = multi_vector.vectors_count() as PointOffsetType;
        let offset = self.record_range_for_upsert(key, count);

        for (i, inner) in multi_vector
            .flattened_vectors
            .chunks_exact(self.dim)
            .enumerate()
        {
            let quantized = self
                .quantizer
                .quantize(inner, &mut self.quantization_buffer);
            self.storage
                .upsert_vector(offset.offset + i as PointOffsetType, &quantized)?;
        }
        self.set_offset(key, offset)?;
        self.set_deleted(key, false);

        Ok(())
    }

    /// Upsert one multivector from its already-encoded concatenated inner
    /// records (the [`MultiTQVectorStorage::get_multi_tq`] form), verbatim —
    /// no dequantize/requantize round-trip. The bytes must come from a storage
    /// with the same quantizer configuration (dim, distance).
    pub(crate) fn insert_multi_tq_bytes(
        &mut self,
        key: PointOffsetType,
        bytes: &[u8],
    ) -> OperationResult<()> {
        let record_size = self.quantizer.quantized_size();
        if bytes.is_empty() || !bytes.len().is_multiple_of(record_size) {
            return Err(OperationError::malformed_vector_blob(format!(
                "Malformed multi TQ blob of {} bytes, expected a positive multiple of {record_size}",
                bytes.len(),
            )));
        }

        let count = (bytes.len() / record_size) as PointOffsetType;
        let offset = self.record_range_for_upsert(key, count);

        for (i, encoded) in bytes.chunks_exact(record_size).enumerate() {
            self.storage
                .upsert_vector(offset.offset + i as PointOffsetType, encoded)?;
        }
        self.set_offset(key, offset)?;
        self.set_deleted(key, false);

        Ok(())
    }

    /// Populate all pages of the encoded vectors and offsets into the page cache.
    pub fn populate(&self) -> OperationResult<()> {
        // deleted bitvec is already loaded
        self.storage.populate()?;
        self.offsets.populate()?;
        Ok(())
    }

    /// Drop the disk cache for the encoded vectors, offsets and deleted flags.
    pub fn clear_cache(&self) -> OperationResult<()> {
        self.storage.clear_cache()?;
        self.offsets.clear_cache()?;
        self.deleted.clear_cache()?;
        Ok(())
    }

    /// Whether scores must be negated to follow qdrant's "higher = better"
    /// convention: TurboQuant returns a distance (lower = better) for the
    /// Euclid/Manhattan metrics, mirroring `VectorParameters::invert`.
    fn invert_score(&self) -> bool {
        matches!(self.distance, Distance::Euclid | Distance::Manhattan)
    }

    /// Apply the metric sign convention to a raw TurboQuant score.
    fn signed(&self, score: f32) -> ScoreType {
        if self.invert_score() { -score } else { score }
    }

    /// Preprocess (per distance) and precompute every inner vector of a
    /// multivector query, ready for asymmetric MaxSim scoring. The rotation runs
    /// once here, not per scored point.
    pub fn preprocess_query(&self, query: &MultiDenseVectorInternal) -> Vec<EncodedQueryTQ> {
        query
            .multi_vectors()
            .map(|inner| {
                let preprocessed = match self.distance {
                    Distance::Cosine => {
                        <CosineMetric as Metric<VectorElementType>>::preprocess(inner.to_vec())
                    }
                    Distance::Euclid => {
                        <EuclidMetric as Metric<VectorElementType>>::preprocess(inner.to_vec())
                    }
                    Distance::Dot => {
                        <DotProductMetric as Metric<VectorElementType>>::preprocess(inner.to_vec())
                    }
                    Distance::Manhattan => {
                        <ManhattanMetric as Metric<VectorElementType>>::preprocess(inner.to_vec())
                    }
                };
                self.quantizer.precompute_query(&preprocessed)
            })
            .collect()
    }

    /// Score query directly against records directly, without fetching from storage.
    pub fn score_records_max_similarity(
        &self,
        query: &[EncodedQueryTQ],
        records: &[u8],
        is_dense: bool,
    ) -> ScoreType {
        let mut max_sim: SmallVec<[_; 8]> = smallvec![ScoreType::NEG_INFINITY; query.len()];

        for bytes in records.chunks_exact(self.quantizer.quantized_size()) {
            for (qi, inner_query) in query.iter().enumerate() {
                let sim = self.signed(self.quantizer.score_precomputed(inner_query, bytes));
                if max_sim[qi] < sim {
                    max_sim[qi] = sim;
                }
            }
        }
        if !is_dense && self.distance == Distance::Euclid {
            max_sim.into_iter().map(quantized_euclidean_max_sim).sum()
        } else {
            max_sim.into_iter().sum()
        }
    }

    /// Symmetric MaxSim score between two stored points. Reads both points'
    /// records, so it accounts its own IO and CPU.
    pub fn score_internal_max_similarity(
        &self,
        point_a: PointOffsetType,
        point_b: PointOffsetType,
    ) -> ScoreType {
        let (Some(offset_a), Some(offset_b)) = (
            self.get_offset::<Random>(point_a),
            self.get_offset::<Random>(point_b),
        ) else {
            log::error!("Multivector not found");
            return ScoreType::NEG_INFINITY;
        };

        let records_a = self
            .storage
            .get_many::<Random>(offset_a.offset, offset_a.count as usize)
            .expect("Multivector not found");

        let records_b = self
            .storage
            .get_many::<Random>(offset_b.offset, offset_b.count as usize)
            .expect("Multivector not found");

        HwMetric::Cpu.bump(records_a.len() * offset_b.count as usize);
        let mul = usize::from(self.storage.is_cold()); // Reads from RAM don't count as IO.
        HwMetric::VectorIoRead.bump((records_a.len() + records_b.len()) * mul);

        let quantized_size = self.quantizer.quantized_size();
        let mut sum = 0.0;
        for bytes_a in records_a.chunks_exact(quantized_size) {
            let mut max_sim = ScoreType::NEG_INFINITY;
            for bytes_b in records_b.chunks_exact(quantized_size) {
                let sim = self.signed(self.quantizer.score_symmetric(bytes_a, bytes_b));
                if sim > max_sim {
                    max_sim = sim;
                }
            }
            sum += if self.distance == Distance::Euclid {
                quantized_euclidean_max_sim(max_sim)
            } else {
                max_sim
            };
        }
        sum
    }
}

impl VectorStorageRead for AppendableMmapMultiTurboVectorStorage {
    fn distance(&self) -> Distance {
        self.distance
    }

    fn datatype(&self) -> VectorStorageDatatype {
        shared::storage_datatype(&self.quantizer)
    }

    fn is_cold(&self) -> bool {
        self.storage.is_cold()
    }

    fn total_vector_count(&self) -> usize {
        self.offsets.len()
    }

    fn get_vector<P: AccessPattern>(&self, key: PointOffsetType) -> CowVector<'_> {
        self.get_vector_opt::<P>(key).expect("vector not found")
    }

    fn get_vector_opt<P: AccessPattern>(&self, key: PointOffsetType) -> Option<CowVector<'_>> {
        Some(self.dequantize_multi(self.get_offset::<P>(key)?))
    }

    fn is_deleted_vector(&self, key: PointOffsetType) -> bool {
        self.deleted.get(key)
    }

    fn deleted_vector_count(&self) -> usize {
        self.deleted_count
    }

    fn deleted_vector_bitslice(&self) -> &BitSlice {
        self.deleted.get_bitslice()
    }

    fn size_of_available_vectors_in_bytes(&self) -> usize {
        // Records are shared out among the points that own any: empty slots own none.
        let points_with_records = self.total_vector_count().saturating_sub(self.empty_count);
        if points_with_records > 0 {
            let total_size = self.storage.vectors_count() * self.quantizer.quantized_size();
            (total_size as u128 * self.available_vector_count() as u128
                / points_with_records as u128) as usize
        } else {
            0
        }
    }

    fn read_vectors<P: AccessPattern, U: Copy + UserData>(
        &self,
        keys: impl IntoIterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, PointOffsetType, CowVector<'_>),
    ) -> OperationResult<()> {
        self.for_each_record_range::<P, _>(keys, |user_data, key, records| {
            callback(user_data, key, self.dequantize_records(records));
        })
    }

    fn read_vector_bytes<P: AccessPattern, U: Copy + UserData>(
        &self,
        keys: impl IntoIterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, PointOffsetType, Vec<u8>),
    ) -> OperationResult<()> {
        self.for_each_record_range::<P, _>(keys, |user_data, key, records| {
            // Concatenated encoded records per point
            callback(user_data, key, records.to_vec());
        })
    }
}

impl VectorStorage for AppendableMmapMultiTurboVectorStorage {
    fn insert_vector(&mut self, key: PointOffsetType, vector: VectorRef) -> OperationResult<()> {
        let multi_vector: TypedMultiDenseVectorRef<VectorElementType> = vector.try_into()?;
        self.insert_multi(key, multi_vector)
    }

    fn flusher(&self) -> Flusher {
        let storage_flusher = self.storage.flusher();
        let offsets_flusher = self.offsets.flusher();
        let deleted_flusher = self.deleted.flusher();

        Box::new(move || {
            storage_flusher()?;
            offsets_flusher()?;
            deleted_flusher()?;
            Ok(())
        })
    }

    fn files(&self) -> Vec<PathBuf> {
        let mut files = self.storage.files();
        files.extend(self.offsets.files());
        files.extend(self.deleted.files());
        files
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        let mut files = self.storage.immutable_files();
        files.extend(self.offsets.immutable_files());
        files
    }

    fn delete_vector(&mut self, key: PointOffsetType) -> OperationResult<bool> {
        Ok(!self.set_deleted(key, true))
    }
}

impl TurboMultiScoring for AppendableMmapMultiTurboVectorStorage {
    fn preprocess_query(&self, query: &MultiDenseVectorInternal) -> Vec<EncodedQueryTQ> {
        AppendableMmapMultiTurboVectorStorage::preprocess_query(self, query)
    }

    fn stored_query(&self, key: PointOffsetType) -> Vec<EncodedQueryTQ> {
        self.get_multi_tq::<Random>(key)
            .chunks_exact(self.quantizer.quantized_size())
            .map(|record| self.quantizer.stored_query(record))
            .collect()
    }

    fn score_internal_max_similarity(
        &self,
        point_a: PointOffsetType,
        point_b: PointOffsetType,
    ) -> ScoreType {
        AppendableMmapMultiTurboVectorStorage::score_internal_max_similarity(self, point_a, point_b)
    }

    fn score_records_max_similarity(
        &self,
        query: &[EncodedQueryTQ],
        records: &[u8],
        is_dense: bool,
    ) -> ScoreType {
        AppendableMmapMultiTurboVectorStorage::score_records_max_similarity(
            self, query, records, is_dense,
        )
    }

    fn for_each_record_range<P: AccessPattern, U: Copy + UserData>(
        &self,
        keys: impl IntoIterator<Item = (U, PointOffsetType)>,
        callback: impl FnMut(U, PointOffsetType, &[u8]),
    ) -> OperationResult<()> {
        AppendableMmapMultiTurboVectorStorage::for_each_record_range::<P, _>(self, keys, callback)
    }
}

impl MultiTQVectorStorageRead for AppendableMmapMultiTurboVectorStorage {
    fn vector_dim(&self) -> usize {
        self.dim
    }

    fn quantized_vector_size(&self) -> usize {
        self.quantizer.quantized_size()
    }

    fn multi_vector_config(&self) -> &MultiVectorConfig {
        &self.multi_vector_config
    }

    fn get_multi_tq<P: AccessPattern>(&self, key: PointOffsetType) -> Cow<'_, [u8]> {
        self.get_offset::<P>(key)
            .and_then(|offset| {
                self.storage
                    .get_many::<P>(offset.offset, offset.count as usize)
            })
            .expect("Multivector not found")
    }
}

impl MultiTQVectorStorage for AppendableMmapMultiTurboVectorStorage {
    fn update_from<'a>(
        &mut self,
        other_vectors: &mut impl Iterator<Item = (Cow<'a, [u8]>, bool)>,
        stopped: &AtomicBool,
    ) -> OperationResult<Range<PointOffsetType>> {
        let record_size = self.quantizer.quantized_size();
        let start_index = self.offsets.len() as PointOffsetType;

        for (blob, deleted) in other_vectors {
            check_process_stopped(stopped)?;
            let key = self.offsets.len() as PointOffsetType;
            if deleted {
                // A deleted vector is never read again, so its records are not copied
                self.insert_empty(key)?;
                continue;
            }

            if blob.is_empty() || blob.len() % record_size != 0 {
                return Err(OperationError::service_error(format!(
                    "Malformed multi TQ blob of {} bytes, expected a positive multiple of {record_size}",
                    blob.len(),
                )));
            }

            let count = (blob.len() / record_size) as u32;
            let inner_start = self.storage.vectors_count() as PointOffsetType;
            for (i, record) in blob.chunks_exact(record_size).enumerate() {
                self.storage
                    .upsert_vector(inner_start + i as PointOffsetType, record)?;
            }

            let offset = MultivectorMmapOffset {
                offset: inner_start,
                count,
                capacity: count,
            };
            self.set_offset(key, offset)?;
            self.set_deleted(key, deleted);
        }

        Ok(start_index..self.offsets.len() as PointOffsetType)
    }
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::generic_consts::{Random, Sequential};
    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};
    use tempfile::Builder;

    use super::*;
    use crate::data_types::vectors::{DenseVector, MultiDenseVectorInternal};
    use crate::vector_storage::VectorStorageEnum;
    use crate::vector_storage::common::CHUNK_SIZE;
    use crate::vector_storage::query::{RecoBestScoreQuery, RecoQuery};
    use crate::vector_storage::query_scorer::QueryScorer;
    use crate::vector_storage::query_scorer::turbo_multi_custom_query_scorer::TurboMultiCustomQueryScorer;
    use crate::vector_storage::query_scorer::turbo_multi_query_scorer::TurboMultiQueryScorer;
    use crate::vector_storage::turbo::multi_turbo::read_only::ReadOnlyChunkedMultiTurboVectorStorage;
    use crate::vector_storage::turbo::shared::{TQDT_MODE, TQDT_ROTATION};

    /// Deterministic multivectors of unit inner vectors; point `i` gets `(i % 4) + 1` inner vectors.
    fn make_multi_vectors(dim: usize, count: usize, seed: u64) -> Vec<MultiDenseVectorInternal> {
        let mut rng = SmallRng::seed_from_u64(seed);
        (0..count)
            .map(|i| {
                let inner_count = (i % 4) + 1;
                let flattened: Vec<f32> = (0..inner_count)
                    .flat_map(|_| {
                        let v: DenseVector =
                            (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
                        let norm = v
                            .iter()
                            .map(|&x| x * x)
                            .sum::<f32>()
                            .sqrt()
                            .max(f32::MIN_POSITIVE);
                        v.into_iter().map(move |x| x / norm).collect::<Vec<_>>()
                    })
                    .collect();
                MultiDenseVectorInternal::new(flattened, dim)
            })
            .collect()
    }

    /// Cosine similarity over the leading `a.len()` components of `b`.
    fn cosine(a: &[f32], b: &[f32]) -> f32 {
        let dot: f32 = a.iter().zip(b).map(|(&x, &y)| x * y).sum();
        let na: f32 = a.iter().map(|&x| x * x).sum::<f32>().sqrt();
        let nb: f32 = b[..a.len()].iter().map(|&x| x * x).sum::<f32>().sqrt();
        dot / (na * nb)
    }

    /// Extract the owned multivector; this storage always returns `Owned`.
    fn to_multi(vector: CowVector) -> MultiDenseVectorInternal {
        match vector {
            CowVector::MultiDense(CowMultiVector::Owned(multi)) => multi,
            CowVector::Dense(_) | CowVector::Sparse(_) | CowVector::MultiDense(_) => {
                panic!("expected owned multi-dense vector")
            }
        }
    }

    /// Insert `vectors` at contiguous keys starting from 0.
    fn insert_all(
        storage: &mut AppendableMmapMultiTurboVectorStorage,
        vectors: &[MultiDenseVectorInternal],
    ) {
        for (i, multi) in vectors.iter().enumerate() {
            storage
                .insert_vector(
                    i as PointOffsetType,
                    TypedMultiDenseVectorRef::from(multi).into(),
                )
                .unwrap();
        }
    }

    /// Independent reference codec, configured exactly like the storage's quantizer.
    struct Oracle {
        quantizer: TurboQuantizer,
        dim: usize,
    }

    impl Oracle {
        fn new(dim: usize, distance: Distance) -> Self {
            let quantizer = TurboQuantizer::new(
                dim,
                TQBits::Bits4,
                TQDT_MODE,
                distance.into(),
                TQDT_ROTATION,
                None,
            );
            Self { quantizer, dim }
        }

        /// Expected encoded record per inner vector.
        fn encode_multi(&self, multi: &MultiDenseVectorInternal) -> Vec<Vec<u8>> {
            let mut buf = vec![0.0f64; self.quantizer.get_padded_dim()];
            multi
                .multi_vectors()
                .map(|inner| self.quantizer.quantize(inner, &mut buf))
                .collect()
        }

        /// Mirror of the storage's per-record decode: dequantize, rotate back, drop padding.
        fn dequantize(&self, encoded: &[u8]) -> DenseVector {
            let mut d = self.quantizer.dequantize::<f64>(encoded);
            self.quantizer.apply_inverse_rotation(&mut d);
            d[..self.dim].iter().map(|&x| x as f32).collect()
        }

        fn quantized_size(&self) -> usize {
            self.quantizer.quantized_size()
        }
    }

    const SEEDS: [u64; 6] = [42, 0xC0FFEE, 0x0BAD_C0DE, 0x0DECAF, 0x5128E, 0xD15EA5E];

    #[test]
    fn upsert_flush_reload_matches_independent_oracle() {
        const COUNT: usize = 32;
        const TOL: f32 = 2e-2;

        for seed in SEEDS {
            for dim in [1, 127, 128, 1025] {
                let distance = Distance::Dot;
                let dir = Builder::new().prefix("turbo_multi").tempdir().unwrap();
                let _scope = ambient::test_guard();

                let oracle = Oracle::new(dim, distance);
                let inputs = make_multi_vectors(dim, COUNT, seed);
                let expected: Vec<Vec<Vec<u8>>> =
                    inputs.iter().map(|m| oracle.encode_multi(m)).collect();

                // Write path: upsert on-disk, flush, drop, so reads must round-trip through disk.
                {
                    let mut storage = open_appendable_turbo_multi_vector_storage(
                        dir.path(),
                        dim,
                        distance,
                        TQBits::Bits4,
                        MultiVectorConfig::default(),
                        false,
                    )
                    .unwrap();
                    insert_all(&mut storage, &inputs);
                    assert_eq!(storage.total_vector_count(), COUNT);
                    storage.flusher()().unwrap();
                }

                // Load path: reopen in RAM and verify against the oracle.
                let storage = open_appendable_turbo_multi_vector_storage(
                    dir.path(),
                    dim,
                    distance,
                    TQBits::Bits4,
                    MultiVectorConfig::default(),
                    true,
                )
                .unwrap();
                assert_eq!(storage.total_vector_count(), COUNT);
                assert_eq!(storage.distance(), distance);
                assert_eq!(storage.datatype(), VectorStorageDatatype::Turbo4);

                for (i, (input, expected_records)) in inputs.iter().zip(&expected).enumerate() {
                    let key = i as PointOffsetType;
                    assert!(!storage.is_deleted_vector(key));

                    // Lossy round-trip: count and dim are exact, directions within tolerance.
                    let retrieved = to_multi(storage.get_vector::<Random>(key));
                    assert_eq!(retrieved.dim, dim, "dim mismatch at {i} (seed {seed:#x})");
                    assert_eq!(
                        retrieved.multi_vectors().count(),
                        expected_records.len(),
                        "inner count mismatch at {i} (seed {seed:#x})",
                    );
                    if dim > 1 {
                        for (inner_in, inner_out) in
                            input.multi_vectors().zip(retrieved.multi_vectors())
                        {
                            let c = cosine(inner_in, inner_out);
                            assert!(
                                (1.0 - c).abs() < TOL,
                                "direction mismatch at {i} (seed {seed:#x}, dim {dim}): cosine {c}",
                            );
                        }
                    }

                    // Exact decode agreement with the oracle, record by record.
                    let expected_flattened: Vec<f32> = expected_records
                        .iter()
                        .flat_map(|r| oracle.dequantize(r))
                        .collect();
                    assert_eq!(
                        retrieved.flattened_vectors, expected_flattened,
                        "dequantized mismatch at {i} (seed {seed:#x})",
                    );

                    // `get_vector_opt` agrees for present keys.
                    let opt = to_multi(
                        storage
                            .get_vector_opt::<Random>(key)
                            .expect("present key must be Some"),
                    );
                    assert_eq!(opt.flattened_vectors, retrieved.flattened_vectors);
                }

                assert!(
                    storage
                        .get_vector_opt::<Random>(COUNT as PointOffsetType)
                        .is_none()
                );
            }
        }
    }

    /// Build via `update_from` from oracle-encoded blobs across two batches,
    /// then reopen and verify ranges, persisted bytes, deleted flags, and
    /// empty slots for the deleted vectors.
    #[test]
    fn update_from_builds_and_matches_independent_oracle() {
        let _scope = ambient::test_guard();
        const COUNT: usize = 24;
        const DELETED: PointOffsetType = 3;
        // Deletion landing in the second batch so `start + offset` arithmetic is exercised.
        const DELETED_LATE: PointOffsetType = 20;

        for seed in SEEDS {
            for dim in [1, 127, 128] {
                let distance = Distance::Dot;
                let dir = Builder::new()
                    .prefix("turbo_multi_build")
                    .tempdir()
                    .unwrap();
                let stopped = AtomicBool::new(false);

                let oracle = Oracle::new(dim, distance);
                let inputs = make_multi_vectors(dim, COUNT, seed);
                // Concatenated blob per point; the one at DELETED is the single
                // zero-record placeholder older versions store for a missing vector.
                let blobs: Vec<Vec<u8>> = inputs
                    .iter()
                    .enumerate()
                    .map(|(i, m)| {
                        if i as PointOffsetType == DELETED {
                            vec![0u8; oracle.quantized_size()]
                        } else {
                            oracle.encode_multi(m).concat()
                        }
                    })
                    .collect();

                {
                    let mut storage = open_appendable_turbo_multi_vector_storage(
                        dir.path(),
                        dim,
                        distance,
                        TQBits::Bits4,
                        MultiVectorConfig::default(),
                        false,
                    )
                    .unwrap();

                    let split = COUNT / 2;
                    let mut first = blobs[..split].iter().enumerate().map(|(i, blob)| {
                        (Cow::from(blob.as_slice()), i as PointOffsetType == DELETED)
                    });
                    assert_eq!(
                        storage.update_from(&mut first, &stopped).unwrap(),
                        0..(split as PointOffsetType),
                    );

                    let mut second = blobs[split..].iter().enumerate().map(|(j, blob)| {
                        let offset = (split + j) as PointOffsetType;
                        (Cow::from(blob.as_slice()), offset == DELETED_LATE)
                    });
                    assert_eq!(
                        storage.update_from(&mut second, &stopped).unwrap(),
                        (split as PointOffsetType)..(COUNT as PointOffsetType),
                    );

                    assert_eq!(storage.total_vector_count(), COUNT);
                    storage.flusher()().unwrap();
                }

                let storage = open_appendable_turbo_multi_vector_storage(
                    dir.path(),
                    dim,
                    distance,
                    TQBits::Bits4,
                    MultiVectorConfig::default(),
                    true,
                )
                .unwrap();
                assert_eq!(storage.total_vector_count(), COUNT);
                assert_eq!(storage.deleted_vector_count(), 2);
                assert!(storage.is_deleted_vector(DELETED));
                assert!(storage.is_deleted_vector(DELETED_LATE));

                for (i, blob) in blobs.iter().enumerate() {
                    let key = i as PointOffsetType;
                    let deleted = key == DELETED || key == DELETED_LATE;
                    // Live bytes round-trip verbatim; deleted vectors keep no records.
                    let expected: &[u8] = if deleted { &[] } else { blob.as_slice() };
                    assert_eq!(
                        storage.get_multi_tq::<Random>(key).as_ref(),
                        expected,
                        "blob mismatch at {i} (seed {seed:#x}, dim {dim})",
                    );
                    // An empty slot decodes without panicking and keeps the dim.
                    let retrieved = to_multi(storage.get_vector::<Random>(key));
                    assert_eq!(retrieved.dim, dim);
                    assert_eq!(retrieved.flattened_vectors.is_empty(), deleted);
                    assert!(retrieved.flattened_vectors.iter().all(|x| x.is_finite()));
                }
            }
        }
    }

    /// `update_from` copies the live vectors of one storage into a fresh one
    /// verbatim — the storage-level optimizer move. Deleted vectors land as
    /// empty slots.
    #[test]
    fn update_from_copies_storage_verbatim() {
        const COUNT: usize = 16;
        const DIM: usize = 128;

        for seed in SEEDS {
            let distance = Distance::Dot;
            let src_dir = Builder::new().prefix("turbo_multi_src").tempdir().unwrap();
            let dst_dir = Builder::new().prefix("turbo_multi_dst").tempdir().unwrap();
            let _scope = ambient::test_guard();
            let stopped = AtomicBool::new(false);

            let mut src = open_appendable_turbo_multi_vector_storage(
                src_dir.path(),
                DIM,
                distance,
                TQBits::Bits4,
                MultiVectorConfig::default(),
                true,
            )
            .unwrap();
            insert_all(&mut src, &make_multi_vectors(DIM, COUNT, seed));
            src.delete_vector(2).unwrap();
            src.delete_vector(7).unwrap();

            let mut dst = open_appendable_turbo_multi_vector_storage(
                dst_dir.path(),
                DIM,
                distance,
                TQBits::Bits4,
                MultiVectorConfig::default(),
                true,
            )
            .unwrap();
            {
                let mut it = (0..COUNT as PointOffsetType)
                    .map(|k| (src.get_multi_tq::<Sequential>(k), src.is_deleted_vector(k)));
                let range = dst.update_from(&mut it, &stopped).unwrap();
                assert_eq!(range, 0..COUNT as PointOffsetType);
            }

            for k in 0..COUNT as PointOffsetType {
                let source = src.get_multi_tq::<Random>(k);
                let expected: &[u8] = if src.is_deleted_vector(k) {
                    &[]
                } else {
                    source.as_ref()
                };
                assert_eq!(
                    dst.get_multi_tq::<Random>(k).as_ref(),
                    expected,
                    "copy: blob diverges at {k} (seed {seed:#x})",
                );
                assert_eq!(dst.is_deleted_vector(k), src.is_deleted_vector(k));
            }
            assert_eq!(dst.deleted_vector_count(), 2);
        }
    }

    /// Blobs that are empty or not a multiple of the record size are rejected.
    #[test]
    fn update_from_rejects_malformed_blobs() {
        const DIM: usize = 128;
        let distance = Distance::Dot;
        let stopped = AtomicBool::new(false);

        let dir = Builder::new().prefix("turbo_multi_bad").tempdir().unwrap();
        let mut storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            DIM,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();
        let record_size = storage.quantized_vector_size();

        for bad_len in [0, 1, record_size - 1, record_size + 1] {
            let blob = vec![0u8; bad_len];
            let mut it = std::iter::once((Cow::from(blob.as_slice()), false));
            assert!(
                storage.update_from(&mut it, &stopped).is_err(),
                "blob of {bad_len} bytes must be rejected",
            );
        }
    }

    /// Helper: one multivector of `count` distinct unit inner vectors.
    fn multi_of(dim: usize, count: usize, seed: u64) -> MultiDenseVectorInternal {
        let mut rng = SmallRng::seed_from_u64(seed);
        let flattened: Vec<f32> = (0..count)
            .flat_map(|_| {
                let v: DenseVector = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
                let norm = v
                    .iter()
                    .map(|&x| x * x)
                    .sum::<f32>()
                    .sqrt()
                    .max(f32::MIN_POSITIVE);
                v.into_iter().map(move |x| x / norm).collect::<Vec<_>>()
            })
            .collect();
        MultiDenseVectorInternal::new(flattened, dim)
    }

    /// Overwrites within capacity reuse the record range; growth re-appends.
    #[test]
    fn insert_reuses_capacity_in_place_and_reappends_on_growth() {
        const DIM: usize = 128;
        let distance = Distance::Dot;
        let dir = Builder::new().prefix("turbo_multi_cap").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let mut storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            DIM,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();
        let record_size = storage.quantized_vector_size();
        // Inner record count probe; valid while nothing is deleted.
        let inner_records = |s: &AppendableMmapMultiTurboVectorStorage| {
            s.size_of_available_vectors_in_bytes() / record_size
        };
        let oracle = Oracle::new(DIM, distance);
        // Byte-exact stored blob vs the oracle encoding of `m`.
        let assert_blob = |s: &AppendableMmapMultiTurboVectorStorage,
                           m: &MultiDenseVectorInternal| {
            assert_eq!(
                s.get_multi_tq::<Random>(0).as_ref(),
                oracle.encode_multi(m).concat().as_slice(),
            );
        };

        // count=3 allocates 3 records.
        let initial = multi_of(DIM, 3, 1);
        storage
            .insert_vector(0, TypedMultiDenseVectorRef::from(&initial).into())
            .unwrap();
        assert_eq!(storage.total_vector_count(), 1);
        assert_eq!(inner_records(&storage), 3);
        assert_eq!(storage.get_multi_tq::<Random>(0).len(), 3 * record_size);
        assert_blob(&storage, &initial);

        // Shrink to count=2: in place, no inner-space growth, capacity stays 3,
        // and the in-place overwrite stores the new bytes.
        let shrunk = multi_of(DIM, 2, 2);
        storage
            .insert_vector(0, TypedMultiDenseVectorRef::from(&shrunk).into())
            .unwrap();
        assert_eq!(inner_records(&storage), 3);
        assert_eq!(storage.get_multi_tq::<Random>(0).len(), 2 * record_size);
        assert_eq!(
            to_multi(storage.get_vector::<Random>(0))
                .multi_vectors()
                .count(),
            2
        );
        assert_blob(&storage, &shrunk);

        // Regrow to count=3: still within capacity, no inner-space growth.
        let regrown = multi_of(DIM, 3, 3);
        storage
            .insert_vector(0, TypedMultiDenseVectorRef::from(&regrown).into())
            .unwrap();
        assert_eq!(inner_records(&storage), 3);
        assert_eq!(storage.get_multi_tq::<Random>(0).len(), 3 * record_size);
        assert_blob(&storage, &regrown);

        // Grow to count=5: re-append, old range becomes garbage (3 + 5 records).
        let grown = multi_of(DIM, 5, 4);
        storage
            .insert_vector(0, TypedMultiDenseVectorRef::from(&grown).into())
            .unwrap();
        assert_eq!(storage.total_vector_count(), 1);
        assert_eq!(inner_records(&storage), 8);
        assert_eq!(storage.get_multi_tq::<Random>(0).len(), 5 * record_size);

        // The re-appended content is the new multivector, byte-exact vs the oracle.
        assert_blob(&storage, &grown);
    }

    /// Both write paths place fresh ranges at the end of the record space, so a
    /// multivector may span two chunks; those reads copy instead of borrowing.
    #[test]
    fn fresh_ranges_straddle_chunks_and_reads_stitch() {
        const DIM: usize = 128;
        let distance = Distance::Dot;
        let dir = Builder::new()
            .prefix("turbo_multi_straddle")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();
        let stopped = AtomicBool::new(false);

        let mut storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            DIM,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();
        let record_size = storage.quantized_vector_size();
        // Mirror of the backend's chunk geometry (`ChunkedVectors`, dim = record_size).
        let records_per_chunk = CHUNK_SIZE / record_size;
        let oracle = Oracle::new(DIM, distance);

        // Fill the first chunk up to one slot before the boundary with a single
        // bulk point of raw zero records (no quantization cost).
        let filler = vec![0u8; (records_per_chunk - 1) * record_size];
        let mut it = std::iter::once((Cow::from(filler.as_slice()), false));
        storage.update_from(&mut it, &stopped).unwrap();
        assert_eq!(storage.storage.vectors_count(), records_per_chunk - 1);

        // count=3 does not fit the chunk's single remaining slot, so the run
        // continues into the next chunk. No slot is skipped.
        let multi = multi_of(DIM, 3, 7);
        storage
            .insert_vector(1, TypedMultiDenseVectorRef::from(&multi).into())
            .unwrap();
        let offset = storage.get_offset::<Random>(1).unwrap();
        assert_eq!(offset.offset as usize, records_per_chunk - 1);
        assert_eq!(offset.count, 3);
        assert_eq!(storage.storage.vectors_count(), records_per_chunk + 2);

        // Straddling reads copy, and the bytes are exact.
        let blob = storage.get_multi_tq::<Random>(1);
        assert!(matches!(blob, Cow::Owned(_)));
        assert_eq!(
            blob.as_ref(),
            oracle.encode_multi(&multi).concat().as_slice(),
        );

        // Same for `update_from`: pad to one slot before the second boundary,
        // then append a 3-record point that crosses it.
        let pad = records_per_chunk - 3;
        let straddling = multi_of(DIM, 3, 8);
        let blobs = [
            vec![0u8; pad * record_size],
            oracle.encode_multi(&straddling).concat(),
        ];
        let mut it = blobs.iter().map(|b| (Cow::from(b.as_slice()), false));
        storage.update_from(&mut it, &stopped).unwrap();
        let offset = storage.get_offset::<Random>(3).unwrap();
        assert_eq!(offset.offset as usize, 2 * records_per_chunk - 1);
        assert_eq!(storage.storage.vectors_count(), 2 * records_per_chunk + 2);

        let blob = storage.get_multi_tq::<Random>(3);
        assert!(matches!(blob, Cow::Owned(_)));
        assert_eq!(
            blob.as_ref(),
            oracle.encode_multi(&straddling).concat().as_slice(),
        );
    }

    /// A multivector larger than a whole chunk is stored and read back on both
    /// write paths. Cheap thanks to the small 512 KiB test-build `CHUNK_SIZE`.
    #[test]
    fn multivector_larger_than_a_chunk_round_trips() {
        const DIM: usize = 128;
        let distance = Distance::Dot;
        let dir = Builder::new()
            .prefix("turbo_multi_oversized")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();
        let stopped = AtomicBool::new(false);

        let mut storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            DIM,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();
        let record_size = storage.quantized_vector_size();
        let records_per_chunk = CHUNK_SIZE / record_size;
        let oracle = Oracle::new(DIM, distance);

        // One record past a whole chunk, so the range covers two of them
        let blob = vec![0u8; (records_per_chunk + 1) * record_size];
        let mut it = std::iter::once((Cow::from(blob.as_slice()), false));
        assert_eq!(storage.update_from(&mut it, &stopped).unwrap(), 0..1);

        let read = storage.get_multi_tq::<Random>(0);
        assert!(matches!(read, Cow::Owned(_)), "straddling read must copy");
        assert_eq!(read.as_ref(), blob.as_slice());

        // Same through `insert_vector`
        let multi = multi_of(DIM, records_per_chunk + 1, 11);
        storage
            .insert_vector(1, TypedMultiDenseVectorRef::from(&multi).into())
            .unwrap();

        assert_eq!(storage.total_vector_count(), 2);
        assert_eq!(
            storage.get_multi_tq::<Random>(1).as_ref(),
            oracle.encode_multi(&multi).concat().as_slice(),
        );
    }

    /// Re-inserting a soft-deleted point clears the flag and the counter.
    #[test]
    fn reinsert_clears_deleted_flag_and_count() {
        const DIM: usize = 128;

        for seed in SEEDS {
            let distance = Distance::Dot;
            let dir = Builder::new()
                .prefix("turbo_multi_reinsert")
                .tempdir()
                .unwrap();
            let _scope = ambient::test_guard();

            let mut storage = open_appendable_turbo_multi_vector_storage(
                dir.path(),
                DIM,
                distance,
                TQBits::Bits4,
                MultiVectorConfig::default(),
                true,
            )
            .unwrap();
            let inputs = make_multi_vectors(DIM, 2, seed);
            insert_all(&mut storage, &inputs);

            assert_eq!(storage.deleted_vector_count(), 0);

            // First deletion reports "newly deleted"; the second does not.
            assert!(storage.delete_vector(0).unwrap());
            assert!(!storage.delete_vector(0).unwrap());
            assert_eq!(storage.deleted_vector_count(), 1);
            assert!(storage.is_deleted_vector(0));

            storage
                .insert_vector(0, TypedMultiDenseVectorRef::from(&inputs[0]).into())
                .unwrap();
            assert!(!storage.is_deleted_vector(0));
            assert_eq!(storage.deleted_vector_count(), 0);
            assert!(!storage.is_deleted_vector(1));
        }
    }

    /// `available_vector_count` and the proportional size estimate track deletions.
    #[test]
    fn available_count_and_size_track_deletions() {
        const DIM: usize = 128;
        const COUNT: usize = 8;

        for seed in SEEDS {
            let distance = Distance::Dot;
            let dir = Builder::new()
                .prefix("turbo_multi_avail")
                .tempdir()
                .unwrap();
            let _scope = ambient::test_guard();

            let mut storage = open_appendable_turbo_multi_vector_storage(
                dir.path(),
                DIM,
                distance,
                TQBits::Bits4,
                MultiVectorConfig::default(),
                true,
            )
            .unwrap();
            insert_all(&mut storage, &make_multi_vectors(DIM, COUNT, seed));

            let record_size = storage.quantized_vector_size();
            // make_multi_vectors gives point i (i % 4) + 1 inner vectors.
            let total_inner: usize = (0..COUNT).map(|i| (i % 4) + 1).sum();

            assert_eq!(storage.available_vector_count(), COUNT);
            assert_eq!(
                storage.size_of_available_vectors_in_bytes(),
                total_inner * record_size,
            );

            // Soft-delete one point: total unchanged, proportional estimate shrinks.
            assert!(storage.delete_vector(0).unwrap());
            assert_eq!(storage.total_vector_count(), COUNT);
            assert_eq!(storage.available_vector_count(), COUNT - 1);
            assert_eq!(
                storage.size_of_available_vectors_in_bytes(),
                (total_inner * record_size) * (COUNT - 1) / COUNT,
            );
        }
    }

    /// A freshly created storage holds nothing: all counts zero, reads miss.
    #[test]
    fn empty_storage_reports_zero_counts_and_no_vectors() {
        const DIM: usize = 128;
        let distance = Distance::Dot;
        let dir = Builder::new()
            .prefix("turbo_multi_empty")
            .tempdir()
            .unwrap();

        let storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            DIM,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();

        assert_eq!(storage.total_vector_count(), 0);
        assert_eq!(storage.deleted_vector_count(), 0);
        assert_eq!(storage.available_vector_count(), 0);
        assert_eq!(storage.size_of_available_vectors_in_bytes(), 0);
        assert!(storage.get_vector_opt::<Random>(0).is_none());
        assert_eq!(storage.multi_vector_config(), &MultiVectorConfig::default());
        assert_eq!(storage.vector_dim(), DIM);
    }

    /// `read_vectors` invokes the callback once per key, threading the caller's
    /// user data and offset through, and yields the same vectors as `get_vector`.
    #[test]
    fn read_vectors_threads_user_data_and_matches_get_vector() {
        const DIM: usize = 128;
        const COUNT: usize = 8;

        for seed in SEEDS {
            let distance = Distance::Dot;
            let dir = Builder::new()
                .prefix("turbo_multi_read_batch")
                .tempdir()
                .unwrap();
            let _scope = ambient::test_guard();

            let mut storage = open_appendable_turbo_multi_vector_storage(
                dir.path(),
                DIM,
                distance,
                TQBits::Bits4,
                MultiVectorConfig::default(),
                true,
            )
            .unwrap();
            insert_all(&mut storage, &make_multi_vectors(DIM, COUNT, seed));

            // User data is an arbitrary tag we expect echoed back beside each offset.
            let keys: Vec<(usize, PointOffsetType)> =
                (0..COUNT).map(|i| (i * 10, i as PointOffsetType)).collect();

            let mut seen: Vec<(usize, PointOffsetType, MultiDenseVectorInternal)> = Vec::new();
            storage
                .read_vectors::<Random, usize>(keys.iter().copied(), |tag, offset, vector| {
                    seen.push((tag, offset, to_multi(vector)));
                })
                .unwrap();

            // Order is not guaranteed (the trait permits parallel reads), so check
            // each callback against its own offset, not its arrival position.
            assert_eq!(seen.len(), COUNT);
            for (tag, offset, multi) in &seen {
                // The tag paired with this offset must travel back glued to it.
                assert_eq!(
                    *tag,
                    *offset as usize * 10,
                    "user data not threaded to its offset (seed {seed:#x})"
                );
                let direct = to_multi(storage.get_vector::<Random>(*offset));
                assert_eq!(
                    multi.flattened_vectors, direct.flattened_vectors,
                    "read_vectors disagrees with get_vector (seed {seed:#x})"
                );
                assert_eq!(multi.dim, direct.dim);
            }

            // Every requested offset was visited exactly once.
            let mut offsets: Vec<PointOffsetType> = seen.iter().map(|(_, o, _)| *o).collect();
            offsets.sort_unstable();
            assert_eq!(offsets, (0..COUNT as PointOffsetType).collect::<Vec<_>>());
        }
    }

    /// One point in the reference model.
    struct Slot {
        encoded: Vec<Vec<u8>>,
        deleted: bool,
    }

    /// Random multivector with 1..=4 unit inner vectors from the scenario RNG.
    fn random_multi(rng: &mut SmallRng, dim: usize) -> MultiDenseVectorInternal {
        let count = rng.random_range(1..=4usize);
        let flattened: Vec<f32> = (0..count)
            .flat_map(|_| {
                let v: DenseVector = (0..dim).map(|_| rng.random_range(-1.0f32..1.0)).collect();
                let norm = v.iter().map(|&x| x * x).sum::<f32>().sqrt();
                if norm == 0.0 {
                    let mut u = vec![0.0f32; dim];
                    u[0] = 1.0;
                    u
                } else {
                    v.into_iter().map(|x| x / norm).collect()
                }
            })
            .collect();
        MultiDenseVectorInternal::new(flattened, dim)
    }

    /// Full comparison of a storage against the reference model.
    fn assert_matches_model(
        storage: &AppendableMmapMultiTurboVectorStorage,
        model: &[Slot],
        oracle: &Oracle,
        ctx: &str,
    ) {
        let live = model.iter().filter(|s| !s.deleted).count();
        assert_eq!(storage.total_vector_count(), model.len(), "{ctx}: total");
        assert_eq!(
            storage.deleted_vector_count(),
            model.len() - live,
            "{ctx}: deleted",
        );
        assert_eq!(storage.available_vector_count(), live, "{ctx}: available");

        for (i, slot) in model.iter().enumerate() {
            let key = i as PointOffsetType;
            assert_eq!(
                storage.is_deleted_vector(key),
                slot.deleted,
                "{ctx}: flag at {i}"
            );

            let expected_blob = slot.encoded.concat();
            let blob = storage.get_multi_tq::<Random>(key);
            assert_eq!(
                blob.as_ref(),
                expected_blob.as_slice(),
                "{ctx}: blob at {i}"
            );

            let retrieved = to_multi(storage.get_vector::<Random>(key));
            let expected_flattened: Vec<f32> = slot
                .encoded
                .iter()
                .flat_map(|r| oracle.dequantize(r))
                .collect();
            assert_eq!(
                retrieved.flattened_vectors, expected_flattened,
                "{ctx}: decode at {i}"
            );
            assert_eq!(retrieved.dim, oracle.dim, "{ctx}: dim at {i}");
        }

        assert!(
            storage
                .get_vector_opt::<Random>(model.len() as PointOffsetType)
                .is_none(),
            "{ctx}: opt past end",
        );
    }

    fn run_model_scenario(dim: usize, distance: Distance, seed: u64, ops: usize) {
        let mut rng = SmallRng::seed_from_u64(seed);
        let oracle = Oracle::new(dim, distance);
        let dir = Builder::new()
            .prefix("turbo_multi_model_src")
            .tempdir()
            .unwrap();
        let dst_dir = Builder::new()
            .prefix("turbo_multi_model_dst")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();
        let stopped = AtomicBool::new(false);

        let mut model: Vec<Slot> = Vec::new();
        let mut in_ram = rng.random_range(0..2) == 0;
        let mut storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            dim,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            in_ram,
        )
        .unwrap();

        for _ in 0..ops {
            let count = model.len() as PointOffsetType;
            let op = if count == 0 {
                0
            } else {
                rng.random_range(0..100)
            };

            match op {
                // Append a new point.
                0..=34 => {
                    let multi = random_multi(&mut rng, dim);
                    storage
                        .insert_vector(count, TypedMultiDenseVectorRef::from(&multi).into())
                        .unwrap();
                    model.push(Slot {
                        encoded: oracle.encode_multi(&multi),
                        deleted: false,
                    });
                }
                // Overwrite an existing point with a possibly different inner count.
                35..=59 => {
                    let k = rng.random_range(0..model.len());
                    let multi = random_multi(&mut rng, dim);
                    storage
                        .insert_vector(
                            k as PointOffsetType,
                            TypedMultiDenseVectorRef::from(&multi).into(),
                        )
                        .unwrap();
                    model[k] = Slot {
                        encoded: oracle.encode_multi(&multi),
                        deleted: false,
                    };
                }
                // Soft-delete an existing point.
                60..=84 => {
                    let k = rng.random_range(0..model.len());
                    let was_live = !model[k].deleted;
                    assert_eq!(
                        storage.delete_vector(k as PointOffsetType).unwrap(),
                        was_live
                    );
                    model[k].deleted = true;
                }
                // Flush + drop + reload (toggling in_ram), then a full check.
                _ => {
                    storage.flusher()().unwrap();
                    drop(storage);
                    in_ram = !in_ram;
                    storage = open_appendable_turbo_multi_vector_storage(
                        dir.path(),
                        dim,
                        distance,
                        TQBits::Bits4,
                        MultiVectorConfig::default(),
                        in_ram,
                    )
                    .unwrap();
                    assert_matches_model(&storage, &model, &oracle, "after reload");
                }
            }

            let live = model.iter().filter(|s| !s.deleted).count();
            assert_eq!(storage.total_vector_count(), model.len());
            assert_eq!(storage.deleted_vector_count(), model.len() - live);
        }

        storage.flusher()().unwrap();
        drop(storage);
        let storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            dim,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            in_ram,
        )
        .unwrap();
        assert_matches_model(&storage, &model, &oracle, "source final");

        // Optimizer-style copy into a fresh storage via update_from, checked
        // live and again after a flush/drop/reload.
        let mut dst = open_appendable_turbo_multi_vector_storage(
            dst_dir.path(),
            dim,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            false,
        )
        .unwrap();
        {
            let total = storage.total_vector_count() as PointOffsetType;
            let mut it = (0..total).map(|k| {
                (
                    storage.get_multi_tq::<Sequential>(k),
                    storage.is_deleted_vector(k),
                )
            });
            assert_eq!(dst.update_from(&mut it, &stopped).unwrap(), 0..total);
        }
        // The copy drops the records of deleted vectors: empty slots
        let dst_model: Vec<Slot> = model
            .iter()
            .map(|slot| Slot {
                encoded: if slot.deleted {
                    Vec::new()
                } else {
                    slot.encoded.clone()
                },
                deleted: slot.deleted,
            })
            .collect();
        assert_matches_model(&dst, &dst_model, &oracle, "dst after copy");
        dst.flusher()().unwrap();
        drop(dst);
        let dst = open_appendable_turbo_multi_vector_storage(
            dst_dir.path(),
            dim,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();
        assert_matches_model(&dst, &dst_model, &oracle, "dst after reload");
    }

    const SEEDS_PER_CELL: u64 = 4;
    const OPS: usize = 100;

    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn turbo_multi_model_test_random_ops_dot() {
        for dim in [1usize, 4, 127, 128] {
            for seed in 0..SEEDS_PER_CELL {
                let seed = seed
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(dim as u64);
                run_model_scenario(dim, Distance::Dot, seed, OPS);
            }
        }
    }

    #[cfg_attr(target_os = "windows", ignore = "slow on Windows, not OS-specific")]
    #[test]
    fn turbo_multi_model_test_random_ops_cosine() {
        for dim in [1usize, 4, 127, 128] {
            for seed in 0..SEEDS_PER_CELL {
                let seed = seed
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(dim as u64 + 1);
                run_model_scenario(dim, Distance::Cosine, seed, OPS);
            }
        }
    }

    /// `files`/`immutable_files` report the exact expected on-disk layout. Leaf
    /// names are hardcoded so a layout rename fails this test loudly.
    #[test]
    fn files_and_immutable_files_match_expected_layout() {
        const DIM: usize = 128;
        const COUNT: usize = 4; // Small enough to live in single chunks.
        const SEED: u64 = 0xF11E5;

        let distance = Distance::Dot;
        let dir = Builder::new()
            .prefix("turbo_multi_files")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let mut storage = open_appendable_turbo_multi_vector_storage(
            dir.path(),
            DIM,
            distance,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            true,
        )
        .unwrap();
        insert_all(&mut storage, &make_multi_vectors(DIM, COUNT, SEED));

        let vectors_dir = dir.path().join("tq_vectors");
        let offsets_dir = dir.path().join("tq_offsets");
        let deleted_dir = dir.path().join("deleted");

        // Hardcoded, not derived from the constants `files()` itself uses.
        let mut expected_files = vec![
            vectors_dir.join("config.json"),
            vectors_dir.join("status.dat"),
            vectors_dir.join("chunk_0.mmap"),
            offsets_dir.join("config.json"),
            offsets_dir.join("status.dat"),
            offsets_dir.join("chunk_0.mmap"),
            deleted_dir.join("status.dat"),
            deleted_dir.join("flags_a.dat"),
        ];
        let mut expected_immutable = vec![
            vectors_dir.join("config.json"),
            offsets_dir.join("config.json"),
        ];

        let mut files = storage.files();
        files.sort();
        expected_files.sort();
        assert_eq!(files, expected_files);

        let mut immutable = storage.immutable_files();
        immutable.sort();
        expected_immutable.sort();
        assert_eq!(immutable, expected_immutable);
    }

    /// End-to-end MaxSim check of [`TurboMultiQueryScorer`] across every
    /// distance: a stored point used as the query must score best against
    /// itself, exercising per-inner preprocessing, the asymmetric scoring and
    /// the sign convention.
    #[test]
    fn multi_nearest_scorer_ranks_self_first() {
        const COUNT: usize = 8;

        for distance in [
            Distance::Dot,
            Distance::Cosine,
            Distance::Euclid,
            Distance::Manhattan,
        ] {
            for dim in [32, 128] {
                for seed in SEEDS {
                    let dir = Builder::new()
                        .prefix("turbo_multi_score")
                        .tempdir()
                        .unwrap();
                    let _scope = ambient::test_guard();
                    let mut storage = open_appendable_turbo_multi_vector_storage(
                        dir.path(),
                        dim,
                        distance,
                        TQBits::Bits4,
                        MultiVectorConfig::default(),
                        true,
                    )
                    .unwrap();
                    let inputs = make_multi_vectors(dim, COUNT, seed);
                    insert_all(&mut storage, &inputs);

                    for (q, query) in inputs.iter().enumerate() {
                        let scorer = TurboMultiQueryScorer::new(query, &storage, false);

                        let ids: Vec<PointOffsetType> = (0..COUNT as PointOffsetType).collect();
                        let mut scores: Vec<ScoreType> = vec![0.0; COUNT];
                        scorer.score_stored_batch(&ids, &mut scores).unwrap();
                        let best = (0..COUNT)
                            .max_by(|&a, &b| scores[a].partial_cmp(&scores[b]).unwrap())
                            .unwrap();
                        assert_eq!(
                            best, q,
                            "point {q} not ranked first \
                             (dim {dim}, {distance:?}, seed {seed:#x}): scores {scores:?}",
                        );

                        // Symmetric MaxSim peaks on the diagonal too.
                        let best_internal = (0..COUNT as PointOffsetType)
                            .max_by(|&a, &b| {
                                let sa = scorer.score_internal(q as PointOffsetType, a);
                                let sb = scorer.score_internal(q as PointOffsetType, b);
                                sa.partial_cmp(&sb).unwrap()
                            })
                            .unwrap();
                        assert_eq!(
                            best_internal, q as PointOffsetType,
                            "internal: point {q} not closest to itself \
                             (dim {dim}, {distance:?}, seed {seed:#x})",
                        );
                    }
                }
            }
        }
    }

    /// [`TurboMultiCustomQueryScorer`] reco path: a single positive equal to a
    /// stored point must rank that point first, exercising the query transform
    /// and `score_by` folding on top of MaxSim scoring.
    #[test]
    fn multi_custom_reco_scorer_ranks_positive_first() {
        const COUNT: usize = 8;

        for distance in [Distance::Dot, Distance::Cosine] {
            for dim in [32, 128] {
                for seed in SEEDS {
                    let dir = Builder::new().prefix("turbo_multi_reco").tempdir().unwrap();
                    let _scope = ambient::test_guard();
                    let mut storage = open_appendable_turbo_multi_vector_storage(
                        dir.path(),
                        dim,
                        distance,
                        TQBits::Bits4,
                        MultiVectorConfig::default(),
                        true,
                    )
                    .unwrap();
                    let inputs = make_multi_vectors(dim, COUNT, seed);
                    insert_all(&mut storage, &inputs);

                    for (q, query) in inputs.iter().enumerate() {
                        let reco = RecoBestScoreQuery::from(RecoQuery::new(
                            vec![query.clone()],
                            Vec::<MultiDenseVectorInternal>::new(),
                        ));
                        let scorer = TurboMultiCustomQueryScorer::new(reco, &storage);

                        let ids: Vec<PointOffsetType> = (0..COUNT as PointOffsetType).collect();
                        let mut scores: Vec<ScoreType> = vec![0.0; COUNT];
                        scorer.score_stored_batch(&ids, &mut scores).unwrap();
                        let best = (0..COUNT)
                            .max_by(|&a, &b| scores[a].partial_cmp(&scores[b]).unwrap())
                            .unwrap();
                        assert_eq!(
                            best, q,
                            "reco positive {q} not ranked first \
                             (dim {dim}, {distance:?}, seed {seed:#x})",
                        );
                    }
                }
            }
        }
    }

    fn open_dot(path: &Path, dim: usize) -> AppendableMmapMultiTurboVectorStorage {
        open_appendable_turbo_multi_vector_storage(
            path,
            dim,
            Distance::Dot,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            false,
        )
        .unwrap()
    }

    /// Even keys hold one inner vector, odd keys an empty slot: deleted, no
    /// records, read back empty one by one and batched, and scored `-inf`.
    fn check_half_empty<S: MultiTQVectorStorageRead + TurboMultiScoring>(
        storage: &S,
        points: PointOffsetType,
        dim: usize,
    ) {
        let record_size = storage.quantized_vector_size();
        assert_eq!(storage.total_vector_count(), points as usize);
        assert_eq!(storage.deleted_vector_count(), points as usize / 2);

        let query = storage.preprocess_query(&multi_of(dim, 1, 99));
        let mut batched = vec![None; points as usize];
        storage
            .for_each_record_range::<Random, _>(
                (0..points).map(|key| (key as usize, key)),
                |i, _, records| {
                    let score = storage.score_records_max_similarity(&query, records, false);
                    batched[i] = Some((records.len(), score));
                },
            )
            .unwrap();

        for key in 0..points {
            let has_vector = key % 2 == 0;
            let records = usize::from(has_vector);
            assert_eq!(storage.is_deleted_vector(key), !has_vector, "{key}");
            assert_eq!(
                storage.get_multi_tq::<Random>(key).len(),
                records * record_size,
                "{key}",
            );
            let CowVector::MultiDense(vector) = storage.get_vector::<Random>(key) else {
                panic!("expected a multi-dense vector");
            };
            assert_eq!(
                vector.as_vec_ref().flattened_vectors.len(),
                records * dim,
                "{key}",
            );
            let (len, score) = batched[key as usize].unwrap();
            assert_eq!(len, records * record_size, "{key}");
            assert_eq!(score.is_finite(), has_vector, "{key}: {score}");
        }
    }

    /// Points without a vector take an offset entry and no records. They read
    /// back the same after a reload and through the read-only storage. The
    /// size estimate counts only the points with records.
    #[test]
    fn missing_points_own_no_records() {
        const DIM: usize = 64;
        const POINTS: PointOffsetType = 20;
        let dir = Builder::new()
            .prefix("turbo_multi_empty_slots")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let record_size = {
            let mut storage = open_dot(dir.path(), DIM);
            for key in 0..POINTS {
                if key % 2 == 0 {
                    let multi = multi_of(DIM, 1, u64::from(key));
                    storage
                        .insert_vector(key, TypedMultiDenseVectorRef::from(&multi).into())
                        .unwrap();
                } else {
                    storage.insert_empty(key).unwrap();
                }
            }
            check_half_empty(&storage, POINTS, DIM);
            storage.flusher()().unwrap();
            storage.quantized_vector_size()
        };

        let storage = open_dot(dir.path(), DIM);
        check_half_empty(&storage, POINTS, DIM);
        assert_eq!(storage.storage.vectors_count(), POINTS as usize / 2);
        assert_eq!(
            storage.size_of_available_vectors_in_bytes(),
            POINTS as usize / 2 * record_size,
        );
        drop(storage);

        let read_only = ReadOnlyChunkedMultiTurboVectorStorage::<MmapFile>::open(
            &MmapFs,
            dir.path(),
            DIM,
            Distance::Dot,
            TQBits::Bits4,
            MultiVectorConfig::default(),
            AdviceSetting::Global,
            Populate::No,
        )
        .unwrap();
        check_half_empty(&read_only, POINTS, DIM);
    }

    /// A point without a vector gets one: it stops being deleted and owns its
    /// records, and the size estimate follows.
    #[test]
    fn vector_set_on_empty_slot_is_visible() {
        const DIM: usize = 64;
        let dir = Builder::new()
            .prefix("turbo_multi_empty_slots")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let mut storage = open_dot(dir.path(), DIM);
        let record_size = storage.quantized_vector_size();
        storage.insert_empty(0).unwrap();
        storage.insert_empty(1).unwrap();
        assert_eq!(storage.size_of_available_vectors_in_bytes(), 0);

        let multi = multi_of(DIM, 2, 7);
        storage
            .insert_vector(1, TypedMultiDenseVectorRef::from(&multi).into())
            .unwrap();
        assert!(storage.is_deleted_vector(0));
        assert!(!storage.is_deleted_vector(1));
        assert_eq!(storage.get_multi_tq::<Random>(1).len(), 2 * record_size);
        assert_eq!(storage.empty_count, 1);
        assert_eq!(
            storage.size_of_available_vectors_in_bytes(),
            2 * record_size
        );
    }

    /// An empty slot whose deleted flag was lost (offsets are flushed before
    /// the flags) is not counted at open. Giving it a vector must not take the
    /// empty-slot counter below zero.
    #[test]
    fn uncounted_empty_slot_gets_a_vector() {
        const DIM: usize = 64;
        let dir = Builder::new()
            .prefix("turbo_multi_empty_slots")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        {
            let mut storage = open_dot(dir.path(), DIM);
            storage.insert_empty(0).unwrap();
            // As if the crash came between flushing offsets and deleted flags
            storage.set_deleted(0, false);
            storage.flusher()().unwrap();
        }

        let mut storage = open_dot(dir.path(), DIM);
        let record_size = storage.quantized_vector_size();
        assert_eq!(storage.empty_count, 0);
        let multi = multi_of(DIM, 2, 7);
        storage
            .insert_vector(0, TypedMultiDenseVectorRef::from(&multi).into())
            .unwrap();
        assert_eq!(storage.empty_count, 0);
        assert_eq!(
            storage.size_of_available_vectors_in_bytes(),
            2 * record_size
        );
    }

    /// `update_from` from live vectors, a vector deleted after insert, an
    /// older placeholder, and an empty slot. A deleted vector lands as an
    /// empty slot without records, live vectors are copied verbatim, before
    /// and after a reload.
    #[test]
    fn update_from_drops_records_of_deleted_vectors() {
        const DIM: usize = 64;
        let oracle = Oracle::new(DIM, Distance::Dot);
        let record_size = oracle.quantized_size();
        let live = |seed| oracle.encode_multi(&multi_of(DIM, 2, seed)).concat();
        let sources: Vec<(Vec<u8>, bool)> = vec![
            (live(1), false),
            (live(2), true),
            (vec![0; record_size], true),
            (Vec::new(), true),
            (live(3), false),
        ];

        let dir = Builder::new()
            .prefix("turbo_multi_empty_slots")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();
        let stopped = AtomicBool::new(false);

        let expected: Vec<Vec<u8>> = sources
            .iter()
            .map(|(blob, deleted)| if *deleted { Vec::new() } else { blob.clone() })
            .collect();
        let records: usize = expected.iter().map(|blob| blob.len() / record_size).sum();

        let check = |storage: &AppendableMmapMultiTurboVectorStorage| {
            assert_eq!(storage.storage.vectors_count(), records);
            assert_eq!(storage.empty_count, 3);
            for (key, ((_, deleted), blob)) in sources.iter().zip(&expected).enumerate() {
                let key = key as PointOffsetType;
                assert_eq!(storage.is_deleted_vector(key), *deleted, "{key}");
                assert_eq!(
                    storage.get_multi_tq::<Random>(key).as_ref(),
                    blob.as_slice(),
                    "{key}",
                );
            }
            assert_eq!(
                storage.size_of_available_vectors_in_bytes(),
                4 * record_size
            );
        };

        {
            let mut storage = open_dot(dir.path(), DIM);
            let mut it = sources
                .iter()
                .map(|(blob, deleted)| (Cow::from(blob.as_slice()), *deleted));
            assert_eq!(storage.update_from(&mut it, &stopped).unwrap(), 0..5);
            check(&storage);
            storage.flusher()().unwrap();
        }
        check(&open_dot(dir.path(), DIM));
    }

    /// A point added without the vector takes an empty slot: no records.
    #[test]
    fn missing_point_takes_an_empty_slot() {
        const DIM: usize = 64;
        let dir = Builder::new()
            .prefix("turbo_multi_empty_slots")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let mut storage = VectorStorageEnum::MultiDenseTurbo(Box::new(open_dot(dir.path(), DIM)));
        storage.insert_missing(0).unwrap();
        assert!(storage.is_deleted_vector(0));
        let VectorStorageEnum::MultiDenseTurbo(turbo) = &storage else {
            unreachable!();
        };
        assert_eq!(turbo.storage.vectors_count(), 0);
        assert_eq!(turbo.empty_count, 1);
    }
}
