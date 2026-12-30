use std::alloc::Layout;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
use std::arch::aarch64::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;
use std::borrow::Cow;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use common::ambient::hw::HwMetric;
use common::fs::atomic_save_json;
use common::typelevel::True;
use common::types::PointOffsetType;
use common::universal_io::{UioResult, UniversalReadFs, read_json_via};
use fs_err as fs;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::encoded_storage::{EncodedStorage, EncodedStorageBuilder, validate_storage_vector_size};
use crate::encoded_vectors::{
    EncodedVectors, VectorParameters, calibration_vectors, validate_vector_parameters,
};
use crate::kmeans::kmeans;
use crate::{EncodingError, training_rng};

pub const KMEANS_SAMPLE_SIZE: usize = 10_000;
pub const KMEANS_MAX_ITERATIONS: usize = 100;
pub const KMEANS_ACCURACY: f32 = 1e-5;
pub const CENTROIDS_COUNT: usize = 256;

pub struct EncodedVectorsPQ<TStorage: EncodedStorage> {
    encoded_vectors: TStorage,
    metadata: Metadata,
    metadata_path: Option<PathBuf>,
}

/// PQ lookup table
/// Lookup table is a distance from each query chunk to
/// each centroid related to this chunk
pub struct EncodedQueryPQ {
    lut: Vec<f32>,
}

#[derive(Serialize, Deserialize)]
pub struct Metadata {
    pub centroids: Vec<Vec<f32>>,
    pub vector_division: Vec<Range<usize>>,
    pub vector_parameters: VectorParameters,
}

impl Metadata {
    /// Validate metadata read from disk against the invariants scoring relies on, so a corrupted
    /// or crafted `quantized.meta.json` fails to load instead of failing at search time.
    ///
    /// The encoder always writes metadata that passes: `CENTROIDS_COUNT` centroids of `dim`
    /// floats each, and divisions that split `0..dim` into consecutive non-empty chunks.
    fn validate(&self) -> std::io::Result<()> {
        let invalid = |message: String| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Invalid PQ metadata: {message}"),
            )
        };

        // Every stored byte is a centroid index into a LUT row of `centroids.len()` entries, and
        // the scoring hot path does not bounds check it. With exactly `CENTROIDS_COUNT` (256)
        // centroids any `u8` index stays inside its row, so reject metadata with any other count.
        let centroids_count = self.centroids.len();
        if centroids_count != CENTROIDS_COUNT {
            return Err(invalid(format!(
                "{centroids_count} centroids, but {CENTROIDS_COUNT} are expected",
            )));
        }

        // Query encoding, `score_internal` and the GPU shader slice every centroid with the
        // division ranges, and the shader takes the first centroid's length as the stride.
        let dim = self.vector_parameters.dim;
        for (index, centroid) in self.centroids.iter().enumerate() {
            if centroid.len() != dim {
                return Err(invalid(format!(
                    "centroid {index} has {} components, but the vector dimension is {dim}",
                    centroid.len(),
                )));
            }
        }

        // The divisions must split `0..dim` into consecutive non-empty chunks, which keeps every
        // range inside each centroid. Queries are sliced with the same ranges, so they stay in
        // bounds as long as the caller's dimension matches `dim`, which is not checked here.
        let mut expected_start = 0;
        for (index, range) in self.vector_division.iter().enumerate() {
            if range.start != expected_start || range.end <= range.start || range.end > dim {
                return Err(invalid(format!(
                    "vector division {index} is {range:?}, but a non-empty range starting at \
                     {expected_start} and ending at most at {dim} is expected",
                )));
            }
            expected_start = range.end;
        }
        if expected_start != dim {
            return Err(invalid(format!(
                "vector divisions cover 0..{expected_start}, but the vector dimension is {dim}",
            )));
        }

        Ok(())
    }
}

impl<TStorage: EncodedStorage> EncodedVectorsPQ<TStorage> {
    pub fn storage(&self) -> &TStorage {
        &self.encoded_vectors
    }

    /// Encode vector data using product quantization.
    ///
    /// Every vector of `data` is encoded, but the centroids are fitted only on the vectors whose
    /// flag in `keep` is set.
    ///
    /// # Arguments
    /// * `data` - iterator over original vector data
    /// * `keep` - one flag per vector of `data`, set for the vectors to fit the centroids on;
    ///   clear it for vectors that are not real (e.g. the placeholders of deleted vectors)
    /// * `storage_builder` - encoding result storage builder
    /// * `vector_parameters` - parameters of original vector data (dimension, distance, etc)
    /// * `chunk_size` - Max size of f32 chunk that replaced by centroid index (in original vector dimension)
    /// * `max_kmeans_threads` - Max allowed threads for kmeans and encodind process
    /// * `stopped` - Atomic bool that indicates if encoding should be stopped
    #[allow(clippy::too_many_arguments)]
    pub fn encode<'a>(
        data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone + Send,
        keep: impl Iterator<Item = bool> + Clone,
        mut storage_builder: impl EncodedStorageBuilder<Storage = TStorage> + Send,
        vector_parameters: &VectorParameters,
        chunk_size: usize,
        max_kmeans_threads: usize,
        meta_path: Option<&Path>,
        stopped: &AtomicBool,
    ) -> Result<Self, EncodingError> {
        debug_assert!(validate_vector_parameters(data.clone(), vector_parameters).is_ok());

        // first, divide vector into chunks
        let vector_division = Self::get_vector_division(vector_parameters.dim, chunk_size);

        // then, find flattened centroid positions
        let (calibration_data, calibration_count) = calibration_vectors(data.clone(), keep);
        let centroids = Self::find_centroids(
            calibration_data,
            &vector_division,
            vector_parameters,
            calibration_count,
            CENTROIDS_COUNT,
            max_kmeans_threads,
            stopped,
        )?;

        // finally, encode data
        Self::encode_storage(
            data,
            &mut storage_builder,
            &vector_division,
            &centroids,
            max_kmeans_threads,
            stopped,
        )?;

        let encoded_vectors = storage_builder
            .build()
            .map_err(|e| EncodingError::EncodingError(format!("Failed to build storage: {e}",)))?;

        let metadata = Metadata {
            centroids,
            vector_division,
            vector_parameters: *vector_parameters,
        };
        if let Some(meta_path) = meta_path {
            meta_path
                .parent()
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "Path must have a parent directory",
                    )
                })
                .and_then(fs::create_dir_all)
                .map_err(|e| {
                    EncodingError::EncodingError(format!(
                        "Failed to create metadata directory: {e}",
                    ))
                })?;
            atomic_save_json(meta_path, &metadata).map_err(|e| {
                EncodingError::EncodingError(format!("Failed to save metadata: {e}",))
            })?;
        }

        if !stopped.load(Ordering::Relaxed) {
            Ok(Self {
                encoded_vectors,
                metadata,
                metadata_path: meta_path.map(PathBuf::from),
            })
        } else {
            Err(EncodingError::Stopped)
        }
    }

    pub fn load<Fs: UniversalReadFs>(
        fs: &Fs,
        encoded_vectors: TStorage,
        meta_path: &Path,
    ) -> UioResult<Self> {
        let metadata: Metadata = read_json_via(fs, meta_path)?;
        metadata.validate()?;
        let result = Self {
            encoded_vectors,
            metadata,
            metadata_path: Some(meta_path.to_path_buf()),
        };

        // Validate the storage's vector size against the metadata once here, so the size
        // invariant the scoring hot path relies on (it walks the query LUT one entry per stored
        // byte) also holds in release builds without a per-score check.
        validate_storage_vector_size(&result.encoded_vectors, result.quantized_vector_size())?;

        Ok(result)
    }

    fn get_vector_division(dim: usize, chunk_size: usize) -> Vec<Range<usize>> {
        (0..dim)
            .step_by(chunk_size)
            .map(|i| i..std::cmp::min(i + chunk_size, dim))
            .collect()
    }

    /// Encode whole storage
    ///
    /// # Arguments
    /// * `data` - Original vector data iterator
    /// * `storage_builder` - Builder of encoded data container
    /// * `vector_division` - Division of original vector into chunks
    /// * `centroids` - Centroid positions (flattened by chunks; for similarity to vector data format)
    /// * `max_threads` - Max allowed threads for encoding process
    /// * `stopped` - Atomic bool that indicates if encoding should be stopped
    ///
    /// # Lifetimes
    /// 'a is lifetime of vector in vector storage
    /// 'b is lifetime of parent scope
    fn encode_storage<'a: 'b, 'b>(
        data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone + Send + 'b,
        storage_builder: &'b mut (impl EncodedStorageBuilder<Storage = TStorage> + Send),
        vector_division: &'b [Range<usize>],
        centroids: &'b [Vec<f32>],
        max_threads: usize,
        stopped: &AtomicBool,
    ) -> Result<(), EncodingError> {
        let error = Mutex::new(None);
        rayon::ThreadPoolBuilder::new()
            .thread_name(|idx| format!("pq-encoding-{idx}"))
            .num_threads(std::cmp::max(1, max_threads))
            .build()
            .map_err(|e| {
                EncodingError::EncodingError(format!(
                    "Failed PQ encoding while thread pool init: {e}"
                ))
            })?
            .scope(|s| {
                Self::encode_storage_rayon(
                    s,
                    data,
                    storage_builder,
                    vector_division,
                    centroids,
                    max_threads,
                    stopped,
                    &error,
                )
            });

        // Read the error only after `scope` returns: it joins the spawned workers on exit, so
        // checking inside the scope closure would miss errors from workers still running.
        match error.into_inner() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Encode whole storage inside rayon context
    /// This function should be called inside `rayon::scope`.
    /// Workers record the first push error in `error`; read it after the scope has joined them.
    #[allow(clippy::too_many_arguments)]
    fn encode_storage_rayon<'a: 'b, 'b>(
        scope: &rayon::Scope<'b>,
        data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone + Send + 'b,
        storage_builder: &'b mut (impl EncodedStorageBuilder<Storage = TStorage> + Send),
        vector_division: &'b [Range<usize>],
        centroids: &'b [Vec<f32>],
        max_threads: usize,
        stopped: &'b AtomicBool,
        error: &'b Mutex<Option<EncodingError>>,
    ) {
        let storage_builder = Arc::new(Mutex::new(storage_builder));

        // Synchronization between threads: a ring of channels passes a "turn" token, so thread
        // `N` pushes to `storage_builder` after thread `N-1` and before thread `N+1`.
        // A thread that exits early (stopped, error or panic) drops its sender, so the next
        // thread's `recv` fails instead of blocking forever.
        let (mut senders, receivers): (Vec<_>, Vec<_>) =
            (0..max_threads).map(|_| mpsc::channel::<()>()).unzip();
        senders[0].send(()).unwrap(); // Allow first thread to use storage
        senders.rotate_left(1); // Thread `N` sends to thread `N + 1`

        for (thread_index, (turn, next_turn)) in receivers.into_iter().zip(senders).enumerate() {
            // Thread process vectors `N` that `(N + thread_index) % max_threads == 0`.
            let data = data.clone().skip(thread_index);
            let storage_builder = storage_builder.clone();

            scope.spawn(move |_| {
                let mut encoded_vector = Vec::with_capacity(vector_division.len());
                for vector in data.step_by(max_threads) {
                    if stopped.load(Ordering::Relaxed) {
                        return;
                    }

                    Self::encode_vector(
                        vector.as_ref(),
                        vector_division,
                        centroids,
                        &mut encoded_vector,
                    );
                    // wait for permission from prev thread to use storage
                    if turn.recv().is_err() {
                        return;
                    }
                    // push encoded vector to storage
                    let insert_result = storage_builder.lock().push_vector_data(&encoded_vector);

                    // Check for errors
                    if let Err(e) = insert_result {
                        let mut error = error.lock();
                        *error = Some(EncodingError::EncodingError(format!(
                            "Failed to push encoded vector: {e}",
                        )));
                        return;
                    }

                    // Notify next thread to use storage (fails if it has no vectors left)
                    let _ = next_turn.send(());
                }
            });
        }
    }

    /// Encode single vector from `&[f32]` into `&[u8]`.
    /// This method divides `vector_data` into chunks, for each chunk
    /// finds nearest centroid and replace whole chunk by nearest centroid index.
    ///
    /// # Arguments
    /// * `vector_data` - Original vector data
    /// * `vector_division` - Division of original vector into chunks
    /// * `centroids` - Centroid positions (flattened by chunks; for similarity to vector data format)
    /// * `encoded_vector` - Encoded result as a preallocated vector
    fn encode_vector(
        vector_data: &[f32],
        vector_division: &[Range<usize>],
        centroids: &[Vec<f32>],
        encoded_vector: &mut Vec<u8>,
    ) {
        encoded_vector.clear();
        for range in vector_division {
            let subvector_data = &vector_data[range.clone()];
            let mut min_distance = f32::MAX;
            let mut min_centroid_index = 0;
            for (centroid_index, centroid) in centroids.iter().enumerate() {
                // because centroids are flattened by chunks, take centroid position using `range`
                let centroid_data = &centroid[range.clone()];
                // by product quantization algorithm use euclid metric for any similarity function
                let distance = subvector_data
                    .iter()
                    .zip(centroid_data)
                    .map(|(a, b)| (a - b).powi(2))
                    .sum();
                if distance < min_distance {
                    min_distance = distance;
                    min_centroid_index = centroid_index;
                }
            }
            // encoding, replace whole chunk `range` by one `u8` index of nearest centroid
            encoded_vector.push(min_centroid_index as u8);
        }
    }

    /// Encode single vector from `&[f32]` into `&[u8]`.
    /// This method divides `vector_data` into chunks, for each chunk
    /// finds nearest centroid and replace whole chunk by nearest centroid index.
    ///
    /// # Arguments
    /// * `data` - Original vector data
    /// * `vector_division` - Division of original vector into chunks
    /// * `vector_parameters` - parameters of original vector data (dimension, distance, etc)
    /// * `centroids_count` - Count of centroids for each chunk
    /// * `max_kmeans_threads` - Max allowed threads for kmeans process
    /// * `stopped` - Atomic bool that indicates if encoding should be stopped
    fn find_centroids<'a>(
        data: impl Iterator<Item = impl AsRef<[f32]> + 'a>,
        vector_division: &[Range<usize>],
        vector_parameters: &VectorParameters,
        count: usize,
        centroids_count: usize,
        max_kmeans_threads: usize,
        stopped: &AtomicBool,
    ) -> Result<Vec<Vec<f32>>, EncodingError> {
        let sample_size = KMEANS_SAMPLE_SIZE.min(count);
        let mut result = vec![vec![]; centroids_count];

        // if there are not enough vectors, set centroids as point positions
        if count <= centroids_count {
            for (i, vector_data) in data.into_iter().enumerate() {
                let mut centroid = vector_data.as_ref().to_vec();
                zero_non_finite(&mut centroid);
                result[i] = centroid;
            }
            // fill empty centroids just with zeros
            result[count..centroids_count].fill(vec![0.0; vector_parameters.dim]);
            return Ok(result);
        }

        // find random subset of data as random non-intersected indexes
        let mut selected_vectors: Vec<usize> =
            rand::seq::index::sample(&mut training_rng(), count, sample_size).into_vec();
        if stopped.load(Ordering::Relaxed) {
            return Err(EncodingError::Stopped);
        }

        selected_vectors.sort_unstable();

        // One pass over `data` for the whole sample. Taking each chunk's subset
        // straight from `data` walked it again for every chunk, up to the last
        // sampled vector: 384 passes over the storage for a 1536-d collection at
        // x16 compression, to gather the same vectors each time.
        let mut sample = gather_sample(data, &selected_vectors, vector_parameters.dim);
        zero_non_finite(&mut sample);

        // find centroids for each chunk
        for range in vector_division.iter() {
            let data_subset = chunk_subset(&sample, vector_parameters.dim, range.clone());

            let centroids = kmeans(
                &data_subset,
                centroids_count,
                range.len(),
                KMEANS_MAX_ITERATIONS,
                max_kmeans_threads,
                KMEANS_ACCURACY,
                stopped,
            )?;

            // push found chunk centroids into result
            for (centroid_index, centroid_data) in centroids.chunks_exact(range.len()).enumerate() {
                result[centroid_index].extend_from_slice(centroid_data);
            }
        }

        Ok(result)
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "sse4.1")]
    unsafe fn score_point_sse(&self, query: &EncodedQueryPQ, centroids: &[u8]) -> f32 {
        unsafe {
            let len = centroids.len();
            let centroids_count = self.metadata.centroids.len();

            let mut centroids = centroids.as_ptr();
            let mut lut = query.lut.as_ptr();
            let mut sum128: __m128 = _mm_setzero_ps();
            for _ in 0..len / 4 {
                let buffer = [
                    *lut.add(*centroids as usize),
                    *lut.add(centroids_count + *centroids.add(1) as usize),
                    *lut.add(2 * centroids_count + *centroids.add(2) as usize),
                    *lut.add(3 * centroids_count + *centroids.add(3) as usize),
                ];
                let c = _mm_loadu_ps(buffer.as_ptr());
                sum128 = _mm_add_ps(sum128, c);

                centroids = centroids.add(4);
                lut = lut.add(4 * centroids_count);
            }
            let sum64: __m128 = _mm_add_ps(sum128, _mm_movehl_ps(sum128, sum128));
            let sum32: __m128 = _mm_add_ss(sum64, _mm_shuffle_ps(sum64, sum64, 0x55));
            let mut sum = _mm_cvtss_f32(sum32);

            for _ in 0..len % 4 {
                sum += *lut.add(*centroids as usize);
                centroids = centroids.add(1);
                lut = lut.add(centroids_count);
            }
            sum
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    unsafe fn score_point_neon(&self, query: &EncodedQueryPQ, centroids: &[u8]) -> f32 {
        unsafe {
            let len = centroids.len();
            let centroids_count = self.metadata.centroids.len();

            let mut centroids = centroids.as_ptr();
            let mut lut = query.lut.as_ptr();
            let mut sum128 = vdupq_n_f32(0.);
            for _ in 0..len / 4 {
                let buffer = [
                    *lut.add(*centroids as usize),
                    *lut.add(centroids_count + *centroids.add(1) as usize),
                    *lut.add(2 * centroids_count + *centroids.add(2) as usize),
                    *lut.add(3 * centroids_count + *centroids.add(3) as usize),
                ];
                let c = vld1q_f32(buffer.as_ptr());
                sum128 = vaddq_f32(sum128, c);

                centroids = centroids.add(4);
                lut = lut.add(4 * centroids_count);
            }
            let mut sum = vaddvq_f32(sum128);

            for _ in 0..len % 4 {
                sum += *lut.add(*centroids as usize);
                centroids = centroids.add(1);
                lut = lut.add(centroids_count);
            }
            sum
        }
    }

    fn score_point_simple(&self, query: &EncodedQueryPQ, centroids: &[u8]) -> f32 {
        let len = centroids.len();
        let centroids_count = self.metadata.centroids.len();

        let mut centroids = centroids.as_ptr();
        let mut lut = query.lut.as_ptr();

        (0..len)
            .map(|_| unsafe {
                let value = *lut.add(*centroids as usize);
                centroids = centroids.add(1);
                lut = lut.add(centroids_count);
                value
            })
            .sum()
    }

    pub fn get_quantized_vector(&self, i: PointOffsetType) -> Cow<'_, [u8]> {
        self.encoded_vectors.get_vector_data(i)
    }

    pub fn layout(&self) -> Layout {
        Layout::from_size_align(self.metadata.vector_division.len(), align_of::<u8>()).unwrap()
    }

    pub fn get_metadata(&self) -> &Metadata {
        &self.metadata
    }
}

impl<TStorage: EncodedStorage> EncodedVectors for EncodedVectorsPQ<TStorage> {
    type EncodedQuery = EncodedQueryPQ;
    const INTERNAL_SCORER_MATCHES_PAIR_SCORE: bool = false;

    fn is_in_ram_or_mmap() -> bool {
        TStorage::is_in_ram_or_mmap()
    }

    fn is_cold(&self) -> bool {
        self.encoded_vectors.is_cold()
    }

    fn encode_query(&self, query: &[f32]) -> EncodedQueryPQ {
        let lut_capacity = self.metadata.vector_division.len() * self.metadata.centroids.len();
        let mut lut = Vec::with_capacity(lut_capacity);
        for range in &self.metadata.vector_division {
            let subquery = &query[range.clone()];
            for i in 0..self.metadata.centroids.len() {
                let centroid = &self.metadata.centroids[i];
                let subcentroid = &centroid[range.clone()];
                let distance = self
                    .metadata
                    .vector_parameters
                    .distance_type
                    .distance(subquery, subcentroid);
                let distance = if self.metadata.vector_parameters.invert {
                    -distance
                } else {
                    distance
                };
                lut.push(distance);
            }
        }
        EncodedQueryPQ { lut }
    }

    fn for_each_batch(
        &self,
        offsets: &[PointOffsetType],
        callback: impl FnMut(usize, Cow<'_, [u8]>),
    ) -> std::io::Result<()> {
        self.encoded_vectors.for_each_batch(offsets, callback)
    }

    fn score(&self, query: &Self::EncodedQuery, encoded_vector: &[u8]) -> f32 {
        self.score_bytes(True, query, encoded_vector)
    }

    /// Score two points inside endoded data by their indexes
    /// To find score, this method decode both encoded vectors.
    /// Decocing in PQ is a replacing centroid index by centroid position
    fn score_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        let centroids_i = self.encoded_vectors.get_vector_data(i);
        let centroids_j = self.encoded_vectors.get_vector_data(j);

        let mul = usize::from(self.encoded_vectors.is_cold()); // Reads from RAM don't count as IO.
        HwMetric::VectorIoRead.bump((self.metadata.vector_division.len() * 2) * mul);

        HwMetric::Cpu.bump(
            centroids_i.as_ref().len()
        // Chunk size
            * self
                .metadata
                .vector_division
                .first()
                .map(|i| i.len())
                .unwrap_or(1),
        );

        let distance: f32 = centroids_i
            .iter()
            .zip(centroids_j.as_ref())
            .enumerate()
            .map(|(range_index, (&c_i, &c_j))| {
                let range = &self.metadata.vector_division[range_index];
                // get centroid positions and calculate distance as distance between centroids
                let data_i = &self.metadata.centroids[c_i as usize][range.clone()];
                let data_j = &self.metadata.centroids[c_j as usize][range.clone()];
                self.metadata
                    .vector_parameters
                    .distance_type
                    .distance(data_i, data_j)
            })
            .sum();
        if self.metadata.vector_parameters.invert {
            -distance
        } else {
            distance
        }
    }

    fn quantized_vector_size(&self) -> usize {
        self.metadata.vector_division.len()
    }

    fn encode_internal_vector(&self, _id: PointOffsetType) -> Option<EncodedQueryPQ> {
        // We cannot create query in PQ from quantized vector without LUT accuracy loss
        None
    }

    fn vectors_count(&self) -> usize {
        // `vector_division` size is equal to quantized vector size because each chunk is replaced by one `u8` centroid index.
        self.encoded_vectors.vectors_count()
    }

    fn files(&self) -> Vec<PathBuf> {
        let mut files = self.encoded_vectors.files();
        if let Some(meta_path) = &self.metadata_path {
            files.push(meta_path.clone());
        }
        files
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        let mut files = self.encoded_vectors.immutable_files();
        if let Some(meta_path) = &self.metadata_path {
            files.push(meta_path.clone());
        }
        files
    }

    fn heap_size_bytes(&self) -> usize {
        let storage_heap = self.encoded_vectors.heap_size_bytes();
        // PQ centroids: Vec<Vec<f32>> — outer Vec holds inner Vec structs,
        // each inner Vec holds centroid floats
        let centroids_heap: usize = self.metadata.centroids.capacity()
            * std::mem::size_of::<Vec<f32>>()
            + self
                .metadata
                .centroids
                .iter()
                .map(|c| c.capacity() * std::mem::size_of::<f32>())
                .sum::<usize>();
        let vector_division_heap =
            self.metadata.vector_division.capacity() * std::mem::size_of::<Range<usize>>();
        storage_heap + centroids_heap + vector_division_heap
    }

    type SupportsBytes = True;
    fn score_bytes(&self, _: Self::SupportsBytes, query: &Self::EncodedQuery, bytes: &[u8]) -> f32 {
        HwMetric::Cpu.bump(self.metadata.vector_division.len());

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.1") {
            return unsafe { self.score_point_sse(query, bytes) };
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            return unsafe { self.score_point_neon(query, bytes) };
        }

        self.score_point_simple(query, bytes)
    }
}

pub fn get_quantized_vector_size(vector_parameters: &VectorParameters, chunk_size: usize) -> usize {
    (0..vector_parameters.dim).step_by(chunk_size).count()
}

/// The vectors at `selected` (ascending indexes into `data`), concatenated.
fn gather_sample<'a>(
    data: impl Iterator<Item = impl AsRef<[f32]> + 'a>,
    selected: &[usize],
    dim: usize,
) -> Vec<f32> {
    let mut sample = Vec::with_capacity(selected.len() * dim);
    let mut selected = selected.iter().peekable();
    if selected.peek().is_none() {
        return sample;
    }
    for (vector_index, vector_data) in data.enumerate() {
        if selected.next_if_eq(&&vector_index).is_some() {
            sample.extend_from_slice(vector_data.as_ref());
            if selected.peek().is_none() {
                break;
            }
        }
    }
    sample
}

/// Replace NaN and infinities by 0. K-means would carry them into the centroids, which are
/// stored as JSON, which cannot hold such values.
fn zero_non_finite(values: &mut [f32]) {
    for value in values {
        if !value.is_finite() {
            *value = 0.0;
        }
    }
}

/// One chunk's components of every vector in `sample`, concatenated.
fn chunk_subset(sample: &[f32], dim: usize, range: Range<usize>) -> Vec<f32> {
    let mut subset = Vec::with_capacity(sample.len() / dim * range.len());
    for vector in sample.chunks_exact(dim) {
        subset.extend_from_slice(&vector[range.clone()]);
    }
    subset
}

#[cfg(test)]
mod sample_tests {
    use std::cell::Cell;

    use super::*;

    /// The subsets are what the per-chunk walk produced: the sampled vectors'
    /// components for that chunk, in sample order.
    #[test]
    fn test_chunk_subsets_match_the_per_chunk_walk() {
        let dim = 12;
        let data: Vec<Vec<f32>> = (0..50)
            .map(|i| (0..dim).map(|j| (i * dim + j) as f32).collect())
            .collect();
        let selected = [1, 4, 5, 17, 49];
        let sample = gather_sample(data.iter(), &selected, dim);
        for range in [0..4, 4..8, 8..12, 3..7] {
            let want: Vec<f32> = selected
                .iter()
                .flat_map(|&i| data[i][range.clone()].iter().copied())
                .collect();
            assert_eq!(chunk_subset(&sample, dim, range.clone()), want, "{range:?}");
        }
    }

    /// `data` is walked once, and no further than the last sampled vector.
    #[test]
    fn test_gather_sample_reads_data_once() {
        let reads = Cell::new(0);
        let data: Vec<Vec<f32>> = (0..100).map(|i| vec![i as f32; 4]).collect();
        let counted = data.iter().inspect(|_| reads.set(reads.get() + 1));
        let sample = gather_sample(counted, &[3, 40, 60], 4);
        assert_eq!(sample.len(), 12);
        assert_eq!(reads.get(), 61);
    }
}
