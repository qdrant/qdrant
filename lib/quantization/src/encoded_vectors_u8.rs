use std::alloc::Layout;
use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use common::ambient::hw::HwMetric;
use common::fs::atomic_save_json;
use common::typelevel::True;
use common::types::PointOffsetType;
use common::universal_io::{UioResult, UniversalReadFs, read_json_via};
use fs_err as fs;
use pairwise::{Aux, Combine, MatrixOperands};
use serde::{Deserialize, Serialize};

use crate::EncodingError;
use crate::encoded_storage::{EncodedStorage, EncodedStorageBuilder, validate_storage_vector_size};
use crate::encoded_vectors::{
    DistanceType, EncodedVectors, VectorParameters, calibration_vectors, validate_vector_parameters,
};
use crate::quantile::{find_min_max_from_iter, find_quantile_interval};
use crate::symmetric_vectors::{DuplicateKey, SymmetricVectors};

pub const ALIGNMENT: usize = 16;
// Each encoded vector stores an additional f32 at the beginning. Define it's size here.
const ADDITIONAL_CONSTANT_SIZE: usize = std::mem::size_of::<f32>();

/// Largest `alpha` for which the score multiplier, up to `2 * alpha * alpha`, is finite in f32.
const MAX_ALPHA: f32 = 1e19;

#[derive(Clone, PartialEq, Debug)]
pub enum ScalarQuantizationMethod {
    Int8,
    // Future methods can be added here
}

pub struct EncodedVectorsU8<TStorage: EncodedStorage> {
    encoded_vectors: TStorage,
    metadata: Metadata,
    metadata_path: Option<PathBuf>,
}

pub struct EncodedQueryU8 {
    offset: f32,
    encoded_query: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Metadata {
    Int8(MetadataInt8),
}

impl Metadata {
    pub fn vector_parameters(&self) -> &VectorParameters {
        match self {
            Metadata::Int8(meta) => &meta.vector_parameters,
        }
    }

    pub fn actual_dim(&self) -> usize {
        match self {
            Metadata::Int8(meta) => meta.actual_dim,
        }
    }

    pub fn postprocess_score(&self, score: f32, query_offset: f32, vector_offset: f32) -> f32 {
        match self {
            Metadata::Int8(metadata) => {
                metadata.postprocess_score(score, query_offset, vector_offset)
            }
        }
    }

    pub fn postprocess_internal_score(
        &self,
        score: f32,
        query_offset: f32,
        vector_offset: f32,
    ) -> f32 {
        match self {
            Metadata::Int8(metadata) => {
                metadata.postprocess_internal_score(score, query_offset, vector_offset)
            }
        }
    }
}

/// Encoder parameters of int8 scalar quantization: with the vector parameters, everything
/// needed to score its codes. See [`EncodedVectorsU8::from_parameters`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScalarParameters {
    pub actual_dim: usize,
    pub alpha: f32,
    pub offset: f32,
    pub multiplier: f32,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
struct MetadataInt8 {
    actual_dim: usize,
    alpha: f32,
    offset: f32,
    multiplier: f32,
    vector_parameters: VectorParameters,
}

impl MetadataInt8 {
    #[inline]
    pub fn encode_value(&self, value: f32) -> u8 {
        let i = (value - self.offset) / self.alpha;
        i.clamp(0.0, 127.0).round() as u8
    }

    #[inline]
    fn postprocess_score(&self, score: f32, query_offset: f32, vector_offset: f32) -> f32 {
        self.multiplier * score + query_offset + vector_offset
    }

    #[inline]
    fn postprocess_internal_score(
        &self,
        score: f32,
        vector_1_offset: f32,
        vector_2_offset: f32,
    ) -> f32 {
        let query_offset = vector_1_offset - self.get_shift();
        self.postprocess_score(score, query_offset, vector_2_offset)
    }

    #[inline]
    fn get_shift(&self) -> f32 {
        // Dotprod after shifting produces a number which is not related to vector and query
        // (x - a)(y - a) = xy - ax - ay + a^2
        // this a^2 is returned here
        let shift = match self.vector_parameters.distance_type {
            DistanceType::Dot | DistanceType::Cosine => {
                self.actual_dim as f32 * self.offset * self.offset
            }
            // L2 is computed from squared code differences. The common quantizer offset cancels
            // before squaring, so adding an absolute offset^2 shift would make scores depend on
            // translating all vectors and the query by the same constant.
            DistanceType::L1 | DistanceType::L2 => 0.0,
        };
        if self.vector_parameters.invert {
            -shift
        } else {
            shift
        }
    }
}

impl<TStorage: EncodedStorage> EncodedVectorsU8<TStorage> {
    pub fn storage(&self) -> &TStorage {
        &self.encoded_vectors
    }

    /// Encode vector data using scalar quantization.
    ///
    /// Every vector of `orig_data` is encoded, but the value range (min/max or quantile) is
    /// fitted only on the vectors whose flag in `keep` is set. `keep` holds one flag per vector;
    /// clear the flags of vectors that are not real (e.g. the placeholders of deleted vectors).
    /// If no flag is set while `orig_data` is not empty, no vector is real, so no score matters,
    /// and a zero range is used.
    #[allow(clippy::too_many_arguments)]
    pub fn encode<'a>(
        orig_data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone,
        keep: impl Iterator<Item = bool> + Clone,
        mut storage_builder: impl EncodedStorageBuilder<Storage = TStorage>,
        vector_parameters: &VectorParameters,
        quantile: Option<f32>,
        method: ScalarQuantizationMethod,
        meta_path: Option<&Path>,
        stopped: &AtomicBool,
    ) -> Result<Self, EncodingError> {
        assert_eq!(method, ScalarQuantizationMethod::Int8);
        let actual_dim = get_actual_dim(vector_parameters);

        if orig_data.clone().next().is_none() {
            let metadata = Metadata::Int8(MetadataInt8 {
                actual_dim,
                alpha: 0.0,
                offset: 0.0,
                multiplier: 0.0,
                vector_parameters: *vector_parameters,
            });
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
            return Ok(EncodedVectorsU8 {
                encoded_vectors: storage_builder.build().map_err(|e| {
                    EncodingError::EncodingError(format!("Failed to build storage: {e}",))
                })?,
                metadata,
                metadata_path: meta_path.map(PathBuf::from),
            });
        }

        debug_assert!(validate_vector_parameters(orig_data.clone(), vector_parameters).is_ok());
        let (calibration_data, calibration_count) = calibration_vectors(orig_data.clone(), keep);
        let quantile_interval = match quantile {
            Some(quantile) => find_quantile_interval(
                calibration_data.clone(),
                vector_parameters.dim,
                calibration_count,
                quantile,
                stopped,
            )?,
            None => None,
        };
        let (alpha, offset) = match quantile_interval {
            Some((min, max)) => Self::alpha_offset_from_min_max(min, max),
            None if calibration_count == 0 => (0.0, 0.0),
            // Reads all vectors, so do it only if there is no quantile interval
            None => Self::find_alpha_offset_size_dim(calibration_data),
        };

        let multiplier = match vector_parameters.distance_type {
            // (alpha*x - offset) * (alpha*y - offset) = alpha^2*x*y - alpha*offset*x - alpha*offset*y + offset^2
            // multiplier is applied to xy term only, so we need to multiply score by alpha^2
            DistanceType::Dot | DistanceType::Cosine => alpha * alpha,
            // |(alpha*x - offset) - (alpha*y - offset)| = alpha*|x - y|
            // multiplier is applied to |x - y| term only, so we need to multiply score by alpha
            DistanceType::L1 => alpha,
            // ((alpha*x - offset) - (alpha*y - offset))^2 = alpha^2*(x - y)^2 = alpha^2*x^2 - 2*alpha^2*xy + alpha^2*y^2
            // multiplier is applied to (x - y)^2 term only, so we need to multiply score by -2*alpha^2
            DistanceType::L2 => -2.0 * alpha * alpha,
        };
        let multiplier = if vector_parameters.invert {
            -multiplier
        } else {
            multiplier
        };

        let metadata = MetadataInt8 {
            actual_dim,
            alpha,
            offset,
            multiplier,
            vector_parameters: *vector_parameters,
        };

        for vector in orig_data {
            if stopped.load(Ordering::Relaxed) {
                return Err(EncodingError::Stopped);
            }

            let mut encoded_vector = Vec::with_capacity(actual_dim + ADDITIONAL_CONSTANT_SIZE);
            encoded_vector.extend_from_slice(&f32::default().to_ne_bytes());
            for &value in vector.as_ref() {
                let encoded = metadata.encode_value(value);
                encoded_vector.push(encoded);
            }
            if !vector_parameters.dim.is_multiple_of(ALIGNMENT) {
                for _ in 0..(ALIGNMENT - vector_parameters.dim % ALIGNMENT) {
                    let placeholder = match vector_parameters.distance_type {
                        DistanceType::Dot | DistanceType::Cosine => 0.0,
                        DistanceType::L1 | DistanceType::L2 => offset,
                    };
                    let encoded = metadata.encode_value(placeholder);
                    encoded_vector.push(encoded);
                }
            }
            let vector_offset = match vector_parameters.distance_type {
                DistanceType::Dot | DistanceType::Cosine => {
                    let elements_sum = encoded_vector.iter().map(|&x| f32::from(x)).sum::<f32>();
                    elements_sum * alpha * offset
                }
                DistanceType::L1 => 0.0,
                DistanceType::L2 => {
                    let elements_sqr_sum = encoded_vector
                        .iter()
                        .map(|&x| f32::from(x) * f32::from(x))
                        .sum::<f32>();
                    elements_sqr_sum * alpha * alpha
                }
            };
            let vector_offset = if vector_parameters.invert {
                -vector_offset
            } else {
                vector_offset
            };
            // apply `a^2` shift
            let vector_offset = metadata.get_shift() + vector_offset;
            encoded_vector[0..ADDITIONAL_CONSTANT_SIZE]
                .copy_from_slice(&vector_offset.to_ne_bytes());
            storage_builder
                .push_vector_data(&encoded_vector)
                .map_err(|e| {
                    EncodingError::EncodingError(format!("Failed to push encoded vector: {e}",))
                })?;
        }

        let encoded_vectors = storage_builder
            .build()
            .map_err(|e| EncodingError::EncodingError(format!("Failed to build storage: {e}",)))?;

        let metadata = Metadata::Int8(metadata);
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

        Ok(EncodedVectorsU8 {
            encoded_vectors,
            metadata,
            metadata_path: meta_path.map(PathBuf::from),
        })
    }

    pub fn load<Fs: UniversalReadFs>(
        fs: &Fs,
        encoded_vectors: TStorage,
        meta_path: &Path,
    ) -> UioResult<Self> {
        let metadata: Metadata = read_json_via(fs, meta_path)?;
        match &metadata {
            Metadata::Int8(MetadataInt8 {
                actual_dim,
                alpha: _,
                offset: _,
                multiplier: _,
                vector_parameters,
            }) => validate_actual_dim(*actual_dim, vector_parameters)?,
        }
        let result = Self {
            encoded_vectors,
            metadata,
            metadata_path: Some(meta_path.to_path_buf()),
        };

        // Validate the storage's vector size against the metadata once here, so inconsistent
        // storage is rejected at load rather than failing on the first score. Scoring still
        // checks each record's length in `parse_vec_data`, as a storage can return a short one.
        validate_storage_vector_size(&result.encoded_vectors, result.quantized_vector_size())?;

        Ok(result)
    }

    /// The encoder parameters, to rebuild this storage elsewhere with
    /// [`Self::from_parameters`] from its codes.
    pub fn parameters(&self) -> ScalarParameters {
        match &self.metadata {
            Metadata::Int8(MetadataInt8 {
                actual_dim,
                alpha,
                offset,
                multiplier,
                vector_parameters: _,
            }) => ScalarParameters {
                actual_dim: *actual_dim,
                alpha: *alpha,
                offset: *offset,
                multiplier: *multiplier,
            },
        }
    }

    /// A storage of the codes in `encoded_vectors`, encoded with `parameters`. Not persisted:
    /// it has no metadata file.
    pub fn from_parameters(
        encoded_vectors: TStorage,
        vector_parameters: VectorParameters,
        parameters: ScalarParameters,
    ) -> std::io::Result<Self> {
        let ScalarParameters {
            actual_dim,
            alpha,
            offset,
            multiplier,
        } = parameters;
        validate_actual_dim(actual_dim, &vector_parameters)?;
        let result = Self {
            encoded_vectors,
            metadata: Metadata::Int8(MetadataInt8 {
                actual_dim,
                alpha,
                offset,
                multiplier,
                vector_parameters,
            }),
            metadata_path: None,
        };
        validate_storage_vector_size(&result.encoded_vectors, result.quantized_vector_size())?;
        Ok(result)
    }

    pub fn score_point_simple(&self, query: &EncodedQueryU8, bytes: &[u8]) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let (vector_offset, v_code) = Self::parse_vec_data(bytes, metadata.actual_dim);
                let q_ptr = query.encoded_query.as_ptr();
                let v_ptr = v_code.as_ptr();

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => {
                        impl_score_dot(q_ptr, v_ptr, metadata.actual_dim)
                    }
                    DistanceType::L1 => impl_score_l1(q_ptr, v_ptr, metadata.actual_dim),
                };

                self.metadata
                    .postprocess_score(score as f32, query.offset, vector_offset)
            }
        }
    }

    pub fn score_point_simple_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let query_data = self.encoded_vectors.get_vector_data(i);
                let vector_data = self.encoded_vectors.get_vector_data(j);
                let (query_offset, q_code) = Self::parse_vec_data(&query_data, metadata.actual_dim);
                let (vector_offset, v_code) =
                    Self::parse_vec_data(&vector_data, metadata.actual_dim);
                let (q_ptr, v_ptr) = (q_code.as_ptr(), v_code.as_ptr());
                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => {
                        impl_score_dot(q_ptr, v_ptr, metadata.actual_dim)
                    }
                    DistanceType::L1 => impl_score_l1(q_ptr, v_ptr, metadata.actual_dim),
                };
                self.metadata
                    .postprocess_internal_score(score as f32, query_offset, vector_offset)
            }
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    pub fn score_point_neon(&self, query: &EncodedQueryU8, bytes: &[u8]) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let (vector_offset, v_code) = Self::parse_vec_data(bytes, metadata.actual_dim);
                let q_ptr = query.encoded_query.as_ptr();
                let v_ptr = v_code.as_ptr();

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_neon(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_neon(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_score(score, query.offset, vector_offset)
            }
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    pub fn score_point_neon_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let query_data = self.encoded_vectors.get_vector_data(i);
                let vector_data = self.encoded_vectors.get_vector_data(j);
                let (query_offset, q_code) = Self::parse_vec_data(&query_data, metadata.actual_dim);
                let (vector_offset, v_code) =
                    Self::parse_vec_data(&vector_data, metadata.actual_dim);
                let (q_ptr, v_ptr) = (q_code.as_ptr(), v_code.as_ptr());

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_neon(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_neon(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_internal_score(score, query_offset, vector_offset)
            }
        }
    }

    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    pub fn score_point_sse(&self, query: &EncodedQueryU8, bytes: &[u8]) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let (vector_offset, v_code) = Self::parse_vec_data(bytes, metadata.actual_dim);
                let q_ptr = query.encoded_query.as_ptr();
                let v_ptr = v_code.as_ptr();

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_sse(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_sse(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_score(score, query.offset, vector_offset)
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    pub fn score_point_sse_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let query_data = self.encoded_vectors.get_vector_data(i);
                let vector_data = self.encoded_vectors.get_vector_data(j);
                let (query_offset, q_code) = Self::parse_vec_data(&query_data, metadata.actual_dim);
                let (vector_offset, v_code) =
                    Self::parse_vec_data(&vector_data, metadata.actual_dim);
                let (q_ptr, v_ptr) = (q_code.as_ptr(), v_code.as_ptr());

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_sse(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_sse(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_internal_score(score, query_offset, vector_offset)
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    pub fn score_point_avx(&self, query: &EncodedQueryU8, bytes: &[u8]) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let (vector_offset, v_code) = Self::parse_vec_data(bytes, metadata.actual_dim);
                let q_ptr = query.encoded_query.as_ptr();
                let v_ptr = v_code.as_ptr();

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_score(score, query.offset, vector_offset)
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    pub fn score_point_avx_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let query_data = self.encoded_vectors.get_vector_data(i);
                let vector_data = self.encoded_vectors.get_vector_data(j);
                let (query_offset, q_code) = Self::parse_vec_data(&query_data, metadata.actual_dim);
                let (vector_offset, v_code) =
                    Self::parse_vec_data(&vector_data, metadata.actual_dim);
                let (q_ptr, v_ptr) = (q_code.as_ptr(), v_code.as_ptr());

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_internal_score(score, query_offset, vector_offset)
            }
        }
    }

    /// Requires `avx512vnni` and `avx512bw`. L1 has no VNNI form and runs the AVX2 kernel.
    #[cfg(target_arch = "x86_64")]
    pub fn score_point_avx512_vnni(&self, query: &EncodedQueryU8, bytes: &[u8]) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let (vector_offset, v_code) = Self::parse_vec_data(bytes, metadata.actual_dim);
                let q_ptr = query.encoded_query.as_ptr();
                let v_ptr = v_code.as_ptr();

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_avx512_vnni(q_ptr, v_ptr, metadata.actual_dim)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_score(score, query.offset, vector_offset)
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    pub fn score_point_avx512_vnni_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let query_data = self.encoded_vectors.get_vector_data(i);
                let vector_data = self.encoded_vectors.get_vector_data(j);
                let (query_offset, q_code) = Self::parse_vec_data(&query_data, metadata.actual_dim);
                let (vector_offset, v_code) =
                    Self::parse_vec_data(&vector_data, metadata.actual_dim);
                let (q_ptr, v_ptr) = (q_code.as_ptr(), v_code.as_ptr());

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_avx512_vnni(q_ptr, v_ptr, metadata.actual_dim)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_internal_score(score, query_offset, vector_offset)
            }
        }
    }

    /// Requires `avxvnni` and `avx2`. L1 has no VNNI form and runs the AVX2 kernel.
    #[cfg(target_arch = "x86_64")]
    pub fn score_point_avx_vnni(&self, query: &EncodedQueryU8, bytes: &[u8]) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let (vector_offset, v_code) = Self::parse_vec_data(bytes, metadata.actual_dim);
                let q_ptr = query.encoded_query.as_ptr();
                let v_ptr = v_code.as_ptr();

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_avx_vnni(q_ptr, v_ptr, metadata.actual_dim)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_score(score, query.offset, vector_offset)
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    pub fn score_point_avx_vnni_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let query_data = self.encoded_vectors.get_vector_data(i);
                let vector_data = self.encoded_vectors.get_vector_data(j);
                let (query_offset, q_code) = Self::parse_vec_data(&query_data, metadata.actual_dim);
                let (vector_offset, v_code) =
                    Self::parse_vec_data(&vector_data, metadata.actual_dim);
                let (q_ptr, v_ptr) = (q_code.as_ptr(), v_code.as_ptr());

                let score = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => unsafe {
                        impl_score_dot_avx_vnni(q_ptr, v_ptr, metadata.actual_dim)
                    },
                    DistanceType::L1 => unsafe {
                        impl_score_l1_avx(q_ptr, v_ptr, metadata.actual_dim as u32)
                    },
                };
                self.metadata
                    .postprocess_internal_score(score, query_offset, vector_offset)
            }
        }
    }

    fn find_alpha_offset_size_dim<'a>(
        orig_data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone,
    ) -> (f32, f32) {
        let (min, max) = find_min_max_from_iter(orig_data);
        Self::alpha_offset_from_min_max(min, max)
    }

    fn alpha_offset_from_min_max(min: f32, max: f32) -> (f32, f32) {
        // No finite value, see `find_min_max_from_iter`
        if min > max {
            return (0.0, 0.0);
        }
        // Clamped, because the metadata is stored as JSON, which cannot hold an infinity: a
        // range that overflows f32, or a multiplier (up to `2 * alpha * alpha`) that would.
        let alpha = ((max - min) / 127.0).min(MAX_ALPHA);
        let offset = min;
        (alpha, offset)
    }

    /// Split encoded vector data into the offset constant and the quantized code of
    /// `actual_dim` bytes.
    ///
    /// The scoring kernels read `actual_dim` bytes through the code's raw pointer, so this
    /// checks the length on every call: a short record panics instead of being read out of
    /// bounds.
    ///
    /// The returned slice borrows `data`, so callers reading from raw pointers derived from it
    /// must keep the (possibly owned) buffer returned by
    /// [`EncodedStorage::get_vector_data`] alive for the whole read.
    ///
    /// # Panics
    ///
    /// Panics if `data` is shorter than `ADDITIONAL_CONSTANT_SIZE + actual_dim` bytes.
    #[inline]
    fn parse_vec_data(data: &[u8], actual_dim: usize) -> (f32, &[u8]) {
        let (offset, code) = data
            .split_first_chunk::<ADDITIONAL_CONSTANT_SIZE>()
            .expect("encoded vector holds the offset constant");
        (f32::from_ne_bytes(*offset), &code[..actual_dim])
    }

    /// The distance the scores are of.
    pub fn distance_type(&self) -> DistanceType {
        self.metadata.vector_parameters().distance_type
    }

    /// The stored offset of an encoded vector and its codes, padding included: what
    /// [`EncodedVectors::score_internal`] combines the dot product of two codes with.
    ///
    /// # Panics
    ///
    /// Panics if `data` is shorter than an encoded vector.
    pub fn offset_and_code<'d>(&self, data: &'d [u8]) -> (f32, &'d [u8]) {
        Self::parse_vec_data(data, self.metadata.actual_dim())
    }

    pub fn get_quantized_vector(&self, i: PointOffsetType) -> Cow<'_, [u8]> {
        self.encoded_vectors.get_vector_data(i)
    }

    pub fn layout(&self) -> Layout {
        Layout::from_size_align(self.quantized_vector_size(), align_of::<u8>()).unwrap()
    }

    pub fn get_quantized_vector_offset_and_code(&self, i: PointOffsetType) -> (f32, Cow<'_, [u8]>) {
        let data = self.encoded_vectors.get_vector_data(i);
        let dim = self.metadata.actual_dim();
        let (offset, _) = Self::parse_vec_data(&data, dim);
        // Return the code as a view into `data` itself, so an owned buffer stays alive.
        let code = match data {
            Cow::Borrowed(bytes) => {
                Cow::Borrowed(&bytes[ADDITIONAL_CONSTANT_SIZE..ADDITIONAL_CONSTANT_SIZE + dim])
            }
            Cow::Owned(mut bytes) => {
                bytes.drain(..ADDITIONAL_CONSTANT_SIZE);
                bytes.truncate(dim);
                Cow::Owned(bytes)
            }
        };
        (offset, code)
    }

    pub fn get_multiplier(&self) -> f32 {
        match &self.metadata {
            Metadata::Int8(meta) => meta.multiplier,
        }
    }

    pub fn get_shift(&self) -> f32 {
        match &self.metadata {
            Metadata::Int8(metadata) => metadata.get_shift(),
        }
    }

    fn encode_int8_query(metadata: &MetadataInt8, query: &[f32]) -> EncodedQueryU8 {
        let dim = query.len();
        // Scoring reads `actual_dim` elements of the encoded query, which only has as many as the
        // padded query. Check once per query rather than on every score.
        assert_eq!(
            dim, metadata.vector_parameters.dim,
            "query dimension does not match the scalar quantized vectors",
        );
        let mut query: Vec<_> = query.iter().map(|&v| metadata.encode_value(v)).collect();
        if !dim.is_multiple_of(ALIGNMENT) {
            for _ in 0..(ALIGNMENT - dim % ALIGNMENT) {
                let placeholder = match metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::Cosine => 0.0,
                    DistanceType::L1 | DistanceType::L2 => metadata.offset,
                };
                let encoded = metadata.encode_value(placeholder);
                query.push(encoded);
            }
        }
        let offset = match metadata.vector_parameters.distance_type {
            DistanceType::Dot | DistanceType::Cosine => {
                let query_elements_sum = query.iter().map(|&x| f32::from(x)).sum::<f32>();
                query_elements_sum * metadata.alpha * metadata.offset
            }
            DistanceType::L1 => 0.0,
            DistanceType::L2 => {
                let query_elements_sqr_sum = query
                    .iter()
                    .map(|&x| f32::from(x) * f32::from(x))
                    .sum::<f32>();
                query_elements_sqr_sum * metadata.alpha * metadata.alpha
            }
        };
        let offset = if metadata.vector_parameters.invert {
            -offset
        } else {
            offset
        };
        EncodedQueryU8 {
            offset,
            encoded_query: query,
        }
    }
}

/// Check that `actual_dim` is the padded dimension of `vector_parameters`.
///
/// Scoring reads `actual_dim` elements of both the stored vector and the encoded query, and the
/// query only holds the padded dimension. The metadata may come from a crafted snapshot.
fn validate_actual_dim(
    actual_dim: usize,
    vector_parameters: &VectorParameters,
) -> std::io::Result<()> {
    if actual_dim != get_actual_dim(vector_parameters) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "scalar quantization: actual dim {actual_dim} does not match dim {}",
                vector_parameters.dim,
            ),
        ));
    }
    Ok(())
}

pub fn get_actual_dim(vector_parameters: &VectorParameters) -> usize {
    vector_parameters.dim + (ALIGNMENT - vector_parameters.dim % ALIGNMENT) % ALIGNMENT
}

pub fn get_quantized_vector_size(vector_parameters: &VectorParameters) -> usize {
    let actual_dim = get_actual_dim(vector_parameters);
    actual_dim + ADDITIONAL_CONSTANT_SIZE
}

/// Each code `c` as `alpha · c + offset`, over the dimensions a vector stores, padding included.
/// Dot and Cosine score the dot product of two such vectors, L2 their squared distance, and L1
/// their distance.
impl<TStorage: EncodedStorage> SymmetricVectors for EncodedVectorsU8<TStorage> {
    fn symmetric_dim(&self) -> usize {
        self.metadata.actual_dim()
    }

    fn symmetric_vector<'a>(&'a self, data: &'a [u8]) -> impl Iterator<Item = f32> + 'a {
        let Metadata::Int8(metadata) = &self.metadata;
        let (alpha, offset) = (metadata.alpha, metadata.offset);
        let (_, code) = Self::parse_vec_data(data, metadata.actual_dim);
        code.iter().map(move |&c| alpha * f32::from(c) + offset)
    }

    fn duplicate_key<'c>(&self, code: &'c [u8]) -> DuplicateKey<'c> {
        DuplicateKey::Bytes(code)
    }
}

impl<TStorage: EncodedStorage> EncodedVectors for EncodedVectorsU8<TStorage> {
    type EncodedQuery = EncodedQueryU8;
    const INTERNAL_SCORER_MATCHES_PAIR_SCORE: bool = true;

    fn is_in_ram_or_mmap() -> bool {
        TStorage::is_in_ram_or_mmap()
    }

    fn is_cold(&self) -> bool {
        self.encoded_vectors.is_cold()
    }

    fn encode_query(&self, query: &[f32]) -> EncodedQueryU8 {
        match &self.metadata {
            Metadata::Int8(meta) => Self::encode_int8_query(meta, query),
        }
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

    fn score_internal(&self, i: PointOffsetType, j: PointOffsetType) -> f32 {
        HwMetric::Cpu.bump(self.metadata.vector_parameters().dim);

        HwMetric::VectorIoRead.bump(
            (self.metadata.vector_parameters().dim * 2)
                * usize::from(self.encoded_vectors.is_cold()),
        );

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx512vnni") && is_x86_feature_detected!("avx512bw") {
            return self.score_point_avx512_vnni_internal(i, j);
        }

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avxvnni") {
            return self.score_point_avx_vnni_internal(i, j);
        }

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return self.score_point_avx_internal(i, j);
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.1") {
            return self.score_point_sse_internal(i, j);
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            return self.score_point_neon_internal(i, j);
        }

        self.score_point_simple_internal(i, j)
    }

    fn quantized_vector_size(&self) -> usize {
        // Actual_dim rounds up vector_dimension to the next multiple of ALIGNMENT.
        // Also add scaling factor to the tally.
        match &self.metadata {
            Metadata::Int8(_) => self.metadata.actual_dim() + ADDITIONAL_CONSTANT_SIZE,
        }
    }

    fn encode_internal_vector(&self, id: PointOffsetType) -> Option<EncodedQueryU8> {
        match &self.metadata {
            Metadata::Int8(metadata) => {
                let data = self.encoded_vectors.get_vector_data(id);
                let (vector_offset, code) = Self::parse_vec_data(&data, metadata.actual_dim);
                // Remove shift from offset because encoded query should not have it, it's contained in vector data only.
                let query_offset = vector_offset - metadata.get_shift();
                Some(EncodedQueryU8 {
                    offset: query_offset,
                    encoded_query: code.to_vec(),
                })
            }
        }
    }

    fn vectors_count(&self) -> usize {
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
        let Self {
            encoded_vectors,
            metadata: _,
            metadata_path: _,
        } = self;

        encoded_vectors.heap_size_bytes()
    }

    type SupportsBytes = True;
    fn score_bytes(&self, _: Self::SupportsBytes, query: &Self::EncodedQuery, bytes: &[u8]) -> f32 {
        HwMetric::Cpu.bump(self.metadata.vector_parameters().dim);

        // Every `score_point_*` checks the length of `bytes` in `parse_vec_data`.

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx512vnni") && is_x86_feature_detected!("avx512bw") {
            return self.score_point_avx512_vnni(query, bytes);
        }

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avxvnni") {
            return self.score_point_avx_vnni(query, bytes);
        }

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return self.score_point_avx(query, bytes);
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.1") {
            return self.score_point_sse(query, bytes);
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            return self.score_point_neon(query, bytes);
        }

        self.score_point_simple(query, bytes)
    }
}

/// Scalar quantized vectors as matrix operands: the u8 codes, with the per-vector offset as
/// `aux`, combined by [`ScalarCombine`].
pub struct ScalarOperands<'a, TStorage: EncodedStorage> {
    vectors: &'a EncodedVectorsU8<TStorage>,
    combine: ScalarCombine,
}

/// Combines the codes' dot product and both offsets as `score_internal` does, through the same
/// `MetadataInt8::postprocess_internal_score`. Holds a copy of the metadata, so the shift it
/// computes per pair is loop-invariant for the kernels.
#[derive(Clone, Copy)]
pub struct ScalarCombine(MetadataInt8);

impl Combine for ScalarCombine {
    #[inline(always)]
    fn score(self, dot: f32, aux_a: &Aux, aux_b: &Aux) -> f32 {
        self.0.postprocess_internal_score(dot, aux_a[0], aux_b[0])
    }
}

impl<'a, TStorage: EncodedStorage> ScalarOperands<'a, TStorage> {
    /// `None` for L1, which has no matrix form.
    pub fn new(vectors: &'a EncodedVectorsU8<TStorage>) -> Option<Self> {
        let Metadata::Int8(meta) = &vectors.metadata;
        match meta.vector_parameters.distance_type {
            DistanceType::Dot | DistanceType::Cosine | DistanceType::L2 => Some(Self {
                vectors,
                combine: ScalarCombine(*meta),
            }),
            DistanceType::L1 => None,
        }
    }
}

impl<TStorage: EncodedStorage + Sync> MatrixOperands for ScalarOperands<'_, TStorage> {
    type Elem = u8;
    type Combine = ScalarCombine;
    type Error = std::io::Error;

    fn depth(&self) -> usize {
        self.vectors.metadata.actual_dim()
    }

    fn combine(&self) -> ScalarCombine {
        self.combine
    }

    fn param(&self) {}

    fn decode_batch(
        &self,
        ids: &[PointOffsetType],
        out: &mut [u8],
        aux: &mut [Aux],
    ) -> std::io::Result<()> {
        let depth = self.depth();
        self.vectors.encoded_vectors.for_each_batch(ids, |i, data| {
            let (offset, code) = EncodedVectorsU8::<TStorage>::parse_vec_data(&data, depth);
            out[i * depth..(i + 1) * depth].copy_from_slice(code);
            aux[i] = [offset, 0.0, 0.0];
        })
    }
}

/// 64 bytes per `vpdpbusd`, two accumulators, and a masked load for the last
/// 16 to 48 bytes.
///
/// Codes are clamped to `0..=127` at encoding, so `vpdpbusd`'s unsigned-by-signed
/// byte products are exact, and its non-saturating i32 accumulation gives the
/// same integer as `impl_score_dot`. `dim` is a multiple of `ALIGNMENT`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vnni")]
unsafe fn impl_score_dot_avx512_vnni(q_ptr: *const u8, v_ptr: *const u8, dim: usize) -> f32 {
    use std::arch::x86_64::*;
    unsafe {
        let mut acc0 = _mm512_setzero_si512();
        let mut acc1 = _mm512_setzero_si512();
        let mut i = 0;
        while i + 128 <= dim {
            acc0 = _mm512_dpbusd_epi32(
                acc0,
                _mm512_loadu_si512(v_ptr.add(i).cast()),
                _mm512_loadu_si512(q_ptr.add(i).cast()),
            );
            acc1 = _mm512_dpbusd_epi32(
                acc1,
                _mm512_loadu_si512(v_ptr.add(i + 64).cast()),
                _mm512_loadu_si512(q_ptr.add(i + 64).cast()),
            );
            i += 128;
        }
        if i + 64 <= dim {
            acc0 = _mm512_dpbusd_epi32(
                acc0,
                _mm512_loadu_si512(v_ptr.add(i).cast()),
                _mm512_loadu_si512(q_ptr.add(i).cast()),
            );
            i += 64;
        }
        if i < dim {
            let mask: __mmask64 = (1u64 << (dim - i)) - 1;
            acc1 = _mm512_dpbusd_epi32(
                acc1,
                _mm512_maskz_loadu_epi8(mask, v_ptr.add(i).cast()),
                _mm512_maskz_loadu_epi8(mask, q_ptr.add(i).cast()),
            );
        }
        _mm512_reduce_add_epi32(_mm512_add_epi32(acc0, acc1)) as f32
    }
}

/// The 256-bit form (`vpdpbusd` with a VEX encoding) for cores with AVX-VNNI
/// and no AVX-512: 32 bytes per instruction, two accumulators, and one
/// 128-bit step for the last 16 bytes.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,avxvnni")]
unsafe fn impl_score_dot_avx_vnni(q_ptr: *const u8, v_ptr: *const u8, dim: usize) -> f32 {
    use std::arch::x86_64::*;
    unsafe {
        let mut acc0 = _mm256_setzero_si256();
        let mut acc1 = _mm256_setzero_si256();
        let mut i = 0;
        while i + 64 <= dim {
            acc0 = _mm256_dpbusd_avx_epi32(
                acc0,
                _mm256_loadu_si256(v_ptr.add(i).cast()),
                _mm256_loadu_si256(q_ptr.add(i).cast()),
            );
            acc1 = _mm256_dpbusd_avx_epi32(
                acc1,
                _mm256_loadu_si256(v_ptr.add(i + 32).cast()),
                _mm256_loadu_si256(q_ptr.add(i + 32).cast()),
            );
            i += 64;
        }
        if i + 32 <= dim {
            acc0 = _mm256_dpbusd_avx_epi32(
                acc0,
                _mm256_loadu_si256(v_ptr.add(i).cast()),
                _mm256_loadu_si256(q_ptr.add(i).cast()),
            );
            i += 32;
        }
        let acc = _mm256_add_epi32(acc0, acc1);
        let mut sum = _mm_add_epi32(
            _mm256_castsi256_si128(acc),
            _mm256_extracti128_si256(acc, 1),
        );
        if i < dim {
            sum = _mm_dpbusd_avx_epi32(
                sum,
                _mm_loadu_si128(v_ptr.add(i).cast()),
                _mm_loadu_si128(q_ptr.add(i).cast()),
            );
        }
        sum = _mm_add_epi32(sum, _mm_shuffle_epi32(sum, 0b01_00_11_10));
        sum = _mm_add_epi32(sum, _mm_shuffle_epi32(sum, 0b10_11_00_01));
        _mm_cvtsi128_si32(sum) as f32
    }
}

fn impl_score_dot(q_ptr: *const u8, v_ptr: *const u8, actual_dim: usize) -> i32 {
    unsafe {
        let mut score = 0i32;
        for i in 0..actual_dim {
            score += i32::from(*q_ptr.add(i)) * i32::from(*v_ptr.add(i));
        }
        score
    }
}

fn impl_score_l1(q_ptr: *const u8, v_ptr: *const u8, actual_dim: usize) -> i32 {
    unsafe {
        let mut score = 0i32;
        for i in 0..actual_dim {
            score += i32::from(*q_ptr.add(i)).abs_diff(i32::from(*v_ptr.add(i))) as i32;
        }
        score
    }
}

#[cfg(target_arch = "x86_64")]
unsafe extern "C" {
    fn impl_score_dot_avx(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
    fn impl_score_l1_avx(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;

    fn impl_score_dot_sse(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
    fn impl_score_l1_sse(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
unsafe extern "C" {
    fn impl_score_dot_neon(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
    fn impl_score_l1_neon(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
}

#[cfg(all(test, target_arch = "x86_64"))]
mod vnni_tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    /// Every padded dimension up to 512 exercises each tail (16, 32, 48 bytes)
    /// after each main-loop length; 1536 and 2048 are the benchmark widths.
    fn dims() -> impl Iterator<Item = usize> {
        (ALIGNMENT..=512).step_by(ALIGNMENT).chain([1536, 2048])
    }

    fn check(kernel: unsafe fn(*const u8, *const u8, usize) -> f32) {
        let mut rng = StdRng::seed_from_u64(42);
        for dim in dims() {
            let q: Vec<u8> = (0..dim).map(|_| rng.random_range(0..=127)).collect();
            let v: Vec<u8> = (0..dim).map(|_| rng.random_range(0..=127)).collect();
            let want = impl_score_dot(q.as_ptr(), v.as_ptr(), dim) as f32;
            let got = unsafe { kernel(q.as_ptr(), v.as_ptr(), dim) };
            assert_eq!(got, want, "dim={dim}");
            // The largest products the encoding produces, for overflow.
            let max = vec![127u8; dim];
            let want = impl_score_dot(max.as_ptr(), max.as_ptr(), dim) as f32;
            let got = unsafe { kernel(max.as_ptr(), max.as_ptr(), dim) };
            assert_eq!(got, want, "dim={dim}, all 127");
        }
    }

    #[test]
    fn test_avx512_vnni_dot_matches_scalar() {
        if !(is_x86_feature_detected!("avx512vnni") && is_x86_feature_detected!("avx512bw")) {
            println!("avx512vnni test skipped");
            return;
        }
        check(impl_score_dot_avx512_vnni);
    }

    #[test]
    fn test_avx_vnni_dot_matches_scalar() {
        if !is_x86_feature_detected!("avxvnni") {
            println!("avxvnni test skipped");
            return;
        }
        check(impl_score_dot_avx_vnni);
    }
}

#[cfg(test)]
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
mod l1_tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    const SMALL_DIMS: &[usize] = &[0, 1, 15, 16, 17, 31, 32, 33, 48, 64];
    const LARGE_DIMS: &[usize] = &[
        512, 528, 1536, 4096, 4112, 4128, 8256, 8272, 8288, 16384, 32768, 65536,
    ];

    fn check(kernel: unsafe extern "C" fn(*const u8, *const u8, u32) -> f32) {
        let mut rng = StdRng::seed_from_u64(42);
        for &dim in SMALL_DIMS.iter().chain(LARGE_DIMS) {
            let dim_u32 = u32::try_from(dim).unwrap();
            let zeros = vec![0u8; dim];

            // Max encoded code difference (0..=127) and full u8 difference (0..=255),
            // in both operand orders.
            for max_val in [127u8, u8::MAX] {
                let high = vec![max_val; dim];
                let want = impl_score_l1(high.as_ptr(), zeros.as_ptr(), dim) as f32;
                let got_hv = unsafe { kernel(high.as_ptr(), zeros.as_ptr(), dim_u32) };
                assert_eq!(got_hv, want, "dim={dim}, max_val={max_val} (q > v)");

                let got_vh = unsafe { kernel(zeros.as_ptr(), high.as_ptr(), dim_u32) };
                assert_eq!(got_vh, want, "dim={dim}, max_val={max_val} (v > q)");
            }

            // Uniform random codes in 0..=127 with non-zero offsets to exercise unaligned loads.
            let q: Vec<u8> = (0..dim + 4).map(|_| rng.random_range(0..=127)).collect();
            let v: Vec<u8> = (0..dim + 4).map(|_| rng.random_range(0..=127)).collect();
            let (q_slice, v_slice) = (&q[1..][..dim], &v[4..][..dim]);
            let want = impl_score_l1(q_slice.as_ptr(), v_slice.as_ptr(), dim) as f32;
            let got = unsafe { kernel(q_slice.as_ptr(), v_slice.as_ptr(), dim_u32) };
            assert_eq!(got, want, "dim={dim}, random 0..=127");

            // Uniform random full u8 bytes in 0..=255.
            let q_u8: Vec<u8> = (0..dim).map(|_| rng.random::<u8>()).collect();
            let v_u8: Vec<u8> = (0..dim).map(|_| rng.random::<u8>()).collect();
            let want_u8 = impl_score_l1(q_u8.as_ptr(), v_u8.as_ptr(), dim) as f32;
            let got_u8 = unsafe { kernel(q_u8.as_ptr(), v_u8.as_ptr(), dim_u32) };
            assert_eq!(got_u8, want_u8, "dim={dim}, random 0..=255");
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_sse_l1_matches_scalar() {
        if !is_x86_feature_detected!("sse4.1") {
            println!("sse4.1 test skipped");
            return;
        }
        check(impl_score_l1_sse);
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_avx_l1_matches_scalar() {
        if !(is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma")) {
            println!("avx2 test skipped");
            return;
        }
        check(impl_score_l1_avx);
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    #[test]
    fn test_neon_l1_matches_scalar() {
        if !std::arch::is_aarch64_feature_detected!("neon") {
            println!("neon test skipped");
            return;
        }
        check(impl_score_l1_neon);
    }
}
