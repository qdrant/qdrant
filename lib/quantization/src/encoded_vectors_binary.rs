use std::alloc::Layout;
use std::any::TypeId;
use std::borrow::Cow;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use common::ambient::hw::HwMetric;
use common::fs::atomic_save_json;
use common::mmap::Flusher;
#[expect(deprecated, reason = "legacy code")]
use common::mmap::{transmute_from_u8_to_slice, transmute_to_u8_slice};
use common::typelevel::True;
use common::types::PointOffsetType;
use common::universal_io::{UioResult, UniversalReadFs, read_json_via};
use fs_err as fs;
use pairwise::{Aux, Bits, Combine, MatrixOperands};
use serde::{Deserialize, Serialize};
use strum::EnumIter;

use crate::encoded_storage::validate_storage_vector_size;
use crate::encoded_vectors::{calibration_vectors, validate_vector_parameters};
use crate::symmetric_vectors::{DuplicateKey, SymmetricVectors};
use crate::vector_stats::{VectorElementStats, VectorStats};
use crate::{
    DistanceType, EncodedStorage, EncodedStorageBuilder, EncodedStorageWrite, EncodedVectors,
    EncodedVectorsWrite, EncodingError, VectorParameters,
};

pub struct EncodedVectorsBin<TBitsStoreType: BitsStoreType, TStorage: EncodedStorage> {
    encoded_vectors: TStorage,
    metadata: Metadata,
    metadata_path: Option<PathBuf>,
    bits_store_type: PhantomData<TBitsStoreType>,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug, Serialize, Deserialize, Default, EnumIter)]
pub enum Encoding {
    #[default]
    OneBit,
    TwoBits,
    OneAndHalfBits,
}

impl Encoding {
    pub fn is_one(&self) -> bool {
        matches!(self, Encoding::OneBit)
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Debug, Serialize, Deserialize, Default, EnumIter)]
pub enum QueryEncoding {
    #[default]
    SameAsStorage,
    Scalar4bits,
    Scalar8bits,
}

impl QueryEncoding {
    pub fn is_same_as_storage(&self) -> bool {
        matches!(self, QueryEncoding::SameAsStorage)
    }
}

pub enum EncodedQueryBQ<TBitsStoreType: BitsStoreType> {
    Binary(EncodedBinVector<TBitsStoreType>),
    Scalar4bits(EncodedScalarVector<TBitsStoreType>),
    Scalar8bits(EncodedScalarVector<TBitsStoreType>),
}

pub struct EncodedBinVector<TBitsStoreType: BitsStoreType> {
    encoded_vector: Vec<TBitsStoreType>,
}

impl<TBitsStoreType: BitsStoreType> EncodedBinVector<TBitsStoreType> {
    pub fn as_bytes(&self) -> &[u8] {
        bytemuck::cast_slice(self.encoded_vector.as_slice())
    }

    fn encode(
        vector: &[f32],
        vector_stats: &Option<VectorStats>,
        encoding: Encoding,
    ) -> EncodedBinVector<TBitsStoreType> {
        let encoded_vector_size =
            get_quantized_vector_size_from_params::<TBitsStoreType>(vector.len(), encoding)
                / std::mem::size_of::<TBitsStoreType>();
        let mut encoded_vector = vec![Default::default(); encoded_vector_size];

        match encoding {
            Encoding::OneBit => Self::encode_one_bit_vector(vector, &mut encoded_vector),
            Encoding::TwoBits => {
                Self::encode_two_bits_vector(vector, &mut encoded_vector, vector_stats)
            }
            Encoding::OneAndHalfBits => {
                Self::encode_one_and_half_bits_vector(vector, &mut encoded_vector, vector_stats)
            }
        }

        EncodedBinVector { encoded_vector }
    }

    /// ORs `bit` into bit `index` of `encoded_vector`, without branching on it: the bits of a
    /// vector are close to random, so a branch would be mispredicted on about every other one.
    /// A `false` bit never clears a set one, so the buffer must start zeroed. The 1.5-bit
    /// encoding relies on the OR to merge two values into one shared bit.
    #[inline(always)]
    fn set_bit(encoded_vector: &mut [TBitsStoreType], index: usize, bit: bool) {
        let bits_count = u8::BITS as usize * std::mem::size_of::<TBitsStoreType>();
        encoded_vector[index / bits_count] |= TBitsStoreType::from(bit) << (index % bits_count);
    }

    fn encode_one_bit_vector(vector: &[f32], encoded_vector: &mut [TBitsStoreType]) {
        if TypeId::of::<TBitsStoreType>() == TypeId::of::<u128>() {
            encode_simd::encode_one_bit_u128(vector, bytemuck::cast_slice_mut(encoded_vector));
            return;
        }
        if TypeId::of::<TBitsStoreType>() == TypeId::of::<u8>() {
            encode_simd::encode_one_bit_u8(vector, bytemuck::cast_slice_mut(encoded_vector));
            return;
        }
        let bits_count = u8::BITS as usize * std::mem::size_of::<TBitsStoreType>();
        for (dst, chunk) in encoded_vector.iter_mut().zip(vector.chunks(bits_count)) {
            let mut word = TBitsStoreType::default();
            for (bit, &v) in chunk.iter().enumerate() {
                word |= TBitsStoreType::from(v > 0.0) << bit;
            }
            *dst = word;
        }
    }

    fn encode_two_bits_vector(
        vector: &[f32],
        encoded_vector: &mut [TBitsStoreType],
        vector_stats: &Option<VectorStats>,
    ) {
        for i in 0..vector.len() {
            let value = vector[i];
            let stats = vector_stats.as_ref().map(|stats| &stats.elements_stats[i]);
            let (b1, b2) = Self::encode_two_bits_value(value, stats);
            Self::set_bit(encoded_vector, i, b1);
            Self::set_bit(encoded_vector, vector.len() + i, b2);
        }
    }

    fn encode_one_and_half_bits_vector(
        vector: &[f32],
        encoded_vector: &mut [TBitsStoreType],
        vector_stats: &Option<VectorStats>,
    ) {
        // One and half bit encoding is a 2bit quantization but first bit,
        // which describes that value is less that sigma,
        // is united with the bit from the next value using OR operand.
        // Scoring for 1.5bit quantization is the same as for 2bit and 1bit quantization.
        //
        // Example 1:
        // `Value1` has `[1,0]` 2bits encoding, value `Value2` has `[1,1]` 2bits encoding.
        // The resulting 1.5bit encoding will be `[value1[0], value2[0], value1[1] | value2[1]] = [1, 1, 1]`.
        //
        // Example 2:
        // `Value1` has `[0,0]` 2bits encoding, value `Value2` has `[1,0]` 2bits encoding.
        // The resulting 1.5bit encoding will be `[value1[0], value2[0], value1[1] | value2[1]] = [0, 1, 0]`.
        for i in 0..vector.len() {
            let value = vector[i];
            let stats = vector_stats.as_ref().map(|stats| &stats.elements_stats[i]);
            let (b1, b2) = Self::encode_two_bits_value(value, stats);
            Self::set_bit(encoded_vector, i, b1);
            Self::set_bit(encoded_vector, vector.len() + i / 2, b2);
        }
    }

    fn encode_two_bits_value(
        value: f32,
        element_stats: Option<&VectorElementStats>,
    ) -> (bool, bool) {
        // Two bit encoding is a regular BQ with "zero".
        // It uses 2 bits per value and encodes values in the following way:
        // 00 - if the value is in the range (-inf; -SIGMAS];
        // 10 - if the value is in the range (-SIGMAS; SIGMAS);
        // 11 - if the value is in the range [SIGMAS; +inf);
        // where sigma is the standard deviation of the value.
        //
        // Scoring for 2bit quantization is the same as for 1bit quantization.
        let Some(element_stats) = element_stats else {
            let positive = value > 0.0;
            return (positive, positive);
        };
        let VectorElementStats {
            min: _,
            max: _,
            mean,
            stddev,
        } = element_stats;

        let sd = *stddev;

        if sd < f32::EPSILON {
            // If standard deviation is zero,
            // we cannot calculate z-score count so use regular BQ with zero-comparison.
            return (value > 0.0, false);
        }

        // Calculate z-score for the value
        let v_z = (value - mean) / sd;

        // Define sigmas count which describes a zero range for 2bit encoding.
        const SIGMAS: f32 = 2.0 / 3.0;

        // Compared without branching, as the bits are close to random:
        // (false, false) - (-inf; -SIGMAS]
        // (true, false)  - (-SIGMAS; SIGMAS)
        // (true, true)   - [SIGMAS; +inf)
        // A NaN z-score falls into the top range, as it always did.
        let nan = v_z.is_nan();
        (v_z > -SIGMAS || nan, v_z >= SIGMAS || nan)
    }
}

/// Transposed Scalar Encoded Vector
///
/// This data structure represents a scalar-encoded vector optimized for efficient scoring
/// against Binary Quantized (BQ) vectors through bit-level transposition.
///
/// STANDARD ENCODING:
/// A regular scalar vector [float_1, float_2, ..., float_n] is quantized to
/// [scalar_1, scalar_2, ..., scalar_n], where each scalar_i is a u8 value.
///
/// PERFORMANCE ISSUE:
/// Standard encoding is inefficient for scoring because it requires extracting
/// individual bits from each BQ vector in the dataset to perform XOR operations
/// with the scalar vector.
///
/// TRANSPOSITION OPTIMIZATION:
/// To improve scoring efficiency, we reorganize the data using bit-level transposition:
///
/// 1. Take the encoded scalar vector [scalar_1, scalar_2, ..., scalar_n]
/// 2. Divide into batches of size sizeof::<TBitsStoreType>() = N:
///    [[scalar_1, scalar_2, ..., scalar_N], [scalar_N+1, ...], ...]
/// 3. Transpose bit positions within each batch:
///    - Store all first bits: [scalar_1[0], scalar_2[0], ..., scalar_N[0]]
///    - Store all second bits: [scalar_1[1], scalar_2[1], ..., scalar_N[1]]
///    - Continue for all bit positions...
///
/// SCORING ADVANTAGE:
/// This layout enables efficient batch operations:
/// - Extract a single TBitsStoreType value from the BQ vector
/// - Perform N parallel operations with corresponding scalar bits
/// - Use shift operations to compute the final score:
///   (scalar_1[0] ^ bq_vector[0] + ) << 0 +
///   (scalar_1[0] ^ bq_vector[0] + ) << 1 +
///   (scalar_1[0] ^ bq_vector[0] + ) << 2 ...
///
/// This eliminates the need to extract individual bits from BQ vectors during scoring.
/// This idea was taken from http://arxiv.org/pdf/2405.12497, see Figure 2.
pub struct EncodedScalarVector<TBitsStoreType: BitsStoreType> {
    pub encoded_vector: Vec<TBitsStoreType>,
}

/// Encoder parameters of binary quantization: with the vector parameters, everything needed
/// to score its codes. See [`EncodedVectorsBin::from_parameters`].
#[derive(Debug, Clone, PartialEq)]
pub struct BinaryParameters {
    pub encoding: Encoding,
    pub query_encoding: QueryEncoding,
    pub vector_stats: Option<VectorStats>,
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    vector_parameters: VectorParameters,
    #[serde(default)]
    #[serde(skip_serializing_if = "Encoding::is_one")]
    encoding: Encoding,
    #[serde(default)]
    #[serde(skip_serializing_if = "QueryEncoding::is_same_as_storage")]
    query_encoding: QueryEncoding,

    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    vector_stats: Option<VectorStats>,
}

/// Encodes vectors the way the storage whose metadata is persisted at a given path
/// does, for a writer that stores the encoded rows itself.
pub struct EncoderBin<TBitsStoreType: BitsStoreType> {
    metadata: Metadata,
    bits_store_type: PhantomData<TBitsStoreType>,
}

impl<TBitsStoreType: BitsStoreType> EncoderBin<TBitsStoreType> {
    pub fn load<Fs: UniversalReadFs>(fs: &Fs, meta_path: &Path) -> UioResult<Self> {
        Ok(Self {
            metadata: read_json_via(fs, meta_path)?,
            bits_store_type: PhantomData,
        })
    }

    pub fn encode(&self, vector: &[f32]) -> EncodedBinVector<TBitsStoreType> {
        EncodedBinVector::<TBitsStoreType>::encode(
            vector,
            &self.metadata.vector_stats,
            self.metadata.encoding,
        )
    }
}

pub trait BitsStoreType:
    Default
    + Copy
    + Clone
    + core::ops::BitOrAssign
    + std::ops::Shl<usize, Output = Self>
    + std::ops::Shr<usize, Output = Self>
    + std::ops::BitAnd<Output = Self>
    + num_traits::identities::One
    + From<bool>
    + num_traits::cast::FromPrimitive
    + num_traits::cast::ToPrimitive
    + bytemuck::Pod
    + std::fmt::Debug
{
    /// Xor vectors and return the number of bits set to 1
    ///
    /// Assume that `v1` and `v2` are aligned to `BITS_STORE_TYPE_SIZE` with both with zeros
    /// So it does not affect the resulting number of bits set to 1
    fn xor_popcnt(v1: &[Self], v2: &[Self]) -> usize;

    /// Calculate score between BQ encoded vector and `EncodedScalarVector<Self>` query.
    ///
    /// It calculates sum of XOR popcount between each bit of the `vector` and the corresponding scalar value in the `query`.
    /// XOR between scalar and bit is a XOR for each bit of the scalar value.
    /// See `EncodedScalarVector` docs for more details about the transposition optimization to avoid extracting bits from BQ vectors.
    fn xor_popcnt_scalar(vector: &[Self], query: &[Self], query_bits_count: usize) -> usize;

    /// Estimates how many `StorageType` elements are needed to store `size` bits
    fn get_storage_size(size: usize) -> usize;
}

impl BitsStoreType for u8 {
    fn xor_popcnt(v1: &[Self], v2: &[Self]) -> usize {
        debug_assert!(v1.len() == v2.len());

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.2") {
            unsafe {
                if v1.len() > 16 {
                    return impl_xor_popcnt_sse_uint128(
                        v1.as_ptr(),
                        v2.as_ptr(),
                        (v1.len() as u32) / 16,
                    ) as usize;
                } else if v1.len() > 8 {
                    return impl_xor_popcnt_sse_uint64(
                        v1.as_ptr(),
                        v2.as_ptr(),
                        (v1.len() as u32) / 8,
                    ) as usize;
                } else if v1.len() > 4 {
                    return impl_xor_popcnt_sse_uint32(
                        v1.as_ptr(),
                        v2.as_ptr(),
                        (v1.len() as u32) / 4,
                    ) as usize;
                }
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            unsafe {
                if v1.len() > 16 {
                    return impl_xor_popcnt_neon_uint128(
                        v1.as_ptr(),
                        v2.as_ptr(),
                        (v1.len() as u32) / 16,
                    ) as usize;
                } else if v1.len() > 8 {
                    return impl_xor_popcnt_neon_uint64(
                        v1.as_ptr(),
                        v2.as_ptr(),
                        (v1.len() as u32) / 8,
                    ) as usize;
                }
            }
        }

        let mut result = 0;
        for (&b1, &b2) in v1.iter().zip(v2.iter()) {
            result += (b1 ^ b2).count_ones() as usize;
        }
        result
    }

    fn xor_popcnt_scalar(vector: &[Self], query: &[Self], query_bits_count: usize) -> usize {
        debug_assert!(query.len() >= vector.len() * query_bits_count);

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            if query_bits_count == 8 {
                unsafe {
                    return impl_xor_popcnt_scalar8_neon_u8(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            } else if query_bits_count == 4 {
                unsafe {
                    return impl_xor_popcnt_scalar4_neon_u8(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.2") {
            if query_bits_count == 8 {
                unsafe {
                    return impl_xor_popcnt_scalar8_sse_u8(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            } else if query_bits_count == 4 {
                unsafe {
                    return impl_xor_popcnt_scalar4_sse_u8(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            }
        }

        let mut result = 0;
        for (&b1, b2_chunk) in vector.iter().zip(query.chunks_exact(query_bits_count)) {
            for (i, &b2) in b2_chunk.iter().enumerate() {
                result += (b1 ^ b2).count_ones() << i;
            }
        }
        result as usize
    }

    fn get_storage_size(size: usize) -> usize {
        let bytes_count = if size > 128 {
            std::mem::size_of::<u128>()
        } else if size > 64 {
            std::mem::size_of::<u64>()
        } else if size > 32 {
            std::mem::size_of::<u32>()
        } else {
            std::mem::size_of::<u8>()
        };

        let bits_count = u8::BITS as usize * bytes_count;
        let mut result = size / bits_count;
        if !size.is_multiple_of(bits_count) {
            result += 1;
        }
        result * bytes_count
    }
}

impl BitsStoreType for u128 {
    fn xor_popcnt(v1: &[Self], v2: &[Self]) -> usize {
        debug_assert!(v1.len() == v2.len());

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx512vl")
            && is_x86_feature_detected!("avx512vpopcntdq")
            && is_x86_feature_detected!("avx2")
            && is_x86_feature_detected!("avx")
            && is_x86_feature_detected!("sse4.1")
            && is_x86_feature_detected!("sse2")
        {
            unsafe {
                return impl_xor_popcnt_avx512_uint128(
                    v1.as_ptr().cast::<u8>(),
                    v2.as_ptr().cast::<u8>(),
                    v1.len() as u32,
                ) as usize;
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.2") {
            unsafe {
                return impl_xor_popcnt_sse_uint128(
                    v1.as_ptr().cast::<u8>(),
                    v2.as_ptr().cast::<u8>(),
                    v1.len() as u32,
                ) as usize;
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            unsafe {
                return impl_xor_popcnt_neon_uint128(
                    v1.as_ptr().cast::<u8>(),
                    v2.as_ptr().cast::<u8>(),
                    v1.len() as u32,
                ) as usize;
            }
        }

        let mut result = 0;
        for (&b1, &b2) in v1.iter().zip(v2.iter()) {
            result += (b1 ^ b2).count_ones() as usize;
        }
        result
    }

    fn xor_popcnt_scalar(vector: &[Self], query: &[Self], query_bits_count: usize) -> usize {
        debug_assert!(query.len() >= vector.len() * query_bits_count);

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        if std::arch::is_aarch64_feature_detected!("neon") {
            if query_bits_count == 8 {
                unsafe {
                    return impl_xor_popcnt_scalar8_neon_uint128(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            } else if query_bits_count == 4 {
                unsafe {
                    return impl_xor_popcnt_scalar4_neon_uint128(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            }
        }

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("sse4.2") {
            if query_bits_count == 8 {
                unsafe {
                    return impl_xor_popcnt_scalar8_avx_uint128(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            } else if query_bits_count == 4 {
                unsafe {
                    return impl_xor_popcnt_scalar4_avx_uint128(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        if is_x86_feature_detected!("sse4.2") {
            if query_bits_count == 8 {
                unsafe {
                    return impl_xor_popcnt_scalar8_sse_uint128(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            } else if query_bits_count == 4 {
                unsafe {
                    return impl_xor_popcnt_scalar4_sse_uint128(
                        query.as_ptr().cast::<u8>(),
                        vector.as_ptr().cast::<u8>(),
                        vector.len() as u32,
                    ) as usize;
                }
            }
        }

        let mut result = 0;
        for (&b1, b2_chunk) in vector.iter().zip(query.chunks_exact(query_bits_count)) {
            for (i, &b2) in b2_chunk.iter().enumerate() {
                result += (b1 ^ b2).count_ones() << i;
            }
        }
        result as usize
    }

    fn get_storage_size(size: usize) -> usize {
        let bits_count = u8::BITS as usize * std::mem::size_of::<Self>();
        let mut result = size / bits_count;
        if !size.is_multiple_of(bits_count) {
            result += 1;
        }
        result
    }
}

impl<TBitsStoreType: BitsStoreType, TStorage: EncodedStorage>
    EncodedVectorsBin<TBitsStoreType, TStorage>
{
    pub fn storage(&self) -> &TStorage {
        &self.encoded_vectors
    }

    pub fn storage_mut(&mut self) -> &mut TStorage {
        &mut self.encoded_vectors
    }

    /// Encode vector data using binary quantization.
    ///
    /// Every vector of `orig_data` is encoded, but the per-coordinate stats, if the encodings
    /// need them, are computed only on the vectors whose flag in `keep` is set. `keep` holds one
    /// flag per vector; clear the flags of vectors that are not real (e.g. the placeholders of
    /// deleted vectors).
    #[allow(clippy::too_many_arguments)]
    pub fn encode<'a>(
        orig_data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone,
        keep: impl Iterator<Item = bool> + Clone,
        mut storage_builder: impl EncodedStorageBuilder<Storage = TStorage>,
        vector_parameters: &VectorParameters,
        encoding: Encoding,
        query_encoding: QueryEncoding,
        meta_path: Option<&Path>,
        stopped: &AtomicBool,
    ) -> Result<Self, EncodingError> {
        debug_assert!(validate_vector_parameters(orig_data.clone(), vector_parameters).is_ok());

        let storage_encoding_needs_states = match encoding {
            Encoding::OneBit => false,
            // Requires stats for bit boundaries
            Encoding::TwoBits | Encoding::OneAndHalfBits => true,
        };

        let query_encoding_needs_stats = match query_encoding {
            QueryEncoding::SameAsStorage => storage_encoding_needs_states,
            QueryEncoding::Scalar4bits | QueryEncoding::Scalar8bits => true,
        };

        let vector_stats = if storage_encoding_needs_states || query_encoding_needs_stats {
            let (calibration_data, _) = calibration_vectors(orig_data.clone(), keep);
            Some(VectorStats::build(calibration_data, vector_parameters.dim))
        } else {
            None
        };

        for vector in orig_data {
            if stopped.load(Ordering::Relaxed) {
                return Err(EncodingError::Stopped);
            }

            let encoded_vector = EncodedBinVector::<TBitsStoreType>::encode(
                vector.as_ref(),
                &vector_stats,
                encoding,
            );
            let encoded_vector_slice = encoded_vector.encoded_vector.as_slice();
            // TODO Safety: bytemuck::Pod type, but is it enough for slice?
            #[expect(deprecated, reason = "legacy code")]
            let bytes = unsafe { transmute_to_u8_slice(encoded_vector_slice) };
            storage_builder.push_vector_data(bytes).map_err(|e| {
                EncodingError::EncodingError(format!("Failed to push encoded vector: {e}",))
            })?;
        }

        let encoded_vectors = storage_builder
            .build()
            .map_err(|e| EncodingError::EncodingError(format!("Failed to build storage: {e}",)))?;

        let metadata = Metadata {
            vector_parameters: *vector_parameters,
            encoding,
            query_encoding,
            vector_stats,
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

        Ok(Self {
            encoded_vectors,
            metadata,
            metadata_path: meta_path.map(PathBuf::from),
            bits_store_type: PhantomData,
        })
    }
}

impl<TBitsStoreType: BitsStoreType, TStorage: EncodedStorage>
    EncodedVectorsBin<TBitsStoreType, TStorage>
{
    pub fn load<Fs: UniversalReadFs>(
        fs: &Fs,
        encoded_vectors: TStorage,
        meta_path: &Path,
    ) -> UioResult<Self> {
        let metadata: Metadata = read_json_via(fs, meta_path)?;
        let result = Self {
            metadata,
            metadata_path: Some(meta_path.to_path_buf()),
            encoded_vectors,
            bits_store_type: PhantomData,
        };

        // Validate the storage's vector size against the metadata once here, so the size
        // invariant the scoring hot path relies on (it XORs the stored vector against an
        // equally-sized query) also holds in release builds without a per-score check.
        validate_storage_vector_size(&result.encoded_vectors, result.quantized_vector_size())?;

        Ok(result)
    }

    /// The encoder parameters, to rebuild this storage elsewhere with
    /// [`Self::from_parameters`] from its codes.
    pub fn parameters(&self) -> BinaryParameters {
        let Metadata {
            vector_parameters: _,
            encoding,
            query_encoding,
            vector_stats,
        } = &self.metadata;
        BinaryParameters {
            encoding: *encoding,
            query_encoding: *query_encoding,
            vector_stats: vector_stats.clone(),
        }
    }

    /// A storage of the codes in `encoded_vectors`, encoded with `parameters`. Not persisted:
    /// it has no metadata file.
    pub fn from_parameters(
        encoded_vectors: TStorage,
        vector_parameters: VectorParameters,
        parameters: BinaryParameters,
    ) -> std::io::Result<Self> {
        let BinaryParameters {
            encoding,
            query_encoding,
            vector_stats,
        } = parameters;
        if let Some(stats) = &vector_stats
            && stats.elements_stats.len() != vector_parameters.dim
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "binary quantization: {} element stats for dim {}",
                    stats.elements_stats.len(),
                    vector_parameters.dim,
                ),
            ));
        }
        let result = Self {
            metadata: Metadata {
                vector_parameters,
                encoding,
                query_encoding,
                vector_stats,
            },
            metadata_path: None,
            encoded_vectors,
            bits_store_type: PhantomData,
        };
        validate_storage_vector_size(&result.encoded_vectors, result.get_quantized_vector_size())?;
        Ok(result)
    }

    fn get_quantized_vector_size(&self) -> usize {
        get_quantized_vector_size_from_params::<TBitsStoreType>(
            self.metadata.vector_parameters.dim,
            self.metadata.encoding,
        )
    }

    fn encode_query_vector(
        query: &[f32],
        vector_stats: &Option<VectorStats>,
        encoding: Encoding,
        query_encoding: QueryEncoding,
    ) -> EncodedQueryBQ<TBitsStoreType> {
        match query_encoding {
            QueryEncoding::SameAsStorage => EncodedQueryBQ::Binary(EncodedBinVector::<
                TBitsStoreType,
            >::encode(
                query, vector_stats, encoding
            )),
            QueryEncoding::Scalar8bits => EncodedQueryBQ::Scalar8bits(
                Self::encode_scalar_query_vector(query, encoding, u8::BITS as usize),
            ),
            QueryEncoding::Scalar4bits => EncodedQueryBQ::Scalar4bits(
                Self::encode_scalar_query_vector(query, encoding, (u8::BITS / 2) as usize),
            ),
        }
    }

    fn encode_scalar_query_vector(
        query: &[f32],
        encoding: Encoding,
        bits_count: usize,
    ) -> EncodedScalarVector<TBitsStoreType> {
        match encoding {
            Encoding::OneBit => Self::_encode_scalar_query_vector(query, bits_count),
            Encoding::TwoBits => {
                // For two bits encoding we need to extend the query vector
                let mut extended_query = Vec::with_capacity(query.len() * 2);
                // Copy the original query vector twice: for first and second bits in 2bit BQ encoding
                extended_query.extend_from_slice(query);
                extended_query.extend_from_slice(query);
                Self::_encode_scalar_query_vector(&extended_query, bits_count)
            }
            Encoding::OneAndHalfBits => {
                // For one and half bits encoding we need to extend the query vector
                let mut extended_query = Vec::with_capacity(query.len() + query.len().div_ceil(2));
                extended_query.extend_from_slice(query);
                // For 1.5bit BQ use max of two consecutive values
                extended_query.extend(
                    query
                        .chunks(2)
                        .map(|v| if v.len() == 2 { v[0].max(v[1]) } else { v[0] }),
                );
                Self::_encode_scalar_query_vector(&extended_query, bits_count)
            }
        }
    }

    fn _encode_scalar_query_vector(
        query: &[f32],
        bits_count: usize,
    ) -> EncodedScalarVector<TBitsStoreType> {
        let encoded_query_size = TBitsStoreType::get_storage_size(query.len().max(1)) * bits_count;
        let mut encoded_query: Vec<TBitsStoreType> = vec![Default::default(); encoded_query_size];

        if query.is_empty() || bits_count == 0 {
            return EncodedScalarVector {
                encoded_vector: encoded_query,
            };
        }

        let max_abs_value = encode_simd::max_abs_f32(query);
        let (min, max) = (-max_abs_value, max_abs_value);

        let ranges = (1usize << bits_count) - 1;
        let delta = (max - min) / ranges as f32;

        // When `delta <= f32::EPSILON` the quantized value is 0; when `delta` is infinite
        // (overflow or infinite input), `shifted / inf` is ±0.0 or NaN, both producing 0.
        if !(delta > f32::EPSILON && delta.is_finite()) {
            return EncodedScalarVector {
                encoded_vector: encoded_query,
            };
        }

        if bits_count <= u8::BITS as usize {
            if TypeId::of::<TBitsStoreType>() == TypeId::of::<u128>() {
                encode_simd::encode_scalar_query_u128(
                    query,
                    bits_count,
                    min,
                    delta,
                    bytemuck::cast_slice_mut(&mut encoded_query),
                );
                return EncodedScalarVector {
                    encoded_vector: encoded_query,
                };
            }
            if TypeId::of::<TBitsStoreType>() == TypeId::of::<u8>() {
                encode_simd::encode_scalar_query_u8(
                    query,
                    bits_count,
                    min,
                    delta,
                    bytemuck::cast_slice_mut(&mut encoded_query),
                );
                return EncodedScalarVector {
                    encoded_vector: encoded_query,
                };
            }
        }

        let storage_bits_count = std::mem::size_of::<TBitsStoreType>() * u8::BITS as usize;
        for (chunk_index, chunk) in query.chunks(storage_bits_count).enumerate() {
            let dst = &mut encoded_query[bits_count * chunk_index..bits_count * (chunk_index + 1)];
            for (shift, &value) in chunk.iter().enumerate() {
                let shifted_value = value - min;
                let rounded_value = (shifted_value / delta).round() as usize;
                let quantized = rounded_value & ranges;
                let quantized = TBitsStoreType::from_usize(quantized).unwrap_or_default();
                for (b, slot) in dst.iter_mut().enumerate() {
                    let bit_value = ((quantized >> b) & TBitsStoreType::one()) << shift;
                    *slot |= bit_value;
                }
            }
        }

        EncodedScalarVector {
            encoded_vector: encoded_query,
        }
    }

    fn calculate_metric(
        &self,
        vector: &[TBitsStoreType],
        query: &[TBitsStoreType],
        query_bits_count: usize,
    ) -> f32 {
        let xor_product = if query_bits_count == 1 {
            TBitsStoreType::xor_popcnt(vector, query) as f32
        } else {
            let xor_product = TBitsStoreType::xor_popcnt_scalar(vector, query, query_bits_count);
            (xor_product as f32) / (((1 << query_bits_count) - 1) as f32)
        };

        xor_metric(&self.metadata.vector_parameters, xor_product)
    }

    pub fn get_quantized_vector(&self, i: PointOffsetType) -> Cow<'_, [u8]> {
        self.encoded_vectors.get_vector_data(i as _)
    }

    pub fn layout(&self) -> Layout {
        Layout::from_size_align(
            self.get_quantized_vector_size(),
            align_of::<TBitsStoreType>(),
        )
        .unwrap()
    }

    pub fn get_vector_parameters(&self) -> &VectorParameters {
        &self.metadata.vector_parameters
    }
}

/// Each stored bit as 1 if set and -1 if not, over the bits a vector stores. Two such vectors of
/// `n` bits have the dot product `n - 2 · differing bits` and the squared distance
/// `4 · differing bits`.
impl<TBitsStoreType: BitsStoreType, TStorage: EncodedStorage> SymmetricVectors
    for EncodedVectorsBin<TBitsStoreType, TStorage>
{
    fn symmetric_dim(&self) -> usize {
        stored_bits(self.metadata.vector_parameters.dim, self.metadata.encoding)
    }

    fn symmetric_vector<'a>(&'a self, code: &'a [u8]) -> impl Iterator<Item = f32> + 'a {
        let word_bits = u8::BITS as usize * size_of::<TBitsStoreType>();
        let one = TBitsStoreType::one();
        // Bit `i` is bit `i % word_bits` of word `i / word_bits`, as the encoders set it
        code.chunks_exact(size_of::<TBitsStoreType>())
            .flat_map(move |word| {
                let word: TBitsStoreType = bytemuck::pod_read_unaligned(word);
                (0..word_bits).map(move |bit| (word >> bit) & one)
            })
            .take(self.symmetric_dim())
            .map(|bit| if bit.to_u8() == Some(1) { 1.0 } else { -1.0 })
    }

    fn duplicate_key<'c>(&self, code: &'c [u8]) -> DuplicateKey<'c> {
        DuplicateKey::Bytes(code)
    }
}

/// Bits a vector of `dim` dimensions stores in `encoding`, without the padding of its last word.
fn stored_bits(dim: usize, encoding: Encoding) -> usize {
    match encoding {
        Encoding::OneBit => dim,
        Encoding::TwoBits => dim * 2,
        Encoding::OneAndHalfBits => (dim * 3).div_ceil(2), // ceil(dim * 1.5)
    }
}

pub fn get_quantized_vector_size_from_params<TBitsStoreType: BitsStoreType>(
    dim: usize,
    encoding: Encoding,
) -> usize {
    let extended_dim = stored_bits(dim, encoding);
    TBitsStoreType::get_storage_size(extended_dim.max(1)) * std::mem::size_of::<TBitsStoreType>()
}

impl<TBitsStoreType: BitsStoreType, TStorage: EncodedStorage> EncodedVectors
    for EncodedVectorsBin<TBitsStoreType, TStorage>
{
    type EncodedQuery = EncodedQueryBQ<TBitsStoreType>;

    fn is_in_ram_or_mmap() -> bool {
        TStorage::is_in_ram_or_mmap()
    }

    fn is_cold(&self) -> bool {
        self.encoded_vectors.is_cold()
    }

    fn encode_query(&self, query: &[f32]) -> EncodedQueryBQ<TBitsStoreType> {
        // Scoring reads the encoded query as far as a stored vector reaches, so the query must
        // have the dimension the vectors were encoded with. Check once per query rather than on
        // every score.
        assert_eq!(
            query.len(),
            self.metadata.vector_parameters.dim,
            "query dimension does not match the binary quantized vectors",
        );
        Self::encode_query_vector(
            query,
            &self.metadata.vector_stats,
            self.metadata.encoding,
            self.metadata.query_encoding,
        )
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
        let vector_data_1 = self.encoded_vectors.get_vector_data(i);
        let vector_data_2 = self.encoded_vectors.get_vector_data(j);

        let mul = usize::from(self.encoded_vectors.is_cold()); // Reads from RAM don't count as IO.
        HwMetric::VectorIoRead.bump((vector_data_1.len() + vector_data_2.len()) * mul);

        // TODO Safety
        #[expect(deprecated, reason = "legacy code")]
        let vector_data_usize_1 = unsafe { transmute_from_u8_to_slice(&vector_data_1) };
        // TODO Safety
        #[expect(deprecated, reason = "legacy code")]
        let vector_data_usize_2 = unsafe { transmute_from_u8_to_slice(&vector_data_2) };

        HwMetric::Cpu.bump(vector_data_usize_2.len());

        self.calculate_metric(vector_data_usize_1, vector_data_usize_2, 1)
    }

    fn quantized_vector_size(&self) -> usize {
        self.get_quantized_vector_size()
    }

    fn encode_internal_vector(
        &self,
        id: PointOffsetType,
    ) -> Option<EncodedQueryBQ<TBitsStoreType>> {
        #[expect(deprecated, reason = "legacy code")]
        Some(EncodedQueryBQ::Binary(EncodedBinVector {
            // TODO Safety
            encoded_vector: unsafe {
                transmute_from_u8_to_slice(&self.encoded_vectors.get_vector_data(id)).to_vec()
            },
        }))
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
        let storage_heap = self.encoded_vectors.heap_size_bytes();
        let vector_stats_heap = self
            .metadata
            .vector_stats
            .as_ref()
            .map(|vs| vs.elements_stats.capacity() * std::mem::size_of::<VectorElementStats>())
            .unwrap_or(0);
        storage_heap + vector_stats_heap
    }

    type SupportsBytes = True;

    fn score_bytes(&self, _: Self::SupportsBytes, query: &Self::EncodedQuery, bytes: &[u8]) -> f32 {
        // TODO Safety
        #[expect(deprecated, reason = "legacy code")]
        let vector_data_usize = unsafe { transmute_from_u8_to_slice(bytes) };

        HwMetric::Cpu.bump(bytes.len());

        match query {
            EncodedQueryBQ::Binary(encoded_vector) => {
                self.calculate_metric(vector_data_usize, &encoded_vector.encoded_vector, 1)
            }
            EncodedQueryBQ::Scalar8bits(encoded_vector) => self.calculate_metric(
                vector_data_usize,
                &encoded_vector.encoded_vector,
                u8::BITS as usize,
            ),
            EncodedQueryBQ::Scalar4bits(encoded_vector) => self.calculate_metric(
                vector_data_usize,
                &encoded_vector.encoded_vector,
                u8::BITS as usize / 2,
            ),
        }
    }
}

impl<TBitsStoreType: BitsStoreType, TStorage: EncodedStorageWrite> EncodedVectorsWrite
    for EncodedVectorsBin<TBitsStoreType, TStorage>
{
    fn upsert_vector(&mut self, id: PointOffsetType, vector: &[f32]) -> std::io::Result<()> {
        let encoded_vector = EncodedBinVector::<TBitsStoreType>::encode(
            vector,
            &self.metadata.vector_stats,
            self.metadata.encoding,
        );
        self.encoded_vectors.upsert_vector(
            id,
            bytemuck::cast_slice(encoded_vector.encoded_vector.as_slice()),
        )
    }

    fn flusher(&self) -> Flusher {
        self.encoded_vectors.flusher()
    }
}

#[cfg(target_arch = "x86_64")]
unsafe extern "C" {
    fn impl_xor_popcnt_sse_uint128(query_ptr: *const u8, vector_ptr: *const u8, count: u32) -> u32;

    fn impl_xor_popcnt_sse_uint64(query_ptr: *const u8, vector_ptr: *const u8, count: u32) -> u32;

    fn impl_xor_popcnt_sse_uint32(query_ptr: *const u8, vector_ptr: *const u8, count: u32) -> u32;

    fn impl_xor_popcnt_scalar8_sse_uint128(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar4_sse_uint128(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar8_avx_uint128(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar4_avx_uint128(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar8_sse_u8(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar4_sse_u8(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
unsafe extern "C" {
    fn impl_xor_popcnt_neon_uint128(query_ptr: *const u8, vector_ptr: *const u8, count: u32)
    -> u32;

    fn impl_xor_popcnt_neon_uint64(query_ptr: *const u8, vector_ptr: *const u8, count: u32) -> u32;

    fn impl_xor_popcnt_scalar8_neon_uint128(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar4_neon_uint128(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar8_neon_u8(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;

    fn impl_xor_popcnt_scalar4_neon_u8(
        query_ptr: *const u8,
        vector_ptr: *const u8,
        count: u32,
    ) -> u32;
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512vl")]
#[target_feature(enable = "avx512vpopcntdq")]
#[target_feature(enable = "avx2")]
#[target_feature(enable = "avx")]
#[target_feature(enable = "sse4.1")]
#[target_feature(enable = "sse2")]
unsafe fn impl_xor_popcnt_avx512_uint128(
    query_ptr: *const u8,
    vector_ptr: *const u8,
    u128_count: u32,
) -> u32 {
    use std::arch::x86_64::*;

    let mut query_ptr = query_ptr.cast::<__m256i>();
    let mut vector_ptr = vector_ptr.cast::<__m256i>();
    let m256_count = u128_count / 2;
    let mut sum = _mm256_setzero_si256();
    for _ in 0..m256_count {
        let query_chunk = unsafe { _mm256_loadu_si256(query_ptr) };
        let vector_chunk = unsafe { _mm256_loadu_si256(vector_ptr) };
        sum = _mm256_add_epi64(
            _mm256_popcnt_epi64(_mm256_xor_si256(query_chunk, vector_chunk)),
            sum,
        );

        query_ptr = unsafe { query_ptr.add(1) };
        vector_ptr = unsafe { vector_ptr.add(1) };
    }

    if m256_count * 2 != u128_count {
        let vector_chunk = unsafe { _mm_loadu_si128(vector_ptr.cast::<__m128i>()) };
        let query_chunk = unsafe { _mm_loadu_si128(query_ptr.cast::<__m128i>()) };

        let popcnt = _mm_popcnt_epi64(_mm_xor_si128(query_chunk, vector_chunk));

        sum = _mm256_add_epi64(_mm256_set_m128i(popcnt, _mm_setzero_si128()), sum);
    }

    // Extract high and low 128-bit lanes
    let low = _mm256_castsi256_si128(sum); // Elements 0,1
    let high = _mm256_extracti128_si256(sum, 1); // Elements 2,3
    let sum128 = _mm_add_epi64(low, high);

    // Extract and add the two 64-bit elements
    let low64 = _mm_extract_epi64(sum128, 0);
    let high64 = _mm_extract_epi64(sum128, 1);

    (low64 + high64) as u32
}

/// SIMD and SWAR helpers for 1-bit and transposed scalar query encoding.
///
/// Every backend produces bit-for-bit identical output to the scalar reference
/// (`(value - min) / delta` rounded half-away-from-zero, and `v > 0.0` for 1-bit).
mod encode_simd {
    /// Largest `f32` strictly below `0.5` (`0.5 - 2^-25`). For every finite `x` in
    /// `[0.0, 2^23]`, `(x + ROUND_HALF_AWAY_BIAS).trunc()` matches `x.round()` bit-for-bit,
    /// avoiding the `0.49999997 + 0.5 == 1.0` overshoot of naive `(x + 0.5).floor()`.
    pub(super) const ROUND_HALF_AWAY_BIAS: f32 = f32::from_bits(0x3effffff);

    #[inline(always)]
    pub(super) fn quantize_scalar_u8(value: f32, min: f32, delta: f32) -> u8 {
        // `value - min >= 0.0` for finite inputs; Rust's saturating float-to-int cast maps
        // NaN to 0, matching `f32::round() as usize`.
        ((value - min) / delta + ROUND_HALF_AWAY_BIAS) as u8
    }

    /// Transposes an 8x8 bit matrix: input byte `shift` holds bits `0..8` of element `shift`,
    /// output byte `b` holds bit `b` of elements `0..8`.
    #[inline(always)]
    pub(super) fn transpose_8x8(rows: [u8; 8]) -> [u8; 8] {
        let mut w = u64::from_le_bytes(rows);
        let t = (w ^ (w >> 7)) & 0x00AA_00AA_00AA_00AA;
        w ^= t ^ (t << 7);
        let t = (w ^ (w >> 14)) & 0x0000_CCCC_0000_CCCC;
        w ^= t ^ (t << 14);
        let t = (w ^ (w >> 28)) & 0x0000_0000_F0F0_F0F0;
        w ^= t ^ (t << 28);
        w.to_le_bytes()
    }

    #[inline]
    pub(super) fn max_abs_f32(values: &[f32]) -> f32 {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 was detected above.
                unsafe { x86::max_abs_avx2(values) }
            } else {
                // SAFETY: SSE2 is guaranteed on x86_64.
                unsafe { x86::max_abs_sse2(values) }
            }
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            values.iter().map(|x| x.abs()).fold(0.0_f32, f32::max)
        }
    }

    #[inline]
    pub(super) fn encode_one_bit_u128(vector: &[f32], out: &mut [u128]) {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 was detected above.
                unsafe { x86::encode_one_bit_u128_avx2(vector, out) };
                return;
            }
            // SAFETY: SSE2 is guaranteed on x86_64.
            unsafe { x86::encode_one_bit_u128_sse2(vector, out) };
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            encode_one_bit_u128_scalar(vector, out);
        }
    }

    #[inline]
    pub(super) fn encode_one_bit_u8(vector: &[f32], out: &mut [u8]) {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 was detected above.
                unsafe { x86::encode_one_bit_u8_avx2(vector, out) };
                return;
            }
            // SAFETY: SSE2 is guaranteed on x86_64.
            unsafe { x86::encode_one_bit_u8_sse2(vector, out) };
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            encode_one_bit_u8_scalar(vector, out);
        }
    }

    #[inline]
    pub(super) fn encode_scalar_query_u128(
        query: &[f32],
        bits_count: usize,
        min: f32,
        delta: f32,
        out: &mut [u128],
    ) {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx2") {
                match bits_count {
                    // SAFETY: AVX2 was detected above.
                    8 => {
                        unsafe { x86::encode_scalar_query_u128_avx2::<8>(query, min, delta, out) };
                        return;
                    }
                    4 => {
                        unsafe { x86::encode_scalar_query_u128_avx2::<4>(query, min, delta, out) };
                        return;
                    }
                    2 => {
                        unsafe { x86::encode_scalar_query_u128_avx2::<2>(query, min, delta, out) };
                        return;
                    }
                    1 => {
                        unsafe { x86::encode_scalar_query_u128_avx2::<1>(query, min, delta, out) };
                        return;
                    }
                    _ => {}
                }
            } else {
                match bits_count {
                    // SAFETY: SSE2 is guaranteed on x86_64.
                    8 => {
                        unsafe { x86::encode_scalar_query_u128_sse2::<8>(query, min, delta, out) };
                        return;
                    }
                    4 => {
                        unsafe { x86::encode_scalar_query_u128_sse2::<4>(query, min, delta, out) };
                        return;
                    }
                    2 => {
                        unsafe { x86::encode_scalar_query_u128_sse2::<2>(query, min, delta, out) };
                        return;
                    }
                    1 => {
                        unsafe { x86::encode_scalar_query_u128_sse2::<1>(query, min, delta, out) };
                        return;
                    }
                    _ => {}
                }
            }
        }
        encode_scalar_query_u128_swar(query, bits_count, min, delta, out);
    }

    #[inline]
    pub(super) fn encode_scalar_query_u8(
        query: &[f32],
        bits_count: usize,
        min: f32,
        delta: f32,
        out: &mut [u8],
    ) {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx2") {
                match bits_count {
                    // SAFETY: AVX2 was detected above.
                    8 => {
                        unsafe { x86::encode_scalar_query_u8_avx2::<8>(query, min, delta, out) };
                        return;
                    }
                    4 => {
                        unsafe { x86::encode_scalar_query_u8_avx2::<4>(query, min, delta, out) };
                        return;
                    }
                    2 => {
                        unsafe { x86::encode_scalar_query_u8_avx2::<2>(query, min, delta, out) };
                        return;
                    }
                    1 => {
                        unsafe { x86::encode_scalar_query_u8_avx2::<1>(query, min, delta, out) };
                        return;
                    }
                    _ => {}
                }
            } else {
                match bits_count {
                    // SAFETY: SSE2 is guaranteed on x86_64.
                    8 => {
                        unsafe { x86::encode_scalar_query_u8_sse2::<8>(query, min, delta, out) };
                        return;
                    }
                    4 => {
                        unsafe { x86::encode_scalar_query_u8_sse2::<4>(query, min, delta, out) };
                        return;
                    }
                    2 => {
                        unsafe { x86::encode_scalar_query_u8_sse2::<2>(query, min, delta, out) };
                        return;
                    }
                    1 => {
                        unsafe { x86::encode_scalar_query_u8_sse2::<1>(query, min, delta, out) };
                        return;
                    }
                    _ => {}
                }
            }
        }
        encode_scalar_query_u8_swar(query, bits_count, min, delta, out);
    }

    #[cfg_attr(target_arch = "x86_64", allow(dead_code))]
    pub(super) fn encode_one_bit_u128_scalar(vector: &[f32], out: &mut [u128]) {
        for (dst, chunk) in out.iter_mut().zip(vector.chunks(128)) {
            let mut word = 0u128;
            for (byte_idx, sub) in chunk.chunks(8).enumerate() {
                let mut byte = 0u8;
                for (bit, &v) in sub.iter().enumerate() {
                    byte |= u8::from(v > 0.0) << bit;
                }
                word |= u128::from(byte) << (byte_idx * 8);
            }
            *dst = word;
        }
    }

    pub(super) fn encode_one_bit_u8_scalar(vector: &[f32], out: &mut [u8]) {
        for (dst, chunk) in out.iter_mut().zip(vector.chunks(8)) {
            let mut byte = 0u8;
            for (bit, &v) in chunk.iter().enumerate() {
                byte |= u8::from(v > 0.0) << bit;
            }
            *dst = byte;
        }
    }

    pub(super) fn encode_scalar_query_u128_swar(
        query: &[f32],
        bits_count: usize,
        min: f32,
        delta: f32,
        out: &mut [u128],
    ) {
        for (chunk_idx, chunk) in query.chunks(128).enumerate() {
            let mut acc = [0u128; 8];
            for (byte_idx, sub) in chunk.chunks(8).enumerate() {
                let mut q = [0u8; 8];
                for (dst, &val) in q.iter_mut().zip(sub) {
                    *dst = quantize_scalar_u8(val, min, delta);
                }
                let planes = transpose_8x8(q);
                let shift = byte_idx * 8;
                for b in 0..bits_count {
                    acc[b] |= u128::from(planes[b]) << shift;
                }
            }
            out[chunk_idx * bits_count..chunk_idx * bits_count + bits_count]
                .copy_from_slice(&acc[..bits_count]);
        }
    }

    pub(super) fn encode_scalar_query_u8_swar(
        query: &[f32],
        bits_count: usize,
        min: f32,
        delta: f32,
        out: &mut [u8],
    ) {
        for (chunk_idx, chunk) in query.chunks(8).enumerate() {
            let mut q = [0u8; 8];
            for (dst, &val) in q.iter_mut().zip(chunk) {
                *dst = quantize_scalar_u8(val, min, delta);
            }
            let planes = transpose_8x8(q);
            out[chunk_idx * bits_count..chunk_idx * bits_count + bits_count]
                .copy_from_slice(&planes[..bits_count]);
        }
    }

    #[cfg(target_arch = "x86_64")]
    pub(super) mod x86 {
        use std::arch::x86_64::*;

        use super::{
            ROUND_HALF_AWAY_BIAS, encode_one_bit_u8_scalar, encode_scalar_query_u8_swar,
            quantize_scalar_u8, transpose_8x8,
        };

        /// # Safety
        /// CPU must support AVX2.
        #[target_feature(enable = "avx2")]
        pub(in super::super) unsafe fn max_abs_avx2(values: &[f32]) -> f32 {
            let sign = _mm256_set1_ps(-0.0);
            let mut acc0 = _mm256_setzero_ps();
            let mut acc1 = _mm256_setzero_ps();
            let (blocks, rest) = values.as_chunks::<16>();
            for block in blocks {
                // SAFETY: `block` holds 16 f32s.
                let v0 = unsafe { _mm256_loadu_ps(block.as_ptr()) };
                let v1 = unsafe { _mm256_loadu_ps(block.as_ptr().add(8)) };
                // `acc` as the second operand preserves `acc` when `v` is NaN.
                acc0 = _mm256_max_ps(_mm256_andnot_ps(sign, v0), acc0);
                acc1 = _mm256_max_ps(_mm256_andnot_ps(sign, v1), acc1);
            }
            let mut acc = _mm256_max_ps(acc0, acc1);
            let (chunks, tail) = rest.as_chunks::<8>();
            for chunk in chunks {
                // SAFETY: `chunk` holds 8 f32s.
                let v = unsafe { _mm256_loadu_ps(chunk.as_ptr()) };
                acc = _mm256_max_ps(_mm256_andnot_ps(sign, v), acc);
            }
            let mut lanes = [0.0_f32; 8];
            // SAFETY: `lanes` holds 8 f32s.
            unsafe { _mm256_storeu_ps(lanes.as_mut_ptr(), acc) };
            let mut max = lanes.into_iter().fold(0.0_f32, f32::max);
            for &x in tail {
                max = max.max(x.abs());
            }
            max
        }

        /// # Safety
        /// CPU must support SSE2.
        #[target_feature(enable = "sse2")]
        pub(in super::super) unsafe fn max_abs_sse2(values: &[f32]) -> f32 {
            let sign = _mm_set1_ps(-0.0);
            let mut acc = _mm_setzero_ps();
            let (chunks, tail) = values.as_chunks::<4>();
            for chunk in chunks {
                // SAFETY: `chunk` holds 4 f32s.
                let v = unsafe { _mm_loadu_ps(chunk.as_ptr()) };
                acc = _mm_max_ps(_mm_andnot_ps(sign, v), acc);
            }
            let mut lanes = [0.0_f32; 4];
            // SAFETY: `lanes` holds 4 f32s.
            unsafe { _mm_storeu_ps(lanes.as_mut_ptr(), acc) };
            let mut max = lanes.into_iter().fold(0.0_f32, f32::max);
            for &x in tail {
                max = max.max(x.abs());
            }
            max
        }

        /// # Safety
        /// CPU must support AVX2; `ptr .. ptr + 32` must be readable.
        #[target_feature(enable = "avx2")]
        #[inline]
        unsafe fn positive_mask_32_avx2(ptr: *const f32, zero: __m256) -> u32 {
            // SAFETY: caller guarantees 32 readable f32s at `ptr`.
            let v0 = unsafe { _mm256_loadu_ps(ptr) };
            let v1 = unsafe { _mm256_loadu_ps(ptr.add(8)) };
            let v2 = unsafe { _mm256_loadu_ps(ptr.add(16)) };
            let v3 = unsafe { _mm256_loadu_ps(ptr.add(24)) };
            // Ordered non-signaling GT matches `v > 0.0` (false for ±0.0 and NaN).
            let m0 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(v0, zero)) as u32;
            let m1 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(v1, zero)) as u32;
            let m2 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(v2, zero)) as u32;
            let m3 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(v3, zero)) as u32;
            m0 | (m1 << 8) | (m2 << 16) | (m3 << 24)
        }

        /// # Safety
        /// CPU must support SSE2; `ptr .. ptr + 16` must be readable.
        #[target_feature(enable = "sse2")]
        #[inline]
        unsafe fn positive_mask_16_sse2(ptr: *const f32, zero: __m128) -> u16 {
            // SAFETY: caller guarantees 16 readable f32s at `ptr`.
            let v0 = unsafe { _mm_loadu_ps(ptr) };
            let v1 = unsafe { _mm_loadu_ps(ptr.add(4)) };
            let v2 = unsafe { _mm_loadu_ps(ptr.add(8)) };
            let v3 = unsafe { _mm_loadu_ps(ptr.add(12)) };
            let m0 = _mm_movemask_ps(_mm_cmpgt_ps(v0, zero)) as u16;
            let m1 = _mm_movemask_ps(_mm_cmpgt_ps(v1, zero)) as u16;
            let m2 = _mm_movemask_ps(_mm_cmpgt_ps(v2, zero)) as u16;
            let m3 = _mm_movemask_ps(_mm_cmpgt_ps(v3, zero)) as u16;
            m0 | (m1 << 4) | (m2 << 8) | (m3 << 12)
        }

        /// # Safety
        /// CPU must support AVX2.
        #[target_feature(enable = "avx2")]
        pub(in super::super) unsafe fn encode_one_bit_u128_avx2(vector: &[f32], out: &mut [u128]) {
            let zero = _mm256_setzero_ps();
            let (chunks, tail) = vector.as_chunks::<128>();
            for (dst, chunk) in out.iter_mut().zip(chunks) {
                let ptr = chunk.as_ptr();
                // SAFETY: `chunk` holds 128 f32s.
                let w0 = unsafe { positive_mask_32_avx2(ptr, zero) };
                let w1 = unsafe { positive_mask_32_avx2(ptr.add(32), zero) };
                let w2 = unsafe { positive_mask_32_avx2(ptr.add(64), zero) };
                let w3 = unsafe { positive_mask_32_avx2(ptr.add(96), zero) };
                *dst = u128::from(w0)
                    | (u128::from(w1) << 32)
                    | (u128::from(w2) << 64)
                    | (u128::from(w3) << 96);
            }
            if !tail.is_empty() {
                let mut word = 0u128;
                let (groups, rem) = tail.as_chunks::<32>();
                for (g, group) in groups.iter().enumerate() {
                    // SAFETY: `group` holds 32 f32s.
                    let w = unsafe { positive_mask_32_avx2(group.as_ptr(), zero) };
                    word |= u128::from(w) << (g * 32);
                }
                let base_bit = groups.len() * 32;
                for (i, &v) in rem.iter().enumerate() {
                    word |= u128::from(v > 0.0) << (base_bit + i);
                }
                out[chunks.len()] = word;
            }
        }

        /// # Safety
        /// CPU must support SSE2.
        #[target_feature(enable = "sse2")]
        pub(in super::super) unsafe fn encode_one_bit_u128_sse2(vector: &[f32], out: &mut [u128]) {
            let zero = _mm_setzero_ps();
            let (chunks, tail) = vector.as_chunks::<128>();
            for (dst, chunk) in out.iter_mut().zip(chunks) {
                let ptr = chunk.as_ptr();
                let mut word = 0u128;
                for g in 0..8 {
                    // SAFETY: `chunk` holds 128 f32s.
                    let w = unsafe { positive_mask_16_sse2(ptr.add(g * 16), zero) };
                    word |= u128::from(w) << (g * 16);
                }
                *dst = word;
            }
            if !tail.is_empty() {
                let mut word = 0u128;
                let (groups, rem) = tail.as_chunks::<16>();
                for (g, group) in groups.iter().enumerate() {
                    // SAFETY: `group` holds 16 f32s.
                    let w = unsafe { positive_mask_16_sse2(group.as_ptr(), zero) };
                    word |= u128::from(w) << (g * 16);
                }
                let base_bit = groups.len() * 16;
                for (i, &v) in rem.iter().enumerate() {
                    word |= u128::from(v > 0.0) << (base_bit + i);
                }
                out[chunks.len()] = word;
            }
        }

        /// # Safety
        /// CPU must support AVX2.
        #[target_feature(enable = "avx2")]
        pub(in super::super) unsafe fn encode_one_bit_u8_avx2(vector: &[f32], out: &mut [u8]) {
            let zero = _mm256_setzero_ps();
            let (groups, rem) = vector.as_chunks::<32>();
            for (g, group) in groups.iter().enumerate() {
                // SAFETY: `group` holds 32 f32s.
                let w = unsafe { positive_mask_32_avx2(group.as_ptr(), zero) };
                out[g * 4..g * 4 + 4].copy_from_slice(&w.to_le_bytes());
            }
            if !rem.is_empty() {
                encode_one_bit_u8_scalar(rem, &mut out[groups.len() * 4..]);
            }
        }

        /// # Safety
        /// CPU must support SSE2.
        #[target_feature(enable = "sse2")]
        pub(in super::super) unsafe fn encode_one_bit_u8_sse2(vector: &[f32], out: &mut [u8]) {
            let zero = _mm_setzero_ps();
            let (groups, rem) = vector.as_chunks::<16>();
            for (g, group) in groups.iter().enumerate() {
                // SAFETY: `group` holds 16 f32s.
                let w = unsafe { positive_mask_16_sse2(group.as_ptr(), zero) };
                out[g * 2..g * 2 + 2].copy_from_slice(&w.to_le_bytes());
            }
            if !rem.is_empty() {
                encode_one_bit_u8_scalar(rem, &mut out[groups.len() * 2..]);
            }
        }

        /// Quantizes 32 floats and transposes them into `BITS` 32-bit bit-planes.
        ///
        /// # Safety
        /// CPU must support AVX2; `ptr .. ptr + 32` must be readable; `BITS` must be 1, 2, 4, or 8.
        #[target_feature(enable = "avx2")]
        #[inline]
        unsafe fn quantize_32_planes_avx2<const BITS: usize>(
            ptr: *const f32,
            v_min: __m256,
            v_delta: __m256,
            v_bias: __m256,
            perm: __m256i,
        ) -> [u32; BITS] {
            // SAFETY: caller guarantees 32 readable f32s at `ptr`.
            let q0 = _mm256_cvttps_epi32(_mm256_add_ps(
                _mm256_div_ps(
                    _mm256_sub_ps(unsafe { _mm256_loadu_ps(ptr) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            let q1 = _mm256_cvttps_epi32(_mm256_add_ps(
                _mm256_div_ps(
                    _mm256_sub_ps(unsafe { _mm256_loadu_ps(ptr.add(8)) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            let q2 = _mm256_cvttps_epi32(_mm256_add_ps(
                _mm256_div_ps(
                    _mm256_sub_ps(unsafe { _mm256_loadu_ps(ptr.add(16)) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            let q3 = _mm256_cvttps_epi32(_mm256_add_ps(
                _mm256_div_ps(
                    _mm256_sub_ps(unsafe { _mm256_loadu_ps(ptr.add(24)) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            // Pack signed i32 -> u16 -> u8 (NaN became i32::MIN, saturating to 0), then
            // undo the in-lane interleaving of `vpackus*` to restore linear order 0..32.
            let p01 = _mm256_packus_epi32(q0, q1);
            let p23 = _mm256_packus_epi32(q2, q3);
            let bytes = _mm256_permutevar8x32_epi32(_mm256_packus_epi16(p01, p23), perm);

            // Values are in `0..(1 << BITS)`, so upper `(8 - BITS)` bits of every byte are 0;
            // shifting 16-bit lanes left by `(8 - BITS)` never bleeds across bytes.
            let mut v = match BITS {
                1 => _mm256_slli_epi16::<7>(bytes),
                2 => _mm256_slli_epi16::<6>(bytes),
                4 => _mm256_slli_epi16::<4>(bytes),
                8 => bytes,
                _ => unreachable!(),
            };
            let mut planes = [0u32; BITS];
            for b in (0..BITS).rev() {
                planes[b] = _mm256_movemask_epi8(v) as u32;
                if b > 0 {
                    v = _mm256_add_epi8(v, v);
                }
            }
            planes
        }

        /// Quantizes 16 floats and transposes them into `BITS` 16-bit bit-planes.
        ///
        /// # Safety
        /// CPU must support SSE2; `ptr .. ptr + 16` must be readable; `BITS` must be 1, 2, 4, or 8.
        #[target_feature(enable = "sse2")]
        #[inline]
        unsafe fn quantize_16_planes_sse2<const BITS: usize>(
            ptr: *const f32,
            v_min: __m128,
            v_delta: __m128,
            v_bias: __m128,
        ) -> [u16; BITS] {
            // SAFETY: caller guarantees 16 readable f32s at `ptr`.
            let q0 = _mm_cvttps_epi32(_mm_add_ps(
                _mm_div_ps(_mm_sub_ps(unsafe { _mm_loadu_ps(ptr) }, v_min), v_delta),
                v_bias,
            ));
            let q1 = _mm_cvttps_epi32(_mm_add_ps(
                _mm_div_ps(
                    _mm_sub_ps(unsafe { _mm_loadu_ps(ptr.add(4)) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            let q2 = _mm_cvttps_epi32(_mm_add_ps(
                _mm_div_ps(
                    _mm_sub_ps(unsafe { _mm_loadu_ps(ptr.add(8)) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            let q3 = _mm_cvttps_epi32(_mm_add_ps(
                _mm_div_ps(
                    _mm_sub_ps(unsafe { _mm_loadu_ps(ptr.add(12)) }, v_min),
                    v_delta,
                ),
                v_bias,
            ));
            // Signed i32 -> i16 maps i32::MIN (NaN) to -32768 while preserving 0..=255;
            // unsigned i16 -> u8 then saturates -32768 to 0.
            let p01 = _mm_packs_epi32(q0, q1);
            let p23 = _mm_packs_epi32(q2, q3);
            let bytes = _mm_packus_epi16(p01, p23);

            let mut v = match BITS {
                1 => _mm_slli_epi16::<7>(bytes),
                2 => _mm_slli_epi16::<6>(bytes),
                4 => _mm_slli_epi16::<4>(bytes),
                8 => bytes,
                _ => unreachable!(),
            };
            let mut planes = [0u16; BITS];
            for b in (0..BITS).rev() {
                planes[b] = _mm_movemask_epi8(v) as u16;
                if b > 0 {
                    v = _mm_add_epi8(v, v);
                }
            }
            planes
        }

        /// # Safety
        /// CPU must support AVX2; `BITS` must be 1, 2, 4, or 8.
        #[target_feature(enable = "avx2")]
        pub(in super::super) unsafe fn encode_scalar_query_u128_avx2<const BITS: usize>(
            query: &[f32],
            min: f32,
            delta: f32,
            out: &mut [u128],
        ) {
            let v_min = _mm256_set1_ps(min);
            let v_delta = _mm256_set1_ps(delta);
            let v_bias = _mm256_set1_ps(ROUND_HALF_AWAY_BIAS);
            let perm = _mm256_setr_epi32(0, 4, 1, 5, 2, 6, 3, 7);

            let (chunks, tail) = query.as_chunks::<128>();
            for (chunk_idx, chunk) in chunks.iter().enumerate() {
                let ptr = chunk.as_ptr();
                // SAFETY: `chunk` holds 128 f32s.
                let p0 =
                    unsafe { quantize_32_planes_avx2::<BITS>(ptr, v_min, v_delta, v_bias, perm) };
                let p1 = unsafe {
                    quantize_32_planes_avx2::<BITS>(ptr.add(32), v_min, v_delta, v_bias, perm)
                };
                let p2 = unsafe {
                    quantize_32_planes_avx2::<BITS>(ptr.add(64), v_min, v_delta, v_bias, perm)
                };
                let p3 = unsafe {
                    quantize_32_planes_avx2::<BITS>(ptr.add(96), v_min, v_delta, v_bias, perm)
                };
                let dst = &mut out[chunk_idx * BITS..(chunk_idx + 1) * BITS];
                for b in 0..BITS {
                    dst[b] = u128::from(p0[b])
                        | (u128::from(p1[b]) << 32)
                        | (u128::from(p2[b]) << 64)
                        | (u128::from(p3[b]) << 96);
                }
            }

            if !tail.is_empty() {
                let mut acc = [0u128; BITS];
                let (groups, rem) = tail.as_chunks::<32>();
                for (g, group) in groups.iter().enumerate() {
                    // SAFETY: `group` holds 32 f32s.
                    let planes = unsafe {
                        quantize_32_planes_avx2::<BITS>(
                            group.as_ptr(),
                            v_min,
                            v_delta,
                            v_bias,
                            perm,
                        )
                    };
                    let shift = g * 32;
                    for b in 0..BITS {
                        acc[b] |= u128::from(planes[b]) << shift;
                    }
                }
                let base_bit = groups.len() * 32;
                for (sub_idx, sub) in rem.chunks(8).enumerate() {
                    let mut q = [0u8; 8];
                    for (dst, &val) in q.iter_mut().zip(sub) {
                        *dst = quantize_scalar_u8(val, min, delta);
                    }
                    let planes = transpose_8x8(q);
                    let shift = base_bit + sub_idx * 8;
                    for b in 0..BITS {
                        acc[b] |= u128::from(planes[b]) << shift;
                    }
                }
                let base = chunks.len() * BITS;
                out[base..base + BITS].copy_from_slice(&acc);
            }
        }

        /// # Safety
        /// CPU must support SSE2; `BITS` must be 1, 2, 4, or 8.
        #[target_feature(enable = "sse2")]
        pub(in super::super) unsafe fn encode_scalar_query_u128_sse2<const BITS: usize>(
            query: &[f32],
            min: f32,
            delta: f32,
            out: &mut [u128],
        ) {
            let v_min = _mm_set1_ps(min);
            let v_delta = _mm_set1_ps(delta);
            let v_bias = _mm_set1_ps(ROUND_HALF_AWAY_BIAS);

            let (chunks, tail) = query.as_chunks::<128>();
            for (chunk_idx, chunk) in chunks.iter().enumerate() {
                let ptr = chunk.as_ptr();
                let mut acc = [0u128; BITS];
                for g in 0..8 {
                    // SAFETY: `chunk` holds 128 f32s.
                    let planes = unsafe {
                        quantize_16_planes_sse2::<BITS>(ptr.add(g * 16), v_min, v_delta, v_bias)
                    };
                    let shift = g * 16;
                    for b in 0..BITS {
                        acc[b] |= u128::from(planes[b]) << shift;
                    }
                }
                out[chunk_idx * BITS..(chunk_idx + 1) * BITS].copy_from_slice(&acc);
            }

            if !tail.is_empty() {
                let mut acc = [0u128; BITS];
                let (groups, rem) = tail.as_chunks::<16>();
                for (g, group) in groups.iter().enumerate() {
                    // SAFETY: `group` holds 16 f32s.
                    let planes = unsafe {
                        quantize_16_planes_sse2::<BITS>(group.as_ptr(), v_min, v_delta, v_bias)
                    };
                    let shift = g * 16;
                    for b in 0..BITS {
                        acc[b] |= u128::from(planes[b]) << shift;
                    }
                }
                let base_bit = groups.len() * 16;
                for (sub_idx, sub) in rem.chunks(8).enumerate() {
                    let mut q = [0u8; 8];
                    for (dst, &val) in q.iter_mut().zip(sub) {
                        *dst = quantize_scalar_u8(val, min, delta);
                    }
                    let planes = transpose_8x8(q);
                    let shift = base_bit + sub_idx * 8;
                    for b in 0..BITS {
                        acc[b] |= u128::from(planes[b]) << shift;
                    }
                }
                let base = chunks.len() * BITS;
                out[base..base + BITS].copy_from_slice(&acc);
            }
        }

        /// # Safety
        /// CPU must support AVX2; `BITS` must be 1, 2, 4, or 8.
        #[target_feature(enable = "avx2")]
        pub(in super::super) unsafe fn encode_scalar_query_u8_avx2<const BITS: usize>(
            query: &[f32],
            min: f32,
            delta: f32,
            out: &mut [u8],
        ) {
            let v_min = _mm256_set1_ps(min);
            let v_delta = _mm256_set1_ps(delta);
            let v_bias = _mm256_set1_ps(ROUND_HALF_AWAY_BIAS);
            let perm = _mm256_setr_epi32(0, 4, 1, 5, 2, 6, 3, 7);

            let (groups, rem) = query.as_chunks::<32>();
            for (g, group) in groups.iter().enumerate() {
                // SAFETY: `group` holds 32 f32s.
                let planes = unsafe {
                    quantize_32_planes_avx2::<BITS>(group.as_ptr(), v_min, v_delta, v_bias, perm)
                };
                let dst = &mut out[g * 4 * BITS..(g + 1) * 4 * BITS];
                for (b, &plane) in planes.iter().enumerate() {
                    let [b0, b1, b2, b3] = plane.to_le_bytes();
                    dst[b] = b0;
                    dst[BITS + b] = b1;
                    dst[2 * BITS + b] = b2;
                    dst[3 * BITS + b] = b3;
                }
            }
            if !rem.is_empty() {
                encode_scalar_query_u8_swar(
                    rem,
                    BITS,
                    min,
                    delta,
                    &mut out[groups.len() * 4 * BITS..],
                );
            }
        }

        /// # Safety
        /// CPU must support SSE2; `BITS` must be 1, 2, 4, or 8.
        #[target_feature(enable = "sse2")]
        pub(in super::super) unsafe fn encode_scalar_query_u8_sse2<const BITS: usize>(
            query: &[f32],
            min: f32,
            delta: f32,
            out: &mut [u8],
        ) {
            let v_min = _mm_set1_ps(min);
            let v_delta = _mm_set1_ps(delta);
            let v_bias = _mm_set1_ps(ROUND_HALF_AWAY_BIAS);

            let (groups, rem) = query.as_chunks::<16>();
            for (g, group) in groups.iter().enumerate() {
                // SAFETY: `group` holds 16 f32s.
                let planes = unsafe {
                    quantize_16_planes_sse2::<BITS>(group.as_ptr(), v_min, v_delta, v_bias)
                };
                let dst = &mut out[g * 2 * BITS..(g + 1) * 2 * BITS];
                for (b, &plane) in planes.iter().enumerate() {
                    let [b0, b1] = plane.to_le_bytes();
                    dst[b] = b0;
                    dst[BITS + b] = b1;
                }
            }
            if !rem.is_empty() {
                encode_scalar_query_u8_swar(
                    rem,
                    BITS,
                    min,
                    delta,
                    &mut out[groups.len() * 2 * BITS..],
                );
            }
        }
    }
}

/// The score of two vectors from the number of their differing bits: the last step of
/// [`EncodedVectorsBin::calculate_metric`], and of [`BinaryCombine`].
#[inline(always)]
fn xor_metric(params: &VectorParameters, xor_product: f32) -> f32 {
    // Dot product in a range [-1; 1] is approximated by NXOR in a range [0; 1]
    // L1 distance in range [-1; 1] (alpha=2) is approximated by alpha*XOR in a range [0; 1]
    // L2 distance in range [-1; 1] (alpha=2) is approximated by alpha*sqrt(XOR) in a range [0; 1]
    // For example:

    // |  A   |  B   | Dot product | L1 | L2 |
    // | -0.5 | -0.5 |  0.25       | 0  | 0  |
    // | -0.5 |  0.5 | -0.25       | 1  | 1  |
    // |  0.5 | -0.5 | -0.25       | 1  | 1  |
    // |  0.5 |  0.5 |  0.25       | 0  | 0  |

    // | A | B | NXOR | XOR
    // | 0 | 0 | 1    | 0
    // | 0 | 1 | 0    | 1
    // | 1 | 0 | 0    | 1
    // | 1 | 1 | 1    | 0

    let dim = params.dim as f32;
    let zeros_count = dim - xor_product;

    let xor_first = match params.distance_type {
        // So if `invert` is true we return XOR, otherwise we return (dim - XOR)
        DistanceType::Dot | DistanceType::Cosine => params.invert,
        // This also results in exact ordering as L1 and L2 but reversed.
        DistanceType::L1 | DistanceType::L2 => !params.invert,
    };
    // One subtraction with the operands swapped, rather than one per case: the matrix kernels
    // then branch once per block of pairs instead of blending both results per pair
    if xor_first {
        xor_product - zeros_count
    } else {
        zeros_count - xor_product
    }
}

/// Binary quantized vectors as matrix operands: the stored bits, with no `aux`, combined by
/// [`BinaryCombine`].
///
/// Covers every encoding: `score_internal` counts the differing bits over the whole stored
/// vector, whether it holds one, one and a half, or two bits per dimension.
pub struct BinaryOperands<'a, TBitsStoreType: BitsStoreType, TStorage: EncodedStorage> {
    vectors: &'a EncodedVectorsBin<TBitsStoreType, TStorage>,
    depth: usize,
}

/// Combines the number of differing bits as `score_internal` does, through the same
/// `xor_metric`.
#[derive(Clone, Copy)]
pub struct BinaryCombine(VectorParameters);

impl Combine for BinaryCombine {
    #[inline(always)]
    fn score(self, dot: f32, _: &Aux, _: &Aux) -> f32 {
        xor_metric(&self.0, dot)
    }
}

impl<'a, TBitsStoreType: BitsStoreType, TStorage: EncodedStorage>
    BinaryOperands<'a, TBitsStoreType, TStorage>
{
    pub fn new(vectors: &'a EncodedVectorsBin<TBitsStoreType, TStorage>) -> Self {
        Self {
            vectors,
            depth: get_quantized_vector_size_from_params::<TBitsStoreType>(
                vectors.metadata.vector_parameters.dim,
                vectors.metadata.encoding,
            ),
        }
    }
}

impl<TBitsStoreType, TStorage> MatrixOperands for BinaryOperands<'_, TBitsStoreType, TStorage>
where
    TBitsStoreType: BitsStoreType + Sync,
    TStorage: EncodedStorage + Sync,
{
    type Elem = Bits;
    type Combine = BinaryCombine;
    type Error = std::io::Error;

    /// Bytes per vector.
    fn depth(&self) -> usize {
        self.depth
    }

    fn combine(&self) -> BinaryCombine {
        BinaryCombine(self.vectors.metadata.vector_parameters)
    }

    fn param(&self) {}

    fn decode_batch(
        &self,
        ids: &[PointOffsetType],
        out: &mut [Bits],
        _aux: &mut [Aux],
    ) -> std::io::Result<()> {
        let depth = self.depth;
        self.vectors.encoded_vectors.for_each_batch(ids, |i, data| {
            for (o, &byte) in out[i * depth..(i + 1) * depth]
                .iter_mut()
                .zip(&data[..depth])
            {
                *o = Bits(byte);
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};
    use strum::IntoEnumIterator as _;

    use super::*;

    /// The encoding as it was written before it went branch-free, bit by bit.
    fn reference_bits(
        vector: &[f32],
        stats: &Option<VectorStats>,
        encoding: Encoding,
    ) -> Vec<bool> {
        let two_bits = |i: usize| -> (bool, bool) {
            let value = vector[i];
            let Some(element) = stats.as_ref().map(|stats| &stats.elements_stats[i]) else {
                return if value > 0.0 {
                    (true, true)
                } else {
                    (false, false)
                };
            };
            if element.stddev < f32::EPSILON {
                return (value > 0.0, false);
            }
            let v_z = (value - element.mean) / element.stddev;
            const SIGMAS: f32 = 2.0 / 3.0;
            if v_z <= -SIGMAS {
                (false, false)
            } else if v_z < SIGMAS {
                (true, false)
            } else {
                (true, true)
            }
        };
        let len = vector.len();
        match encoding {
            Encoding::OneBit => vector.iter().map(|&v| v > 0.0).collect(),
            Encoding::TwoBits => {
                let mut bits = vec![false; 2 * len];
                for i in 0..len {
                    let (b1, b2) = two_bits(i);
                    bits[i] |= b1;
                    bits[len + i] |= b2;
                }
                bits
            }
            Encoding::OneAndHalfBits => {
                let mut bits = vec![false; len + len.div_ceil(2)];
                for i in 0..len {
                    let (b1, b2) = two_bits(i);
                    bits[i] |= b1;
                    bits[len + i / 2] |= b2;
                }
                bits
            }
        }
    }

    fn check_matches_reference<T: BitsStoreType>() {
        let mut rng = StdRng::seed_from_u64(42);
        let bits_count = u8::BITS as usize * size_of::<T>();
        // Values on the boundaries: zeros, NaN, infinities and exactly ±SIGMAS z-scores.
        let special = [
            0.0,
            -0.0,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            2.0 / 3.0,
            -2.0 / 3.0,
            f32::MIN_POSITIVE,
            -f32::MIN_POSITIVE,
        ];
        for dim in [1, 2, 3, 7, 8, 9, 127, 128, 129, 300] {
            let stats_options = [
                None,
                Some(VectorStats {
                    elements_stats: (0..dim)
                        .map(|i| VectorElementStats {
                            min: -1.0,
                            max: 1.0,
                            // Unit z-scores on even dims, a zero stddev on every fifth.
                            mean: if i % 2 == 0 {
                                0.0
                            } else {
                                rng.random_range(-0.5..0.5)
                            },
                            stddev: match i {
                                _ if i % 5 == 0 => 0.0,
                                _ if i % 2 == 0 => 1.0,
                                _ => rng.random_range(0.01..1.0),
                            },
                        })
                        .collect(),
                }),
            ];
            for stats in &stats_options {
                for _ in 0..20 {
                    let vector: Vec<f32> = (0..dim)
                        .map(|_| match rng.random_range(0..4) {
                            0 => special[rng.random_range(0..special.len())],
                            _ => rng.random_range(-1.5..1.5),
                        })
                        .collect();
                    for encoding in Encoding::iter() {
                        let encoded = EncodedBinVector::<T>::encode(&vector, stats, encoding);
                        let expected = reference_bits(&vector, stats, encoding);
                        let one = T::one();
                        let zero = T::default();
                        for (index, &bit) in expected.iter().enumerate() {
                            let word = encoded.encoded_vector[index / bits_count];
                            let actual = (word >> (index % bits_count)) & one;
                            assert_eq!(
                                bytemuck::bytes_of(&actual) != bytemuck::bytes_of(&zero),
                                bit,
                                "dim {dim}, {encoding:?}, bit {index}, stats {}",
                                stats.is_some(),
                            );
                        }
                        // No bit set past the encoded ones.
                        for index in expected.len()..encoded.encoded_vector.len() * bits_count {
                            let word = encoded.encoded_vector[index / bits_count];
                            let actual = (word >> (index % bits_count)) & one;
                            assert_eq!(bytemuck::bytes_of(&actual), bytemuck::bytes_of(&zero));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_encode_matches_reference_u8() {
        check_matches_reference::<u8>();
    }

    #[test]
    fn test_encode_matches_reference_u128() {
        check_matches_reference::<u128>();
    }

    fn reference_xor_popcnt_scalar_u128(
        vector: &[u128],
        query: &[u128],
        query_bits_count: usize,
    ) -> usize {
        let mut result = 0usize;
        for (&b1, b2_chunk) in vector.iter().zip(query.chunks_exact(query_bits_count)) {
            for (i, &b2) in b2_chunk.iter().enumerate() {
                result += ((b1 ^ b2).count_ones() as usize) << i;
            }
        }
        result
    }

    fn reference_xor_popcnt_scalar_u8(
        vector: &[u8],
        query: &[u8],
        query_bits_count: usize,
    ) -> usize {
        let mut result = 0usize;
        for (&b1, b2_chunk) in vector.iter().zip(query.chunks_exact(query_bits_count)) {
            for (i, &b2) in b2_chunk.iter().enumerate() {
                result += ((b1 ^ b2).count_ones() as usize) << i;
            }
        }
        result
    }

    #[test]
    fn test_xor_popcnt_scalar_long_vectors_u128() {
        let mut rng = StdRng::seed_from_u64(42);
        // 512 words = 65,536 bits: the threshold where 16-bit horizontal reduction wraps.
        for count in [511, 512, 1024] {
            for query_bits_count in [4, 8] {
                let zeros = vec![0u128; count];
                let ones = vec![u128::MAX; count * query_bits_count];
                let expected = reference_xor_popcnt_scalar_u128(&zeros, &ones, query_bits_count);
                let actual = u128::xor_popcnt_scalar(&zeros, &ones, query_bits_count);
                assert_eq!(
                    actual, expected,
                    "all-ones mismatch for u128 count={count}, bits={query_bits_count}",
                );

                for trial in 0..8 {
                    let vector: Vec<u128> = (0..count).map(|_| rng.random::<u128>()).collect();
                    let query: Vec<u128> = (0..count * query_bits_count)
                        .map(|_| rng.random::<u128>())
                        .collect();
                    let expected =
                        reference_xor_popcnt_scalar_u128(&vector, &query, query_bits_count);
                    let actual = u128::xor_popcnt_scalar(&vector, &query, query_bits_count);
                    assert_eq!(
                        actual, expected,
                        "random mismatch for u128 count={count}, bits={query_bits_count}, trial={trial}",
                    );
                }
            }
        }
    }

    #[test]
    fn test_xor_popcnt_scalar_long_vectors_u8() {
        let mut rng = StdRng::seed_from_u64(42);
        // 8,192 bytes = 65,536 bits: the threshold where 16-bit horizontal reduction wraps.
        // 8,195 also exercises the non-multiple-of-8 scalar tail alongside the wrap.
        for count in [8176, 8192, 8195, 16384] {
            for query_bits_count in [4, 8] {
                let zeros = vec![0u8; count];
                let ones = vec![u8::MAX; count * query_bits_count];
                let expected = reference_xor_popcnt_scalar_u8(&zeros, &ones, query_bits_count);
                let actual = u8::xor_popcnt_scalar(&zeros, &ones, query_bits_count);
                assert_eq!(
                    actual, expected,
                    "all-ones mismatch for u8 count={count}, bits={query_bits_count}",
                );

                for trial in 0..4 {
                    let vector: Vec<u8> = (0..count).map(|_| rng.random::<u8>()).collect();
                    let query: Vec<u8> = (0..count * query_bits_count)
                        .map(|_| rng.random::<u8>())
                        .collect();
                    let expected =
                        reference_xor_popcnt_scalar_u8(&vector, &query, query_bits_count);
                    let actual = u8::xor_popcnt_scalar(&vector, &query, query_bits_count);
                    assert_eq!(
                        actual, expected,
                        "random mismatch for u8 count={count}, bits={query_bits_count}, trial={trial}",
                    );
                }
            }
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    #[test]
    fn test_impl_xor_popcnt_neon_uint64_long_vectors() {
        if !std::arch::is_aarch64_feature_detected!("neon") {
            return;
        }
        let mut rng = StdRng::seed_from_u64(42);
        // 1,024 8-byte words = 65,536 bits.
        for count in [1023usize, 1024, 2048] {
            let bytes = count * 8;
            let zeros = vec![0u8; bytes];
            let ones = vec![u8::MAX; bytes];
            let expected = (bytes * 8) as u32;
            let actual =
                unsafe { impl_xor_popcnt_neon_uint64(ones.as_ptr(), zeros.as_ptr(), count as u32) };
            assert_eq!(
                actual, expected,
                "all-ones mismatch for neon uint64 count={count}",
            );

            let v: Vec<u8> = (0..bytes).map(|_| rng.random::<u8>()).collect();
            let q: Vec<u8> = (0..bytes).map(|_| rng.random::<u8>()).collect();
            let expected: u32 = v.iter().zip(&q).map(|(&a, &b)| (a ^ b).count_ones()).sum();
            let actual =
                unsafe { impl_xor_popcnt_neon_uint64(q.as_ptr(), v.as_ptr(), count as u32) };
            assert_eq!(
                actual, expected,
                "random mismatch for neon uint64 count={count}",
            );
        }
    }

    /// Reference implementation of `_encode_scalar_query_vector` before SIMD/SWAR optimization.
    fn reference_encode_scalar_query<T: BitsStoreType>(query: &[f32], bits_count: usize) -> Vec<T> {
        let encoded_query_size = T::get_storage_size(query.len().max(1)) * bits_count;
        let mut encoded_query: Vec<T> = vec![Default::default(); encoded_query_size];

        let max_abs_value = query.iter().map(|x| x.abs()).fold(0.0, f32::max);
        let (min, max) = (-max_abs_value, max_abs_value);

        let ranges = (1usize << bits_count) - 1;
        let delta = (max - min) / ranges as f32;

        let storage_bits_count = std::mem::size_of::<T>() * u8::BITS as usize;
        for (chunk_index, chunk) in query.chunks(storage_bits_count).enumerate() {
            for (shift, value) in chunk.iter().enumerate() {
                let shifted_value = value - min;
                let delted_value = if delta > f32::EPSILON {
                    shifted_value / delta
                } else {
                    0.0
                };
                let rounded_value = delted_value.round() as usize;
                let quantized = rounded_value % (ranges + 1);
                let quantized = T::from_usize(quantized).unwrap_or_default();
                for b in 0..bits_count {
                    let bit_value = ((quantized >> b) & T::one()) << shift;
                    encoded_query[bits_count * chunk_index + b] |= bit_value;
                }
            }
        }
        encoded_query
    }

    /// Checks all available backends (public dispatch, SWAR, and x86 SSE2/AVX2) against `expected`.
    fn assert_all_scalar_backends_match_u128(query: &[f32], bits_count: usize, expected: &[u128]) {
        let actual = EncodedVectorsBin::<u128, crate::encoded_storage::TestEncodedStorage>::_encode_scalar_query_vector(
            query, bits_count,
        )
        .encoded_vector;
        assert_eq!(
            actual,
            expected,
            "u128 dispatch mismatch (len={}, bits={bits_count})",
            query.len(),
        );

        let max_abs = query.iter().map(|x| x.abs()).fold(0.0_f32, f32::max);
        let (min, max) = (-max_abs, max_abs);
        let ranges = (1usize << bits_count) - 1;
        let delta = (max - min) / ranges as f32;
        if query.is_empty() || !(delta > f32::EPSILON && delta.is_finite()) {
            return;
        }

        let mut swar = vec![0u128; expected.len()];
        encode_simd::encode_scalar_query_u128_swar(query, bits_count, min, delta, &mut swar);
        assert_eq!(
            swar,
            expected,
            "u128 SWAR mismatch (len={}, bits={bits_count})",
            query.len(),
        );

        #[cfg(target_arch = "x86_64")]
        if matches!(bits_count, 1 | 2 | 4 | 8) {
            let mut sse = vec![0u128; expected.len()];
            // SAFETY: SSE2 is guaranteed on x86_64.
            unsafe {
                match bits_count {
                    1 => encode_simd::x86::encode_scalar_query_u128_sse2::<1>(
                        query, min, delta, &mut sse,
                    ),
                    2 => encode_simd::x86::encode_scalar_query_u128_sse2::<2>(
                        query, min, delta, &mut sse,
                    ),
                    4 => encode_simd::x86::encode_scalar_query_u128_sse2::<4>(
                        query, min, delta, &mut sse,
                    ),
                    8 => encode_simd::x86::encode_scalar_query_u128_sse2::<8>(
                        query, min, delta, &mut sse,
                    ),
                    _ => unreachable!(),
                }
            }
            assert_eq!(
                sse,
                expected,
                "u128 SSE2 mismatch (len={}, bits={bits_count})",
                query.len(),
            );
            assert_eq!(
                unsafe { encode_simd::x86::max_abs_sse2(query) }.to_bits(),
                max_abs.to_bits(),
            );
            if is_x86_feature_detected!("avx2") {
                assert_eq!(
                    unsafe { encode_simd::x86::max_abs_avx2(query) }.to_bits(),
                    max_abs.to_bits(),
                );
            }
        }
    }

    fn assert_all_scalar_backends_match_u8(query: &[f32], bits_count: usize, expected: &[u8]) {
        let actual = EncodedVectorsBin::<u8, crate::encoded_storage::TestEncodedStorage>::_encode_scalar_query_vector(
            query, bits_count,
        )
        .encoded_vector;
        assert_eq!(
            actual,
            expected,
            "u8 dispatch mismatch (len={}, bits={bits_count})",
            query.len(),
        );

        let max_abs = query.iter().map(|x| x.abs()).fold(0.0_f32, f32::max);
        let (min, max) = (-max_abs, max_abs);
        let ranges = (1usize << bits_count) - 1;
        let delta = (max - min) / ranges as f32;
        if query.is_empty() || !(delta > f32::EPSILON && delta.is_finite()) {
            return;
        }

        let mut swar = vec![0u8; expected.len()];
        encode_simd::encode_scalar_query_u8_swar(query, bits_count, min, delta, &mut swar);
        assert_eq!(
            swar,
            expected,
            "u8 SWAR mismatch (len={}, bits={bits_count})",
            query.len(),
        );

        #[cfg(target_arch = "x86_64")]
        if matches!(bits_count, 1 | 2 | 4 | 8) {
            let mut sse = vec![0u8; expected.len()];
            // SAFETY: SSE2 is guaranteed on x86_64.
            unsafe {
                match bits_count {
                    1 => encode_simd::x86::encode_scalar_query_u8_sse2::<1>(
                        query, min, delta, &mut sse,
                    ),
                    2 => encode_simd::x86::encode_scalar_query_u8_sse2::<2>(
                        query, min, delta, &mut sse,
                    ),
                    4 => encode_simd::x86::encode_scalar_query_u8_sse2::<4>(
                        query, min, delta, &mut sse,
                    ),
                    8 => encode_simd::x86::encode_scalar_query_u8_sse2::<8>(
                        query, min, delta, &mut sse,
                    ),
                    _ => unreachable!(),
                }
            }
            assert_eq!(
                sse,
                expected,
                "u8 SSE2 mismatch (len={}, bits={bits_count})",
                query.len(),
            );
        }
    }

    #[test]
    fn test_round_half_away_bias_matches_f32_round() {
        for k in 0u32..=255 {
            let half = k as f32 + 0.5;
            let bits = half.to_bits();
            for offset in -8i32..=8 {
                let x = f32::from_bits(bits.wrapping_add_signed(offset));
                if x >= 0.0 {
                    let expected = x.round() as u8;
                    let actual = (x + encode_simd::ROUND_HALF_AWAY_BIAS) as u8;
                    assert_eq!(
                        actual,
                        expected,
                        "rounding mismatch at x={x} (bits=0x{:08x})",
                        x.to_bits(),
                    );
                }
            }
        }
        assert_eq!(encode_simd::quantize_scalar_u8(f32::NAN, -1.0, 0.1), 0);
        assert_eq!((0.0_f32 + encode_simd::ROUND_HALF_AWAY_BIAS) as u8, 0);
        assert_eq!((-0.0_f32 + encode_simd::ROUND_HALF_AWAY_BIAS) as u8, 0);
    }

    #[test]
    fn test_scalar_query_encode_edge_cases() {
        let dims = [
            0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257,
            384, 768, 1536, 3072,
        ];
        for &dim in &dims {
            let edge_vectors: Vec<Vec<f32>> = vec![
                vec![0.0; dim],
                vec![-0.0; dim],
                vec![1.0; dim],
                vec![-1.0; dim],
                vec![f32::MIN_POSITIVE; dim],
                vec![1e-9; dim],
                vec![f32::MAX; dim],
                vec![f32::MAX / 2.0; dim],
                vec![f32::MAX / 4.0; dim],
                vec![-f32::MAX / 4.0; dim],
                (0..dim)
                    .map(|i| match i % 7 {
                        0 => -1.0,
                        1 => 1.0,
                        2 => 0.0,
                        3 => -0.0,
                        4 => f32::NAN,
                        5 => f32::MIN_POSITIVE,
                        _ => -f32::MIN_POSITIVE,
                    })
                    .collect(),
                (0..dim)
                    .map(|i| if i == 0 { f32::INFINITY } else { 0.5 })
                    .collect(),
                (0..dim)
                    .map(|i| if i == 0 { f32::NEG_INFINITY } else { -0.5 })
                    .collect(),
                // Explicitly hit exact half-integer and `0.49999997` boundaries for 4-bit/8-bit.
                (0..dim)
                    .map(|i| {
                        let max_v = 15.0_f32;
                        if i == 0 {
                            max_v
                        } else if i % 3 == 0 {
                            -max_v + 2.0 * encode_simd::ROUND_HALF_AWAY_BIAS
                        } else if i % 3 == 1 {
                            -max_v + 1.0
                        } else {
                            -max_v + ((i % 30) as f32)
                        }
                    })
                    .collect(),
            ];

            for query in &edge_vectors {
                for bits_count in [1, 2, 3, 4, 5, 6, 7, 8] {
                    let expected_u128 = reference_encode_scalar_query::<u128>(query, bits_count);
                    assert_all_scalar_backends_match_u128(query, bits_count, &expected_u128);
                    let expected_u8 = reference_encode_scalar_query::<u8>(query, bits_count);
                    assert_all_scalar_backends_match_u8(query, bits_count, &expected_u8);
                }
            }
        }
    }

    #[test]
    fn test_scalar_query_encode_fuzz_matches_reference() {
        let mut rng = StdRng::seed_from_u64(0xB17E_5C41);
        let special = [
            0.0,
            -0.0,
            f32::NAN,
            f32::MIN_POSITIVE,
            -f32::MIN_POSITIVE,
            f32::EPSILON,
            -f32::EPSILON,
            0.5,
            -0.5,
            encode_simd::ROUND_HALF_AWAY_BIAS,
            -encode_simd::ROUND_HALF_AWAY_BIAS,
        ];
        let fixed_dims = [
            1, 7, 15, 31, 32, 33, 63, 64, 127, 128, 129, 384, 768, 1536, 3072,
        ];

        // 10,000+ randomized vectors across dims, distributions, bits_count, and u128/u8.
        let mut checked = 0usize;
        for trial in 0..2560usize {
            let dim = if trial < fixed_dims.len() * 16 {
                fixed_dims[trial % fixed_dims.len()]
            } else {
                rng.random_range(1..=400)
            };
            let mode = trial % 4;
            let scale = match mode {
                0 => 1.0,
                1 => 1e-4,
                2 => 1e4,
                _ => 10.0,
            };
            let query: Vec<f32> = (0..dim)
                .map(|_| {
                    if mode == 3 && rng.random_range(0..16) == 0 {
                        special[rng.random_range(0..special.len())]
                    } else {
                        rng.random_range(-scale..scale)
                    }
                })
                .collect();

            for bits_count in [1, 2, 4, 8] {
                let expected_u128 = reference_encode_scalar_query::<u128>(&query, bits_count);
                assert_all_scalar_backends_match_u128(&query, bits_count, &expected_u128);
                let expected_u8 = reference_encode_scalar_query::<u8>(&query, bits_count);
                assert_all_scalar_backends_match_u8(&query, bits_count, &expected_u8);
                checked += 1;
            }
        }
        assert!(checked >= 10_000);
    }

    #[test]
    fn test_encode_one_bit_all_backends_match_reference() {
        let mut rng = StdRng::seed_from_u64(0x1B17_C0DE);
        let special = [
            0.0,
            -0.0,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MIN_POSITIVE,
            -f32::MIN_POSITIVE,
        ];
        for dim in [
            0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 127, 128, 129, 384, 768, 1536, 3072,
        ] {
            for trial in 0..8 {
                let vector: Vec<f32> = (0..dim)
                    .map(|_| {
                        if trial % 2 == 0 && rng.random_range(0..4) == 0 {
                            special[rng.random_range(0..special.len())]
                        } else {
                            rng.random_range(-1.0..1.0)
                        }
                    })
                    .collect();

                let expected_bits = reference_bits(&vector, &None, Encoding::OneBit);

                let u128_len = u128::get_storage_size(dim.max(1));
                let mut ref_u128 = vec![0u128; u128_len];
                for (i, &bit) in expected_bits.iter().enumerate() {
                    ref_u128[i / 128] |= u128::from(bit) << (i % 128);
                }
                let encoded_u128 =
                    EncodedBinVector::<u128>::encode(&vector, &None, Encoding::OneBit);
                assert_eq!(encoded_u128.encoded_vector, ref_u128);

                let mut scalar_u128 = vec![0u128; u128_len];
                encode_simd::encode_one_bit_u128_scalar(&vector, &mut scalar_u128);
                assert_eq!(scalar_u128, ref_u128);

                let u8_len = u8::get_storage_size(dim.max(1));
                let mut ref_u8 = vec![0u8; u8_len];
                for (i, &bit) in expected_bits.iter().enumerate() {
                    ref_u8[i / 8] |= u8::from(bit) << (i % 8);
                }
                let encoded_u8 = EncodedBinVector::<u8>::encode(&vector, &None, Encoding::OneBit);
                assert_eq!(encoded_u8.encoded_vector, ref_u8);

                let mut scalar_u8 = vec![0u8; u8_len];
                encode_simd::encode_one_bit_u8_scalar(&vector, &mut scalar_u8);
                assert_eq!(scalar_u8, ref_u8);

                #[cfg(target_arch = "x86_64")]
                {
                    let mut sse_u128 = vec![0u128; u128_len];
                    unsafe { encode_simd::x86::encode_one_bit_u128_sse2(&vector, &mut sse_u128) };
                    assert_eq!(sse_u128, ref_u128);

                    let mut sse_u8 = vec![0u8; u8_len];
                    unsafe { encode_simd::x86::encode_one_bit_u8_sse2(&vector, &mut sse_u8) };
                    assert_eq!(sse_u8, ref_u8);
                }
            }
        }
    }
}
