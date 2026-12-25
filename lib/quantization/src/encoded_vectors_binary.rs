use std::alloc::Layout;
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

    /// ORs `bit` into bit `index` of the words viewed as `encoded_bytes`, without branching on
    /// it: the bits of a vector are close to random, so a branch would be mispredicted on about
    /// every other one. A `false` bit never clears a set one, so the buffer must start zeroed.
    /// The 1.5-bit encoding relies on the OR to merge two values into one shared bit.
    ///
    /// The bit is set in its byte rather than in its word: shifting a `u128` by a variable
    /// amount takes several instructions and a read-modify-write of both of its halves, while
    /// shifting a byte takes one.
    #[inline(always)]
    fn set_bit(encoded_bytes: &mut [u8], index: usize, bit: bool) {
        encoded_bytes[Self::byte_index(index)] |= u8::from(bit) << (index % u8::BITS as usize);
    }

    /// Index of the byte that holds bit `index` of the words, in their byte view.
    #[inline(always)]
    fn byte_index(index: usize) -> usize {
        let byte_bits = u8::BITS as usize;
        if cfg!(target_endian = "little") {
            // Byte `k` of a word holds its bits `8k..8k + 8`, so the words are one bit string.
            index / byte_bits
        } else {
            // Bytes are stored from the most significant one.
            let word_size = std::mem::size_of::<TBitsStoreType>();
            let word_bits = byte_bits * word_size;
            let byte_in_word = (index % word_bits) / byte_bits;
            (index / word_bits) * word_size + (word_size - 1 - byte_in_word)
        }
    }

    fn encode_one_bit_vector(vector: &[f32], encoded_vector: &mut [TBitsStoreType]) {
        let encoded_bytes: &mut [u8] = bytemuck::cast_slice_mut(encoded_vector);
        for (i, &v) in vector.iter().enumerate() {
            // flag is true if the value is positive
            // It's expected that the vector value is in range [-1; 1]
            Self::set_bit(encoded_bytes, i, v > 0.0);
        }
    }

    fn encode_two_bits_vector(
        vector: &[f32],
        encoded_vector: &mut [TBitsStoreType],
        vector_stats: &Option<VectorStats>,
    ) {
        let encoded_bytes: &mut [u8] = bytemuck::cast_slice_mut(encoded_vector);
        for i in 0..vector.len() {
            let value = vector[i];
            let stats = vector_stats.as_ref().map(|stats| &stats.elements_stats[i]);
            let (b1, b2) = Self::encode_two_bits_value(value, stats);
            Self::set_bit(encoded_bytes, i, b1);
            Self::set_bit(encoded_bytes, vector.len() + i, b2);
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
        let encoded_bytes: &mut [u8] = bytemuck::cast_slice_mut(encoded_vector);
        for i in 0..vector.len() {
            let value = vector[i];
            let stats = vector_stats.as_ref().map(|stats| &stats.elements_stats[i]);
            let (b1, b2) = Self::encode_two_bits_value(value, stats);
            Self::set_bit(encoded_bytes, i, b1);
            Self::set_bit(encoded_bytes, vector.len() + i / 2, b2);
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

        let max_abs_value = query.iter().map(|x| x.abs()).fold(0.0, f32::max);
        let (min, max) = (-max_abs_value, max_abs_value);

        let ranges = (1usize << bits_count) - 1;
        let delta = (max - min) / ranges as f32;

        let storage_bits_count = std::mem::size_of::<TBitsStoreType>() * u8::BITS as usize;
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
                let quantized = TBitsStoreType::from_usize(quantized).unwrap_or_default();
                for b in 0..bits_count {
                    let bit_value = ((quantized >> b) & TBitsStoreType::one()) << shift;
                    encoded_query[bits_count * chunk_index + b] |= bit_value;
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
}
