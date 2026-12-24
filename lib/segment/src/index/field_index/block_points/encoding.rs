//! One list of points: what a point adds to the one before it, packed, or a bit for every point
//! between the first and the last, whichever is shorter.
//!
//! ```text
//! offset  size  field
//!      0     4  encoding (u32): 0 is packed, 1 is bits
//!      4     4  number of points (u32)
//!      8     4  packed: the first point; bits: the point of the first bit, a multiple of 64
//!     12     -  packed: for every 128 points a byte with the width of a difference, and
//!               the differences; bits: words of 64 bits
//! ```
//!
//! All numbers are little-endian.

use bitpacking::{BitPacker as _, BitPacker4x};
use common::types::PointOffsetType;

use crate::common::operation_error::{OperationError, OperationResult};

const HEADER_SIZE: usize = 3 * size_of::<u32>();
const WORD_BITS: u32 = u64::BITS;

/// Points packed together.
const PACK_LEN: usize = BitPacker4x::BLOCK_LEN;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Packed,
    Bits,
}

impl From<Encoding> for u32 {
    fn from(encoding: Encoding) -> Self {
        match encoding {
            Encoding::Packed => 0,
            Encoding::Bits => 1,
        }
    }
}

impl TryFrom<u32> for Encoding {
    type Error = OperationError;

    fn try_from(value: u32) -> OperationResult<Self> {
        match value {
            0 => Ok(Encoding::Packed),
            1 => Ok(Encoding::Bits),
            _ => Err(corrupted("unknown encoding")),
        }
    }
}

fn corrupted(reason: &str) -> OperationError {
    OperationError::service_error(format!(
        "Corrupted list of points in a payload index: {reason}"
    ))
}

/// Appends the list of `points`, ascending and without repeats, to `out`.
pub(super) fn encode(points: &[PointOffsetType], out: &mut Vec<u8>) {
    let (Some(&first), Some(&last)) = (points.first(), points.last()) else {
        write_header(Encoding::Packed, 0, 0, out);
        return;
    };
    debug_assert!(points.is_sorted_by(|a, b| a < b));

    let packer = BitPacker4x::new();
    let mut widths = Vec::with_capacity(points.len().div_ceil(PACK_LEN));
    let mut before = first;
    for pack in packs(points) {
        widths.push(packer.num_bits_sorted(before, &pack));
        before = pack[PACK_LEN - 1];
    }
    let packed_size: usize = widths.iter().map(|&width| 1 + packed_len(width)).sum();
    let words = first / WORD_BITS..last / WORD_BITS + 1;

    if words.len() * size_of::<u64>() < packed_size {
        write_header(Encoding::Bits, points.len(), words.start * WORD_BITS, out);
        let mut bits = vec![0u64; words.len()];
        for &point in points {
            bits[(point / WORD_BITS - words.start) as usize] |= 1 << (point % WORD_BITS);
        }
        out.extend(bits.into_iter().flat_map(u64::to_le_bytes));
        return;
    }

    write_header(Encoding::Packed, points.len(), first, out);
    let mut before = first;
    for (pack, width) in packs(points).zip(widths) {
        out.push(width);
        let start = out.len();
        out.resize(start + packed_len(width), 0);
        packer.compress_sorted(before, &pack, &mut out[start..], width);
        before = pack[PACK_LEN - 1];
    }
}

/// `points` in full packs: the last one is filled up with its last point.
fn packs(points: &[PointOffsetType]) -> impl Iterator<Item = [PointOffsetType; PACK_LEN]> + '_ {
    points.chunks(PACK_LEN).map(|chunk| {
        let mut pack = [chunk[chunk.len() - 1]; PACK_LEN];
        pack[..chunk.len()].copy_from_slice(chunk);
        pack
    })
}

fn packed_len(width: u8) -> usize {
    BitPacker4x::compressed_block_size(width)
}

fn write_header(encoding: Encoding, count: usize, first: PointOffsetType, out: &mut Vec<u8>) {
    for field in [u32::from(encoding), count as u32, first] {
        out.extend(field.to_le_bytes());
    }
}

/// Passes the points of the list `bytes`, ascending, to `f` in parts.
pub(super) fn decode(
    bytes: &[u8],
    mut f: impl FnMut(&mut [PointOffsetType]),
) -> OperationResult<()> {
    let Some((header, mut rest)) = bytes.split_at_checked(HEADER_SIZE) else {
        return Err(corrupted("no header"));
    };
    let field = |place: usize| {
        let from = place * size_of::<u32>();
        u32::from_le_bytes([
            header[from],
            header[from + 1],
            header[from + 2],
            header[from + 3],
        ])
    };
    let encoding = Encoding::try_from(field(0))?;
    let (count, first) = (field(1) as usize, field(2));

    let mut pack = [0; PACK_LEN];
    let mut left = count;
    match encoding {
        Encoding::Packed => {
            let packer = BitPacker4x::new();
            let mut before = first;
            while left > 0 {
                let (&width, tail) = rest.split_first().ok_or_else(|| corrupted("too short"))?;
                if u32::from(width) > u32::BITS {
                    return Err(corrupted("too wide a difference"));
                }
                let (packed, tail) = tail
                    .split_at_checked(packed_len(width))
                    .ok_or_else(|| corrupted("too short"))?;
                packer.decompress_sorted(before, packed, &mut pack, width);
                before = pack[PACK_LEN - 1];
                let filled = left.min(PACK_LEN);
                f(&mut pack[..filled]);
                left -= filled;
                rest = tail;
            }
        }
        Encoding::Bits => {
            let (words, tail) = rest.as_chunks::<{ size_of::<u64>() }>();
            let end = u64::from(first) + rest.len() as u64 * u64::from(u8::BITS);
            if !tail.is_empty() || end > 1 << u32::BITS {
                return Err(corrupted("wrong size"));
            }
            let mut start = first;
            for &word in words {
                let mut word = u64::from_le_bytes(word);
                let filled = word.count_ones() as usize;
                for point in &mut pack[..filled] {
                    *point = start + word.trailing_zeros();
                    word &= word - 1;
                }
                f(&mut pack[..filled]);
                left = left.wrapping_sub(filled);
                // Past the last word there may be no more ids
                start = start.wrapping_add(WORD_BITS);
            }
            if left != 0 {
                return Err(corrupted("wrong number of points"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rand::prelude::StdRng;
    use rand::{RngExt as _, SeedableRng as _};

    use super::*;

    fn encoded(points: &[PointOffsetType]) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode(points, &mut bytes);
        bytes
    }

    fn decoded(bytes: &[u8]) -> OperationResult<Vec<PointOffsetType>> {
        let mut points = Vec::new();
        decode(bytes, |part| points.extend_from_slice(part))?;
        Ok(points)
    }

    #[test]
    fn a_list_is_read_as_it_was_written() {
        let mut rng = StdRng::seed_from_u64(42);
        for total in [1, 63, 64, 65, 1_000, 100_000, u32::MAX] {
            for count in [0, 1, 2, 127, 128, 129, 1_000, 5_000] {
                let mut points: Vec<PointOffsetType> =
                    (0..count).map(|_| rng.random_range(0..total)).collect();
                points.sort_unstable();
                points.dedup();
                let bytes = encoded(&points);
                assert_eq!(decoded(&bytes).unwrap(), points, "{count} of {total}");
            }
        }
        let last = (u32::MAX - 1_000..=u32::MAX).collect();
        for points in [vec![0, u32::MAX], (0..10_000).collect(), last] {
            assert_eq!(decoded(&encoded(&points)).unwrap(), points);
        }
    }

    #[test]
    fn a_list_takes_the_shorter_form() {
        // Every third point: 3 bits a point, against 2 for a difference
        let dense: Vec<PointOffsetType> = (0..12_800).map(|point| point * 3).collect();
        assert!(encoded(&dense).len() < 12_800 * 2 / 8 + 200);
        // Three of four points: 1.33 bits a point
        let denser: Vec<PointOffsetType> = (0..12_800).filter(|point| point % 4 != 0).collect();
        assert!(encoded(&denser).len() <= HEADER_SIZE + 12_800 / 8);
        let sparse: Vec<PointOffsetType> = (0..1_024).map(|point| point * 9_000).collect();
        assert!(encoded(&sparse).len() < 1_024 * 2);
    }

    #[test]
    fn a_damaged_list_is_an_error() {
        let sparse: Vec<PointOffsetType> = (0..1_000).map(|point| point * 100).collect();
        let dense: Vec<PointOffsetType> = (0..1_000).filter(|point| point % 5 != 0).collect();
        for points in [sparse, dense] {
            let bytes = encoded(&points);
            for len in [0, HEADER_SIZE - 1, HEADER_SIZE, bytes.len() - 1] {
                assert!(decoded(&bytes[..len]).is_err(), "{len} bytes");
            }
            let mut wrong = bytes.clone();
            wrong[0] = 7;
            assert!(decoded(&wrong).is_err());
        }
    }
}
