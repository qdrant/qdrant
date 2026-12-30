//! In-memory layout of [`ValuesCounts`]: a dictionary code per point, bit-packed.
//!
//! A field has few distinct counts, usually skewed to a handful of them: a
//! scalar field has counts 0 and 1, tags 0 to a dozen, a fixed-size array one.
//! So each point gets a code into a dictionary of distinct counts, packed at the
//! smallest width that fits the dictionary. Rare counts that would widen every
//! code are listed apart instead, as exceptions, when that is smaller.
//!
//! This keeps what a condition needs cheap:
//! - checking a point is a read of its code and a lookup in a per-condition
//!   table of matching codes, with no per-condition allocation over the points;
//! - the number of matching points is a sum over the distinct counts;
//! - the matching points are a scan of the codes, in point order.
//!
//! And memory bounded by the entropy of the field, roughly: 1M points take 125 KB
//! for a scalar field (1 bit per point), 375 KB for 0 to 6 tags (3 bits), and the
//! codes of exceptions cost 8 bytes each.

use std::collections::HashMap;

use common::types::PointOffsetType;

use crate::types::ValuesCount;

/// Widest code. Enough for one dictionary entry per point.
pub(super) const MAX_WIDTH: u32 = u32::BITS;

/// Bytes past the codes, so that any code can be read as an unaligned `u64`.
pub(super) const PADDING: usize = size_of::<u64>();

/// The per-point counts of a field, see the [module](self) docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValuesCounts {
    /// Number of points with a count; points past it have count 0.
    pub(super) points: u32,
    /// Bits per code, `0..=MAX_WIDTH`.
    pub(super) width: u32,
    /// Codes of the points, `width` bits each, little-endian, then [`PADDING`].
    pub(super) codes: Vec<u8>,
    /// The count of each code. Code `dictionary.len()` is the escape code: the
    /// count is in `exceptions`.
    pub(super) dictionary: Vec<u32>,
    /// `(point, count)` of points with the escape code, by point.
    pub(super) exceptions: Vec<(PointOffsetType, u32)>,
    /// `(count, number of points)` for every distinct count, by count.
    pub(super) histogram: Vec<(u32, usize)>,
}

impl ValuesCounts {
    /// Encode `counts`, the count of each point.
    pub fn from_counts(counts: &[u32]) -> Self {
        let points = u32::try_from(counts.len()).unwrap_or(u32::MAX);
        let counts = &counts[..points as usize];

        let mut frequencies: HashMap<u32, usize> = HashMap::new();
        for &count in counts {
            *frequencies.entry(count).or_default() += 1;
        }
        // Most frequent first, so a dictionary of `n` entries covers the most points
        let mut by_frequency: Vec<(u32, usize)> = frequencies.into_iter().collect();
        by_frequency.sort_unstable_by(|(count_a, freq_a), (count_b, freq_b)| {
            freq_b.cmp(freq_a).then(count_a.cmp(count_b))
        });

        let (width, dictionary_len) = choose_layout(counts.len(), &by_frequency);
        let dictionary: Vec<u32> = by_frequency[..dictionary_len]
            .iter()
            .map(|&(count, _)| count)
            .collect();
        let code_of: HashMap<u32, u32> = dictionary
            .iter()
            .enumerate()
            .map(|(code, &count)| (count, code as u32))
            .collect();
        let escape = dictionary.len() as u32;

        let mut codes = vec![0u8; packed_len(points, width) + PADDING];
        let mut exceptions = Vec::new();
        for (point, &count) in counts.iter().enumerate() {
            let code = match code_of.get(&count) {
                Some(&code) => code,
                None => {
                    exceptions.push((point as PointOffsetType, count));
                    escape
                }
            };
            write_code(&mut codes, width, point, code);
        }

        let mut histogram = by_frequency;
        histogram.sort_unstable();

        Self {
            points,
            width,
            codes,
            dictionary,
            exceptions,
            histogram,
        }
    }

    /// The count of `point`.
    pub fn count(&self, point: PointOffsetType) -> u32 {
        if point >= self.points {
            return 0;
        }
        let code = self.code(point);
        match self.dictionary.get(code as usize) {
            Some(&count) => count,
            None => self.exception(point),
        }
    }

    /// Checker of `values_count` against the counts.
    pub fn matcher(&self, values_count: &ValuesCount) -> ValuesCountMatcher<'_> {
        let mut matching_codes: Vec<bool> = self
            .dictionary
            .iter()
            .map(|&count| values_count.check_count(count as usize))
            .collect();
        // The escape code: exceptions are checked apart
        matching_codes.push(false);
        ValuesCountMatcher {
            counts: self,
            values_count: *values_count,
            matching_codes,
        }
    }

    /// Number of points whose count matches `values_count`.
    pub fn count_matching(&self, values_count: &ValuesCount) -> usize {
        self.histogram
            .iter()
            .filter(|&&(count, _)| values_count.check_count(count as usize))
            .map(|&(_, points)| points)
            .sum()
    }

    /// The points whose count matches `values_count`, in order.
    pub fn matching_points(&self, values_count: &ValuesCount) -> MatchingPoints<'_> {
        MatchingPoints {
            matcher: self.matcher(values_count),
            next_start: 0,
            next_exception: 0,
            block_start: 0,
            block: 0,
        }
    }

    #[inline]
    pub(super) fn code(&self, point: PointOffsetType) -> u32 {
        read_code(&self.codes, self.width, point as usize)
    }

    fn exception(&self, point: PointOffsetType) -> u32 {
        match self
            .exceptions
            .binary_search_by_key(&point, |&(point, _)| point)
        {
            Ok(pos) => self.exceptions[pos].1,
            // Validated when decoded: every escape code has an exception
            Err(_) => {
                debug_assert!(false, "no exception for point {point}");
                0
            }
        }
    }
}

/// [`ValuesCount`] checker over [`ValuesCounts`], with the matching codes
/// computed once per condition.
pub struct ValuesCountMatcher<'a> {
    counts: &'a ValuesCounts,
    values_count: ValuesCount,
    /// Whether the count of each dictionary code matches, then `false` for the
    /// escape code.
    matching_codes: Vec<bool>,
}

impl ValuesCountMatcher<'_> {
    pub fn check(&self, point: PointOffsetType) -> bool {
        let counts = self.counts;
        if point >= counts.points {
            return self.values_count.check_count(0);
        }
        let code = counts.code(point) as usize;
        if code == counts.dictionary.len() {
            return self
                .values_count
                .check_count(counts.exception(point) as usize);
        }
        self.matching_codes.get(code).copied().unwrap_or(false)
    }

    /// Which of the up to 64 points from `start`, below `end`, have a matching
    /// dictionary code, as bits from the lowest. Exceptions are left out.
    ///
    /// Without a branch on whether a point matches: about half of the points
    /// match a typical condition, and the mispredicted branches of a plain
    /// `filter` would cost several times the check itself.
    #[inline]
    fn block(&self, start: PointOffsetType, end: PointOffsetType) -> u64 {
        let ValuesCounts {
            points: _,
            width,
            codes,
            dictionary: _,
            exceptions: _, // Checked apart
            histogram: _,
        } = self.counts;
        let mask = (1u64 << width) - 1;
        let mut bit = start as usize * *width as usize;
        let mut block = 0;
        for offset in 0..end - start {
            let code = (read_word(codes, bit) & mask) as usize;
            let matches = self.matching_codes.get(code).copied().unwrap_or(false);
            block |= u64::from(matches) << offset;
            bit += *width as usize;
        }
        block
    }
}

/// Iterator of [`ValuesCounts::matching_points`]: checks blocks of 64 points and
/// yields the matching ones of each.
pub struct MatchingPoints<'a> {
    matcher: ValuesCountMatcher<'a>,
    /// First point of the next block to check.
    next_start: u64,
    /// Index of the first exception at or past `next_start`.
    next_exception: usize,
    /// First point of the current block.
    block_start: PointOffsetType,
    /// Matching points of the current block not yielded yet, as bits from the
    /// lowest.
    block: u64,
}

impl MatchingPoints<'_> {
    /// Check the next block. `false` if there are no more points.
    fn next_block(&mut self) -> bool {
        let matcher = &self.matcher;
        let points = u64::from(matcher.counts.points);
        if self.next_start >= points {
            return false;
        }
        let end = (self.next_start + u64::from(u64::BITS)).min(points);
        // Below `points`, a `u32`
        let (start, end) = (self.next_start as PointOffsetType, end as PointOffsetType);

        let mut block = matcher.block(start, end);
        let exceptions = &matcher.counts.exceptions;
        while let Some(&(point, count)) = exceptions.get(self.next_exception)
            && point < end
        {
            if matcher.values_count.check_count(count as usize) {
                block |= 1 << (point - start);
            }
            self.next_exception += 1;
        }

        self.block_start = start;
        self.block = block;
        self.next_start = u64::from(end);
        true
    }
}

impl Iterator for MatchingPoints<'_> {
    type Item = PointOffsetType;

    fn next(&mut self) -> Option<PointOffsetType> {
        while self.block == 0 {
            if !self.next_block() {
                return None;
            }
        }
        let offset = self.block.trailing_zeros();
        self.block &= self.block - 1;
        Some(self.block_start + offset)
    }
}

/// Width of the codes and number of dictionary entries that take the least
/// memory for points with counts of `by_frequency`, most frequent first.
///
/// With `width` bits, either all counts fit in the dictionary, or
/// `2^width - 1` of them do and the escape code takes the rest as exceptions.
fn choose_layout(points: usize, by_frequency: &[(u32, usize)]) -> (u32, usize) {
    const EXCEPTION_BITS: usize = 2 * u32::BITS as usize;

    let mut best = (MAX_WIDTH, by_frequency.len(), usize::MAX);
    let mut covered = 0; // Points with a count among the first `dictionary_len`
    let mut dictionary_len = 0;
    for width in 0..=MAX_WIDTH {
        let codes = 1usize << width;
        let codes_bits = points.saturating_mul(width as usize);
        if by_frequency.len() <= codes {
            // Everything fits, and wider codes only take more
            if codes_bits < best.2 {
                best = (width, by_frequency.len(), codes_bits);
            }
            break;
        }
        // One code is the escape
        while dictionary_len < codes - 1 {
            covered += by_frequency[dictionary_len].1;
            dictionary_len += 1;
        }
        let bits = codes_bits.saturating_add((points - covered).saturating_mul(EXCEPTION_BITS));
        if bits < best.2 {
            best = (width, dictionary_len, bits);
        }
    }
    let (width, dictionary_len, _) = best;
    (width, dictionary_len)
}

/// Bytes of the codes of `points` at `width` bits, without [`PADDING`].
pub(super) fn packed_len(points: u32, width: u32) -> usize {
    (points as usize * width as usize).div_ceil(u8::BITS as usize)
}

#[inline]
fn read_code(codes: &[u8], width: u32, index: usize) -> u32 {
    let mask = (1u64 << width) - 1;
    (read_word(codes, index * width as usize) & mask) as u32
}

/// The bits of `codes` from `bit` on, at least 57 of them: any code that starts
/// at `bit` is within them, as `width <= 32`. Relies on the [`PADDING`].
#[inline]
fn read_word(codes: &[u8], bit: usize) -> u64 {
    let start = bit / u8::BITS as usize;
    let mut word = [0; size_of::<u64>()];
    word.copy_from_slice(&codes[start..start + size_of::<u64>()]);
    u64::from_le_bytes(word) >> (bit % u8::BITS as usize)
}

fn write_code(codes: &mut [u8], width: u32, index: usize, code: u32) {
    let bit = index * width as usize;
    let start = bit / u8::BITS as usize;
    let word = &mut codes[start..start + size_of::<u64>()];
    let mut value = [0; size_of::<u64>()];
    value.copy_from_slice(word);
    let value = u64::from_le_bytes(value) | (u64::from(code) << (bit % u8::BITS as usize));
    word.copy_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_all(counts: &[u32]) -> ValuesCounts {
        let encoded = ValuesCounts::from_counts(counts);
        for (point, &count) in counts.iter().enumerate() {
            assert_eq!(
                encoded.count(point as PointOffsetType),
                count,
                "point {point}"
            );
        }
        assert_eq!(encoded.count(counts.len() as PointOffsetType), 0);

        for values_count in [
            ValuesCount::from_bounds(0..=0),
            ValuesCount::from_bounds(1..),
            ValuesCount::from_bounds(2..=3),
            ValuesCount::from_bounds(..2),
            ValuesCount::from_bounds(300..),
        ] {
            let expected: Vec<_> = (0..counts.len() as PointOffsetType)
                .filter(|&point| values_count.check_count(counts[point as usize] as usize))
                .collect();
            let matcher = encoded.matcher(&values_count);
            let checked: Vec<_> = (0..counts.len() as PointOffsetType)
                .filter(|&point| matcher.check(point))
                .collect();
            assert_eq!(checked, expected);
            assert_eq!(
                encoded.matching_points(&values_count).collect::<Vec<_>>(),
                expected,
            );
            assert_eq!(encoded.count_matching(&values_count), expected.len());
        }
        encoded
    }

    #[test]
    fn test_layouts() {
        // Nothing
        let empty = check_all(&[]);
        assert_eq!(empty.width, 0);

        // A single count: no bits at all
        let same = check_all(&[768; 100]);
        assert_eq!((same.width, same.exceptions.len()), (0, 0));

        // Scalar field: 1 bit
        let scalar: Vec<u32> = (0..1000).map(|i| u32::from(i % 20 != 0)).collect();
        let scalar = check_all(&scalar);
        assert_eq!((scalar.width, scalar.exceptions.len()), (1, 0));

        // 0 to 6 tags: 3 bits
        let tags: Vec<u32> = (0..1000).map(|i| i % 7).collect();
        let tags = check_all(&tags);
        assert_eq!((tags.width, tags.exceptions.len()), (3, 0));

        // Mostly scalar, with a few long arrays: the arrays are exceptions
        let mostly_scalar: Vec<u32> = (0..1000)
            .map(|i| if i % 100 == 0 { 300 + i } else { 1 })
            .collect();
        let mostly_scalar = check_all(&mostly_scalar);
        assert_eq!(mostly_scalar.width, 1);
        assert_eq!(mostly_scalar.exceptions.len(), 10);

        // Counts up to `u32::MAX`
        check_all(&[0, u32::MAX, 1, u32::MAX - 1, 0]);
    }
}
