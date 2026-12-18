//! File format of [`ValuesCounts`]: the in-memory layout as is, so reading it is
//! a copy and a validation pass, with no decoding.
//!
//! ```text
//! u32 version | u32 points | u32 width
//! | u32 dictionary len | u32 count × dictionary len
//! | u32 exceptions | (u32 point, u32 count) × exceptions, by point
//! | codes: `width` bits per point, little-endian, to the next byte
//! ```
//!
//! All integers are little-endian.

use std::collections::BTreeMap;

use super::VALUES_COUNTS_FILE;
use super::counts::{MAX_WIDTH, PADDING, ValuesCounts, packed_len};
use crate::common::operation_error::{OperationError, OperationResult};

/// Version of the [`VALUES_COUNTS_FILE`] format.
const FORMAT_VERSION: u32 = 1;

impl ValuesCounts {
    pub(super) fn to_bytes(&self) -> Vec<u8> {
        let Self {
            points,
            width,
            codes,
            dictionary,
            exceptions,
            histogram: _, // Derived from the codes
        } = self;
        let codes = &codes[..packed_len(*points, *width)];

        let mut bytes = Vec::with_capacity(
            5 * size_of::<u32>()
                + dictionary.len() * size_of::<u32>()
                + exceptions.len() * 2 * size_of::<u32>()
                + codes.len(),
        );
        for value in [FORMAT_VERSION, *points, *width, dictionary.len() as u32] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        for count in dictionary {
            bytes.extend_from_slice(&count.to_le_bytes());
        }
        bytes.extend_from_slice(&(exceptions.len() as u32).to_le_bytes());
        for (point, count) in exceptions {
            bytes.extend_from_slice(&point.to_le_bytes());
            bytes.extend_from_slice(&count.to_le_bytes());
        }
        bytes.extend_from_slice(codes);
        bytes
    }

    pub(super) fn from_bytes(bytes: &[u8]) -> OperationResult<Self> {
        let invalid = |what: &str| {
            OperationError::service_error(format!("Invalid {VALUES_COUNTS_FILE}: {what}"))
        };
        let mut reader = Reader { bytes };
        let mut read_u32 = || reader.u32().ok_or_else(|| invalid("truncated"));

        let version = read_u32()?;
        if version != FORMAT_VERSION {
            return Err(invalid(&format!("unknown version {version}")));
        }
        let points = read_u32()?;
        let width = read_u32()?;
        if width > MAX_WIDTH {
            return Err(invalid(&format!("width {width}")));
        }

        let dictionary_len = read_u32()? as usize;
        // The escape code must fit too, if used
        if dictionary_len as u64 > 1u64 << width {
            return Err(invalid("dictionary larger than its codes"));
        }
        let dictionary = (0..dictionary_len)
            .map(|_| read_u32())
            .collect::<OperationResult<Vec<_>>>()?;

        let exceptions_len = read_u32()? as usize;
        if exceptions_len > points as usize {
            return Err(invalid("more exceptions than points"));
        }
        let exceptions = (0..exceptions_len)
            .map(|_| Ok((read_u32()?, read_u32()?)))
            .collect::<OperationResult<Vec<_>>>()?;

        let codes_len = packed_len(points, width);
        if reader.bytes.len() != codes_len {
            return Err(invalid("length of codes"));
        }
        let mut codes = Vec::with_capacity(codes_len + PADDING);
        codes.extend_from_slice(reader.bytes);
        codes.resize(codes_len + PADDING, 0);

        let mut counts = Self {
            points,
            width,
            codes,
            dictionary,
            exceptions,
            histogram: Vec::new(),
        };
        counts.histogram = counts
            .validated_histogram()
            .map_err(|what| invalid(&what))?;
        Ok(counts)
    }

    /// Check that every code is in the dictionary or the escape code, and that
    /// the points with the escape code are exactly the exceptions. Returns the
    /// histogram of the counts.
    fn validated_histogram(&self) -> Result<Vec<(u32, usize)>, String> {
        let escape = self.dictionary.len() as u32;
        let mut code_points = vec![0usize; self.dictionary.len()];
        let mut exceptions = self.exceptions.iter();
        let mut histogram: BTreeMap<u32, usize> = BTreeMap::new();

        for point in 0..self.points {
            let code = self.code(point);
            if let Some(code_points) = code_points.get_mut(code as usize) {
                *code_points += 1;
            } else if code == escape {
                match exceptions.next() {
                    Some(&(exception_point, count)) if exception_point == point => {
                        *histogram.entry(count).or_default() += 1;
                    }
                    Some(_) | None => return Err(format!("no exception for point {point}")),
                }
            } else {
                return Err(format!("code {code} of point {point}"));
            }
        }
        if exceptions.next().is_some() {
            return Err("exception of a point without the escape code".to_string());
        }

        for (&count, points) in self.dictionary.iter().zip(code_points) {
            *histogram.entry(count).or_default() += points;
        }
        Ok(histogram
            .into_iter()
            .filter(|&(_, points)| points > 0)
            .collect())
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    fn u32(&mut self) -> Option<u32> {
        let (value, rest) = self.bytes.split_first_chunk::<4>()?;
        self.bytes = rest;
        Some(u32::from_le_bytes(*value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_trip() {
        let counts: Vec<u32> = (0..1000)
            .map(|i| match i % 100 {
                0 => 300 + i,
                1..=10 => 0,
                _ => 1 + i % 3,
            })
            .collect();
        let encoded = ValuesCounts::from_counts(&counts);
        assert!(!encoded.exceptions.is_empty());

        let bytes = encoded.to_bytes();
        assert_eq!(ValuesCounts::from_bytes(&bytes).unwrap(), encoded);
        assert!(ValuesCounts::from_bytes(&bytes[..bytes.len() - 1]).is_err());

        // An exception moved to another point
        let mut wrong_exception = bytes.clone();
        let header = 4 * size_of::<u32>() + encoded.dictionary.len() * size_of::<u32>();
        let first_exception = header + size_of::<u32>();
        wrong_exception[first_exception] ^= 1;
        assert!(ValuesCounts::from_bytes(&wrong_exception).is_err());

        for counts in [&[][..], &[5; 10], &[0, u32::MAX, 2]] {
            let encoded = ValuesCounts::from_counts(counts);
            assert_eq!(
                ValuesCounts::from_bytes(&encoded.to_bytes()).unwrap(),
                encoded,
            );
        }
    }
}
