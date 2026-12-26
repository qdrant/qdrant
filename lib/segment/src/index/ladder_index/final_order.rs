//! The order of the records in the file of final codes.
//!
//! A search reads the final records of its best candidates. These are neighbors in the leaves, so the
//! records lie in the order of the leaves, and one request takes many of them: at 10M points of 1,024
//! dimensions, 160 requests in place of 400.
//!
//! The points of a tenant have consecutive offsets, and stay together here too: only the points
//! inside a tenant change places.

use std::ops::Range;

use common::types::PointOffsetType;

/// The order a build writes the final records in.
#[derive(Debug, PartialEq, Eq)]
pub struct Places {
    /// The place of every offset.
    pub of_offsets: Vec<u32>,
    /// The offset at every place.
    pub offsets: Vec<PointOffsetType>,
}

impl Places {
    /// Sorts the points of every one of the `blocks` of offsets by their `records`.
    ///
    /// `records` has the own record of every offset, `u32::MAX` for an offset without a point. The
    /// `blocks` are ascending and do not overlap.
    pub fn new(records: &[u32], blocks: &[Range<PointOffsetType>]) -> Self {
        let mut offsets: Vec<PointOffsetType> = (0..records.len() as PointOffsetType).collect();
        for block in blocks {
            offsets[block.start as usize..block.end as usize]
                .sort_unstable_by_key(|&offset| (records[offset as usize], offset));
        }
        let mut of_offsets = vec![0u32; offsets.len()];
        for (place, &offset) in (0u32..).zip(&offsets) {
            of_offsets[offset as usize] = place;
        }
        Self {
            of_offsets,
            offsets,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_are_sorted_by_record() {
        // The points of the second block are not in the order of their records, one has none
        let records = [7, 3, 9, u32::MAX, 1, 5, 0, 2];
        let places = Places::new(&records, &[0..2, 2..6, 6..8]);
        assert_eq!(places.offsets, [1, 0, 4, 5, 2, 3, 6, 7]);
        for (place, &offset) in places.offsets.iter().enumerate() {
            assert_eq!(places.of_offsets[offset as usize] as usize, place);
        }
    }
}
