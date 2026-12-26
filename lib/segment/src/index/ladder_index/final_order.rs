//! The order of the records in the file of final codes.
//!
//! A search reads the final records of its best candidates. These are neighbors in the leaves, so the
//! records lie in the order of the leaves, and one request takes many of them: at 10M points of 1,024
//! dimensions, 160 requests in place of 400.
//!
//! The points of a tenant have consecutive offsets, and stay together here too: only the points
//! inside a tenant change places. Those of a small tenant do not: they are read whole, by offset.

use std::ops::Range;

use ahash::AHashSet;
use common::types::PointOffsetType;
use serde::{Deserialize, Serialize};

use crate::common::operation_error::OperationResult;
use crate::index::struct_payload_index::StructPayloadIndex;
use crate::segment_constructor::segment_builder::SegmentBuilder;

/// Where the final record of a point is.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalOrder {
    /// At its offset. An index of small tenants only, or built before there were places.
    #[default]
    Offsets,
    /// At its place, which is next to its stage codes wherever they are.
    Places,
}

/// The order a build writes the final records in.
#[derive(Debug, PartialEq, Eq)]
pub struct Places {
    /// The place of every offset.
    pub of_offsets: Vec<u32>,
    /// The offset at every place.
    pub offsets: Vec<PointOffsetType>,
    pub sorted: SortedBlocks,
}

impl Places {
    /// Sorts the points of every one of the `blocks` of offsets with more than `kept` points by their
    /// `records`. `None` if there is no such block.
    ///
    /// `records` has the own record of every offset, `u32::MAX` for an offset without a point. The
    /// `blocks` are ascending and do not overlap.
    pub fn new(records: &[u32], blocks: &[Range<PointOffsetType>], kept: usize) -> Option<Self> {
        let sorted: Vec<Range<PointOffsetType>> = blocks
            .iter()
            .filter(|block| block.len() > kept)
            .cloned()
            .collect();
        if sorted.is_empty() {
            return None;
        }
        let mut offsets: Vec<PointOffsetType> = (0..records.len() as PointOffsetType).collect();
        for block in &sorted {
            offsets[block.start as usize..block.end as usize]
                .sort_unstable_by_key(|&offset| (records[offset as usize], offset));
        }
        let mut of_offsets = vec![0u32; offsets.len()];
        for (place, &offset) in (0u32..).zip(&offsets) {
            of_offsets[offset as usize] = place;
        }
        Some(Self {
            of_offsets,
            offsets,
            sorted: SortedBlocks(sorted),
        })
    }
}

/// The blocks of offsets whose final records are not at them, ascending.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SortedBlocks(Vec<Range<PointOffsetType>>);

impl SortedBlocks {
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0
            .iter()
            .flat_map(|block| [block.start.to_le_bytes(), block.end.to_le_bytes()])
            .flatten()
            .collect()
    }

    /// `None` if `bytes` are not blocks of `slots` offsets.
    pub fn from_bytes(bytes: &[u8], slots: usize) -> Option<Self> {
        let (blocks, []) = bytes.as_chunks::<8>() else {
            return None;
        };
        let mut from = 0;
        let blocks = blocks.iter().map(|block| {
            let ([start, end], []) = block.as_chunks::<4>() else {
                return None;
            };
            let (start, end) = (u32::from_le_bytes(*start), u32::from_le_bytes(*end));
            let in_order = from <= start && start < end && end as usize <= slots;
            from = end;
            in_order.then_some(start..end)
        });
        Some(Self(blocks.collect::<Option<_>>()?))
    }

    /// Whether the final records of all `points`, ascending, are at their offsets.
    pub fn leave_out(&self, points: &[PointOffsetType]) -> bool {
        let mut rest = points;
        self.0.iter().all(|block| {
            rest = &rest[rest.partition_point(|&point| point < block.start)..];
            rest.first().is_none_or(|&point| point >= block.end)
        })
    }

    #[cfg(test)]
    pub fn blocks(&self) -> &[Range<PointOffsetType>] {
        &self.0
    }

    pub fn ram_bytes(&self) -> usize {
        let Self(blocks) = self;
        size_of_val(blocks.as_slice())
    }
}

/// The blocks of `slots` offsets whose points have the same tenants, ascending; all of them are one if
/// there are no tenants, or if the points of a tenant are not together.
pub fn blocks_of_tenants(
    payload_index: &StructPayloadIndex,
    slots: usize,
) -> OperationResult<Vec<Range<PointOffsetType>>> {
    let slots = slots as PointOffsetType;
    let everything = || std::iter::once(0..slots).collect();
    let tenants: Vec<_> = payload_index
        .field_indexes
        .iter()
        .filter(|(field, _)| payload_index.is_tenant(field))
        .map(|(_, indexes)| indexes)
        .collect();
    if tenants.is_empty() {
        return Ok(everything());
    }
    let mut blocks: Vec<Range<PointOffsetType>> = Vec::new();
    let mut seen = AHashSet::new();
    let mut last = None;
    for offset in 0..slots {
        // What the points of a segment are sorted by when it is built
        let mut tenant = 0u64;
        for indexes in &tenants {
            tenant = tenant.wrapping_add(SegmentBuilder::ordering_value(offset, indexes)?);
        }
        match blocks.last_mut() {
            Some(block) if last == Some(tenant) => block.end = offset + 1,
            Some(_) | None => {
                if !seen.insert(tenant) {
                    log::debug!("ladder build: the points of a tenant are not together");
                    return Ok(everything());
                }
                blocks.push(offset..offset + 1);
                last = Some(tenant);
            }
        }
    }
    Ok(blocks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_blocks_are_sorted_by_record() {
        // The points of the second block are not in the order of their records, one has none
        let records = [7, 3, 9, u32::MAX, 1, 5, 0, 2];
        let blocks = [0..2, 2..6, 6..8];
        let places = Places::new(&records, &blocks, 2).unwrap();
        assert_eq!(places.offsets, [0, 1, 4, 5, 2, 3, 6, 7]);
        assert_eq!(places.of_offsets, [0, 1, 4, 5, 2, 3, 6, 7]);
        assert_eq!(places.sorted.0, std::slice::from_ref(&(2..6)));

        let places = Places::new(&records, &blocks, 1).unwrap();
        assert_eq!(places.offsets, [1, 0, 4, 5, 2, 3, 6, 7]);
        for (place, &offset) in places.offsets.iter().enumerate() {
            assert_eq!(places.of_offsets[offset as usize] as usize, place);
        }
        assert_eq!(Places::new(&records, &blocks, 4), None);
    }

    #[test]
    fn points_outside_sorted_blocks_are_at_their_offsets() {
        let blocks = SortedBlocks(vec![2..6, 6..8, 20..30]);
        assert!(blocks.leave_out(&[]));
        assert!(blocks.leave_out(&[0, 1, 8, 19, 30, 31]));
        assert!(!blocks.leave_out(&[0, 1, 5]));
        assert!(!blocks.leave_out(&[6]));
        assert!(!blocks.leave_out(&[0, 9, 20]));
        assert!(!blocks.leave_out(&[29, 30]));
        assert!(SortedBlocks::default().leave_out(&[0, 1]));
    }

    #[test]
    fn blocks_are_read_back() {
        let blocks = SortedBlocks(vec![2..6, 6..8, 20..30]);
        let bytes = blocks.to_bytes();
        assert_eq!(bytes.len(), 24);
        assert_eq!(SortedBlocks::from_bytes(&bytes, 30), Some(blocks));
        // More offsets than there are, a part of a block, blocks in no order
        assert_eq!(SortedBlocks::from_bytes(&bytes, 29), None);
        assert_eq!(SortedBlocks::from_bytes(&bytes[..12], 30), None);
        let turned = [&bytes[8..16], &bytes[..8]].concat();
        assert_eq!(SortedBlocks::from_bytes(&turned, 30), None);
        assert_eq!(
            SortedBlocks::from_bytes(&[], 30),
            Some(SortedBlocks::default())
        );
    }
}
