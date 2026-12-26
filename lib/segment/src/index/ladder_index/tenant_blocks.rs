//! Which points of a segment belong to the same tenant.

use std::ops::Range;

use ahash::AHashSet;
use common::types::PointOffsetType;

use crate::common::operation_error::OperationResult;
use crate::index::struct_payload_index::StructPayloadIndex;
use crate::segment_constructor::segment_builder::SegmentBuilder;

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
