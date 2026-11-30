use bitpacking::BitPacker as _;
use common::types::PointOffsetType;

use super::{BitPackerImpl, CHUNK_SIZE, CompressedPostingListView};
use crate::common::types::Weight;

impl<W: Weight> CompressedPostingListView<'_, W> {
    /// Check that this posting list is well-formed, as search relies on it.
    ///
    /// Posting lists we build are well-formed by construction. A persisted posting list from an
    /// untrusted source, such as a snapshot, must pass this check before it is searched. Batched
    /// search writes scores without bounds checks, which is only sound if the ids are sorted and
    /// end at the stored last id.
    ///
    /// Checks that:
    /// - every chunk is a valid bit-packed block, so it decompresses without panicking
    /// - every chunk starts at its initial id
    /// - ids never decrease, over all chunks followed by the remainders
    /// - the stored last id is the actual last id
    pub fn validate(&self) -> Result<(), &'static str> {
        let bitpacker = BitPackerImpl::new();
        let mut decompressed = [0; CHUNK_SIZE];
        let mut last_id: Option<PointOffsetType> = None;

        for (chunk_index, chunk) in self.chunks.iter().enumerate() {
            // Chunk bytes and bit width, as in `decompress_chunk`
            let start = chunk.offset as usize;
            let end = self
                .chunks
                .get(chunk_index + 1)
                .map_or(self.id_data.len(), |next| next.offset as usize);
            let data = self
                .id_data
                .get(start..end)
                .ok_or("chunk offset out of bounds")?;
            let bits = u8::try_from(data.len() * u8::BITS as usize / CHUNK_SIZE)
                .ok()
                .filter(|&bits| u32::from(bits) <= u32::BITS)
                .filter(|&bits| BitPackerImpl::compressed_block_size(bits) == data.len())
                .ok_or("chunk size is not a valid bit-packed block")?;

            bitpacker.decompress_strictly_sorted(
                chunk.initial.checked_sub(1),
                data,
                &mut decompressed,
                bits,
            );

            if decompressed[0] != chunk.initial {
                return Err("chunk does not start at its initial id");
            }

            // Decompression wraps around on overflow, which shows up as a decreasing id
            if last_id.is_some_and(|last_id| decompressed[0] < last_id) || !decompressed.is_sorted()
            {
                return Err("chunk ids are not sorted");
            }
            last_id = Some(decompressed[CHUNK_SIZE - 1]);
        }

        for element in self.remainders {
            if last_id.is_some_and(|last_id| element.record_id < last_id) {
                return Err("remainder ids are not sorted");
            }
            last_id = Some(element.record_id);
        }

        if self.last_id != last_id {
            return Err("stored last id is not the actual last id");
        }

        Ok(())
    }
}
