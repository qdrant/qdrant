use bitpacking::BitPacker as _;
use common::types::PointOffsetType;

use crate::value_handler::{PostingValue, ValueHandler};
use crate::view::{PostingListComponents, PostingListView};
use crate::{BitPackerImpl, CHUNK_LEN};

impl<V: PostingValue> PostingListView<'_, V> {
    /// Check that this posting list is well-formed, as reading it relies on it.
    ///
    /// Posting lists we build are well-formed by construction. A persisted posting list from an
    /// untrusted source, such as a snapshot, must pass this check before it is read. Reading a
    /// malformed one panics.
    ///
    /// Checks that:
    /// - every chunk is a valid bit-packed block, so it decompresses without panicking
    /// - every chunk starts at its initial id
    /// - ids never decrease, over all chunks followed by the remainders
    /// - there are fewer remainders than fit in a chunk
    /// - the values are within the variable-size data, see [`ValueHandler::validate_values`]
    pub fn validate(&self) -> Result<(), &'static str> {
        let PostingListComponents {
            id_data,
            chunks,
            var_size_data,
            remainders,
            // Only bounds searches, a wrong one gives wrong results but can't panic
            last_id: _,
        } = self.components();

        if remainders.len() >= CHUNK_LEN {
            return Err("too many remainders");
        }

        let bitpacker = BitPackerImpl::new();
        let mut decompressed = [0; CHUNK_LEN];
        let mut last_id: Option<PointOffsetType> = None;

        for (chunk_index, chunk) in chunks.iter().enumerate() {
            // Chunk bytes and bit width, as in `decompress_chunk`
            let start = chunk.offset.get() as usize;
            let end = chunks
                .get(chunk_index + 1)
                .map_or(id_data.len(), |next| next.offset.get() as usize);
            let data = id_data
                .get(start..end)
                .ok_or("chunk offset out of bounds")?;
            let bits = u8::try_from(data.len() * u8::BITS as usize / CHUNK_LEN)
                .ok()
                .filter(|&bits| u32::from(bits) <= u32::BITS)
                .filter(|&bits| BitPackerImpl::compressed_block_size(bits) == data.len())
                .ok_or("chunk size is not a valid bit-packed block")?;

            let initial_id = chunk.initial_id.get();
            bitpacker.decompress_sorted(initial_id, data, &mut decompressed, bits);

            if decompressed[0] != initial_id {
                return Err("chunk does not start at its initial id");
            }

            // Decompression wraps around on overflow, which shows up as a decreasing id
            if last_id.is_some_and(|last_id| decompressed[0] < last_id) || !decompressed.is_sorted()
            {
                return Err("chunk ids are not sorted");
            }
            last_id = Some(decompressed[CHUNK_LEN - 1]);
        }

        for element in remainders {
            let id = element.id.get();
            if last_id.is_some_and(|last_id| id < last_id) {
                return Err("remainder ids are not sorted");
            }
            last_id = Some(id);
        }

        // Values in the order they are read
        let values = chunks
            .iter()
            .flat_map(|chunk| chunk.sized_values)
            .chain(remainders.iter().map(|element| element.value));
        V::Handler::validate_values(values, var_size_data.len())
    }
}
