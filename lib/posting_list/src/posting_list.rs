use std::borrow::Borrow;
use std::marker::PhantomData;
use std::ops::Range;

use bitpacking::BitPacker as _;
use common::types::PointOffsetType;
use zerocopy::little_endian::U32;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

use crate::iterator::PostingIterator;
use crate::value_handler::PostingValue;
use crate::view::PostingListView;
use crate::visitor::PostingVisitor;
use crate::{BitPackerImpl, CHUNK_LEN, PostingBuilder, SizedTypeFor};

/// Generic compressed posting list.
///
/// - `PostingList<()>` when there are no values (unit type `()`), there are just compressed ids + remainders
/// - `PostingList<V>` when there are values associated to each id. The value must implement `PostingValue`, which chooses the appropriate value handler.
///   There are two available handlers:
///   - [`SizedHandler`][1]: needs the value to implement [`SizedValue`][3]. Stores the value within the chunk.
///   - [`UnsizedHandler`][2]: needs the value to implement [`UnsizedValue`][4]. Stores the value in the var_size_data.
///
/// [1]: crate::value_handler::SizedHandler
/// [2]: crate::value_handler::UnsizedHandler
/// [3]: crate::SizedValue
/// [4]: crate::UnsizedValue
#[derive(Debug, Clone)]
pub struct PostingList<V: PostingValue> {
    pub(crate) id_data: Vec<u8>,
    pub(crate) chunks: Vec<PostingChunk<SizedTypeFor<V>>>,
    pub(crate) remainders: Vec<RemainderPosting<SizedTypeFor<V>>>,
    pub(crate) var_size_data: Vec<u8>,
    pub(crate) last_id: Option<PointOffsetType>,
    pub(crate) _phantom: PhantomData<V>,
}

/// A single element in the posting list, which contains an id and a value.
///
/// Stores a remainder of the posting list. The difference with [`PostingElement`] is
/// so that this is zerocopy friendly
#[derive(Clone, Debug, FromBytes, Immutable, IntoBytes, KnownLayout)]
#[repr(C)] // Required for IntoBytes to work correctly
pub struct RemainderPosting<S: Sized> {
    /// U32 is required for pinning endianness of the id
    pub id: U32,
    pub value: S,
}

/// A single element in the posting list, which contains an id and a value.
///
/// Output-facing structure.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PostingElement<V> {
    pub id: PointOffsetType,
    pub value: V,
}

/// An id and the byte length of its value, as yielded by
/// [`PostingLenIterator`](crate::PostingLenIterator).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PostingLen {
    pub id: PointOffsetType,
    pub value_len: usize,
}

#[derive(Debug, Clone, FromBytes, Immutable, IntoBytes, KnownLayout)]
#[repr(C)]
pub struct PostingChunk<S: Sized> {
    /// Initial data point id. Used for decompression.
    pub initial_id: U32,

    /// An offset within id_data
    pub offset: U32,

    /// Sized values for the chunk.
    pub sized_values: [S; CHUNK_LEN],
}

impl<S: Sized> PostingChunk<S> {
    /// Byte range and bit width of the compressed ids of chunk `chunk_index` within `ids_data_len`
    /// bytes of id data.
    ///
    /// A chunk's ids go from its offset to the next chunk's offset, or to the end of the id data for
    /// the last chunk. The bit width follows from the byte size.
    ///
    /// Fails if the range is out of bounds or its size is not a valid bit-packed block, which only
    /// happens for a corrupt posting list. Shared by reading, building and
    /// [`PostingListView::validate`](crate::PostingListView::validate), so they can't disagree.
    pub(crate) fn compressed_ids(
        chunks: &[PostingChunk<S>],
        ids_data_len: usize,
        chunk_index: usize,
    ) -> Result<(Range<usize>, u8), &'static str> {
        let start = chunks
            .get(chunk_index)
            .ok_or("chunk index out of bounds")?
            .offset
            .get() as usize;
        let end = chunks
            .get(chunk_index + 1)
            .map_or(ids_data_len, |next| next.offset.get() as usize);
        if start > end || end > ids_data_len {
            return Err("chunk offset out of bounds");
        }

        let size = end - start;
        let bits = u8::try_from(size * u8::BITS as usize / CHUNK_LEN)
            .ok()
            .filter(|&bits| u32::from(bits) <= u32::BITS)
            .filter(|&bits| BitPackerImpl::compressed_block_size(bits) == size)
            .ok_or("chunk size is not a valid bit-packed block")?;

        Ok((start..end, bits))
    }
}

impl<V: PostingValue> PostingList<V> {
    pub fn view(&self) -> PostingListView<'_, V> {
        let PostingList {
            id_data,
            chunks,
            remainders,
            var_size_data,
            last_id,
            _phantom,
        } = self;

        PostingListView::from_components(
            id_data,
            chunks,
            var_size_data.borrow(),
            remainders,
            *last_id,
        )
    }

    pub fn visitor(&self) -> PostingVisitor<'_, V> {
        let view = self.view();
        PostingVisitor::new(view)
    }

    pub fn iter(&self) -> PostingIterator<'_, V> {
        self.visitor().into_iter()
    }

    pub fn len(&self) -> usize {
        self.chunks.len() * CHUNK_LEN + self.remainders.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Approximate heap memory usage in bytes.
    pub fn heap_bytes(&self) -> usize {
        let Self {
            id_data,
            chunks,
            remainders,
            var_size_data,
            last_id: _,
            _phantom,
        } = self;
        id_data.capacity()
            + chunks.capacity() * std::mem::size_of::<PostingChunk<SizedTypeFor<V>>>()
            + remainders.capacity() * std::mem::size_of::<RemainderPosting<SizedTypeFor<V>>>()
            + var_size_data.capacity()
    }
}

impl<V: PostingValue> FromIterator<(PointOffsetType, V)> for PostingList<V> {
    fn from_iter<T: IntoIterator<Item = (PointOffsetType, V)>>(iter: T) -> Self {
        let mut builder = PostingBuilder::new();
        for (id, value) in iter {
            builder.add(id, value);
        }
        builder.build()
    }
}
