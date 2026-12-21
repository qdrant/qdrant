use common::types::PointOffsetType;

/// Low bits of a value, stored per value in [`RankedIdSet`]. The other bits
/// select its chunk.
type Low = u8;
const CHUNK_SHIFT: u32 = Low::BITS;

/// Sorted set of distinct [`PointOffsetType`] values with rank lookups.
///
/// Values are grouped into chunks of 256 by their high 24 bits. Each chunk
/// stores the low 8 bits of its values, sorted, in one shared array, so a
/// lookup reads the chunk bounds and searches a few bytes. With `n` values
/// out of `max` this takes `n + 4 * max / 256` bytes: for the points on
/// levels > 0 (`1/m` of all points) that is `1 + m / 64` bytes per point,
/// 1.25 at `m = 16`.
#[derive(Debug, Default)]
pub(super) struct RankedIdSet {
    /// `chunk_starts[c]..chunk_starts[c + 1]` is the part of [`Self::lows`]
    /// holding chunk `c`. One entry per chunk, plus one.
    chunk_starts: Vec<u32>,
    /// Low bits of all values, sorted within each chunk.
    lows: Vec<Low>,
}

impl RankedIdSet {
    /// Build from strictly ascending `values`.
    ///
    /// Fails if they are not, or if there are too many to count in a
    /// [`PointOffsetType`].
    pub fn from_ascending(values: &[PointOffsetType]) -> Result<Self, String> {
        if let Some(pair) = values.windows(2).find(|pair| pair[0] >= pair[1]) {
            return Err(format!("{} is listed twice or out of order", pair[1]));
        }
        let len = u32::try_from(values.len())
            .map_err(|_| format!("{} values do not fit the set", values.len()))?;
        let chunks_count = values.last().map_or(0, |&value| chunk_of(value) + 1);
        let mut chunk_starts = Vec::with_capacity(chunks_count + 1);
        let mut lows = Vec::with_capacity(values.len());
        for (index, &value) in (0..).zip(values) {
            while chunk_starts.len() <= chunk_of(value) {
                chunk_starts.push(index);
            }
            lows.push(value as Low);
        }
        chunk_starts.push(len);
        Ok(Self { chunk_starts, lows })
    }

    /// Number of values in the set.
    pub fn len(&self) -> usize {
        self.lows.len()
    }

    /// `Ok(rank)` of `value` if it is in the set, otherwise `Err` with the
    /// number of values below it. Like [`slice::binary_search`] on the sorted
    /// values.
    pub fn search(&self, value: PointOffsetType) -> Result<usize, usize> {
        let chunk = chunk_of(value);
        let Some(&[start, end]) = self.chunk_starts.get(chunk..chunk + 2) else {
            return Err(self.lows.len());
        };
        let (start, end) = (start as usize, end as usize);
        match self.lows[start..end].binary_search(&(value as Low)) {
            Ok(index) => Ok(start + index),
            Err(index) => Err(start + index),
        }
    }

    /// Heap memory held by the set, in bytes.
    #[cfg(test)]
    pub fn heap_bytes(&self) -> usize {
        self.chunk_starts.capacity() * size_of::<u32>() + self.lows.capacity() * size_of::<Low>()
    }
}

fn chunk_of(value: PointOffsetType) -> usize {
    (value >> CHUNK_SHIFT) as usize
}
