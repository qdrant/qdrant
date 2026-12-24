//! Which list is of which blocks, and where it lies.

use std::ops::Range;
use std::path::Path;

use common::universal_io::{OkNotFound as _, UioResult, UniversalReadFs, read_whole_via};

const MAGIC: [u8; 8] = *b"QdrntBKP";
const FORMAT_VERSION: u32 = 1;
const HEADER_SIZE: usize = 32;

/// Lists of a level that one list of the next level is of.
const FAN_OUT: usize = 16;

/// The lists of an array: those of level 0 by their blocks, then those of level 1 and so on. A level
/// has no list of its last blocks if they are too few for one, level 0 aside.
///
/// Layout of the file (all numbers are little-endian):
///
/// ```text
/// offset  size  field
///      0     8  magic b"QdrntBKP"
///      8     4  format version (u32)
///     12     4  lists of a level in one list of the next (u32)
///     16     8  elements in a block of the array (u64)
///     24     8  elements in the array (u64)
///     32     -  the ends of the lists (u64 each)
/// ```
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Layout {
    total_len: usize,
    block_entries: usize,
    fan_out: usize,
    /// Of every level.
    levels: Vec<Range<usize>>,
    /// Where each list begins, and where the last one ends.
    offsets: Vec<u64>,
}

impl Layout {
    /// The layout of lists that are yet to be written.
    pub(super) fn empty(total_len: usize, block_entries: usize) -> Self {
        Self::new(total_len, block_entries, FAN_OUT, vec![0])
    }

    fn new(total_len: usize, block_entries: usize, fan_out: usize, offsets: Vec<u64>) -> Self {
        let mut levels = Vec::new();
        let mut lists = total_len.div_ceil(block_entries);
        let mut start = 0;
        while lists > 0 {
            levels.push(start..start + lists);
            start += lists;
            lists /= fan_out;
        }
        Self {
            total_len,
            block_entries,
            fan_out,
            levels,
            offsets,
        }
    }

    /// All lists.
    pub(super) fn lists(&self) -> usize {
        self.levels.last().map_or(0, |level| level.end)
    }

    pub(super) fn levels(&self) -> &[Range<usize>] {
        &self.levels
    }

    pub(super) fn fan_out(&self) -> usize {
        self.fan_out
    }

    /// The elements of the array that each list is of.
    pub(super) fn elements_of_lists(&self) -> Vec<Range<usize>> {
        let mut entries = self.block_entries;
        let mut elements = Vec::with_capacity(self.lists());
        for level in &self.levels {
            let of_list = |list: usize| list * entries..((list + 1) * entries).min(self.total_len);
            elements.extend((0..level.len()).map(of_list));
            entries *= self.fan_out;
        }
        elements
    }

    /// Adds the next list, of `bytes`.
    pub(super) fn push_list(&mut self, bytes: usize) {
        let end = self.offsets.last().copied().unwrap_or(0);
        self.offsets.push(end + bytes as u64);
    }

    /// Where neighboring lists lie.
    pub(super) fn bytes_of(&self, lists: Range<usize>) -> Range<u64> {
        self.offsets[lists.start]..self.offsets[lists.end]
    }

    pub(super) fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER_SIZE + self.lists() * size_of::<u64>());
        bytes.extend(MAGIC);
        bytes.extend(FORMAT_VERSION.to_le_bytes());
        bytes.extend((self.fan_out as u32).to_le_bytes());
        bytes.extend((self.block_entries as u64).to_le_bytes());
        bytes.extend((self.total_len as u64).to_le_bytes());
        debug_assert_eq!(bytes.len(), HEADER_SIZE);
        bytes.extend(self.offsets[1..].iter().copied().flat_map(u64::to_le_bytes));
        bytes
    }

    /// Reads the layout of the lists of an array of `total_len` elements in blocks of
    /// `block_entries`. `None` if there is no file, or if it is of another array or format.
    pub(super) fn open(
        fs: &impl UniversalReadFs,
        path: &Path,
        total_len: usize,
        block_entries: usize,
    ) -> UioResult<Option<Self>> {
        let parsed = read_whole_via(fs, path, |bytes| {
            Ok(Self::parse(&bytes, total_len, block_entries))
        })
        .ok_not_found()?;
        Ok(match parsed {
            Some(Ok(layout)) => Some(layout),
            Some(Err(reason)) => {
                log::warn!("Ignoring lists of points {}: {reason}", path.display());
                None
            }
            None => None,
        })
    }

    fn parse(bytes: &[u8], total_len: usize, block_entries: usize) -> Result<Self, &'static str> {
        let (header, ends) = bytes
            .split_at_checked(HEADER_SIZE)
            .ok_or("the file is too short")?;
        let (words, _) = header.as_chunks::<{ size_of::<u32>() }>();
        let short = |place: usize| u32::from_le_bytes(words[place]);
        let long = |place: usize| u64::from(short(place)) | u64::from(short(place + 1)) << 32;
        if header[..MAGIC.len()] != MAGIC {
            return Err("wrong magic");
        }
        if short(2) != FORMAT_VERSION {
            return Err("unsupported format version");
        }
        let fan_out = short(3) as usize;
        if fan_out < 2 {
            return Err("wrong number of lists in a list");
        }
        if long(4) != block_entries as u64 || long(6) != total_len as u64 {
            return Err("they are of another array");
        }
        let (ends, rest) = ends.as_chunks::<{ size_of::<u64>() }>();
        let mut offsets = Vec::with_capacity(ends.len() + 1);
        offsets.push(0);
        offsets.extend(ends.iter().copied().map(u64::from_le_bytes));
        if !offsets.is_sorted() {
            return Err("the lists are not in order");
        }
        let layout = Self::new(total_len, block_entries, fan_out, offsets);
        if !rest.is_empty() || layout.offsets.len() != layout.lists() + 1 {
            return Err("wrong number of lists");
        }
        Ok(layout)
    }

    pub(super) fn ram_usage_bytes(&self) -> usize {
        let Self {
            total_len: _,
            block_entries: _,
            fan_out: _,
            levels,
            offsets,
        } = self;
        levels.capacity() * size_of::<Range<usize>>() + offsets.capacity() * size_of::<u64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(total_len: usize) -> Layout {
        let mut layout = Layout::empty(total_len, 10);
        for list in 0..layout.lists() {
            layout.push_list(list % 7);
        }
        layout
    }

    #[test]
    fn levels_are_of_full_groups() {
        for total_len in [0, 1, 10, 11, 159, 160, 161, 2_560, 5_001] {
            let layout = layout(total_len);
            let elements = layout.elements_of_lists();
            assert_eq!(elements.len(), layout.lists());
            let mut entries = 10;
            for (number, level) in layout.levels().iter().enumerate() {
                let end = elements[level.end - 1].end;
                if number == 0 {
                    assert_eq!(end, total_len);
                } else {
                    assert!(end <= total_len && total_len - end < entries);
                }
                entries *= FAN_OUT;
            }
        }
    }

    #[test]
    fn only_the_layout_of_the_array_is_taken() {
        let layout = layout(5_001);
        let bytes = layout.to_bytes();
        assert_eq!(Layout::parse(&bytes, 5_001, 10), Ok(layout));
        assert!(Layout::parse(&bytes, 5_000, 10).is_err());
        assert!(Layout::parse(&bytes, 5_001, 11).is_err());
        assert!(Layout::parse(&bytes[..bytes.len() - 1], 5_001, 10).is_err());
        assert!(Layout::parse(&bytes[..bytes.len() - 8], 5_001, 10).is_err());
        assert!(Layout::parse(&bytes[..HEADER_SIZE - 1], 5_001, 10).is_err());
        for place in [0, 8, 12] {
            let mut wrong = bytes.clone();
            wrong[place] = 0;
            assert!(Layout::parse(&wrong, 5_001, 10).is_err(), "byte {place}");
        }
    }
}
