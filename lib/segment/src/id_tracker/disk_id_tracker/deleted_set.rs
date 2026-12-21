//! The resident deleted set of the disk-resident id trackers, with its count.

use common::bitvec::{BitSlice, BitSliceExt as _, BitVec};
use common::types::PointOffsetType;

/// The deleted set at 1 bit per point, with the number of set bits kept next
/// to it.
///
/// Searches ask for the deleted count, and counting the bits reads the whole
/// set. The bits can only be read, or set through [`mark`](Self::mark), so the
/// count can't drift from them.
#[derive(Debug)]
pub(super) struct DeletedSet {
    bits: BitVec,
    /// Set bits in `bits`.
    count: usize,
}

impl DeletedSet {
    /// Wrap a fully built deleted set; counts its bits once.
    pub fn new(bits: BitVec) -> Self {
        let count = bits.count_ones();
        Self { bits, count }
    }

    /// Set `slot`, returning whether it was not set yet. Slots past the end
    /// are ignored: they already read as deleted.
    #[must_use]
    pub fn mark(&mut self, slot: PointOffsetType) -> bool {
        match self.bits.get_mut(slot as usize) {
            Some(mut bit) if !*bit => {
                *bit = true;
                self.count += 1;
                true
            }
            Some(_) | None => false,
        }
    }

    /// Whether `slot` is deleted; `None` past the end.
    pub fn get(&self, slot: PointOffsetType) -> Option<bool> {
        self.bits.get_bit(slot as usize)
    }

    /// Number of deleted slots.
    pub fn count(&self) -> usize {
        self.count
    }

    pub fn as_bitslice(&self) -> &BitSlice {
        self.bits.as_bitslice()
    }

    /// Allocated size of the bits, in bytes.
    pub fn ram_usage_bytes(&self) -> usize {
        self.bits.capacity().div_ceil(u8::BITS as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_follows_marks() {
        let mut bits = BitVec::repeat(false, 10);
        bits.set(2, true);
        let mut set = DeletedSet::new(bits);
        assert_eq!(set.count(), 1);

        assert!(set.mark(5));
        assert!(!set.mark(5), "already set");
        assert!(!set.mark(2), "set at construction");
        assert!(!set.mark(10), "past the end");
        assert!(!set.mark(u32::MAX), "far past the end");

        assert_eq!(set.count(), 2);
        assert_eq!(set.count(), set.as_bitslice().count_ones());
        assert_eq!(set.get(5), Some(true));
        assert_eq!(set.get(4), Some(false));
        assert_eq!(set.get(10), None);
    }
}
