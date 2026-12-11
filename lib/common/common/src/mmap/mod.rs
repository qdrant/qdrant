pub mod advice;
#[cfg(target_os = "linux")]
mod huge_allocator;
mod mmap_readonly;
mod mmap_rw;
mod ops;

/// 🤖 Transparent huge pages are Linux-only.
#[cfg(not(target_os = "linux"))]
pub use std::alloc::Global as HugeAllocator;

pub use advice::{Advice, AdviceSetting, Madviseable};
#[cfg(target_os = "linux")]
pub use huge_allocator::HugeAllocator;
pub use mmap_readonly::{MmapSliceReadOnly, MmapTypeReadOnly};
pub use mmap_rw::{Error, Flusher, MmapBitSlice, MmapSlice, MmapType};
pub use ops::{
    MULTI_MMAP_IS_SUPPORTED, MULTI_MMAP_SUPPORT_CHECK_RESULT, TEMP_FILE_EXTENSION,
    create_and_ensure_length, open_read_mmap, open_write_mmap,
};
#[expect(deprecated, reason = "Re-exports of deprecated items")]
pub use ops::{
    transmute_from_u8, transmute_from_u8_to_slice, transmute_to_u8, transmute_to_u8_slice,
};
