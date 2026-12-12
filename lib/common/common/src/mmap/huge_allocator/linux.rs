use std::alloc::{AllocError, Allocator, Global, Layout};
use std::num::NonZeroUsize;
use std::ptr::NonNull;
use std::sync::atomic::Ordering;

use nix::sys::mman::{
    MRemapFlags, MapFlags, MmapAdvise, ProtFlags, madvise, mmap_anonymous, mremap, munmap,
};

use super::MAPPED_BYTES;
use crate::mmap::advice::page_size;

/// Allocator for large, long-lived buffers that are read at random.
/// Each allocation is its own anonymous mapping advised to use transparent huge pages.
/// Allocations below [`MIN_MAPPING_SIZE`] go to the global allocator.
#[derive(Clone, Copy, Debug)]
pub struct HugeAllocator;

const MIN_MAPPING_SIZE: usize = 2 * 1024 * 1024;

// SAFETY: `mapping_len` depends only on the layout, so the side that allocated
// a block also resizes and frees it. A mapping stays valid until it is unmapped.
unsafe impl Allocator for HugeAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let Some(len) = mapping_len(layout) else {
            return Global.allocate(layout);
        };
        // SAFETY: a new anonymous mapping aliases nothing
        let ptr = unsafe {
            mmap_anonymous(
                None,
                len,
                ProtFlags::PROT_READ | ProtFlags::PROT_WRITE,
                MapFlags::MAP_PRIVATE,
            )
        }
        .map_err(|_| AllocError)?;
        // Best effort: the kernel may lack transparent huge pages.
        // SAFETY: the advice changes neither the contents nor the validity of the mapping
        let _ = unsafe { madvise(ptr, len.get(), MmapAdvise::MADV_HUGEPAGE) };
        MAPPED_BYTES.fetch_add(len.get(), Ordering::Relaxed);
        Ok(NonNull::slice_from_raw_parts(ptr.cast(), layout.size()))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        match mapping_len(layout) {
            // SAFETY: the global allocator allocated the block with this layout
            None => unsafe { Global.deallocate(ptr, layout) },
            Some(len) => {
                // `munmap` can fail with ENOMEM when freeing part of a merged VMA would
                // exceed `vm.max_map_count`. Deallocation must not unwind, so instead of
                // `debug_assert!` debug builds abort. Release builds log the error and leak
                // the mapping. The leaked bytes stay counted, as they stay resident.
                // SAFETY: the block is a whole mapping of `len` bytes that the caller gives up
                let result = unsafe { munmap(ptr.cast(), len.get()) };
                match result {
                    Ok(()) => {
                        MAPPED_BYTES.fetch_sub(len.get(), Ordering::Relaxed);
                    }
                    Err(err) => {
                        log::error!("Failed to unmap {} bytes at {ptr:p}: {err}", len.get());
                        if cfg!(debug_assertions) {
                            std::process::abort();
                        }
                    }
                }
            }
        }
    }

    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: same contract as `resize`
        unsafe { resize(ptr, old_layout, new_layout) }
    }

    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: same contract as `resize`
        unsafe { resize(ptr, old_layout, new_layout) }
    }
}

/// Move a block to `new_layout`, keeping the bytes that fit.
///
/// SAFETY: `ptr` is a live block that [`HugeAllocator`] allocated with `old_layout`.
unsafe fn resize(
    ptr: NonNull<u8>,
    old_layout: Layout,
    new_layout: Layout,
) -> Result<NonNull<[u8]>, AllocError> {
    match (mapping_len(old_layout), mapping_len(new_layout)) {
        (Some(old_len), Some(new_len)) => {
            // SAFETY: the block is a whole mapping of `old_len` bytes
            let ptr = unsafe {
                mremap(
                    ptr.cast(),
                    old_len.get(),
                    new_len.get(),
                    MRemapFlags::MREMAP_MAYMOVE,
                    None,
                )
            }
            .map_err(|_| AllocError)?;
            MAPPED_BYTES.fetch_add(new_len.get(), Ordering::Relaxed);
            MAPPED_BYTES.fetch_sub(old_len.get(), Ordering::Relaxed);
            Ok(NonNull::slice_from_raw_parts(ptr.cast(), new_layout.size()))
        }
        // SAFETY: the global allocator allocated the block with `old_layout`
        (None, None) if new_layout.size() >= old_layout.size() => unsafe {
            Global.grow(ptr, old_layout, new_layout)
        },
        // SAFETY: the global allocator allocated the block with `old_layout`
        (None, None) => unsafe { Global.shrink(ptr, old_layout, new_layout) },
        (Some(_), None) | (None, Some(_)) => {
            let new_ptr = HugeAllocator.allocate(new_layout)?;
            let kept = old_layout.size().min(new_layout.size());
            // SAFETY: both blocks are live, distinct, and at least `kept` bytes long
            unsafe {
                ptr.copy_to_nonoverlapping(new_ptr.cast(), kept);
                HugeAllocator.deallocate(ptr, old_layout);
            }
            Ok(new_ptr)
        }
    }
}

/// Length of the mapping that backs `layout`, or `None` if the global allocator backs it.
fn mapping_len(layout: Layout) -> Option<NonZeroUsize> {
    let page = page_size()?;
    if layout.size() < MIN_MAPPING_SIZE || layout.align() > page {
        return None;
    }
    NonZeroUsize::new(layout.size().next_multiple_of(page))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mmap::huge_mapped_bytes;

    #[test]
    fn vec_keeps_contents_across_resizes() {
        let byte = |i: usize| (i % 251) as u8;
        let mut vec = Vec::new_in(HugeAllocator);

        // global, mapping, larger mapping, smaller mapping, global
        for len in [
            1000,
            MIN_MAPPING_SIZE,
            5 * MIN_MAPPING_SIZE + 1,
            MIN_MAPPING_SIZE + 1,
            1000,
        ] {
            vec.truncate(len);
            vec.extend((vec.len()..len).map(byte));
            vec.shrink_to_fit();

            assert_eq!(vec.capacity(), len);
            assert_eq!(
                huge_mapped_bytes(),
                mapping_len(Layout::array::<u8>(len).unwrap()).map_or(0, NonZeroUsize::get),
            );
            assert!(vec.iter().copied().eq((0..len).map(byte)));
        }
    }
}
