use std::sync::atomic::{AtomicUsize, Ordering};

cfg_select! {
    target_os = "linux" => {
        mod linux;
        pub use linux::HugeAllocator;
    }
    _ => {
        pub use std::alloc::Global as HugeAllocator;
    }
}

/// Bytes in [`HugeAllocator`]'s own mappings.
/// The global allocator's statistics do not count them.
pub fn huge_mapped_bytes() -> usize {
    MAPPED_BYTES.load(Ordering::Relaxed)
}

static MAPPED_BYTES: AtomicUsize = AtomicUsize::new(0);
