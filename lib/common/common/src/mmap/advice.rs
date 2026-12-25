//! Platform-independent abstractions over [`memmap2::Mmap::advise`]/[`memmap2::MmapMut::advise`]
//! and [`memmap2::Advice`].

use std::hint::black_box;
use std::num::Wrapping;
use std::path::Path;
use std::{io, slice};

#[cfg(unix)]
use memmap2::UncheckedAdvice;
use serde::Deserialize;

/// Global [`Advice`] value, to trivially set [`Advice`] value
/// used by all memmaps created by the `segment` crate.
///
/// See [`set_global`] and [`get_global`].
static ADVICE: parking_lot::RwLock<Advice> = parking_lot::RwLock::new(Advice::Random);

/// Set global [`Advice`] value.
///
/// When the `segment` crate creates [`memmap2::Mmap`] or [`memmap2::MmapMut`]
/// _for a memory-mapped, on-disk HNSW index or vector storage access_
/// it will "advise" the created memmap with the current global [`Advice`] value
/// (obtained with [`get_global`]).
///
/// It is recommended to set the desired [`Advice`] value before calling any other function
/// from the `segment` crate and not to change it afterwards.
///
/// The `segment` crate itself does not modify the global [`Advice`] value.
///
/// The default global [`Advice`] value is [`Advice::Random`].
pub fn set_global(advice: Advice) {
    *ADVICE.write() = advice;
}

/// Get current global [`Advice`] value.
pub fn get_global() -> Advice {
    *ADVICE.read()
}

/// Platform-independent version of [`memmap2::Advice`].
/// See [`memmap2::Advice`] and [`madvise(2)`] man page.
///
/// [`madvise(2)`]: https://man7.org/linux/man-pages/man2/madvise.2.html
#[derive(Copy, Clone, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Advice {
    /// See [`memmap2::Advice::Normal`].
    Normal,

    /// See [`memmap2::Advice::Random`].
    Random,

    /// See [`memmap2::Advice::Sequential`].
    Sequential,
}

#[cfg(unix)]
impl From<Advice> for memmap2::Advice {
    fn from(advice: Advice) -> Self {
        match advice {
            Advice::Normal => memmap2::Advice::Normal,
            Advice::Random => memmap2::Advice::Random,
            Advice::Sequential => memmap2::Advice::Sequential,
        }
    }
}

/// Either the global [`Advice`] value or a specific [`Advice`] value.
#[derive(Copy, Clone, Debug)]
pub enum AdviceSetting {
    /// Use the global [`Advice`] value (see [`set_global`] and [`get_global`]).
    Global,

    /// Use the specific [`Advice`] value.
    Advice(Advice),
}

impl From<Advice> for AdviceSetting {
    fn from(advice: Advice) -> Self {
        AdviceSetting::Advice(advice)
    }
}

impl AdviceSetting {
    /// Get the specific [`Advice`] value.
    pub fn resolve(self) -> Advice {
        match self {
            AdviceSetting::Global => get_global(),
            AdviceSetting::Advice(advice) => advice,
        }
    }
}

/// Advise OS how given memory map will be accessed. On non-Unix platforms this is a no-op.
pub fn madvise(madviseable: &impl Madviseable, advice: Advice) -> io::Result<()> {
    madviseable.madvise(advice)
}

/// Generic, platform-independent abstraction
/// over [`memmap2::Mmap::advise`] and [`memmap2::MmapMut::advise`].
pub trait Madviseable {
    /// Advise OS how given memory map will be accessed. On non-Unix platforms this is a no-op.
    fn madvise(&self, advice: Advice) -> io::Result<()> {
        #[cfg(unix)]
        self.advise_impl(advice.into())?;

        #[cfg(not(unix))]
        log::debug!("Madvice {advice:?} is ignored on non-unix platforms");

        Ok(())
    }

    #[cfg(unix)]
    fn advise_impl(&self, advice: memmap2::Advice) -> io::Result<()>;

    fn populate(&self) {
        // Low-memory mode `no_populate` suppresses mmap prefault globally.
        // Pages will be faulted in on demand when queries touch them.
        if crate::low_memory::low_memory_mode().skip_populate() {
            return;
        }

        #[cfg(target_os = "linux")]
        {
            use std::sync::LazyLock;

            /// True if `MADV_POPULATE_READ` is supported (added in Linux 5.14)
            static POPULATE_READ_IS_SUPPORTED: LazyLock<bool> =
                LazyLock::new(|| memmap2::Advice::PopulateRead.is_supported());

            if *POPULATE_READ_IS_SUPPORTED {
                // Under `MADV_RANDOM` (the global default) readahead is off, and
                // `MADV_POPULATE_READ` alone faults the mapping in one synchronous 4 KiB
                // read at a time. Request readahead of the whole mapping first, so
                // populating waits on a few large reads instead.
                self.will_need_impl();
                match self.advise_impl(memmap2::Advice::PopulateRead) {
                    Ok(()) => return,
                    Err(err) => log::warn!(
                        "Failed to populate with MADV_POPULATE_READ: {err}. \
                         Falling back to naive approach."
                    ),
                }
            }
        }

        self.populate_simple_impl();
    }

    fn populate_simple_impl(&self);

    /// Call [`will_need`] on the whole mapping.
    fn will_need_impl(&self);

    /// Hint to the OS that pages backing this memory map can be reclaimed.
    ///
    /// Uses `madvise(MADV_PAGEOUT)` on Linux 5.4+, which reclaims resident
    /// memory while keeping the mapping valid. Not all pages are reclaimed:
    /// dirty file-backed pages are kept (only kswapd may write them back, not
    /// this direct-reclaim context), as are pages mapped by more than one page
    /// table — see [`Madviseable::drop_page_tables`] for that case.
    /// On older kernels or non-Linux platforms this is a no-op, since there is
    /// no portable userspace equivalent.
    fn clear_cache(&self) {
        #[cfg(target_os = "linux")]
        {
            use std::sync::LazyLock;

            /// True if `MADV_PAGEOUT` is supported (added in Linux 5.4).
            /// Probed by calling `madvise` with a zero-length range, which
            /// validates the advice value without touching any memory.
            ///
            /// As shown in madvise man pages:
            /// > `madvise(0, 0, advice)` will return zero iff advice is supported by the kernel
            /// > and can be relied on to probe for support.
            static PAGEOUT_IS_SUPPORTED: LazyLock<bool> = LazyLock::new(|| {
                let res =
                    unsafe { nix::libc::madvise(std::ptr::null_mut(), 0, nix::libc::MADV_PAGEOUT) };
                res == 0
            });

            if *PAGEOUT_IS_SUPPORTED {
                self.pageout_impl();
            }
        }
    }

    /// Zap this mapping's page-table entries with `madvise(MADV_DONTNEED)`.
    /// Pages stay in the page cache, dirty ones included, and refault on the
    /// next access.
    ///
    /// # Safety
    ///
    /// See [`UncheckedAdvice::DontNeed`]/[`memmap2::Mmap::unchecked_advise`].
    /// The mapping must be `MAP_SHARED` and file-backed. On a private or
    /// anonymous mapping this discards the data.
    unsafe fn drop_page_tables(&self, diag_path: &Path) {
        #[cfg(not(unix))]
        let _ = diag_path;

        #[cfg(unix)]
        if let Err(e) = unsafe { self.unchecked_advise_impl(UncheckedAdvice::DontNeed) } {
            log::warn!("Failed to call madvise(MADV_DONTNEED) for {diag_path:?}: {e}");
        }
    }

    /// Like [`Madviseable::advise_impl`], but for [`UncheckedAdvice`] values.
    ///
    /// # Safety
    ///
    /// See [`UncheckedAdvice`]/[`memmap2::Mmap::unchecked_advise`].
    #[cfg(unix)]
    unsafe fn unchecked_advise_impl(&self, advice: UncheckedAdvice) -> io::Result<()>;

    #[cfg(target_os = "linux")]
    fn pageout_impl(&self);
}

/// Issue `madvise(MADV_PAGEOUT)` for the given memory region.
///
/// Mmap base addresses are always page-aligned, so callers do not need to
/// adjust the slice. The kernel reclaims resident memory while keeping the
/// mapping valid; dirty file-backed pages are skipped, not written back.
#[cfg(target_os = "linux")]
fn pageout_slice(slice: &[u8]) {
    if slice.is_empty() {
        return;
    }
    let res = unsafe {
        nix::libc::madvise(
            slice.as_ptr() as *mut _,
            slice.len(),
            nix::libc::MADV_PAGEOUT,
        )
    };
    if res != 0 {
        let err = io::Error::last_os_error();
        log::warn!("Failed to call madvise(MADV_PAGEOUT): {err}");
    }
}

impl Madviseable for memmap2::Mmap {
    #[cfg(unix)]
    fn advise_impl(&self, advice: memmap2::Advice) -> io::Result<()> {
        self.advise(advice)
    }

    fn populate_simple_impl(&self) {
        populate_simple(self);
    }

    fn will_need_impl(&self) {
        will_need(self);
    }

    #[cfg(unix)]
    unsafe fn unchecked_advise_impl(&self, advice: UncheckedAdvice) -> io::Result<()> {
        unsafe { self.unchecked_advise(advice) }
    }

    #[cfg(target_os = "linux")]
    fn pageout_impl(&self) {
        pageout_slice(self);
    }
}

impl Madviseable for memmap2::MmapMut {
    #[cfg(unix)]
    fn advise_impl(&self, advice: memmap2::Advice) -> io::Result<()> {
        self.advise(advice)
    }

    fn populate_simple_impl(&self) {
        populate_simple(self);
    }

    fn will_need_impl(&self) {
        will_need(self);
    }

    #[cfg(unix)]
    unsafe fn unchecked_advise_impl(&self, advice: UncheckedAdvice) -> io::Result<()> {
        unsafe { self.unchecked_advise(advice) }
    }

    #[cfg(target_os = "linux")]
    fn pageout_impl(&self) {
        pageout_slice(self);
    }
}

impl Madviseable for memmap2::MmapRaw {
    #[cfg(unix)]
    fn advise_impl(&self, advice: memmap2::Advice) -> io::Result<()> {
        self.advise(advice)
    }

    fn populate_simple_impl(&self) {
        let mmap = unsafe { slice::from_raw_parts(self.as_ptr(), self.len()) };
        populate_simple(mmap);
    }

    fn will_need_impl(&self) {
        let mmap = unsafe { slice::from_raw_parts(self.as_ptr(), self.len()) };
        will_need(mmap);
    }

    #[cfg(unix)]
    unsafe fn unchecked_advise_impl(&self, advice: UncheckedAdvice) -> io::Result<()> {
        unsafe { self.unchecked_advise(advice) }
    }

    #[cfg(target_os = "linux")]
    fn pageout_impl(&self) {
        let mmap = unsafe { slice::from_raw_parts(self.as_ptr(), self.len()) };
        pageout_slice(mmap);
    }
}

/// On older Linuxes and non-Unix platforms, we just read every 512th byte to
/// populate the page cache. This is not as efficient as `madvise(2)` with
/// `MADV_POPULATE_READ` but it's better than nothing.
fn populate_simple(slice: &[u8]) {
    black_box(
        slice
            .iter()
            .copied()
            .map(Wrapping)
            .step_by(512)
            .sum::<Wrapping<u8>>(),
    );
}

/// Call [`will_need`] unless the region fits into a single page.
///
/// Use-case: the `region` is inside `MADV_RANDOM` memory map, but it spans
/// across more than one 4KiB page. If you read it in sequence, it will cause
/// multiple page faults, thus multiple 4KiB I/O operations. Avoid this by
/// calling this function before reading the region. It will prefetch the whole
/// region in a single I/O operation. (if possible)
pub fn will_need_multiple_pages(region: &[u8]) {
    cfg_select! {
        unix => {
            let Some(page_mask) = page_size().map(|s| s - 1) else {
                return;
            };

            let offset_in_page = region.as_ptr().addr() & page_mask;
            if offset_in_page + region.len() <= page_mask {
                // Data fits within a single page, do nothing.
                return;
            }

            will_need(region);
        }
        _ => _ = region,
    }
}

/// Default Linux readahead window (`read_ahead_kb`). One `MADV_WILLNEED` call
/// is truncated to this size, so [`will_need`] splits larger regions.
#[cfg(unix)]
const WILL_NEED_CHUNK_BYTES: usize = 128 * 1024;

/// Trigger readahead for a memory-mapped region by calling
/// `madvise(MADV_WILLNEED)` on it, one readahead window at a time.
pub fn will_need(region: &[u8]) {
    cfg_select! {
        unix => {
            let Some(page_mask) = page_size().map(|s| s - 1) else {
                return;
            };
            // `madvise()` requires the address to be page-aligned.
            let offset_in_page = region.as_ptr().addr() & page_mask;
            let start = region.as_ptr().map_addr(|addr| addr - offset_in_page);
            let length = offset_in_page + region.len();

            // Linux reads at most one readahead window per `MADV_WILLNEED` call
            // (`force_page_cache_ra` caps it at `max(io_pages, ra_pages)`, 128 KiB by
            // default) and silently drops the rest. Issue one call per window so the
            // whole region is requested.
            for chunk_start in (0..length).step_by(WILL_NEED_CHUNK_BYTES) {
                let addr = start.wrapping_add(chunk_start);
                let chunk_len = WILL_NEED_CHUNK_BYTES.min(length - chunk_start);
                // Safety: madvise(MADV_WILLNEED) is harmless. If the address is not valid
                // (not file-baked mmap or even if it is an arbitrary invalid address), it
                // will return an error, but it won't crash or cause an undefined behavior.
                let res = unsafe {
                    nix::libc::madvise(addr as *mut _, chunk_len, nix::libc::MADV_WILLNEED)
                };
                if res != 0 {
                    #[cfg(debug_assertions)]
                    {
                        let err = io::Error::last_os_error();
                        panic!("Failed to call madvise(MADV_WILLNEED): {err}");
                    }
                }
            }
        }
        _ => _ = region,
    }
}

/// Whether this thread had page faults since the previous call to this function.
///
/// It's a heuristic on whether to call [`will_need`]: it gives us parallel
/// prefetching, but it costs a syscall. No faults since last call mean that
/// the file is already cached.
///
/// `None` means unknown/not supported/first call.
///
/// Inside [`with_single_fault_check`], only the first call checks; the rest
/// repeat its answer.
pub fn thread_faulted() -> Option<bool> {
    cfg_select! {
        target_os = "linux" => match FAULT_CHECK_SCOPE.get() {
            FaultCheckScope::Unscoped => thread_faulted_impl(),
            FaultCheckScope::Pending => {
                let faulted = thread_faulted_impl();
                FAULT_CHECK_SCOPE.set(FaultCheckScope::Checked(faulted));
                faulted
            }
            FaultCheckScope::Checked(faulted) => faulted,
        },
        _ => None,
    }
}

/// State of [`with_single_fault_check`] on this thread.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
enum FaultCheckScope {
    /// Not inside [`with_single_fault_check`]
    Unscoped,
    /// Inside, nothing checked yet
    Pending,
    /// Inside, with the answer of the first check
    Checked(Option<bool>),
}

#[cfg(target_os = "linux")]
thread_local! {
    static FAULT_CHECK_SCOPE: std::cell::Cell<FaultCheckScope> =
        const { std::cell::Cell::new(FaultCheckScope::Unscoped) };
}

/// Run `f` with [`thread_faulted`] checking at most once.
///
/// [`thread_faulted`] answers "faults since the previous call", so a second
/// call right after the first says "no" and turns the hint off. One batch that
/// hints several files (e.g. the chunks of a chunked storage) wraps its hints
/// in this, so every file gets the answer of the first check.
pub fn with_single_fault_check<R>(f: impl FnOnce() -> R) -> R {
    cfg_select! {
        target_os = "linux" => {
            /// Restores the outer state, also on panic.
            struct Restore(FaultCheckScope);
            impl Drop for Restore {
                fn drop(&mut self) {
                    FAULT_CHECK_SCOPE.set(self.0);
                }
            }

            let outer = FAULT_CHECK_SCOPE.get();
            let _restore = Restore(outer);
            if let FaultCheckScope::Unscoped = outer {
                FAULT_CHECK_SCOPE.set(FaultCheckScope::Pending);
            }
            f()
        }
        _ => f(),
    }
}

#[cfg(target_os = "linux")]
fn thread_faulted_impl() -> Option<bool> {
    use std::cell::Cell;

    use nix::libc;
    use nix::sys::resource::{UsageWho, getrusage};

    thread_local! {
        static FAULTS: Cell<Option<libc::c_long>> = const { Cell::new(None) };
    }
    let usage = getrusage(UsageWho::RUSAGE_THREAD).ok()?; // `None` on error
    // Minor faults count: reading a page brought in by `will_need` is one.
    let faults = usage.major_page_faults() + usage.minor_page_faults();
    let previous = FAULTS.replace(Some(faults))?; // `None` on the first call
    Some(previous != faults)
}

/// Returns the system page size in bytes, or `None` if it could not be determined.
///
/// Cached after first call. Typically 4096 on x86_64, 16384 on aarch64 macOS.
#[cfg(unix)]
pub fn page_size() -> Option<usize> {
    *CACHED_PAGE_SIZE
}

/// System page size. Must be a power of two.
#[cfg(unix)]
static CACHED_PAGE_SIZE: std::sync::LazyLock<Option<usize>> =
    std::sync::LazyLock::new(|| get_page_size().inspect_err(|err| log::warn!("{err}")).ok());

#[cfg(unix)]
fn get_page_size() -> Result<usize, String> {
    let page_size = nix::unistd::sysconf(nix::unistd::SysconfVar::PAGE_SIZE)
        .map_err(|err| format!("Failed to get page size: {err}"))?
        .ok_or_else(|| "sysconf(PAGE_SIZE) returned None".to_string())?;
    let page_size = usize::try_from(page_size)
        .map_err(|_| format!("Failed to convert page size {page_size} to usize"))?;
    if !page_size.is_power_of_two() {
        return Err(format!("Page size {page_size} is not a power of two"));
    }
    Ok(page_size)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    /// Fault on a fresh anonymous page, so the thread's fault count moves.
    fn fault() {
        let mut page = memmap2::MmapMut::map_anon(page_size().unwrap()).unwrap();
        page[0] = 1;
        black_box(&page);
    }

    #[test]
    fn single_fault_check_repeats_first_answer() {
        thread_faulted(); // Prime: the first call ever is `None`

        with_single_fault_check(|| {
            let first = thread_faulted();
            assert!(first.is_some());
            // Unscoped, the call after a fault would say "faulted"; scoped, it
            // repeats the first answer whatever it was
            fault();
            assert_eq!(thread_faulted(), first);
            // Nested scopes share the outer answer
            with_single_fault_check(|| {
                fault();
                assert_eq!(thread_faulted(), first);
            });
            fault();
            assert_eq!(thread_faulted(), first);
        });

        // After the scope, every call checks again: the fault is seen
        fault();
        assert_eq!(thread_faulted(), Some(true));
        // ...and a fresh scope checks once more too
        fault();
        with_single_fault_check(|| assert_eq!(thread_faulted(), Some(true)));
    }

    #[test]
    fn single_fault_check_restores_on_panic() {
        let result = std::panic::catch_unwind(|| {
            with_single_fault_check(|| {
                thread_faulted();
                panic!("inside the scope");
            })
        });
        assert!(result.is_err());
        assert!(matches!(FAULT_CHECK_SCOPE.get(), FaultCheckScope::Unscoped));
    }
}
