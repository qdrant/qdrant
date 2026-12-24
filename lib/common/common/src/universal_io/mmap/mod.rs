mod async_io;
#[cfg(unix)]
mod memory_stats;
mod pipeline;

use std::borrow::Cow;
use std::io::ErrorKind;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::{fs, io, slice};

use memmap2::MmapRaw;
use parking_lot::Mutex;

use self::pipeline::MmapReadPipeline;
use super::traits::{UniversalReadFs, UniversalWriteFs};
use super::*;
use crate::ext::aligned_vec::ACow;
use crate::generic_consts::{AccessPattern, Random};
use crate::mmap::{Advice, AdviceSetting, MULTI_MMAP_IS_SUPPORTED, Madviseable as _};

/// Filesystem handle for local mmap-backed files. Stateless.
#[derive(Debug, Default, Clone, Copy)]
pub struct MmapFs;

impl UniversalReadFs for MmapFs {
    type File = MmapFile;
    type OpenExtra = ();
    type ContextConfig = ();

    fn from_context(_: ()) -> UioResult<Self> {
        Ok(MmapFs)
    }

    fn list_files(&self, dir: &Path) -> UioResult<Vec<ListedFile>> {
        local_file_ops::local_list_files(dir)
    }

    fn prefix_list_files(&self, prefix_path: &Path) -> UioResult<Vec<ListedFile>> {
        local_file_ops::local_prefix_list_files(prefix_path)
    }

    fn exists(&self, path: &Path) -> UioResult<bool> {
        fs_err::exists(path).map_err(UniversalIoError::from)
    }

    fn open(
        &self,
        path: impl AsRef<Path>,
        options: OpenOptions,
        _extra: (),
    ) -> UioResult<MmapFile> {
        MmapFile::open_inner(path, options)
    }
}

impl UniversalWriteFs for MmapFs {
    type AppendFile = MmapFile;

    fn create(&self, path: &Path, expected_length: usize) -> UioResult<()> {
        local_file_ops::local_create(path, expected_length)
    }

    fn create_dir(&self, path: &Path) -> UioResult<()> {
        local_file_ops::local_create_dir(path)
    }

    fn remove(&self, path: &Path) -> UioResult<()> {
        local_file_ops::local_remove(path)
    }

    fn remove_dir(&self, path: &Path) -> UioResult<()> {
        local_file_ops::local_remove_dir(path)
    }

    fn atomic_save(&self, path: &Path, bytes: &[u8]) -> UioResult<()> {
        local_file_ops::local_atomic_save(path, bytes)
    }

    /// The very handle [`UniversalReadFs::open`] hands out: an [`MmapFile`]
    /// appends through a dedicated `O_APPEND` fd of its own.
    fn open_append(&self, path: impl AsRef<Path>, options: OpenOptions) -> UioResult<MmapFile> {
        MmapFile::open_inner(path, options.for_append())
    }
}

/// A memory-mapped local file handle.
///
/// `Clone` is deliberately not implemented because it's unsound to `reopen`
/// while a clone is still in use.
#[derive(Debug)]
pub struct MmapFile {
    path: PathBuf,

    writeable: bool,
    /// The whole mapping was faulted into RAM.
    /// Lets `will_need` skip its per-batch `thread_faulted` syscall.
    resident: AtomicBool,
    /// The file lives on a RAM-backed filesystem (tmpfs, ramfs), see [`is_on_ram_fs`].
    ///
    /// Its page cache is its only storage, so there is nothing to read ahead or populate.
    /// Populating would only cost time and, on tmpfs, allocate zero-filled pages for the
    /// file's holes, which then stay in the file and use memory.
    on_ram_fs: bool,
    #[cfg_attr(target_os = "linux", expect(dead_code))]
    advice: AdviceSetting,

    /// Dedicated `O_APPEND` fd, lazily opened on the first
    /// [`UniversalAppend::append`]. Kept separate from the mmap so appends
    /// cannot disturb the mapping.
    append_file: Arc<OnceLock<fs_err::File>>,

    // `mmap` and `mmap_seq` own the mmaps.
    mmap: Arc<Mutex<MmapRaw>>,
    mmap_seq: Option<Arc<Mutex<MmapRaw>>>,

    // `len`, `ptr`, `ptr_seq` contain the same values as `mmap`, `mmap_seq`,
    // but duplicated here to avoid `Arc`/`Option` overhead in hot loops.
    /// Length of [`Self::mmap`].
    len: usize,
    /// Points to [`Self::mmap`].
    ptr: SendSyncPtr,
    /// Points to [`Self::mmap_seq`] (if present) or fallbacks to [`Self::mmap`].
    ptr_seq: SendSyncPtr,

    /// Identity of the file [`Self::mmap`] maps. The path may later name a different file (the
    /// writer deleted and recreated it), which [`UniversalRead::live_reload`] must not mistake for
    /// growth of the mapped one.
    file_id: FileId,
}

/// Identity of a file on disk, telling it apart from a different file that later took its path.
///
/// Device and inode number on Unix. Elsewhere every file compares equal, so nothing is detected
/// there: Windows does not let a mapped file be deleted to begin with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl FileId {
    fn of(metadata: &fs::Metadata) -> Self {
        cfg_select! {
            unix => {
                use std::os::unix::fs::MetadataExt as _;
                Self {
                    dev: metadata.dev(),
                    ino: metadata.ino(),
                }
            }
            _ => {
                let _ = metadata;
                Self {}
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct SendSyncPtr(*mut u8);
unsafe impl Send for SendSyncPtr {}
unsafe impl Sync for SendSyncPtr {}

impl MmapFile {
    /// Internal open helper, used by `MmapFs::open`.
    pub(super) fn open_inner(path: impl AsRef<Path>, options: OpenOptions) -> UioResult<Self> {
        let OpenOptions {
            writeable,
            need_sequential,
            populate,
            advice,
        } = options;

        let (populate, populate_range) = match populate {
            Populate::Auto => (Self::populate_auto(), None),
            Populate::No => (false, None),
            // Sub-range is populated asynchronously with `MADV_WILLNEED` (see below)
            Populate::Partial(range) => (false, Some(range)),
            Populate::PreferBackground | // mmap does not yet implement background populate
            Populate::Blocking => (true, None),
        };

        let (file, file_id) = open_file(path.as_ref(), writeable)?;
        let on_ram_fs = is_on_ram_fs(&file);
        let mmap = map_file(&file, writeable, populate && !on_ram_fs, advice)?;
        let ptr = SendSyncPtr(mmap.as_mut_ptr());

        let (mmap_seq, len, ptr_seq) = if need_sequential && *MULTI_MMAP_IS_SUPPORTED {
            let mmap_seq = map_file_sequential(&file)?;

            let len = std::cmp::min(mmap.len(), mmap_seq.len());
            let ptr_seq = SendSyncPtr(mmap_seq.as_mut_ptr());
            (Some(mmap_seq), len, ptr_seq)
        } else {
            (None, mmap.len(), ptr)
        };

        let mmap = Self {
            path: path.as_ref().into(),
            writeable,
            resident: AtomicBool::new(populate),
            on_ram_fs,
            advice,
            append_file: Arc::new(OnceLock::new()),
            mmap: Arc::new(Mutex::new(mmap)),
            mmap_seq: mmap_seq.map(|mmap_seq_| Arc::new(Mutex::new(mmap_seq_))),
            len,
            ptr,
            ptr_seq,
            file_id,
        };

        // `MADV_WILLNEED` reads the range ahead in a few large I/Os, even under `MADV_RANDOM`
        if let Some(range) = populate_range
            && !on_ram_fs
            && !crate::low_memory::low_memory_mode().skip_populate()
        {
            let bytes = mmap.as_bytes::<Random>();
            let range = range.into_byte_range::<u8>();
            let end = (range.end as usize).min(bytes.len());
            if let Some(region) = bytes.get(range.start as usize..end) {
                crate::mmap::advice::will_need_multiple_pages(region);
            }
        }

        Ok(mmap)
    }
}

impl UniversalRead for MmapFile {
    type Fs = MmapFs;

    type ReadPipeline<'a, U>
        = MmapReadPipeline<'a, U>
    where
        Self: 'a,
        U: UserData;

    fn live_reload(&mut self) -> UioResult<()> {
        let old_len = self.len as u64;
        let metadata = fs_err::File::open(self.path())
            .map_err(|err| UniversalIoError::extract_not_found(err, self.path()))?
            .metadata()?;
        // The length below is the new file's, while the mapping stays on the old one: growing the
        // mapping to it would fault (SIGBUS) on reads past the old file's end, and serve the old
        // file's contents before that. The caller has to open the new file instead.
        if FileId::of(&metadata) != self.file_id {
            return Err(UniversalIoError::Io(io::Error::other(format!(
                "{} was replaced by a different file since it was mapped, it must be reopened",
                self.path.display(),
            ))));
        }
        let new_len = metadata.len();
        if new_len < old_len {
            return Err(UniversalIoError::Io(io::Error::new(
                ErrorKind::UnexpectedEof,
                format!(
                    "Reopen encountered a smaller file than expected; old_len: {old_len}, new_len: {new_len}"
                ),
            )));
        }
        if new_len == old_len {
            return Ok(());
        }

        let populate = *self.resident.get_mut();
        self.remap_to(new_len as usize, populate)
    }

    fn read_bytes<P: AccessPattern>(
        &self,
        range: Range<u64>,
        _access_pattern: P,
        _align: usize,
    ) -> UioResult<ACow<'_>> {
        let mmap = self.as_bytes::<P>();
        let bytes = read_bytes(mmap, range)?;
        Ok(ACow::Borrowed(bytes))
    }

    /// Override the default pipeline-based for better performance.
    fn read_iter<P: AccessPattern, T: Item, U: UserData>(
        &self,
        ranges: impl IntoIterator<Item = (U, ReadRange)>,
        _access_pattern: P,
    ) -> UioResult<impl Iterator<Item = UioResult<(U, Cow<'_, [T]>)>>> {
        let bytes = self.as_bytes::<P>();
        Ok(ranges.into_iter().map(move |(user_data, range)| {
            let items = read_bytemuck::<T>(bytes, range)?;
            Ok((user_data, Cow::Borrowed(items)))
        }))
    }

    /// Override the default pipeline-based for better performance.
    fn read_batch<P: AccessPattern, T: Item, U: UserData, E: From<UniversalIoError>>(
        &self,
        ranges: impl IntoIterator<Item = (U, ReadRange)>,
        _access_pattern: P,
        mut callback: impl FnMut(U, &[T]) -> Result<(), E>,
    ) -> Result<(), E> {
        let bytes = self.as_bytes::<P>();
        for (user_data, range) in ranges {
            let items = read_bytemuck::<T>(bytes, range)?;
            callback(user_data, items)?;
        }
        Ok(())
    }

    fn len<T>(&self) -> UioResult<u64> {
        let len = self.len / size_of::<T>();
        Ok(len as u64)
    }

    fn populate(&self) -> UioResult<()> {
        if !self.on_ram_fs {
            self.mmap.lock().populate();
            // A populate cut short by its stop flag left the file partly cold
            if crate::ambient::is_stopped() {
                return Ok(());
            }
        }
        self.resident.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn populate_auto() -> bool {
        false
    }

    fn will_need(&self, byte_ranges: impl Iterator<Item = Range<u64>>) {
        if self.on_ram_fs || self.resident.load(Ordering::Relaxed) {
            // Already in RAM
            return;
        }
        if !crate::mmap::advice::thread_faulted().unwrap_or(false) {
            return;
        }
        let bytes = self.as_bytes::<Random>();
        for range in byte_ranges {
            if let Ok(region) = read_bytes(bytes, range) {
                crate::mmap::advice::will_need(region);
            }
        }
    }

    fn clear_ram_cache(&self) -> UioResult<()> {
        self.resident.store(false, Ordering::Relaxed);
        // `MADV_PAGEOUT` skips pages with more than one page-table reference,
        // `POSIX_FADV_DONTNEED` skips pages with any: with `need_sequential`'s two
        // mappings, pages faulted through both survive either call. Zapping the PTEs
        // first leaves the page cache evictable — the mappings stay valid and refault
        // on access. Dirty pages are kept, not lost; flushing first evicts them too.
        //
        // SAFETY: `map_file` only creates `MAP_SHARED` file-backed mappings
        // (`map_raw`/`map_raw_read_only`), for which `MADV_DONTNEED` only drops
        // the page-table entries and never discards data.
        unsafe {
            self.mmap.lock().drop_page_tables(&self.path);
            if let Some(mmap_seq) = &self.mmap_seq {
                mmap_seq.lock().drop_page_tables(&self.path);
            }
        }
        crate::fs::clear_disk_cache(&self.path)?;
        Ok(())
    }

    fn kind() -> UniversalKind {
        UniversalKind::Mmap
    }
}

impl UniversalWrite for MmapFile {
    fn write<T: bytemuck::Pod>(&mut self, byte_offset: ByteOffset, items: &[T]) -> UioResult<()> {
        let mmap = self.as_bytes_mut()?;
        write(mmap, byte_offset, items)?;
        Ok(())
    }

    fn write_batch<'a, T: bytemuck::Pod>(
        &mut self,
        offset_data: impl IntoIterator<Item = (ByteOffset, &'a [T])>,
    ) -> UioResult<()> {
        let mmap = self.as_bytes_mut()?;

        for (byte_offset, items) in offset_data {
            write(mmap, byte_offset, items)?;
        }

        Ok(())
    }
}

impl UniversalFlush for MmapFile {
    fn flusher(&self) -> Flusher {
        let mmap = self.mmap.clone();
        let append_file = self.append_file.clone();
        let flusher = move || {
            {
                // flushing empty mmap returns error on some platforms
                let mmap = mmap.lock();
                if mmap.len() > 0 {
                    mmap.flush()?;
                }
            }

            // Appends change the file size, and `msync` alone does not
            // persist size metadata — also fdatasync when any handle of
            // this file has appended. The shared cell is read at flush
            // time, so appends through clones, or appends made after this
            // flusher was created, are covered too.
            if let Some(file) = append_file.get() {
                file.sync_data()?;
            }

            Ok(())
        };

        Box::new(flusher)
    }
}

impl UniversalAppend for MmapFile {
    fn append<T: bytemuck::Pod>(&mut self, offset: ByteOffset, data: &[T]) -> UioResult<()> {
        let bytes: &[u8] = bytemuck::cast_slice(data);
        if bytes.is_empty() {
            return Ok(());
        }

        {
            let mut fd = self.append_fd()?;
            self.check_append_offset(fd, offset)?;
            io::Write::write_all(&mut fd, bytes)?;
        }

        // Remap so reads and `len` through this handle see the growth.
        self.grow_mapping(offset + bytes.len() as u64)?;

        Ok(())
    }

    fn append_batch<'a, T: bytemuck::Pod>(
        &mut self,
        offset: ByteOffset,
        items: impl IntoIterator<Item = &'a [T]>,
    ) -> UioResult<()> {
        let (mut slices, total) = local_file_ops::collect_append_slices(items);
        if total == 0 {
            return Ok(());
        }

        {
            let fd = self.append_fd()?;
            self.check_append_offset(fd, offset)?;
            local_file_ops::write_all_vectored(fd, &mut slices)?;
        }

        self.grow_mapping(offset + total as u64)?;

        Ok(())
    }
}

impl MmapFile {
    /// Grow the mapping to `new_len` without consulting the filesystem: the
    /// caller already knows the file's new length (an append it just made,
    /// or a `set_len` it just issued), so the `open`+`fstat`+`close` of a
    /// full [`live_reload`](UniversalRead::live_reload) is skipped. Unlike a reopen,
    /// the non-Linux re-mmap never re-populates: growth is mapping
    /// maintenance, and re-faulting the whole file would make each append
    /// O(file size) for handles opened with [`Populate::Blocking`].
    pub(crate) fn grow_mapping(&mut self, new_len: u64) -> UioResult<()> {
        debug_assert!(new_len as usize >= self.len, "grow_mapping cannot shrink");
        if new_len as usize == self.len {
            return Ok(());
        }

        self.remap_to(new_len as usize, false)
    }

    /// Remap both mmaps to `new_len` and refresh the cached pointers.
    ///
    /// `populate` only applies to the non-Linux path, which rebuilds the
    /// mapping from scratch; the Linux `mremap` keeps residency as is.
    fn remap_to(&mut self, new_len: usize, populate: bool) -> UioResult<()> {
        let mut mmap = self.mmap.lock();
        let mut mmap_seq = self.mmap_seq.as_ref().map(|m| m.lock());
        cfg_select! {
            // in linux, we can use `MmapRaw::remap`
            target_os = "linux" => {
                let _ = populate;

                // SAFETY:
                // We use may_move = true, since `remap` can fail if we don't allow it.
                // Moving is sound for *this* handle: `&mut self` keeps its reads out
                // while the cached pointers below are refreshed. Clones share this
                // mapping but keep their own pointer copies — per the contract
                // documented on `MmapFile` they must `reopen()` before reading after
                // any growth, so no live reference into the old location exists.
                let remap_options = memmap2::RemapOptions::new().may_move(true);
                unsafe { mmap.remap(new_len, remap_options)? };

                // `remap` may have moved the primary mapping. Update its pointer before
                // remapping the sequential one, so a failure there can't leave it dangling.
                let ptr = SendSyncPtr(mmap.as_mut_ptr());
                self.ptr = ptr;

                if let Some(mmap_seq) = mmap_seq.as_mut() {
                    unsafe { mmap_seq.remap(new_len, remap_options)? };
                }

                let ptr_seq = mmap_seq
                    .as_ref()
                    .map(|m| SendSyncPtr(m.as_mut_ptr()))
                    .unwrap_or(ptr);
                let len = new_len;
                // `mremap` doesn't fault in the grown tail.
                let resident = false;
            }
            // otherwise, let's open again
            _ => {
                let _ = new_len; // suppress unused variable lint.
                // Map both before replacing either: on error the handle stays untouched,
                // instead of `ptr`/`ptr_seq` pointing into a dropped mapping.
                let (file, file_id) = open_file(self.path(), self.writeable)?;
                let new_mmap = map_file(
                    &file,
                    self.writeable,
                    populate && !self.on_ram_fs,
                    self.advice,
                )?;
                let new_mmap_seq = mmap_seq
                    .as_mut()
                    .map(|mmap_seq| map_file_sequential(&file).map(|new| (mmap_seq, new)))
                    .transpose()?;

                *mmap = new_mmap;
                self.file_id = file_id;
                let resident = populate;
                let ptr = SendSyncPtr(mmap.as_mut_ptr());

                let (len, ptr_seq) = match new_mmap_seq {
                    Some((mmap_seq, new_mmap_seq)) => {
                        **mmap_seq = new_mmap_seq;
                        (
                            std::cmp::min(mmap.len(), mmap_seq.len()),
                            SendSyncPtr(mmap_seq.as_mut_ptr()),
                        )
                    }
                    None => (mmap.len(), ptr),
                };
            }
        }

        self.ptr = ptr;
        self.ptr_seq = ptr_seq;
        self.len = len;
        *self.resident.get_mut() = resident;

        Ok(())
    }

    /// The append precondition: the file must currently end at `offset`.
    /// The fd is statted — not the mapping length, which can be stale when
    /// the file grew externally — so a stale handle gets a clean conflict.
    fn check_append_offset(&self, fd: &fs_err::File, offset: ByteOffset) -> UioResult<()> {
        let file_len = fd.metadata()?.len();
        if file_len != offset {
            return Err(UniversalIoError::AppendOffsetConflict {
                path: self.path.clone(),
                offset,
            });
        }

        Ok(())
    }

    /// Lazily open (and cache) a dedicated `O_APPEND` fd used exclusively for
    /// appends. Every `write(2)`/`writev(2)` through it is an atomic
    /// grow+write at the file's current end, so growth cannot leave a
    /// zero-filled window behind.
    fn append_fd(&self) -> UioResult<&fs_err::File> {
        self.require_writeable("append")?;

        if let Some(file) = self.append_file.get() {
            return Ok(file);
        }

        let file = fs_err::OpenOptions::new()
            .append(true)
            .open(&self.path)
            .map_err(|err| UniversalIoError::extract_not_found(err, &self.path))?;

        // A clone may have raced the initialization (concurrent appenders
        // are out of contract, but stay sound): exactly one fd is kept, a
        // losing one is dropped.
        Ok(self.append_file.get_or_init(|| file))
    }
}

/// Opens `path` and returns the handle with the identity of the file it opened.
///
/// Every mapping of an [`MmapFile`] is made from this one handle, never by opening the path again:
/// the writer may replace the file at `path` in between, and the mappings and the identity must
/// all be of the same file.
#[expect(clippy::disallowed_types)]
fn open_file(path: &Path, write: bool) -> UioResult<(fs::File, FileId)> {
    // TODO: `fs_err` can cause panic when run on a single-threaded Tokio runtime
    let file = fs::OpenOptions::new()
        .read(true)
        .write(write)
        .open(path)
        .map_err(|err| UniversalIoError::extract_not_found(err, path))?;

    // Same `std` handle as above, see the `fs_err` TODO
    #[expect(clippy::disallowed_methods)]
    let metadata = file.metadata()?;

    Ok((file, FileId::of(&metadata)))
}

/// Whether `file` is on a RAM-backed filesystem: tmpfs or ramfs.
///
/// The page cache of such a file is its storage: its pages are never read from a device, so
/// populating or reading them ahead gains nothing. On tmpfs, populating a hole even allocates
/// a zero-filled page that stays in the file. `false` if unknown, or on other platforms.
#[expect(clippy::disallowed_types)] // see the `fs_err` TODO in `open_file`
fn is_on_ram_fs(file: &fs::File) -> bool {
    cfg_select! {
        target_os = "linux" => {
            use nix::sys::statfs::{FsType, TMPFS_MAGIC, fstatfs};

            /// `RAMFS_MAGIC` of `linux/magic.h`, which neither `nix` nor `libc` define.
            const RAMFS_MAGIC: FsType = FsType(0x8584_58f6);

            match fstatfs(file) {
                Ok(stat) => {
                    let fs_type = stat.filesystem_type();
                    fs_type == TMPFS_MAGIC || fs_type == RAMFS_MAGIC
                }
                Err(_) => false,
            }
        }
        _ => {
            let _ = file;
            false
        }
    }
}

/// The read-only [`Advice::Sequential`] mapping of a `need_sequential` file.
#[expect(clippy::disallowed_types)] // see the `fs_err` TODO in `open_file`
fn map_file_sequential(file: &fs::File) -> UioResult<MmapRaw> {
    map_file(
        file,
        false,
        false,
        AdviceSetting::Advice(Advice::Sequential),
    )
}

#[expect(clippy::disallowed_types)] // see the `fs_err` TODO in `open_file`
fn map_file(
    file: &fs::File,
    write: bool,
    populate: bool,
    advice: AdviceSetting,
) -> UioResult<MmapRaw> {
    let mmap = if write {
        memmap2::MmapOptions::new().map_raw(file)?
    } else {
        memmap2::MmapOptions::new().map_raw_read_only(file)?
    };

    if populate {
        mmap.populate();
    }

    mmap.madvise(advice.resolve())?;

    Ok(mmap)
}

impl MmapFile {
    /// Returns the path of the underlying file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns total file size on disk in bytes.
    pub fn disk_bytes(&self) -> std::io::Result<u64> {
        Ok(fs_err::metadata(&self.path)?.len())
    }

    /// Returns the number of bytes currently resident in RAM (page cache),
    /// measured via `mincore`. This is a point-in-time approximation.
    #[cfg(unix)]
    pub fn resident_bytes(&self) -> std::io::Result<u64> {
        let len = self.len;
        if len == 0 {
            return Ok(0);
        }

        let page_size = crate::mmap::advice::page_size()
            .ok_or_else(|| std::io::Error::other("failed to determine page size"))?;
        let num_pages = len.div_ceil(page_size);
        let mut vec = vec![0u8; num_pages];

        // SAFETY: `self.ptr.as_ptr()` is a valid page-aligned pointer for `len` bytes
        // (guaranteed by memmap2). `vec` is correctly sized for `num_pages` entries.
        let ret = unsafe { nix::libc::mincore(self.ptr.0.cast(), len, vec.as_mut_ptr().cast()) };
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }

        // `mincore` writes one byte per page. The least significant bit indicates
        // whether the page is currently resident in RAM (page cache).
        // See: https://man7.org/linux/man-pages/man2/mincore.2.html
        let resident_pages = vec.iter().filter(|&&b| b & 1 != 0).count();
        let resident_bytes = (resident_pages * page_size).min(len) as u64;
        Ok(resident_bytes)
    }

    /// Opens a file as a read-only `MmapFile` and returns its memory stats.
    ///
    /// This creates a temporary `MmapFile` to measure `mincore` residency,
    /// ensuring all measurements go through the same mmap path.
    #[cfg(unix)]
    pub fn probe_memory_stats(path: impl AsRef<Path>) -> std::io::Result<(u64, u64)> {
        memory_stats::probe_memory_stats(path)
    }
}

impl MmapFile {
    pub(crate) fn as_bytes<P: AccessPattern>(&self) -> &[u8] {
        let ptr = if P::IS_SEQUENTIAL {
            self.ptr_seq
        } else {
            self.ptr
        };
        // SAFETY: `ptr`/`len` match the shared mapping unless this handle
        // missed a growth through a sibling clone — excluded by the
        // reopen-before-read contract documented on `MmapFile`.
        unsafe { slice::from_raw_parts(ptr.0, self.len) }
    }

    fn as_bytes_mut(&mut self) -> UioResult<&mut [u8]> {
        self.require_writeable("as_bytes_mut")?;

        // SAFETY: see `as_bytes`.
        unsafe { Ok(slice::from_raw_parts_mut(self.ptr.0, self.len)) }
    }

    fn require_writeable(&self, operation: &str) -> UioResult<()> {
        if !self.writeable {
            return Err(UniversalIoError::Io(io::Error::new(
                ErrorKind::PermissionDenied,
                format!("{operation} requires a handle opened with writeable=true"),
            )));
        }

        Ok(())
    }
}

#[inline]
pub(crate) fn read_bytes(bytes: &[u8], range: Range<u64>) -> UioResult<&[u8]> {
    bytes
        .get(range.start as usize..range.end as usize)
        .ok_or_else(|| UniversalIoError::OutOfBounds {
            start: range.start,
            end: range.end,
            elements: bytes.len(),
        })
}

#[inline]
pub(crate) fn read_bytemuck<T: Item>(bytes: &[u8], range: ReadRange) -> UioResult<&[T]> {
    let ReadRange {
        byte_offset,
        length: items,
    } = range;

    let start = byte_offset as usize;
    let end = start + size_of::<T>() * items as usize;

    let bytes = bytes
        .get(start..end)
        .ok_or_else(|| UniversalIoError::OutOfBounds {
            start: start as _,
            end: end as _,
            elements: bytes.len() / size_of::<T>(),
        })?;

    // `bytemuck::cast_slice` checks that `bytes` size and alignment match `T` requirements
    let items = bytemuck::cast_slice(bytes);
    Ok(items)
}

#[inline]
fn write<T>(mmap: &mut [u8], byte_offset: ByteOffset, items: &[T]) -> UioResult<()>
where
    T: bytemuck::Pod,
{
    let start = byte_offset as usize;
    let end = start + size_of_val(items);

    let mmap_len_bytes = mmap.len();

    let mmap = mmap
        .get_mut(start..end)
        .ok_or_else(|| UniversalIoError::OutOfBounds {
            start: start as _,
            end: end as _,
            elements: mmap_len_bytes / size_of::<T>(),
        })?;

    let bytes = bytemuck::cast_slice(items);
    mmap.copy_from_slice(bytes);

    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use super::*;

    /// `populate` marks the file resident until its RAM cache is cleared or it grows.
    #[cfg(target_os = "linux")]
    #[test]
    fn populate_after_open_is_tracked() {
        let _scope = crate::ambient::test_guard();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("populated.dat");
        fs_err::write(&path, vec![1u8; 64 * 1024]).unwrap();

        let options = OpenOptions {
            writeable: false,
            need_sequential: false,
            populate: Populate::No,
            advice: AdviceSetting::Global,
        };
        let mut mmap = MmapFs.open(&path, options, ()).unwrap();
        assert!(!mmap.resident.load(Ordering::Relaxed));

        mmap.populate().unwrap();
        assert!(mmap.resident.load(Ordering::Relaxed));

        mmap.clear_ram_cache().unwrap();
        assert!(!mmap.resident.load(Ordering::Relaxed));

        mmap.populate().unwrap();
        let mut file = fs_err::OpenOptions::new().append(true).open(&path).unwrap();
        io::Write::write_all(&mut file, &[1u8; 64 * 1024]).unwrap();
        mmap.live_reload().unwrap();
        assert!(!mmap.resident.load(Ordering::Relaxed));
    }

    /// On tmpfs, populating a file allocates its holes as zero-filled pages that stay in the
    /// file. A file there is not populated, neither at open nor later, so its holes stay holes.
    #[cfg(target_os = "linux")]
    #[test]
    fn populate_skipped_on_tmpfs() {
        use std::os::unix::fs::MetadataExt as _;

        const LEN: u64 = 4 * 1024 * 1024;

        let shm = Path::new("/dev/shm");
        let on_tmpfs = nix::sys::statfs::statfs(shm)
            .is_ok_and(|stat| stat.filesystem_type() == nix::sys::statfs::TMPFS_MAGIC);
        if !on_tmpfs {
            eprintln!("skipping: /dev/shm is not a tmpfs");
            return;
        }
        let dir = tempfile::tempdir_in(shm).unwrap();
        let path = dir.path().join("holes.dat");
        fs_err::File::create(&path).unwrap().set_len(LEN).unwrap();
        let allocated = || fs_err::metadata(&path).unwrap().blocks();

        let options = OpenOptions {
            writeable: false,
            need_sequential: false,
            populate: Populate::Blocking,
            advice: AdviceSetting::Global,
        };
        let mmap = MmapFs.open(&path, options, ()).unwrap();
        assert!(mmap.on_ram_fs);
        assert_eq!(allocated(), 0, "populated at open");

        mmap.populate().unwrap();
        assert!(mmap.resident.load(Ordering::Relaxed));
        assert_eq!(allocated(), 0, "populated by populate()");

        // Reads of the holes still see zeros
        let bytes = mmap.as_bytes::<Random>();
        assert!(bytes.iter().step_by(4096).all(|&b| b == 0));
    }

    /// A file deleted and recreated at the same path is a different file, not a grown one:
    /// growing the old mapping to the new length would fault past the old file's end. With
    /// `need_sequential` the file is mapped twice, and both mappings must stay on the same file.
    #[cfg(unix)]
    #[test]
    fn live_reload_rejects_a_replaced_file() {
        use crate::generic_consts::Sequential;

        for need_sequential in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("replaced.dat");
            fs_err::write(&path, [1u8; 16]).unwrap();

            let options = OpenOptions {
                writeable: false,
                need_sequential,
                populate: Populate::No,
                advice: AdviceSetting::Global,
            };
            let mut mmap = MmapFs.open(&path, options, ()).unwrap();

            // Both access patterns serve the file the handle maps.
            let expected = [[1u8; 16], [2u8; 16]].concat();
            let assert_serves_mapped_file = |mmap: &MmapFile| {
                assert_eq!(mmap.len::<u8>().unwrap(), 32);
                assert_eq!(&*mmap.read_bytes(0..32, Random, 1).unwrap(), expected);
                assert_eq!(&*mmap.read_bytes(0..32, Sequential, 1).unwrap(), expected);
            };

            // Growth of the mapped file itself still reloads.
            let mut file = fs_err::OpenOptions::new().append(true).open(&path).unwrap();
            io::Write::write_all(&mut file, &[2u8; 16]).unwrap();
            mmap.live_reload().unwrap();
            assert_serves_mapped_file(&mmap);

            fs_err::remove_file(&path).unwrap();
            fs_err::write(&path, vec![3u8; 64 * 1024]).unwrap();
            let err = mmap.live_reload().unwrap_err();
            assert!(
                err.to_string().contains("replaced"),
                "unexpected error: {err}",
            );
            assert_serves_mapped_file(&mmap);
        }
    }

    /// A `need_sequential` file is mapped twice, and `MADV_PAGEOUT` refuses pages
    /// carrying more than one page-table reference. Without zapping the page tables
    /// first, every page touched through both mappings stays cached forever.
    #[cfg(target_os = "linux")]
    #[test]
    fn clear_ram_cache_evicts_dual_mapped_file() {
        use std::io::Write as _;

        use crate::generic_consts::{Random, Sequential};

        const LEN: u64 = 8 * 1024 * 1024;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dual.dat");

        // On tmpfs the page cache is the backing store, so
        // `POSIX_FADV_DONTNEED` cannot evict anything and the assertion below
        // is unobservable (e.g. `/tmp` on Ubuntu 24.10+). Skip there.
        let fs_type = nix::sys::statfs::statfs(dir.path())
            .unwrap()
            .filesystem_type();
        if fs_type == nix::sys::statfs::TMPFS_MAGIC {
            eprintln!("skipping: tempdir is on tmpfs, fadvise cannot evict its pages");
            return;
        }

        // Synced: only clean pages are evictable.
        let mut file = fs_err::File::create(&path).unwrap();
        file.write_all(&vec![7u8; LEN as usize]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let options = OpenOptions {
            writeable: false,
            need_sequential: true,
            populate: Populate::No,
            advice: AdviceSetting::Global,
        };
        let mmap = MmapFs.open(&path, options, ()).unwrap();

        // Fault every page through both the random and the sequential mapping.
        for bytes in [
            mmap.read_bytes(0..LEN, Random, 1).unwrap(),
            mmap.read_bytes(0..LEN, Sequential, 1).unwrap(),
        ] {
            assert_eq!(
                bytes.iter().map(|byte| u64::from(*byte)).sum::<u64>(),
                7 * LEN
            );
        }

        let (size, resident) = MmapFile::probe_memory_stats(&path).unwrap();
        assert_eq!(size, LEN);
        assert!(resident > LEN / 2, "not cached: {resident} of {size}");

        mmap.clear_ram_cache().unwrap();

        let (_, resident) = MmapFile::probe_memory_stats(&path).unwrap();
        assert!(resident < LEN / 10, "not evicted: {resident} of {size}");
    }
}
