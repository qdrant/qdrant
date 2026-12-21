use std::cell::UnsafeCell;
use std::io::ErrorKind;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use fs_err as fs;
use parking_lot::Mutex;
use roaring::RoaringBitmap;

use super::placeholder::PlaceholderRegistry;
use crate::ambient::hw::HwMetric;
use crate::generic_consts::AccessPattern;
use crate::universal_io::simple_disk_cache::BlockSize;
use crate::universal_io::{
    MmapFile, MmapFs, OpenOptions, Populate, UioResult, UniversalIoError, UniversalRead,
    UniversalReadFs, UniversalWrite, mmap as mmap_file,
};

#[derive(Debug)]
pub(crate) struct LocalState {
    /// UnsafeCell so that we can write to it under non-mut reference.
    /// Such as when the pipeline reads from remote first.
    pub mmap: UnsafeCell<MmapFile>,
    /// Bitmask to know which blocks have been fetched so far.
    pub fetched: Mutex<RoaringBitmap>,
    /// Fast-path flag: when true, the mmap is fully populated and the
    /// `fetched` bitmap can be skipped on the read hot path.
    pub fully_populated: AtomicBool,
    /// In-flight fetches across pipelines for this local mirror.
    pub placeholders: Arc<PlaceholderRegistry>,
    /// Size of the blocks `fetched` counts.
    pub(super) block_size: BlockSize,
}

unsafe impl Sync for LocalState {}

impl LocalState {
    pub(super) fn new(
        local_path: impl AsRef<Path>,
        len: u64,
        options: OpenOptions,
        block_size: BlockSize,
    ) -> UioResult<Self> {
        if let Some(parent) = local_path.as_ref().parent() {
            fs::create_dir_all(parent)?;
        }

        let OpenOptions {
            writeable: _, // always needs to be writeable
            need_sequential,
            populate: _, // this is handled externally to LocalState
            advice,
        } = options;

        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(local_path.as_ref())?;

        file.set_len(len)?;
        let mmap = MmapFs.open(
            local_path.as_ref(),
            OpenOptions {
                writeable: true,
                need_sequential,
                populate: Populate::No,
                advice,
            },
            (),
        )?;

        Ok(LocalState {
            mmap: UnsafeCell::new(mmap),
            fetched: Mutex::new(RoaringBitmap::new()),
            fully_populated: AtomicBool::new(false),
            placeholders: Arc::new(PlaceholderRegistry::new()),
            block_size,
        })
    }

    /// Reopen a mirror a previous instance left behind, trusting `fetched` for
    /// its blocks. `None` if the file is gone or not `len` bytes long.
    pub(super) fn reuse(
        local_path: impl AsRef<Path>,
        len: u64,
        fetched: RoaringBitmap,
        options: OpenOptions,
        block_size: BlockSize,
    ) -> UioResult<Option<Self>> {
        let OpenOptions {
            writeable: _,
            need_sequential,
            populate: _,
            advice,
        } = options;

        match fs::metadata(local_path.as_ref()) {
            Ok(metadata) if metadata.len() == len => {}
            Ok(_) => return Ok(None),
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        }

        let mmap = MmapFs.open(
            local_path.as_ref(),
            OpenOptions {
                writeable: true,
                need_sequential,
                populate: Populate::No,
                advice,
            },
            (),
        )?;

        let total_blocks = len.div_ceil(block_size.bytes());
        let fully_populated = fetched.len() == total_blocks;
        Ok(Some(LocalState {
            mmap: UnsafeCell::new(mmap),
            fetched: Mutex::new(fetched),
            fully_populated: AtomicBool::new(fully_populated),
            placeholders: Arc::new(PlaceholderRegistry::new()),
            block_size,
        }))
    }

    pub(super) fn fetched_blocks(&self) -> RoaringBitmap {
        self.fetched.lock().clone()
    }

    pub(super) fn resize(&mut self, local_path: impl AsRef<Path>, new_len: u64) -> UioResult<()> {
        let mmap = self.mmap.get_mut();
        let current_len = mmap.len::<u8>()?;
        if current_len == new_len {
            return Ok(());
        }
        if current_len > new_len {
            return Err(UniversalIoError::Io(std::io::Error::new(
                ErrorKind::Unsupported,
                "Shrinking the file is not supported",
            )));
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(false)
            .open(local_path.as_ref())?;

        file.set_len(new_len)?;

        // We just sized the file ourselves — no need for a full `reopen`
        // that stats it again.
        mmap.grow_mapping(new_len)?;

        *self.fully_populated.get_mut() = false;

        // The previous tail block may have been only partially populated (its
        // fetch was clamped to the old EOF). `set_len` zero-filled the bytes
        // between the old EOF and the next block boundary, so the block is no
        // longer accurate. Drop it from `fetched` to force a re-fetch on the
        // next read.
        let block_size = self.block_size.bytes();
        if current_len % block_size != 0 {
            let partial_tail_block = (current_len / block_size) as u32;
            self.fetched.lock().remove(partial_tail_block);
        }

        Ok(())
    }

    /// Forget the blocks of `blocks_range`: they are fetched, or written, again.
    pub(super) fn forget_blocks(&mut self, blocks_range: Range<u32>) {
        self.fetched.get_mut().remove_range(blocks_range);
        *self.fully_populated.get_mut() = false;
    }

    /// Write `bytes` at byte `offset` of the mirror, without marking any block fetched.
    pub(super) fn write_at(&mut self, offset: u64, bytes: &[u8]) -> UioResult<()> {
        self.mmap.get_mut().write(offset, bytes)
    }

    pub(super) fn write_unfetched_at(&mut self, offset: u64, bytes: &[u8]) -> UioResult<()> {
        let fetched = self.fetched.get_mut();
        write_unfetched(self.mmap.get_mut(), fetched, self.block_size, offset, bytes)
    }

    pub(super) fn first_unfetched_byte(&self) -> Option<u64> {
        let len = self
            .mmap()
            .len::<u8>()
            .expect("MmapFile::len is infallible");
        let fetched = self.fetched.lock();
        let first = fetched
            .iter()
            .zip(0u32..)
            .find_map(|(block, index)| (block != index).then_some(index))
            .unwrap_or(fetched.len() as u32);
        let offset = self.block_size.block_start(first);
        (offset < len).then_some(offset)
    }

    /// Mark every block as fetched, once the whole file was written to the mirror.
    pub(super) fn mark_fully_fetched(&self) {
        let len = self
            .mmap()
            .len::<u8>()
            .expect("MmapFile::len is infallible");
        let blocks = u32::try_from(len.div_ceil(self.block_size.bytes()))
            .expect("file too large for block cache (>70 TiB)");
        self.fetched.lock().insert_range(0..blocks);
        self.fully_populated.store(true, Ordering::Release);
    }

    pub(super) fn mmap(&self) -> &MmapFile {
        // SAFETY: we have `&self` reference
        unsafe { self.mmap.get().as_ref_unchecked() }
    }

    /// Whether `blocks_range` is already cached locally.
    ///
    /// Cheap when the file is fully populated (one relaxed atomic load);
    /// otherwise locks `fetched` and checks the bitmap.
    pub(super) fn contains(&self, blocks_range: Range<u32>) -> bool {
        if self.fully_populated.load(Ordering::Acquire) {
            return true;
        }
        self.fetched.lock().contains_range(blocks_range)
    }

    /// The blocks of `blocks_range` from its first to its last block not cached yet, if any.
    pub(super) fn missing_span(&self, blocks_range: Range<u32>) -> Option<Range<u32>> {
        let fetched = self.fetched.lock();
        let mut missing = blocks_range.filter(|&block| !fetched.contains(block));
        let start = missing.next()?;
        let end = missing.next_back().unwrap_or(start) + 1;
        Some(start..end)
    }

    /// # Safety
    /// `byte_range` must have been populated first, caller must ensure `self.fetched` references the
    /// blocks for the byte range.
    pub(super) unsafe fn read_mmap_bytes<P: AccessPattern>(
        &self,
        range: Range<u64>,
    ) -> UioResult<&[u8]> {
        let mmap_bytes = self.mmap().as_bytes::<P>();
        let bytes = mmap_file::read_bytes(mmap_bytes, range)?;
        HwMetric::RemoteIoCachedRead.bump(bytes.len());
        Ok(bytes)
    }

    /// Write the blocks of `blocks_range` not fetched yet and mark the whole range fetched.
    ///
    /// # Safety
    /// `bytes` must be the remote content of `blocks_range`, clamped to EOF. The
    /// blocks already fetched are left as they are, so readers of them are never raced.
    pub(super) unsafe fn write_mmap_bytes(&self, bytes: &[u8], blocks_range: Range<u32>) {
        // SAFETY: only unfetched blocks are written, under the `fetched` lock, and no
        // reader touches a block before it is marked fetched.
        let mmap = unsafe { self.mmap.get().as_mut_unchecked() };
        if self.fully_populated.load(Ordering::Acquire) {
            return;
        }

        let mut fetched = self.fetched.lock();
        if fetched.contains_range(blocks_range.clone()) {
            return;
        }

        let byte_offset = self.block_size.block_start(blocks_range.start);

        let max_len = mmap
            .len::<u8>()
            .expect("MmapFile::len is infallible")
            .saturating_sub(byte_offset);
        assert_eq!(
            bytes.len() as u64,
            max_len.min(blocks_range.len() as u64 * self.block_size.bytes())
        );

        write_unfetched(mmap, &fetched, self.block_size, byte_offset, bytes)
            .expect("MmapFile::write is infallible");

        fetched.insert_range(blocks_range);

        // If every block is now populated, turn `fully_populated` on.
        let total_blocks = mmap
            .len::<u8>()
            .expect("MmapFile::len is infallible")
            .div_ceil(self.block_size.bytes());
        if fetched.len() == total_blocks {
            self.fully_populated.store(true, Ordering::Release);
        }
    }
}

fn write_unfetched(
    mmap: &mut MmapFile,
    fetched: &RoaringBitmap,
    block_size: BlockSize,
    offset: u64,
    bytes: &[u8],
) -> UioResult<()> {
    let block_size = block_size.bytes();
    let end = offset + bytes.len() as u64;
    let mut pos = offset;
    while pos < end {
        let block = pos / block_size;
        let next = ((block + 1) * block_size).min(end);
        let index = u32::try_from(block).expect("file too large for block cache (>70 TiB)");
        if !fetched.contains(index) {
            let slice = (pos - offset) as usize..(next - offset) as usize;
            mmap.write(pos, &bytes[slice])?;
        }
        pos = next;
    }
    Ok(())
}
