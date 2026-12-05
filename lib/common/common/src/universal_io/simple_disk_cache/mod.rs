mod async_io;
mod config;
mod file;
mod fs;

mod local_state;
mod meta;
pub mod pipeline;
mod placeholder;
#[cfg(test)]
mod tests;

use std::ops::Range;

pub use config::{DiskCacheConfig, MirrorMode};
pub use file::DiskCache;
pub use fs::{DiskCacheFs, DiskCacheFsContext};

use self::local_state::LocalState;
use crate::mmap::AdviceSetting;
use crate::universal_io::{
    OpenOptions, Populate, UniversalReadAsync, UniversalReadFs, UniversalReadFsAsync,
};

/// Trait bundle for remote backends that can be cached by [`DiskCache`].
///
/// Requires [`UniversalReadAsync`]: cache misses and async open-time prefills
/// fetch from the remote via `read_bytes_async`.
pub trait DiskCacheRemote:
    UniversalReadAsync<
        Fs: Clone + Send + Sync + UniversalReadFsAsync<OpenExtra: Clone + Send + Sync>,
        ReadPipeline<'static, ()>: Send,
        ReadPipeline<'static, Range<u32>>: Send,
    > + 'static
{
}

impl<R> DiskCacheRemote for R
where
    R: UniversalReadAsync + 'static,
    R::Fs: Clone + Send + Sync + UniversalReadFsAsync,
    <R::Fs as UniversalReadFs>::OpenExtra: Clone + Send + Sync,
    R::ReadPipeline<'static, ()>: Send,
    R::ReadPipeline<'static, Range<u32>>: Send,
{
}

/// Files are logically split into fixed-size blocks; the roaring bitmap
/// tracks population on a per-block basis.
///
/// Matches `disk_cache::BLOCK_SIZE` and is a small multiple of typical
/// filesystem block sizes (usually 4 KiB).
pub(super) const BLOCK_SIZE: usize = 16 * 1024; // 16kB

const REMOTE_OPEN_OPTIONS: OpenOptions = OpenOptions {
    writeable: false,
    populate: Populate::No,
    need_sequential: false,
    advice: AdviceSetting::Global,
};

pub(super) fn to_block_range(byte_range: Range<u64>) -> Range<u32> {
    let start = u32::try_from(byte_range.start / BLOCK_SIZE as u64)
        .expect("file too large for block cache (>70 TiB)");
    if byte_range.start >= byte_range.end {
        // empty byte range returns empty block range
        return start..start;
    }
    let end = u32::try_from(byte_range.end.div_ceil(BLOCK_SIZE as u64))
        .expect("file too large for block cache (>70 TiB)");
    start..end
}

/// Expand a requested `byte_range` to the block-aligned region that must be
/// fetched from the remote to cover it, clamped to the file's `len` (EOF).
///
/// Returns the covering block range together with its EOF-clamped byte range,
/// or `None` when `byte_range` is empty.
fn block_aligned_fetch(byte_range: Range<u64>, file_len: u64) -> Option<(Range<u32>, Range<u64>)> {
    let blocks_range = to_block_range(byte_range);
    if blocks_range.is_empty() {
        return None;
    }

    // BLOCK_SIZE aligned, clamped to EOF.
    let byte_offset = u64::from(blocks_range.start) * BLOCK_SIZE as u64;
    let fetch_length = blocks_range.len() as u64 * BLOCK_SIZE as u64;
    let max_length = file_len.saturating_sub(byte_offset);
    let blocks_byte_range = byte_offset..byte_offset + max_length.min(fetch_length);

    // The first block already starts past EOF: nothing valid to fetch.
    if blocks_byte_range.is_empty() {
        return None;
    }

    Some((blocks_range, blocks_byte_range))
}

/// [`block_aligned_fetch`], narrowed to the span of blocks `local` still lacks.
fn missing_fetch(
    local: Option<&LocalState>,
    byte_range: Range<u64>,
    file_len: u64,
) -> Option<(Range<u32>, Range<u64>)> {
    let fetch = block_aligned_fetch(byte_range, file_len)?;
    let Some(local) = local else {
        return Some(fetch);
    };
    let (blocks_range, _) = fetch;
    let fetched = local.fetched.lock();
    let first = blocks_range
        .clone()
        .find(|block| !fetched.contains(*block))?;
    let last = blocks_range.rev().find(|block| !fetched.contains(*block))?;
    let block_size = BLOCK_SIZE as u64;
    block_aligned_fetch(
        u64::from(first) * block_size..(u64::from(last) + 1) * block_size,
        file_len,
    )
}
