//! The points of the blocks of a sorted array, without the values.
//!
//! A payload index on storage keeps its values sorted, each with its point. A condition selects a
//! run of them, and all it needs of the values within the run is their points. So next to the array
//! lies a list of the points of every block of it, and of every 16 blocks, 256 blocks and so on. A
//! long run is put together of a few long lists. Within a list the points are in ascending order,
//! which leaves 2 bytes of a point of a block, and a few bits of one of a long list.
//!
//! ```text
//! array    | block | block | block | block | block | ...
//! level 0  |  list |  list |  list |  list |  list | ...
//! level 1  |             list of 16 blocks              | ...
//! ```
//!
//! Both files are optional: an index built before them reads the array instead.

mod encoding;
mod layout;
mod plan;
mod reads;

use std::io::Write as _;
use std::ops::Range;
use std::path::{Path, PathBuf};

use common::fs::{atomic_save, clear_disk_cache};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OkNotFound as _, OpenOptions, SortedBlockIndex, TypedStorage, UniversalRead,
    UniversalReadFs,
};

use self::layout::Layout;
pub(super) use self::plan::{BYTES_PER_READ, ListsRead};
pub(super) use self::reads::{FileRead, elements, merge_reads, read_files};
use crate::common::operation_error::{OperationError, OperationResult};

/// The files of [`BlockPoints`] in the directory of an index.
#[derive(Debug, Clone, Copy)]
pub(super) struct BlockPointsFiles {
    /// The lists, one after another.
    pub(super) lists: &'static str,
    /// Where each of them begins.
    pub(super) offsets: &'static str,
}

impl BlockPointsFiles {
    pub(super) fn paths(&self, dir: &Path) -> [PathBuf; 2] {
        let Self { lists, offsets } = self;
        [dir.join(lists), dir.join(offsets)]
    }

    /// Schedules the prefetch of what [`BlockPoints::open`] reads.
    pub(super) fn preopen<S: UniversalRead>(
        &self,
        fs: &impl CachedReadFs<File = S>,
        dir: &Path,
        options: OpenOptions,
    ) {
        let [lists, offsets] = self.paths(dir);
        fs.schedule_open(&lists, Some(options), None);
        fs.schedule_open(&offsets, None, None);
    }
}

/// Lists of the points of the blocks of a sorted array.
pub(super) struct BlockPoints<S> {
    lists: TypedStorage<S, u8>,
    layout: Layout,
}

/// Writes the lists of `sorted`, where `points_of` adds the points of an element to a list.
///
/// `sorted` must be exactly the array that [`SortedBlockIndex::write`] gets.
pub(super) fn write_block_points<T: bytemuck::Pod>(
    files: BlockPointsFiles,
    dir: &Path,
    sorted: &[T],
    points_of: impl Fn(&T, &mut Vec<PointOffsetType>),
) -> OperationResult<()> {
    let [lists_path, offsets_path] = files.paths(dir);
    let mut layout = Layout::empty(sorted.len(), SortedBlockIndex::<T>::default_block_entries());
    atomic_save(&lists_path, |writer| {
        let (mut points, mut bytes) = (Vec::new(), Vec::new());
        for elements in layout.elements_of_lists() {
            points.clear();
            for element in &sorted[elements] {
                points_of(element, &mut points);
            }
            points.sort_unstable();
            points.dedup();
            bytes.clear();
            encoding::encode(&points, &mut bytes);
            writer.write_all(&bytes)?;
            layout.push_list(bytes.len());
        }
        OperationResult::Ok(())
    })?;
    atomic_save(&offsets_path, |writer| {
        writer.write_all(&layout.to_bytes())?;
        OperationResult::Ok(())
    })
}

impl<S: UniversalRead> BlockPoints<S> {
    /// `None` if there are no lists for the array in the blocks of `block_index`.
    pub(super) fn open<T: bytemuck::Pod>(
        fs: &impl UniversalReadFs<File = S>,
        files: BlockPointsFiles,
        dir: &Path,
        options: OpenOptions,
        block_index: &SortedBlockIndex<T>,
    ) -> OperationResult<Option<Self>> {
        let [lists_path, offsets_path] = files.paths(dir);
        let (total, block) = (block_index.total_len(), block_index.block_entries());
        let Some(layout) = Layout::open(fs, &offsets_path, total, block)? else {
            return Ok(None);
        };
        let Some(lists) = fs
            .open(&lists_path, options, Default::default())
            .ok_not_found()?
        else {
            return Ok(None);
        };
        let lists = TypedStorage::<S, u8>::new(lists);
        if lists.len()? != layout.bytes_of(0..layout.lists()).end {
            log::warn!(
                "Ignoring lists of points {}: they are not those of their offsets",
                lists_path.display(),
            );
            return Ok(None);
        }
        Ok(Some(Self { lists, layout }))
    }

    /// The storage of the lists, for [`FileRead`].
    pub(super) fn storage(&self) -> &S {
        &self.lists.inner
    }

    /// The bytes of the storage that `read` takes.
    pub(super) fn bytes_of(&self, read: &ListsRead) -> Range<u64> {
        self.layout.bytes_of(read.lists())
    }

    /// Passes the points of the lists that `read` is for to `f` in parts. A point of several values
    /// can repeat.
    pub(super) fn decode(
        &self,
        read: &ListsRead,
        bytes: &[u8],
        mut f: impl FnMut(&mut [PointOffsetType]),
    ) -> OperationResult<()> {
        let start = self.bytes_of(read).start;
        for list in read.wanted() {
            let Range { start: from, end } = self.layout.bytes_of(list..list + 1);
            let list = bytes
                .get((from - start) as usize..(end - start) as usize)
                .ok_or_else(|| OperationError::service_error("Lists of points were cut short"))?;
            encoding::decode(list, &mut f)?;
        }
        Ok(())
    }

    pub(super) fn populate(&self) -> OperationResult<()> {
        Ok(self.lists.populate()?)
    }

    pub(super) fn clear_cache(&self, files: BlockPointsFiles, dir: &Path) -> OperationResult<()> {
        let [_, offsets_path] = files.paths(dir);
        self.lists.clear_ram_cache()?;
        clear_disk_cache(&offsets_path)?;
        Ok(())
    }

    pub(super) fn ram_usage_bytes(&self) -> usize {
        let Self { lists, layout } = self;
        lists.ram_usage_bytes() + layout.ram_usage_bytes()
    }
}
