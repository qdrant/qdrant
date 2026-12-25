use std::path::Path;

use common::generic_consts::Random;
use common::mmap::{Advice, AdviceSetting};
use common::universal_io::{
    CachedReadFs, OpenOptions, Populate, ReadRange, UioResult, UniversalRead, UniversalReadAsync,
    UniversalReadFs, read_whole_via,
};

use super::super::env::{CellTableKnobs, RestOfCodes, cell_table_knobs};
use super::source::CodeSource;
use super::table::{Cells, Shape};
use crate::common::operation_error::{OperationError, OperationResult};

/// What a file holds before the codes, in parts of the file, is no more than one of this many when
/// the cells are coded along 256 directions. With fewer directions a round of reads is added.
const HEAD_SHARE: u64 = 28;

/// Bytes at the end of a file read along with the head: the counts too large for a byte.
const TAIL_BYTES: u64 = 4096;

/// The cells of an index with their codes: in RAM if there are few, or read by the searches.
#[derive(Debug)]
pub struct CellTable<S> {
    pub cells: Cells,
    pub(super) codes: CodeSource<S>,
}

/// When the codes of a table are read.
enum CodesAre {
    ReadAtOpen,
    /// All else is read at open.
    LeftToSearches,
}

/// The parts of a file around the codes.
#[derive(Debug, Clone, Copy)]
enum End {
    Head,
    Tail,
}

/// How to read the codes of a file of `file_bytes` bytes.
///
/// A small table takes less time as a whole than the round of reads that a search in parts adds.
fn when_to_read(file_bytes: u64, knobs: &CellTableKnobs) -> CodesAre {
    if file_bytes <= knobs.at_open_bytes as u64 {
        CodesAre::ReadAtOpen
    } else {
        CodesAre::LeftToSearches
    }
}

fn parts_open_options() -> OpenOptions {
    OpenOptions {
        writeable: false,
        need_sequential: false,
        populate: Populate::No,
        advice: AdviceSetting::Advice(Advice::Random),
    }
}

impl<S: UniversalRead> CellTable<S> {
    pub fn in_ram(cells: Cells, codes: Vec<u8>) -> Self {
        Self {
            cells,
            codes: CodeSource::InRam(codes),
        }
    }

    /// Schedule background prefetch of what [`Self::open`] reads of the file at `path`, if it is
    /// there.
    pub fn preopen(fs: &impl CachedReadFs<File = S>, path: &Path) -> OperationResult<()>
    where
        S: 'static,
    {
        // Answered from the listing of the segment
        let listed = fs.prefix_list_files(path)?;
        let Some(file_bytes) = listed.iter().find(|file| file.path == path) else {
            return Ok(());
        };
        match when_to_read(file_bytes.size, &cell_table_knobs()) {
            CodesAre::ReadAtOpen => fs.schedule_open(path, None, None),
            CodesAre::LeftToSearches => {
                fs.schedule_open_with(path, Some(parts_open_options()), None, prefetch_ends)
            }
        }
        Ok(())
    }

    /// The table in the file at `path`. `None` if that is not one of this `shape`.
    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        shape: Shape<'_>,
    ) -> OperationResult<Option<Self>> {
        Self::open_with(fs, path, shape, &cell_table_knobs())
    }

    pub(super) fn open_with(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        shape: Shape<'_>,
        knobs: &CellTableKnobs,
    ) -> OperationResult<Option<Self>> {
        let place = shape.codes_in_file();
        match when_to_read(place.end as u64, knobs) {
            CodesAre::ReadAtOpen => {
                let read = read_whole_via(fs, path, |bytes| Ok(Cells::from_bytes(&bytes, shape)))?;
                Ok(read.map(|(cells, codes)| Self::in_ram(cells, codes)))
            }
            CodesAre::LeftToSearches => {
                let file = fs.open(path, parts_open_options(), Default::default())?;
                let file_bytes = file.len::<u8>()?;
                // At most a wide count for every cell
                let most_wide = (shape.cells * size_of::<u16>()) as u64;
                let Some(wide_bytes) = file_bytes
                    .checked_sub(place.end as u64)
                    .filter(|&bytes| bytes <= most_wide)
                else {
                    return Ok(None);
                };
                let (mut head, mut wide) = (Vec::new(), Vec::new());
                let ends = [
                    (End::Head, ReadRange::new(0, place.start as u64)),
                    (End::Tail, ReadRange::new(place.end as u64, wide_bytes)),
                ];
                file.read_batch::<Random, u8, End, OperationError>(
                    ends.into_iter().filter(|(_, range)| range.length > 0),
                    Random,
                    |end, bytes| {
                        match end {
                            End::Head => head.extend_from_slice(bytes),
                            End::Tail => wide.extend_from_slice(bytes),
                        }
                        Ok(())
                    },
                )?;
                let cells = Cells::from_parts(&head, &wide, shape);
                Ok(cells.map(|cells| Self {
                    cells,
                    codes: CodeSource::stored(file, place, shape.dirs, knobs),
                }))
            }
        }
    }

    /// After a search: the codes it did not need are read in the background, for the next ones.
    pub fn read_rest(&self)
    where
        S: 'static,
    {
        match cell_table_knobs().rest {
            RestOfCodes::InBackground => self.codes.read_rest(),
            RestOfCodes::Never => {}
        }
    }

    /// Heap bytes.
    pub fn ram_bytes(&self) -> usize {
        let Self { cells, codes } = self;
        cells.ram_bytes() + codes.ram_bytes()
    }
}

/// Reads what is before the codes in `file` and after them.
async fn prefetch_ends<S: UniversalReadAsync>(file: S) -> UioResult<S> {
    let end = file.len::<u8>()?;
    let (head, tail) = futures::join!(
        file.populate_range_async(0..(end / HEAD_SHARE).max(TAIL_BYTES).min(end)),
        file.populate_range_async(end.saturating_sub(TAIL_BYTES)..end),
    );
    head?;
    tail?;
    Ok(file)
}
