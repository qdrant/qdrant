//! The points with a value in a shape, from the lists of points of whole blocks.

use std::borrow::Cow;
use std::ops::Range;

use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::{SortedBlockIndex, UniversalRead};

use super::super::cell_checks::{CellPlace, CheckGeoCell, place_of_cell};
use super::blocks_of_shape::{BlocksOfShape, blocks_of_shape};
use super::{OnDiskGeoIndex, PointKeyValue};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::block_points::{
    BYTES_PER_READ, BlockPoints, FileRead, ListsRead, elements, merge_reads, read_files,
};
use crate::index::field_index::geo_hash::GeoHash;

/// The ids of blocks are read together with their entries if there are at most so many of them to an
/// entry. If many points share a place, only the ids of the entries in the shape are read, after them.
const IDS_PER_ENTRY_TO_READ_AHEAD: usize = 8;

/// What to read for the points in a shape.
pub(super) struct ShapeRead<'a, S> {
    block_points: &'a BlockPoints<S>,
    /// The points of the blocks inside.
    lists: Vec<ListsRead>,
    /// Blocks at the border.
    border: Vec<BorderBlocks>,
    /// Bytes of `points_map` with the entries of the blocks at the border.
    entries: Vec<Range<u64>>,
    /// Bytes of `points_map_ids` with their ids, but for those to be read later.
    ids: Vec<Range<u64>>,
    /// Bytes of the ids to be read later, at most.
    later_bytes: u64,
}

/// Neighboring blocks at the border.
struct BorderBlocks {
    /// Positions of their entries.
    entries: Range<usize>,
    /// The place of the read of the entries.
    entries_read: usize,
    /// Positions of their ids, and the place of the read of those. `None` if they are read later.
    ids: Option<(Range<usize>, usize)>,
}

#[derive(Debug, Clone, Copy)]
enum Part {
    Lists(usize),
    Entries(usize),
    Ids(usize),
}

impl<S: UniversalRead> ShapeRead<'_, S> {
    /// In bytes, counting a request as so many too.
    pub(super) fn price(&self) -> u64 {
        let Self {
            block_points,
            lists,
            border: _,
            entries,
            ids,
            later_bytes,
        } = self;
        let reads = entries.iter().chain(ids);
        let of_border: u64 = reads
            .map(|bytes| bytes.end.saturating_sub(bytes.start) + BYTES_PER_READ)
            .sum();
        block_points.price(lists) + of_border + later_bytes
    }
}

impl<S: UniversalRead> OnDiskGeoIndex<S> {
    /// What to read for the points in `shape`, which the regions of `geo_hashes` cover. Reads nothing.
    /// `None` if there are no lists of points.
    pub(super) fn plan_of_shape(
        &self,
        geo_hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<Option<ShapeRead<'_, S>>> {
        let (Some(block_index), Some(block_points)) = (
            &self.storage.points_map_block_index,
            &self.storage.block_points,
        ) else {
            return Ok(None);
        };
        let number = |entry: &PointKeyValue| entry.hash.normalize().number();
        let firsts: Vec<u64> = block_index.firsts().iter().map(number).collect();
        let BlocksOfShape { whole, partial } = blocks_of_shape(&firsts, geo_hashes, shape);

        let all_ids = self.storage.points_map_ids.len()? as usize;
        let entries: Vec<Range<usize>> = partial
            .iter()
            .map(|blocks| block_index.elements_of(blocks.clone()))
            .collect();
        let bytes_of_entries = entries.iter().map(bytes_of::<PointKeyValue>);
        let (entries_reads, entries_places) = merge_reads(bytes_of_entries);

        let ids: Vec<Range<usize>> = partial
            .iter()
            .map(|blocks| ids_of_blocks(block_index, blocks, all_ids))
            .collect();
        let (ahead, later): (Vec<_>, Vec<_>) = (0..partial.len())
            .partition(|&run| ids[run].len() <= entries[run].len() * IDS_PER_ENTRY_TO_READ_AHEAD);
        let bytes_ahead = ahead
            .iter()
            .map(|&run| bytes_of::<PointOffsetType>(&ids[run]));
        let (ids_reads, ids_places) = merge_reads(bytes_ahead);
        let later_bytes = later
            .iter()
            .map(|&run| (ids[run].len() * size_of::<PointOffsetType>()) as u64 + BYTES_PER_READ)
            .sum();

        let mut border: Vec<BorderBlocks> = entries
            .into_iter()
            .zip(entries_places)
            .map(|(entries, entries_read)| BorderBlocks {
                entries,
                entries_read,
                ids: None,
            })
            .collect();
        for (run, ids_read) in ahead.into_iter().zip(ids_places) {
            border[run].ids = Some((ids[run].clone(), ids_read));
        }
        Ok(Some(ShapeRead {
            block_points,
            lists: block_points.plan(whole),
            border,
            entries: entries_reads,
            ids: ids_reads,
            later_bytes,
        }))
    }

    /// The points that `read` was planned for. See [`Self::points_by_cell`].
    pub(super) fn points_of_plan(
        &self,
        read: &ShapeRead<'_, S>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<(Vec<PointOffsetType>, Vec<PointOffsetType>)> {
        let ShapeRead {
            block_points,
            lists,
            border,
            entries,
            ids,
            later_bytes: _,
        } = read;
        let deleted = &self.storage.deleted;
        let (mut inside, mut unknown) = (Vec::new(), Vec::new());

        let mut entries_read: Vec<Cow<'_, [PointKeyValue]>> =
            vec![Cow::Borrowed(&[]); entries.len()];
        let mut ids_read: Vec<Cow<'_, [PointOffsetType]>> = vec![Cow::Borrowed(&[]); ids.len()];
        let of_lists = lists.iter().enumerate().map(|(place, read)| FileRead {
            file: block_points.storage(),
            bytes: block_points.bytes_of(read),
            align: align_of::<u8>(),
            user_data: Part::Lists(place),
        });
        let of_entries = entries.iter().enumerate().map(|(place, bytes)| FileRead {
            file: &self.storage.points_map.inner,
            bytes: bytes.clone(),
            align: align_of::<PointKeyValue>(),
            user_data: Part::Entries(place),
        });
        let of_ids = ids.iter().enumerate().map(|(place, bytes)| FileRead {
            file: &self.storage.points_map_ids.inner,
            bytes: bytes.clone(),
            align: align_of::<PointOffsetType>(),
            user_data: Part::Ids(place),
        });
        read_files(
            of_lists.chain(of_entries).chain(of_ids),
            Random,
            |part, bytes| {
                match part {
                    Part::Lists(place) => {
                        block_points.decode(&lists[place], &bytes, |points| {
                            let points = points.iter().copied();
                            inside.extend(points.filter(|&point| deleted.is_active(point)));
                        })?;
                    }
                    Part::Entries(place) => entries_read[place] = elements(bytes)?,
                    Part::Ids(place) => ids_read[place] = elements(bytes)?,
                }
                Ok(())
            },
        )?;

        let (mut inside_later, mut unknown_later) = (Vec::new(), Vec::new());
        for run in border {
            let positions = bytes_of::<PointKeyValue>(&run.entries);
            let from = positions.start - entries[run.entries_read].start;
            let from = from as usize / size_of::<PointKeyValue>();
            let of_run = entries_read[run.entries_read]
                .get(from..from + run.entries.len())
                .ok_or_else(cut_short)?;
            let of_ids = match &run.ids {
                Some((positions, ids_place)) => {
                    let first = ids[*ids_place].start as usize / size_of::<PointOffsetType>();
                    let from = positions.start - first;
                    let of_run = ids_read[*ids_place]
                        .get(from..from + positions.len())
                        .ok_or_else(cut_short)?;
                    Some((positions.start, of_run))
                }
                None => None,
            };
            for entry in of_run {
                let (points, later) = match place_of_cell(shape, entry.hash.normalize()) {
                    CellPlace::Inside => (&mut inside, &mut inside_later),
                    CellPlace::NearBorder => (&mut unknown, &mut unknown_later),
                    CellPlace::Outside => continue,
                };
                match of_ids {
                    Some((first, ids)) => {
                        let place = |id: u32| (id as usize).wrapping_sub(first);
                        let ids = ids
                            .get(place(entry.ids_start)..place(entry.ids_end))
                            .ok_or_else(cut_short)?;
                        let ids = ids.iter().copied();
                        points.extend(ids.filter(|&point| deleted.is_active(point)));
                    }
                    None => later.push(entry.ids_start..entry.ids_end),
                }
            }
        }
        for (points, later) in [(&mut inside, inside_later), (&mut unknown, unknown_later)] {
            if !later.is_empty() {
                self.read_ids(later, |point| points.push(point))?;
            }
        }
        Ok((inside, unknown))
    }
}

fn cut_short() -> OperationError {
    OperationError::service_error("Entries of a geo index are not where they should be")
}

/// Positions of the ids of the entries of neighboring `blocks`, of `all_ids` there are.
fn ids_of_blocks(
    block_index: &SortedBlockIndex<PointKeyValue>,
    blocks: &Range<usize>,
    all_ids: usize,
) -> Range<usize> {
    let firsts = block_index.firsts();
    let begin = |block: usize| {
        firsts
            .get(block)
            .map_or(all_ids, |entry| entry.ids_start as usize)
    };
    begin(blocks.start)..begin(blocks.end)
}

fn bytes_of<T>(positions: &Range<usize>) -> Range<u64> {
    let byte = |position: usize| (position * size_of::<T>()) as u64;
    byte(positions.start)..byte(positions.end)
}
