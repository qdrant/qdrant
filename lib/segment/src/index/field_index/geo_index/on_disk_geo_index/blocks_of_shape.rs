//! Which blocks of geohashes are in a shape as a whole, and which are at its border.

use std::ops::Range;

use super::super::cell_checks::{CellPlace, CheckGeoCell, place_of_area};
use super::super::geo_cell::GeoCell;
use crate::index::field_index::geo_hash::GeoHash;

/// Blocks of a sorted array of geohashes next to a shape, in runs. No block is in two of them.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct BlocksOfShape {
    /// Every value of these blocks is in the shape.
    pub(super) whole: Vec<Range<usize>>,
    /// Some may be, and have to be checked. There is nothing in the shape in all other blocks.
    pub(super) partial: Vec<Range<usize>>,
}

/// Numbers of geohashes, and where in or next to the shape they are.
#[derive(Debug)]
struct Span {
    numbers: Range<u64>,
    place: PlaceOfSpan,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlaceOfSpan {
    Inside,
    Border,
}

/// Finds the blocks of the values in `shape`, which the cells of `prefixes` cover together. `firsts`
/// are the numbers of the first geohashes of all blocks.
///
/// Goes from a cell to its halves as long as it is at the border and has several blocks. So it takes
/// about as many steps as there are blocks at the border, however large the shape is.
pub(super) fn blocks_of_shape(
    firsts: &[u64],
    mut prefixes: Vec<GeoHash>,
    shape: &dyn CheckGeoCell,
) -> BlocksOfShape {
    prefixes.sort_unstable();
    // Without those that are within the cell of another, so that no two cells overlap
    prefixes.dedup_by(|later, earlier| later.starts_with(*earlier));

    let mut spans = Vec::new();
    for prefix in prefixes {
        let cell = GeoCell::of_prefix(prefix);
        let blocks = blocks_with(firsts, 0..firsts.len(), &cell.numbers());
        divide(firsts, cell, blocks, shape, &mut spans);
    }

    let mut found = BlocksOfShape::default();
    for Span { numbers, place } in spans {
        let blocks = blocks_with(firsts, 0..firsts.len(), &numbers);
        match place {
            PlaceOfSpan::Inside => {
                let whole = whole_blocks(firsts, &numbers);
                if whole.is_empty() {
                    push_run(&mut found.partial, blocks);
                } else {
                    push_run(&mut found.partial, blocks.start..whole.start);
                    push_run(&mut found.partial, whole.end..blocks.end);
                    push_run(&mut found.whole, whole);
                }
            }
            PlaceOfSpan::Border => push_run(&mut found.partial, blocks),
        }
    }
    found
}

/// Adds the spans of `cell` that are not outside of `shape` to `spans`, ascending. `blocks` are those
/// with numbers of the cell.
fn divide(
    firsts: &[u64],
    cell: GeoCell,
    blocks: Range<usize>,
    shape: &dyn CheckGeoCell,
    spans: &mut Vec<Span>,
) {
    if blocks.is_empty() {
        return;
    }
    let place = match place_of_area(shape, &cell.area()) {
        CellPlace::Outside => return,
        CellPlace::Inside => PlaceOfSpan::Inside,
        CellPlace::NearBorder => match cell.halves() {
            Some(halves) if blocks.len() > 1 => {
                for half in halves {
                    let blocks = blocks_with(firsts, blocks.clone(), &half.numbers());
                    divide(firsts, half, blocks, shape, spans);
                }
                return;
            }
            Some(_) | None => PlaceOfSpan::Border,
        },
    };
    let numbers = cell.numbers();
    match spans.last_mut() {
        Some(last) if last.place == place && last.numbers.end == numbers.start => {
            last.numbers.end = numbers.end;
        }
        Some(_) | None => spans.push(Span { numbers, place }),
    }
}

/// Those of the blocks `among` that can have a value with one of `numbers`.
fn blocks_with(firsts: &[u64], among: Range<usize>, numbers: &Range<u64>) -> Range<usize> {
    let of_among = &firsts[among.clone()];
    let end = among.start + of_among.partition_point(|&first| first < numbers.end);
    // The block before the first one that begins later
    let start = among.start + of_among.partition_point(|&first| first <= numbers.start);
    start.saturating_sub(1).max(among.start)..end
}

/// The blocks all of whose values have one of `numbers`. The last block of all never is one of them:
/// it is not known where it ends.
fn whole_blocks(firsts: &[u64], numbers: &Range<u64>) -> Range<usize> {
    let start = firsts.partition_point(|&first| first < numbers.start);
    let end = firsts.partition_point(|&first| first <= numbers.end);
    start..end.saturating_sub(1).max(start)
}

/// Adds `blocks` after the last of `runs`, without those that are there.
fn push_run(runs: &mut Vec<Range<usize>>, blocks: Range<usize>) {
    match runs.last_mut() {
        Some(last) if blocks.start <= last.end => last.end = last.end.max(blocks.end),
        Some(_) | None if blocks.is_empty() => {}
        Some(_) | None => runs.push(blocks),
    }
}
