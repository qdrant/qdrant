//! The points with a value in a range, from the lists of points of whole blocks.

use std::ops::{Bound, Range, RangeBounds as _};

use common::ambient::hw::HwMetric;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::UniversalRead;

use super::super::Encodable;
use super::OnDiskNumericIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::block_points::{
    BYTES_PER_READ, BlockPoints, FileRead, ListsRead, elements, read_files,
};
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::query_optimization::point_sink::PointSink;

/// How to read the points of a range.
struct RangeRead<'a, S> {
    block_points: &'a BlockPoints<S>,
    /// The points of the blocks between those that the bounds are in.
    lists: Vec<ListsRead>,
    /// Positions of the pairs of the blocks that the bounds are in.
    edges: Vec<Range<usize>>,
}

#[derive(Debug)]
enum Part {
    /// The place of a read of lists.
    Lists(usize),
    Edge,
}

impl<T: Encodable + Numericable + Default + StoredValue + 'static, S: UniversalRead>
    OnDiskNumericIndex<T, S>
{
    /// Passes the points with a value between the bounds to `sink`, in no order. A point of several
    /// values can repeat.
    ///
    /// Returns `false`, passing nothing, if there are no lists, or if the pairs of the range are
    /// cheaper to read.
    #[must_use = "`false` means the points were not read"]
    pub(super) fn push_points_of_blocks(
        &self,
        start_bound: &Bound<Point<T>>,
        end_bound: &Bound<Point<T>>,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        let Some(read) = self.plan_of_range(start_bound, end_bound)? else {
            return Ok(false);
        };
        let RangeRead {
            block_points,
            lists,
            edges,
        } = &read;
        let deleted = &self.storage.deleted;
        let of_lists = lists.iter().enumerate().map(|(place, read)| FileRead {
            file: block_points.storage(),
            bytes: block_points.bytes_of(read),
            align: align_of::<u8>(),
            user_data: Part::Lists(place),
        });
        let of_edges = edges.iter().map(|positions| FileRead {
            file: &self.storage.pairs.inner,
            bytes: Self::bytes_of_pairs(positions),
            align: align_of::<Point<T>>(),
            user_data: Part::Edge,
        });
        read_files(of_lists.chain(of_edges), Random, |part, bytes| {
            HwMetric::PayloadIndexIoRead.bump(bytes.len());
            match part {
                Part::Lists(place) => block_points.decode(&lists[place], &bytes, |points| {
                    push_active(points, |point| deleted.is_active(point), sink);
                }),
                Part::Edge => {
                    let range = (start_bound.as_ref(), end_bound.as_ref());
                    for &pair in elements::<Point<T>>(bytes)?.iter() {
                        if range.contains(&pair) && deleted.is_active(pair.idx) {
                            sink.push(pair.idx);
                        }
                    }
                    Ok(())
                }
            }
        })?;
        Ok(true)
    }

    /// Bytes to read for the points between the bounds, counting a request as so many too.
    pub(super) fn price_of_range(
        &self,
        start_bound: &Bound<Point<T>>,
        end_bound: &Bound<Point<T>>,
    ) -> OperationResult<u64> {
        Ok(match self.plan_of_range(start_bound, end_bound)? {
            Some(read) => Self::price_of(&read),
            None => Self::price_of_pairs(&self.range_positions(start_bound, end_bound)?),
        })
    }

    /// `None` if there are no lists, or if the pairs of the range are cheaper to read.
    fn plan_of_range(
        &self,
        start_bound: &Bound<Point<T>>,
        end_bound: &Bound<Point<T>>,
    ) -> OperationResult<Option<RangeRead<'_, S>>> {
        let (Some(block_index), Some(block_points)) =
            (&self.storage.pairs_block_index, &self.storage.block_points)
        else {
            return Ok(None);
        };
        let positions = self.range_positions(start_bound, end_bound)?;
        let per_block = block_index.block_entries();
        let blocks = positions.start / per_block..positions.end.div_ceil(per_block);
        let whole_from = match start_bound {
            Bound::Included(_) | Bound::Excluded(_) => blocks.start + 1,
            Bound::Unbounded => blocks.start,
        };
        let whole_to = match end_bound {
            Bound::Included(_) | Bound::Excluded(_) => blocks.end.saturating_sub(1),
            Bound::Unbounded => blocks.end,
        };
        if whole_from >= whole_to {
            return Ok(None);
        }
        let mut edges = Vec::with_capacity(2);
        for edge in [blocks.start..whole_from, whole_to..blocks.end] {
            if !edge.is_empty() {
                edges.push(block_index.elements_of(edge));
            }
        }
        let read = RangeRead {
            block_points,
            lists: block_points.plan(std::iter::once(whole_from..whole_to)),
            edges,
        };
        Ok((Self::price_of(&read) < Self::price_of_pairs(&positions)).then_some(read))
    }

    fn price_of(read: &RangeRead<'_, S>) -> u64 {
        let RangeRead {
            block_points,
            lists,
            edges,
        } = read;
        block_points.price(lists) + edges.iter().map(Self::price_of_pairs).sum::<u64>()
    }

    /// Of the pairs at neighboring positions.
    fn price_of_pairs(positions: &Range<usize>) -> u64 {
        let Range { start, end } = Self::bytes_of_pairs(positions);
        end - start + BYTES_PER_READ
    }

    fn bytes_of_pairs(positions: &Range<usize>) -> Range<u64> {
        let byte = |position: usize| (position * size_of::<Point<T>>()) as u64;
        byte(positions.start)..byte(positions.end)
    }
}

/// Passes those of `points` that are active to `sink`.
fn push_active(
    points: &mut [PointOffsetType],
    is_active: impl Fn(PointOffsetType) -> bool,
    sink: &mut impl PointSink,
) {
    let mut active = 0;
    for place in 0..points.len() {
        let point = points[place];
        points[active] = point;
        active += usize::from(is_active(point));
    }
    sink.extend_from_slice(&points[..active]);
}
