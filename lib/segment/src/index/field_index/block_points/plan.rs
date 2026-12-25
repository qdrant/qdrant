//! Which lists to read for a run of blocks.

use std::ops::Range;

use common::universal_io::UniversalRead;

use super::BlockPoints;
use super::layout::Layout;

/// So many bytes are read rather than another request made.
pub(in super::super) const BYTES_PER_READ: u64 = 50 << 10;

/// Neighboring lists to read at once.
#[derive(Debug, PartialEq, Eq)]
pub(in super::super) struct ListsRead {
    /// Those among them whose points are wanted, ascending and never empty.
    runs: Vec<Range<usize>>,
}

impl ListsRead {
    /// All lists it reads.
    pub(super) fn lists(&self) -> Range<usize> {
        let start = self.runs.first().map_or(0, |run| run.start);
        let end = self.runs.last().map_or(0, |run| run.end);
        start..end
    }

    pub(super) fn wanted(&self) -> impl Iterator<Item = usize> + '_ {
        self.runs.iter().cloned().flatten()
    }
}

impl<S: UniversalRead> BlockPoints<S> {
    /// The reads for the points of all blocks in `runs`, which don't overlap.
    pub(in super::super) fn plan(
        &self,
        runs: impl IntoIterator<Item = Range<usize>>,
    ) -> Vec<ListsRead> {
        plan(&self.layout, runs)
    }

    /// The price of `reads` in bytes.
    pub(in super::super) fn price(&self, reads: &[ListsRead]) -> u64 {
        let price = |read| self.bytes_of(read).count() as u64 + BYTES_PER_READ;
        reads.iter().map(price).sum()
    }
}

fn plan(layout: &Layout, runs: impl IntoIterator<Item = Range<usize>>) -> Vec<ListsRead> {
    let mut lists = Vec::new();
    for blocks in runs {
        if !blocks.is_empty() {
            cover(layout, 0, blocks, &mut lists);
        }
    }
    lists.sort_unstable_by_key(|run: &Range<usize>| run.start);

    let mut reads: Vec<ListsRead> = Vec::new();
    for run in lists {
        if let Some(read) = reads.last_mut()
            && size(layout, read.lists().end..run.start) <= BYTES_PER_READ
        {
            read.runs.push(run);
        } else {
            reads.push(ListsRead { runs: vec![run] });
        }
    }
    reads
}

fn size(layout: &Layout, lists: Range<usize>) -> u64 {
    let Range { start, end } = layout.bytes_of(lists);
    end - start
}

/// Adds the cheapest lists that together are of the lists `run` of a `level`, and returns their
/// price.
fn cover(layout: &Layout, level: usize, run: Range<usize>, lists: &mut Vec<Range<usize>>) -> u64 {
    let first = layout.levels()[level].start;
    let of_level = |run: Range<usize>| first + run.start..first + run.end;
    let price = |run: &Range<usize>| size(layout, run.clone()) + BYTES_PER_READ;

    let whole = of_level(run.clone());
    let whole_price = price(&whole);
    let fan_out = layout.fan_out();
    let longer = run.start.div_ceil(fan_out)..run.end / fan_out;
    if longer.is_empty() || level + 1 == layout.levels().len() {
        lists.push(whole);
        return whole_price;
    }
    let before = lists.len();
    let mut split_price = cover(layout, level + 1, longer.clone(), lists);
    for rest in [
        run.start..longer.start * fan_out,
        longer.end * fan_out..run.end,
    ] {
        if !rest.is_empty() {
            let rest = of_level(rest);
            split_price += price(&rest);
            lists.push(rest);
        }
    }
    if whole_price <= split_price {
        lists.truncate(before);
        lists.push(whole);
        return whole_price;
    }
    split_price
}

#[cfg(test)]
mod tests {
    use std::iter;

    use super::*;

    /// 5,000 blocks, with lists of a size per block that falls with the level.
    fn layout(bytes_of_block: usize) -> Layout {
        let mut layout = Layout::empty(5_000, 1);
        let sizes: Vec<usize> = layout
            .elements_of_lists()
            .iter()
            .map(|blocks| (blocks.len() * bytes_of_block) >> blocks.len().ilog(16))
            .collect();
        for size in sizes {
            layout.push_list(size);
        }
        layout
    }

    fn blocks_of(layout: &Layout, reads: &[ListsRead]) -> Vec<usize> {
        let blocks_of_lists = layout.elements_of_lists();
        let mut blocks: Vec<usize> = reads
            .iter()
            .flat_map(ListsRead::wanted)
            .flat_map(|list| blocks_of_lists[list].clone())
            .collect();
        blocks.sort_unstable();
        blocks
    }

    #[test]
    fn lists_are_of_every_block_once() {
        for bytes_of_block in [10, 2_000, 20_000] {
            let layout = layout(bytes_of_block);
            for runs in [
                &[(0, 0)][..],
                &[(0, 1)],
                &[(4_999, 5_000)],
                &[(0, 5_000)],
                &[(3, 4_097)],
                &[(15, 17), (40, 300), (301, 302), (2_000, 4_999)],
            ] {
                let runs = runs.iter().map(|&(start, end)| start..end);
                let reads = plan(&layout, runs.clone());
                let expected: Vec<usize> = runs.flatten().collect();
                assert_eq!(blocks_of(&layout, &reads), expected);
                let ends = |read: &ListsRead| layout.bytes_of(read.lists());
                assert!(
                    reads
                        .windows(2)
                        .all(|pair| { ends(&pair[0]).end + BYTES_PER_READ < ends(&pair[1]).start })
                );
            }
        }
    }

    #[test]
    fn long_runs_take_long_lists() {
        // A request costs more than all short lists together
        assert_eq!(plan(&layout(1), iter::once(1..4_999)).len(), 1);
        let layout = layout(2_000);
        let long = plan(&layout, iter::once(1..4_999));
        assert!((3..8).contains(&long.len()), "{long:?}");
        let bytes: u64 = long.iter().map(|read| size(&layout, read.lists())).sum();
        assert!(bytes < 5_000 * 2_000 / 3, "{bytes}");
        // Next to each other: one request
        assert_eq!(plan(&layout, [7..8, 10..11]).len(), 1);
        assert_eq!(plan(&layout, [7..8, 1_000..1_001]).len(), 2);
    }
}
