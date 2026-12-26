use std::ops::Range;

use common::universal_io::UniversalRead;

use super::chances::{Floor, Groups, Scorer};
use super::choose::{CellQuery, Chosen, HELD_PER_WANTED, passing_around};
use super::open::CellTable;
use super::source::SearchCodes;
use super::stop::{Budget, Reads, Stop, stop};
use super::table::Cells;
use crate::common::operation_error::OperationResult;

/// Of the records a query is ready to miss, the share the last leaves looked at may hold. By default
/// that is as many as in a search without a filter, which is ready to miss five times as many.
///
/// At 10M points of 1,024 dimensions, with filters that 1 % of the points pass, a share of 0.1 made
/// a query look at 12 to 16 thousand leaves and one of 0.5 at 8 thousand, with the same recall. One
/// of 1 stopped at 4 thousand and lost up to 0.002.
const LAST_LEAVES_SHARE: f64 = 0.5;

/// Records known by their places, those of the points of a filter, and the cells they are in.
#[derive(Debug)]
pub struct Listed {
    /// Ascending.
    records: Vec<u32>,
    cells: Vec<ListedCell>,
    leaves: Vec<ListedLeaf>,
}

/// A cell that holds some of the records.
#[derive(Debug)]
struct ListedCell {
    cell: u32,
    /// How many of the records it holds.
    count: u32,
}

/// A leaf that holds some of the records.
#[derive(Debug)]
struct ListedLeaf {
    leaf: u32,
    /// Places of its records and cells in the lists.
    records: Range<u32>,
    cells: Range<u32>,
}

/// The last of the ascending `firsts` that is not above `value`, from `from` on.
fn place(firsts: &[u32], from: usize, value: u32) -> usize {
    from + firsts[from + 1..].partition_point(|&first| first <= value)
}

impl Listed {
    /// `records` in any order, each within the records of `cells`.
    pub fn new(mut records: Vec<u32>, cells: &Cells) -> Self {
        records.sort_unstable();
        let mut by_cell: Vec<ListedCell> = Vec::new();
        let mut by_leaf: Vec<ListedLeaf> = Vec::new();
        let (mut cell, mut leaf) = (0usize, 0usize);
        for (at, &record) in (0u32..).zip(&records) {
            match by_cell.last_mut() {
                Some(last) if record < cells.first_record[cell + 1] => last.count += 1,
                Some(_) | None => {
                    cell = place(&cells.first_record, cell, record);
                    by_cell.push(ListedCell {
                        cell: cell as u32,
                        count: 1,
                    });
                }
            }
            let cell_end = by_cell.len() as u32;
            match by_leaf.last_mut() {
                Some(last) if (cell as u32) < cells.first_cell[leaf + 1] => {
                    last.records.end = at + 1;
                    last.cells.end = cell_end;
                }
                Some(_) | None => {
                    leaf = place(&cells.first_cell, leaf, cell as u32);
                    by_leaf.push(ListedLeaf {
                        leaf: leaf as u32,
                        records: at..at + 1,
                        cells: cell_end - 1..cell_end,
                    });
                }
            }
        }
        Self {
            records,
            cells: by_cell,
            leaves: by_leaf,
        }
    }

    /// The best leaves that hold `count` of the records, or all. In no order.
    fn best_leaves(&self, leaf_scores: &[f32], count: usize) -> Vec<&ListedLeaf> {
        let mut best: Vec<&ListedLeaf> = self.leaves.iter().collect();
        if self.records.len() <= count {
            return best;
        }
        let best_first = |a: &&ListedLeaf, b: &&ListedLeaf| {
            leaf_scores[b.leaf as usize]
                .total_cmp(&leaf_scores[a.leaf as usize])
                .then(a.leaf.cmp(&b.leaf))
        };
        // Every leaf holds at least one
        let count = count.max(1);
        if count < best.len() {
            best.select_nth_unstable_by(count - 1, best_first);
            best.truncate(count);
        }
        best.sort_unstable_by(best_first);
        let mut held = 0usize;
        let enough = best
            .iter()
            .take_while(|leaf| {
                let wants_more = held < count;
                held += leaf.records.len();
                wants_more
            })
            .count();
        best.truncate(enough);
        best
    }

    /// The cells of `leaf` that hold some of the records.
    fn cells_of(&self, leaf: &ListedLeaf) -> &[ListedCell] {
        &self.cells[leaf.cells.start as usize..leaf.cells.end as usize]
    }
}

/// A leaf a search has looked at.
struct Looked<'a> {
    leaf: &'a ListedLeaf,
    /// Where the cells of the leaf that hold listed records begin among the groups.
    first_group: usize,
}

/// The records around a query, whether listed or not.
struct Around {
    /// How many: as many as hold the wanted ones of a list that has nothing to do with the query.
    records: f64,
    /// The leaves that hold them, and as many more. In no order.
    leaves: Vec<u32>,
}

impl<S: UniversalRead> CellTable<S> {
    /// The ranges `(first, end)` of records worth reading for the wanted ones among `listed`,
    /// ascending. The chances of the listed records of the `first_leaves` best leaves that hold any
    /// are estimated, and of twice as many until the last ones hardly hold any of the wanted
    /// records, or until they are about `pool`. Not empty unless `listed` is, or the budget too
    /// small for a record.
    ///
    /// Every listed record of a cell has the same chance to be wanted, see [`Groups::chances`]. The
    /// ranges are those with the largest sum of chances less `level` times the cost, for the
    /// highest level that covers what is wanted, or the lowest one the budget allows. The fewer of
    /// the records around the query are listed, next to all others, the more of the wanted ones it
    /// covers.
    ///
    /// Codes that are not in RAM are read, in a round for the first leaves and one for every time as
    /// many more are looked at.
    pub fn choose_listed(
        &self,
        query: &CellQuery<'_>,
        listed: &Listed,
        first_leaves: usize,
        pool: usize,
        mut budget: Budget,
    ) -> OperationResult<Chosen> {
        let Self {
            cells: table,
            codes,
        } = self;
        let mut leaves = listed.best_leaves(query.leaf_scores, pool);
        let in_pool: usize = leaves.iter().map(|leaf| leaf.records.len()).sum();
        if in_pool == 0 {
            return Ok(Chosen::default());
        }
        let best_first = |a: &&ListedLeaf, b: &&ListedLeaf| {
            query.leaf_scores[b.leaf as usize]
                .total_cmp(&query.leaf_scores[a.leaf as usize])
                .then(a.leaf.cmp(&b.leaf))
        };
        let scorer = Scorer::new(table, query);
        let mut codes = codes.for_search(table.scales.len());
        let mut around = table.around(query, listed, budget.wanted);
        // One if these are about all records
        let mut care = 1.0;
        budget.wanted = budget.wanted.min(in_pool as f64);

        let mut groups = Groups::default();
        let mut floor = Floor::default();
        let mut looked: Vec<Looked<'_>> = Vec::new();
        let mut held = 0usize;
        let mut scores = Vec::new();
        let mut next = first_leaves.clamp(1, leaves.len());
        // The first of `leaves` are the best ones: those the codes are at hand of
        let mut at_hand = 0;
        let chances = loop {
            if at_hand < next {
                let more = codes.leaves_to_read(next, leaves.len()) - at_hand;
                let rest = &mut leaves[at_hand..];
                if more < rest.len() {
                    rest.select_nth_unstable_by(more - 1, best_first);
                }
                let mut to_read: Vec<u32> = rest[..more].iter().map(|leaf| leaf.leaf).collect();
                // Read along with the first ones, and looked at once
                let around = around.take();
                to_read.extend(around.iter().flat_map(|around| &around.leaves));
                to_read.sort_unstable();
                to_read.dedup();
                codes.read(to_read.iter().map(|&leaf| table.cells_of(leaf as usize)))?;
                at_hand += more;
                if let Some(around) = around {
                    care = budget.take_care(table.listed_around(&codes, &scorer, listed, &around)?);
                }
            }
            let rest = &mut leaves[looked.len()..at_hand];
            let more = next - looked.len();
            if more < rest.len() {
                rest.select_nth_unstable_by(more - 1, best_first);
            }
            // In the order of the table
            rest[..more].sort_unstable_by_key(|leaf| leaf.leaf);
            let before = groups.len();
            for &leaf in &rest[..more] {
                looked.push(Looked {
                    leaf,
                    first_group: groups.len(),
                });
                held += leaf.records.len();
                let id = leaf.leaf as usize;
                let all = table.cells_of(id);
                scorer.scores(id, codes.of(all.clone())?, &mut scores);
                for cell in listed.cells_of(leaf) {
                    let ListedCell { cell, count } = *cell;
                    let cell = cell as usize;
                    scorer.push(scores[cell - all.start], cell, count as f32, &mut groups);
                }
            }
            let chances = groups.chances(budget.wanted, &mut floor);
            let in_last: f64 = match &chances {
                Some(chances) => chances[before..]
                    .iter()
                    .zip(&groups.counts[before..])
                    .map(|(&chance, &count)| f64::from(chance * count))
                    .sum(),
                // The scores say nothing, and those of more leaves would not either
                None => 0.0,
            };
            let hardly_any = LAST_LEAVES_SHARE * (1.0 - budget.coverage) * budget.wanted;
            let holds_enough = held as f64 >= HELD_PER_WANTED * budget.wanted;
            if next == leaves.len() || (holds_enough && in_last <= hardly_any) {
                break chances;
            }
            next = (2 * next).min(leaves.len());
        };

        looked.sort_unstable_by_key(|looked| looked.leaf.leaf);
        let mean_chance = budget.wanted / held as f64;
        let mut records: Vec<u32> = Vec::with_capacity(held);
        let mut by_record: Vec<f32> = Vec::with_capacity(held);
        for Looked { leaf, first_group } in looked {
            let ListedLeaf {
                leaf: _,
                records: own_records,
                cells: _,
            } = leaf;
            records.extend(&listed.records[own_records.start as usize..own_records.end as usize]);
            for (group, cell) in (first_group..).zip(listed.cells_of(leaf)) {
                let chance = match &chances {
                    Some(chances) => chances[group],
                    // Any record is as good as another
                    None => mean_chance as f32,
                };
                by_record.extend(std::iter::repeat_n(chance, cell.count as usize));
            }
        }

        let mut steps = Vec::with_capacity(records.len());
        let Stop { found, too_much } = stop(budget, mean_chance, |level| {
            best_ranges(&records, &by_record, level, budget.request, &mut steps)
        });
        let ranges = if found.ranges.is_empty() {
            // Many equal chances: all of these records are over the budget and none is under it
            within(too_much.ranges, budget)
        } else {
            found.ranges
        };
        Ok(Chosen { ranges, care })
    }
}

impl Cells {
    /// The share of the records that `listed` holds.
    fn listed_share(&self, listed: &Listed) -> f64 {
        let records = f64::from(self.first_record.last().copied().unwrap_or(0));
        listed.records.len() as f64 / records.max(1.0)
    }

    /// The records around `query` that tell how it goes with `listed`, of which `wanted` are looked
    /// for. `None` if that is about all records.
    fn around(&self, query: &CellQuery<'_>, listed: &Listed, wanted: f64) -> Option<Around> {
        let leaves = self.leaves();
        let records = f64::from(self.first_record.last().copied().unwrap_or(0));
        let around = wanted / self.listed_share(listed).max(f64::MIN_POSITIVE);
        let nearest = (2.0 * around / records.max(1.0) * leaves as f64).ceil();
        if nearest >= leaves as f64 {
            return None;
        }
        let nearest = (nearest as usize).max(1);
        let mut ranked: Vec<u32> = (0..leaves as u32).collect();
        ranked.select_nth_unstable_by(nearest - 1, |&a, &b| {
            query.leaf_scores[b as usize].total_cmp(&query.leaf_scores[a as usize])
        });
        ranked.truncate(nearest);
        Some(Around {
            records: around,
            leaves: ranked,
        })
    }

    /// How many times as often as elsewhere the records around the query are listed.
    fn listed_around<S: UniversalRead>(
        &self,
        codes: &SearchCodes<'_, S>,
        scorer: &Scorer<'_>,
        listed: &Listed,
        around: &Around,
    ) -> OperationResult<f64> {
        let mut groups = Groups::default();
        let mut sizes: Vec<f32> = Vec::new();
        let mut scores = Vec::new();
        for &leaf in &around.leaves {
            let leaf = leaf as usize;
            let cells = self.cells_of(leaf);
            let mut from = listed
                .records
                .partition_point(|&record| record < self.first_record[cells.start]);
            scorer.scores(leaf, codes.of(cells.clone())?, &mut scores);
            for (cell, &score) in cells.zip(&scores) {
                let end = self.first_record[cell + 1];
                let count = listed.records[from..]
                    .iter()
                    .take_while(|&&record| record < end)
                    .count();
                from += count;
                scorer.push(score, cell, count as f32, &mut groups);
                sizes.push((end - self.first_record[cell]) as f32);
            }
        }
        Ok(passing_around(&groups, &sizes, around.records) / self.listed_share(listed))
    }
}

/// The first of `ranges` that the budget allows, the last of them cut short.
fn within(mut ranges: Vec<(u32, u32)>, budget: Budget) -> Vec<(u32, u32)> {
    let mut left = budget.cost;
    ranges.retain_mut(|(first, end)| {
        let records = (left - budget.request)
            .min(f64::from(*end - *first))
            .floor();
        left -= records + budget.request;
        *end = *first + records.max(0.0) as u32;
        first < end
    });
    ranges
}

/// How the best choice up to a record goes on.
#[derive(Clone, Copy)]
struct Step {
    /// The range that ends with the record began before it.
    goes_on: bool,
    /// The best choice up to the record ends with it.
    ends: bool,
}

/// The ranges with the largest `sum chance - level * cost`. `records` ascending, `chances` of
/// each, `request` the price of a request in records. `steps` is scratch space.
fn best_ranges(
    records: &[u32],
    chances: &[f32],
    level: f64,
    request: f64,
    steps: &mut Vec<Step>,
) -> Reads {
    steps.clear();
    let start_cost = level * (request + 1.0);
    // The best value with a range that ends with the last record, and the best of all
    let (mut open, mut best) = (f64::NEG_INFINITY, 0f64);
    let mut before = 0u32;
    for (&record, &chance) in records.iter().zip(chances) {
        let going_on = open - level * f64::from(record - before);
        let starting = best - start_cost;
        let goes_on = going_on > starting;
        open = f64::from(chance) + if goes_on { going_on } else { starting };
        let ends = open > best;
        if ends {
            best = open;
        }
        steps.push(Step { goes_on, ends });
        before = record;
    }

    let mut reads = Reads::default();
    let mut at = steps.len();
    while at > 0 {
        at -= 1;
        if !steps[at].ends {
            continue;
        }
        let end = records[at] + 1;
        reads.covered += f64::from(chances[at]);
        while steps[at].goes_on {
            at -= 1;
            reads.covered += f64::from(chances[at]);
        }
        reads.cost += f64::from(end - records[at]) + request;
        reads.ranges.push((records[at], end));
    }
    reads.ranges.reverse();
    reads
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::Rng;
    use super::*;

    const REQUEST: f64 = 100.0;

    /// The value of the best of all choices of ranges, by trying every one.
    fn best_of_all(records: &[u32], chances: &[f32], level: f64) -> f64 {
        let count = records.len();
        let mut best = 0f64;
        // Of every record: is it in, and is it joined to the one before
        for choice in 0u32..1 << (2 * count) {
            let part = |i: usize| (choice >> (2 * i)) & 3;
            let mut value = 0f64;
            let mut valid = true;
            for i in 0..count {
                match part(i) {
                    0 => {}
                    1 => value += f64::from(chances[i]) - level * (1.0 + REQUEST),
                    2 if i > 0 && part(i - 1) != 0 => {
                        value +=
                            f64::from(chances[i]) - level * f64::from(records[i] - records[i - 1]);
                    }
                    _ => valid = false,
                }
            }
            if valid {
                best = best.max(value);
            }
        }
        best
    }

    #[test]
    fn ranges_are_cut_to_the_budget() {
        let budget = |cost: f64| Budget {
            request: REQUEST,
            cost,
            wanted: 1.0,
            coverage: 1.0,
        };
        let ranges = vec![(5, 25), (400, 430), (900, 901)];
        assert_eq!(within(ranges.clone(), budget(500.0)), ranges);
        assert_eq!(within(ranges.clone(), budget(230.0)), [(5, 25), (400, 410)]);
        assert_eq!(within(ranges.clone(), budget(110.5)), [(5, 15)]);
        assert!(within(ranges, budget(100.0)).is_empty());
    }

    #[test]
    fn best_ranges_are_the_best_of_all() {
        let mut rng = Rng::new(9);
        let mut steps = Vec::new();
        for round in 0..200 {
            let mut at = 0u32;
            let records: Vec<u32> = (0..1 + rng.below(7))
                .map(|_| {
                    at += 1 + rng.below(if round % 2 == 0 { 250 } else { 20 }) as u32;
                    at
                })
                .collect();
            let chances: Vec<f32> = records.iter().map(|_| rng.unit() as f32).collect();
            for level in [1e-4, 2e-3, 6e-3, 0.5] {
                let reads = best_ranges(&records, &chances, level, REQUEST, &mut steps);
                assert!(reads.ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0));
                let cost: f64 = reads
                    .ranges
                    .iter()
                    .map(|&(first, end)| f64::from(end - first) + REQUEST)
                    .sum();
                let covered: f64 = records
                    .iter()
                    .zip(&chances)
                    .filter(|&(record, _)| {
                        reads
                            .ranges
                            .iter()
                            .any(|(first, end)| (first..end).contains(&record))
                    })
                    .map(|(_, &chance)| f64::from(chance))
                    .sum();
                assert!((reads.cost - cost).abs() < 1e-9);
                assert!((reads.covered - covered).abs() < 1e-9);
                let value = covered - level * cost;
                let want = best_of_all(&records, &chances, level);
                assert!((value - want).abs() < 1e-9, "{value} and {want}");
            }
        }
    }
}
