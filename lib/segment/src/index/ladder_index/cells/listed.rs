use std::ops::Range;

use super::chances::{Groups, Scorer};
use super::choose::CellQuery;
use super::table::Cells;

/// Halvings of the interval the level is looked for in.
const LEVEL_STEPS: usize = 12;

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

/// What a query may read of the listed records and what it looks for.
#[derive(Debug, Clone, Copy)]
pub struct ListedBudget {
    /// The price of a request, in records read.
    pub request: f64,
    /// The most a query spends, in records read.
    pub cost: f64,
    /// Listed records whose chances are estimated, about: those of the best leaves.
    pub pool: usize,
    /// Nearest records wanted.
    pub wanted: usize,
    /// The share of the wanted records to expect in what is read, if the budget allows it.
    pub coverage: f64,
}

/// What a query reads.
#[derive(Debug, Default, PartialEq)]
struct Reads {
    /// Records `(first, end)`, ascending.
    ranges: Vec<(u32, u32)>,
    /// In records, the requests included.
    cost: f64,
    /// Wanted records expected in the ranges.
    covered: f64,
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

    /// The best leaves that hold `count` of the records, or all; ascending.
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
        best.sort_unstable_by_key(|leaf| leaf.leaf);
        best
    }
}

impl Cells {
    /// The ranges `(first, end)` of records worth reading for the wanted ones among `listed`,
    /// ascending. Not empty unless `listed` is, or the budget too small for a record.
    ///
    /// Every listed record of a cell has the same chance to be wanted, see [`Groups::chances`]. The
    /// ranges are those with the largest sum of chances less `level` times the cost, for the
    /// highest level that covers what is wanted, or the lowest one the budget allows.
    pub fn choose_listed(
        &self,
        query: &CellQuery<'_>,
        listed: &Listed,
        budget: ListedBudget,
    ) -> Vec<(u32, u32)> {
        let leaves = listed.best_leaves(query.leaf_scores, budget.pool);
        let scorer = Scorer::new(self, query);
        let mut groups = Groups::default();
        let mut records: Vec<u32> = Vec::new();
        let mut cells: Vec<&ListedCell> = Vec::new();
        for leaf in leaves {
            let ListedLeaf {
                leaf,
                records: own_records,
                cells: own_cells,
            } = leaf;
            records.extend(&listed.records[own_records.start as usize..own_records.end as usize]);
            for cell in &listed.cells[own_cells.start as usize..own_cells.end as usize] {
                scorer.push(*leaf as usize, cell.cell as usize, cell.count, &mut groups);
                cells.push(cell);
            }
        }
        if records.is_empty() {
            return Vec::new();
        }
        let wanted = budget.wanted.min(records.len()) as f64;
        let mean_chance = wanted / records.len() as f64;
        let chances: Vec<f32> = match groups.chances(wanted) {
            Some(by_cell) => cells
                .iter()
                .zip(by_cell)
                .flat_map(|(cell, chance)| std::iter::repeat_n(chance, cell.count as usize))
                .collect(),
            // The scores say nothing: any record is as good as another
            None => vec![mean_chance as f32; records.len()],
        };

        // Levels by their logarithm, from one that reads records of a chance far below the mean
        let mut steps = Vec::with_capacity(records.len());
        let mut found = Reads::default();
        let mut too_much = Reads::default();
        let (mut low, mut high) = ((mean_chance / 64.0 / (budget.request + 1.0)).log2(), 0f64);
        for _ in 0..LEVEL_STEPS {
            let middle = (low + high) / 2.0;
            let reads = best_ranges(
                &records,
                &chances,
                middle.exp2(),
                budget.request,
                &mut steps,
            );
            if reads.cost > budget.cost {
                low = middle;
                too_much = reads;
            } else if reads.covered >= budget.coverage * wanted {
                low = middle;
                found = reads;
            } else {
                high = middle;
                // Levels only get lower until one covers what is wanted
                if found.covered < budget.coverage * wanted {
                    found = reads;
                }
            }
        }
        if found.ranges.is_empty() {
            // Many equal chances: all of these records are over the budget and none is under it
            return within(too_much.ranges, budget);
        }
        found.ranges
    }
}

/// The first of `ranges` that the budget allows, the last of them cut short.
fn within(mut ranges: Vec<(u32, u32)>, budget: ListedBudget) -> Vec<(u32, u32)> {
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
        let budget = |cost: f64| ListedBudget {
            request: REQUEST,
            cost,
            pool: 1,
            wanted: 1,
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
