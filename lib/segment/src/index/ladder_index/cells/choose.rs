use super::super::tree::Tree;
use super::chances::{Groups, Scorer};
use super::table::Cells;

/// A read request costs as much as reading this many records.
pub(super) const REQUEST_RECORDS: f64 = 100.0;
/// Halvings of the interval the level is looked for in.
const LEVEL_STEPS: usize = 10;

/// What a query may read and what it looks for.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    /// The cost of reading this many of the best leaves whole is the most a query spends.
    pub leaves: usize,
    /// Leaves whose cells are scored.
    pub pool: usize,
    /// Nearest points wanted.
    pub wanted: usize,
}

/// A query, as far as the cells need it.
pub struct CellQuery<'a> {
    /// Its products with at least the coded directions.
    pub dots: &'a [f32],
    /// Its length.
    pub length: f32,
    /// The scores of all leaves.
    pub leaf_scores: &'a [f32],
    pub tree: &'a Tree,
}

/// The cells of a leaf of the pool, scored.
struct Scored {
    /// Their places in the arrays of all scored cells.
    cells: std::ops::Range<usize>,
    /// The first of them in the table.
    first: usize,
}

impl Cells {
    /// The records to read, `(first, end)` ascending: at most one range of cells of every leaf, and
    /// what lies between two close ones.
    ///
    /// Every record of a cell has the same chance to be among the wanted ones, see
    /// [`Groups::chances`]. A range of cells gains `sum n (chance - level)`, and is read when that
    /// pays for a request. The level is the lowest one that keeps the cost within the budget.
    ///
    /// Empty when the scores say nothing (a query of zeros, for one).
    pub fn choose(&self, query: &CellQuery<'_>, budget: Budget) -> Vec<(u32, u32)> {
        let leaves = self.leaves();
        let mut pool: Vec<u32> = (0..leaves as u32).collect();
        let best_first = |a: &u32, b: &u32| {
            query.leaf_scores[*b as usize]
                .total_cmp(&query.leaf_scores[*a as usize])
                .then(a.cmp(b))
        };
        let scored_leaves = budget.pool.max(budget.leaves).clamp(1, leaves);
        if scored_leaves < leaves {
            pool.select_nth_unstable_by(scored_leaves - 1, best_first);
            pool.truncate(scored_leaves);
        }
        pool.sort_unstable_by(best_first);
        let most: f64 = pool
            .iter()
            .take(budget.leaves)
            .map(|&leaf| f64::from(self.records_of(leaf as usize)) + REQUEST_RECORDS)
            .sum();

        // The chances of the cells of the pool
        let scorer = Scorer::new(self, query);
        let mut groups = Groups::default();
        let mut scored: Vec<Scored> = Vec::with_capacity(pool.len());
        for &leaf in &pool {
            let leaf = leaf as usize;
            let cells = self.first_cell[leaf] as usize..self.first_cell[leaf + 1] as usize;
            let from = groups.len();
            let first = cells.start;
            for cell in cells {
                let records = self.first_record[cell + 1] - self.first_record[cell];
                scorer.push(leaf, cell, records, &mut groups);
            }
            scored.push(Scored {
                cells: from..groups.len(),
                first,
            });
        }
        let Some(chances) = groups.chances(budget.wanted as f64) else {
            return Vec::new();
        };
        let counts = &groups.counts;

        // The level: a chance, between one in a million and one, by its logarithm
        let ranges_at = |level: f32, out: &mut Vec<(u32, u32)>| -> f64 {
            out.clear();
            let mut cost = 0f64;
            for leaf in &scored {
                let gains = leaf
                    .cells
                    .clone()
                    .map(|cell| counts[cell] * (chances[cell] - level));
                let Some((gain, from, to)) = best_range(gains) else {
                    continue;
                };
                if gain < level * REQUEST_RECORDS as f32 {
                    continue;
                }
                let range = (
                    self.first_record[leaf.first + from],
                    self.first_record[leaf.first + to],
                );
                cost += f64::from(range.1 - range.0) + REQUEST_RECORDS;
                out.push(range);
            }
            cost
        };
        let mut chosen = Vec::with_capacity(scored.len());
        let mut found = Vec::new();
        let (mut low, mut high) = (-20f32, 0f32);
        for _ in 0..LEVEL_STEPS {
            let middle = (low + high) / 2.0;
            if ranges_at(middle.exp2(), &mut chosen) > most {
                low = middle;
            } else {
                high = middle;
                std::mem::swap(&mut found, &mut chosen);
            }
        }
        found.sort_unstable();
        join_near(&found)
    }
}

/// Joins ranges when reading the records between them costs less than another request.
fn join_near(ranges: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut joined: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
    for &(start, end) in ranges {
        match joined.last_mut() {
            Some(last) if f64::from(start - last.1) <= REQUEST_RECORDS => last.1 = end,
            Some(_) | None => joined.push((start, end)),
        }
    }
    joined
}

/// The range with the largest sum, `(sum, first, end)`; `None` when no value is above zero.
fn best_range(values: impl Iterator<Item = f32>) -> Option<(f32, usize, usize)> {
    let mut best: Option<(f32, usize, usize)> = None;
    let (mut sum, mut first) = (0f32, 0usize);
    for (at, value) in values.enumerate() {
        if sum <= 0.0 {
            sum = 0.0;
            first = at;
        }
        sum += value;
        if sum > best.map_or(0.0, |best| best.0) {
            best = Some((sum, first, at + 1));
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::Rng;
    use super::*;

    #[test]
    fn best_range_is_the_best_of_all() {
        let mut rng = Rng::new(6);
        for _ in 0..300 {
            let values: Vec<f32> = (0..rng.below(12))
                .map(|_| rng.below(21) as f32 - 12.0)
                .collect();
            let mut want = 0f32;
            for first in 0..values.len() {
                for end in first + 1..=values.len() {
                    want = want.max(values[first..end].iter().sum());
                }
            }
            match best_range(values.iter().copied()) {
                Some((sum, first, end)) => {
                    assert_eq!(sum, want);
                    assert_eq!(values[first..end].iter().sum::<f32>(), want);
                }
                None => assert_eq!(want, 0.0),
            }
        }
    }

    #[test]
    fn close_ranges_are_joined() {
        assert!(join_near(&[]).is_empty());
        assert_eq!(
            join_near(&[(0, 5), (5, 9), (109, 120), (221, 230)]),
            [(0, 120), (221, 230)]
        );
    }
}
