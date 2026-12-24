use super::super::tree::Tree;
use super::chances::{Groups, Scorer};
use super::stop::{Budget, Reads, stop};
use super::table::Cells;

/// Of the records a query is ready to miss, the share the last leaves scored may hold.
const LAST_LEAVES_SHARE: f64 = 0.1;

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
    /// what lies between two close ones. The cells of the `first_leaves` best leaves are scored, and
    /// of twice as many until the last ones hardly hold any of the wanted records.
    ///
    /// Every record of a cell has the same chance to be among the wanted ones, see
    /// [`Groups::chances`]. A range of cells gains `sum n (chance - level)`, and is read when that
    /// pays for a request. The level is the highest one that covers what is wanted, or the lowest
    /// one the budget allows.
    ///
    /// Empty when the scores say nothing (a query of zeros, for one).
    pub fn choose(
        &self,
        query: &CellQuery<'_>,
        first_leaves: usize,
        budget: Budget,
    ) -> Vec<(u32, u32)> {
        let leaves = self.leaves();
        let mut ranked: Vec<u32> = (0..leaves as u32).collect();
        let best_first = |a: &u32, b: &u32| {
            query.leaf_scores[*b as usize]
                .total_cmp(&query.leaf_scores[*a as usize])
                .then(a.cmp(b))
        };
        // The chances of the cells of as many of the best leaves as matter
        let scorer = Scorer::new(self, query);
        let mut groups = Groups::default();
        let mut scored: Vec<Scored> = Vec::new();
        let hardly_any = LAST_LEAVES_SHARE * (1.0 - budget.coverage) * budget.wanted;
        let mut next = first_leaves.clamp(1, leaves);
        let chances = loop {
            let before = groups.len();
            let rest = &mut ranked[scored.len()..];
            let more = next - scored.len();
            if more < rest.len() {
                rest.select_nth_unstable_by(more - 1, best_first);
            }
            for &leaf in &rest[..more] {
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
            let Some(chances) = groups.chances(budget.wanted) else {
                return Vec::new();
            };
            let in_last: f64 = chances[before..]
                .iter()
                .zip(&groups.counts[before..])
                .map(|(&chance, &count)| f64::from(chance * count))
                .sum();
            if next == leaves || in_last <= hardly_any {
                break chances;
            }
            next = (2 * next).min(leaves);
        };
        let counts = &groups.counts;
        let records: f64 = counts.iter().map(|&count| f64::from(count)).sum();

        let reads_at = |level: f64| {
            let mut reads = Reads::default();
            for leaf in &scored {
                let gains = leaf
                    .cells
                    .clone()
                    .map(|cell| counts[cell] * (chances[cell] - level as f32));
                let Some((gain, from, to)) = best_range(gains) else {
                    continue;
                };
                if f64::from(gain) < level * budget.request {
                    continue;
                }
                let range = (
                    self.first_record[leaf.first + from],
                    self.first_record[leaf.first + to],
                );
                let records = f64::from(range.1 - range.0);
                reads.cost += records + budget.request;
                reads.covered += f64::from(gain) + level * records;
                reads.ranges.push(range);
            }
            reads
        };
        let mut found = stop(budget, budget.wanted / records.max(1.0), reads_at)
            .found
            .ranges;
        found.sort_unstable();
        join_near(&found, budget.request)
    }
}

/// Joins ranges when reading the records between them costs no more than another `request`.
fn join_near(ranges: &[(u32, u32)], request: f64) -> Vec<(u32, u32)> {
    let mut joined: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
    for &(start, end) in ranges {
        match joined.last_mut() {
            Some(last) if f64::from(start - last.1) <= request => last.1 = end,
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
        assert!(join_near(&[], 100.0).is_empty());
        assert_eq!(
            join_near(&[(0, 5), (5, 9), (109, 120), (221, 230)], 100.0),
            [(0, 120), (221, 230)]
        );
    }
}
