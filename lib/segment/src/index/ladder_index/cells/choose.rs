use common::universal_io::UniversalRead;

use super::super::tree::Tree;
use super::chances::{Floor, Groups, Scorer};
use super::column::read_planned;
use super::open::CellTable;
use super::passing::Passing;
use super::stop::{Budget, Reads, stop};
use crate::common::operation_error::OperationResult;

/// Of the records a query is ready to miss, the share the last leaves scored may hold.
const LAST_LEAVES_SHARE: f64 = 0.1;

/// The leaves scored hold at least this many times the records wanted.
pub(super) const HELD_PER_WANTED: f64 = 2.0;

/// The part of the records it is otherwise ready to miss that a query misses when none of those
/// around it pass its filter.
///
/// The rest of a cell that a filter cuts into is farther from the query than the cell is, and the
/// scores of the far cells tell less. At 10M points of 1,024 dimensions, with 40 to 90 of the 100
/// clusters nearest to the query kept out, a coverage of 0.95 found 92.4 to 95.6 % of the 10
/// nearest points, and one of 0.98 found 95.1 to 96.4 %.
const LEAST_MISSED: f64 = 0.4;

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

/// What a query reads.
#[derive(Debug, Default, PartialEq)]
pub struct Chosen {
    /// Records `(first, end)`, ascending. Empty when the scores say nothing (a query of zeros, for
    /// one).
    pub ranges: Vec<(u32, u32)>,
    /// How many times harder than usual the query tries not to miss a record: above one, up to
    /// `1 / LEAST_MISSED`, when its filter keeps out the points around it.
    pub care: f64,
}

/// The cells of a leaf of the pool, scored.
struct Scored {
    /// Their places in the arrays of all scored cells.
    cells: std::ops::Range<usize>,
    /// The first of them in the table.
    first: usize,
}

impl<S: UniversalRead> CellTable<S> {
    /// The records to read, `(first, end)` ascending: at most one range of cells of every leaf, and
    /// what lies between two close ones. The cells of the `first_leaves` best leaves are scored, and
    /// of twice as many until the last ones hardly hold any of the wanted records.
    ///
    /// Every record of a cell has the same chance to be among the wanted ones, see
    /// [`Groups::chances`]. A range of cells gains `sum n (chance - level)`, and is read when that
    /// pays for a request. The level is the highest one that covers what is wanted, or the lowest
    /// one the budget allows.
    ///
    /// With `passing`, only the records that pass count as wanted ones and are among those
    /// `budget` wants. They are paid for with the others of their cells. The fewer of the records
    /// around the query pass, next to all others, the more of the wanted ones it covers.
    ///
    /// Codes and points of the leaves that are not in RAM are read, in a round for the first leaves and
    /// one for every time as many more are scored.
    pub fn choose(
        &self,
        query: &CellQuery<'_>,
        first_leaves: usize,
        mut budget: Budget,
        passing: Option<&Passing<'_, S>>,
    ) -> OperationResult<Chosen> {
        let Self {
            cells: table,
            codes,
        } = self;
        codes.will_be_needed();
        let mut codes = codes.for_search();
        let mut points = passing.map(|passing| {
            passing.points.will_be_needed();
            (passing, passing.points.words.for_search())
        });
        let leaves = table.leaves();
        let mut ranked: Vec<u32> = (0..leaves as u32).collect();
        let best_first = |a: &u32, b: &u32| {
            query.leaf_scores[*b as usize]
                .total_cmp(&query.leaf_scores[*a as usize])
                .then(a.cmp(b))
        };
        // The chances of the cells of as many of the best leaves as matter
        let scorer = Scorer::new(table, query);
        let mut groups = Groups::default();
        let mut scored: Vec<Scored> = Vec::new();
        let mut next = first_leaves.clamp(1, leaves);
        // All records of every scored cell; `groups` counts those that pass
        let mut sizes: Vec<f32> = Vec::new();
        let everywhere = passing.map_or(1.0, |passing| passing.everywhere);
        // The first of `ranked` are the best leaves: those the codes are at hand of
        let mut at_hand = 0;
        // Leaves looked at, and the records of those that have no chance
        let mut looked = 0;
        let mut far = 0f64;
        let mut held = 0f64;
        let mut care = 1.0;
        let mut floor = Floor::default();
        let mut scores = Vec::new();
        // How many own records are before each cell of a leaf
        let mut own_before = Vec::new();
        let chances = loop {
            let before = groups.len();
            if at_hand < next {
                let of_points = points.as_ref().map(|(_, words)| words);
                let ahead = codes
                    .leaves_to_read(next, leaves)
                    .or_else(|| of_points?.leaves_to_read(next, leaves));
                let more = ahead.unwrap_or(leaves) - at_hand;
                let rest = &mut ranked[at_hand..];
                if more < rest.len() {
                    rest.select_nth_unstable_by(more - 1, best_first);
                }
                let more = &mut rest[..more];
                more.sort_unstable();
                let of_cells = more.iter().map(|&leaf| table.cells_of(leaf as usize));
                let points = match &mut points {
                    Some((passing, words)) => {
                        let of_leaves = more.iter().map(|&l| passing.points.words_of(l as usize));
                        words.plan(of_leaves)?
                    }
                    None => None,
                };
                read_planned([codes.plan(of_cells)?, points])?;
                at_hand += more.len();
            }
            let rest = &mut ranked[looked..at_hand];
            let more = next - looked;
            looked = next;
            if more < rest.len() {
                rest.select_nth_unstable_by(more - 1, best_first);
            }
            // In the order of the table, all of which a hard query goes through
            rest[..more].sort_unstable();
            for &leaf in &rest[..more] {
                let leaf = leaf as usize;
                let cells = table.cells_of(leaf);
                let from = groups.len();
                let first = cells.start;
                let mut may = false;
                let first_record = table.first_record[first];
                let in_leaf = |cell: usize| (table.first_record[cell] - first_record) as usize;
                let own = match &points {
                    Some((passing, words)) => {
                        let records = table.records_of(leaf) as usize;
                        let own = passing.points.of(words, leaf, records)?;
                        own.count_before((first..=cells.end).map(in_leaf), &mut own_before);
                        Some((&passing.passes, own))
                    }
                    None => None,
                };
                scorer.scores(leaf, codes.of(cells.clone())?, &mut scores);
                for (cell, &score) in cells.zip(&scores) {
                    let records = (in_leaf(cell + 1) - in_leaf(cell)) as f32;
                    // What passes of a cell without a chance does not matter
                    let mut share = everywhere;
                    may |= scorer.push_within(score, cell, &floor, &mut groups, || {
                        share = own.map_or(1.0, |(passes, own)| {
                            let at = cell - first;
                            passes.share(own.of(own_before[at]..own_before[at + 1]))
                        });
                        records * share
                    });
                    sizes.push(records);
                    held += f64::from(records * share);
                }
                if !may {
                    far += sizes[from..]
                        .iter()
                        .map(|&size| f64::from(size))
                        .sum::<f64>();
                    groups.truncate(from);
                    sizes.truncate(from);
                    continue;
                }
                scored.push(Scored {
                    cells: from..groups.len(),
                    first,
                });
            }
            let Some(chances) = groups.chances(budget.wanted, &mut floor) else {
                return Ok(Chosen::default());
            };
            if before == 0
                && let Some(passing) = passing
            {
                let around = passing_around(&groups, &sizes, budget.wanted);
                care = budget.take_care(around / f64::from(passing.everywhere));
            }
            let hardly_any = LAST_LEAVES_SHARE * (1.0 - budget.coverage) * budget.wanted;
            let in_last: f64 = chances[before..]
                .iter()
                .zip(&groups.counts[before..])
                .map(|(&chance, &count)| f64::from(chance * count))
                .sum();
            let holds_enough = held >= HELD_PER_WANTED * budget.wanted;
            if next == leaves || (holds_enough && in_last <= hardly_any) {
                break chances;
            }
            next = (2 * next).min(leaves);
        };
        let counts = &groups.counts;
        let records = far + sizes.iter().map(|&size| f64::from(size)).sum::<f64>();

        // The leaves read at the levels tried: a leaf that is not worth a request at one is not worth
        // it at a higher one
        let mut worth: Vec<(f64, Vec<&Scored>)> = vec![(0.0, scored.iter().collect())];
        let reads_at = |level: f64| {
            let lower = worth.iter().filter(|(tried, _)| *tried <= level);
            let leaves = lower.max_by(|(a, _), (b, _)| a.total_cmp(b));
            let mut reads = Reads::default();
            let mut read = Vec::new();
            for &leaf in leaves.map_or(&[][..], |(_, leaves)| leaves) {
                let gains = leaf
                    .cells
                    .clone()
                    .map(|cell| counts[cell] * chances[cell] - sizes[cell] * level as f32);
                let Some((gain, from, to)) = best_range(gains) else {
                    continue;
                };
                if f64::from(gain) < level * budget.request {
                    continue;
                }
                let range = (
                    table.first_record[leaf.first + from],
                    table.first_record[leaf.first + to],
                );
                let records = f64::from(range.1 - range.0);
                reads.cost += records + budget.request;
                reads.covered += f64::from(gain) + level * records;
                reads.ranges.push(range);
                read.push(leaf);
            }
            worth.push((level, read));
            reads
        };
        let mut found = stop(budget, budget.wanted / records.max(1.0), reads_at)
            .found
            .ranges;
        found.sort_unstable();
        Ok(Chosen {
            ranges: join_near(&found, budget.request),
            care,
        })
    }
}

impl Budget {
    /// Covers more when the records around the query pass a filter `around` times as often as all
    /// others do. Returns how many times less is missed.
    pub(super) fn take_care(&mut self, around: f64) -> f64 {
        let missed = around.clamp(LEAST_MISSED, 1.0);
        self.coverage = 1.0 - (1.0 - self.coverage) * missed;
        1.0 / missed
    }
}

/// The share that passes a filter of the `count` records nearest to the query. The `groups` count
/// the records that pass, and `sizes` all of them.
pub(super) fn passing_around(groups: &Groups, sizes: &[f32], count: f64) -> f64 {
    let Some(chances) = groups.chances_among(sizes, count, &mut Floor::default()) else {
        return 1.0;
    };
    let near = |counts: &[f32]| -> f64 {
        let near = counts.iter().zip(&chances);
        near.map(|(&count, &chance)| f64::from(count * chance))
            .sum()
    };
    near(&groups.counts) / near(sizes).max(f64::MIN_POSITIVE)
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
