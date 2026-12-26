//! The leaves a search among the listed points of a filter looks at.

use std::borrow::Cow;
use std::cmp::Ordering;

use common::bitvec::BitSlice;
use common::universal_io::UniversalRead;

use super::column::{SearchColumn, read_planned};
use super::leaf_points::LeafPoints;
use super::listed::Listed;
use super::table::Cells;
use crate::common::operation_error::{OperationError, OperationResult};

/// A search that expects to look for its listed records in a larger share of the leaves than this gets
/// to know all of them instead.
///
/// The leaves near a query are near each other in the file but not next to each other, and what is
/// between them is read along: a third of the leaves takes about 3/4 of the file. That is 3.2 bytes for
/// every point, and the map of all points takes 4 and tells which leaves hold none.
const MOST_LEAVES: f64 = 1.0 / 3.0;

/// The order of two leaves, the one with the better score first.
pub(super) fn best_first(leaf_scores: &[f32], a: u32, b: u32) -> Ordering {
    leaf_scores[b as usize]
        .total_cmp(&leaf_scores[a as usize])
        .then(a.cmp(&b))
}

/// The points of a filter, as [`CellTable::choose_listed`] gets to know their records.
pub enum ListedPoints<'a, S> {
    /// All of the records are known.
    Records(&'a Listed),
    /// The records are found in the leaves near the query, as far as these are looked at.
    InLeaves {
        of_leaves: &'a LeafPoints<S>,
        /// The points by offset, and how many there are.
        points: &'a BitSlice,
        count: usize,
        /// Gets to know all of the records.
        all: &'a dyn Fn() -> OperationResult<&'a Listed>,
    },
}

/// `leaves` and those `around`, ascending.
fn with_around(leaves: impl Iterator<Item = u32>, around: &[u32]) -> Vec<u32> {
    let mut all: Vec<u32> = leaves.chain(around.iter().copied()).collect();
    all.sort_unstable();
    all.dedup();
    all
}

/// A leaf that holds listed records.
#[derive(Debug, Clone, Copy)]
pub(super) struct PoolLeaf {
    pub(super) leaf: u32,
    /// Its place among the leaves of the list.
    pub(super) at: u32,
}

/// The leaves with listed records that a search may look at.
pub(super) struct Pool<'a, S> {
    /// The records in the leaves known so far.
    pub(super) listed: Cow<'a, Listed>,
    /// The first `at_hand` are the best ones: those the codes are at hand of.
    pub(super) leaves: Vec<PoolLeaf>,
    pub(super) at_hand: usize,
    /// Listed records in all leaves a search may look at, about.
    pub(super) records: usize,
    /// The leaves the listed records are yet to be looked for in.
    unknown: Option<UnknownLeaves<'a, S>>,
}

/// Leaves that may hold listed records.
struct UnknownLeaves<'a, S> {
    of_leaves: &'a LeafPoints<S>,
    words: SearchColumn<'a, S>,
    points: &'a BitSlice,
    /// The share of the leaves expected to hold any.
    holding: f64,
    /// All leaves. The first `read` are the best ones, which are known.
    ranked: Vec<u32>,
    read: usize,
    /// Listed records found so far, and how many are enough.
    held: usize,
    enough: usize,
    all: &'a dyn Fn() -> OperationResult<&'a Listed>,
}

impl<S> UnknownLeaves<'_, S> {
    /// Whether the leaves read so far hold so few listed records that it takes more than
    /// [`MOST_LEAVES`] to find enough.
    fn are_too_many(&self) -> bool {
        if self.read == 0 {
            return false;
        }
        let in_a_leaf = self.held as f64 / self.read as f64;
        let more = (self.enough - self.held) as f64 / in_a_leaf;
        self.read as f64 + more > MOST_LEAVES * self.ranked.len() as f64
    }
}

impl<'a, S: UniversalRead> Pool<'a, S> {
    /// The best leaves that hold about `count` of the `listed` points.
    pub(super) fn new(listed: &ListedPoints<'a, S>, leaf_scores: &[f32], pool: usize) -> Self {
        match *listed {
            ListedPoints::Records(listed) => {
                let leaves = listed.best_leaves(leaf_scores, pool);
                let of = |leaf: &PoolLeaf| listed.leaves[leaf.at as usize].records.len();
                Self {
                    records: leaves.iter().map(of).sum(),
                    leaves,
                    listed: Cow::Borrowed(listed),
                    at_hand: 0,
                    unknown: None,
                }
            }
            ListedPoints::InLeaves {
                of_leaves,
                points,
                count,
                all,
            } => {
                let leaves = leaf_scores.len();
                Self {
                    listed: Cow::Owned(Listed::default()),
                    leaves: Vec::new(),
                    at_hand: 0,
                    records: count.min(pool),
                    unknown: Some(UnknownLeaves {
                        of_leaves,
                        words: of_leaves.words.for_search(),
                        points,
                        holding: 1.0 - (-(count as f64) / leaves.max(1) as f64).exp(),
                        ranked: (0..leaves as u32).collect(),
                        read: 0,
                        held: 0,
                        enough: count.min(pool).max(1),
                        all,
                    }),
                }
            }
        }
    }

    /// Whether there are no leaves with listed records but [`Self::leaves`].
    pub(super) fn is_known(&self) -> bool {
        match &self.unknown {
            Some(unknown) => unknown.held >= unknown.enough || unknown.read == unknown.ranked.len(),
            None => self.at_hand == self.leaves.len(),
        }
    }

    /// Gets to know all listed records. The leaves at hand stay the first ones, in their order.
    fn learn_all(&mut self, leaf_scores: &[f32]) -> OperationResult<()> {
        let Some(unknown) = self.unknown.take() else {
            return Ok(());
        };
        let all = (unknown.all)()?;
        for leaf in &mut self.leaves {
            leaf.at = all.place_of(leaf.leaf).ok_or_else(|| {
                OperationError::service_error("the points of a leaf of the ladder index disagree")
            })?;
        }
        let mut at_hand: Vec<u32> = self.leaves.iter().map(|leaf| leaf.leaf).collect();
        at_hand.sort_unstable();
        let best = all.best_leaves(leaf_scores, unknown.enough);
        let others = best
            .into_iter()
            .filter(|leaf| at_hand.binary_search(&leaf.leaf).is_err());
        self.leaves.extend(others);
        self.at_hand = at_hand.len();
        self.listed = Cow::Borrowed(all);
        Ok(())
    }

    /// Gets the codes of the best `next` leaves, or of all there are. Those of the leaves `around` are
    /// read along.
    pub(super) fn read(
        &mut self,
        next: usize,
        around: &[u32],
        table: &Cells,
        codes: &mut SearchColumn<'a, S>,
        leaf_scores: &[f32],
    ) -> OperationResult<()> {
        let mut around = Some(around);
        while let Some(unknown) = &self.unknown {
            if self.leaves.len() >= next || self.is_known() {
                self.at_hand = self.leaves.len();
                return Ok(());
            }
            if unknown.are_too_many() {
                self.learn_all(leaf_scores)?;
            } else {
                let around = around.take().unwrap_or_default();
                self.look_further(next, around, table, codes, leaf_scores)?;
            }
        }
        let around = around.unwrap_or_default();
        self.read_known(next, around, table, codes, leaf_scores)
    }

    /// [`Self::read`] of the leaves of a list that is known.
    fn read_known(
        &mut self,
        next: usize,
        around: &[u32],
        table: &Cells,
        codes: &mut SearchColumn<'a, S>,
        leaf_scores: &[f32],
    ) -> OperationResult<()> {
        let next = next.min(self.leaves.len());
        if next <= self.at_hand {
            return Ok(());
        }
        let ahead = codes.leaves_to_read(next, self.leaves.len());
        let more = ahead.unwrap_or(self.leaves.len()) - self.at_hand;
        let rest = &mut self.leaves[self.at_hand..];
        if more < rest.len() {
            rest.select_nth_unstable_by(more - 1, |a, b| best_first(leaf_scores, a.leaf, b.leaf));
        }
        let to_read = with_around(rest[..more].iter().map(|leaf| leaf.leaf), around);
        let of_cells = to_read.iter().map(|&leaf| table.cells_of(leaf as usize));
        read_planned([codes.plan(of_cells)?])?;
        self.at_hand += more;
        Ok(())
    }

    /// Looks for listed records in the best leaves not looked at yet, for `next` leaves with any.
    fn look_further(
        &mut self,
        next: usize,
        around: &[u32],
        table: &Cells,
        codes: &mut SearchColumn<'a, S>,
        leaf_scores: &[f32],
    ) -> OperationResult<()> {
        let Some(unknown) = &mut self.unknown else {
            return Ok(());
        };
        let UnknownLeaves {
            of_leaves,
            words,
            points,
            holding,
            ranked,
            read,
            held,
            enough,
            all: _,
        } = unknown;
        // As many as hold what is looked for if the listed records are anywhere, and more when they turn
        // out not to be here
        let wanted = ((next as f64 / *holding).ceil() as usize)
            .max(2 * *read)
            .min(ranked.len());
        let ahead = codes
            .leaves_to_read(wanted, ranked.len())
            .or_else(|| words.leaves_to_read(wanted, ranked.len()))
            .unwrap_or(wanted);
        let rest = &mut ranked[*read..];
        let more = ahead - *read;
        if more < rest.len() {
            rest.select_nth_unstable_by(more - 1, |&a, &b| best_first(leaf_scores, a, b));
        }
        let batch = &mut rest[..more];
        let to_read = with_around(batch.iter().copied(), around);
        let of_cells = to_read.iter().map(|&leaf| table.cells_of(leaf as usize));
        let of_points = to_read.iter().map(|&l| of_leaves.words_of(l as usize));
        read_planned([codes.plan(of_cells)?, words.plan(of_points)?])?;
        batch.sort_unstable_by(|&a, &b| best_first(leaf_scores, a, b));
        for &leaf in &*batch {
            if *held >= *enough {
                break;
            }
            let id = leaf as usize;
            let own = of_leaves.of(words, id, table.records_of(id) as usize)?;
            let listed = self.listed.to_mut();
            let found = listed.push_leaf(id, own, points, table);
            *held += found;
            if found > 0 {
                let at = listed.leaves.len() as u32 - 1;
                self.leaves.push(PoolLeaf { leaf, at });
            }
        }
        *read = ahead;
        Ok(())
    }

    /// The listed records of `leaves`, which are ascending and at hand, and maybe others.
    pub(super) fn listed_in(
        &self,
        leaves: &[u32],
        table: &Cells,
    ) -> OperationResult<Cow<'_, Listed>> {
        let Some(unknown) = &self.unknown else {
            return Ok(Cow::Borrowed(&*self.listed));
        };
        let mut listed = Listed::default();
        for &leaf in leaves {
            let leaf = leaf as usize;
            let records = table.records_of(leaf) as usize;
            let own = unknown.of_leaves.of(&unknown.words, leaf, records)?;
            listed.push_leaf(leaf, own, unknown.points, table);
        }
        Ok(Cow::Owned(listed))
    }
}
