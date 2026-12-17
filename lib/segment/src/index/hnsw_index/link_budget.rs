//! The per-node link budget of the beam search.
//!
//! Expanding a node scores at most `m` of its links (`m0` on level 0, unlimited when `m` is 0).
//! With [`LinkBudget::FirstLinks`], the budget covers the first `m` links in storage order that
//! the search can take: the ones that pass the filter (deleted points never do), and the ones
//! already visited, which passed it before. A visited link uses the budget without being scored
//! again, so it doesn't make room for links further down the list, such as the extra links of
//! payload blocks.

use common::condition_checker::CheckItem;
use common::types::PointOffsetType;

/// How a search spends the link budget of a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkBudget {
    /// The first `m` links in storage order that are visited or pass the filter. Searches.
    FirstLinks,
    /// The first `m` unvisited links that pass the filter: visited links leave room for the
    /// ones after them. Graph building.
    UnvisitedLinks,
}

/// A link with its position in the link list of the node it was read from.
#[derive(Clone, Copy, Debug)]
pub struct RankedLink {
    pub id: PointOffsetType,
    pub rank: u32,
}

impl CheckItem for RankedLink {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}

/// The rank where the budget of one node ends: its links of a lower rank fit in it.
///
/// `spent` holds the ranks of the links that use the budget, it gets reordered.
pub fn budget_end(spent: &mut [u32], limit: usize) -> u32 {
    if limit == 0 || spent.len() <= limit {
        return u32::MAX;
    }
    *spent.select_nth_unstable(limit).1
}

/// [`budget_end`] for several nodes at once.
///
/// `spent` holds [`source_rank_key`]s, it gets reordered. Sets `ends[source]` for each source
/// whose budget ends, and leaves the others.
pub fn budget_ends(spent: &mut [u64], limit: usize, ends: &mut [u32]) {
    if limit == 0 {
        return;
    }
    spent.sort_unstable();
    for group in spent.chunk_by(|a, b| a >> 32 == b >> 32) {
        if let Some(&key) = group.get(limit) {
            let (source, rank) = split_key(key);
            ends[source as usize] = rank;
        }
    }
}

/// Key of a link at `rank` in the links of the node at `source`, for [`budget_ends`].
pub fn source_rank_key(source: u32, rank: u32) -> u64 {
    (u64::from(source) << 32) | u64::from(rank)
}

fn split_key(key: u64) -> (u32, u32) {
    ((key >> 32) as u32, key as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_budget_end() {
        assert_eq!(budget_end(&mut [], 2), u32::MAX);
        assert_eq!(budget_end(&mut [5, 1], 2), u32::MAX);
        assert_eq!(budget_end(&mut [7, 1, 3, 4], 0), u32::MAX);
        // The budget covers ranks 1 and 3, so it ends at 4
        assert_eq!(budget_end(&mut [7, 1, 4, 3], 2), 4);
    }

    #[test]
    fn test_budget_ends() {
        let mut spent = [
            source_rank_key(1, 9),
            source_rank_key(0, 2),
            source_rank_key(1, 0),
            source_rank_key(0, 5),
            source_rank_key(1, 4),
            source_rank_key(0, 1),
            source_rank_key(2, 3),
        ];
        let mut ends = [u32::MAX; 3];
        budget_ends(&mut spent, 2, &mut ends);
        assert_eq!(ends, [5, 9, u32::MAX]);
    }
}
