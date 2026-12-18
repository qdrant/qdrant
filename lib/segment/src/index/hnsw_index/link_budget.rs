//! The per-node link budget of the beam search.
//!
//! Expanding a node scores at most `m` of its links (`m0` on level 0). The budget goes to the
//! first `m` links, in storage order, that the search can take:
//!
//! - a link that is already visited uses the budget, and isn't scored again;
//! - a link that passes the filter uses the budget, and is scored;
//! - a link that fails the filter, as deleted points do, is skipped for free.
//!
//! So a visited link doesn't make room for the links further down the list, such as the extra
//! links of payload blocks.
//!
//! Graph building isn't affected: its nodes never hold more than `m` links.
//!
//! Only the in-memory searches use this rule. The batched search (`graph_layers_batched`) still
//! takes the first `m` unvisited links that pass the filter: telling the visited links that failed
//! the filter apart there needs a second visited list, which costs more than it saves.

use common::condition_checker::CheckItem;
use common::types::PointOffsetType;

/// How many links a node can take on a level with this `m`: `m = 0` means no limit.
pub fn link_budget(m: usize) -> usize {
    if m == 0 { usize::MAX } else { m }
}

/// A link with its position in the link list of its node.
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

/// The rank where the budget of a node ends: only its links of a lower rank fit in.
///
/// `spent` holds the ranks of the links that use the budget, in any order. It gets reordered.
pub fn budget_end(spent: &mut [u32], budget: usize) -> u32 {
    if spent.len() <= budget {
        return u32::MAX;
    }
    *spent.select_nth_unstable(budget).1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_budget_end() {
        assert_eq!(budget_end(&mut [], 2), u32::MAX);
        assert_eq!(budget_end(&mut [5, 1], 2), u32::MAX);
        assert_eq!(budget_end(&mut [7, 1, 3, 4], link_budget(0)), u32::MAX);
        // The budget covers ranks 1 and 3, so it ends at 4
        assert_eq!(budget_end(&mut [7, 1, 4, 3], 2), 4);
    }
}
