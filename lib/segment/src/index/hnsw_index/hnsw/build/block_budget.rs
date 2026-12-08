//! The budget of payload blocks: how many points the blocks of one field may hold in total.
//!
//! Linking a point of a block costs somewhat less than linking a point of the main graph, and
//! nothing else bounds how many blocks a field has. A text field has a block for every
//! frequent token, and a field with many values per point has a block for every frequent
//! value, so the blocks of one field can hold dozens of times the points of the segment, and
//! take dozens of times longer to link than the main graph.

use std::fmt::Display;
use std::sync::atomic::AtomicBool;

use log::debug;

use super::payload_blocks::field_payload_blocks;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::PayloadBlockCondition;
use crate::index::hnsw_index::config::HnswGraphConfig;
use crate::index::struct_payload_index::StructPayloadIndex;
use crate::types::{PayloadFieldSchema, PayloadKeyType};

/// The blocks of one field hold at most this many times the points of the segment, in total.
///
/// Linking a point of a block takes 0.5 to 0.8 of the time of a point of the main graph, as
/// measured, so the blocks of one field take at most about 6 times as long as the main
/// graph.
///
/// With one value per point, a field whose blocks do not overlap holds every point once, a
/// numeric field twice, and an integer field with both lookup and range three times: all far
/// below the budget. Text fields and fields with many values per point can exceed it, and
/// then filters on the blocks left out lose recall: this trades build time for it.
const BLOCK_BUDGET_SEGMENTS: usize = 8;

/// The budget of one field, in points, in a segment of `total_vector_count` points.
///
/// In the units of block cardinality, which counts the points of the segment, with or without
/// the vector.
///
/// Without a main graph there is no budget: the blocks are all the links there are, and a
/// block left out could not be searched at all. A build whose blocks would be over the budget
/// gets a main graph instead, see [`needs_main_graph`].
pub(super) fn block_budget(total_vector_count: usize, has_main_graph: bool) -> usize {
    if has_main_graph {
        total_vector_count.saturating_mul(BLOCK_BUDGET_SEGMENTS)
    } else {
        usize::MAX
    }
}

/// Whether a build that was asked for no main graph (`m == 0`) gets one after all: whether
/// the blocks of one of `fields` hold more points in total than the budget of a field.
///
/// Without a main graph every block is linked, whatever its size, so the cost of such a build
/// follows from the values of its fields, and has no bound. Leaving blocks out is not safe
/// there, see [`block_budget`]. With a main graph it is: the build then links the blocks
/// within the budget, like any other, and the main graph connects the points of the rest.
///
/// A build within the budget stays without a main graph. That is every field with one value
/// per point, such as a tenant field.
///
/// Decided from the cardinalities of the blocks of the payload index, before anything is
/// built. A build that heals an old graph may link somewhat different blocks of a numeric
/// field, see [`field_payload_blocks`].
pub(super) fn needs_main_graph(
    fields: &[(PayloadKeyType, PayloadFieldSchema)],
    payload_index: &StructPayloadIndex,
    config: &HnswGraphConfig,
    total_vector_count: usize,
    stopped: &AtomicBool,
) -> OperationResult<bool> {
    let budget = block_budget(total_vector_count, true);
    for (field, schema) in fields {
        let blocks = field_payload_blocks(field, schema, payload_index, None, config, stopped)?;
        if exceeds_budget(blocks.iter().map(|block| block.cardinality), budget) {
            debug!(
                "field {field}: {} payload blocks hold more than the budget of {budget} points, building a main graph for them",
                blocks.len(),
            );
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether blocks of these cardinalities hold more points in total than `budget`.
fn exceeds_budget(cardinalities: impl IntoIterator<Item = usize>, budget: usize) -> bool {
    let mut left = budget;
    for cardinality in cardinalities {
        match left.checked_sub(cardinality) {
            Some(rest) => left = rest,
            None => return true,
        }
    }
    false
}

/// The blocks of one field left out because they are over its budget.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct OverBudget {
    pub blocks: usize,
    /// Their cardinality, in total.
    pub points: usize,
}

impl OverBudget {
    /// Log what was left out of `field` with a `budget` of points, if anything.
    pub fn log(&self, field: impl Display, budget: usize) {
        let Self { blocks, points } = self;
        if *blocks > 0 {
            debug!(
                "field {field}: left out {blocks} payload blocks of {points} points in total, over the budget of {budget} points"
            );
        }
    }
}

/// Leave out the blocks of one field that are over `budget`, keeping the others in order.
///
/// The smallest blocks stay, as many as fit: they need their own links the most, since the
/// main graph connects the fewer of a block's points the smaller it is, and they are the
/// cheapest to link. Blocks of equal cardinality stay in the order they came.
///
/// Only blocks that `fits` count: the others are never linked, and stay in `blocks`. A field
/// within its budget keeps all of its blocks.
///
/// Decided from the cardinalities alone, before any block's points are read. So a block that
/// is then not linked, being mostly deleted or connected already, still counts.
///
/// `fits` must be a size limit. A looser limit then keeps the same blocks among those under a
/// stricter one, because larger blocks take budget only after all smaller ones: a remote
/// build, which selects with a looser limit than the indexer applies, links the same blocks
/// as a local one.
#[must_use = "the blocks left out should be logged"]
pub(super) fn retain_within_budget(
    blocks: &mut Vec<PayloadBlockCondition>,
    budget: usize,
    fits: impl FnMut(usize) -> bool,
) -> OverBudget {
    let cardinalities: Vec<_> = blocks.iter().map(|block| block.cardinality).collect();
    let (within_budget, over_budget) = within_budget(&cardinalities, budget, fits);
    if over_budget.blocks > 0 {
        debug_assert_eq!(within_budget.len(), blocks.len());
        let mut within_budget = within_budget.into_iter();
        blocks.retain(|_| within_budget.next().unwrap_or(true));
    }
    over_budget
}

/// For each block, by its cardinality, whether it stays, and what is left out in total.
fn within_budget(
    cardinalities: &[usize],
    budget: usize,
    mut fits: impl FnMut(usize) -> bool,
) -> (Vec<bool>, OverBudget) {
    let mut smallest_first: Vec<_> = (0..cardinalities.len())
        .filter(|&block| fits(cardinalities[block]))
        .collect();
    // Stable: blocks of equal cardinality stay in order
    smallest_first.sort_by_key(|&block| cardinalities[block]);

    let mut stays = vec![true; cardinalities.len()];
    let mut over_budget = OverBudget::default();
    let mut left = budget;
    for block in smallest_first {
        let cardinality = cardinalities[block];
        // Once a block is over, all that follow are: they are at least as large
        match left.checked_sub(cardinality) {
            Some(rest) => left = rest,
            None => {
                stays[block] = false;
                over_budget.blocks += 1;
                over_budget.points += cardinality;
            }
        }
    }
    (stays, over_budget)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json_path::JsonPath;
    use crate::types::{FieldCondition, Match, ValueVariants};

    fn stays(cardinalities: &[usize], budget: usize, max_block_size: usize) -> Vec<bool> {
        within_budget(cardinalities, budget, |cardinality| {
            cardinality <= max_block_size
        })
        .0
    }

    fn stays_all_fit(cardinalities: &[usize], budget: usize) -> Vec<bool> {
        stays(cardinalities, budget, usize::MAX)
    }

    fn block(key: &str, cardinality: usize) -> PayloadBlockCondition {
        PayloadBlockCondition {
            condition: FieldCondition::new_match(
                JsonPath::new("field"),
                Match::new_value(ValueVariants::String(key.to_string())),
            ),
            cardinality,
        }
    }

    #[test]
    fn blocks_within_budget_stay_in_order() {
        let mut blocks = vec![
            block("a", 30),
            block("b", 10),
            block("c", 50),
            block("d", 20),
        ];
        let over_budget = retain_within_budget(&mut blocks, 60, |cardinality| cardinality <= 40);
        assert_eq!(
            over_budget,
            OverBudget {
                blocks: 0,
                points: 0
            }
        );
        assert_eq!(blocks.len(), 4);

        let over_budget = retain_within_budget(&mut blocks, 35, |cardinality| cardinality <= 40);
        assert_eq!(
            over_budget,
            OverBudget {
                blocks: 1,
                points: 30
            }
        );
        // "c" is too large to link, and is left for the size limit to skip
        let cardinalities: Vec<_> = blocks.iter().map(|block| block.cardinality).collect();
        assert_eq!(cardinalities, [10, 50, 20]);

        let mut no_blocks = Vec::new();
        let over_budget = retain_within_budget(&mut no_blocks, 0, |_| true);
        assert_eq!(over_budget.blocks, 0);
    }

    #[test]
    fn field_within_budget_keeps_every_block() {
        let (stays, over_budget) = within_budget(&[30, 10, 20, 40], 100, |_| true);
        assert_eq!(stays, [true; 4]);
        assert_eq!(over_budget, OverBudget::default());
    }

    #[test]
    fn smallest_blocks_stay() {
        let (stays, over_budget) = within_budget(&[30, 10, 20, 40], 60, |_| true);
        assert_eq!(stays, [true, true, true, false]);
        assert_eq!(
            over_budget,
            OverBudget {
                blocks: 1,
                points: 40
            }
        );

        // 10 + 20 + 25 fit, and neither of the larger two does
        assert_eq!(
            stays_all_fit(&[30, 10, 20, 40, 25], 59),
            [false, true, true, false, true]
        );
        assert_eq!(stays_all_fit(&[30, 10, 20, 40], 9), [false; 4]);
    }

    #[test]
    fn equal_blocks_stay_in_order() {
        assert_eq!(
            stays_all_fit(&[10, 10, 10, 10], 25),
            [true, true, false, false]
        );
    }

    #[test]
    fn blocks_too_large_to_link_use_no_budget() {
        // 50 is never linked: it stays in the list, and 10 + 20 + 30 use the whole budget
        assert_eq!(stays(&[50, 10, 20, 30], 60, 40), [true; 4]);
        assert_eq!(stays(&[50, 10, 20, 30], 59, 40), [true, true, true, false]);
    }

    #[test]
    fn budget_is_several_segments_with_a_main_graph_only() {
        let total_vector_count = 1000;
        let budget = block_budget(total_vector_count, true);
        let stays = stays_all_fit(&[total_vector_count; 100], budget);
        assert_eq!(
            stays.iter().filter(|&&stays| stays).count(),
            BLOCK_BUDGET_SEGMENTS,
        );

        let budget = block_budget(total_vector_count, false);
        assert_eq!(
            stays_all_fit(&[total_vector_count; 100], budget),
            [true; 100]
        );
    }

    #[test]
    fn blocks_exceed_the_budget_by_their_total() {
        assert!(!exceeds_budget([], 0));
        assert!(!exceeds_budget([30, 10, 20], 60));
        assert!(exceeds_budget([30, 10, 20], 59));
        assert!(exceeds_budget([1], 0));
        // The total does not overflow
        assert!(exceeds_budget([usize::MAX, usize::MAX], usize::MAX));
        assert!(!exceeds_budget([usize::MAX], usize::MAX));
    }

    /// A field with one value per point is within the budget: its blocks do not overlap. It
    /// takes more than `BLOCK_BUDGET_SEGMENTS` values per point to exceed it.
    #[test]
    fn main_graph_is_needed_above_the_budget_of_a_field() {
        let total_vector_count = 1000;
        let budget = block_budget(total_vector_count, true);
        let blocks_of_all_points = |blocks| std::iter::repeat_n(total_vector_count, blocks);
        assert!(!exceeds_budget(blocks_of_all_points(1), budget));
        assert!(!exceeds_budget(
            blocks_of_all_points(BLOCK_BUDGET_SEGMENTS),
            budget
        ));
        assert!(exceeds_budget(
            blocks_of_all_points(BLOCK_BUDGET_SEGMENTS + 1),
            budget
        ));
    }

    /// A remote build selects with a size limit that is not below the exact one, which the
    /// indexer applies afterwards. Both orders link the same blocks.
    #[test]
    fn looser_size_limit_selects_the_same_blocks() {
        let cardinalities = [35, 10, 45, 20, 30, 15, 40, 25];
        let (exact_limit, loose_limit) = (30, 40);
        for budget in 0..=250 {
            let exact = stays(&cardinalities, budget, exact_limit);
            let loose = stays(&cardinalities, budget, loose_limit);
            for (block, &cardinality) in cardinalities.iter().enumerate() {
                if cardinality <= exact_limit {
                    assert_eq!(exact[block], loose[block], "budget {budget}, block {block}");
                }
            }
        }
    }
}
