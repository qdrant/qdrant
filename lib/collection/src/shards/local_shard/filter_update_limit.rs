//! Strict mode limit on the number of points an update by filter may affect in one shard
//! (`max_filter_update_points`).
//!
//! The filter is resolved into a list of point ids that is written as a single WAL record and
//! applied at once. A large list is a large WAL record, and a burst of points moved into
//! appendable segments.
//!
//! Every replica checks the limit on the points it resolved, before it writes to the WAL. A
//! refused update is not applied by this replica at all, but other shards may have applied their
//! part of it. The same is possible for replicas of one shard if they are out of sync right at the
//! limit. In both cases the user gets the error, and completes the update by splitting it.
//!
//! Replicas that are not active don't check the limit. They receive the update after an active
//! replica accepted it, see `ShardReplicaSet::update_impl`.

#[cfg(test)]
mod tests;

use std::num::NonZeroU32;

use common::ambient::hw;
use segment::types::{Condition, Filter, StrictModeConfig};

use crate::operations::CollectionUpdateOperations;
use crate::operations::operation_effect::{EstimateOperationEffectArea, OperationEffectArea};
use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::local_shard::LocalShard;
use crate::shards::replica_set::replica_set_state::ReplicaState;

/// Whether a replica checks `max_filter_update_points`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterUpdateLimitCheck {
    Enforce,
    Skip,
}

impl FilterUpdateLimitCheck {
    /// Only active replicas check the limit, same as for the write rate limit. Others may not have
    /// all points yet, they must follow what active replicas decide.
    pub fn for_replica_state(state: ReplicaState) -> Self {
        if state.is_write_rate_limitable() {
            Self::Enforce
        } else {
            Self::Skip
        }
    }

    /// For updates that go through a proxy shard, which doesn't know the state of the replica.
    /// Updates of resharding replicas are unmeasured, others are not wrapped into a proxy unless
    /// they are active.
    pub fn for_current_scope() -> Self {
        if hw::is_measured() {
            Self::Enforce
        } else {
            Self::Skip
        }
    }
}

/// Limit for one update by filter.
pub(in crate::shards) struct FilterUpdateLimit {
    max_points: usize,
    /// Total of the `slice` condition the filter already has, 1 if it has none.
    current_slices: u32,
}

impl LocalShard {
    /// See [`FilterUpdateLimit::new`].
    pub(super) async fn filter_update_limit(
        &self,
        operation: &CollectionUpdateOperations,
    ) -> Option<FilterUpdateLimit> {
        let config = self.collection_config.read().await;
        FilterUpdateLimit::new(config.strict_mode_config.as_ref(), operation)
    }
}

impl FilterUpdateLimit {
    /// Limit for the given operation. `None` if there is no limit, or if the operation doesn't
    /// select points by filter. Conditional updates of given points are bounded by the request.
    pub(in crate::shards) fn new(
        strict_mode_config: Option<&StrictModeConfig>,
        operation: &CollectionUpdateOperations,
    ) -> Option<Self> {
        let max_points = strict_mode_config
            .filter(|config| config.enabled == Some(true))
            .and_then(|config| config.max_filter_update_points)?;

        match operation.estimate_effect_area() {
            OperationEffectArea::Filter(filter) => Some(Self {
                max_points,
                current_slices: current_slices(filter),
            }),
            OperationEffectArea::Points(_) | OperationEffectArea::Empty => None,
        }
    }

    /// Check the operation after its filter was resolved into point ids.
    pub(super) fn check(&self, resolved: &CollectionUpdateOperations) -> CollectionResult<()> {
        let Self {
            max_points,
            current_slices: _,
        } = self;

        let points = match resolved.estimate_effect_area() {
            OperationEffectArea::Points(points) => points.len(),
            OperationEffectArea::Empty => 0,
            OperationEffectArea::Filter(_) => {
                debug_assert!(false, "filter must be resolved before checking the limit");
                return Ok(());
            }
        };

        if points <= *max_points {
            return Ok(());
        }

        let total = self.suggested_slices(points);
        let last_index = total - 1;
        Err(CollectionError::FilterUpdateLimitExceeded {
            description: format!(
                "Update by filter affects too many points in one shard \
                 ({points} > {max_points}). \
                 Help: Split it into smaller updates with a `slice` condition in the `must` of the \
                 filter: send the request once for each `index` from 0 to {last_index} with \
                 {{\"slice\": {{\"total\": {total}, \"index\": <index>}}}}. \
                 If a slice is still refused, start again with a larger `total`. \
                 Parts of this update may already be applied, sending all slices completes it.",
            ),
        })
    }

    /// Number of slices to split the update into, so that each of them is within the limit.
    ///
    /// Slices are filled to half of the limit on average, because points are not spread perfectly
    /// evenly over slices and shards.
    fn suggested_slices(&self, points: usize) -> u32 {
        let Self {
            max_points,
            current_slices,
        } = self;

        let slices = points.saturating_mul(2).div_ceil((*max_points).max(1));

        // If the filter already selects a slice, it must be split further. Slices with different
        // totals are not independent, so this replaces the `slice` condition with a larger total.
        u32::try_from(slices)
            .unwrap_or(u32::MAX)
            .saturating_mul(*current_slices)
            .max(1)
    }
}

fn current_slices(filter: &Filter) -> u32 {
    filter
        .must
        .iter()
        .flatten()
        .filter_map(|condition| match condition {
            Condition::Slice(condition) => Some(condition.slice.total),
            Condition::Field(_)
            | Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Nested(_)
            | Condition::Filter(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => None,
        })
        .max()
        .map_or(1, NonZeroU32::get)
}
