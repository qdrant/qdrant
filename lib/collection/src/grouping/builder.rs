use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::Future;
use itertools::Itertools;
use segment::types::PointIdType;
use shard::retrieve::record_internal::RecordInternal;

use super::group_by::{GroupRequest, group_by};
use crate::collection::Collection;
use crate::lookup::lookup_ids;
use crate::lookup::types::PseudoId;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::{CollectionError, CollectionResult, PointGroup};

/// Builds on top of the group_by function to add lookup and possibly other features
pub struct GroupBy<'a, F, Fut>
where
    F: Fn(String) -> Fut + Clone,
    Fut: Future<Output = Option<Arc<Collection>>>,
{
    group_by: GroupRequest,
    collection: &'a Collection,
    /// `Fn` to get a collection having its name. Obligatory for recommend and lookup
    collection_by_name: F,
    read_consistency: Option<ReadConsistency>,
    routing_token: Option<RoutingToken>,
    shard_selection: ShardSelectorInternal,
    timeout: Option<Duration>,
}

impl<'a, F, Fut> GroupBy<'a, F, Fut>
where
    F: Fn(String) -> Fut + Clone,
    Fut: Future<Output = Option<Arc<Collection>>>,
{
    /// Creates a basic GroupBy builder
    pub fn new(group_by: GroupRequest, collection: &'a Collection, collection_by_name: F) -> Self {
        Self {
            group_by,
            collection,
            collection_by_name,
            read_consistency: None,
            routing_token: None,
            shard_selection: ShardSelectorInternal::All,
            timeout: None,
        }
    }

    pub fn set_read_consistency(mut self, read_consistency: Option<ReadConsistency>) -> Self {
        self.read_consistency = read_consistency;
        self
    }

    pub fn set_routing_token(mut self, routing_token: Option<RoutingToken>) -> Self {
        self.routing_token = routing_token;
        self
    }

    pub fn set_shard_selection(mut self, shard_selection: ShardSelectorInternal) -> Self {
        self.shard_selection = shard_selection;
        self
    }

    pub fn set_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Runs the group by operation, optionally with a timeout.
    pub async fn execute(self) -> CollectionResult<Vec<PointGroup>> {
        if let Some(timeout) = self.timeout {
            tokio::time::timeout(timeout, self.run())
                .await
                .map_err(|_| {
                    log::debug!("GroupBy timeout reached: {timeout:?}");
                    CollectionError::timeout(timeout, "GroupBy")
                })?
        } else {
            self.run().await
        }
    }

    /// Does the actual grouping
    async fn run(self) -> CollectionResult<Vec<PointGroup>> {
        let start = std::time::Instant::now();
        let with_lookup = self.group_by.with_lookup.clone();

        let core_group_by = self
            .group_by
            .into_query_group_request(
                self.collection,
                self.collection_by_name.clone(),
                self.read_consistency,
                self.routing_token,
                self.shard_selection.clone(),
                self.timeout,
            )
            .await?;

        let mut groups = group_by(
            core_group_by,
            self.collection,
            self.read_consistency,
            self.routing_token,
            self.shard_selection.clone(),
            self.timeout,
        )
        .await?;

        if let Some(lookup) = with_lookup {
            // update timeout
            let timeout = self
                .timeout
                .map(|timeout| timeout.saturating_sub(start.elapsed()));
            let lookups = {
                let pseudo_ids = groups
                    .iter()
                    .map(|group| group.id.clone())
                    .map_into()
                    .collect();

                lookup_ids(
                    lookup,
                    pseudo_ids,
                    self.collection_by_name,
                    self.read_consistency,
                    self.routing_token,
                    &self.shard_selection,
                    timeout,
                )
                .await?
            };

            // Parse the group key the same way `lookup_ids` did. UUID case,
            // hyphens, and `urn:uuid:` then match the stored point id.
            attach_lookups(&mut groups, lookups);
        }

        Ok(groups)
    }
}

/// Attach looked-up points to groups, matching each group key by its parsed point id.
fn attach_lookups(groups: &mut [PointGroup], lookups: HashMap<PointIdType, RecordInternal>) {
    for group in groups {
        group.lookup = PointIdType::try_from(PseudoId::from(group.id.clone()))
            .ok()
            .and_then(|id| lookups.get(&id).cloned())
            .map(api::rest::Record::from);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use segment::data_types::groups::GroupId;
    use segment::types::PointIdType;
    use shard::retrieve::record_internal::RecordInternal;

    use super::attach_lookups;
    use crate::lookup::types::PseudoId;
    use crate::operations::types::PointGroup;

    fn lookup_for_key(
        lookups: &HashMap<PointIdType, RecordInternal>,
        group_key: &str,
    ) -> Option<api::rest::Record> {
        let mut groups = vec![PointGroup {
            hits: vec![],
            id: GroupId::from(group_key),
            lookup: None,
        }];
        attach_lookups(&mut groups, lookups.clone());
        groups.pop().unwrap().lookup
    }

    #[test]
    fn uppercase_uuid_group_key_finds_same_point_as_lowercase() {
        let lowercase = "550e8400-e29b-41d4-a716-446655440000";
        let uppercase = "550E8400-E29B-41D4-A716-446655440000";
        let point_id = PointIdType::try_from(PseudoId::from(lowercase)).unwrap();

        // The string form of a stored UUID is lowercase, which is why a raw
        // group-key lookup misses an uppercase key.
        assert_ne!(PseudoId::from(uppercase), PseudoId::from(point_id));

        let lookups = HashMap::from([(point_id, RecordInternal::new_empty(point_id))]);

        let from_upper = lookup_for_key(&lookups, uppercase)
            .expect("uppercase UUID group key should find the point");
        let from_lower = lookup_for_key(&lookups, lowercase)
            .expect("lowercase UUID group key should find the point");

        assert_eq!(from_upper.id, from_lower.id);
        assert_eq!(from_upper.id, point_id);
    }
    #[test]
    fn equivalent_uuid_group_keys_all_receive_lookup() {
        let lowercase = "550e8400-e29b-41d4-a716-446655440000";
        let point_id = PointIdType::try_from(PseudoId::from(lowercase)).unwrap();
        let keys = [
            "550E8400-E29B-41D4-A716-446655440000",
            lowercase,
            "550e8400e29b41d4a716446655440000",
            "urn:uuid:550e8400-e29b-41d4-a716-446655440000",
            "not-a-point-id",
        ];
        let mut groups: Vec<_> = keys
            .iter()
            .map(|key| PointGroup {
                hits: vec![],
                id: GroupId::from(*key),
                lookup: None,
            })
            .collect();
        attach_lookups(
            &mut groups,
            HashMap::from([(point_id, RecordInternal::new_empty(point_id))]),
        );
        for group in &groups[..4] {
            assert_eq!(
                group.lookup.as_ref().expect("lookup should be present").id,
                point_id
            );
        }
        assert!(groups[4].lookup.is_none());
    }
}
