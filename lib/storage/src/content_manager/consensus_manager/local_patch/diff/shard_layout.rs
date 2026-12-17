//! Shard layout invariants that shard routing relies on

use std::collections::HashSet;
use std::fmt;

use collection::collection_state::State;
use collection::config::ShardingMethod;
use collection::shards::shard::ShardId;
use itertools::Itertools as _;
use segment::types::ShardKey;

/// A violated shard layout invariant
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Problem {
    /// Shards with a shard key are removed from the default hash ring
    ShardKeyWithAutoSharding { shard_key: ShardKey },
    MappedShardMissing {
        shard_key: ShardKey,
        shard_id: ShardId,
    },
    /// Only one of the shard keys routes to the shard
    ShardWithSeveralKeys { shard_id: ShardId },
    /// Shards without a shard key are not routed to
    ShardWithoutKey { shard_id: ShardId },
    /// `ShardHolder::rebuild_rings` panics, if resharding shard key has no hash ring
    ReshardingWithoutRing { shard_key: Option<ShardKey> },
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Problem::ShardKeyWithAutoSharding { shard_key } => write!(
                f,
                "shard key mapping has shard key {shard_key}, but collection uses auto sharding",
            ),

            Problem::MappedShardMissing {
                shard_key,
                shard_id,
            } => write!(
                f,
                "shard key mapping references shard {shard_id} of shard key {shard_key}, \
                 which doesn't exist",
            ),

            Problem::ShardWithSeveralKeys { shard_id } => write!(
                f,
                "shard key mapping maps shard {shard_id} to more than one shard key",
            ),

            Problem::ShardWithoutKey { shard_id } => write!(
                f,
                "shard {shard_id} has no shard key, but collection uses custom sharding",
            ),

            Problem::ReshardingWithoutRing { shard_key } => match shard_key {
                Some(shard_key) => write!(
                    f,
                    "resharding is in progress for shard key {shard_key}, which has no hash ring",
                ),
                None => write!(
                    f,
                    "resharding is in progress for no shard key, which has no hash ring",
                ),
            },
        }
    }
}

/// Validate shard layout of a collection, and return all problems found
pub(super) fn validate(state: &State) -> Vec<Problem> {
    let State {
        config,
        shards,
        resharding,
        transfers: _,
        shards_key_mapping,
        payload_index_schema: _,
    } = state;

    let sharding_method = config.params.sharding_method.unwrap_or_default();

    let mut problems = Vec::new();

    for (shard_key, shard_ids) in shards_key_mapping.iter() {
        match sharding_method {
            ShardingMethod::Auto => problems.push(Problem::ShardKeyWithAutoSharding {
                shard_key: shard_key.clone(),
            }),
            ShardingMethod::Custom => (),
        }

        for &shard_id in shard_ids {
            if !shards.contains_key(&shard_id) {
                problems.push(Problem::MappedShardMissing {
                    shard_key: shard_key.clone(),
                    shard_id,
                });
            }
        }
    }

    for shard_id in shards_key_mapping.iter_shard_ids().duplicates() {
        problems.push(Problem::ShardWithSeveralKeys { shard_id });
    }

    match sharding_method {
        ShardingMethod::Auto => (),
        ShardingMethod::Custom => {
            let mapped_shards: HashSet<_> = shards_key_mapping.iter_shard_ids().collect();

            for &shard_id in shards.keys().filter(|id| !mapped_shards.contains(id)) {
                problems.push(Problem::ShardWithoutKey { shard_id });
            }
        }
    }

    if let Some(resharding) = resharding {
        let has_ring = match (sharding_method, &resharding.shard_key) {
            (ShardingMethod::Auto, None) => true,
            (ShardingMethod::Custom, Some(shard_key)) => shards_key_mapping
                .get(shard_key)
                .is_some_and(|shard_ids| shard_ids.iter().any(|id| shards.contains_key(id))),
            (ShardingMethod::Auto, Some(_)) | (ShardingMethod::Custom, None) => false,
        };

        if !has_ring {
            problems.push(Problem::ReshardingWithoutRing {
                shard_key: resharding.shard_key.clone(),
            });
        }
    }

    problems
}
