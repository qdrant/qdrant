use std::collections::HashMap;
use std::num::NonZeroU32;

use collection::collection_state::ShardInfo;
use collection::config::CollectionConfigInternal;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use common::ambient;
use tempfile::Builder;

use crate::common::{load_local_collection, simple_collection_fixture};

/// Applying a Raft snapshot that adds a shard must never leave a shard listed in
/// `config.json` without a folder, or the next startup panics with "No shard found".
///
/// A failed shard directory creation stands in for a crash in the middle of `apply_state`.
#[tokio::test(flavor = "multi_thread")]
async fn raft_snapshot_adding_shard_never_leaves_registered_shard_without_folder() {
    let _scope = ambient::async_test_guard();

    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let path = dir.path();

    let collection = simple_collection_fixture(path, 1).await;

    // Raft snapshot from a cluster that scaled up to 2 shards while this peer lagged behind
    let mut state = collection.state().await;
    state.config.params.shard_number = NonZeroU32::new(2).unwrap();
    state.shards.insert(
        1,
        ShardInfo {
            replicas: HashMap::from([(0, ReplicaState::Active)]),
        },
    );

    // Fault injection: make `create_shard_dir` for shard 1 fail
    let new_shard_path = path.join("1");
    fs_err::write(&new_shard_path, b"").unwrap();

    let result = collection.apply_state(state, 0, |_| {}).await;
    assert!(
        result.is_err(),
        "fault injection did not trigger, apply_state succeeded",
    );

    // "Crash": stop the collection and remove the injected file, so the disk looks like
    // the process died after persisting the config but before creating the shard folder
    collection.stop_gracefully().await;
    fs_err::remove_file(&new_shard_path).unwrap();

    // Invariant: every shard listed in the persisted config has a folder
    let persisted = CollectionConfigInternal::load(path).unwrap();
    for shard_id in 0..persisted.params.shard_number.get() {
        assert!(
            path.join(shard_id.to_string()).is_dir(),
            "config.json lists shard_number={} but shard {shard_id} has no folder; \
             the next startup panics with \"No shard found: {shard_id}\"",
            persisted.params.shard_number,
        );
    }

    // Restart must succeed
    let collection = load_local_collection("test".to_string(), path, &path.join("snapshots")).await;
    collection.stop_gracefully().await;
}
