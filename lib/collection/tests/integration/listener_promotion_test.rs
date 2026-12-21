use std::sync::Arc;

use collection::shards::replica_set::ChangePeerState;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use parking_lot::Mutex;
use tempfile::Builder;

use crate::common::simple_collection_fixture;

fn recording_callback(calls: &Arc<Mutex<Vec<(u64, u32)>>>) -> ChangePeerState {
    let calls = calls.clone();
    Arc::new(move |peer_id, shard_id| calls.lock().push((peer_id, shard_id)))
}

#[tokio::test]
async fn listener_with_active_peer_is_recovered_not_promoted() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(dir.path(), 1).await;
    collection
        .shards_holder()
        .read()
        .await
        .get_shard(0)
        .unwrap()
        .add_remote(1, ReplicaState::Active)
        .await
        .unwrap();
    collection
        .set_shard_replica_state(0, 0, ReplicaState::Listener, None)
        .await
        .unwrap();

    let to_active = Arc::new(Mutex::new(Vec::new()));
    let to_dead = Arc::new(Mutex::new(Vec::new()));

    collection
        .sync_local_state(
            Arc::new(|_transfer, _collection, _reason| {}),
            Arc::new(|_transfer, _collection| {}),
            Arc::new(|_peer_id, _shard_id| {}),
            Arc::new(|_peer_id, _shard_id| {}),
            recording_callback(&to_active),
            recording_callback(&to_dead),
        )
        .await
        .unwrap();

    // The listener may diverge from the active replica, so it must go through recovery
    assert!(to_active.lock().is_empty());
    assert_eq!(*to_dead.lock(), vec![(0, 0)]);
}
