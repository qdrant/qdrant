use std::sync::Arc;

use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use segment::data_types::vectors::VectorStructInternal;
use segment::payload_json;
use segment::types::{
    Condition, FieldCondition, Filter, HasIdCondition, Match, PointIdType, Slice, SliceCondition,
    StrictModeConfig, ValueVariants,
};
use shard::operations::CollectionUpdateOperations;
use shard::operations::payload_ops::{DeletePayloadOp, PayloadOps, SetPayloadOp};
use shard::operations::point_ops::{
    ConditionalInsertOperationInternal, PointInsertOperationsInternal, PointOperations,
    PointStructPersisted,
};
use shard::operations::vector_ops::VectorOperations;
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;

use super::FilterUpdateLimitCheck;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::SharedCollectionConfig;
use crate::operations::OperationWithClockTag;
use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::local_shard::LocalShard;
use crate::shards::local_shard::shard_ops::await_update_result;
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::tests::fixtures::create_collection_config;

const POINTS: u64 = 20;
const LIMIT: usize = 5;

/// Shard with [`POINTS`] red points.
async fn fixture(enabled: bool, limit: Option<usize>) -> (LocalShard, TempDir) {
    let dir = Builder::new().prefix("filter_update").tempdir().unwrap();
    let shard_dir = dir.path().join("shard");
    fs_err::create_dir(&shard_dir).unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload-schema.json")).unwrap());

    let mut config = create_collection_config();
    config.strict_mode_config = Some(StrictModeConfig {
        enabled: Some(enabled),
        max_filter_update_points: limit,
        ..Default::default()
    });

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        &shard_dir,
        SharedCollectionConfig::new(config.clone()),
        Arc::new(Default::default()),
        schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .measured(AmbientContext::new())
    .await
    .unwrap();

    let upsert =
        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(points()));
    update(&shard, upsert, FilterUpdateLimitCheck::Enforce)
        .await
        .unwrap();
    (shard, dir)
}

fn points() -> PointInsertOperationsInternal {
    PointInsertOperationsInternal::PointsList(
        ids()
            .into_iter()
            .map(|id| PointStructPersisted {
                id,
                vector: VectorStructInternal::from(vec![1.0, 0.0, 0.5, 0.25]).into(),
                payload: Some(payload_json! {"color": "red"}),
            })
            .collect(),
    )
}

fn ids() -> Vec<PointIdType> {
    (0..POINTS).map(PointIdType::from).collect()
}

fn red() -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "color".parse().unwrap(),
        Match::new_value(ValueVariants::String("red".into())),
    )))
}

fn red_slice(total: u32, index: u32) -> Filter {
    let total = total.try_into().unwrap();
    red().merge(&Filter::new_must(Condition::Slice(SliceCondition {
        slice: Slice { total, index },
    })))
}

fn delete(filter: Filter) -> CollectionUpdateOperations {
    CollectionUpdateOperations::PointOperation(PointOperations::DeletePointsByFilter(filter))
}

fn set_payload(points: Option<Vec<PointIdType>>, filter: Option<Filter>) -> SetPayloadOp {
    SetPayloadOp {
        payload: payload_json! {"color": "red"},
        points,
        filter,
        key: None,
    }
}

async fn update(
    shard: &LocalShard,
    operation: CollectionUpdateOperations,
    check: FilterUpdateLimitCheck,
) -> CollectionResult<()> {
    async {
        let outcome = shard
            .submit_update(operation.into(), WaitUntil::Visible, check)
            .await?;
        await_update_result(outcome, None).await.map(|_| ())
    }
    .measured(AmbientContext::new())
    .await
}

/// Last WAL record with its index. Unlike the number of records, it is not affected by flushes, which
/// truncate the start of the WAL in the background.
async fn last_wal_operation(shard: &LocalShard) -> (u64, OperationWithClockTag) {
    let mut operations = shard.read_all_wal_operations().await;
    operations.pop().expect("WAL is not empty")
}

#[track_caller]
fn assert_refused(result: CollectionResult<()>, points: usize, total: u32) {
    let err = result.expect_err("update must be refused");
    assert!(err.is_filter_update_limit_exceeded(), "{err}");
    let message = err.to_string();
    assert!(
        message.contains(&format!("({points} > {LIMIT})")),
        "{message}"
    );
    assert!(
        message.contains(&format!("\"total\": {total},")),
        "{message}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn all_updates_by_filter_are_refused_before_wal() {
    let (shard, _dir) = fixture(true, Some(LIMIT)).await;
    let last_index = last_wal_operation(&shard).await.0;

    let payload = CollectionUpdateOperations::PayloadOperation;
    let operations = [
        delete(red()),
        payload(PayloadOps::SetPayload(set_payload(None, Some(red())))),
        payload(PayloadOps::OverwritePayload(set_payload(None, Some(red())))),
        payload(PayloadOps::ClearPayloadByFilter(red())),
        payload(PayloadOps::DeletePayload(DeletePayloadOp {
            keys: vec!["color".parse().unwrap()],
            points: None,
            filter: Some(red()),
        })),
        CollectionUpdateOperations::VectorOperation(VectorOperations::DeleteVectorsByFilter(
            red(),
            vec!["".into()],
        )),
    ];
    for operation in operations {
        let result = update(&shard, operation, FilterUpdateLimitCheck::Enforce).await;
        assert_refused(result, POINTS as usize, 8);
    }

    assert_eq!(last_wal_operation(&shard).await.0, last_index);
    shard.stop_gracefully().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn updates_within_limit_or_by_id_are_allowed() {
    let (shard, _dir) = fixture(true, Some(LIMIT)).await;
    let enforce = FilterUpdateLimitCheck::Enforce;

    // Ids take precedence over the filter
    let by_id = PayloadOps::SetPayload(set_payload(Some(ids()), Some(red())));
    let by_id = CollectionUpdateOperations::PayloadOperation(by_id);
    update(&shard, by_id, enforce).await.unwrap();

    // Resolves a filter too, but the points are given
    let conditional = CollectionUpdateOperations::PointOperation(
        PointOperations::UpsertPointsConditional(ConditionalInsertOperationInternal {
            points_op: points(),
            condition: red(),
            update_mode: None,
        }),
    );
    update(&shard, conditional, enforce).await.unwrap();

    // Exactly the limit
    let first = ids()
        .into_iter()
        .take(LIMIT)
        .collect::<ahash::AHashSet<_>>();
    let first = red().merge(&Filter::new_must(Condition::HasId(HasIdCondition::from(
        first,
    ))));
    update(&shard, delete(first), enforce).await.unwrap();

    let left = POINTS as usize - LIMIT;
    assert_refused(update(&shard, delete(red()), enforce).await, left, 6);

    let by_id = PointOperations::DeletePoints { ids: ids() };
    let by_id = CollectionUpdateOperations::PointOperation(by_id);
    update(&shard, by_id, enforce).await.unwrap();
    shard.stop_gracefully().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn suggested_slices_complete_the_update() {
    let (shard, _dir) = fixture(true, Some(LIMIT)).await;
    let enforce = FilterUpdateLimitCheck::Enforce;

    // A slice that is too large is split further
    let half = Slice {
        total: 2.try_into().unwrap(),
        index: 0,
    };
    let points = ids().into_iter().filter(|id| half.check(*id)).count();
    let total = 2 * (points * 2).div_ceil(LIMIT) as u32;
    let result = update(&shard, delete(red_slice(2, 0)), enforce).await;
    assert_refused(result, points, total);

    assert_refused(
        update(&shard, delete(red()), enforce).await,
        POINTS as usize,
        8,
    );
    for index in 0..8 {
        update(&shard, delete(red_slice(8, index)), enforce)
            .await
            .unwrap();
    }
    // Nothing is left, so the filter is within any limit
    let last_index = last_wal_operation(&shard).await.0;
    update(&shard, delete(red()), enforce).await.unwrap();
    let (index, last) = last_wal_operation(&shard).await;
    assert_eq!(index, last_index + 1);
    assert_eq!(last.operation.point_ids(), Some(vec![]));
    shard.stop_gracefully().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limit_is_not_enforced() {
    for (enabled, limit, check) in [
        (true, Some(LIMIT), FilterUpdateLimitCheck::Skip),
        (true, None, FilterUpdateLimitCheck::Enforce),
        (false, Some(LIMIT), FilterUpdateLimitCheck::Enforce),
    ] {
        let (shard, _dir) = fixture(enabled, limit).await;
        update(&shard, delete(red()), check).await.unwrap();
        shard.stop_gracefully().await;
    }
}

#[test]
fn only_active_replicas_enforce() {
    let check = FilterUpdateLimitCheck::for_replica_state;
    assert_eq!(check(ReplicaState::Active), FilterUpdateLimitCheck::Enforce);
    for state in [
        ReplicaState::Partial,
        ReplicaState::Recovery,
        ReplicaState::Listener,
        ReplicaState::Resharding,
    ] {
        assert_eq!(check(state), FilterUpdateLimitCheck::Skip);
    }
}

#[test]
fn refusal_through_forward_proxy_is_recognized() {
    let err = CollectionError::FilterUpdateLimitExceeded {
        description: String::new(),
    };
    assert!(CollectionError::forward_proxy_error(1, err).is_filter_update_limit_exceeded());
    assert!(!CollectionError::strict_mode("", "").is_filter_update_limit_exceeded());
}
