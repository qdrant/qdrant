// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use api::grpc::internal_api_key::InternalApiKey;
use collection::config::ShardingMethod;
use collection::operations::vector_params_builder::VectorParamsBuilder;
use collection::operations::verification::new_unchecked_verification_pass;
use collection::optimizers_builder::OptimizersConfig;
use collection::shards::channel_service::ChannelService;
use common::budget::ResourceBudget;
use common::load_concurrency::LoadConcurrencyConfig;
use common::mmap;
use segment::types::Distance;
use storage::content_manager::CollectionContainer;
use storage::content_manager::alias_mapping::AliasPersistence;
use storage::content_manager::collection_meta_ops::{
    AliasOperations, ChangeAliasesOperation, CollectionMetaOperations, CreateAlias,
    CreateCollection, CreateCollectionOperation, DeleteAlias, RenameAlias,
};
use storage::content_manager::consensus::operation_sender::OperationSender;
use storage::content_manager::consensus_ops::ConsensusOperations;
use storage::content_manager::consensus_state_machine::Action;
use storage::content_manager::errors::StorageError;
use storage::content_manager::toc::{ALIASES_PATH, TableOfContent};
use storage::dispatcher::Dispatcher;
use storage::rbac::{Access, AccessRequirements, Auth};
use storage::types::{LimitsConfig, PerformanceConfig, StorageConfig};
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;

pub(super) const FULL_ACCESS: Auth = Auth::new_internal(Access::full("For test"));

#[test]
fn test_alias_operation() {
    let (_storage_dir, handle, dispatcher) = new_dispatcher();

    create_collection(&handle, &dispatcher, "test");

    change_aliases(
        &handle,
        &dispatcher,
        vec![
            CreateAlias {
                collection_name: "test".to_string(),
                alias_name: "test_alias".to_string(),
            }
            .into(),
        ],
    )
    .unwrap();

    change_aliases(
        &handle,
        &dispatcher,
        vec![
            CreateAlias {
                collection_name: "test".to_string(),
                alias_name: "test_alias2".to_string(),
            }
            .into(),
            DeleteAlias {
                alias_name: "test_alias".to_string(),
            }
            .into(),
            RenameAlias {
                old_alias_name: "test_alias2".to_string(),
                new_alias_name: "test_alias3".to_string(),
            }
            .into(),
        ],
    )
    .unwrap();

    // Nothing to verify here.
    let pass = new_unchecked_verification_pass();

    let _ = handle
        .block_on(
            dispatcher.toc(&FULL_ACCESS, &pass).get_collection(
                &FULL_ACCESS
                    .check_collection_access("test_alias3", AccessRequirements::new(), "test")
                    .unwrap(),
            ),
        )
        .unwrap();
}

#[test]
fn change_aliases_reject_mid_list() {
    let (storage_dir, handle, dispatcher) = new_dispatcher();

    create_collection(&handle, &dispatcher, "test");

    change_aliases(
        &handle,
        &dispatcher,
        vec![
            CreateAlias {
                collection_name: "test".to_string(),
                alias_name: "test_alias".to_string(),
            }
            .into(),
        ],
    )
    .unwrap();

    // Second action renames an alias that does not exist, so the operation is rejected
    let error = change_aliases(
        &handle,
        &dispatcher,
        vec![
            CreateAlias {
                collection_name: "test".to_string(),
                alias_name: "new_alias".to_string(),
            }
            .into(),
            RenameAlias {
                old_alias_name: "missing_alias".to_string(),
                new_alias_name: "renamed_alias".to_string(),
            }
            .into(),
        ],
    )
    .unwrap_err();

    assert!(
        matches!(error, StorageError::NotFound { .. }),
        "renaming a missing alias should be rejected as not found, got {error:?}"
    );

    // Rejected operation must not save the alias its first action creates
    let aliases = AliasPersistence::open(&storage_dir.path().join(ALIASES_PATH)).unwrap();

    assert_eq!(aliases.get("test_alias").as_deref(), Some("test"));
    assert_eq!(aliases.get("new_alias"), None);
}

#[test]
fn update_aliases_action_persists_mapping() {
    let (storage_dir, handle, dispatcher) = new_dispatcher();
    create_collection(&handle, &dispatcher, "test");

    let action = Action::UpdateAliases {
        set: BTreeMap::from([("new_alias".to_string(), "test".to_string())]),
        remove: BTreeSet::new(),
    };
    let pass = new_unchecked_verification_pass();
    let toc = dispatcher.toc(&FULL_ACCESS, &pass);

    toc.apply_action(action.clone()).unwrap();
    toc.apply_action(action).unwrap();

    let aliases = AliasPersistence::open(&storage_dir.path().join(ALIASES_PATH)).unwrap();
    assert_eq!(aliases.get("new_alias").as_deref(), Some("test"));

    let action = Action::UpdateAliases {
        set: BTreeMap::new(),
        remove: BTreeSet::from(["new_alias".to_string()]),
    };
    toc.apply_action(action).unwrap();

    let aliases = AliasPersistence::open(&storage_dir.path().join(ALIASES_PATH)).unwrap();
    assert_eq!(aliases.get("new_alias"), None);
}

pub(super) fn new_dispatcher() -> (TempDir, Handle, Dispatcher) {
    let (storage_dir, handle, dispatcher, _proposals) = new_dispatcher_with_proposals();
    (storage_dir, handle, dispatcher)
}

pub(super) fn new_dispatcher_with_proposals() -> (
    TempDir,
    Handle,
    Dispatcher,
    std::sync::mpsc::Receiver<ConsensusOperations>,
) {
    let storage_dir = Builder::new().prefix("storage").tempdir().unwrap();
    open_dispatcher(storage_dir)
}

pub(super) fn open_dispatcher(
    storage_dir: TempDir,
) -> (
    TempDir,
    Handle,
    Dispatcher,
    std::sync::mpsc::Receiver<ConsensusOperations>,
) {
    let config = StorageConfig {
        storage_path: storage_dir.path().to_path_buf(),
        snapshots_path: storage_dir.path().join("snapshots"),
        snapshots_config: Default::default(),
        temp_path: None,
        on_disk_payload: false,
        payload: None,
        optimizers: OptimizersConfig {
            deleted_threshold: 0.5,
            vacuum_min_vector_number: 100,
            default_segment_number: 2,
            max_segment_size: None,
            #[expect(deprecated)]
            memmap_threshold: Some(100),
            indexing_threshold: Some(100),
            flush_interval_sec: 2,
            max_optimization_threads: Some(2),
            prevent_unoptimized: None,
        },
        optimizers_overwrite: None,
        wal: Default::default(),
        performance: PerformanceConfig {
            max_search_threads: 1,
            max_optimization_runtime_threads: 1,
            optimizer_cpu_budget: 0,
            optimizer_io_budget: 0,
            update_rate_limit: None,
            search_timeout_sec: None,
            incoming_shard_transfers_limit: Some(1),
            outgoing_shard_transfers_limit: Some(1),
            async_scorer: None,
            io_uring: None,
            load_concurrency: LoadConcurrencyConfig::default(),
            temp_segment_absorb_max_points: None,
        },
        hnsw_index: Default::default(),
        hnsw_global_config: Default::default(),
        mmap_advice: mmap::Advice::Random,
        low_memory_mode: Default::default(),
        node_type: Default::default(),
        update_queue_size: Default::default(),
        handle_collection_load_errors: false,
        recovery_mode: None,
        update_concurrency: Some(NonZeroUsize::new(2).unwrap()),
        // update_concurrency: None,
        shard_transfer_method: None,
        collection: None,
        max_collections: None,
        limits: LimitsConfig {
            max_shard_number: None,
            max_named_vectors: None,
        },
        quotas: Default::default(),
    };

    let (propose_sender, propose_receiver) = std::sync::mpsc::channel();
    let propose_operation_sender = OperationSender::new(propose_sender);

    let toc = Arc::new(
        TableOfContent::new(
            &config,
            ResourceBudget::default(),
            ChannelService::new(6333, false, InternalApiKey::none()),
            0,
            Some(propose_operation_sender),
        )
        .unwrap(),
    );
    let handle = toc.general_runtime_handle().clone();

    (storage_dir, handle, Dispatcher::new(toc), propose_receiver)
}

pub(super) fn create_collection(handle: &Handle, dispatcher: &Dispatcher, collection_name: &str) {
    create_collection_with_sharding(handle, dispatcher, collection_name, None);
}

pub(super) fn create_custom_collection(
    handle: &Handle,
    dispatcher: &Dispatcher,
    collection_name: &str,
) {
    create_collection_with_sharding(
        handle,
        dispatcher,
        collection_name,
        Some(ShardingMethod::Custom),
    );
}

fn create_collection_with_sharding(
    handle: &Handle,
    dispatcher: &Dispatcher,
    collection_name: &str,
    sharding_method: Option<ShardingMethod>,
) {
    handle
        .block_on(
            dispatcher.submit_collection_meta_op(
                CollectionMetaOperations::CreateCollection(
                    CreateCollectionOperation::new(
                        collection_name.to_string(),
                        CreateCollection {
                            vectors: VectorParamsBuilder::new(10, Distance::Cosine)
                                .build()
                                .into(),
                            sparse_vectors: None,
                            hnsw_config: None,
                            wal_config: None,
                            optimizers_config: None,
                            shard_number: if sharding_method.is_some() {
                                None
                            } else {
                                Some(1)
                            },
                            on_disk_payload: None,
                            payload: None,
                            id_tracker: None,
                            rescoring_strategy: None,
                            replication_factor: None,
                            write_consistency_factor: None,
                            quantization_config: None,
                            sharding_method,
                            strict_mode_config: None,
                            uuid: None,
                            metadata: None,
                            created_at: None,
                        },
                    )
                    .unwrap(),
                ),
                FULL_ACCESS,
                None,
            ),
        )
        .unwrap();
}

fn change_aliases(
    handle: &Handle,
    dispatcher: &Dispatcher,
    actions: Vec<AliasOperations>,
) -> Result<bool, StorageError> {
    handle.block_on(dispatcher.submit_collection_meta_op(
        CollectionMetaOperations::ChangeAliases(ChangeAliasesOperation { actions }),
        FULL_ACCESS,
        None,
    ))
}
