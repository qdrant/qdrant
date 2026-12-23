use edge::{
    CreateVectorName, EdgeConfig, EdgeShard, EdgeSparseVectorParams, UpdateOperation,
    VectorNameOperations, VectorStorageDatatype as Datatype,
};

const TURBO: [Datatype; 5] = [
    Datatype::Turbo1,
    Datatype::Turbo2,
    Datatype::Turbo4,
    Datatype::Turbo8,
    Datatype::Turbo16,
];

fn sparse_config(datatype: Datatype) -> EdgeConfig {
    let params = EdgeSparseVectorParams {
        datatype: Some(datatype),
        ..Default::default()
    };
    EdgeConfig::builder()
        .sparse_vector("sparse", params)
        .build()
}

#[test]
fn new_shard_rejects_turbo_sparse_datatype() {
    for datatype in TURBO {
        let dir = tempfile::tempdir().unwrap();
        let err = EdgeShard::new(dir.path(), sparse_config(datatype)).err();
        assert!(
            err.is_some_and(|e| e.to_string().contains("\"sparse\"")),
            "{datatype:?}"
        );
        assert!(!dir.path().join("edge_config.json").exists());

        // Load into an empty directory also creates a shard
        assert!(EdgeShard::load(dir.path(), Some(sparse_config(datatype))).is_err());
    }
    for datatype in [Datatype::Float32, Datatype::Float16, Datatype::Uint8] {
        let dir = tempfile::tempdir().unwrap();
        EdgeShard::new(dir.path(), sparse_config(datatype)).unwrap();
    }
}

#[test]
fn create_vector_name_rejects_turbo_sparse_datatype() {
    let dir = tempfile::tempdir().unwrap();
    let shard = EdgeShard::new(dir.path(), sparse_config(Datatype::Float32)).unwrap();

    for datatype in ["turbo1", "turbo2", "turbo4", "turbo8", "turbo16"] {
        let config = serde_json::json!({ "sparse": { "datatype": datatype } });
        let operation = UpdateOperation::VectorNameOperation(
            VectorNameOperations::CreateVectorName(CreateVectorName {
                vector_name: "added".to_string(),
                config: serde_json::from_value(config).unwrap(),
            }),
        );
        assert!(shard.update(operation).is_err(), "{datatype}");
        assert!(!shard.config().sparse_vectors.contains_key("added"));
    }
}
