//! The collection-level `datatype` of a sparse vector picks the stored format of
//! every segment the collection creates, and can't change after creation.

use std::collections::BTreeMap;

use segment::data_types::modifier::Modifier;
use segment::data_types::vector_name_config::{
    SparseVectorConfig, SparseVectorNameConfig, VectorNameConfig,
};
use segment::index::sparse_index::sparse_index_config::SparseIndexType;
use segment::types::{HnswConfig, VectorStorageDatatype};
use validator::Validate;

use crate::collection::vector_name_schema::add_vector_to_config;
use crate::config::CollectionParams;
use crate::operations::types::{Datatype, SparseVectorParams, SparseVectorsConfig};
use crate::optimizers_builder::build_segment_optimizer_config;

const FIRST: &str = "first";
const SECOND: &str = "second";

fn sparse(datatype: Option<Datatype>, modifier: Option<Modifier>) -> SparseVectorParams {
    SparseVectorParams {
        index: None,
        modifier,
        datatype,
    }
}

fn collection(first: Option<Datatype>, second: Option<Datatype>) -> CollectionParams {
    CollectionParams {
        sparse_vectors: Some(BTreeMap::from([
            (FIRST.to_owned(), sparse(first, None)),
            (SECOND.to_owned(), sparse(second, None)),
        ])),
        ..CollectionParams::empty()
    }
}

fn update(
    entries: impl IntoIterator<Item = (&'static str, SparseVectorParams)>,
) -> SparseVectorsConfig {
    SparseVectorsConfig(
        entries
            .into_iter()
            .map(|(name, params)| (name.to_owned(), params))
            .collect(),
    )
}

#[test]
fn only_float32_and_float16_are_valid() {
    for datatype in [Datatype::Float32, Datatype::Float16] {
        assert!(
            sparse(Some(datatype), None).validate().is_ok(),
            "{datatype:?}"
        );
    }
    for datatype in [
        Datatype::Uint8,
        Datatype::Turbo4,
        Datatype::Turbo8,
        Datatype::Turbo16,
    ] {
        let error = sparse(Some(datatype), None).validate().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("can be stored only as `float32` or `float16`"),
            "{datatype:?}: {error}",
        );
    }
}

#[test]
fn datatype_reaches_segment_and_optimizer_configs() {
    let params = collection(Some(Datatype::Float16), None);

    let segment = params.to_sparse_vector_data();
    assert_eq!(
        segment[FIRST].datatype,
        Some(VectorStorageDatatype::Float16)
    );
    assert_eq!(segment[SECOND].datatype, None);

    let optimizer = build_segment_optimizer_config(&params, &HnswConfig::default(), &None);
    let first = &optimizer.sparse_vectors[FIRST];
    for index_type in [
        SparseIndexType::MutableRam,
        SparseIndexType::ImmutableRam,
        SparseIndexType::Mmap,
    ] {
        assert_eq!(
            first.with_index_type(index_type).datatype,
            Some(VectorStorageDatatype::Float16),
        );
    }
    assert_eq!(optimizer.sparse_vectors[SECOND].plain().datatype, None);
}

#[test]
fn changing_datatype_is_rejected_without_partial_update() {
    let mut params = collection(Some(Datatype::Float16), None);
    let before = params.clone();

    // FIRST is valid and sorts before SECOND, so a loop that applied entries
    // one by one would have changed its modifier before failing
    let changes_second = update([
        (FIRST, sparse(None, Some(Modifier::Idf))),
        (SECOND, sparse(Some(Datatype::Float16), None)),
    ]);
    let error = params
        .update_sparse_vectors_from_other(&changes_second)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("can only be set at collection creation"),
        "{error}",
    );
    assert_eq!(params, before);

    let changes_first = update([(FIRST, sparse(Some(Datatype::Float32), None))]);
    assert!(
        params
            .update_sparse_vectors_from_other(&changes_first)
            .is_err()
    );
    assert_eq!(params, before);
}

#[test]
fn repeating_current_datatype_is_accepted() {
    let mut params = collection(Some(Datatype::Float16), None);

    let same = update([
        (FIRST, sparse(Some(Datatype::Float16), Some(Modifier::Idf))),
        // Unset means float32, so naming it explicitly changes nothing
        (SECOND, sparse(Some(Datatype::Float32), Some(Modifier::Idf))),
    ]);
    params.update_sparse_vectors_from_other(&same).unwrap();

    let first = params.get_sparse_vector_params_opt(FIRST).unwrap();
    assert_eq!(first.datatype, Some(Datatype::Float16));
    assert_eq!(first.modifier, Some(Modifier::Idf));
    let second = params.get_sparse_vector_params_opt(SECOND).unwrap();
    assert_eq!(second.datatype, None);
    assert_eq!(second.modifier, Some(Modifier::Idf));
}

/// Configs written before the field existed read as unset, and unset configs are
/// written without it, so older versions can still read them.
#[test]
fn datatype_config_is_backward_compatible() {
    let old: SparseVectorParams = serde_json::from_str(r#"{"modifier":"idf"}"#).unwrap();
    assert_eq!(old, sparse(None, Some(Modifier::Idf)));
    assert_eq!(
        serde_json::to_string(&old).unwrap(),
        r#"{"modifier":"idf"}"#
    );

    let float16 = sparse(Some(Datatype::Float16), None);
    let json = serde_json::to_string(&float16).unwrap();
    assert_eq!(json, r#"{"datatype":"float16"}"#);
    assert_eq!(
        serde_json::from_str::<SparseVectorParams>(&json).unwrap(),
        float16
    );
}

/// Creating a named vector stores it as float32, so repeating the request for a
/// float16 vector is a conflict, not an idempotent no-op.
#[test]
fn create_vector_name_conflicts_with_float16_storage() {
    let mut params = collection(Some(Datatype::Float16), None);
    let before = params.clone();
    let request = VectorNameConfig::Sparse(SparseVectorNameConfig {
        sparse: SparseVectorConfig {
            modifier: None,
            datatype: None,
        },
    });

    let error = add_vector_to_config(&mut params, &FIRST.to_owned(), &request).unwrap_err();
    assert!(
        error.to_string().contains("different configuration"),
        "{error}"
    );
    assert_eq!(params, before);

    add_vector_to_config(&mut params, &SECOND.to_owned(), &request).unwrap();
    assert_eq!(params, before);
}

#[test]
fn missing_vector_is_reported_before_datatype() {
    let mut params = collection(None, None);
    let missing = update([("missing", sparse(Some(Datatype::Float16), None))]);
    let error = params
        .update_sparse_vectors_from_other(&missing)
        .unwrap_err();
    assert!(error.to_string().contains("is not specified"), "{error}");

    // FIRST sorts before the missing name, and must not be changed either
    let before = params.clone();
    let partly_missing = update([
        (FIRST, sparse(None, Some(Modifier::Idf))),
        ("missing", sparse(None, None)),
    ]);
    assert!(
        params
            .update_sparse_vectors_from_other(&partly_missing)
            .is_err()
    );
    assert_eq!(params, before);
}

#[test]
fn datatype_survives_grpc_round_trip() {
    use api::grpc::qdrant as grpc;

    for datatype in [None, Some(Datatype::Float32), Some(Datatype::Float16)] {
        let params = sparse(datatype, Some(Modifier::Idf));
        let message = grpc::SparseVectorParams::from(params.clone());
        assert_eq!(SparseVectorParams::try_from(message).unwrap(), params);
    }

    let message = |datatype| grpc::SparseVectorParams {
        index: None,
        modifier: None,
        datatype: Some(datatype),
    };
    // `Default` means unset
    let unset = SparseVectorParams::try_from(message(grpc::Datatype::Default as i32)).unwrap();
    assert_eq!(unset.datatype, None);
    assert!(SparseVectorParams::try_from(message(100)).is_err());
}
