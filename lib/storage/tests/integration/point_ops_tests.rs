use api::rest::LookupLocation;
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::types::{DiscoverRequestInternal, RecommendExample};
use collection::operations::verification::new_unchecked_verification_pass;
use storage::content_manager::errors::StorageError;

use super::alias_tests::{FULL_ACCESS, create_collection, new_dispatcher};

#[test]
fn discover_validates_lookup_from_collection() {
    let (_storage_dir, handle, dispatcher) = new_dispatcher();
    create_collection(&handle, &dispatcher, "test");
    let pass = new_unchecked_verification_pass();
    let toc = dispatcher.toc(&FULL_ACCESS, &pass);

    let request = || DiscoverRequestInternal {
        target: Some(RecommendExample::Dense(vec![1.0; 10])),
        context: None,
        filter: None,
        params: None,
        limit: 5,
        offset: None,
        with_payload: None,
        with_vector: None,
        using: None,
        lookup_from: Some(LookupLocation {
            collection: "missing".to_string(),
            vector: None,
            shard_key: None,
        }),
    };

    let error = handle
        .block_on(toc.discover(
            "test",
            request(),
            None,
            None,
            ShardSelectorInternal::All,
            FULL_ACCESS,
            None,
        ))
        .unwrap_err();
    assert!(
        matches!(error, StorageError::NotFound { .. }),
        "unexpected error: {error:?}"
    );
    assert!(
        error.to_string().contains("Collection missing not found"),
        "unexpected error: {error}"
    );

    let error = handle
        .block_on(toc.discover_batch(
            "test",
            vec![(request(), ShardSelectorInternal::All)],
            None,
            None,
            FULL_ACCESS,
            None,
        ))
        .unwrap_err();
    assert!(
        matches!(error, StorageError::NotFound { .. }),
        "unexpected error: {error:?}"
    );
}
