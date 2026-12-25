use std::path::Path;

use common::ambient;
use common::universal_io::MmapFile;
use rstest::rstest;

use super::PayloadStorage;
use super::in_memory_payload_storage::InMemoryPayloadStorage;
use super::payload_storage_impl::PayloadStorageImpl;
use crate::payload_json;

fn test_trait_impl<S: PayloadStorage>(open: impl Fn(&Path) -> S) {
    let dir = tempfile::tempdir().unwrap();
    let mut storage = open(dir.path());

    assert_eq!(storage.get_storage_size_bytes().unwrap(), 0);

    let payload = payload_json! {
        "a": "some text",
    };

    let _scope = ambient::test_guard();

    // set
    storage.set(0, &payload).unwrap();
    assert_eq!(storage.get(0).unwrap(), payload);

    // set on existing
    let payload_to_merge = payload_json! {
        "zzz": "some other text",
    };

    storage.set(0, &payload_to_merge).unwrap();

    let stored = storage.get(0).unwrap();
    assert_eq!(
        stored,
        payload_json! {
            "a": "some text",
            "zzz": "some other text",
        },
    );

    // set_by_key
    let nested_payload = payload_json! {
        "layer2": true,
    };
    storage
        .set_by_key(0, &nested_payload, &"layer1".try_into().unwrap())
        .unwrap();
    let stored = storage.get(0).unwrap();

    assert_eq!(
        stored,
        payload_json! {
            "a": "some text",
            "zzz": "some other text",
            "layer1": {
                "layer2": true,
            }
        },
    );

    // delete key
    storage.delete(0, &"layer1".try_into().unwrap()).unwrap();
    let stored = storage.get(0).unwrap();
    assert_eq!(
        stored,
        payload_json! {
            "a": "some text",
            "zzz": "some other text",
        },
    );

    // overwrite
    let new_payload = payload_json! {
        "new": "new text",
        "other_new": "other new text",
    };
    storage.overwrite(0, &new_payload).unwrap();
    let stored = storage.get(0).unwrap();
    assert_eq!(stored, new_payload);

    storage.clear(0).unwrap();
    assert_eq!(storage.get(0).unwrap(), payload_json! {});

    for i in 1..10 {
        storage.set(i, &payload).unwrap();
    }

    let assert_payloads = |storage: &S| {
        storage
            .iter(|key, value| {
                if key == 0 {
                    assert_eq!(value, &payload_json! {});
                    return Ok(true);
                }
                assert_eq!(value, &payload);
                Ok(true)
            })
            .unwrap();
    };

    assert_payloads(&storage);
    eprintln!("storage is correct before drop");

    // flush, drop, and reopen
    storage.flusher()().unwrap();
    drop(storage);
    let storage = open(dir.path());

    // check if the data is still there
    assert_payloads(&storage);
    eprintln!("storage is correct after drop");

    assert!(storage.get_storage_size_bytes().unwrap() > 0);
}

#[rstest]
fn test_mmap_storage(#[values(false, true)] populate: bool) {
    test_trait_impl(|path| {
        PayloadStorageImpl::<MmapFile>::open_or_create(path.to_path_buf(), populate).unwrap()
    });
}

/// A null removes its key, whether or not the point has a payload already.
fn test_set_null_without_payload<S: PayloadStorage>(mut storage: S) {
    let _scope = ambient::test_guard();

    let payload = payload_json! {
        "a": "some text",
        "b": null,
    };
    let expected = payload_json! {
        "a": "some text",
    };

    // never had a payload
    storage.set(0, &payload).unwrap();
    assert_eq!(storage.get(0).unwrap(), expected);

    // cleared payload
    storage.clear(0).unwrap();
    storage.set(0, &payload).unwrap();
    assert_eq!(storage.get(0).unwrap(), expected);

    // existing payload
    storage.set(0, &payload).unwrap();
    assert_eq!(storage.get(0).unwrap(), expected);
}

#[test]
fn test_mmap_set_null_without_payload() {
    let dir = tempfile::tempdir().unwrap();
    test_set_null_without_payload(
        PayloadStorageImpl::<MmapFile>::open_or_create(dir.path().to_path_buf(), false).unwrap(),
    );
}

#[test]
fn test_in_memory_set_null_without_payload() {
    test_set_null_without_payload(InMemoryPayloadStorage::default());
}
