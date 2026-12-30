use std::iter;
use std::path::Path;

use common::ambient;
use common::generic_consts::Random;
use common::universal_io::MmapFile;
use rstest::rstest;

use super::PayloadStorage;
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

    // copy as stored
    let mut raw = None;
    storage
        .read_payloads_raw::<Random, _>(iter::once(((), 0)), |(), payload| {
            raw = payload.map(<[u8]>::to_vec);
            Ok(())
        })
        .unwrap();
    storage.overwrite(0, &payload).unwrap();
    storage.overwrite_raw(0, raw.unwrap()).unwrap();
    assert_eq!(storage.get(0).unwrap(), new_payload);

    // iterate over a single field
    for field in ["new", "other_new", "missing"] {
        let mut values = Vec::new();
        storage
            .iter_field(field, |point_id, payload| {
                values.push((point_id, payload.get(field).cloned()));
                Ok(true)
            })
            .unwrap();
        assert_eq!(values, [(0, new_payload.0.get(field).cloned())]);
    }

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
