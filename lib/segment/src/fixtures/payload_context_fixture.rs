use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::types::PointOffsetType;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::Value;

use super::payload_fixtures::BOOL_KEY;
use crate::fixtures::payload_fixtures::{
    FLT_KEY, GEO_KEY, INT_KEY, STR_KEY, TEXT_KEY, generate_diverse_payload,
};
use crate::id_tracker::in_memory_id_tracker::InMemoryIdTracker;
use crate::id_tracker::{IdTracker, IdTrackerEnum};
use crate::index::PayloadIndex;
use crate::index::plain_payload_index::PlainPayloadIndex;
use crate::index::struct_payload_index::{IndexLoadMode, StorageType, StructPayloadIndex};
use crate::payload_storage::PayloadStorage;
use crate::payload_storage::in_memory_payload_storage::InMemoryPayloadStorage;
use crate::payload_storage::query_checker::SimpleConditionChecker;
use crate::types::{Payload, PayloadSchemaType, PointIdType};

/// Creates a simple `IdTrackerEnum` for testing with sequential point IDs (0..num_points).
pub fn create_id_tracker_fixture(num_points: usize) -> IdTrackerEnum {
    let mut id_tracker = InMemoryIdTracker::new();
    for i in 0..num_points {
        let external_id = PointIdType::NumId(i as u64);
        let internal_id = i as PointOffsetType;
        id_tracker.set_link(external_id, internal_id).unwrap();
        id_tracker.set_internal_version(internal_id, 0).unwrap();
    }
    IdTrackerEnum::InMemoryIdTracker(id_tracker)
}

/// Creates in-memory payload storage and fills it with random points
///
/// # Arguments
///
/// * `num_points` - how many random points to insert
///
/// # Result
///
/// Payload storage fixture
///
pub fn create_payload_storage_fixture(num_points: usize, seed: u64) -> InMemoryPayloadStorage {
    let mut payload_storage = InMemoryPayloadStorage::default();
    let mut rng = StdRng::seed_from_u64(seed);

    for id in 0..num_points {
        let payload = generate_diverse_payload(&mut rng);
        payload_storage
            .set(id as PointOffsetType, &payload)
            .unwrap();
    }

    payload_storage
}

/// Function generates `PlainPayloadIndex` with random payload for testing
///
/// # Arguments
///
/// * `path` - temp directory path
/// * `num_points` - how many payloads generate?
///
/// # Result
///
/// `PlainPayloadIndex`
///
pub fn create_plain_payload_index(path: &Path, num_points: usize, seed: u64) -> PlainPayloadIndex {
    let payload_storage = create_payload_storage_fixture(num_points, seed);
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(num_points)));

    let condition_checker = Arc::new(SimpleConditionChecker::new(
        Arc::new(AtomicRefCell::new(payload_storage.into())),
        id_tracker.clone(),
        HashMap::new(),
    ));

    PlainPayloadIndex::open(condition_checker, id_tracker, path).unwrap()
}

/// Function generates `StructPayloadIndex` with random payload for testing.
/// It will also create indexes for payloads
///
/// # Arguments
///
/// * `path` - temp directory path
/// * `num_points` - how many payloads generate?
///
/// # Result
///
/// `StructPayloadIndex`
///
pub fn create_struct_payload_index(
    path: &Path,
    num_points: usize,
    seed: u64,
) -> StructPayloadIndex {
    let payload_storage = Arc::new(AtomicRefCell::new(
        create_payload_storage_fixture(num_points, seed).into(),
    ));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(num_points)));

    let mut index = StructPayloadIndex::open(
        payload_storage,
        id_tracker,
        std::collections::HashMap::new(),
        path,
        StorageType::Appendable,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();

    let _scope = ambient::test_guard();

    index
        .set_indexed(&STR_KEY.parse().unwrap(), PayloadSchemaType::Keyword)
        .unwrap();
    index
        .set_indexed(&INT_KEY.parse().unwrap(), PayloadSchemaType::Integer)
        .unwrap();
    index
        .set_indexed(&FLT_KEY.parse().unwrap(), PayloadSchemaType::Float)
        .unwrap();
    index
        .set_indexed(&GEO_KEY.parse().unwrap(), PayloadSchemaType::Geo)
        .unwrap();
    index
        .set_indexed(&TEXT_KEY.parse().unwrap(), PayloadSchemaType::Text)
        .unwrap();
    index
        .set_indexed(&BOOL_KEY.parse().unwrap(), PayloadSchemaType::Bool)
        .unwrap();

    index
}

/// Keyword array field used by [`create_exact_set_struct_payload_index`].
pub const TAGS_KEY: &str = "tags";

/// The two values that make up the exact target set `{"a", "b"}`.
pub const EXACT_SET_TARGET: [&str; 2] = ["a", "b"];

/// Pick `k` distinct elements from `pool` using a partial Fisher-Yates shuffle.
fn pick_distinct(rng: &mut StdRng, pool: &[String], k: usize) -> Vec<String> {
    let mut pool = pool.to_vec();
    let k = k.min(pool.len());
    for i in 0..k {
        let j = rng.random_range(i..pool.len());
        pool.swap(i, j);
    }
    pool.truncate(k);
    pool
}

/// Builds a [`StructPayloadIndex`] with a single keyword array field
/// ([`TAGS_KEY`]), shaped to benchmark exact-set matching of the target set
/// `{"a", "b"}` ([`EXACT_SET_TARGET`]) against the `must` + `values_count`
/// idiom.
///
/// Arrays are deduplicated ("dedup at upsert"), so the raw array length equals
/// the distinct count and both approaches return identical results.
///
/// Distribution:
/// - 20% of points: exactly `{"a", "b"}`                  (exact matches)
/// - 40% of points: `{"a", "b"}` + 1..=4 noise tags       (contain both, not exact)
/// - 40% of points: 2..=5 noise tags, never `a`/`b`       (non-candidates)
///
/// So the posting-list intersection for "contains a AND b" yields ~60% of all
/// points, while only ~20% are exact matches. The idiom pays a payload read to
/// count values for every one of the ~60% candidates; the index-served operator
/// does an O(1) count lookup instead.
pub fn create_exact_set_struct_payload_index(
    path: &Path,
    num_points: usize,
    seed: u64,
) -> StructPayloadIndex {
    let mut rng = StdRng::seed_from_u64(seed);

    // Noise tags, disjoint from the target set.
    let noise_pool: Vec<String> = (0..20).map(|i| format!("t{i}")).collect();

    let mut payload_storage = InMemoryPayloadStorage::default();
    for id in 0..num_points {
        let bucket = rng.random_range(0.0..1.0);
        let tags: Vec<String> = if bucket < 0.2 {
            // Exact match: {"a", "b"}
            EXACT_SET_TARGET.iter().map(|s| s.to_string()).collect()
        } else if bucket < 0.6 {
            // Superset: {"a", "b"} + 1..=4 distinct noise tags
            let extra = rng.random_range(1..=4);
            let mut tags: Vec<String> = EXACT_SET_TARGET.iter().map(|s| s.to_string()).collect();
            tags.extend(pick_distinct(&mut rng, &noise_pool, extra));
            tags
        } else {
            // Non-candidate: 2..=5 distinct noise tags, never contains a/b
            let n = rng.random_range(2..=5);
            pick_distinct(&mut rng, &noise_pool, n)
        };

        let mut map = serde_json::Map::new();
        map.insert(
            TAGS_KEY.to_string(),
            Value::Array(tags.into_iter().map(Value::String).collect()),
        );
        payload_storage
            .set(id as PointOffsetType, &Payload(map))
            .unwrap();
    }

    let payload_storage = Arc::new(AtomicRefCell::new(payload_storage.into()));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(num_points)));

    let mut index = StructPayloadIndex::open(
        payload_storage,
        id_tracker,
        std::collections::HashMap::new(),
        path,
        StorageType::Appendable,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();

    let _scope = ambient::test_guard();

    index
        .set_indexed(&TAGS_KEY.parse().unwrap(), PayloadSchemaType::Keyword)
        .unwrap();

    index
}
