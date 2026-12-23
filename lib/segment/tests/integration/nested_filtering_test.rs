use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::condition_checker::ConditionChecker;
use common::types::PointOffsetType;
use segment::fixtures::payload_context_fixture::create_id_tracker_fixture;
use segment::index::struct_payload_index::{IndexLoadMode, StorageType, StructPayloadIndex};
use segment::index::{PayloadIndex, PayloadIndexRead};
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::payload_storage::PayloadStorage;
use segment::payload_storage::in_memory_payload_storage::InMemoryPayloadStorage;
use segment::types::{Condition, FieldCondition, Filter, Match, Payload, PayloadSchemaType, Range};
use tempfile::Builder;

const NUM_POINTS: usize = 200;

fn nested_payloads() -> Vec<Payload> {
    let mut res = Vec::new();
    for i in 0..NUM_POINTS {
        let payload = payload_json! {
            "arr1": [
                {"a": 1, "b": i % 10 + 1, "c": i % 2 + 1, "d": i % 3, "text": format!("a1 b{} c{} d{}", i, i % 10 + 1,  i % 3) },
                {"a": 2, "b": i % 10 + 2, "c": i % 2 + 1, "d": i % 3, "text": format!("a2 b{} c{} d{}", i, i % 10 + 2,  i % 3) },
                {"a": 3, "b": i % 10 + 3, "c": i % 2 + 2, "d": i % 3, "text": format!("a3 b{} c{} d{}", i, i % 10 + 3,  i % 3) },
                {"a": 4, "b": i % 10 + 4, "c": i % 2 + 2, "d": i % 3, "text": format!("a4 b{} c{} d{}", i, i % 10 + 4,  i % 3) },
                {"a": [5, 6], "b": i % 10 + 5, "c": i % 2 + 2, "d": i % 3, "text": format!("a5 b{} c{} d{}", i, i % 10 + 5,  i % 3) },
            ],
            "f": i % 10,
            "arr2": [
                {
                    "arr3": [
                        { "a": 1, "b": i % 7 + 1 },
                        { "a": 2, "b": i % 7 + 2 },
                    ]
                },
                {
                    "arr3": [
                        { "a": 3, "b": i % 7 + 3 },
                        { "a": 4, "b": i % 7 + 4 },
                    ]
                }
            ]
        };
        res.push(payload);
    }
    res
}

#[test]
fn test_filtering_context_consistency() {
    // let seed = 42;
    // let mut rng = StdRng::seed_from_u64(seed);

    let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();

    let mut payload_storage = InMemoryPayloadStorage::default();

    let payloads = nested_payloads();

    let _scope = ambient::test_guard();
    let is_stopped = AtomicBool::new(false);

    for (idx, payload) in payloads.iter().enumerate() {
        payload_storage
            .set(idx as PointOffsetType, payload)
            .unwrap();
    }

    let wrapped_payload_storage = Arc::new(AtomicRefCell::new(payload_storage.into()));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(NUM_POINTS)));

    let mut index = StructPayloadIndex::open(
        wrapped_payload_storage,
        id_tracker,
        HashMap::new(),
        dir.path(),
        StorageType::Appendable,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();

    index
        .set_indexed(&JsonPath::new("f"), PayloadSchemaType::Integer)
        .unwrap();
    index
        .set_indexed(&JsonPath::new("arr1[].a"), PayloadSchemaType::Integer)
        .unwrap();
    index
        .set_indexed(&JsonPath::new("arr1[].b"), PayloadSchemaType::Integer)
        .unwrap();
    index
        .set_indexed(&JsonPath::new("arr1[].c"), PayloadSchemaType::Integer)
        .unwrap();
    index
        .set_indexed(&JsonPath::new("arr1[].d"), PayloadSchemaType::Integer)
        .unwrap();
    index
        .set_indexed(&JsonPath::new("arr1[].text"), PayloadSchemaType::Text)
        .unwrap();

    // Evaluate each filter directly on the original payloads so a bug shared by
    // query_points and filter_context cannot make the test pass.
    let check_filter = |filter: &Filter, matches: fn(&Payload) -> bool| {
        index.with_view(|v| {
            let context = v.filter_context(filter).unwrap();
            let mut expected = Vec::new();
            for (idx, payload) in payloads.iter().enumerate() {
                let id = idx as PointOffsetType;
                let matched = matches(payload);
                assert_eq!(
                    context.check(id).unwrap(),
                    matched,
                    "point {id}, {filter:?}"
                );
                if matched {
                    expected.push(id);
                }
            }
            assert!(!expected.is_empty());
            assert_eq!(
                v.query_points(filter, &is_stopped).unwrap(),
                expected,
                "{filter:?}"
            );
        });
    };

    {
        let nested_condition_0 = Condition::new_nested(
            JsonPath::new("arr1"),
            Filter {
                must: Some(vec![
                    // E.g. idx = 6 => { "a" = 1, "b" = 7, "c" = 1, "d" = 0 }
                    Condition::Field(FieldCondition::new_match(JsonPath::new("a"), 1.into())),
                    Condition::Field(FieldCondition::new_match(JsonPath::new("c"), 1.into())),
                ]),
                should: None,
                min_should: None,
                must_not: Some(vec![Condition::Field(FieldCondition::new_range(
                    JsonPath::new("d"),
                    Range::from_bounds_float(..=1.0),
                ))]),
            },
        );

        let nested_filter_0 = Filter::new_must(nested_condition_0);
        check_filter(&nested_filter_0, |payload| {
            payload.0["arr1"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["a"] == 1 && item["c"] == 1 && item["d"].as_i64().unwrap() > 1)
        });
    }

    {
        let nested_condition_1 = Condition::new_nested(
            JsonPath::new("arr1"),
            Filter {
                must: Some(vec![
                    // E.g. idx = 6 => { "a" = 1, "b" = 7, "c" = 1, "d" = 0 }
                    Condition::Field(FieldCondition::new_match(JsonPath::new("a"), 1.into())),
                    Condition::Field(FieldCondition::new_match(JsonPath::new("c"), 1.into())),
                    Condition::Field(FieldCondition::new_match(JsonPath::new("d"), 0.into())),
                ]),
                should: None,
                min_should: None,
                must_not: None,
            },
        );

        let nested_filter_1 = Filter::new_must(nested_condition_1);

        check_filter(&nested_filter_1, |payload| {
            payload.0["arr1"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["a"] == 1 && item["c"] == 1 && item["d"] == 0)
        });
    }

    {
        let nested_condition_2 = Condition::new_nested(
            JsonPath::new("arr1"),
            Filter {
                must: Some(vec![
                    // E.g. idx = 6 => { "a" = 1, "b" = 7, "c" = 1, "d" = 0 }
                    Condition::Field(FieldCondition::new_match(JsonPath::new("a"), 1.into())),
                    Condition::Field(FieldCondition::new_match(
                        JsonPath::new("text"),
                        Match::Text("c1".to_string().into()),
                    )),
                    Condition::Field(FieldCondition::new_match(JsonPath::new("d"), 0.into())),
                ]),
                should: None,
                min_should: None,
                must_not: None,
            },
        );

        let nested_filter_2 = Filter::new_must(nested_condition_2);

        check_filter(&nested_filter_2, |payload| {
            payload.0["arr1"].as_array().unwrap().iter().any(|item| {
                item["a"] == 1
                    && item["text"]
                        .as_str()
                        .unwrap()
                        .split_whitespace()
                        .any(|token| token == "c1")
                    && item["d"] == 0
            })
        });
    }

    {
        let nested_condition_3 = Condition::new_nested(
            JsonPath::new("arr1"),
            Filter::new_must(Condition::Field(FieldCondition::new_match(
                JsonPath::new("b"),
                1.into(),
            ))),
        );

        let nester_condition_3_1 = Condition::new_nested(
            JsonPath::new("arr2"),
            Filter {
                must: Some(vec![Condition::new_nested(
                    JsonPath::new("arr3"),
                    Filter::new_must(Condition::Field(FieldCondition::new_match(
                        JsonPath::new("b"),
                        10.into(),
                    ))),
                )]),
                should: None,
                min_should: None,
                must_not: None,
            },
        );

        let nested_filter_3 = Filter {
            must: Some(vec![nested_condition_3, nester_condition_3_1]),
            should: None,
            min_should: None,
            must_not: None,
        };

        check_filter(&nested_filter_3, |payload| {
            payload.0["arr1"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["b"] == 1)
                && payload.0["arr2"].as_array().unwrap().iter().any(|item| {
                    item["arr3"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|inner| inner["b"] == 10)
                })
        });
    }
}
