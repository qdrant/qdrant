//! Conditions read up front as the points they accept or reject agree with the per-point
//! checks, for every clause, index type and placement, and take the side the cost rule
//! picks.

use std::collections::HashMap;
use std::sync::Arc;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::condition_checker::{ConditionChecker as _, assert_congruence};
use common::types::{DeferredBehavior, PointOffsetType};
use rand::SeedableRng as _;
use rand::rngs::StdRng;
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::Builder;

use super::materialization::MaterializationHint;
use crate::data_types::index::{
    BoolIndexParams, FloatIndexParams, IntegerIndexParams, KeywordIndexParams,
};
use crate::fixtures::payload_context_fixture::create_id_tracker_fixture;
use crate::id_tracker::IdTracker as _;
use crate::index::PayloadIndex as _;
use crate::index::query_optimization::expected_checks::ExpectedChecks;
use crate::index::query_optimization::materialized::Materialized;
use crate::index::struct_payload_index::{IndexLoadMode, StorageType, StructPayloadIndex};
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorage as _;
use crate::payload_storage::in_memory_payload_storage::InMemoryPayloadStorage;
use crate::types::{
    AnyVariants, Condition, FieldCondition, Filter, Match, Memory, MinShould, Payload,
    PayloadFieldSchema, PayloadSchemaParams, PointIdType, Range, ValueVariants,
};

const NUM_POINTS: usize = 3000;

fn is_deleted(i: usize) -> bool {
    i % 97 == 5
}

/// Single-valued keyword, with points without a value and with a value of another type.
fn kw(i: usize) -> Option<Value> {
    if i.is_multiple_of(13) {
        None
    } else if i % 101 == 3 {
        Some(json!(7))
    } else if i % 40 == 1 {
        Some(json!("rare"))
    } else if i % 40 == 2 {
        Some(json!("rare2"))
    } else {
        Some(json!("common"))
    }
}

/// Multi-valued keyword: some points hold a rare value and a common one.
fn kwm(i: usize) -> Option<Value> {
    if i.is_multiple_of(13) {
        None
    } else if i % 400 == 7 {
        Some(json!(["rarest", "common"]))
    } else if i % 400 == 47 {
        Some(json!(["rarest"]))
    } else if i % 40 == 1 {
        Some(json!(["rare"]))
    } else if i % 40 == 2 {
        Some(json!(["rare", "common"]))
    } else if i % 40 == 3 {
        Some(json!(["rare", "rare2"]))
    } else {
        Some(json!(["common", format!("c{}", i % 3)]))
    }
}

fn num(i: usize) -> Option<Value> {
    (!i.is_multiple_of(17)).then(|| json!((i % 1000) as f64 + 0.5))
}

fn numm(i: usize) -> Option<Value> {
    (!i.is_multiple_of(17)).then(|| json!([i % 1000, (i * 7) % 1000]))
}

fn flag(i: usize) -> Option<Value> {
    if i.is_multiple_of(11) {
        None
    } else if i.is_multiple_of(31) {
        Some(json!([true, false]))
    } else if i.is_multiple_of(30) {
        Some(json!(false))
    } else {
        Some(json!(true))
    }
}

#[derive(Debug, Clone, Copy)]
enum Placement {
    /// Appendable: mutable indexes in RAM.
    Mutable,
    /// Non-appendable, left on disk.
    Cold,
    /// Non-appendable, held in RAM.
    Pinned,
}

fn build_index(dir: &std::path::Path, placement: Placement) -> StructPayloadIndex {
    let mut payload_storage = InMemoryPayloadStorage::default();
    for i in 0..NUM_POINTS {
        let mut payload = serde_json::Map::new();
        for (key, value) in [
            ("kw", kw(i)),
            ("kwm", kwm(i)),
            ("num", num(i)),
            ("numm", numm(i)),
            ("flag", flag(i)),
        ] {
            if let Some(value) = value {
                payload.insert(key.to_string(), value);
            }
        }
        let payload: Payload = serde_json::from_value(Value::Object(payload)).unwrap();
        payload_storage.set(i as PointOffsetType, &payload).unwrap();
    }
    let mut id_tracker = create_id_tracker_fixture(NUM_POINTS);
    for i in (0..NUM_POINTS).filter(|&i| is_deleted(i)) {
        id_tracker.drop(PointIdType::NumId(i as u64), None).unwrap();
    }

    let storage_type = match placement {
        Placement::Mutable => StorageType::Appendable,
        Placement::Cold | Placement::Pinned => StorageType::NonAppendable,
    };
    let memory = match placement {
        Placement::Mutable => None,
        Placement::Cold => Some(Memory::Cold),
        Placement::Pinned => Some(Memory::Pinned),
    };
    let mut index = StructPayloadIndex::open(
        Arc::new(AtomicRefCell::new(payload_storage.into())),
        Arc::new(AtomicRefCell::new(id_tracker)),
        HashMap::new(),
        dir,
        storage_type,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();
    let schemas = [
        (
            "kw",
            PayloadSchemaParams::Keyword(KeywordIndexParams {
                memory,
                ..Default::default()
            }),
        ),
        (
            "kwm",
            PayloadSchemaParams::Keyword(KeywordIndexParams {
                memory,
                ..Default::default()
            }),
        ),
        (
            "num",
            PayloadSchemaParams::Float(FloatIndexParams {
                memory,
                ..Default::default()
            }),
        ),
        (
            "numm",
            PayloadSchemaParams::Integer(IntegerIndexParams {
                memory,
                lookup: Some(false),
                range: Some(true),
                ..Default::default()
            }),
        ),
        (
            "flag",
            PayloadSchemaParams::Bool(BoolIndexParams {
                memory,
                ..Default::default()
            }),
        ),
    ];
    for (key, params) in schemas {
        index
            .set_indexed(&JsonPath::new(key), PayloadFieldSchema::FieldParams(params))
            .unwrap();
    }
    index
}

fn field(key: &str) -> JsonPath {
    JsonPath::new(key)
}

fn strings(values: &[&str]) -> AnyVariants {
    AnyVariants::Strings(values.iter().map(|value| value.to_string()).collect())
}

fn except(key: &str, values: &[&str]) -> FieldCondition {
    FieldCondition::new_match(field(key), Match::new_except(strings(values)))
}

fn any(key: &str, values: &[&str]) -> FieldCondition {
    FieldCondition::new_match(field(key), Match::new_any(strings(values)))
}

fn value(key: &str, value: ValueVariants) -> FieldCondition {
    FieldCondition::new_match(field(key), Match::new_value(value))
}

fn range(key: &str, range: Range<f64>) -> FieldCondition {
    FieldCondition::new_range(field(key), range.map(ordered_float::OrderedFloat))
}

fn none() -> Range<f64> {
    Range {
        lt: None,
        gt: None,
        gte: None,
        lte: None,
    }
}

fn conditions() -> Vec<FieldCondition> {
    vec![
        except("kw", &["rare"]),
        except("kw", &["rare", "rare2"]),
        except("kw", &["zzz"]),
        except("kw", &[]),
        any("kw", &["common", "rare"]),
        value("kw", ValueVariants::String("common".into())),
        value("kw", ValueVariants::String("rare".into())),
        except("kwm", &["rare"]),
        except("kwm", &["rare", "rare2"]),
        except("kwm", &["common"]),
        except("kwm", &["rarest"]),
        value("kwm", ValueVariants::String("common".into())),
        any("kwm", &["rare"]),
        range(
            "num",
            Range {
                gte: Some(10.0),
                ..none()
            },
        ),
        range(
            "num",
            Range {
                lt: Some(990.5),
                ..none()
            },
        ),
        range(
            "num",
            Range {
                gt: Some(500.0),
                lte: Some(600.0),
                ..none()
            },
        ),
        range(
            "num",
            Range {
                gte: Some(2.0),
                lt: Some(998.0),
                ..none()
            },
        ),
        range(
            "numm",
            Range {
                gte: Some(5.0),
                ..none()
            },
        ),
        range(
            "numm",
            Range {
                gte: Some(5.5),
                ..none()
            },
        ),
        range(
            "numm",
            Range {
                lt: Some(990.5),
                gt: Some(3.0),
                ..none()
            },
        ),
        value("flag", ValueVariants::Bool(true)),
        value("flag", ValueVariants::Bool(false)),
    ]
}

fn filters() -> Vec<Filter> {
    let conditions = conditions();
    let cond = |condition: &FieldCondition| Condition::Field(condition.clone());
    let mut filters = Vec::new();
    for condition in &conditions {
        filters.push(Filter::new_must(cond(condition)));
        filters.push(Filter::new_must_not(cond(condition)));
    }
    let wide = range(
        "num",
        Range {
            gte: Some(10.0),
            ..none()
        },
    );
    let rare = value("kw", ValueVariants::String("rare".into()));
    let not_rare = except("kwm", &["rare"]);
    let flag_true = value("flag", ValueVariants::Bool(true));
    filters.extend([
        // A small set first, then conditions checked only on its points.
        Filter {
            should: None,
            min_should: None,
            must: Some(vec![cond(&rare), cond(&wide), cond(&not_rare)]),
            must_not: None,
        },
        // Two rejected sides merged, and one accepted side.
        Filter {
            should: Some(vec![
                cond(&not_rare),
                cond(&except("kw", &["rare"])),
                cond(&rare),
            ]),
            min_should: None,
            must: None,
            must_not: None,
        },
        Filter {
            should: None,
            min_should: None,
            must: Some(vec![cond(&wide), cond(&flag_true)]),
            must_not: Some(vec![cond(&not_rare), cond(&rare)]),
        },
        Filter {
            should: None,
            min_should: Some(MinShould {
                conditions: vec![cond(&not_rare), cond(&wide), cond(&flag_true)],
                min_count: 2,
            }),
            must: None,
            must_not: None,
        },
        // Nested filter.
        Filter::new_must(Condition::Filter(Filter {
            should: Some(vec![cond(&not_rare), cond(&wide)]),
            min_should: None,
            must: None,
            must_not: Some(vec![cond(&flag_true)]),
        })),
    ]);
    filters
}

fn hints() -> Vec<ExpectedChecks> {
    vec![
        ExpectedChecks::Batched { count: 1 },
        ExpectedChecks::Batched { count: 100 },
        ExpectedChecks::Batched { count: NUM_POINTS },
        ExpectedChecks::Batched {
            count: NUM_POINTS * 100,
        },
        ExpectedChecks::Serial,
    ]
}

/// Every filter, read up front under every hint, checks every live point like the
/// per-point checks do.
#[rstest]
#[case(Placement::Mutable)]
#[case(Placement::Cold)]
#[case(Placement::Pinned)]
fn materialized_filters_match_per_point_checks(#[case] placement: Placement) {
    let dir = Builder::new().prefix("materialize").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let index = build_index(dir.path(), placement);
    let live: Vec<PointOffsetType> = (0..NUM_POINTS)
        .filter(|&i| !is_deleted(i))
        .map(|i| i as PointOffsetType)
        .collect();

    index.with_view(|view| {
        for (case, filter) in filters().iter().enumerate() {
            let per_point = view
                .optimized_filter(filter, DeferredBehavior::VisibleOnly, None)
                .unwrap();
            let expected: Vec<bool> = live.iter().map(|&p| per_point.check(p).unwrap()).collect();
            for expected_checks in hints() {
                let hint = MaterializationHint {
                    expected_checks,
                    primary: None,
                };
                let materialized = view
                    .optimized_filter(filter, DeferredBehavior::VisibleOnly, Some(hint))
                    .unwrap();
                for (&point, &expected) in live.iter().zip(&expected) {
                    assert_eq!(
                        materialized.check(point).unwrap(),
                        expected,
                        "{placement:?}, case {case}, {expected_checks:?}, point {point}: {filter:?}",
                    );
                }
                assert_congruence(&materialized, NUM_POINTS, &mut StdRng::seed_from_u64(7));
            }
        }
    });
}

/// The side read up front: the points rejected by a condition accepting almost all, the
/// points accepted by a rare one, and nothing for serial checks in RAM. The rejected
/// points are exact, also on a multi-valued field.
#[test]
fn materialize_reads_the_cheaper_side() {
    let _scope = ambient::test_guard();
    let cold_dir = Builder::new().prefix("materialize_cold").tempdir().unwrap();
    let cold = build_index(cold_dir.path(), Placement::Cold);
    let ram_dir = Builder::new().prefix("materialize_ram").tempdir().unwrap();
    let ram = build_index(ram_dir.path(), Placement::Mutable);

    let read = |index: &StructPayloadIndex, condition: &FieldCondition, checks: ExpectedChecks| {
        index.with_view(|view| {
            let estimation = view
                .condition_cardinality(
                    &Condition::Field(condition.clone()),
                    None,
                    DeferredBehavior::VisibleOnly,
                )
                .unwrap();
            let hint = MaterializationHint {
                expected_checks: checks,
                primary: None,
            };
            view.materialize(condition, false, &estimation, hint)
                .unwrap()
        })
    };
    // The live points a materialized set accepts, against those `accepts` accepts.
    let assert_exact = |set: &Materialized, accepts: &dyn Fn(usize) -> bool, what: &str| {
        for i in (0..NUM_POINTS).filter(|&i| !is_deleted(i)) {
            assert_eq!(
                set.accepts(i as PointOffsetType),
                accepts(i),
                "{what}: point {i}"
            );
        }
    };
    let holds = |value: Option<Value>, wanted: &dyn Fn(&Value) -> bool| match value {
        None => false,
        Some(Value::Array(values)) => values.iter().any(wanted),
        Some(value) => wanted(&value),
    };
    let is_str = |value: &Value| value.is_string();

    // Single-valued, cold, serial: the excluded points, not every other one.
    let condition = except("kw", &["rare"]);
    let set = read(&cold, &condition, ExpectedChecks::Serial).expect("read up front");
    assert!(matches!(set, Materialized::Exclude(_)), "{set:?}");
    assert!(set.set_len() < NUM_POINTS / 4, "{}", set.set_len());
    assert_exact(
        &set,
        &|i| holds(kw(i), &|v| is_str(v) && v != "rare"),
        "kw except rare",
    );

    // Multi-valued, cold, serial: the few excluded points are rechecked once, exact.
    let condition = except("kwm", &["rarest"]);
    let set = read(&cold, &condition, ExpectedChecks::Serial).expect("read up front");
    assert!(matches!(set, Materialized::Exclude(_)), "{set:?}");
    assert_exact(
        &set,
        &|i| holds(kwm(i), &|v| v != "rarest"),
        "kwm except rarest",
    );
    // A rechecked point costs a batched cold read: 225 of them cost more than reading
    // the ~2.7k points holding another value.
    let condition = except("kwm", &["rare"]);
    let set = read(&cold, &condition, ExpectedChecks::Serial).expect("read up front");
    assert!(matches!(set, Materialized::Include(_)), "{set:?}");
    // In RAM a recheck is cheap: the excluded side, exact.
    let set = read(
        &ram,
        &condition,
        ExpectedChecks::Batched { count: NUM_POINTS },
    )
    .expect("read up front");
    assert!(matches!(set, Materialized::Exclude(_)), "{set:?}");
    assert_exact(
        &set,
        &|i| holds(kwm(i), &|v| v != "rare"),
        "kwm except rare, in RAM",
    );

    // A range holding almost every value, batched.
    let condition = range(
        "num",
        Range {
            gte: Some(10.0),
            ..none()
        },
    );
    let set = read(
        &cold,
        &condition,
        ExpectedChecks::Batched { count: NUM_POINTS },
    )
    .expect("read up front");
    assert!(matches!(set, Materialized::Exclude(_)), "{set:?}");
    assert_exact(
        &set,
        &|i| holds(num(i), &|v| v.as_f64().unwrap() >= 10.0),
        "num >= 10",
    );

    // A rare value: its own points.
    let condition = value("kw", ValueVariants::String("rare".into()));
    let set = read(&cold, &condition, ExpectedChecks::Serial).expect("read up front");
    assert!(matches!(set, Materialized::Include(_)), "{set:?}");

    // Few checks: neither side is worth reading.
    let condition = except("kw", &["rare"]);
    assert!(read(&cold, &condition, ExpectedChecks::Batched { count: 1 }).is_none());

    // Serial checks of an index in RAM: never read up front.
    assert!(read(&ram, &condition, ExpectedChecks::Serial).is_none());
    // Batched checks of an index in RAM: the rejected side, if it pays.
    let set = read(
        &ram,
        &condition,
        ExpectedChecks::Batched { count: NUM_POINTS },
    )
    .expect("read up front");
    assert!(matches!(set, Materialized::Exclude(_)), "{set:?}");
}
