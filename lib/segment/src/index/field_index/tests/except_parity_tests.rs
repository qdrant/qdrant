//! `match: {except: ...}` gives the same answer through a map index as through
//! the payload check, also for values the index does not hold. See #11750.

use std::collections::BTreeSet;

use common::ambient;
use common::bitvec::BitVec;
use common::condition_checker::ConditionChecker;
use itertools::Itertools;
use serde_json::{Value, json};

use crate::data_types::index::{IntegerIndexParams, IntegerIndexType};
use crate::index::field_index::index_selector::IndexSelector;
use crate::index::field_index::{FieldIndexBuilderTrait, PayloadFieldIndexRead};
use crate::json_path::JsonPath;
use crate::payload_storage::condition_checker::ValueChecker;
use crate::types::{
    AnyVariants, FieldCondition, Match, Memory, PayloadFieldSchema, PayloadSchemaParams,
    PayloadSchemaType,
};

const KEY: &str = "field";

/// Values of every JSON type, alone and mixed with indexable ones.
fn rows() -> Vec<Vec<Value>> {
    vec![
        vec![],
        vec![json!(null)],
        vec![json!(1)],
        vec![json!(2)],
        vec![json!(1.0)],
        vec![json!(2.0)],
        vec![json!(1.5)],
        vec![json!(true)],
        vec![json!("a")],
        vec![json!("b")],
        vec![json!({"x": 1})],
        vec![json!([1])],
        vec![json!([[1]])],
        vec![json!(1), json!(2)],
        vec![json!(1), json!({"x": 1})],
        vec![json!(1), json!("b")],
        vec![json!("a"), json!(2)],
        vec![json!("a"), json!("b")],
        vec![json!("a"), json!(true)],
        vec![json!(null), json!(2)],
    ]
}

fn check_parity(schema: &PayloadFieldSchema, condition: &FieldCondition) {
    let field = JsonPath::new(KEY);
    let rows = rows();
    let n = rows.len();

    let _scope = ambient::test_guard();
    let dir = tempfile::tempdir().unwrap();
    let mut builders = IndexSelector::NonAppendable {
        dir: dir.path(),
        memory: Memory::Pinned,
    }
    .index_builder(&field, schema, &BitVec::repeat(false, n))
    .unwrap();
    assert_eq!(builders.len(), 1);
    let mut builder = builders.pop().unwrap();
    builder.init().unwrap();
    for (id, row) in (0u32..).zip(&rows) {
        builder.add_point(id, &row.iter().collect_vec()).unwrap();
    }
    let index = builder.finalize().unwrap();

    let checker = index.condition_checker(condition).unwrap().unwrap();
    let filtered: BTreeSet<u32> = index.filter(condition).unwrap().unwrap().collect();

    for (id, row) in (0u32..).zip(&rows) {
        // Same as `check_field_condition`, which reads payload without an index.
        let payload = if row.is_empty() {
            condition.check_empty()
        } else {
            row.iter().any(|value| condition.check(value))
        };
        assert_eq!(
            checker.check(id).unwrap(),
            payload,
            "index checker vs payload check for {row:?}",
        );
        assert_eq!(
            filtered.contains(&id),
            payload,
            "index filter vs payload check for {row:?}",
        );
    }
}

/// Integer index with lookup only, so the schema builds just the map index.
fn int_lookup_schema() -> PayloadFieldSchema {
    PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
        r#type: IntegerIndexType::Integer,
        lookup: Some(true),
        range: Some(false),
        ..Default::default()
    }))
}

fn except(list: AnyVariants) -> FieldCondition {
    FieldCondition::new_match(JsonPath::new(KEY), Match::new_except(list))
}

#[test]
fn integer_except() {
    let schema = int_lookup_schema();
    check_parity(
        &schema,
        &except(AnyVariants::Integers([1].into_iter().collect())),
    );
    check_parity(
        &schema,
        &except(AnyVariants::Integers([1, 2].into_iter().collect())),
    );
    check_parity(
        &schema,
        &except(AnyVariants::Integers([3].into_iter().collect())),
    );
}

#[test]
fn keyword_except() {
    let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);
    let strings = |list: &[&str]| AnyVariants::Strings(list.iter().map(|s| (*s).into()).collect());
    check_parity(&schema, &except(strings(&["a"])));
    check_parity(&schema, &except(strings(&["a", "b"])));
    check_parity(&schema, &except(strings(&["c"])));
}

/// Integral floats are indexed as integers (`value_to_integer`), so the
/// payload check reads them the same way.
#[test]
fn integer_value_and_any() {
    let schema = int_lookup_schema();
    check_parity(
        &schema,
        &FieldCondition::new_match(JsonPath::new(KEY), 1.into()),
    );
    check_parity(
        &schema,
        &FieldCondition::new_match(
            JsonPath::new(KEY),
            Match::new_any(AnyVariants::Integers([1].into_iter().collect())),
        ),
    );
}
