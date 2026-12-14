//! Benchmark: exact (set) array matching.
//!
//! Compares two ways to find points whose keyword array equals exactly the set
//! `{"a", "b"}`:
//!
//! 1. `idiom`   — the current approach: a `must` filter of one `match` per value
//!                plus `values_count: 2..=2`, run through the real query planner.
//! 2. `operator`— a prototype index-served operator
//!                (`StructPayloadIndexReadView::exact_set_match`): intersect the
//!                posting lists, then check the index's O(1) distinct count.
//!
//! Both are asserted to return identical results before timing.

#[cfg(not(target_os = "windows"))]
mod prof;

use std::sync::atomic::AtomicBool;

use common::ambient;
use common::types::PointOffsetType;
use criterion::{Criterion, criterion_group, criterion_main};
use segment::fixtures::payload_context_fixture::{
    EXACT_SET_TARGET, TAGS_KEY, create_exact_set_struct_payload_index,
};
use segment::index::PayloadIndexRead;
use segment::types::{Condition, FieldCondition, Filter, Match, ValueVariants, ValuesCount};
use tempfile::Builder;

const NUM_POINTS: usize = 200_000;

fn idiom_filter() -> Filter {
    let key = TAGS_KEY.parse().unwrap();
    let must: Vec<Condition> = EXACT_SET_TARGET
        .iter()
        .map(|value| {
            Condition::Field(FieldCondition::new_match(
                TAGS_KEY.parse().unwrap(),
                Match::new_value(ValueVariants::String((*value).to_string())),
            ))
        })
        .chain(std::iter::once(Condition::Field(
            FieldCondition::new_values_count(
                key,
                ValuesCount {
                    lt: None,
                    gt: None,
                    gte: Some(EXACT_SET_TARGET.len()),
                    lte: Some(EXACT_SET_TARGET.len()),
                },
            ),
        )))
        .collect();

    Filter {
        should: None,
        min_should: None,
        must: Some(must),
        must_not: None,
    }
}

fn target_values() -> Vec<ValueVariants> {
    EXACT_SET_TARGET
        .iter()
        .map(|value| ValueVariants::String((*value).to_string()))
        .collect()
}

fn exact_set_match_benchmark(c: &mut Criterion) {
    let _scope = ambient::test_guard();
    let is_stopped = AtomicBool::new(false);

    let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
    let index = create_exact_set_struct_payload_index(dir.path(), NUM_POINTS, 42);

    let filter = idiom_filter();
    let key = TAGS_KEY.parse().unwrap();
    let values = target_values();

    // Correctness: both approaches must return identical result sets.
    let mut idiom_result: Vec<PointOffsetType> = index
        .with_view(|v| v.query_points(&filter, &is_stopped))
        .unwrap();
    idiom_result.sort_unstable();
    let operator_result = index
        .with_view(|v| v.exact_set_match(&key, &values))
        .unwrap();
    assert_eq!(
        idiom_result, operator_result,
        "idiom and operator must agree on deduplicated data",
    );

    let candidates = index
        .with_view(|v| {
            v.query_points(
                &Filter {
                    should: None,
                    min_should: None,
                    must: Some(
                        EXACT_SET_TARGET
                            .iter()
                            .map(|value| {
                                Condition::Field(FieldCondition::new_match(
                                    TAGS_KEY.parse().unwrap(),
                                    Match::new_value(ValueVariants::String((*value).to_string())),
                                ))
                            })
                            .collect(),
                    ),
                    must_not: None,
                },
                &is_stopped,
            )
        })
        .unwrap()
        .len();

    eprintln!("points              = {NUM_POINTS}");
    eprintln!("contains-all (a&b)  = {candidates}");
    eprintln!("exact matches       = {}", operator_result.len());

    let mut group = c.benchmark_group("exact-set-match");

    group.bench_function("idiom-must-values-count", |b| {
        b.iter(|| {
            let result = index
                .with_view(|v| v.query_points(&filter, &is_stopped))
                .unwrap();
            std::hint::black_box(result.len());
        })
    });

    group.bench_function("operator-exact-set-match", |b| {
        b.iter(|| {
            let result = index
                .with_view(|v| v.exact_set_match(&key, &values))
                .unwrap();
            std::hint::black_box(result.len());
        })
    });

    group.finish();
}

#[cfg(not(target_os = "windows"))]
criterion_group! {
    name = benches;
    config = Criterion::default().with_profiler(prof::FlamegraphProfiler::new(100));
    targets = exact_set_match_benchmark
}

#[cfg(target_os = "windows")]
criterion_group! {
    name = benches;
    config = Criterion::default();
    targets = exact_set_match_benchmark
}

criterion_main!(benches);
