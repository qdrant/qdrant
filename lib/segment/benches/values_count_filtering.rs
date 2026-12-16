//! `values_count` conditions on a keyword array field. Unindexed, and in an indexed
//! appendable segment, every condition reads the payload. In an indexed immutable
//! segment, the null index serves it from the value counts written at build.

#[cfg(not(target_os = "windows"))]
mod prof;

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use criterion::{Criterion, criterion_group, criterion_main};
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_vector};
use segment::entry::entry_point::{NonAppendableSegmentEntry as _, SegmentEntry as _};
use segment::index::PayloadIndexRead as _;
use segment::json_path::JsonPath;
use segment::segment::Segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    Condition, Distance, FieldCondition, Filter, HnswGlobalConfig, Indexes, Match, Payload,
    PayloadFieldSchema, PayloadSchemaType, SegmentConfig, ValueVariants, ValuesCount,
    VectorDataConfig, VectorStorageType,
};
use serde_json::json;
use tempfile::Builder;

const NUM_POINTS: usize = 100_000;
const SEED: u64 = 42;
const TAGS_KEY: &str = "tags";
const NUM_TAGS: usize = 20;
/// Most points have distinct tags; the rest repeat one, so the payload count is
/// above the number of distinct tags.
const DUPLICATE_PROBABILITY: f64 = 0.1;

/// Points with 0 to 6 tags, plus some unrelated payload, as real points have
fn build_segment(path: &Path, indexed: bool) -> Segment {
    let _scope = ambient::test_guard();
    let mut rng = SmallRng::seed_from_u64(SEED);
    let mut segment = build_simple_segment(path, 1, Distance::Dot).unwrap();

    for i in 0..NUM_POINTS as u64 {
        let count = rng.random_range(0..=6);
        let mut tags: Vec<String> = rand::seq::index::sample(&mut rng, NUM_TAGS, count)
            .into_iter()
            .map(|tag| format!("t{tag}"))
            .collect();
        if !tags.is_empty() && rng.random_bool(DUPLICATE_PROBABILITY) {
            tags.push(tags[0].clone());
        }

        let payload: Payload = serde_json::from_value(json!({
            TAGS_KEY: tags,
            "title": format!("point number {i} with some text to make the payload realistic"),
            "price": rng.random_range(0..1000),
        }))
        .unwrap();

        segment
            .upsert_point(0, i.into(), only_default_vector(&[0.0]))
            .unwrap();
        segment.set_full_payload(0, i.into(), &payload).unwrap();
    }

    if indexed {
        segment
            .create_field_index(
                0,
                &JsonPath::new(TAGS_KEY),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
    }

    segment
}

/// Optimize into an immutable segment, whose null index has value counts
fn optimize(segment: &Segment, dir: &Path) -> Segment {
    let config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: 1,
                distance: Distance::Dot,
                storage_type: VectorStorageType::Mmap,
                index: Indexes::Plain {},
                quantization_config: None,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let temp_dir = Builder::new().prefix("temp").tempdir().unwrap();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[segment], &AtomicBool::new(false)).unwrap();
    builder.build_for_test(dir)
}

fn values_count(
    lt: Option<usize>,
    gt: Option<usize>,
    gte: Option<usize>,
    lte: Option<usize>,
) -> Condition {
    Condition::Field(FieldCondition::new_values_count(
        JsonPath::new(TAGS_KEY),
        ValuesCount { lt, gt, gte, lte },
    ))
}

fn filters() -> Vec<(&'static str, Filter)> {
    let has_tag = Condition::Field(FieldCondition::new_match(
        JsonPath::new(TAGS_KEY),
        Match::new_value(ValueVariants::String("t1".to_string())),
    ));
    vec![
        (
            "gte-3",
            Filter::new_must(values_count(None, None, Some(3), None)),
        ),
        (
            "lte-2",
            Filter::new_must(values_count(None, None, None, Some(2))),
        ),
        (
            "eq-2",
            Filter::new_must(values_count(None, None, Some(2), Some(2))),
        ),
        // Two tags, one of them `t1`: the exact-set idiom of PR #12108
        (
            "match-and-eq-2",
            Filter {
                should: None,
                min_should: None,
                must: Some(vec![has_tag, values_count(None, None, Some(2), Some(2))]),
                must_not: None,
            },
        ),
        // Most points have at most 5 tags: `t1` is the primary clause, and the
        // count is checked per point
        (
            "match-and-lte-5",
            Filter {
                should: None,
                min_should: None,
                must: Some(vec![
                    Condition::Field(FieldCondition::new_match(
                        JsonPath::new(TAGS_KEY),
                        Match::new_value(ValueVariants::String("t1".to_string())),
                    )),
                    values_count(None, None, None, Some(5)),
                ]),
                must_not: None,
            },
        ),
        (
            "empty",
            Filter::new_must(values_count(None, None, None, Some(0))),
        ),
    ]
}

fn values_count_filtering(c: &mut Criterion) {
    let payload_dir = Builder::new().prefix("payload").tempdir().unwrap();
    let indexed_dir = Builder::new().prefix("indexed").tempdir().unwrap();
    let immutable_dir = Builder::new().prefix("immutable").tempdir().unwrap();
    let payload_segment = build_segment(payload_dir.path(), false);
    let indexed_segment = build_segment(indexed_dir.path(), true);
    let immutable_segment = optimize(&indexed_segment, immutable_dir.path());

    let _scope = ambient::test_guard();
    let is_stopped = AtomicBool::new(false);
    let query = |segment: &Segment, filter: &Filter| {
        segment
            .payload_index
            .borrow()
            .with_view(|view| view.query_points(filter, &is_stopped))
            .unwrap()
    };

    let mut group = c.benchmark_group("values-count-filtering");
    for (name, filter) in filters() {
        // Point offsets are the same in all three: one point per offset, in order
        let mut expected = query(&payload_segment, &filter);
        expected.sort_unstable();
        for segment in [&indexed_segment, &immutable_segment] {
            let mut got = query(segment, &filter);
            got.sort_unstable();
            assert_eq!(got, expected, "{name}");
        }
        eprintln!("{name}: {} of {NUM_POINTS} points", expected.len());

        group.bench_function(format!("{name}/unindexed"), |b| {
            b.iter(|| query(&payload_segment, &filter).len())
        });
        group.bench_function(format!("{name}/appendable"), |b| {
            b.iter(|| query(&indexed_segment, &filter).len())
        });
        group.bench_function(format!("{name}/immutable"), |b| {
            b.iter(|| query(&immutable_segment, &filter).len())
        });
    }
    group.finish();
}

#[cfg(not(target_os = "windows"))]
criterion_group! {
    name = benches;
    config = Criterion::default().with_profiler(prof::FlamegraphProfiler::new(100));
    targets = values_count_filtering,
}

#[cfg(target_os = "windows")]
criterion_group! {
    name = benches;
    config = Criterion::default();
    targets = values_count_filtering,
}

criterion_main!(benches);
