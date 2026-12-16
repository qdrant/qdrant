//! Filtered graph search over in-RAM payload indexes of every kind: time per query of a plain
//! filtered walk and of ACORN, per filter and `ef`, on one optimized segment without payload
//! links (`payload_m = 0`). Compares how a walk checks its filter (point by point through the
//! field index, or against a set read up front), between builds.
//!
//! cargo bench -p segment --bench filtered_graph_checks --features testing --profile perf
//!
//! Env: `FGC_POINTS` (1M), `FGC_DIM` (256), `FGC_QUERIES` (100), `FGC_REPEATS` (3).
//! Output: csv on stdout, `filter,algorithm,ef,posting,us_per_query` (median of repeats).

use std::hint::black_box;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::ambient;
use common::flags::FeatureFlags;
use ordered_float::OrderedFloat;
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::query_context::QueryContext;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use segment::entry::ReadSegmentEntry as _;
use segment::entry::entry_point::SegmentEntry as _;
use segment::index::PayloadIndexRead as _;
use segment::json_path::JsonPath;
use segment::segment::Segment;
use segment::segment_constructor::build_segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::types::{
    AcornSearchParams, Condition, Distance, FieldCondition, Filter, HnswConfig, HnswGlobalConfig,
    Indexes, Match, MinShould, PayloadFieldSchema, PayloadSchemaParams, PointIdType, Range,
    SearchParams, SegmentConfig, VectorDataConfig, VectorStorageType, WithPayload,
};
use serde_json::json;
use tempfile::Builder;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn kw(key: &str, value: impl Into<String>) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_value(segment::types::ValueVariants::String(value.into())),
    ))
}

fn int(key: &str, value: i64) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_value(segment::types::ValueVariants::Integer(value)),
    ))
}

fn int_any(key: &str, values: Vec<i64>) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_any(segment::types::AnyVariants::Integers(
            values.into_iter().collect(),
        )),
    ))
}

fn range(key: &str, lo: f64, hi: f64) -> Condition {
    Condition::Field(FieldCondition::new_range(
        JsonPath::new(key),
        Range {
            lt: None,
            gt: None,
            gte: Some(OrderedFloat(lo)),
            lte: Some(OrderedFloat(hi)),
        },
    ))
}

fn flag(value: bool) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new("flag"),
        Match::new_value(segment::types::ValueVariants::Bool(value)),
    ))
}

fn text(word: &str) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new("text"),
        Match::new_text(word),
    ))
}

fn must(conditions: Vec<Condition>) -> Filter {
    Filter {
        should: None,
        min_should: None,
        must: Some(conditions),
        must_not: None,
    }
}

/// (name, index type, filter)
fn filters(n: usize) -> Vec<(&'static str, &'static str, Filter)> {
    let num_max = n as f64;
    let num = |frac: f64| range("num", 0.0, num_max * frac - 1.0);
    vec![
        ("kw10 eq (10%)", "keyword", must(vec![kw("kw10", "k3")])),
        ("kw100 eq (1%)", "keyword", must(vec![kw("kw100", "k3")])),
        (
            "kw1000 eq (0.1%)",
            "keyword",
            must(vec![kw("kw1000", "k3")]),
        ),
        ("int10 eq (10%)", "int-lookup", must(vec![int("i10", 3)])),
        ("int100 eq (1%)", "int-lookup", must(vec![int("i100", 3)])),
        (
            "int1000 eq (0.1%)",
            "int-lookup",
            must(vec![int("i1000", 3)]),
        ),
        (
            "int10000 eq (0.01%)",
            "int-lookup",
            must(vec![int("i10000", 3)]),
        ),
        (
            "int100 any10 (10%)",
            "int-lookup",
            must(vec![int_any("i100", (0..10).collect())]),
        ),
        ("num range 50%", "int-range", must(vec![num(0.5)])),
        ("num range 10%", "int-range", must(vec![num(0.1)])),
        ("num range 1%", "int-range", must(vec![num(0.01)])),
        ("num range 0.1%", "int-range", must(vec![num(0.001)])),
        (
            "flt range 10%",
            "float-range",
            must(vec![range("flt", 0.0, 0.1)]),
        ),
        (
            "flt range 1%",
            "float-range",
            must(vec![range("flt", 0.0, 0.01)]),
        ),
        ("flag true (50%)", "bool", must(vec![flag(true)])),
        (
            "tags eq (3%)",
            "keyword-multi",
            must(vec![kw("tags", "t3")]),
        ),
        ("text word (2%)", "full-text", must(vec![text("w7")])),
        (
            "AND kw10 & num10% (1%)",
            "and",
            must(vec![kw("kw10", "k3"), num(0.1)]),
        ),
        (
            "AND int100 & flag (0.5%)",
            "and",
            must(vec![int("i100", 3), flag(true)]),
        ),
        (
            "OR kw100 a|b (2%)",
            "or",
            Filter {
                should: Some(vec![kw("kw100", "k3"), kw("kw100", "k4")]),
                min_should: None,
                must: None,
                must_not: None,
            },
        ),
        (
            "NOT kw10 (90%)",
            "not",
            Filter {
                should: None,
                min_should: None,
                must: None,
                must_not: Some(vec![kw("kw10", "k3")]),
            },
        ),
        (
            "min_should 2 of 3 kw10 (~3%)",
            "min-should",
            Filter {
                should: None,
                min_should: Some(MinShould {
                    conditions: vec![kw("kw10", "k1"), int("i10", 1), flag(true)],
                    min_count: 2,
                }),
                must: None,
                must_not: None,
            },
        ),
    ]
}

/// 1000 random unit centers; points are a center plus noise, normalized (clustered data,
/// so graph walks behave as on real embeddings rather than on uniform noise).
fn centers(dim: usize) -> Vec<Vec<f32>> {
    let mut rng = SmallRng::seed_from_u64(3);
    (0..1000)
        .map(|_| normalize((0..dim).map(|_| rng.random::<f32>() - 0.5).collect()))
        .collect()
}

fn normalize(mut v: Vec<f32>) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-9);
    v.iter_mut().for_each(|x| *x /= norm);
    v
}

fn clustered(centers: &[Vec<f32>], rng: &mut SmallRng) -> Vec<f32> {
    let c = &centers[rng.random_range(0..centers.len())];
    let scale = 0.6 / (c.len() as f32).sqrt();
    normalize(
        c.iter()
            .map(|x| x + (rng.random::<f32>() - 0.5) * 2.0 * scale * 1.7)
            .collect(),
    )
}

fn build(dir: &std::path::Path, n: usize, dim: usize) -> Segment {
    let config = |storage_type, index| SegmentConfig {
        vector_data: std::collections::HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: dim,
                distance: Distance::Dot,
                storage_type,
                index,
                quantization_config: None,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let source_dir = Builder::new().prefix("fm_source").tempdir().unwrap();
    let (mut source, _) = build_segment(
        source_dir.path(),
        &config(VectorStorageType::default(), Indexes::Plain {}),
        None,
        true,
    )
    .unwrap();
    let mut rng = SmallRng::seed_from_u64(7);
    let centers = centers(dim);
    let t = Instant::now();
    for i in 0..n {
        let op = i as u64 + 1;
        let id = PointIdType::from(i as u64 + 1);
        let vector = clustered(&centers, &mut rng);
        source
            .upsert_point(
                op,
                id,
                NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vector.as_slice().into()),
            )
            .unwrap();
        let r: u64 = rng.random();
        let mut tags: Vec<String> = Vec::new();
        while tags.len() < 3 {
            let t = format!("t{}", rng.random_range(0..100));
            if !tags.contains(&t) {
                tags.push(t);
            }
        }
        let payload = json!({
            "kw10": format!("k{}", r % 10),
            "kw100": format!("k{}", (r / 10) % 100),
            "kw1000": format!("k{}", (r / 1000) % 1000),
            "i10": (r / 7) % 10,
            "i100": (r / 70) % 100,
            "i1000": (r / 7000) % 1000,
            "i10000": (r / 7_000_000) % 10000,
            "num": rng.random_range(0..n as i64),
            "flt": rng.random::<f64>(),
            "flag": rng.random_bool(0.5),
            "tags": tags,
            "text": format!("w{} w{}", rng.random_range(0..100), rng.random_range(0..100)),
        });
        source
            .set_full_payload(op, id, &serde_json::from_value(payload).unwrap())
            .unwrap();
    }
    eprintln!("source filled in {:.1}s", t.elapsed().as_secs_f64());
    let hnsw = HnswConfig {
        m: 16,
        ef_construct: Some(100),
        full_scan_threshold: 10_000,
        payload_m: Some(0),
        ..HnswConfig::default()
    };
    let schemas = [
        ("kw10", json!({"type": "keyword", "memory": "pinned"})),
        ("kw100", json!({"type": "keyword", "memory": "pinned"})),
        ("kw1000", json!({"type": "keyword", "memory": "pinned"})),
        (
            "i10",
            json!({"type": "integer", "lookup": true, "range": false, "memory": "pinned"}),
        ),
        (
            "i100",
            json!({"type": "integer", "lookup": true, "range": false, "memory": "pinned"}),
        ),
        (
            "i1000",
            json!({"type": "integer", "lookup": true, "range": false, "memory": "pinned"}),
        ),
        (
            "i10000",
            json!({"type": "integer", "lookup": true, "range": false, "memory": "pinned"}),
        ),
        (
            "num",
            json!({"type": "integer", "lookup": false, "range": true, "memory": "pinned"}),
        ),
        ("flt", json!({"type": "float", "memory": "pinned"})),
        ("flag", json!({"type": "bool", "memory": "pinned"})),
        ("tags", json!({"type": "keyword", "memory": "pinned"})),
        ("text", json!({"type": "text", "memory": "pinned"})),
    ];
    let builder_dir = Builder::new().prefix("fm_builder").tempdir().unwrap();
    let mut builder = SegmentBuilder::new(
        builder_dir.path(),
        &config(VectorStorageType::Mmap, Indexes::Hnsw(hnsw)),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    for (field, schema) in schemas {
        let params: PayloadSchemaParams = serde_json::from_value(schema).unwrap();
        builder.add_indexed_field(
            JsonPath::new(field),
            PayloadFieldSchema::FieldParams(params),
        );
    }
    let t = Instant::now();
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(dir);
    eprintln!("segment built in {:.1}s", t.elapsed().as_secs_f64());
    segment
}

fn main() {
    let _scope = ambient::test_guard();
    let n = env_usize("FGC_POINTS", 1_000_000);
    let dim = env_usize("FGC_DIM", 256);
    let queries_n = env_usize("FGC_QUERIES", 100);
    let repeats = env_usize("FGC_REPEATS", 3);
    let dir = Builder::new().prefix("fgc_segment").tempdir().unwrap();
    let segment = build(dir.path(), n, dim);

    let mut rng = SmallRng::seed_from_u64(99);
    let centers = centers(dim);
    let queries: Vec<QueryVector> = (0..queries_n)
        .map(|_| QueryVector::Nearest(VectorInternal::Dense(clustered(&centers, &mut rng))))
        .collect();
    let run = |filter: &Filter, params: &SearchParams| -> f64 {
        let qc = QueryContext::new(usize::MAX, ambient::current());
        let t = Instant::now();
        for q in &queries {
            let found = segment
                .search_batch(
                    DEFAULT_VECTOR_NAME,
                    &[q],
                    &WithPayload::from(false),
                    &false.into(),
                    Some(filter),
                    10,
                    Some(params),
                    &qc.get_segment_query_context(),
                )
                .unwrap();
            black_box(found);
        }
        t.elapsed().as_secs_f64() * 1e6 / queries.len() as f64
    };

    println!("filter,algorithm,ef,posting,us_per_query");
    for (name, _kind, filter) in filters(n) {
        let posting = segment.with_view(|view| {
            view.payload_index()
                .estimate_cardinality(&filter)
                .unwrap()
                .exp
        });
        for acorn in [false, true] {
            for ef in [32usize, 128] {
                let params = SearchParams {
                    hnsw_ef: Some(ef),
                    acorn: acorn.then_some(AcornSearchParams {
                        enable: true,
                        max_selectivity: None,
                    }),
                    ..SearchParams::default()
                };
                run(&filter, &params); // warm-up
                let mut times: Vec<f64> = (0..repeats).map(|_| run(&filter, &params)).collect();
                times.sort_by(f64::total_cmp);
                println!(
                    "{name},{},{ef},{posting},{:.1}",
                    if acorn { "acorn" } else { "hnsw" },
                    times[times.len() / 2]
                );
            }
        }
    }
}
