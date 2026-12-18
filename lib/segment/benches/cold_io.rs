//! Prints remote rounds and requests of queries on a cold read-only segment, see [`ColdFs`]:
//! typical, skewed, degenerate and wrong-typed data and requests.
//!
//! Each row is tagged, see [`Tags::render`].
//!
//! Segments are cached between runs with `BENCH_CACHE=1`, see [`build_once`].
//! Not covered: read failures, deleted points, concurrent queries.

use std::cell::{Cell, LazyCell};
use std::collections::{HashMap, HashSet};
use std::f64::consts::TAU;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock, OnceLock};

use clap::Parser;
use common::ambient;
use common::bench_cache::{build_once, cache_path};
use common::types::DeferredBehavior;
use fs_err as fs;
use memmap2::Mmap;
use ndarray::ArrayView2;
use ndarray_npy::ViewNpyExt as _;
use regex::Regex;
use segment::common::operation_error::OperationResult;
use segment::data_types::facets::FacetParams;
use segment::data_types::order_by::OrderBy;
use segment::data_types::query_context::{FormulaContext, QueryContext};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use segment::entry::ReadSegmentEntry as _;
use segment::fixtures::cold_fs_fixtures::{ColdFile, ColdFs, RemoteIoCost};
use segment::fixtures::segment_fixtures::build_immutable_segment;
use segment::index::PayloadIndexRead as _;
use segment::index::field_index::PayloadFieldIndexRead as _;
use segment::index::field_index::full_text_index::Bm25Params;
use segment::index::query_optimization::rescore_formula::parsed_formula::{
    DatetimeExpression, ParsedExpression, ParsedFormula, PreciseScoreOrdered,
};
use segment::json_path::JsonPath;
use segment::segment::read_only::ReadOnlySegment;
use segment::types::{
    Condition, Distance, FieldCondition, Filter, GeoPoint, HnswConfig, Indexes, PointIdType,
    ScoredPoint, SearchParams, WithPayload,
};
use serde_json::{Value, json};
use uuid::Uuid;

const NUM_POINTS: usize = 1_000_000;
const HALF: usize = NUM_POINTS / 2;
const ZIPF_VALUES: usize = 10_000;
/// The `geo` grid is 5° × 20°, 0.01° apart.
const GEO_COLUMNS: usize = 500;
const CLUSTER_LON: f64 = 13.4;
const CLUSTER_LAT: f64 = 52.5;
const FLOATS: [f64; 20] = [
    -0.0,
    0.0,
    f64::MAX,
    f64::MIN,
    f64::MIN_POSITIVE,
    -f64::MIN_POSITIVE,
    5e-324,
    1e300,
    -1e300,
    1e-300,
    0.1,
    -0.1,
    1.0,
    -1.0,
    9_007_199_254_740_992.0,
    -9_007_199_254_740_992.0,
    1e15,
    123.456,
    -123.456,
    2.0,
];

type ColdSegment = ReadOnlySegment<ColdFile>;
type Segment<'a> = LazyCell<SegmentFiles, Box<dyn FnOnce() -> SegmentFiles + 'a>>;

#[derive(Parser)]
struct Args {
    /// Ignored. (`cargo bench` passes this argument)
    #[clap(long)]
    bench: bool,

    /// Run only the rows whose `<section>: <name>` matches, e.g. `^filters: nested`.
    #[clap(default_value = "")]
    filter: Regex,

    /// Run only the rows whose tags match, e.g. `^(typical|skewed)`.
    #[clap(long, default_value = "")]
    tags: Regex,
}

static ARGS: OnceLock<Args> = OnceLock::new();

thread_local! {
    static SECTION: Cell<&'static str> = const { Cell::new("") };
    static HEADER_PRINTED: Cell<bool> = const { Cell::new(false) };
}

fn main() {
    assert!(ARGS.set(Args::parse()).is_ok());
    let _scope = ambient::test_guard();
    let segment: Segment = LazyCell::new(Box::new(|| build_segment(Indexes::Plain {})));
    section("open");
    bench_open(&segment);
    filters(&segment, Cases::All);
    order_by(&segment);
    facets(&segment);
    bm25(&segment);
    formulas(&segment);
    filtered_hnsw();

    let segment: Segment = LazyCell::new(Box::new(|| segment.without_block_index_sidecars()));
    section("open without block-index sidecars");
    bench_open(&segment);
    filters(&segment, Cases::FieldConditions);
}

fn section(name: &'static str) {
    SECTION.set(name);
    HEADER_PRINTED.set(false);
}

fn selected(name: &str) -> bool {
    let filter = &ARGS.get().unwrap().filter;
    filter.is_match(&format!("{}: {name}", SECTION.get()))
}

#[derive(Clone, Copy)]
enum Runs {
    Once,
    /// For unseeded draws: the run with the median rounds.
    MedianOfThree,
}

/// How close a row is to real data and requests; a row takes the worst of its parts.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Shape {
    Typical,
    /// Realistic, but one value, token or region dominates.
    Skewed,
    /// Legal but pointless: empty lists, extreme bounds, contradictions, unique-valued facets.
    Degenerate,
    /// The request does not fit the field's index.
    WrongTyped,
}

use Shape::{Degenerate, Skewed, Typical, WrongTyped};

/// What a row's tags derive from.
struct Tags<'a> {
    shape: Shape,
    /// Fields the row orders, facets or scores on.
    keys: Vec<&'a str>,
    filters: Vec<&'a Filter>,
}

impl Tags<'_> {
    /// The shape, the index kinds of the fields read, and `payload` if no index answers some
    /// condition, e.g. `skewed keyword bool payload`.
    fn render(&self, segment: &SegmentFiles) -> String {
        let shape = match self.shape {
            Typical => "typical",
            Skewed => "skewed",
            Degenerate => "degenerate",
            WrongTyped => "wrong-typed",
        };
        let mut leaves = Vec::new();
        for filter in &self.filters {
            collect_leaves(filter, None, &mut leaves);
        }
        let mut tags = vec![shape.to_string()];
        let keys = self.keys.iter().map(|key| JsonPath::new(key));
        let fields = keys.chain(leaves.iter().map(|(key, _)| key.clone()));
        for kind in fields.filter_map(|key| kind(&key)) {
            if !tags.contains(&kind) {
                tags.push(kind);
            }
        }
        if !leaves.is_empty() {
            let (_cold, opened) = open(segment);
            let answered = leaves
                .iter()
                .all(|(key, condition)| answered_by_index(&opened, key, *condition));
            if !answered {
                tags.push("payload".to_string());
            }
        }
        tags.join(" ")
    }
}

/// The fields `filter` reads, each with its condition unless only an index's presence matters.
fn collect_leaves<'a>(
    filter: &'a Filter,
    nested: Option<&JsonPath>,
    leaves: &mut Vec<(JsonPath, Option<&'a FieldCondition>)>,
) {
    let full = |key: &JsonPath| JsonPath::extend_or_new(nested, key);
    for condition in filter.iter_conditions() {
        match condition {
            Condition::Field(field) => {
                leaves.push((full(&field.key), nested.is_none().then_some(field)))
            }
            Condition::IsEmpty(condition) => leaves.push((full(&condition.is_empty.key), None)),
            Condition::IsNull(condition) => leaves.push((full(&condition.is_null.key), None)),
            Condition::Nested(condition) => collect_leaves(
                condition.filter(),
                Some(&full(&condition.array_key())),
                leaves,
            ),
            Condition::Filter(filter) => collect_leaves(filter, nested, leaves),
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => {}
        }
    }
}

fn kind(key: &JsonPath) -> Option<String> {
    let (_, schema) = schemas()
        .into_iter()
        .find(|(field, _)| JsonPath::new(field) == *key)?;
    let kind = match schema.get("nested") {
        Some(_) => "nested",
        None => schema["type"].as_str().unwrap(),
    };
    Some(kind.to_string())
}

/// Opens `segment` over a fresh cache, then prints what `query` returns and costs.
fn bench(
    segment: &Segment,
    name: &str,
    tags: &Tags,
    runs: Runs,
    query: impl Fn(&ColdSegment) -> OperationResult<usize>,
) {
    if !selected(name) {
        return;
    }
    let tags = tags.render(segment);
    if !ARGS.get().unwrap().tags.is_match(&tags) {
        return;
    }
    let runs = match runs {
        Runs::Once => 1,
        Runs::MedianOfThree => 3,
    };
    let mut runs: Vec<_> = (0..runs)
        .map(|_| {
            let (cold, read_only) = open(segment);
            cold.measure(|| query(&read_only))
        })
        .collect();
    runs.sort_by_key(|(_, cost)| cost.rounds);
    let (result, cost) = runs.swap_remove(runs.len() / 2);
    match result {
        Ok(count) => row(name, &count.to_string(), &cost, &tags, ""),
        Err(err) => {
            let err: String = err.to_string().chars().take(60).collect();
            row(name, "error", &cost, &tags, &err)
        }
    }
}

fn row(name: &str, results: &str, cost: &RemoteIoCost, tags: &str, note: &str) {
    if !HEADER_PRINTED.replace(true) {
        println!("\n# {}", SECTION.get());
        println!(
            "{:60} | results | rounds | requests |     bytes | tags",
            "query"
        );
    }
    let RemoteIoCost { rounds, requests } = cost;
    let total = requests.total();
    let (requests, bytes) = (total.started, total.bytes);
    let mut line = format!("{name:60} | {results:>7} | {rounds:>6} | {requests:>8} | {bytes:>9}");
    for column in [tags, note] {
        if !column.is_empty() {
            line += &format!(" | {column}");
        }
    }
    println!("{line}");
}

fn open(segment: &SegmentFiles) -> (ColdFs, ColdSegment) {
    let path = &segment.path;
    let cold = ColdFs::new(path);
    let read_only = ColdSegment::open(&cold.fs, path, segment.uuid, None, None).unwrap();
    (cold, read_only)
}

fn bench_open(segment: &Segment) {
    if !["open, first wave", "open, rest"]
        .iter()
        .any(|name| selected(name))
    {
        return;
    }
    let path = &segment.path;
    let cold = ColdFs::new(path);
    let is_stopped = AtomicBool::new(false);
    let (staged, wave) = cold.measure(|| {
        let staged =
            ColdSegment::schedule_open(&cold.fs, path, segment.uuid, None, None, &is_stopped)
                .unwrap();
        futures::executor::block_on(staged.wait());
        staged
    });
    let (_, rest) = cold.measure(|| staged.finish(&cold.fs).unwrap());
    for (name, cost) in [("open, first wave", wave), ("open, rest", rest)] {
        if selected(name) {
            row(name, "", &cost, "", "");
        }
    }
}

fn parse<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn must(condition: Value) -> Filter {
    parse(json!({"must": [condition]}))
}

fn rare() -> Filter {
    must(json!({"key": "rare", "match": {"value": true}}))
}

fn not_hot() -> Filter {
    must(json!({"key": "hot", "match": {"except": ["hot"]}}))
}

fn keyword(i: usize) -> String {
    format!("k{i:04}")
}

fn first_8_keywords() -> Vec<String> {
    (0..8).map(keyword).collect()
}

fn uuid(i: usize) -> String {
    let bits = (i as u128).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835);
    Uuid::from_u128(bits).to_string()
}

fn ids() -> Vec<PointIdType> {
    (0..1000u64)
        .map(|i| PointIdType::from(i * 97 + 1))
        .collect()
}

/// A closed ring of `n` vertices around the cluster's center.
fn ring(radius: f64, n: usize) -> Value {
    let points: Vec<_> = (0..=n)
        .map(|i| {
            let angle = TAU * (i % n) as f64 / n as f64;
            let lon = CLUSTER_LON + 0.05 + radius * angle.cos();
            let lat = CLUSTER_LAT + 0.045 + radius * angle.sin();
            json!({"lon": lon, "lat": lat})
        })
        .collect();
    json!({"points": points})
}

fn geo_radius(radius: f64) -> Value {
    json!({"key": "geo", "geo_radius": {"center": {"lon": 2.5, "lat": 1.0}, "radius": radius}})
}

#[derive(Clone, Copy, PartialEq)]
enum Cases {
    All,
    /// Single conditions an index answers.
    FieldConditions,
}

/// The numbers of the multi-keyword conditions vary by a block or two per fixture build.
/// Sampling draws unseeded: its rows are medians of three runs.
fn filters(segment: &Segment, cases: Cases) {
    let (section_name, calls) = match cases {
        Cases::All => (
            "filters",
            &[
                "estimate",
                "index filter",
                "query_points",
                "scroll 10",
                "sample 10",
                "scroll 1000",
                "sample 1000",
            ][..],
        ),
        Cases::FieldConditions => (
            "filters without block-index sidecars",
            &["estimate", "index filter", "query_points"][..],
        ),
    };
    section(section_name);
    let tail: Vec<_> = (1..=20).map(|i| keyword(i * 100)).collect();
    let tail_200: Vec<_> = (0..200).map(|i| keyword(i * 100)).collect();
    let uuids: Vec<_> = (0..200).map(|i| uuid(i * 499)).collect();
    let tags: Vec<_> = (0..200).map(|i| keyword(i * 50)).collect();
    let tokens = "w1 w2 w3 w4 w5 w6 w7 w8 w9 w10";
    let hot = json!({"key": "hot", "match": {"value": "hot"}});
    let rare = json!({"key": "rare", "match": {"value": true}});
    let not_hot = json!({"key": "hot", "match": {"except": ["hot"]}});
    let item_k = json!({"key": "k", "match": {"value": "k0001"}});
    let item_n = json!({"key": "n", "range": {"gt": 10}});
    let nested = |filter: Value| json!({"nested": {"key": "items", "filter": filter}});
    let dup = |value: Value| json!({"key": "dup", "match": {"value": value}});
    let uuid_5 = "00000000-0000-0000-0000-000000000005";
    let geo_dense = |condition: &str, value: Value| json!({"key": "geo_dense", condition: value});

    let all = vec![
        (
            "num in [half, half + 2%)",
            Typical,
            json!({"must": [{"key": "num", "range": {"gte": HALF, "lt": HALF + NUM_POINTS / 50}}]}),
        ),
        (
            "num = 5, match on a range-only index",
            WrongTyped,
            json!({"must": [{"key": "num", "match": {"value": 5}}]}),
        ),
        (
            "num = uuid string, wrong type",
            WrongTyped,
            json!({"must": [{"key": "num", "match": {"value": uuid_5}}]}),
        ),
        (
            "kw = k0007",
            Typical,
            json!({"must": [{"key": "kw", "match": {"value": keyword(7)}}]}),
        ),
        (
            "kw any 8",
            Typical,
            json!({"must": [{"key": "kw", "match": {"any": first_8_keywords()}}]}),
        ),
        (
            "kw except 8",
            Typical,
            json!({"must": [{"key": "kw", "match": {"except": first_8_keywords()}}]}),
        ),
        ("hot = hot, 99%", Skewed, json!({"must": [hot]})),
        (
            "hot = absent value",
            Typical,
            json!({"must": [{"key": "hot", "match": {"value": "nope"}}]}),
        ),
        ("hot except hot, 1%", Skewed, json!({"must": [not_hot]})),
        (
            "hot except 20 tail values",
            Skewed,
            json!({"must": [{"key": "hot", "match": {"except": tail}}]}),
        ),
        (
            "hot any 200 tail values",
            Skewed,
            json!({"must": [{"key": "hot", "match": {"any": tail_200}}]}),
        ),
        (
            "hot any []",
            Degenerate,
            json!({"must": [{"key": "hot", "match": {"any": []}}]}),
        ),
        (
            "hot except []",
            Degenerate,
            json!({"must": [{"key": "hot", "match": {"except": []}}]}),
        ),
        (
            "hot < 5, range on keyword",
            WrongTyped,
            json!({"must": [{"key": "hot", "range": {"lt": 5}}]}),
        ),
        (
            "uuid = one",
            Typical,
            json!({"must": [{"key": "uuid", "match": {"value": uuid(7)}}]}),
        ),
        (
            "uuid any 200",
            Skewed,
            json!({"must": [{"key": "uuid", "match": {"any": uuids}}]}),
        ),
        (
            "uuid except one",
            Typical,
            json!({"must": [{"key": "uuid", "match": {"except": [uuid(7)]}}]}),
        ),
        (
            "tags any 200, multi-valued",
            Skewed,
            json!({"must": [{"key": "tags", "match": {"any": tags}}]}),
        ),
        (
            "long = 1 KiB value",
            Skewed,
            json!({"must": [{"key": "long", "match": {"value": long(7)}}]}),
        ),
        (
            "path prefix a1/, 10%",
            Typical,
            json!({"must": [{"key": "path", "match": {"prefix": "a1/"}}]}),
        ),
        (
            "path prefix a1/b11/",
            Typical,
            json!({"must": [{"key": "path", "match": {"prefix": "a1/b11/"}}]}),
        ),
        (
            "path substring c9999",
            Typical,
            json!({"must": [{"key": "path", "match": {"substring": "c9999"}}]}),
        ),
        ("dup = 3, 10%", Typical, json!({"must": [dup(json!(3))]})),
        (
            "dup except 3, 90%",
            Typical,
            json!({"must": [{"key": "dup", "match": {"except": [3]}}]}),
        ),
        (
            "dup = \"3\", string on integer",
            WrongTyped,
            json!({"must": [dup(json!("3"))]}),
        ),
        (
            "multi = 0, multi-valued",
            Skewed,
            json!({"must": [{"key": "multi", "match": {"value": 0}}]}),
        ),
        (
            "multi >= i64::MAX",
            Degenerate,
            json!({"must": [{"key": "multi", "range": {"gte": i64::MAX}}]}),
        ),
        (
            "multi <= i64::MIN",
            Degenerate,
            json!({"must": [{"key": "multi", "range": {"lte": i64::MIN}}]}),
        ),
        (
            "lookup_only = uuid string, wrong type",
            WrongTyped,
            json!({"must": [{"key": "lookup_only", "match": {"value": uuid_5}}]}),
        ),
        (
            "lookup_only < 5, range on a lookup-only index",
            WrongTyped,
            json!({"must": [{"key": "lookup_only", "range": {"lt": 5}}]}),
        ),
        (
            "float in [0, 0], -0.0 and 0.0",
            Degenerate,
            json!({"must": [{"key": "float", "range": {"gte": 0.0, "lte": 0.0}}]}),
        ),
        (
            "float > 1e308",
            Degenerate,
            json!({"must": [{"key": "float", "range": {"gt": 1e308}}]}),
        ),
        (
            "float in (0, 1e-300)",
            Degenerate,
            json!({"must": [{"key": "float", "range": {"gt": 0.0, "lt": 1e-300}}]}),
        ),
        (
            "float empty range (1, 0)",
            Degenerate,
            json!({"must": [{"key": "float", "range": {"gt": 1.0, "lt": 0.0}}]}),
        ),
        (
            "float >= f64::MIN, 100%",
            Degenerate,
            json!({"must": [{"key": "float", "range": {"gte": f64::MIN}}]}),
        ),
        (
            "ts 1 minute inside the dense day",
            Skewed,
            json!({"must": [{"key": "ts", "range": {"gte": "2026-06-01T12:00:00Z", "lt": "2026-06-01T12:01:00Z"}}]}),
        ),
        (
            "ts in [2020, 2022), 2%",
            Typical,
            json!({"must": [{"key": "ts", "range": {"gte": "2020-01-01T00:00:00Z", "lt": "2022-01-01T00:00:00Z"}}]}),
        ),
        (
            "ts >= 2020, open-ended",
            Typical,
            json!({"must": [since_2020()]}),
        ),
        (
            "ratio in [0.5, 0.52), 2%",
            Typical,
            json!({"must": [{"key": "ratio", "range": {"gte": 0.5, "lt": 0.52}}]}),
        ),
        (
            "flag = true, 50%",
            Typical,
            json!({"must": [{"key": "flag", "match": {"value": true}}]}),
        ),
        // A flags file is at least 1 MiB in release, far smaller in debug (`MINIMAL_MMAP_SIZE`).
        ("rare = true, 0.01%", Skewed, json!({"must": [rare]})),
        (
            "rare = false, 99.99%",
            Skewed,
            json!({"must": [{"key": "rare", "match": {"value": false}}]}),
        ),
        (
            "rare is_null",
            Typical,
            json!({"must": [{"is_null": {"key": "rare"}}]}),
        ),
        (
            "geo radius 20 km",
            Typical,
            json!({"must": [geo_radius(20_000.0)]}),
        ),
        (
            "1000 ids in geo radius 500 km, covering them",
            Typical,
            json!({"must": [{"has_id": ids()}, geo_radius(500_000.0)]}),
        ),
        (
            "geo_dense radius 0 m",
            Degenerate,
            json!({"must": [geo_dense("geo_radius", json!({"center": {"lon": CLUSTER_LON, "lat": CLUSTER_LAT}, "radius": 0.0}))]}),
        ),
        (
            "geo_dense radius 20000 km, whole globe",
            Degenerate,
            json!({"must": [geo_dense("geo_radius", json!({"center": {"lon": 0.0, "lat": 0.0}, "radius": 2e7}))]}),
        ),
        (
            "geo_dense bbox across the antimeridian",
            Skewed,
            json!({"must": [geo_dense("geo_bounding_box", json!({
                "top_left": {"lon": 179.0, "lat": 1.0}, "bottom_right": {"lon": -179.0, "lat": -1.0},
            }))]}),
        ),
        (
            "geo_dense bbox of the cluster, 99%",
            Skewed,
            json!({"must": [geo_dense("geo_bounding_box", json!({
                "top_left": {"lon": CLUSTER_LON, "lat": CLUSTER_LAT + 0.1},
                "bottom_right": {"lon": CLUSTER_LON + 0.1, "lat": CLUSTER_LAT},
            }))]}),
        ),
        (
            "geo_dense polygon 500 vertices with a hole",
            Skewed,
            json!({"must": [geo_dense("geo_polygon", json!({"exterior": ring(0.04, 500), "interiors": [ring(0.01, 50)]}))]}),
        ),
        (
            "text the, 90%",
            Skewed,
            json!({"must": [{"key": "text", "match": {"text": "the"}}]}),
        ),
        (
            "text phrase \"the w1\"",
            Skewed,
            json!({"must": [{"key": "text", "match": {"phrase": "the w1"}}]}),
        ),
        (
            "text all of 10 tokens",
            Skewed,
            json!({"must": [{"key": "text", "match": {"text": tokens}}]}),
        ),
        (
            "text any of 10 tokens",
            Skewed,
            json!({"must": [{"key": "text", "match": {"text_any": tokens}}]}),
        ),
        (
            "text absent token",
            Typical,
            json!({"must": [{"key": "text", "match": {"text": "zzz"}}]}),
        ),
        (
            "empty is_empty",
            Typical,
            json!({"must": [{"is_empty": {"key": "empty"}}]}),
        ),
        (
            "empty is_null",
            Typical,
            json!({"must": [{"is_null": {"key": "empty"}}]}),
        ),
        (
            "sparse is_empty, 99%",
            Skewed,
            json!({"must": [{"is_empty": {"key": "sparse"}}]}),
        ),
        (
            "sparse values_count >= 1, 1%",
            Skewed,
            json!({"must": [{"key": "sparse", "values_count": {"gte": 1}}]}),
        ),
        (
            "tags values_count < 2",
            Typical,
            json!({"must": [{"key": "tags", "values_count": {"lt": 2}}]}),
        ),
        (
            "tags values_count >= 15",
            Typical,
            json!({"must": [{"key": "tags", "values_count": {"gte": 15}}]}),
        ),
        (
            "multi values_count >= 40",
            Skewed,
            json!({"must": [{"key": "multi", "values_count": {"gte": 40}}]}),
        ),
        (
            "nested two conditions",
            Typical,
            json!({"must": [nested(json!({"must": [item_k, item_n]}))]}),
        ),
        (
            "nested must_not",
            Typical,
            json!({"must": [nested(json!({"must_not": [item_k]}))]}),
        ),
        (
            "nested is_empty",
            Typical,
            json!({"must": [nested(json!({"must": [{"is_empty": {"key": "n"}}]}))]}),
        ),
        (
            "nested in should with rare",
            Typical,
            json!({"should": [nested(json!({"must": [item_k]})), rare]}),
        ),
        (
            "nested inside must_not",
            Typical,
            json!({"must_not": [nested(json!({"must": [item_n]}))]}),
        ),
        (
            "hot = hot and rare, 99% and 0.01%",
            Skewed,
            json!({"must": [hot, rare]}),
        ),
        (
            "should of 3 selective",
            Skewed,
            json!({"should": [rare, not_hot, dup(json!(3))]}),
        ),
        ("must_not hot = hot, 1%", Skewed, json!({"must_not": [hot]})),
        (
            "must_not hot = hot and lookup_only any 9, 0.1%",
            Skewed,
            json!({"must_not": [hot, {"key": "lookup_only", "match": {"any": (0..9).map(|i| i * 100).collect::<Vec<_>>()}}]}),
        ),
        (
            "min_should 2 of 3",
            Skewed,
            json!({"min_should": {"conditions": [rare, not_hot, dup(json!(3))], "min_count": 2}}),
        ),
        (
            "depth-3 nesting",
            Skewed,
            json!({"must": [{"should": [{"must": [not_hot, {"must_not": [dup(json!(3))]}]}, rare]}]}),
        ),
        (
            "dup twice, disjoint",
            Degenerate,
            json!({"must": [{"key": "dup", "range": {"lt": 3}}, {"key": "dup", "range": {"gt": 5}}]}),
        ),
        (
            "dup twice, overlapping",
            Degenerate,
            json!({"must": [dup(json!(3)), {"key": "dup", "match": {"any": [3, 4]}}]}),
        ),
        (
            "hot except hot and not indexed, 0",
            Skewed,
            json!({"must": [not_hot, {"key": "plain", "match": {"value": keyword(1)}}]}),
        ),
        (
            "not indexed only, 1%",
            Typical,
            json!({"must": [{"key": "plain", "match": {"value": keyword(1)}}]}),
        ),
        (
            "1000 ids and hot except hot",
            Skewed,
            json!({"must": [{"has_id": ids()}, not_hot]}),
        ),
        (
            "must_not 1000 ids and rare",
            Skewed,
            json!({"must_not": [{"has_id": ids()}], "must": [rare]}),
        ),
    ];

    let is_stopped = AtomicBool::new(false);
    let visible = DeferredBehavior::VisibleOnly;
    let all = all
        .into_iter()
        .map(|(name, shape, filter)| (name.to_string(), shape, parse(filter)));
    for (name, shape, filter) in all.chain(zipf_filters()) {
        if !calls
            .iter()
            .any(|call| selected(&format!("{name}, {call}")))
        {
            continue;
        }
        let filter = &filter;
        let tags = Tags {
            shape,
            keys: vec![],
            filters: vec![filter],
        };
        let field_condition = field_condition(filter).filter(|condition| {
            let (_cold, opened) = open(segment);
            answered_by_index(&opened, &condition.key, Some(*condition))
        });
        if cases == Cases::FieldConditions && field_condition.is_none() {
            continue;
        }
        let estimate = |segment: &ColdSegment| {
            segment.with_view(|view| Ok(view.payload_index().estimate_cardinality(filter)?.exp))
        };
        let query_points = |segment: &ColdSegment| {
            segment.with_view(|view| {
                let points = view.payload_index().query_points(filter, &is_stopped);
                Ok(points?.len())
            })
        };
        let once = Runs::Once;
        bench(segment, &format!("{name}, estimate"), &tags, once, estimate);
        if let Some(condition) = field_condition {
            let index_filter = |segment: &ColdSegment| {
                segment.with_view(|view| {
                    let indexes = &view.payload_index().field_indexes()[&condition.key];
                    let mut answers = indexes.iter().filter_map(|i| i.filter(condition).ok()?);
                    Ok(answers.next().unwrap().count())
                })
            };
            let name = format!("{name}, index filter");
            bench(segment, &name, &tags, once, index_filter);
        }
        let query_points_name = format!("{name}, query_points");
        bench(segment, &query_points_name, &tags, once, query_points);
        if cases == Cases::FieldConditions {
            continue;
        }
        for limit in [10, 1000] {
            let scroll = |segment: &ColdSegment| {
                segment.with_view(|view| {
                    let page =
                        view.read_filtered(None, Some(limit), Some(filter), &is_stopped, visible);
                    Ok(page?.len())
                })
            };
            let sample = |segment: &ColdSegment| {
                segment.with_view(|view| {
                    let sample = view.read_random_filtered(limit, Some(filter), &is_stopped);
                    Ok(sample?.len())
                })
            };
            let scroll_name = format!("{name}, scroll {limit}");
            bench(segment, &scroll_name, &tags, once, scroll);
            let sample_name = format!("{name}, sample {limit}");
            bench(segment, &sample_name, &tags, Runs::MedianOfThree, sample);
        }
    }
}

fn zipf_filters() -> Vec<(String, Shape, Filter)> {
    let value = |rank| json!({"key": "zipf", "match": {"value": zipf(rank)}});
    let except = |ranks: Vec<usize>| {
        let values: Vec<_> = ranks.into_iter().map(zipf).collect();
        json!({"key": "zipf", "match": {"except": values}})
    };
    let mut rows = Vec::new();
    for rank in [1, 100, 5000] {
        let points = zipf_points(rank);
        rows.push((
            format!("zipf = rank {rank}, {}", share(points)),
            Typical,
            must(value(rank)),
        ));
        let rest = share(NUM_POINTS - points);
        rows.push((
            format!("zipf except rank {rank}, {rest}"),
            Typical,
            must(except(vec![rank])),
        ));
    }
    let top: usize = (1..=100).map(zipf_points).sum();
    let top_100 = except((1..=100).collect());
    rows.push((
        format!("zipf except top 100, {}", share(NUM_POINTS - top)),
        Skewed,
        must(top_100),
    ));
    let all_but = except((1..=ZIPF_VALUES).filter(|&rank| rank != 5000).collect());
    let name = format!(
        "zipf except all but rank 5000, {}",
        share(zipf_points(5000))
    );
    rows.push((name, Degenerate, must(all_but)));
    rows.push((
        "zipf = rank 1 and ts >= 2020".to_string(),
        Typical,
        zipf_since_2020(),
    ));
    rows
}

fn since_2020() -> Value {
    json!({"key": "ts", "range": {"gte": "2020-01-01T00:00:00Z"}})
}

fn zipf_since_2020() -> Filter {
    parse(json!({"must": [{"key": "zipf", "match": {"value": zipf(1)}}, since_2020()]}))
}

fn zipf(rank: usize) -> String {
    format!("zipf-{rank:07}")
}

fn zipf_points(rank: usize) -> usize {
    zipf_ends()[rank - 1] - rank.checked_sub(2).map_or(0, |prev| zipf_ends()[prev])
}

fn share(points: usize) -> String {
    let percent = 100.0 * points as f64 / NUM_POINTS as f64;
    let decimals = (1 - percent.log10().floor() as i32).max(0) as usize;
    format!("{percent:.decimals$}%")
}

fn field_condition(filter: &Filter) -> Option<&FieldCondition> {
    let Filter {
        should: None,
        min_should: None,
        must: Some(must),
        must_not: None,
    } = filter
    else {
        return None;
    };
    match must.as_slice() {
        [Condition::Field(condition)] => Some(condition),
        _ => None,
    }
}

/// Whether an index of `key` answers `condition`, or exists when there is none.
fn answered_by_index(
    segment: &ColdSegment,
    key: &JsonPath,
    condition: Option<&FieldCondition>,
) -> bool {
    segment.with_view(|view| {
        let indexes = view.payload_index().field_indexes().get(key);
        indexes.is_some_and(|indexes| match condition {
            Some(condition) => indexes
                .iter()
                .any(|index| index.filter(condition).is_ok_and(|filter| filter.is_some())),
            None => true,
        })
    })
}

fn stream_filters() -> [(&'static str, Shape, Option<Filter>); 9] {
    let zipf_is = |rank| must(json!({"key": "zipf", "match": {"value": zipf(rank)}}));
    [
        ("no filter", Typical, None),
        (
            "num < half",
            Typical,
            Some(must(json!({"key": "num", "range": {"lt": HALF}}))),
        ),
        ("rare", Skewed, Some(rare())),
        ("hot except hot", Skewed, Some(not_hot())),
        (
            "kw except 8",
            Typical,
            Some(must(
                json!({"key": "kw", "match": {"except": first_8_keywords()}}),
            )),
        ),
        (
            "rare and hot = hot, 0",
            Skewed,
            Some(rare().merge_owned(must(json!({"key": "hot", "match": {"value": "hot"}})))),
        ),
        ("zipf = rank 1", Typical, Some(zipf_is(1))),
        ("zipf = rank 100", Typical, Some(zipf_is(100))),
        (
            "zipf = rank 1 and ts >= 2020",
            Typical,
            Some(zipf_since_2020()),
        ),
    ]
}

fn order_by(segment: &Segment) {
    section("order_by");
    let is_stopped = AtomicBool::new(false);
    let visible = DeferredBehavior::VisibleOnly;
    let orders = [
        ("perm, unique", Typical, json!({"key": "perm"})),
        ("dup, 10 values", Typical, json!({"key": "dup"})),
        (
            "dup desc from 5",
            Typical,
            json!({"key": "dup", "direction": "desc", "start_from": 5}),
        ),
        ("multi, multi-valued", Skewed, json!({"key": "multi"})),
        (
            "multi desc",
            Skewed,
            json!({"key": "multi", "direction": "desc"}),
        ),
        ("float", Degenerate, json!({"key": "float"})),
        (
            "float desc from -0.0",
            Degenerate,
            json!({"key": "float", "direction": "desc", "start_from": -0.0}),
        ),
        ("ratio", Typical, json!({"key": "ratio"})),
        ("ts desc", Skewed, json!({"key": "ts", "direction": "desc"})),
    ];
    for (order, order_shape, order_by) in orders {
        let key = order_by["key"].as_str().unwrap().to_string();
        let order_by: OrderBy = parse(order_by);
        for limit in [10, 1000] {
            for (name, shape, filter) in stream_filters() {
                let name = format!("order_by {order} {limit}, {name}");
                let tags = Tags {
                    shape: shape.max(order_shape),
                    keys: vec![key.as_str()],
                    filters: filter.iter().collect(),
                };
                bench(segment, &name, &tags, Runs::Once, |segment| {
                    segment.with_view(|view| {
                        let page = view.read_ordered_filtered(
                            Some(limit),
                            filter.as_ref(),
                            &order_by,
                            &is_stopped,
                            visible,
                        );
                        Ok(page?.len())
                    })
                });
            }
        }
    }
}

fn facets(segment: &Segment) {
    section("facets");
    let is_stopped = AtomicBool::new(false);
    let keys = [
        ("kw", Degenerate),
        ("hot", Skewed),
        ("uuid", Degenerate),
        ("tags", Typical),
        ("zipf", Typical),
        ("dup", Typical),
        ("multi", Degenerate),
        ("rare", Skewed),
    ];
    for (key, key_shape) in keys {
        for (name, shape, filter) in stream_filters() {
            let tags = Tags {
                shape: shape.max(key_shape),
                keys: vec![key],
                filters: filter.iter().collect(),
            };
            let facet: FacetParams = parse(json!({"key": key, "limit": 10, "filter": filter}));
            bench(
                segment,
                &format!("facet {key}, {name}"),
                &tags,
                Runs::MedianOfThree,
                |segment| {
                    segment.with_view(|view| Ok(view.approximate_facet(&facet, &is_stopped)?.len()))
                },
            );
            let path = JsonPath::new(key);
            let name = format!("facet_values {key}, {name}");
            bench(segment, &name, &tags, Runs::Once, |segment| {
                segment.with_view(|view| {
                    let values = view.facet_values(&path, filter.as_ref(), &is_stopped);
                    Ok(values?.len())
                })
            });
        }
    }
}

fn bm25(segment: &Segment) {
    section("BM25");
    let field = JsonPath::new("text");
    let term_sets = [
        ("the, 90%", Skewed, vec!["the"]),
        ("w1, frequent", Skewed, vec!["w1"]),
        (
            "10 terms",
            Skewed,
            vec!["w1", "w2", "w3", "w4", "w5", "w6", "w7", "w8", "w9", "w10"],
        ),
        ("w1000, rare", Typical, vec!["w1000"]),
        ("absent", Typical, vec!["zzz"]),
    ];
    for (terms_name, terms_shape, terms) in term_sets {
        let terms: Vec<_> = terms.into_iter().map(String::from).collect();
        for (filter_name, shape, filter) in stream_filters() {
            let tags = Tags {
                shape: shape.max(terms_shape),
                keys: vec!["text"],
                filters: filter.iter().collect(),
            };
            for limit in [10, 1000] {
                let name = format!("BM25 {terms_name}, limit {limit}, {filter_name}");
                bench(segment, &name, &tags, Runs::Once, |segment| {
                    let mut query_context = QueryContext::new(usize::MAX, ambient::current());
                    query_context.init_text_stats(&field, None, terms.iter().cloned());
                    segment.fill_query_context(&mut query_context)?;
                    let scored = segment.score_bm25(
                        &field,
                        &terms,
                        Bm25Params::default(),
                        &WithPayload::from(false),
                        &false.into(),
                        filter.as_ref(),
                        limit,
                        &query_context.get_segment_query_context(),
                    );
                    Ok(scored?.len())
                });
            }
        }
    }
}

/// Rescores 1000 prefetched points scattered over the segment.
fn formulas(segment: &Segment) {
    section("formulas");
    let path = JsonPath::new;
    let origin = GeoPoint::new_unchecked(CLUSTER_LON, CLUSTER_LAT);
    let not_hot = Condition::Filter(not_hot());
    let phrase = must(json!({"key": "text", "match": {"phrase": "the w1"}}));
    let payload = |key| ParsedExpression::new_payload_id(path(key));
    let condition = || ParsedExpression::new_condition_id(0);
    let constant = |value: f64| ParsedExpression::Constant(PreciseScoreOrdered::from(value));
    let formulas = [
        ("payload dup", Typical, vec!["dup"], vec![], payload("dup")),
        (
            "payload ratio",
            Typical,
            vec!["ratio"],
            vec![],
            payload("ratio"),
        ),
        (
            "payload float",
            Degenerate,
            vec!["float"],
            vec![],
            ParsedExpression::Min(vec![
                ParsedExpression::Max(vec![payload("float"), constant(-1e30)]),
                constant(1e30),
            ]),
        ),
        (
            "geo distance, multi-valued",
            Skewed,
            vec!["geo_dense"],
            vec![],
            ParsedExpression::new_geo_distance(origin, path("geo_dense")),
        ),
        (
            "datetime ts",
            Skewed,
            vec!["ts"],
            vec![],
            ParsedExpression::Datetime(DatetimeExpression::PayloadVariable(path("ts"))),
        ),
        (
            "condition hot except hot",
            Skewed,
            vec![],
            vec![not_hot],
            condition(),
        ),
        (
            "condition phrase",
            Skewed,
            vec![],
            vec![Condition::Filter(phrase)],
            condition(),
        ),
    ];
    let prefetch: Vec<_> = ids()
        .into_iter()
        .map(|id| ScoredPoint {
            id,
            version: 0,
            score: 0.0,
            payload: None,
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        })
        .collect();
    for (name, shape, vars, conditions, formula) in formulas {
        let condition_filter = Filter {
            should: None,
            min_should: None,
            must: Some(conditions.clone()),
            must_not: None,
        };
        let tags = Tags {
            shape,
            keys: vars.clone(),
            filters: vec![&condition_filter],
        };
        let payload_vars: HashSet<_> = vars.into_iter().map(path).collect();
        let ctx = Arc::new(FormulaContext {
            formula: ParsedFormula {
                payload_vars,
                conditions,
                defaults: HashMap::new(),
                formula,
            },
            prefetches_results: vec![prefetch.clone()],
            limit: 10,
            score_threshold: None,
            is_stopped: Arc::new(AtomicBool::new(false)),
        });
        bench(
            segment,
            &format!("formula {name}"),
            &tags,
            Runs::Once,
            |segment| segment.with_view(|view| Ok(view.rescore_with_formula(ctx.clone())?.len())),
        );
    }
}

/// The graph's random levels make the numbers vary per build.
fn filtered_hnsw() {
    section("filtered HNSW");
    let segment: Segment = LazyCell::new(Box::new(|| {
        build_segment(Indexes::Hnsw(HnswConfig {
            ef_construct: Some(64),
            // About 670 points of 384 dimensions: filters of 1000 points and more search the graph.
            full_scan_threshold: 1000,
            ..HnswConfig::default()
        }))
    }));
    let query = LazyCell::new(|| {
        QueryVector::Nearest(VectorInternal::Dense(vectors().row(NUM_POINTS).to_vec()))
    });
    let params: [(&str, Option<SearchParams>); 3] = [
        ("default", None),
        ("ef 512", Some(parse(json!({"hnsw_ef": 512})))),
        ("acorn", Some(parse(json!({"acorn": {"enable": true}})))),
    ];
    let zipf_except = |rank| must(json!({"key": "zipf", "match": {"except": [zipf(rank)]}}));
    let filters = [
        ("no filter", Typical, None),
        (
            "geo radius 20 km",
            Typical,
            Some(must(geo_radius(20_000.0))),
        ),
        (
            "hot = hot",
            Skewed,
            Some(must(json!({"key": "hot", "match": {"value": "hot"}}))),
        ),
        ("hot except hot", Skewed, Some(not_hot())),
        ("rare", Skewed, Some(rare())),
        (
            "dup = 3",
            Typical,
            Some(must(json!({"key": "dup", "match": {"value": 3}}))),
        ),
        (
            "dup = 3 and hot except hot",
            Skewed,
            Some(must(json!({"key": "dup", "match": {"value": 3}})).merge_owned(not_hot())),
        ),
        (
            "must_not hot = hot",
            Skewed,
            Some(parse(
                json!({"must_not": [{"key": "hot", "match": {"value": "hot"}}]}),
            )),
        ),
        ("zipf except rank 100", Typical, Some(zipf_except(100))),
        ("zipf except rank 1", Typical, Some(zipf_except(1))),
        (
            "zipf = rank 1",
            Typical,
            Some(must(json!({"key": "zipf", "match": {"value": zipf(1)}}))),
        ),
        (
            "ts in [2020, 2022)",
            Typical,
            Some(must(
                json!({"key": "ts", "range": {"gte": "2020-01-01T00:00:00Z", "lt": "2022-01-01T00:00:00Z"}}),
            )),
        ),
        ("ts >= 2020", Typical, Some(must(since_2020()))),
        (
            "zipf = rank 1 and ts >= 2020",
            Typical,
            Some(zipf_since_2020()),
        ),
    ];
    for (filter_name, shape, filter) in &filters {
        let tags = Tags {
            shape: *shape,
            keys: vec![],
            filters: filter.iter().collect(),
        };
        for (params_name, params) in &params {
            let name = format!("nearest 10 {params_name}, {filter_name}");
            bench(&segment, &name, &tags, Runs::Once, |segment| {
                let query_context = QueryContext::new(usize::MAX, ambient::current());
                let found = segment.search_batch(
                    DEFAULT_VECTOR_NAME,
                    &[&*query],
                    &WithPayload::from(false),
                    &false.into(),
                    filter.as_ref(),
                    10,
                    params.as_ref(),
                    &query_context.get_segment_query_context(),
                );
                Ok(found?[0].len())
            });
        }
    }
}

struct SegmentFiles {
    path: PathBuf,
    uuid: Uuid,
}

impl SegmentFiles {
    fn in_dir(dir: PathBuf) -> Self {
        let path = fs::read_dir(&dir).unwrap().next().unwrap().unwrap().path();
        let uuid = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        Self { path, uuid }
    }

    /// A copy without the block-index sidecars, hard-linked so the cache stays intact.
    fn without_block_index_sidecars(&self) -> Self {
        let root = self.path.parent().unwrap();
        let dir = root.with_added_extension("without-sidecars");
        if fs::exists(&dir).unwrap() {
            fs::remove_dir_all(&dir).unwrap();
        }
        for entry in walkdir::WalkDir::new(&self.path) {
            let entry = entry.unwrap();
            let target = dir.join(entry.path().strip_prefix(root).unwrap());
            if entry.file_type().is_dir() {
                fs::create_dir_all(target).unwrap();
            } else if !entry.path().to_string_lossy().ends_with("_block_index.bin") {
                fs::hard_link(entry.path(), target).unwrap();
            }
        }
        Self::in_dir(dir)
    }
}

/// Real embeddings: point `i` gets row `i`, queries take rows past the points.
fn vectors() -> ArrayView2<'static, f32> {
    static MMAP: LazyLock<Mmap> = LazyLock::new(|| {
        let path = dataset::Dataset::ArxivTitles384
            .download()
            .unwrap()
            .join("vectors.npy");
        unsafe { Mmap::map(&fs::File::open(path).unwrap()) }.unwrap()
    });
    let vectors = ArrayView2::view_npy(&MMAP).unwrap();
    assert!(vectors.nrows() > NUM_POINTS);
    vectors
}

/// Ids are a permutation of the storage order, as with random ids.
fn build_segment(index: Indexes) -> SegmentFiles {
    let all = index == Indexes::Plain {};
    let name = if all { "plain" } else { "hnsw" };
    let dir = build_once(
        cache_path!("{name}-{NUM_POINTS}-{}", fixture_hash()),
        |dir| {
            let schemas = schemas()
                .into_iter()
                .filter(|(field, _)| all || HNSW_FIELDS.contains(field))
                .map(|(field, schema)| (field, parse(schema)));
            let vectors = vectors();
            let points = (0..NUM_POINTS).map(|i| {
                let id = PointIdType::from(position(i) as u64 + 1);
                (id, vectors.row(i).to_slice().unwrap(), payload(i))
            });
            fs::create_dir_all(dir).unwrap();
            let dim = vectors.ncols();
            build_immutable_segment(dir, index, dim, Distance::Cosine, points, schemas);
        },
    );
    SegmentFiles::in_dir(dir)
}

/// Changes with the schemas and the payloads, so a cache of another fixture is not reused.
fn fixture_hash() -> String {
    let payloads: Vec<_> = (0..NUM_POINTS).step_by(9973).map(payload).collect();
    let fixture = json!({"schemas": schemas(), "hnsw": HNSW_FIELDS, "payloads": payloads});
    let mut hasher = DefaultHasher::new();
    fixture.to_string().hash(&mut hasher);
    format!("{:08x}", hasher.finish() as u32)
}

/// The fields indexed next to an HNSW index: links per indexed value dominate its build time.
const HNSW_FIELDS: [&str; 6] = ["dup", "geo", "hot", "rare", "ts", "zipf"];

fn schemas() -> Vec<(&'static str, Value)> {
    let integer = |lookup: bool, range: bool| json!({"type": "integer", "lookup": lookup, "range": range, "memory": "cold"});
    let keyword = json!({"type": "keyword", "memory": "cold"});
    vec![
        ("dup", integer(true, true)),
        ("empty", keyword.clone()),
        ("flag", json!({"type": "bool", "memory": "cold"})),
        ("float", json!({"type": "float", "memory": "cold"})),
        ("geo", json!({"type": "geo", "memory": "cold"})),
        ("geo_dense", json!({"type": "geo", "memory": "cold"})),
        ("hot", keyword.clone()),
        (
            "items[].k",
            json!({"type": "keyword", "nested": "items[]", "memory": "cold"}),
        ),
        (
            "items[].n",
            json!({"type": "integer", "nested": "items[]", "memory": "cold"}),
        ),
        ("kw", keyword.clone()),
        ("long", keyword.clone()),
        ("lookup_only", integer(true, false)),
        ("multi", integer(true, true)),
        ("num", integer(false, true)),
        (
            "path",
            json!({"type": "keyword", "prefix": true, "memory": "cold"}),
        ),
        ("perm", integer(false, true)),
        ("rare", json!({"type": "bool", "memory": "cold"})),
        ("ratio", json!({"type": "float", "memory": "cold"})),
        ("sparse", keyword.clone()),
        ("tags", keyword.clone()),
        (
            "text",
            json!({"type": "text", "phrase_matching": true, "scoring": true, "memory": "cold"}),
        ),
        ("ts", json!({"type": "datetime", "memory": "cold"})),
        ("uuid", json!({"type": "uuid", "memory": "cold"})),
        ("zipf", keyword),
    ]
}

fn position(i: usize) -> usize {
    i * 7919 % NUM_POINTS
}

/// Each field crosses a threshold or a code path of its index, except the plain `ratio` and
/// `flag`; `plain` is not indexed.
fn payload(i: usize) -> Value {
    let position = position(i);
    let mut payload = json!({
        "num": i,
        "perm": position,
        "kw": keyword(i),
        // One value in 99% of points, the rest distinct
        "hot": if i.is_multiple_of(100) { keyword(i) } else { "hot".into() },
        "uuid": uuid(i),
        "tags": (0..=i % 20).map(|j| keyword((i * 31 + j * 997) % 10_000)).collect::<Vec<_>>(),
        "path": format!("a{}/b{}/c{i}", i % 10, i % 1000),
        "dup": i % 10,
        "lookup_only": i % 1000,
        "multi": multi(i),
        "float": FLOATS[i % FLOATS.len()],
        "ratio": (i * 104_729 % NUM_POINTS) as f64 / NUM_POINTS as f64,
        "flag": ((i * 2_654_435_761) >> 31) & 1 == 0,
        "ts": timestamp(i),
        "rare": i.is_multiple_of(10_000),
        "geo": {
            "lon": (position % GEO_COLUMNS) as f64 * 0.01,
            "lat": (position / GEO_COLUMNS) as f64 * 0.01,
        },
        "geo_dense": geo_dense(i),
        "text": text(i),
        "items": (0..=i % 20).map(|j| json!({"k": keyword((i + j) % 50), "n": j})).collect::<Vec<_>>(),
        "plain": keyword(i % 100),
        "zipf": zipf(zipf_rank(i)),
    });
    let object = payload.as_object_mut().unwrap();
    if i.is_multiple_of(100) {
        object.insert("sparse".into(), json!(keyword(i)));
    }
    if i.is_multiple_of(10) {
        object.insert("long".into(), json!(long(i / 10 % 1000)));
    }
    let empty = match i % 5 {
        0 => Some(json!("")),
        1 => Some(json!([])),
        2 => Some(Value::Null),
        3 => None,
        _ => Some(json!("v")),
    };
    if let Some(empty) = empty {
        object.insert("empty".into(), empty);
    }
    payload
}

fn long(i: usize) -> String {
    format!("{i:01024}")
}

/// 1–50 values, with the extremes, negatives and zero.
fn multi(i: usize) -> Vec<i64> {
    match i % 4 {
        0 => vec![i64::MIN, i64::MAX],
        1 => vec![-(i as i64), 0],
        _ => (0..1 + i % 50).map(|j| (i * 50 + j) as i64).collect(),
    }
}

/// 90% within one day, in three time zones; the rest over ten years.
fn timestamp(i: usize) -> String {
    if i.is_multiple_of(10) {
        return format!(
            "{}-{:02}-{:02}T00:00:00Z",
            2016 + i / 10 % 10,
            1 + i % 12,
            1 + i % 28
        );
    }
    let second = i % 86_400;
    let (hour, minute, second) = (second / 3600, second / 60 % 60, second % 60);
    format!("2026-06-01T{hour:02}:{minute:02}:{second:02}+0{}:00", i % 3)
}

/// 99% within a 7 × 10 km cluster; the rest at the poles and the antimeridian.
fn geo_dense(i: usize) -> Value {
    if i.is_multiple_of(100) {
        return json!([
            {"lon": 180.0, "lat": 90.0},
            {"lon": -180.0, "lat": -90.0},
            {"lon": 179.9999, "lat": 0.0},
            {"lon": -179.9999, "lat": 0.0},
        ]);
    }
    let lon = CLUSTER_LON + (i % 100) as f64 * 0.001;
    let lat = CLUSTER_LAT + (i / 100 % 100) as f64 * 0.0009;
    json!({"lon": lon, "lat": lat})
}

/// 50 tokens with a skew toward `w1`, after a leading `the` in 90% of documents.
fn text(i: usize) -> String {
    let tokens = (0..50).map(|k| {
        let n = (i * 2_654_435_761 + k * 40_503) % 1000;
        format!("w{}", 1000 / (n + 1))
    });
    let the = (!i.is_multiple_of(10)).then(|| "the".to_string());
    the.into_iter().chain(tokens).collect::<Vec<_>>().join(" ")
}

/// Zipf with s = 1 over the values, spread over the segment by [`position`].
fn zipf_rank(i: usize) -> usize {
    zipf_ends().partition_point(|&end| end <= position(i)) + 1
}

fn zipf_ends() -> &'static [usize] {
    static ENDS: LazyLock<Vec<usize>> = LazyLock::new(|| {
        let harmonic: f64 = (1..=ZIPF_VALUES).map(|rank| 1.0 / rank as f64).sum();
        let mut sum = 0.0;
        (1..=ZIPF_VALUES)
            .map(|rank| {
                sum += NUM_POINTS as f64 / (rank as f64 * harmonic);
                sum.round() as usize
            })
            .collect()
    });
    &ENDS
}
