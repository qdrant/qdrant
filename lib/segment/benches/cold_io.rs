//! Prints remote rounds and requests of queries on a cold read-only segment, see [`ColdFs`].

use std::ops::RangeBounds;
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::ambient;
use common::types::DeferredBehavior;
use fs_err as fs;
use ordered_float::OrderedFloat;
use segment::data_types::facets::FacetParams;
use segment::data_types::order_by::OrderBy;
use segment::data_types::query_context::QueryContext;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use segment::entry::{ReadSegmentEntry as _, StorageSegmentEntry as _};
use segment::fixtures::cold_fs_fixtures::{ColdFile, ColdFs};
use segment::fixtures::segment_fixtures::build_immutable_segment;
use segment::index::PayloadIndexRead as _;
use segment::index::field_index::PayloadFieldIndexRead as _;
use segment::index::field_index::full_text_index::Bm25Params;
use segment::json_path::JsonPath;
use segment::segment::Segment;
use segment::segment::read_only::ReadOnlySegment;
use segment::types::{
    Condition, FieldCondition, Filter, GeoPoint, GeoRadius, HasIdCondition, HnswConfig, Indexes,
    Match, Nested, NestedCondition, PointIdType, Range, WithPayload,
};
use serde_json::json;
use tempfile::{Builder, TempDir};

const NUM_POINTS: usize = 100_000;
/// The geo grid is 5° × 2°, 0.01° apart.
const GEO_COLUMNS: usize = 500;

type ColdSegment = ReadOnlySegment<ColdFile>;

fn main() {
    let _scope = ambient::test_guard();
    let (_dir, segment) = build_cold_segment(Indexes::Plain {});
    bench_open(&segment);
    field_conditions(&segment);
    point_checks(&segment);
    nested_condition(&segment);
    filtered_hnsw();

    println!("# as built before the block-index sidecars");
    for entry in walkdir::WalkDir::new(segment.data_path()) {
        let path = entry.unwrap().into_path();
        if path.to_string_lossy().ends_with("_block_index.bin") {
            fs::remove_file(path).unwrap();
        }
    }
    bench_open(&segment);
    field_conditions(&segment);
}

/// Opens `segment` over a fresh cache, then prints what `query` counts and costs.
fn bench(segment: &Segment, name: &str, query: impl FnOnce(&ColdSegment) -> usize) {
    let path = segment.data_path();
    let cold = ColdFs::new(&path);
    let read_only = ColdSegment::open(&cold.fs, &path, segment.uuid, None, None).unwrap();
    let (count, cost) = cold.measure(|| query(&read_only));
    println!("{name}: {count} results; {cost}");
}

fn bench_open(segment: &Segment) {
    let path = segment.data_path();
    let cold = ColdFs::new(&path);
    let is_stopped = AtomicBool::new(false);
    let (staged, wave) = cold.measure(|| {
        let staged =
            ColdSegment::schedule_open(&cold.fs, &path, segment.uuid, None, None, &is_stopped)
                .unwrap();
        futures::executor::block_on(staged.wait());
        staged
    });
    let (_, rest) = cold.measure(|| staged.finish(&cold.fs).unwrap());
    println!("open wave: {wave}; rest: {rest}");
}

fn must(condition: FieldCondition) -> Filter {
    Filter::new_must(Condition::Field(condition))
}

fn num(range: impl RangeBounds<f64>) -> FieldCondition {
    let range = Range::from_bounds_float(range);
    FieldCondition::new_range(JsonPath::new("num"), range)
}

fn kw(r#match: Match) -> FieldCondition {
    FieldCondition::new_match(JsonPath::new("kw"), r#match)
}

fn geo_radius(radius: f64) -> FieldCondition {
    let center = GeoPoint::new_unchecked(2.5, 1.0);
    let radius = OrderedFloat(radius);
    FieldCondition::new_geo_radius(JsonPath::new("geo"), GeoRadius { center, radius })
}

fn keyword(i: usize) -> String {
    format!("k{i:04}")
}

fn first_8_keywords() -> Vec<String> {
    (0..8).map(keyword).collect()
}

/// The numbers of the multi-keyword conditions vary by a block or two per fixture build.
fn field_conditions(segment: &Segment) {
    let flag = || JsonPath::new("flag");
    let conditions = [
        ("numeric range 2%", num(50_000.0..52_000.0)),
        ("keyword match", kw(keyword(7).into())),
        ("match any 8", kw(first_8_keywords().into())),
        (
            "match except 8",
            kw(Match::Except(first_8_keywords().into())),
        ),
        ("geo radius", geo_radius(20_000.0)),
        // A flags file is at least 1 MiB in release, far smaller in debug (`MINIMAL_MMAP_SIZE`).
        ("bool match", FieldCondition::new_match(flag(), true.into())),
        ("is null", FieldCondition::new_is_null(flag(), true)),
    ];
    for (name, condition) in &conditions {
        for call in [Call::Estimate, Call::IndexFilter, Call::QueryPoints] {
            bench(segment, &format!("{name}, {call:?}"), |segment| {
                call.run(segment, condition)
            });
        }
    }
}

#[derive(Debug)]
enum Call {
    Estimate,
    IndexFilter,
    QueryPoints,
}

impl Call {
    fn run(&self, segment: &ColdSegment, condition: &FieldCondition) -> usize {
        let filter = must(condition.clone());
        segment.with_view(|view| match self {
            Self::Estimate => {
                view.payload_index()
                    .estimate_cardinality(&filter)
                    .unwrap()
                    .exp
            }
            Self::IndexFilter => view.payload_index().field_indexes()[&condition.key]
                .iter()
                .find_map(|index| index.filter(condition).unwrap())
                .unwrap()
                .count(),
            Self::QueryPoints => view
                .payload_index()
                .query_points(&filter, &AtomicBool::new(false))
                .unwrap()
                .len(),
        })
    }
}

/// Reads that check a cold condition point by point.
fn point_checks(segment: &Segment) {
    println!("# point checks");
    let is_stopped = AtomicBool::new(false);
    let visible = DeferredBehavior::VisibleOnly;
    let half = must(num(..50_000.0));

    // The radius covers every point.
    let ids: AHashSet<PointIdType> = (0..1000u64).map(|i| (i * 97 + 1).into()).collect();
    let ids = Condition::HasId(HasIdCondition::from(ids));
    let ids_in_radius = must(geo_radius(500_000.0)).merge_owned(Filter::new_must(ids));
    bench(segment, "query_points, 1000 ids in geo radius", |segment| {
        segment.with_view(|view| {
            let points = view
                .payload_index()
                .query_points(&ids_in_radius, &is_stopped);
            points.unwrap().len()
        })
    });

    bench(segment, "scroll 10, num < 50000", |segment| {
        segment.with_view(|view| {
            let page = view.read_filtered(None, Some(10), Some(&half), &is_stopped, visible);
            page.unwrap().len()
        })
    });

    // Sampling and the facet draw unseeded, so their numbers vary.
    bench(segment, "sample 10, num < 50000", |segment| {
        segment.with_view(|view| {
            let sample = view.read_random_filtered(10, Some(&half), &is_stopped);
            sample.unwrap().len()
        })
    });

    let facet = FacetParams {
        key: JsonPath::new("kw"),
        limit: 10,
        filter: Some(half.clone()),
        exact: false,
    };
    bench(segment, "facet kw, num < 50000", |segment| {
        segment.with_view(|view| view.approximate_facet(&facet, &is_stopped).unwrap().len())
    });

    let order_by = OrderBy {
        key: JsonPath::new("perm"),
        direction: None,
        start_from: None,
    };
    for (name, filter) in [
        ("no filter", None),
        (
            "not kw k0007",
            Some(Filter::new_must_not(Condition::Field(
                kw(keyword(7).into()),
            ))),
        ),
        (
            "kw except 8",
            Some(must(kw(Match::Except(first_8_keywords().into())))),
        ),
    ] {
        bench(segment, &format!("order_by perm 10, {name}"), |segment| {
            segment.with_view(|view| {
                let filter = filter.as_ref();
                let page =
                    view.read_ordered_filtered(Some(10), filter, &order_by, &is_stopped, visible);
                page.unwrap().len()
            })
        });
    }

    bench(segment, "BM25 10, num < 50000", |segment| {
        let field = JsonPath::new("text");
        let terms = ["w1".to_string()];
        let mut query_context = QueryContext::new(usize::MAX, ambient::current());
        query_context.init_text_stats(&field, None, terms.iter().cloned());
        segment.fill_query_context(&mut query_context).unwrap();
        let scored = segment.score_bm25(
            &field,
            &terms,
            Bm25Params::default(),
            &WithPayload::from(false),
            &false.into(),
            Some(&half),
            10,
            &query_context.get_segment_query_context(),
        );
        scored.unwrap().len()
    });
}

/// A nested condition checked on the candidates of another condition.
fn nested_condition(segment: &Segment) {
    println!("# nested");
    let shop = FieldCondition::new_match(JsonPath::new("shop"), "s0".to_string().into());
    let nested_shop = Condition::Nested(NestedCondition::new(Nested {
        key: JsonPath::new("offers"),
        filter: must(shop),
    }));
    let filter = must(num(50_000.0..52_000.0)).merge_owned(Filter::new_must(nested_shop));
    bench(
        segment,
        "query_points, numeric range 2% and nested shop",
        |segment| {
            segment.with_view(|view| {
                let points = view
                    .payload_index()
                    .query_points(&filter, &AtomicBool::new(false));
                points.unwrap().len()
            })
        },
    );
}

/// The graph's random levels make the numbers vary per build.
fn filtered_hnsw() {
    println!("# filtered HNSW");
    let (_dir, segment) = build_cold_segment(Indexes::Hnsw(HnswConfig {
        ef_construct: Some(64),
        full_scan_threshold: 1,
        ..HnswConfig::default()
    }));
    let filter = must(geo_radius(20_000.0));
    let query = QueryVector::Nearest(VectorInternal::Dense(vec![1.0, 0.5]));
    bench(&segment, "nearest 10, geo radius", |segment| {
        let query_context = QueryContext::new(usize::MAX, ambient::current());
        let found = segment.search_batch(
            DEFAULT_VECTOR_NAME,
            &[&query],
            &WithPayload::from(false),
            &false.into(),
            Some(&filter),
            10,
            None,
            &query_context.get_segment_query_context(),
        );
        found.unwrap()[0].len()
    });
}

/// Ids and geo positions are a permutation of the storage order, as with random ids.
/// With an HNSW `index` only `geo` is indexed: links per indexed field dominate its build time.
fn build_cold_segment(index: Indexes) -> (TempDir, Segment) {
    let points = (0..NUM_POINTS).map(|i| {
        let position = i * 7919 % NUM_POINTS;
        let payload = json!({
            "num": i,
            "perm": position,
            "kw": keyword(i),
            "text": format!("w{} w{}", i % 10, i % 7),
            "flag": i.is_multiple_of(3),
            "offers": (0..3).map(|k| json!({"shop": format!("s{}", (i + k * 7) % 100)})).collect::<Vec<_>>(),
            "geo": {
                "lon": (position % GEO_COLUMNS) as f64 * 0.01,
                "lat": (position / GEO_COLUMNS) as f64 * 0.01,
            },
        });
        (PointIdType::from(position as u64 + 1), payload)
    });
    let range = json!({"type": "integer", "lookup": false, "range": true, "memory": "cold"});
    let schemas = [
        ("num", range.clone()),
        ("perm", range),
        ("kw", json!({"type": "keyword", "memory": "cold"})),
        (
            "text",
            json!({"type": "text", "scoring": true, "memory": "cold"}),
        ),
        ("flag", json!({"type": "bool", "memory": "cold"})),
        (
            "offers[].shop",
            json!({"type": "keyword", "nested": "offers[]", "memory": "cold"}),
        ),
        ("geo", json!({"type": "geo", "memory": "cold"})),
    ];
    let all = index == Indexes::Plain {};
    let schemas = schemas
        .into_iter()
        .filter(|(field, _)| all || *field == "geo")
        .map(|(field, schema)| (field, serde_json::from_value(schema).unwrap()));
    let dir = Builder::new().prefix("cold_io").tempdir().unwrap();
    let segment = build_immutable_segment(dir.path(), index, points, schemas);
    (dir, segment)
}
