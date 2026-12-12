//! Benchmark of filtered search on an optimized segment without payload links: recall and latency
//! per filter selectivity, `ef`, ACORN on or off, warm or cold storage. Not run by default.
//!
//! cargo test --release -p segment --test integration filtered_planner_bench -- --ignored --nocapture
//!
//! Env:
//! - `FPB_VECTORS`: npy file of f32 vectors `[n, dim]` (e.g. vector-db-benchmark `cohere-wiki-1m`)
//! - `FPB_QUERIES`: jsonl with a `"query"` vector per line
//! - `FPB_N` (all), `FPB_NQ` (200), `FPB_EFS` (`16,64,256`), `FPB_TOP` (10)
//! - `FPB_THRESHOLD_POINTS`: full scan threshold in points (default `n / 10_800`, the ratio of a
//!   27M-point segment to the default threshold for 1024d vectors)
//! - `FPB_PAYLOAD_M` (0), `FPB_QUANT` (`none` or `sq8`, in RAM)
//! - `FPB_COLD=1`: vectors and payload index stay on disk (`Mmap`, `on_disk`); with `FPB_DROP=1`
//!   the page cache is dropped before every query (needs root)
//! - `FPB_OUT`: csv path
#![allow(deprecated)]

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::TelemetryDetail;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::index::{IntegerIndexParams, IntegerIndexType};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use segment::entry::entry_point::SegmentEntry;
use segment::index::{PayloadIndex, VectorIndexRead};
use segment::json_path::JsonPath;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    AcornSearchParams, Condition, Distance, FieldCondition, Filter, HnswConfig, HnswGlobalConfig,
    Indexes, Match, PayloadFieldSchema, PayloadSchemaParams, QuantizationConfig,
    ScalarQuantization, ScalarQuantizationConfig, ScalarType, SearchParams, SegmentConfig,
    SeqNumberType, ValueVariants, VectorDataConfig, VectorStorageType,
};
use segment::vector_storage::VectorStorageRead;
use tempfile::Builder;
use uuid::Uuid;

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn read_npy(path: &str, limit: usize) -> (usize, Vec<f32>) {
    let bytes = fs_err::read(path).unwrap();
    assert_eq!(&bytes[..6], b"\x93NUMPY");
    let (hlen, off) = if bytes[6] == 1 {
        (u16::from_le_bytes([bytes[8], bytes[9]]) as usize, 10)
    } else {
        (
            u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize,
            12,
        )
    };
    let header = std::str::from_utf8(&bytes[off..off + hlen]).unwrap();
    assert!(header.contains("<f4"), "{header}");
    let shape = &header[header.find("'shape': (").unwrap() + 10..];
    let shape: Vec<usize> = shape[..shape.find(')').unwrap()]
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();
    let (n, dim) = (shape[0].min(limit), shape[1]);
    let data = &bytes[off + hlen..off + hlen + n * dim * 4];
    let v = data
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| f32::from_le_bytes(*c))
        .collect();
    (dim, v)
}

fn read_queries(path: &str, limit: usize) -> Vec<Vec<f32>> {
    let f = std::io::BufReader::new(fs_err::File::open(path).unwrap());
    f.lines()
        .take(limit)
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(&l.unwrap()).unwrap();
            v["query"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_f64().unwrap() as f32)
                .collect()
        })
        .collect()
}

/// (field, number of values): selectivity 1 / values. `FPB_FIELDS=name:values,...` overrides.
const DEFAULT_FIELDS: [(&str, i64); 8] = [
    ("cat10", 10),
    ("cat20", 20),
    ("cat30", 30),
    ("cat50", 50),
    ("cat100", 100),
    ("cat300", 300),
    ("cat1000", 1000),
    ("cat3000", 3000),
];

fn fields() -> Vec<(String, i64)> {
    match std::env::var("FPB_FIELDS") {
        Ok(spec) => spec
            .split(',')
            .map(|f| {
                let (name, values) = f.split_once(':').unwrap();
                (name.to_string(), values.parse().unwrap())
            })
            .collect(),
        Err(_) => DEFAULT_FIELDS
            .iter()
            .map(|&(name, values)| (name.to_string(), values))
            .collect(),
    }
}

/// Make the segment's on-disk data cold: drop its pages from its own mappings (as an optimizer
/// does after a build), then from the page cache.
fn evict(segment: &segment::segment::Segment) {
    segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_storage
        .borrow()
        .clear_cache()
        .unwrap();
    segment.payload_index.borrow().clear_cache().unwrap();
    fs_err::write("/proc/sys/vm/drop_caches", "1").expect("drop page cache (needs root)");
}

#[test]
#[ignore]
fn filtered_planner_bench() {
    let vectors_path = std::env::var("FPB_VECTORS").expect("FPB_VECTORS");
    let queries_path = std::env::var("FPB_QUERIES").expect("FPB_QUERIES");
    let nq: usize = env("FPB_NQ", 200);
    let payload_m: usize = env("FPB_PAYLOAD_M", 0);
    let top: usize = env("FPB_TOP", 10);
    let cold = env("FPB_COLD", 0) == 1;
    let drop_cache = env("FPB_DROP", 0) == 1;
    let quant: String = env("FPB_QUANT", "none".to_string());
    let efs: Vec<usize> = env("FPB_EFS", "16,64,256".to_string())
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    let label: String = env("FPB_LABEL", "run".to_string());

    let fields = fields();
    let (dim, data) = read_npy(&vectors_path, env("FPB_N", usize::MAX));
    let n = data.len() / dim;
    let threshold_points: usize = env("FPB_THRESHOLD_POINTS", (n / 10_800).max(1));
    let full_scan_threshold_kb = (threshold_points * dim * 4).div_ceil(1024);
    let queries = read_queries(&queries_path, nq);
    eprintln!(
        "n={n} dim={dim} nq={} threshold={threshold_points} pts payload_m={payload_m} cold={cold} drop={drop_cache} quant={quant}",
        queries.len()
    );

    let stopped = AtomicBool::new(false);
    let mut rng = StdRng::seed_from_u64(42);
    let base = std::env::var("FPB_DIR").ok();
    let tmp = |prefix: &str| match &base {
        Some(dir) => Builder::new().prefix(prefix).tempdir_in(dir).unwrap(),
        None => Builder::new().prefix(prefix).tempdir().unwrap(),
    };
    let source_dir = tmp("fpb_source");
    let temp_dir = tmp("fpb_temp");
    let segments_dir = tmp("fpb_segments");
    let _scope = ambient::test_guard();

    let mut source = build_simple_segment(source_dir.path(), dim, Distance::Cosine).unwrap();
    let t = Instant::now();
    for (i, v) in data.chunks_exact(dim).enumerate() {
        let idx = (i as u64).into();
        let mut payload = segment::types::Payload::default();
        for (field, values) in &fields {
            payload
                .0
                .insert(field.clone(), rng.random_range(0..*values).into());
        }
        source
            .upsert_point(i as SeqNumberType, idx, only_default_vector(v))
            .unwrap();
        source
            .set_full_payload(i as SeqNumberType, idx, &payload)
            .unwrap();
    }
    drop(data);
    let schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            r#type: IntegerIndexType::Integer,
            lookup: Some(true),
            range: Some(false),
            on_disk: Some(cold),
            ..Default::default()
        }));
    for (field, _) in &fields {
        source
            .payload_index
            .borrow_mut()
            .set_indexed(&JsonPath::new(field), schema.clone())
            .unwrap();
    }
    eprintln!("ingest {:.0}s", t.elapsed().as_secs_f64());

    let hnsw = HnswConfig {
        memory: None,
        m: 16,
        ef_construct: Some(env("FPB_EFC", 128)),
        full_scan_threshold: full_scan_threshold_kb,
        max_indexing_threads: 0,
        on_disk: Some(false),
        payload_m: Some(payload_m),
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };
    let quantization_config = match quant.as_str() {
        "sq8" => Some(QuantizationConfig::Scalar(ScalarQuantization {
            scalar: ScalarQuantizationConfig {
                r#type: ScalarType::Int8,
                quantile: Some(0.99),
                always_ram: Some(true),
                memory: None,
            },
        })),
        _ => None,
    };
    let config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: dim,
                distance: Distance::Cosine,
                storage_type: if cold {
                    VectorStorageType::Mmap
                } else {
                    VectorStorageType::InRamMmap
                },
                index: Indexes::Hnsw(hnsw),
                quantization_config,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let t = Instant::now();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&source], &stopped).unwrap();
    let segment = builder
        .build(
            segments_dir.path(),
            Uuid::new_v4(),
            None,
            true,
            ResourcePermit::dummy(env("FPB_THREADS", 12)),
            &stopped,
            &mut rng,
            ProgressTracker::new_for_test(),
        )
        .unwrap();
    drop(source);
    eprintln!("build {:.0}s", t.elapsed().as_secs_f64());

    let filters: Vec<(String, f64, Vec<Filter>)> = fields
        .iter()
        .map(|(field, values)| {
            let (field, values) = (field.as_str(), *values);
            let fs = (0..queries.len())
                .map(|i| {
                    Filter::new_must(Condition::Field(FieldCondition::new_match(
                        JsonPath::new(field),
                        Match::new_value(ValueVariants::Integer((i as i64 * 7919) % values)),
                    )))
                })
                .collect();
            (field.to_string(), 1.0 / values as f64, fs)
        })
        .collect();
    let qvs: Vec<QueryVector> = queries.iter().map(|q| q.clone().into()).collect();
    let index = segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_index
        .borrow();
    let storage = segment.vector_data[DEFAULT_VECTOR_NAME]
        .vector_storage
        .borrow();
    eprintln!("vector storage cold: {}", storage.is_cold());
    drop(storage);

    // exact ground truth, timed: an exact search scores every match of the filter, as a plain
    // search does without quantization
    let exact = SearchParams {
        exact: true,
        ..Default::default()
    };
    let mut out = fs_err::File::create(env("FPB_OUT", "/tmp/fpb.csv".to_string())).unwrap();
    writeln!(
        out,
        "label,cold,quant,payload_m,field,selectivity,variant,ef,recall,mean_ms,p50_ms,p_plain,p_acorn,p_graph,n_short"
    )
    .unwrap();
    let mut gt: Vec<Vec<Vec<u32>>> = Vec::new();
    for (field, sel, fs) in &filters {
        let mut times = Vec::new();
        let mut g = Vec::new();
        for (q, f) in qvs.iter().zip(fs) {
            if drop_cache {
                evict(&segment);
            }
            let t = Instant::now();
            let r = index
                .search(&[q], Some(f), top, Some(&exact), &Default::default())
                .unwrap();
            times.push(t.elapsed().as_secs_f64() * 1000.0);
            g.push(r[0].iter().map(|p| p.idx).collect::<Vec<_>>());
        }
        gt.push(g);
        times.sort_by(|a, b| a.total_cmp(b));
        let mean = times.iter().sum::<f64>() / times.len() as f64;
        let line = format!(
            "{label},{cold},{quant},{payload_m},{field},{sel},exact,0,1.0000,{mean:.3},{:.3},0,0,0,0",
            times[times.len() / 2]
        );
        eprintln!("{line}");
        writeln!(out, "{line}").unwrap();
    }

    for acorn in [false, true] {
        let variant = if acorn { "acorn" } else { "hnsw" };
        for ((field, sel, fs), gt_f) in filters.iter().zip(&gt) {
            for &ef in &efs {
                let params = SearchParams {
                    hnsw_ef: Some(ef),
                    acorn: acorn.then_some(AcornSearchParams {
                        enable: true,
                        max_selectivity: None,
                    }),
                    ..Default::default()
                };
                let tel0 = index.get_telemetry_data(TelemetryDetail::default());
                let (mut hits, mut total, mut short) = (0usize, 0usize, 0usize);
                let mut times = Vec::new();
                for ((q, f), g) in qvs.iter().zip(fs).zip(gt_f) {
                    if drop_cache {
                        evict(&segment);
                    }
                    let t = Instant::now();
                    let r = &index
                        .search(&[q], Some(f), top, Some(&params), &Default::default())
                        .unwrap()[0];
                    times.push(t.elapsed().as_secs_f64() * 1000.0);
                    if r.len() < g.len() {
                        short += 1;
                    }
                    hits += r.iter().filter(|p| g.contains(&p.idx)).count();
                    total += g.len();
                }
                let tel = index.get_telemetry_data(TelemetryDetail::default());
                times.sort_by(|a, b| a.total_cmp(b));
                let mean = times.iter().sum::<f64>() / times.len() as f64;
                let line = format!(
                    "{label},{cold},{quant},{payload_m},{field},{sel},{variant},{ef},{:.4},{mean:.3},{:.3},{},{},{},{short}",
                    hits as f64 / total.max(1) as f64,
                    times[times.len() / 2],
                    tel.filtered_small_cardinality.count - tel0.filtered_small_cardinality.count,
                    tel.filtered_acorn.count - tel0.filtered_acorn.count,
                    tel.filtered_large_cardinality.count - tel0.filtered_large_cardinality.count,
                );
                eprintln!("{line}");
                writeln!(out, "{line}").unwrap();
            }
        }
    }
}
