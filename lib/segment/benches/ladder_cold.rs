//! Recall and remote IO of the ladder index on a read-only segment read as from an object store.
//!
//! Builds a segment of the first `LADDER_POINTS` rows of an `.npy` matrix (f16 or f32), opens it
//! read-only over a blob file system without a cache, so every read is a remote request, and
//! runs the queries of a `.jsonl` file (one object with a `query` array per line) against it.
//! The truth is an exact scan of the same rows.
//!
//! ```text
//! LADDER_VECTORS=vectors.npy LADDER_QUERIES=tests.jsonl \
//!     cargo bench --profile perf -p segment --bench ladder_cold
//! ```
//!
//! Optional: `LADDER_POINTS` (100000), `LADDER_QUERY_COUNT` (200), `LADDER_TOPS` (`10,100`),
//! `LADDER_SWEEP` (`probe:stage2:rescore,...`, the knobs of
//! [`segment::index::ladder_index::env`]), `LADDER_BASELINE=hnsw` to build HNSW instead,
//! `LADDER_ID_TRACKER=cold` for the disk-resident id tracker of the serverless mode.
//!
//! With `LADDER_S3_BUCKET` set, the segment is also uploaded under `LADDER_S3_PREFIX`
//! (`ladder-bench`) and queried from there: `LADDER_S3_REGION`, `LADDER_S3_ENDPOINT` (for an
//! S3-compatible server), `LADDER_S3_EXPRESS=1` for a directory bucket, credentials from the
//! AWS default chain. The uploaded objects are deleted at the end unless `LADDER_S3_KEEP=1`.

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Read as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::ambient::hw::HwMetric;
use common::ambient::{self, AmbientContext};
use common::flags::FeatureFlags;
use common::universal_io::UniversalReadFs as _;
use fs_err as fs;
use io_bridge::{BlobFile, BlobFs, BridgeRuntime, LocalSource, RemoteIoStats};
use io_bridge_object_store::backends::aws::{AwsConfig, AwsCredentials};
use io_bridge_object_store::{BlobBackend as _, ObjectStoreSource};
use object_store::ObjectStoreExt as _;
use object_store::aws::AmazonS3;
use object_store::path::Path as ObjectPath;
use rayon::prelude::*;
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::query_context::QueryContext;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use segment::entry::{ReadSegmentEntry as _, SegmentEntry as _, StorageSegmentEntry as _};
use segment::fixtures::cold_fs_fixtures::{ColdFile, ColdFs, RemoteIoCost};
use segment::index::UniversalReadExt;
use segment::index::ladder_index::env::{
    LadderSearchKnobs, search_knobs, set_search_knobs_for_test, with_ladder_enabled,
};
use segment::segment::Segment;
use segment::segment::read_only::ReadOnlySegment;
use segment::segment_constructor::build_segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::types::{
    Distance, HnswConfig, HnswGlobalConfig, Indexes, Memory, PointIdType, SegmentConfig,
    VectorDataConfig, VectorStorageType, WithPayload,
};
use tempfile::Builder;

type RemoteSegment = ReadOnlySegment<BlobFile<LocalSource>>;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("cannot parse {name}={value}")),
        Err(_) => default,
    }
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 16];
    let (chunks_a, rest_a) = a.as_chunks::<16>();
    let (chunks_b, rest_b) = b.as_chunks::<16>();
    for (x, y) in chunks_a.iter().zip(chunks_b) {
        for i in 0..16 {
            acc[i] += x[i] * y[i];
        }
    }
    acc.iter().sum::<f32>() + rest_a.iter().zip(rest_b).map(|(x, y)| x * y).sum::<f32>()
}

/// The first `rows` rows of a C-ordered two-dimensional `.npy` of `<f2` or `<f4`.
fn read_npy(path: &Path, rows: usize) -> (usize, Vec<f32>) {
    let mut file = fs::File::open(path).unwrap();
    let mut preamble = [0u8; 10];
    file.read_exact(&mut preamble).unwrap();
    assert_eq!(&preamble[..6], b"\x93NUMPY", "not an .npy file");
    let header_len = match preamble[6] {
        1 => usize::from(u16::from_le_bytes([preamble[8], preamble[9]])),
        _ => {
            let mut rest = [0u8; 2];
            file.read_exact(&mut rest).unwrap();
            u32::from_le_bytes([preamble[8], preamble[9], rest[0], rest[1]]) as usize
        }
    };
    let mut header = vec![0u8; header_len];
    file.read_exact(&mut header).unwrap();
    let header = String::from_utf8(header).unwrap();
    let element_bytes = if header.contains("'<f2'") {
        2
    } else if header.contains("'<f4'") {
        4
    } else {
        panic!("unsupported .npy element type: {header}");
    };
    assert!(header.contains("'fortran_order': False"), "{header}");
    let shape = header.split_once("'shape': (").unwrap().1;
    let shape = shape.split_once(')').unwrap().0;
    let shape: Vec<usize> = shape
        .split(',')
        .filter_map(|part| part.trim().parse().ok())
        .collect();
    let [total_rows, dim] = shape[..] else {
        panic!("expected a two-dimensional .npy, got {shape:?}");
    };
    assert!(rows <= total_rows, "{rows} rows asked, {total_rows} stored");

    let mut bytes = vec![0u8; rows * dim * element_bytes];
    file.read_exact(&mut bytes).unwrap();
    let vectors = match element_bytes {
        2 => bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| half::f16::from_le_bytes(*chunk).to_f32())
            .collect(),
        _ => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect(),
    };
    (dim, vectors)
}

fn read_queries(path: &Path, count: usize, dim: usize) -> Vec<Vec<f32>> {
    let reader = BufReader::new(fs::File::open(path).unwrap());
    reader
        .lines()
        .take(count)
        .map(|line| {
            let value: serde_json::Value = serde_json::from_str(&line.unwrap()).unwrap();
            let query: Vec<f32> = serde_json::from_value(value["query"].clone()).unwrap();
            assert_eq!(query.len(), dim);
            query
        })
        .collect()
}

/// The `top` rows with the largest dot product, per query.
fn exact_top(vectors: &[f32], dim: usize, queries: &[Vec<f32>], top: usize) -> Vec<Vec<u64>> {
    queries
        .par_iter()
        .map(|query| {
            let mut scored: Vec<(f32, u64)> = vectors
                .chunks_exact(dim)
                .enumerate()
                .map(|(row, vector)| (dot(query, vector), row as u64))
                .collect();
            scored.select_nth_unstable_by(top - 1, |a, b| b.0.total_cmp(&a.0));
            scored.truncate(top);
            scored.into_iter().map(|(_, row)| row).collect()
        })
        .collect()
}

fn build(
    vectors: &[f32],
    dim: usize,
    index: Indexes,
    id_tracker_memory: Option<Memory>,
    segments_path: &Path,
) -> Segment {
    let segment_config = |storage_type, index| SegmentConfig {
        vector_data: HashMap::from([(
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
        id_tracker_memory,
    };

    let source_dir = Builder::new().prefix("ladder_source").tempdir().unwrap();
    let (mut source, _) = build_segment(
        source_dir.path(),
        &segment_config(VectorStorageType::default(), Indexes::Plain {}),
        None,
        true,
    )
    .unwrap();
    for (row, vector) in vectors.chunks_exact(dim).enumerate() {
        let vectors = NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vector.into());
        let point_id = PointIdType::from(row as u64);
        source
            .upsert_point(row as u64 + 1, point_id, vectors)
            .unwrap();
    }

    let temp_dir = Builder::new().prefix("ladder_builder").tempdir().unwrap();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &segment_config(VectorStorageType::Mmap, index),
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&source], &AtomicBool::new(false)).unwrap();
    let segment = builder.build_for_test(segments_path);
    segment.flush(true).unwrap();
    segment
}

fn file_sizes(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut files: Vec<(PathBuf, u64)> = walkdir::WalkDir::new(dir)
        .into_iter()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().is_file())
        .map(|entry| {
            let size = entry.metadata().unwrap().len();
            (entry.path().strip_prefix(dir).unwrap().to_owned(), size)
        })
        .collect();
    files.sort();
    files
}

/// Runs `f` on this thread, with the remote IO it caused.
fn measure<T>(stats: &RemoteIoStats, f: impl FnOnce() -> T) -> (T, RemoteIoCost) {
    let ctx = AmbientContext::new();
    let before = stats.snapshot();
    let result = ctx.measure(f);
    let cost = RemoteIoCost {
        rounds: ctx.hw_data()[HwMetric::RemoteIoRounds],
        requests: stats.snapshot().delta_since(&before),
    };
    (result, cost)
}

fn main() {
    let _scope = ambient::test_guard();
    let vectors_path = PathBuf::from(std::env::var("LADDER_VECTORS").expect("LADDER_VECTORS"));
    let queries_path = PathBuf::from(std::env::var("LADDER_QUERIES").expect("LADDER_QUERIES"));
    let points: usize = env_or("LADDER_POINTS", 100_000);
    let query_count: usize = env_or("LADDER_QUERY_COUNT", 200);
    let tops: Vec<usize> = env_or("LADDER_TOPS", "10,100".to_owned())
        .split(',')
        .map(|top| top.parse().unwrap())
        .collect();
    let baseline_hnsw = std::env::var("LADDER_BASELINE").as_deref() == Ok("hnsw");
    let default_knobs = search_knobs();
    let sweep: Vec<LadderSearchKnobs> = match std::env::var("LADDER_SWEEP") {
        Ok(sweep) => sweep
            .split(',')
            .map(|knobs| {
                let parts: Vec<usize> = knobs.split(':').map(|p| p.parse().unwrap()).collect();
                let [probe_leaves, stage2_factor, rescore_factor] = parts[..] else {
                    panic!("LADDER_SWEEP entry {knobs:?} is not probe:stage2:rescore");
                };
                LadderSearchKnobs {
                    probe_leaves,
                    stage2_factor,
                    rescore_factor,
                }
            })
            .collect(),
        Err(_) => vec![default_knobs],
    };

    let started = Instant::now();
    let (dim, vectors) = read_npy(&vectors_path, points);
    let queries = read_queries(&queries_path, query_count, dim);
    println!(
        "{points} vectors of {dim} dimensions, {} queries, read in {:.1} s",
        queries.len(),
        started.elapsed().as_secs_f64(),
    );

    let started = Instant::now();
    let max_top = tops.iter().copied().max().unwrap();
    let truth = exact_top(&vectors, dim, &queries, max_top);
    println!(
        "exact top {max_top} in {:.1} s",
        started.elapsed().as_secs_f64()
    );

    let started = Instant::now();
    let segments_dir = Builder::new().prefix("ladder_cold").tempdir().unwrap();
    let index = Indexes::Hnsw(HnswConfig::default());
    let id_tracker_memory = match std::env::var("LADDER_ID_TRACKER").as_deref() {
        Ok("cold") => Some(Memory::Cold),
        Ok("pinned") => Some(Memory::Pinned),
        Ok(other) => panic!("LADDER_ID_TRACKER={other}: expected cold or pinned"),
        Err(_) => None,
    };
    let segment = if baseline_hnsw {
        build(&vectors, dim, index, id_tracker_memory, segments_dir.path())
    } else {
        with_ladder_enabled(|| build(&vectors, dim, index, id_tracker_memory, segments_dir.path()))
    };
    println!(
        "segment built in {:.1} s (source segment and index)",
        started.elapsed().as_secs_f64(),
    );
    let path = segment.data_path();
    let mut total_bytes = 0;
    for (file, size) in file_sizes(&path) {
        total_bytes += size;
        println!("  {size:>12} B  {}", file.display());
    }
    println!("  {total_bytes:>12} B  total");

    let run = Run {
        vectors: &vectors,
        dim,
        queries: &queries,
        truth: &truth,
        tops: &tops,
        sweep: &sweep,
    };

    println!("# local files as the remote, no cache: every read is a request");
    let stats = RemoteIoStats::default();
    let blob_fs = BlobFs::new(LocalSource, BridgeRuntime::global()).with_stats(stats.clone());
    let (remote, open_cost) = measure(&stats, || {
        RemoteSegment::open(&blob_fs, &path, segment.uuid, None, None).unwrap()
    });
    println!("open: {open_cost}");
    run.queries(&remote, &stats);
    drop(remote);

    println!("# local files as the remote, through a fresh disk cache: first query after open");
    for knobs in &sweep {
        set_search_knobs_for_test(*knobs);
        for &top in &tops {
            let cold = ColdFs::new(&path);
            let cached =
                ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None)
                    .unwrap();
            let (found, cost) = cold.measure(|| search(&cached, &queries[0], top));
            println!(
                "{} | {top} | {} found | {cost}",
                knobs_label(knobs),
                found.len()
            );
        }
    }

    if let Ok(bucket) = std::env::var("LADDER_S3_BUCKET") {
        run_s3(&run, bucket, &path, &segment);
    }
}

struct Run<'a> {
    vectors: &'a [f32],
    dim: usize,
    queries: &'a [Vec<f32>],
    /// Unordered exact results for the largest top.
    truth: &'a [Vec<u64>],
    tops: &'a [usize],
    sweep: &'a [LadderSearchKnobs],
}

fn knobs_label(knobs: &LadderSearchKnobs) -> String {
    let LadderSearchKnobs {
        probe_leaves,
        stage2_factor,
        rescore_factor,
    } = knobs;
    format!("{probe_leaves}:{stage2_factor}:{rescore_factor}")
}

fn search<S: UniversalReadExt + 'static>(
    segment: &ReadOnlySegment<S>,
    query: &[f32],
    top: usize,
) -> Vec<PointIdType> {
    let query = QueryVector::Nearest(VectorInternal::Dense(query.to_vec()));
    let query_context = QueryContext::new(usize::MAX, ambient::current());
    let found = segment
        .search_batch(
            DEFAULT_VECTOR_NAME,
            &[&query],
            &WithPayload::from(false),
            &false.into(),
            None,
            top,
            None,
            &query_context.get_segment_query_context(),
        )
        .unwrap()
        .pop()
        .unwrap();
    found.into_iter().map(|point| point.id).collect()
}

impl Run<'_> {
    /// The exact `top` of query `index`: the best of its unordered truth.
    fn expected(&self, index: usize, top: usize) -> Vec<PointIdType> {
        let dim = self.dim;
        let mut scored: Vec<(f32, u64)> = self.truth[index]
            .iter()
            .map(|&row| {
                let vector = &self.vectors[row as usize * dim..(row as usize + 1) * dim];
                (dot(&self.queries[index], vector), row)
            })
            .collect();
        scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
        scored.truncate(top);
        scored.into_iter().map(|(_, row)| row.into()).collect()
    }

    /// Every query against `segment`, per knob set and top: recall and the remote IO per query.
    fn queries<S: UniversalReadExt + 'static>(
        &self,
        segment: &ReadOnlySegment<S>,
        stats: &RemoteIoStats,
    ) {
        println!("probe:stage2:rescore | top | recall | requests | bytes | ms p50 | ms p99");
        for knobs in self.sweep {
            set_search_knobs_for_test(*knobs);
            for &top in self.tops {
                let mut recall = 0.0;
                let mut requests = 0;
                let mut bytes = 0;
                let mut first_cost = None;
                let mut millis: Vec<f64> = Vec::with_capacity(self.queries.len());
                for (index, query) in self.queries.iter().enumerate() {
                    let started = Instant::now();
                    let (found, cost) = measure(stats, || search(segment, query, top));
                    millis.push(started.elapsed().as_secs_f64() * 1000.0);
                    let expected = self.expected(index, top);
                    let hits = found.iter().filter(|id| expected.contains(id)).count();
                    recall += hits as f64 / top as f64;
                    let total = cost.requests.total();
                    requests += total.started;
                    bytes += total.bytes;
                    first_cost.get_or_insert(cost);
                }
                let n = self.queries.len() as f64;
                millis.sort_unstable_by(f64::total_cmp);
                let p50 = millis[millis.len() / 2];
                let p99 = millis[(millis.len() * 99 / 100).min(millis.len() - 1)];
                println!(
                    "{} | {top} | {:.4} | {:.1} | {:.0} | {p50:.2} | {p99:.2}",
                    knobs_label(knobs),
                    recall / n,
                    requests as f64 / n,
                    bytes as f64 / n,
                );
                if let Some(cost) = first_cost {
                    println!("  first query: {cost}");
                }
            }
        }
    }
}

/// Uploads the segment directory `path` to the bucket and queries it from there.
fn run_s3(run: &Run<'_>, bucket: String, path: &Path, segment: &Segment) {
    let aws_config = AwsConfig {
        bucket,
        region: std::env::var("LADDER_S3_REGION").ok(),
        endpoint: std::env::var("LADDER_S3_ENDPOINT").ok(),
        s3_express: std::env::var("LADDER_S3_EXPRESS").as_deref() == Ok("1"),
        native_append: false,
        credentials: AwsCredentials::Default,
    };
    let prefix = env_or("LADDER_S3_PREFIX", "ladder-bench".to_owned());
    let key_prefix = format!("{prefix}/{}", segment.uuid);

    let store = AmazonS3::build_store(&aws_config).expect("build S3 store");
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    let started = Instant::now();
    let mut keys = Vec::new();
    runtime.block_on(async {
        for (file, _) in file_sizes(path) {
            let key = format!("{key_prefix}/{}", file.to_string_lossy().replace('\\', "/"));
            let bytes = fs::read(path.join(&file)).unwrap();
            store
                .put(
                    &ObjectPath::from(key.as_str()),
                    bytes::Bytes::from(bytes).into(),
                )
                .await
                .expect("upload segment file");
            keys.push(key);
        }
    });
    println!(
        "# S3: {} objects uploaded under {key_prefix} in {:.1} s",
        keys.len(),
        started.elapsed().as_secs_f64(),
    );

    let stats = RemoteIoStats::default();
    let blob_fs = BlobFs::<ObjectStoreSource<AmazonS3>>::from_context(aws_config)
        .expect("blob fs")
        .with_stats(stats.clone());
    let started = Instant::now();
    let (remote, open_cost) = measure(&stats, || {
        ReadOnlySegment::<BlobFile<ObjectStoreSource<AmazonS3>>>::open(
            &blob_fs,
            Path::new(&key_prefix),
            segment.uuid,
            None,
            None,
        )
        .expect("read-only open over S3")
    });
    println!(
        "open: {open_cost}; {:.0} ms",
        started.elapsed().as_secs_f64() * 1000.0,
    );
    run.queries(&remote, &stats);
    drop(remote);

    if std::env::var("LADDER_S3_KEEP").as_deref() != Ok("1") {
        runtime.block_on(async {
            for key in &keys {
                store
                    .delete(&ObjectPath::from(key.as_str()))
                    .await
                    .expect("delete uploaded object");
            }
        });
        println!("# S3: {} uploaded objects deleted", keys.len());
    }
}
