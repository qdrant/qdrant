//! `Segment::search` latency on cold on-disk segments.
//!
//! Two segments over the same random points:
//!
//! - `hnsw_sq`: immutable, on-disk vectors, on-disk HNSW, int8 scalar
//!   quantization kept cold (`Memory::Cold`), searched with rescoring.
//! - `appendable`: chunked mmap vectors on disk, no index, searched by
//!   full scan with a `HasId` filter of random ids.
//!
//! A cold pass drops the segment (its `Drop` clears every component's cache),
//! evicts every file of it, and loads it again; load time isn't counted.
//!
//! ```sh
//! SEGMENT_BENCH_DIR=/path/on/target/disk cargo bench --profile perf -p segment --bench segment_cold_search
//! ```
//!
//! Segments are built on the first run and reused by later ones, so two
//! builds can be compared on identical data.

#![allow(deprecated)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use ahash::AHashSet;
use common::flags::FeatureFlags;
use common::{ambient, fs as common_fs};
use rand::prelude::SmallRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use segment::entry::entry_point::{SegmentEntry as _, StorageSegmentEntry as _};
use segment::segment::Segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::{build_segment, load_segment};
use segment::types::{
    Condition, Distance, Filter, HasIdCondition, HnswConfig, HnswGlobalConfig, Indexes, Memory,
    PayloadStorageType, PointIdType, QuantizationConfig, QuantizationSearchParams,
    ScalarQuantizationConfig, ScalarType, SearchParams, SegmentConfig, VectorDataConfig,
    VectorStorageType, WithPayload, WithVector,
};
use uuid::Uuid;

const DIM: usize = 768;
const POINTS: usize = 300_000;
const QUERIES_PER_THREAD: usize = 10;
const THREADS: &[usize] = &[1, 8];
const TOP: usize = 10;
const HNSW_EF: usize = 128;
/// Ids in the `HasId` filter of the appendable search
const FILTER_IDS: usize = 2_000;

fn main() {
    let dir = std::env::var_os("SEGMENT_BENCH_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("segment-cold-search-bench"));
    let (appendable, hnsw_sq) = open_or_build(&dir);

    let hnsw_params = SearchParams {
        hnsw_ef: Some(HNSW_EF),
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: Some(true),
            oversampling: None,
        }),
        ..Default::default()
    };

    println!("segment,mode,threads,ms_per_query");
    for (name, path) in [("hnsw_sq", &hnsw_sq), ("appendable", &appendable)] {
        let params = (name == "hnsw_sq").then_some(&hnsw_params);
        let filtered = name == "appendable";
        for &threads in THREADS {
            let cold = median(3, || {
                let segment = load_cold(path);
                search_pass(&segment, threads, params, filtered)
            });
            report(name, "cold", threads, cold);

            // Warm, not populated: the same queries again after a cold pass
            let segment = load_cold(path);
            search_pass(&segment, threads, params, filtered);
            let warm = median(3, || search_pass(&segment, threads, params, filtered));
            report(name, "warm", threads, warm);

            // Populated: vectors, index and quantized vectors resident
            populate(&segment);
            search_pass(&segment, threads, params, filtered);
            let populated = median(3, || search_pass(&segment, threads, params, filtered));
            report(name, "populated", threads, populated);
        }
    }
}

fn report(name: &str, mode: &str, threads: usize, per_query: Duration) {
    println!(
        "{name},{mode},{threads},{:.3}",
        per_query.as_secs_f64() * 1e3
    );
}

fn median(runs: usize, mut f: impl FnMut() -> Duration) -> Duration {
    let mut times: Vec<_> = (0..runs).map(|_| f()).collect();
    times.sort();
    times[runs / 2]
}

/// Mean latency per query: `threads` threads each running
/// `QUERIES_PER_THREAD` queries one after another, the same queries every pass.
fn search_pass(
    segment: &Segment,
    threads: usize,
    params: Option<&SearchParams>,
    filtered: bool,
) -> Duration {
    let mut total = Duration::ZERO;
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    let mut rng = SmallRng::seed_from_u64(1000 + thread as u64);
                    let mut spent = Duration::ZERO;
                    for _ in 0..QUERIES_PER_THREAD {
                        let query = QueryVector::from(random_vector(&mut rng));
                        let filter = filtered.then(|| random_id_filter(&mut rng));
                        let start = Instant::now();
                        let result = segment
                            .search(
                                DEFAULT_VECTOR_NAME,
                                &query,
                                &WithPayload::from(false),
                                &WithVector::from(false),
                                filter.as_ref(),
                                TOP,
                                params,
                            )
                            .unwrap();
                        spent += start.elapsed();
                        assert!(!result.is_empty());
                    }
                    spent
                })
            })
            .collect();
        for handle in handles {
            total += handle.join().unwrap();
        }
    });
    total / (threads * QUERIES_PER_THREAD) as u32
}

fn random_vector(rng: &mut SmallRng) -> Vec<f32> {
    (0..DIM).map(|_| rng.random::<f32>() - 0.5).collect()
}

fn random_id_filter(rng: &mut SmallRng) -> Filter {
    let ids: AHashSet<PointIdType> = (0..FILTER_IDS)
        .map(|_| PointIdType::from(rng.random_range(0..POINTS as u64)))
        .collect();
    Filter::new_must(Condition::HasId(HasIdCondition::from(ids)))
}

/// Populate what a `Memory::Cold` segment leaves on disk.
fn populate(segment: &Segment) {
    for vector_data in segment.vector_data.values() {
        vector_data.vector_storage.borrow().populate().unwrap();
        vector_data.vector_index.borrow().populate().unwrap();
        if let Some(quantized) = vector_data.quantized_vectors.borrow().as_ref() {
            quantized.populate().unwrap();
        }
    }
}

/// Load the segment at `path` with nothing of it in the page cache.
fn load_cold(path: &Path) -> Segment {
    for entry in walkdir(path) {
        common_fs::clear_disk_cache(&entry).unwrap();
    }
    load_segment(path, Uuid::nil(), None, &AtomicBool::new(false), false).unwrap()
}

fn walkdir(path: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs_err::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

fn vector_config(
    storage_type: VectorStorageType,
    index: Indexes,
    quantization_config: Option<QuantizationConfig>,
) -> SegmentConfig {
    SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Dot,
                storage_type,
                index,
                quantization_config,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: PayloadStorageType::Mmap,
        id_tracker_memory: None,
    }
}

/// Paths of the appendable and the HNSW + SQ segment, built on first use.
fn open_or_build(dir: &Path) -> (PathBuf, PathBuf) {
    let done = dir.join("done");
    if done.exists() {
        let path = |name: &str| fs_err::read_to_string(dir.join(name)).unwrap().into();
        return (path("appendable.path"), path("hnsw_sq.path"));
    }
    let _ = fs_err::remove_dir_all(dir);
    fs_err::create_dir_all(dir).unwrap();
    let _scope = ambient::test_guard();

    // Appendable, on-disk chunked vectors
    let appendable_dir = dir.join("appendable");
    fs_err::create_dir_all(&appendable_dir).unwrap();
    let config = vector_config(VectorStorageType::ChunkedMmap, Indexes::Plain {}, None);
    let (mut appendable, _token) = build_segment(&appendable_dir, &config, None, true).unwrap();
    let mut rng = SmallRng::seed_from_u64(42);
    for id in 0..POINTS as u64 {
        let vector = random_vector(&mut rng);
        appendable
            .upsert_point(id, PointIdType::from(id), only_default_vector(&vector))
            .unwrap();
    }
    appendable.flush(true).unwrap();
    eprintln!("appendable segment written");

    // Immutable: on-disk vectors + HNSW, cold int8 SQ
    let hnsw_dir = dir.join("hnsw_sq");
    let builder_dir = dir.join("builder");
    fs_err::create_dir_all(&hnsw_dir).unwrap();
    fs_err::create_dir_all(&builder_dir).unwrap();
    let config = vector_config(
        VectorStorageType::Mmap,
        Indexes::Hnsw(HnswConfig {
            memory: Some(Memory::Cold),
            m: 16,
            ef_construct: Some(100),
            full_scan_threshold: 10_000,
            max_indexing_threads: 0,
            on_disk: Some(true),
            payload_m: None,
            inline_storage: None,
            indexing_algorithm: None,
            indexing_effort: None,
        }),
        Some(QuantizationConfig::from(ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: None,
            always_ram: Some(false),
            memory: Some(Memory::Cold),
        })),
    );
    let mut builder = SegmentBuilder::new(
        &builder_dir,
        &config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&appendable], &false.into()).unwrap();
    let hnsw_sq = builder.build_for_test(&hnsw_dir);
    eprintln!("hnsw_sq segment built");

    let appendable_path = appendable.segment_path.clone();
    let hnsw_path = hnsw_sq.segment_path.clone();
    drop((appendable, hnsw_sq));
    fs_err::write(
        dir.join("appendable.path"),
        appendable_path.to_str().unwrap(),
    )
    .unwrap();
    fs_err::write(dir.join("hnsw_sq.path"), hnsw_path.to_str().unwrap()).unwrap();
    fs_err::write(&done, b"").unwrap();
    (appendable_path, hnsw_path)
}
