//! Exhaustive (plain-index) search over SQ8 storage with query batches.
//!
//! Runs the drivers a non-indexed search uses on 1M × 512D unit vectors with
//! int8 scalar quantization (dot distance, top 10):
//!
//! - `visible`: `BatchFilteredSearcher::peek_top_visible` over every live point;
//! - `filtered`: `BatchFilteredSearcher::peek_top_iter` with a deterministic
//!   filter that accepts 90% of the points.
//!
//! Each runs with batches of 1, 8 and 64 queries. Throughput is reported per
//! scored query-point pair (for `filtered`, only points that pass the filter),
//! so batch sizes are directly comparable. Before
//! timing, every batch result is checked against independent single-query
//! scans, so a batched scoring change that alters results fails here.

#![allow(deprecated)]

use std::hint::black_box;

use common::ambient;
use common::bitvec::BitVec;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select, default_check_batched};
use common::types::{PointOffsetType, ScoredPointOffset};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rand::distr::StandardUniform;
use rand::rngs::SmallRng;
use rand::{Rng, RngExt, SeedableRng};
use segment::common::operation_error::OperationError;
use segment::data_types::vectors::{DenseVector, QueryVector, VectorRef};
use segment::index::ConditionCheckerEnum;
use segment::index::hnsw_index::point_scorer::BatchFilteredSearcher;
use segment::index::query_optimization::optimized_filter::OptimizedFilter;
use segment::types::{Distance, QuantizationConfig, ScalarQuantizationConfig, ScalarType};
use segment::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
use segment::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use segment::vector_storage::{DEFAULT_STOPPED, VectorStorage, VectorStorageEnum};
use tempfile::TempDir;

const DIM: usize = 512;
const DISTANCE: Distance = Distance::Dot;
const VECTORS: PointOffsetType = 1_000_000;
const BATCHES: &[usize] = &[1, 8, 64];
const TOP: usize = 10;
const FILTER_PERCENT: PointOffsetType = 90;
const SEED: u64 = 42;

#[derive(Clone, Copy, Debug)]
enum Scan {
    Visible,
    Filtered,
}

impl Scan {
    /// Points the scan scores for each query out of `vectors` points.
    fn scored_points(self, vectors: PointOffsetType) -> u64 {
        let vectors = u64::from(vectors);
        match self {
            Scan::Visible => vectors,
            Scan::Filtered => {
                let accepted = u64::from(FILTER_PERCENT);
                vectors / 100 * accepted + (vectors % 100).min(accepted)
            }
        }
    }

    fn name(self) -> &'static str {
        match self {
            Scan::Visible => "visible",
            Scan::Filtered => "filtered",
        }
    }
}

/// Accepts a point when its id modulo 100 is below [`FILTER_PERCENT`].
struct SelectedPoints;

impl ConditionChecker for SelectedPoints {
    type Error = OperationError;

    fn check(&self, id: PointOffsetType) -> Result<bool, Self::Error> {
        Ok(id % 100 < FILTER_PERCENT)
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        rest: Rest,
    ) -> Result<usize, Self::Error> {
        default_check_batched(ids, select, rest, |id| self.check(id))
    }
}

fn random_unit_vector(rng: &mut impl Rng, dim: usize) -> DenseVector {
    let vector: DenseVector = rng.sample_iter(StandardUniform).take(dim).collect();
    let norm = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
    vector.into_iter().map(|x| x / norm).collect()
}

struct Dataset {
    vectors: PointOffsetType,
    dense: VectorStorageEnum,
    quantized: QuantizedVectors,
    queries: Vec<QueryVector>,
    point_deleted: BitVec,
    _dir: TempDir,
}

fn build_dataset(vectors: PointOffsetType) -> Dataset {
    let mut rng = SmallRng::seed_from_u64(SEED);
    let _scope = ambient::test_guard();

    let mut dense = new_volatile_dense_vector_storage(DIM, DISTANCE);
    for i in 0..vectors {
        let vector = random_unit_vector(&mut rng, DIM);
        dense
            .insert_vector(i, VectorRef::from(&vector))
            .expect("dense vector inserted");
    }

    let dir = TempDir::new().expect("quantization tempdir created");
    let config = QuantizationConfig::from(ScalarQuantizationConfig {
        r#type: ScalarType::Int8,
        quantile: None,
        always_ram: Some(true),
        memory: None,
    });
    let quantized = QuantizedVectors::create(
        &dense,
        &config,
        QuantizedVectorsStorageType::Immutable,
        dir.path(),
        4,
        &DEFAULT_STOPPED,
    )
    .expect("quantized vectors created");

    let max_batch = BATCHES.iter().copied().max().unwrap_or(1);
    let queries = (0..max_batch)
        .map(|_| QueryVector::from(random_unit_vector(&mut rng, DIM)))
        .collect();

    Dataset {
        vectors,
        dense,
        quantized,
        queries,
        point_deleted: BitVec::repeat(false, vectors as usize),
        _dir: dir,
    }
}

/// One exhaustive search for `queries`: build the searcher (query
/// preprocessing) and scan every point through the driver for `scan`.
fn full_scan(
    dataset: &Dataset,
    scan: Scan,
    queries: &[&QueryVector],
) -> Vec<Vec<ScoredPointOffset>> {
    let _scope = ambient::test_guard();
    let filter = match scan {
        Scan::Visible => None,
        Scan::Filtered => Some(OptimizedFilter::from_checker(ConditionCheckerEnum::Dyn(
            Box::new(SelectedPoints),
        ))),
    };
    let searcher = BatchFilteredSearcher::new(
        queries,
        &dataset.dense,
        Some(&dataset.quantized),
        filter,
        TOP,
        &dataset.point_deleted,
    )
    .expect("searcher created");
    match scan {
        Scan::Visible => {
            let empty = BitVec::new();
            searcher.peek_top_visible(None, &empty, &empty, &DEFAULT_STOPPED)
        }
        Scan::Filtered => searcher.peek_top_iter(0..dataset.vectors, &DEFAULT_STOPPED),
    }
    .expect("scan completed")
}

/// Batched results must equal independent single-query scans: same ids,
/// same order and bit-identical scores.
fn check_batch_matches_single(dataset: &Dataset, scan: Scan, queries: &[&QueryVector]) {
    let batched = full_scan(dataset, scan, queries);
    assert_eq!(batched.len(), queries.len());
    for (i, (query, batch_result)) in queries.iter().zip(&batched).enumerate() {
        let single = full_scan(dataset, scan, &[query]);
        let [single] = single.as_slice() else {
            panic!("one result list per query");
        };
        let ids_and_bits = |r: &[ScoredPointOffset]| {
            r.iter()
                .map(|p| (p.idx, p.score.to_bits()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            ids_and_bits(batch_result),
            ids_and_bits(single),
            "{} scan, batch of {}: query {i} differs from its single-query scan",
            scan.name(),
            queries.len(),
        );
    }
}

/// Points to index: `SQ8_SCAN_POINTS=100000` overrides [`VECTORS`], so the
/// fixture can be rebuilt quickly while iterating on the scan path.
fn vectors() -> PointOffsetType {
    match std::env::var("SQ8_SCAN_POINTS") {
        Ok(points) => points
            .trim()
            .parse()
            .expect("SQ8_SCAN_POINTS: number of points fits in a point offset (u32)"),
        Err(_) => VECTORS,
    }
}

fn benchmark(c: &mut Criterion) {
    let dataset = build_dataset(vectors());
    let mut group = c.benchmark_group("sq8_full_scan");
    group.sample_size(10);
    for scan in [Scan::Visible, Scan::Filtered] {
        for &batch in BATCHES {
            let queries: Vec<&QueryVector> = dataset.queries.iter().take(batch).collect();
            check_batch_matches_single(&dataset, scan, &queries);
            group.throughput(Throughput::Elements(
                scan.scored_points(dataset.vectors) * batch as u64,
            ));
            group.bench_with_input(BenchmarkId::new(scan.name(), batch), &batch, |b, _| {
                b.iter(|| black_box(full_scan(&dataset, scan, &queries)));
            });
        }
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default();
    targets = benchmark,
}

criterion_main!(benches);
