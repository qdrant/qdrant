//! Batched reads from an on-disk appendable (chunked mmap) dense storage,
//! cold and warm page cache.
//!
//! Not a criterion bench: cold runs need the page cache dropped before each
//! pass, which criterion's iteration loop can't express.
//!
//! ```sh
//! CHUNKED_BENCH_DIR=/path/on/target/disk cargo bench --profile perf -p segment --bench chunked_cold_read
//! ```
//!
//! The storage is created on the first run and reused by later ones, so two
//! builds can be compared on identical data.

use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use common::ambient;
use common::mmap::AdviceSetting;
use common::types::PointOffsetType;
use rand::prelude::SmallRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::vectors::VectorRef;
use segment::types::Distance;
use segment::vector_storage::dense::appendable_dense_vector_storage::{
    AppendableMmapDenseVectorStorage, open_appendable_memmap_vector_storage_impl,
};
use segment::vector_storage::{DenseVectorStorageRead, VectorStorage};

const DIM: usize = 768;
const POINTS: usize = 600_000; // 768 × f32 × 600k ≈ 1.8 GB, 55 chunks of 32 MiB
const BATCHES_PER_PASS: usize = 300;
const THREADS: &[usize] = &[1, 8];
const BATCH_SIZES: &[usize] = &[16, 64];

fn main() {
    let dir = std::env::var_os("CHUNKED_BENCH_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("chunked-cold-read-bench"));
    let storage = open_or_create(&dir);

    println!("mode,threads,batch,us_per_batch");
    for &batch in BATCH_SIZES {
        for &threads in THREADS {
            // Cold: the page cache is dropped before the pass
            let cold = median(3, || {
                storage.clear_cache().unwrap();
                run(&storage, threads, batch, 1)
            });
            report("cold", threads, batch, cold);

            // Warm, not populated: same keys again right after a cold pass, so
            // pages are cached and mapped but the storage isn't `resident`.
            // This is where the fault gate decides; hints should be skipped.
            storage.clear_cache().unwrap();
            run(&storage, threads, batch, 1);
            let warm = median(5, || run(&storage, threads, batch, 1));
            report("warm", threads, batch, warm);
        }
    }

    // Populated: `MmapFile` is resident and skips the hint without any syscall
    storage.populate().unwrap();
    for &batch in BATCH_SIZES {
        let populated = median(5, || run(&storage, 1, batch, 2));
        report("populated", 1, batch, populated);
    }
}

fn report(mode: &str, threads: usize, batch: usize, per_batch: Duration) {
    println!(
        "{mode},{threads},{batch},{:.2}",
        per_batch.as_secs_f64() * 1e6
    );
}

fn median(runs: usize, mut f: impl FnMut() -> Duration) -> Duration {
    let mut times: Vec<_> = (0..runs).map(|_| f()).collect();
    times.sort();
    times[runs / 2]
}

/// Wall time per batch, `threads` threads each reading `BATCHES_PER_PASS`
/// batches of `batch` random keys. The same seed every pass, so a warm pass
/// reads exactly the pages of the cold one before it.
fn run(
    storage: &AppendableMmapDenseVectorStorage<f32>,
    threads: usize,
    batch: usize,
    seed: u64,
) -> Duration {
    let start = Instant::now();
    std::thread::scope(|scope| {
        for thread in 0..threads {
            scope.spawn(move || {
                let mut rng = SmallRng::seed_from_u64(seed * 1000 + thread as u64);
                let mut keys = vec![0; batch];
                let mut sum = 0.0f32;
                for _ in 0..BATCHES_PER_PASS {
                    keys.fill_with(|| rng.random_range(0..POINTS as PointOffsetType));
                    storage
                        .for_each_in_dense_batch(&keys, |_, vector| sum += vector[0])
                        .unwrap();
                }
                black_box(sum);
            });
        }
    });
    start.elapsed() / (BATCHES_PER_PASS * threads) as u32
}

fn open_or_create(dir: &Path) -> AppendableMmapDenseVectorStorage<f32> {
    let exists = dir.join("done").exists();
    let mut storage = open_appendable_memmap_vector_storage_impl(
        dir,
        DIM,
        Distance::Dot,
        AdviceSetting::Global,
        false,
    )
    .unwrap();
    if exists {
        return storage;
    }

    let _scope = ambient::test_guard();
    let mut rng = SmallRng::seed_from_u64(42);
    let mut vector = vec![0.0f32; DIM];
    for id in 0..POINTS as PointOffsetType {
        vector.fill_with(|| rng.random());
        storage
            .insert_vector(id, VectorRef::from(vector.as_slice()))
            .unwrap();
    }
    storage.flusher()().unwrap();
    fs_err::write(dir.join("done"), b"").unwrap();
    storage
}
