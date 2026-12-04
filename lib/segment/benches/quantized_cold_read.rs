//! Batched reads from an on-disk quantized storage (`QuantizedStorage` over
//! mmap), cold and warm page cache. Same shape as `chunked_cold_read`.
//!
//! ```sh
//! QUANTIZED_BENCH_DIR=/path/on/target/disk cargo bench --profile perf -p segment --bench quantized_cold_read
//! ```
//!
//! The files are created on the first run and reused by later ones, so two
//! builds can be compared on identical data.

use std::hint::black_box;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use common::types::PointOffsetType;
use common::universal_io::{MmapFile, MmapFs};
use rand::prelude::SmallRng;
use rand::{RngExt, SeedableRng};
use segment::vector_storage::quantized::quantized_storage::QuantizedStorage;

const POINTS: usize = 2_000_000;
const BATCHES_PER_PASS: usize = 300;
const THREADS: &[usize] = &[1, 8];
const BATCH_SIZES: &[usize] = &[16, 64];
/// Record sizes: 768-d int8 scalar (+ f32 offset), 768-d 1-bit binary
const VECTOR_SIZES: &[(&str, usize)] = &[("sq768", 772), ("bq768", 96)];

fn main() {
    let dir = std::env::var_os("QUANTIZED_BENCH_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("quantized-cold-read-bench"));
    fs_err::create_dir_all(&dir).unwrap();

    println!("storage,mode,threads,batch,us_per_batch");
    for &(name, size) in VECTOR_SIZES {
        let storage = open_or_create(&dir, name, size);
        for &batch in BATCH_SIZES {
            for &threads in THREADS {
                // Cold: the page cache is dropped before the pass
                let cold = median(3, || {
                    storage.clear_cache();
                    run(&storage, threads, batch)
                });
                report(name, "cold", threads, batch, cold);

                // Warm, not populated: the same keys right after a cold pass
                storage.clear_cache();
                run(&storage, threads, batch);
                let warm = median(5, || run(&storage, threads, batch));
                report(name, "warm", threads, batch, warm);
            }
        }

        storage.populate();
        for &batch in BATCH_SIZES {
            let populated = median(5, || run(&storage, 1, batch));
            report(name, "populated", 1, batch, populated);
        }
        storage.clear_cache();
    }
}

fn report(name: &str, mode: &str, threads: usize, batch: usize, per_batch: Duration) {
    println!(
        "{name},{mode},{threads},{batch},{:.2}",
        per_batch.as_secs_f64() * 1e6
    );
}

fn median(runs: usize, mut f: impl FnMut() -> Duration) -> Duration {
    let mut times: Vec<_> = (0..runs).map(|_| f()).collect();
    times.sort();
    times[runs / 2]
}

/// Wall time per batch, `threads` threads each reading `BATCHES_PER_PASS`
/// batches of `batch` random keys, the same keys every pass.
fn run(storage: &QuantizedStorage<MmapFile>, threads: usize, batch: usize) -> Duration {
    let start = Instant::now();
    std::thread::scope(|scope| {
        for thread in 0..threads {
            scope.spawn(move || {
                let mut rng = SmallRng::seed_from_u64(thread as u64);
                let mut keys = vec![0; batch];
                let mut sum = 0u64;
                for _ in 0..BATCHES_PER_PASS {
                    keys.fill_with(|| rng.random_range(0..POINTS as PointOffsetType));
                    storage
                        .for_each_in_batch(&keys, |_, vector| sum += u64::from(vector[0]))
                        .unwrap();
                }
                black_box(sum);
            });
        }
    });
    start.elapsed() / (BATCHES_PER_PASS * threads) as u32
}

fn open_or_create(dir: &Path, name: &str, size: usize) -> QuantizedStorage<MmapFile> {
    let path = dir.join(format!("{name}.bin"));
    if !path.exists() {
        let tmp = dir.join(format!("{name}.tmp"));
        let mut file = std::io::BufWriter::new(fs_err::File::create(&tmp).unwrap());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut record = vec![0u8; size];
        for _ in 0..POINTS {
            record.fill_with(|| rng.random());
            file.write_all(&record).unwrap();
        }
        file.into_inner().unwrap().sync_all().unwrap();
        fs_err::rename(&tmp, &path).unwrap();
    }
    QuantizedStorage::from_file(&MmapFs, &path, size).unwrap()
}
