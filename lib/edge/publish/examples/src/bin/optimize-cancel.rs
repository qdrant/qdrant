// No Python equivalent: the Python bindings don't expose `EdgeScope` yet.
//
// Cancel a long-running optimize through `EdgeScope`, e.g. to enforce a timeout. A cancelled
// optimize returns `OperationError::Cancelled` and leaves the shard as it was.

use std::error::Error;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use examples::TMP_DIR;
use qdrant_edge::external::serde_json::json;
use qdrant_edge::{
    CountRequest, DEFAULT_VECTOR_NAME, Distance, EdgeConfig, EdgeOptimizersConfig, EdgeScope,
    EdgeShard, EdgeVectorParams, OperationError, PointInsertOperations, PointOperations,
    PointStruct, UpdateOperation,
};

const DIM: usize = 128;
const NUM_POINTS: u64 = 20_000;
const BATCH_SIZE: u64 = 1_000;
const TIMEOUT: Duration = Duration::from_millis(100);

fn main() -> Result<(), Box<dyn Error>> {
    let path = Path::new(TMP_DIR).join("qdrant_edge_optimize_cancel");
    if path.exists() {
        fs_err::remove_dir_all(&path)?;
    }
    fs_err::create_dir_all(&path)?;

    // A low indexing threshold makes optimize build an HNSW graph, which takes a while.
    let config = EdgeConfig::builder()
        .vector(
            DEFAULT_VECTOR_NAME,
            EdgeVectorParams::builder(DIM, Distance::Cosine).build(),
        )
        .optimizers(EdgeOptimizersConfig {
            indexing_threshold: Some(1_000),
            ..Default::default()
        })
        .build();
    let shard = EdgeShard::new(&path, config)?;

    println!("---- Upsert {NUM_POINTS} points ----");
    for start in (1..=NUM_POINTS).step_by(BATCH_SIZE as usize) {
        let points = (start..start + BATCH_SIZE)
            .map(|id| PointStruct::new(id, vector(id), json!({})).into())
            .collect();
        shard.update(UpdateOperation::PointOperation(
            PointOperations::UpsertPoints(PointInsertOperations::PointsList(points)),
        ))?;
    }

    println!("---- Optimize with a {TIMEOUT:?} timeout ----");
    let stopped = Arc::new(AtomicBool::new(false));
    let scope = EdgeScope::new().with_cancellation(stopped.clone());
    let started = Instant::now();
    let result = thread::scope(|s| {
        let optimize = s.spawn(|| shard.with(&scope).optimize());
        while !optimize.is_finished() && started.elapsed() < TIMEOUT {
            thread::sleep(Duration::from_millis(1));
        }
        // Setting the flag from any thread cancels every operation in the scope
        stopped.store(true, Ordering::Relaxed);
        optimize.join().expect("optimize thread panicked")
    });
    match result {
        Err(OperationError::Cancelled { description }) => {
            println!("Cancelled after {:?}: {description}", started.elapsed());
        }
        Ok(optimized) => println!("Finished before the timeout, optimized: {optimized}"),
        Err(err) => return Err(err.into()),
    }

    let count = shard.count(CountRequest::new())?;
    println!("Points after cancel: {count}");
    assert_eq!(count, NUM_POINTS as usize);

    println!("---- Optimize without a timeout ----");
    let started = Instant::now();
    let optimized = shard.optimize()?;
    println!("Optimized: {optimized} in {:?}", started.elapsed());
    println!("Info: {:?}", shard.info()?);

    Ok(())
}

fn vector(id: u64) -> Vec<f32> {
    (0..DIM as u64)
        .map(|i| ((id * 31 + i * 17) % 97) as f32 / 97.0)
        .collect()
}
