//! `search --bench-clients N`: closed-loop concurrency benchmark.
//!
//! `N` clients each run `--bench-queries-per-client` searches back to back,
//! every search with its own random vector. Modes:
//!
//! - `shard`: the full `ReadOnlyEdgeShard::search` path (search pool =
//!   `--search-threads`), i.e. the current code.
//! - `sync`: streaming HNSW per segment with the blocking IO driver, segment
//!   searches executed on a rayon pool of `--bench-threads` threads.
//! - `async`: streaming HNSW per segment with the async IO driver, on
//!   `--bench-threads` single-threaded executors (clients round-robin).
//!
//! `sync`/`async` only run the HNSW part (no id-tracker / payload reads), with
//! an identical algorithm and IO layer, so the difference is the thread model.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use common::ambient;
use common::reason::Reason;
use common::universal_io::UniversalReadAsync;
use edge::{EdgeShardRead, ReadOnlyEdgeShard};
use rand::SeedableRng as _;
use rayon::prelude::*;
use segment::index::UniversalReadExt;
use segment::index::read_only::VectorIndexReadEnum;

use crate::cli::{BenchMode, SearchArgs};
use crate::request::PreparedRequest;

struct Params {
    top: usize,
    ef: usize,
    window: usize,
    /// `async` mode: shared cap on link reads in flight.
    inflight_limit: Option<tokio::sync::Semaphore>,
}

fn search_sync<S: UniversalReadExt + 'static>(
    index: &atomic_refcell::AtomicRefCell<VectorIndexReadEnum<S>>,
    query: &[f32],
    p: &Params,
) -> Result<f32> {
    // Rayon workers carry no ambient scope.
    let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
    let index = index.borrow();
    let VectorIndexReadEnum::Hnsw(hnsw) = &*index else {
        bail!("bench: segment index is not HNSW");
    };
    let res = hnsw.bench_streaming_sync(query, p.top, p.ef, p.window)?;
    Ok(res.first().map_or(f32::NAN, |r| r.score))
}

async fn search_async<S: UniversalReadExt + UniversalReadAsync + 'static>(
    index: &atomic_refcell::AtomicRefCell<VectorIndexReadEnum<S>>,
    query: &[f32],
    p: &Params,
) -> Result<f32> {
    let index = index.borrow();
    let VectorIndexReadEnum::Hnsw(hnsw) = &*index else {
        bail!("bench: segment index is not HNSW");
    };
    let res = hnsw
        .bench_streaming_async(query, p.top, p.ef, p.window, p.inflight_limit.as_ref())
        .await?;
    Ok(res.first().map_or(f32::NAN, |r| r.score))
}

/// Process CPU time (user + system), from `/proc/self/stat`.
fn cpu_time() -> Duration {
    let stat = fs_err::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map(|(_, rest)| rest.split_whitespace().collect())
        .unwrap_or_default();
    // After ")": state=0, ..., utime=11, stime=12 (clock ticks, 100 Hz).
    let ticks: u64 = [11, 12]
        .iter()
        .filter_map(|&i| fields.get(i)?.parse::<u64>().ok())
        .sum();
    Duration::from_millis(ticks * 10)
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx]
}

pub fn run_bench<S>(
    shard: &ReadOnlyEdgeShard<S>,
    scoped: &(impl EdgeShardRead + Sync),
    request: &PreparedRequest,
    args: &SearchArgs,
) -> Result<()>
where
    S: UniversalReadExt + UniversalReadAsync + 'static,
{
    let clients = args.bench_clients.context("bench_clients")?;
    let per_client = args.bench_queries_per_client;
    let threads = args.bench_threads;
    let dim = request.dense_dim().context("bench needs a dense search")?;
    let params = Params {
        top: args.common.limit,
        ef: args.hnsw_ef.unwrap_or(100),
        window: args.bench_window,
        inflight_limit: args.bench_max_inflight.map(tokio::sync::Semaphore::new),
    };

    let mut rng = rand::rngs::StdRng::seed_from_u64(args.bench_seed);
    let queries: Vec<Vec<f32>> = (0..clients * per_client)
        .map(|_| {
            use rand::RngExt as _;
            (0..dim).map(|_| rng.random::<f32>() * 2.0 - 1.0).collect()
        })
        .collect();

    let indexes: Vec<_> = shard
        .bench_segment_handles()
        .iter()
        .map(|handle| {
            let segment = handle.read();
            let data = segment
                .vector_data
                .values()
                .next()
                .expect("segment has a vector");
            data.vector_index.clone()
        })
        .collect();
    let segments = indexes.len();

    log::info!(
        "bench: mode={:?} clients={clients} queries/client={per_client} segments={segments} \
         threads={threads} window={} max_inflight={:?} ef={} top={}",
        args.bench_mode,
        params.window,
        args.bench_max_inflight,
        params.ef,
        params.top,
    );

    let latencies = Mutex::new(Vec::with_capacity(queries.len()));
    let top_scores = Mutex::new(Vec::with_capacity(queries.len()));
    let record = |latency: Duration, score: f32| {
        latencies.lock().unwrap().push(latency);
        top_scores.lock().unwrap().push(score);
    };
    let best = |scores: Vec<Result<f32>>| -> Result<f32> {
        let mut best = f32::NEG_INFINITY;
        for s in scores {
            best = best.max(s?);
        }
        Ok(best)
    };

    let cpu0 = cpu_time();
    let t0 = Instant::now();
    match args.bench_mode {
        BenchMode::Shard => std::thread::scope(|scope| {
            for c in 0..clients {
                let (queries, record) = (&queries, &record);
                scope.spawn(move || -> Result<()> {
                    let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
                    for q in &queries[c * per_client..(c + 1) * per_client] {
                        let req = request.search_with_vector(q.clone()).context("search")?;
                        let start = Instant::now();
                        let (rows, _) = req.run(scoped)?;
                        record(start.elapsed(), rows.len() as f32);
                    }
                    Ok(())
                });
            }
        }),
        BenchMode::Sync => {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .thread_name(|i| format!("bench-sync-{i}"))
                .build()?;
            std::thread::scope(|scope| {
                for c in 0..clients {
                    let (queries, record, pool, indexes, params) =
                        (&queries, &record, &pool, &indexes, &params);
                    scope.spawn(move || -> Result<()> {
                        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
                        for q in &queries[c * per_client..(c + 1) * per_client] {
                            let start = Instant::now();
                            let scores: Vec<_> = pool.install(|| {
                                indexes
                                    .par_iter()
                                    .map(|index| search_sync(index, q, params))
                                    .collect()
                            });
                            record(start.elapsed(), best(scores)?);
                        }
                        Ok(())
                    });
                }
            })
        }
        BenchMode::Async => std::thread::scope(|scope| {
            for t in 0..threads {
                let (queries, record, indexes, params) = (&queries, &record, &indexes, &params);
                scope.spawn(move || -> Result<()> {
                    let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?;
                    let client = |c: usize| async move {
                        for q in &queries[c * per_client..(c + 1) * per_client] {
                            let start = Instant::now();
                            let scores = futures::future::join_all(
                                indexes.iter().map(|index| search_async(index, q, params)),
                            )
                            .await;
                            record(start.elapsed(), best(scores)?);
                        }
                        anyhow::Ok(())
                    };
                    let results = rt.block_on(futures::future::join_all(
                        (t..clients).step_by(threads).map(client),
                    ));
                    results.into_iter().collect::<Result<Vec<()>>>()?;
                    Ok(())
                });
            }
        }),
    }
    let makespan = t0.elapsed();
    let cpu = cpu_time() - cpu0;

    let mut latencies = latencies.into_inner().unwrap();
    let top_scores = top_scores.into_inner().unwrap();
    if latencies.len() != queries.len() {
        bail!(
            "bench: only {} of {} queries completed",
            latencies.len(),
            queries.len()
        );
    }
    latencies.sort();
    let n = latencies.len();
    let mean_top1 = top_scores.iter().sum::<f32>() / top_scores.len() as f32;
    let summary = serde_json::json!({
        "mode": format!("{:?}", args.bench_mode).to_lowercase(),
        "clients": clients,
        "queries": n,
        "segments": segments,
        "threads": threads,
        "window": params.window,
        "max_inflight": args.bench_max_inflight,
        "makespan_s": makespan.as_secs_f64(),
        "qps": n as f64 / makespan.as_secs_f64(),
        "p50_s": percentile(&latencies, 0.50).as_secs_f64(),
        "p90_s": percentile(&latencies, 0.90).as_secs_f64(),
        "p99_s": percentile(&latencies, 0.99).as_secs_f64(),
        "max_s": latencies[n - 1].as_secs_f64(),
        "cpu_s": cpu.as_secs_f64(),
        "mean_top1": mean_top1,
    });
    println!("BENCH {summary}");
    Ok(())
}
