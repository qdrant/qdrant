//! Per-phase IO statistics: printed to stderr, and recorded as JSON for `--stats-json`.

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result};
use io_bridge_object_store::{RemoteIoStats, RemoteIoStatsSnapshot};
use serde_json::{Map, Value, json};

use crate::report::print_io_stats;

/// Where a phase started: the counters and the clock at that point.
#[must_use = "pass the mark to `PhaseLog::finish` to report the phase"]
pub struct PhaseMark {
    before: RemoteIoStatsSnapshot,
    started: Instant,
}

pub struct PhaseLog {
    stats: RemoteIoStats,
    json_path: Option<PathBuf>,
    phases: Vec<Value>,
}

impl PhaseLog {
    pub fn new(stats: RemoteIoStats, json_path: Option<PathBuf>) -> Self {
        Self {
            stats,
            json_path,
            phases: Vec::new(),
        }
    }

    pub fn start(&self) -> PhaseMark {
        PhaseMark {
            before: self.stats.snapshot(),
            started: Instant::now(),
        }
    }

    /// Rewrites the whole file after every phase, so a run that fails midway still leaves its record.
    pub fn finish(&mut self, phase: &str, mark: PhaseMark) -> Result<()> {
        let PhaseMark { before, started } = mark;
        let wall = started.elapsed();
        let delta = self.stats.snapshot().delta_since(&before);
        print_io_stats(phase, &delta);

        let Some(path) = &self.json_path else {
            return Ok(());
        };
        self.phases
            .push(phase_json(phase, wall.as_secs_f64(), &delta));
        let doc = json!({ "phases": self.phases });
        fs_err::write(path, serde_json::to_vec_pretty(&doc)?)
            .with_context(|| format!("failed to write --stats-json {}", path.display()))
    }
}

fn phase_json(phase: &str, wall_sec: f64, delta: &RemoteIoStatsSnapshot) -> Value {
    let total = delta.total();
    let mut ops = Map::new();
    for (op, stats) in delta.iter().filter(|(_, stats)| !stats.is_empty()) {
        ops.insert(
            <&str>::from(op).to_string(),
            json!({
                "started": stats.started,
                "completed": stats.completed,
                "not_found": stats.not_found,
                "errors": stats.errors,
                "abandoned": stats.abandoned,
                "bytes": stats.bytes,
                "busy_sec": stats.total_duration.as_secs_f64(),
            }),
        );
    }
    json!({
        "phase": phase,
        "wall_sec": wall_sec,
        "requests": total.started,
        "bytes": total.bytes,
        "errors": total.errors,
        "ops": ops,
    })
}
