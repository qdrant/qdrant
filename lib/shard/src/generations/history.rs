//! Generations of a shard together with its version, as the shard reports them in cluster info
//! and telemetry, and stores them in its snapshots.
//!
//! A shard snapshot stores its history in a file of its own, [`SNAPSHOT_GENERATIONS_FILE`],
//! not in the shard's [`GENERATIONS_FILE`](crate::files::GENERATIONS_FILE). There, the version
//! is the highest segment version in the snapshot, before the WAL replays: full snapshots have
//! no segment manifests, so the version can't be read back from the segments without loading
//! them. Recovering the snapshot turns this history into the recovered shard's generations,
//! see [`ShardHistory::restore`].

use std::io;
use std::path::Path;

use schemars::JsonSchema;
use segment::types::SeqNumberType;
use serde::{Deserialize, Serialize};

use super::{Generation, ShardGenerations};
use crate::files::{SNAPSHOT_GENERATIONS_FILE, generations_path, snapshot_generations_path};

/// Generations of a shard, with the version they were judged against. Both are needed to tell how
/// much history two replicas share.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize, JsonSchema)]
pub struct ShardHistory {
    /// Highest segment version of the shard
    pub version: SeqNumberType,
    /// Generations of the shard, oldest first, without an empty last generation. Each covers the
    /// versions above its start, up to the start of the next one, or up to `version` for the last.
    #[schemars(with = "Vec<Generation>")]
    pub generations: ShardGenerations,
}

impl ShardHistory {
    /// History of a shard at `version` with `generations`, without the generations that start at
    /// or after `version`, see [`ShardGenerations::visible`].
    pub fn new(version: SeqNumberType, generations: &ShardGenerations) -> Self {
        Self {
            version,
            generations: generations.visible(version),
        }
    }

    /// Path of the file in the snapshot
    pub fn file_name() -> &'static Path {
        Path::new(SNAPSHOT_GENERATIONS_FILE)
    }

    /// Turns the generations of the shard snapshot unpacked at `snapshot_path` into the
    /// generations of the shard recovered from it.
    ///
    /// Writes [`Self::recovered`] as the snapshot's shard generations, next to its WAL and
    /// segments, so they are moved into the shard together with the data. The snapshot's own file
    /// is removed.
    ///
    /// A snapshot without generations, from an older version, or with a file that can't be read,
    /// gets no shard generations either. The recovered shard then starts a fresh list when it's
    /// loaded, see [`ShardGenerations::load_or_create_at`].
    pub fn restore(snapshot_path: &Path) -> io::Result<()> {
        let shard_generations_path = generations_path(snapshot_path);

        // Never take a shard generations file from the snapshot as is:
        // it would make the recovered shard write under the source's ID
        if shard_generations_path.exists() {
            fs_err::remove_file(&shard_generations_path)?;
        }

        let path = snapshot_generations_path(snapshot_path);

        if !path.exists() {
            return Ok(());
        }

        match common::fs::read_json::<Self>(&path) {
            Ok(snapshot) => {
                snapshot.recovered().save(snapshot_path)?;
            }

            Err(err) => {
                log::warn!(
                    "Ignoring snapshot generations from {}, \
                     the recovered shard gets fresh ones when it's loaded: {err}",
                    path.display(),
                );
            }
        }

        fs_err::remove_file(&path)?;

        Ok(())
    }

    /// Generations of the shard recovered from this snapshot, see [`ShardGenerations::recovered`].
    pub fn recovered(&self) -> ShardGenerations {
        ShardGenerations::recovered(&self.generations, self.version)
    }
}
