//! Generations in shard snapshots.
//!
//! A shard snapshot carries the shard's visible generations, together with the version they were
//! judged against: the highest segment version in the snapshot, before the WAL replays. Full
//! snapshots have no segment manifests, so the version can't be read back from the segments
//! without loading them.
//!
//! The snapshot keeps them in a file of its own, [`SNAPSHOT_GENERATIONS_FILE`], not in the
//! shard's [`GENERATIONS_FILE`](crate::files::GENERATIONS_FILE). Recovering the snapshot turns it
//! into the recovered shard's generations, see [`SnapshotGenerations::restore`].

use std::path::Path;

use segment::types::SeqNumberType;
use serde::{Deserialize, Serialize};

use super::ShardGenerations;
use crate::files::{SNAPSHOT_GENERATIONS_FILE, generations_path, snapshot_generations_path};

/// Generations stored in a shard snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotGenerations {
    /// Highest segment version in the snapshot, before the WAL replays
    pub version: SeqNumberType,
    /// Visible generations of the snapshotted shard, judged against `version`
    pub generations: ShardGenerations,
}

impl SnapshotGenerations {
    /// Generations of a snapshot of a shard with `generations`, at `version`.
    pub fn new(generations: &ShardGenerations, version: SeqNumberType) -> Self {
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
    /// Writes [`ShardGenerations::recovered`] as the snapshot's shard generations, next to its WAL
    /// and segments, so they are moved into the shard together with the data. The snapshot's own
    /// file is removed.
    ///
    /// A snapshot without generations, from an older version, or with a file that can't be read,
    /// gets no shard generations either. The recovered shard then starts a fresh list when it's
    /// loaded, see [`ShardGenerations::load_or_start`].
    pub fn restore(snapshot_path: &Path) -> std::io::Result<()> {
        let path = snapshot_generations_path(snapshot_path);
        let shard_generations_path = generations_path(snapshot_path);

        // Never take a shard generations file from the snapshot as is: it would make the
        // recovered shard write under the source's id
        if shard_generations_path.exists() {
            fs_err::remove_file(&shard_generations_path)?;
        }

        if !path.exists() {
            return Ok(());
        }

        match common::fs::read_json::<Self>(&path) {
            Ok(Self {
                version,
                generations,
            }) => {
                ShardGenerations::recovered(Some(&generations), version).save(snapshot_path)?;
            }
            Err(err) => {
                log::warn!(
                    "Failed to read snapshot generations from {}, \
                     the recovered shard gets fresh ones when it's loaded: {err}",
                    path.display(),
                );
            }
        }

        fs_err::remove_file(&path)?;

        Ok(())
    }
}
