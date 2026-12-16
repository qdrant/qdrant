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

use std::io;
use std::path::Path;

use segment::types::SeqNumberType;
use serde::{Deserialize, Serialize};

use super::ShardGenerations;
use crate::files::{SNAPSHOT_GENERATIONS_FILE, generations_path, snapshot_generations_path};

/// Generations stored in a shard snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct SnapshotGenerations {
    /// Highest segment version in the snapshot, before the WAL replays
    pub version: SeqNumberType,
    /// Visible generations of the snapshotted shard, judged against `version`
    pub generations: ShardGenerations,
}

impl SnapshotGenerations {
    /// Generations of a snapshot at `version` of a shard with `generations`.
    pub fn new(version: SeqNumberType, generations: &ShardGenerations) -> Self {
        Self {
            version,
            generations: generations.visible(version),
        }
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
            remove_from_snapshot(&shard_generations_path)?;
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

        remove_from_snapshot(&path)?;

        Ok(())
    }

    /// Generations of the shard recovered from this snapshot, see [`ShardGenerations::recovered`].
    pub fn recovered(&self) -> ShardGenerations {
        ShardGenerations::recovered(&self.generations, self.version)
    }

    /// Path of the file in the snapshot
    pub fn file_name() -> &'static Path {
        Path::new(SNAPSHOT_GENERATIONS_FILE)
    }
}

/// Remove a file of an unpacked snapshot. The snapshot is untrusted: it can have a directory in
/// its place, and failing on it would put the server-side path into the API response.
fn remove_from_snapshot(path: &Path) -> io::Result<()> {
    if path.is_dir() {
        fs_err::remove_dir_all(path)
    } else {
        fs_err::remove_file(path)
    }
}
