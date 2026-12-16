//! Generations of a shard together with its version, as the shard reports them in cluster info
//! and telemetry, compares them for partial snapshots, and stores them in its snapshots.
//!
//! A shard snapshot stores its history in a file of its own, [`SNAPSHOT_GENERATIONS_FILE`],
//! not in the shard's [`GENERATIONS_FILE`](crate::files::GENERATIONS_FILE). There, the version
//! is the highest segment version in the snapshot, before the WAL replays: full snapshots have
//! no segment manifests, so the version can't be read back from the segments without loading
//! them. Recovering the snapshot turns this history into the recovered shard's generations,
//! see [`ShardHistory::restore`].

use std::path::Path;
use std::{cmp, io};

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

/// How a reader syncs from a source with a partial snapshot, see
/// [`ShardHistory::sync_kind`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncKind {
    /// The reader is at the fork point: send the files that changed after the reader's versions.
    /// `fork_point` is always the reader's version.
    Forward { fork_point: SeqNumberType },
    /// The reader is past the fork point: its files with versions above the fork point must be
    /// sent again.
    Rewind { fork_point: SeqNumberType },
    /// The reader and the source share no history: send everything.
    Full,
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

    /// How a `reader` syncs from a `source`.
    #[must_use]
    pub fn sync_kind(reader: &Self, source: &Self) -> SyncKind {
        match Self::fork_point(reader, source) {
            Some(fork_point) => {
                if reader.version <= fork_point {
                    SyncKind::Forward { fork_point }
                } else {
                    SyncKind::Rewind { fork_point }
                }
            }

            None => SyncKind::Full,
        }
    }

    /// The highest version up to which `reader` and `source` have the same files, or `None` if
    /// their lists share no generation.
    ///
    /// That's where the latest generation they share ends: the earlier of its end on the reader
    /// and its end on the source. A generation ends where the next one starts, or at the
    /// replica's version for the last one.
    ///
    /// Matching one generation is enough: an id is created at one recovery, and the list before
    /// it is copied together with it. So it also works when old generations were dropped from one
    /// of the lists.
    #[must_use]
    pub fn fork_point(reader: &Self, source: &Self) -> Option<SeqNumberType> {
        let (reader_index, source_index) = reader.generations.0.iter().enumerate().rev().find_map(
            |(reader_index, generation)| {
                let source_index = source
                    .generations
                    .0
                    .iter()
                    .position(|other| other == generation)?;

                Some((reader_index, source_index))
            },
        )?;

        let reader_end = reader.end_of(reader_index);
        let source_end = source.end_of(source_index);

        Some(cmp::min(reader_end, source_end))
    }

    /// Where the generation at `index` ends.
    ///
    /// Never past `version`. [`Self::new`] already drops the generations that start at or after
    /// `version`, so the cap only matters for a history built from its public fields.
    fn end_of(&self, index: usize) -> SeqNumberType {
        match self.generations.0.get(index + 1) {
            Some(next) => cmp::min(self.version, next.start),
            None => self.version,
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
