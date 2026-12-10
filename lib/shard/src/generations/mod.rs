//! Generation history of a local shard.
//!
//! Segment file versions are operation numbers from one replica's WAL. Two replicas can compare
//! them only while they share a history of updates. Each local shard keeps a short list of
//! generations, each as `(id, start version)`, so any node can tell how much history two
//! replicas share.
//!
//! A generation covers the versions above its start, up to the start of the next generation, or
//! up to the shard's current version for the last one. A shard's version is its highest segment
//! version.
//!
//! - A new, empty shard starts with one generation at version 0.
//! - Any snapshot recovery copies the source's list and adds a new generation, starting at the
//!   recovered version, see [`ShardGenerations::recovered`] and [`snapshot`].
//! - Restarts and transfers that apply updates through the shard's own WAL don't change the list.
//!
//! So the updates of each generation happen on one replica only.

use std::path::Path;

use schemars::JsonSchema;
use segment::types::SeqNumberType;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::files::generations_path;

#[cfg(feature = "api")]
mod grpc;
mod info;
pub mod snapshot;
#[cfg(test)]
mod tests;

pub use info::ShardGenerationsInfo;

/// The most generations a shard keeps. Older ones are dropped.
///
/// Dropping old generations is always safe: two lists that no longer share any id only lead to a
/// full copy, see [`ShardGenerations::sync_kind`].
pub const MAX_GENERATIONS: usize = 16;

/// Identifies one generation: the updates applied by one replica after one recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct GenerationId(Uuid);

impl GenerationId {
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl From<Uuid> for GenerationId {
    fn from(uuid: Uuid) -> Self {
        Self(uuid)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Generation {
    /// Random id of the generation
    pub id: GenerationId,
    /// Version the generation starts at. It covers the versions above it.
    pub start: SeqNumberType,
}

/// Generations of a local shard, oldest first.
///
/// Starts are non-decreasing, and there are at most [`MAX_GENERATIONS`]. A list can be empty only
/// after [`Self::visible`] dropped its only generation.
///
/// An immutable value: every change makes a new list, and there are no `&mut self` methods. A
/// working shard never changes its list, see `LocalShard::generations` in the `collection` crate.
/// Before adding a method that changes a list in place, move the shard's list into a
/// `SaveOnDisk`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<Generation>", into = "Vec<Generation>")]
pub struct ShardGenerations {
    generations: Vec<Generation>,
}

/// Checks that a list, for example from a peer, is one a shard could have.
impl TryFrom<Vec<Generation>> for ShardGenerations {
    type Error = String;

    fn try_from(generations: Vec<Generation>) -> Result<Self, Self::Error> {
        if generations.len() > MAX_GENERATIONS {
            return Err(format!(
                "{} generations, at most {MAX_GENERATIONS} expected",
                generations.len(),
            ));
        }

        if generations
            .windows(2)
            .any(|pair| pair[0].start > pair[1].start)
        {
            return Err("generation starts must not decrease".to_string());
        }

        Ok(Self { generations })
    }
}

impl From<ShardGenerations> for Vec<Generation> {
    fn from(generations: ShardGenerations) -> Self {
        generations.generations
    }
}

/// How a reader syncs from a source with a partial snapshot, see [`ShardGenerations::sync_kind`].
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

impl ShardGenerations {
    /// Generations of a new, empty shard.
    pub fn new_shard() -> Self {
        Self::starting_at(0)
    }

    /// A single new generation, starting at `version`.
    ///
    /// For a shard whose history isn't known, such as one created before generations existed.
    pub fn starting_at(version: SeqNumberType) -> Self {
        Self {
            generations: vec![Generation {
                id: GenerationId::random(),
                start: version,
            }],
        }
    }

    pub fn generations(&self) -> &[Generation] {
        &self.generations
    }

    pub fn last(&self) -> Option<&Generation> {
        self.generations.last()
    }

    /// The list without an empty last generation, judged against the shard's `version`.
    ///
    /// The last generation is empty when no version falls in it, that is when it starts at or
    /// after `version`. It carries no information, so it's left out wherever the list leaves the
    /// shard: in snapshots and manifests.
    #[must_use]
    pub fn visible(&self, version: SeqNumberType) -> Self {
        let mut generations = self.generations.clone();
        if generations.last().is_some_and(|last| last.start >= version) {
            generations.pop();
        }
        Self { generations }
    }

    /// The list of a shard recovered from a snapshot of `source` at `version`.
    ///
    /// Copies the source's list and adds a new generation with a new id, starting at `version`.
    /// A source's empty last generation is never kept: the recovered shard would then write under
    /// the same id as the source, and their diverged data would look like one history.
    ///
    /// A snapshot without a list, from an older version, doesn't come here: the recovered shard
    /// starts a fresh list when it's loaded, see [`Self::load_or_start`].
    #[must_use]
    pub fn recovered(source: &Self, version: SeqNumberType) -> Self {
        let mut generations: Vec<_> = source
            .generations
            .iter()
            .copied()
            .filter(|generation| generation.start < version)
            .collect();

        generations.push(Generation {
            id: GenerationId::random(),
            start: version,
        });

        let excess = generations.len().saturating_sub(MAX_GENERATIONS);
        generations.drain(..excess);

        Self { generations }
    }

    /// The fork point of a reader at `reader_version` and a source at `source_version`.
    ///
    /// Up to the fork point, both replicas have the same files. It's where the latest generation
    /// they share ends: the earlier of its end on the reader and its end on the source. A
    /// generation ends where the next one starts, or at the replica's version for the last one.
    ///
    /// `None` if the lists share no generation.
    ///
    /// Matching one generation is enough: an id is created at one recovery, and the list before
    /// it is copied together with it. So it also works when old generations were dropped from one
    /// of the lists.
    pub fn fork_point(
        reader: &Self,
        reader_version: SeqNumberType,
        source: &Self,
        source_version: SeqNumberType,
    ) -> Option<SeqNumberType> {
        let reader = reader.visible(reader_version);
        let source = source.visible(source_version);

        let (reader_index, source_index) = reader.generations.iter().enumerate().rev().find_map(
            |(reader_index, generation)| {
                let source_index = source
                    .generations
                    .iter()
                    .position(|other| other == generation)?;
                Some((reader_index, source_index))
            },
        )?;

        let reader_end = reader.end_of(reader_index, reader_version);
        let source_end = source.end_of(source_index, source_version);

        Some(reader_end.min(source_end))
    }

    /// How a reader at `reader_version` syncs from a source at `source_version`.
    pub fn sync_kind(
        reader: &Self,
        reader_version: SeqNumberType,
        source: &Self,
        source_version: SeqNumberType,
    ) -> SyncKind {
        match Self::fork_point(reader, reader_version, source, source_version) {
            Some(fork_point) if reader_version <= fork_point => SyncKind::Forward { fork_point },
            Some(fork_point) => SyncKind::Rewind { fork_point },
            None => SyncKind::Full,
        }
    }

    /// Where the generation at `index` ends, on a shard at `version`.
    fn end_of(&self, index: usize, version: SeqNumberType) -> SeqNumberType {
        match self.generations.get(index + 1) {
            Some(next) => next.start,
            None => version,
        }
    }

    /// Loads the generations of the shard at `shard_path`.
    ///
    /// A shard without the file, with a file that can't be parsed, or with an empty list gets a
    /// fresh generation starting at its current `version`, which is saved. A fresh generation is
    /// always safe: at worst, the next partial snapshot sync copies the whole shard.
    ///
    /// A file that exists but can't be read, for example because of a permission or IO error, is
    /// kept on disk: the shard loads with a fresh generation that isn't saved, and the next load
    /// tries the file again.
    ///
    /// Never fails: if the list can't be saved, the shard still loads with it, and the next load
    /// tries again.
    pub fn load_or_start(shard_path: &Path, version: SeqNumberType) -> Self {
        let path = generations_path(shard_path);

        if path.exists() {
            let bytes = match fs_err::read(&path) {
                Ok(bytes) => bytes,
                Err(err) => {
                    log::error!(
                        "Failed to read shard generations, keeping the file and loading with a \
                         new generation that isn't saved: {err}",
                    );
                    return Self::starting_at(version);
                }
            };

            match serde_json::from_slice::<Self>(&bytes) {
                Ok(generations) if !generations.generations.is_empty() => return generations,
                Ok(_) => {
                    log::warn!(
                        "Shard generations in {} are empty, starting a new generation",
                        path.display(),
                    );
                }
                Err(err) => {
                    log::warn!(
                        "Failed to parse shard generations from {}, starting a new generation: {err}",
                        path.display(),
                    );
                }
            }
        }

        let generations = Self::starting_at(version);
        if let Err(err) = generations.save(shard_path) {
            log::warn!(
                "Failed to save shard generations to {}, the shard loads without saving them: {err}",
                path.display(),
            );
        }
        generations
    }

    /// Saves the generations of the shard at `shard_path`, replacing any existing ones.
    pub fn save(&self, shard_path: &Path) -> std::io::Result<()> {
        common::fs::atomic_save_json(&generations_path(shard_path), self)
    }
}
