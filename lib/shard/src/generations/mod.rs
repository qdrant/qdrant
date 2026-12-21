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
//!   recovered version, see [`ShardGenerations::recovered`] and [`ShardHistory::restore`].
//! - Restarts and transfers that apply updates through the shard's own WAL don't change the list.
//!
//! So the updates of each generation happen on one replica only.

use std::io;
use std::path::Path;

use schemars::JsonSchema;
use segment::types::SeqNumberType;
use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

use crate::files::generations_path;

#[cfg(feature = "api")]
mod grpc;
mod history;

#[cfg(test)]
mod tests;

pub use self::history::{ShardHistory, SyncKind};

/// The most generations a shard keeps. Older ones are dropped.
///
/// Dropping old generations is always safe: two lists that no longer share any id only lead to a
/// full copy, see [`ShardHistory::sync_kind`].
const MAX_GENERATIONS: usize = 16;

#[derive(Copy, Clone, Debug, Eq, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(rename = "ShardGeneration")]
pub struct Generation {
    /// Random id of the generation
    pub id: Uuid,
    /// Version the generation starts at. It covers the versions above it.
    pub start: SeqNumberType,
}

impl Generation {
    /// A new generation with a random id, starting at `version`.
    pub fn new(version: SeqNumberType) -> Self {
        Self {
            id: Uuid::new_v4(),
            start: version,
        }
    }
}

/// Generations of a local shard, oldest first.
///
/// Starts never decrease. Adding a generation drops the oldest ones past `MAX_GENERATIONS`,
/// see [`Self::recovered`]. A list can be empty only after [`Self::visible`] dropped all of its
/// generations.
///
/// A working shard never changes its list, see `LocalShard::generations` in the `collection`
/// crate: only a list being built for a new or recovered shard is changed in place.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ShardGenerations(Vec<Generation>);

impl ShardGenerations {
    /// A single new generation, starting at `version`.
    ///
    /// For a shard whose history isn't known, such as one created before generations existed.
    pub fn new_at(version: SeqNumberType) -> Self {
        Self(vec![Generation::new(version)])
    }

    /// Loads the generations of the shard at `shard_path`, or starts a new list, which is saved.
    ///
    /// Where the new list starts depends on why there is no list:
    ///
    /// - No file, or an empty list: the shard was created before generations existed. Its
    ///   generation starts at its current `version`, so it's empty and its history stays unknown:
    ///   a partial snapshot keeps the reader's manifest as is, see
    ///   `SnapshotManifest::for_partial_snapshot`. A deleted file can't be told apart from this.
    /// - A file that can't be loaded: the shard's history is lost. Its generation starts at 0,
    ///   so it claims all of the shard's data under an id no other shard has, and the next
    ///   partial snapshot sync, from or to this shard, copies the whole shard.
    ///
    /// Never fails: if the list can't be saved, the shard still loads with it, and the next load
    /// starts another one.
    pub fn load_or_create_at(shard_path: &Path, version: SeqNumberType) -> Self {
        let path = generations_path(shard_path);

        let start = match Self::load(shard_path) {
            Ok(Some(generations)) => return generations,

            Ok(None) => {
                log::warn!(
                    "Starting a new shard generation at version {version}, history unknown: \
                    {} does not exist or has no generations",
                    path.display(),
                );

                version
            }

            Err(err) => {
                log::warn!(
                    "Starting a new shard generation at version 0, \
                     the next partial snapshot sync copies the whole shard: {err}",
                );

                0
            }
        };

        let generations = Self::new_at(start);

        if let Err(err) = generations.save(shard_path) {
            log::warn!(
                "Failed to save shard generations to {}, the shard loads without saving them: {err}",
                path.display(),
            );
        }

        generations
    }

    /// Loads the generations of the shard at `shard_path`, or `None` if it has none: no
    /// generations file, like a shard created before generations existed, or an empty list.
    fn load(shard_path: &Path) -> io::Result<Option<Self>> {
        let path = generations_path(shard_path);

        if !path.exists() {
            return Ok(None);
        }

        let generations: Self = common::fs::read_json(&path)?;

        if generations.is_empty() {
            return Ok(None);
        }

        Ok(Some(generations))
    }

    /// Saves the generations of the shard at `shard_path`, replacing any existing ones.
    pub fn save(&self, shard_path: &Path) -> io::Result<()> {
        common::fs::atomic_save_json(&generations_path(shard_path), self)
    }

    /// The list of a shard recovered from a snapshot of `source` at `version`.
    ///
    /// Copies the source's [visible](Self::visible) list and adds a new generation with a new id,
    /// starting at `version`. The source's generations that start at or after `version` hold
    /// none of the snapshot's data, and an empty one must not be kept: the recovered shard would
    /// write under the same id as the source, and their diverged data would look like one
    /// history.
    ///
    /// A snapshot without a list, from an older version, doesn't come here: the recovered shard
    /// starts a fresh list when it's loaded, see [`Self::load_or_create_at`].
    #[must_use]
    pub fn recovered(source: &Self, version: SeqNumberType) -> Self {
        let mut generations = source.visible(version);
        generations.add(version);
        generations
    }

    /// The list without generations that are empty at the shard's `version`.
    ///
    /// Drops every generation that starts at or after `version`: it holds none of the versions up
    /// to it. Usually that's at most the last one, of a shard recovered at `version` that hasn't
    /// applied an update since. They carry no information, so they are left out wherever the list
    /// leaves the shard: in snapshots and manifests.
    #[must_use]
    pub fn visible(&self, version: SeqNumberType) -> Self {
        debug_assert_eq!(self.validate(), Ok(()));

        let visible = self
            .0
            .iter()
            .copied()
            .filter(|generation| generation.start < version)
            .collect();

        Self(visible)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn as_slice(&self) -> &[Generation] {
        &self.0
    }

    /// Checks that starts never decrease.
    ///
    /// The order of generations is the history, so a list where starts decrease can't be
    /// repaired. A list longer than [`MAX_GENERATIONS`] is fine: a shard drops its oldest
    /// generations only when it adds a new one, see [`Self::add`].
    fn validate(&self) -> Result<(), String> {
        for [prev, next] in self.0.array_windows() {
            if prev.start > next.start {
                return Err(format!(
                    "generation {} starts at {}, before the previous generation {} at {}",
                    next.id, next.start, prev.id, prev.start,
                ));
            }
        }

        Ok(())
    }

    /// Adds a generation with a new id, starting at `version`, and drops the oldest generations
    /// past [`MAX_GENERATIONS`].
    ///
    /// `version` must not be below the start of the last generation.
    fn add(&mut self, version: SeqNumberType) {
        debug_assert!(
            self.0.last().is_none_or(|last| last.start <= version),
            "new generation at {version} starts before the last one at {}",
            self.0.last().unwrap().start,
        );

        self.0.push(Generation::new(version));
        self.truncate();
    }

    /// Drops the oldest generations past [`MAX_GENERATIONS`].
    fn truncate(&mut self) {
        let excess = self.0.len().saturating_sub(MAX_GENERATIONS);
        self.0.drain(..excess);
    }
}

/// Checks that the list, for example from a file or a peer, is one a shard could have, see
/// `ShardGenerations::validate`. Keeps every generation, even past `MAX_GENERATIONS`.
impl<'de> Deserialize<'de> for ShardGenerations {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let inner = Deserialize::deserialize(deserializer)?;

        let generations = Self(inner);
        generations.validate().map_err(serde::de::Error::custom)?;

        Ok(generations)
    }
}
