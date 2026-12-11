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
//!   recovered version, see `ShardGenerations::recovered` and [`snapshot`].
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
/// full copy.
pub const MAX_GENERATIONS: usize = 16;

/// Identifies one generation: the updates applied by one replica after one recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct GenerationId(Uuid);

impl GenerationId {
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
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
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

impl ShardGenerations {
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

    /// Loads the generations of the shard at `shard_path`.
    ///
    /// A shard without the file, or with a file that can't be read, gets an empty list, which is
    /// saved. `version` is the shard's current version.
    ///
    /// Never fails: if the list can't be saved, the shard still loads with it, and the next load
    /// tries again.
    pub fn load_or_start(shard_path: &Path, _version: SeqNumberType) -> Self {
        let path = generations_path(shard_path);

        if path.exists() {
            match common::fs::read_json::<Self>(&path) {
                Ok(generations) => return generations,
                Err(err) => {
                    log::warn!(
                        "Failed to load shard generations from {}, starting an empty list: {err}",
                        path.display(),
                    );
                }
            }
        }

        let generations = Self::default();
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
