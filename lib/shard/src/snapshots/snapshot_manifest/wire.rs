//! JSON format of [`SnapshotManifest`].
//!
//! Before generations, the manifest was serialized as a bare map of segment id to segment
//! manifest. It's also the request body of `POST .../snapshot/partial/create`, so a newer peer
//! may send it to an older one, and the other way around:
//!
//! - Parsing accepts both the bare map and `{"generations": [...], "segments": {...}}`.
//! - A manifest without generations is serialized as a bare map, so manifests from Edge shards
//!   and older versions keep their format.
//!
//! Older versions reject the new format with 400 Bad Request, because they parse every key as a
//! segment id. A newer reader doesn't retry without generations: partial snapshots aren't
//! deployed with older versions, so the sync fails.

use std::collections::HashMap;

use segment::data_types::manifest::SegmentManifest;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::SnapshotManifest;
use crate::generations::ShardGenerations;

#[cfg(test)]
mod tests;

impl Serialize for SnapshotManifest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self {
            generations,
            segments,
        } = self;

        match generations {
            Some(generations) => WithGenerationsRef {
                generations,
                segments,
            }
            .serialize(serializer),
            None => segments.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for SnapshotManifest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let manifest = match SnapshotManifestWire::deserialize(deserializer)? {
            SnapshotManifestWire::WithGenerations(WithGenerations {
                generations,
                segments,
            }) => Self {
                generations,
                segments,
            },
            SnapshotManifestWire::Segments(segments) => Self {
                generations: None,
                segments,
            },
        };

        Ok(manifest)
    }
}

#[derive(Serialize)]
struct WithGenerationsRef<'a> {
    generations: &'a ShardGenerations,
    segments: &'a HashMap<String, SegmentManifest>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SnapshotManifestWire {
    /// Tried first. Segment ids aren't `generations` or `segments`, so a bare map of segments
    /// never matches, including an empty one, because `segments` is required.
    WithGenerations(WithGenerations),
    /// Format before generations
    Segments(HashMap<String, SegmentManifest>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WithGenerations {
    #[serde(default)]
    generations: Option<ShardGenerations>,
    segments: HashMap<String, SegmentManifest>,
}
