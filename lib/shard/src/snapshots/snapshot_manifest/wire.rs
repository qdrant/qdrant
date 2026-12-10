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
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::SnapshotManifest;
use crate::generations::ShardGenerations;

#[cfg(test)]
mod tests;

const GENERATIONS_KEY: &str = "generations";
const SEGMENTS_KEY: &str = "segments";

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
        // The format is picked by its keys, instead of trying both formats, so that an error says
        // what's wrong in the format the manifest is in. Segment ids are never `generations` or
        // `segments`.
        let value = serde_json::Value::deserialize(deserializer)?;
        let is_with_generations = value.as_object().is_some_and(|object| {
            object.contains_key(GENERATIONS_KEY) || object.contains_key(SEGMENTS_KEY)
        });

        let manifest = if is_with_generations {
            let WithGenerations {
                generations,
                segments,
            } = WithGenerations::deserialize(value).map_err(D::Error::custom)?;

            Self {
                generations,
                segments,
            }
        } else {
            // Format before generations
            let segments =
                HashMap::<String, SegmentManifest>::deserialize(value).map_err(D::Error::custom)?;

            Self {
                generations: None,
                segments,
            }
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
#[serde(deny_unknown_fields)]
struct WithGenerations {
    #[serde(default)]
    generations: Option<ShardGenerations>,
    segments: HashMap<String, SegmentManifest>,
}
