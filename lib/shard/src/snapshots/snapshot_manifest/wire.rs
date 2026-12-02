//! JSON format of [`SnapshotManifest`].
//!
//! Before lineage ids, the manifest was serialized as a bare map of segment id to segment
//! manifest. It's also the request body of `POST .../snapshot/partial/create`, so a newer
//! peer may send it to an older one, and the other way around:
//!
//! - Parsing accepts both the bare map and `{"lineage_id": ..., "segments": {...}}`.
//! - A manifest without a lineage id is serialized as a bare map, so manifests from Edge
//!   shards keep their format.
//!
//! Older versions reject the new format, because they parse every key as a segment id. Send
//! [`SnapshotManifest::segments`] to a peer that may be older, and pass the lineage id
//! separately.

use std::collections::HashMap;

use segment::data_types::manifest::SegmentManifest;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::SnapshotManifest;
use crate::lineage::LineageId;

impl Serialize for SnapshotManifest {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self {
            lineage_id,
            segments,
        } = self;

        match lineage_id {
            Some(lineage_id) => WithLineageRef {
                lineage_id: Some(*lineage_id),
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
            SnapshotManifestWire::WithLineage(WithLineage {
                lineage_id,
                segments,
            }) => Self {
                lineage_id,
                segments,
            },
            SnapshotManifestWire::Segments(segments) => Self {
                lineage_id: None,
                segments,
            },
        };

        Ok(manifest)
    }
}

#[derive(Serialize)]
struct WithLineageRef<'a> {
    lineage_id: Option<LineageId>,
    segments: &'a HashMap<String, SegmentManifest>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SnapshotManifestWire {
    /// Tried first. Segment ids aren't `lineage_id` or `segments`, so a bare map of segments
    /// never matches, including an empty one, because `segments` is required.
    WithLineage(WithLineage),
    /// Format before lineage ids
    Segments(HashMap<String, SegmentManifest>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WithLineage {
    lineage_id: Option<LineageId>,
    segments: HashMap<String, SegmentManifest>,
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use segment::data_types::manifest::FileVersion;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    fn segment_manifest() -> SegmentManifest {
        SegmentManifest {
            segment_id: "9a3c3b1e-2a4f-4d7e-9a43-0b1f0c6f9f10".to_string(),
            segment_version: 5,
            file_versions: HashMap::from([(PathBuf::from("a.dat"), FileVersion::Version(3))]),
        }
    }

    fn manifest(lineage_id: Option<LineageId>) -> SnapshotManifest {
        let mut manifest = SnapshotManifest::default();
        manifest.add(segment_manifest());
        manifest.set_lineage_id(lineage_id);
        manifest
    }

    fn lineage_id() -> LineageId {
        serde_json::from_value(json!("6f0f8a35-8a43-4b26-9b0e-6a1e5b0c2d11")).unwrap()
    }

    #[test]
    fn test_without_lineage_serializes_as_bare_map() {
        let manifest = manifest(None);
        let json = serde_json::to_value(&manifest).unwrap();
        assert_eq!(
            json,
            serde_json::to_value(HashMap::from([(
                segment_manifest().segment_id,
                segment_manifest(),
            )]))
            .unwrap(),
        );

        let parsed: SnapshotManifest = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, manifest);
    }

    #[test]
    fn test_with_lineage_roundtrip() {
        let manifest = manifest(Some(lineage_id()));
        let json = serde_json::to_value(&manifest).unwrap();
        assert_eq!(
            json["lineage_id"],
            json!("6f0f8a35-8a43-4b26-9b0e-6a1e5b0c2d11")
        );
        assert!(json["segments"].is_object());

        let parsed: SnapshotManifest = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, manifest);
    }

    #[test]
    fn test_parse_old_format() {
        let segment = serde_json::to_value(segment_manifest()).unwrap();
        let json = json!({ segment_manifest().segment_id: segment });

        let parsed: SnapshotManifest = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, manifest(None));
    }

    #[test]
    fn test_parse_empty() {
        let parsed: SnapshotManifest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(parsed, SnapshotManifest::default());

        let parsed: SnapshotManifest = serde_json::from_value(json!({ "segments": {} })).unwrap();
        assert_eq!(parsed, SnapshotManifest::default());

        let parsed: SnapshotManifest =
            serde_json::from_value(json!({ "lineage_id": null, "segments": {} })).unwrap();
        assert_eq!(parsed, SnapshotManifest::default());
    }

    #[test]
    fn test_parse_new_format_without_lineage() {
        let segments = serde_json::to_value(manifest(None)).unwrap();
        let parsed: SnapshotManifest =
            serde_json::from_value(json!({ "segments": segments })).unwrap();
        assert_eq!(parsed, manifest(None));
    }

    #[test]
    fn test_parse_rejects_invalid() {
        // Not a segment manifest, and not the new format
        assert!(serde_json::from_value::<SnapshotManifest>(json!({ "lineage_id": "x" })).is_err());
        assert!(
            serde_json::from_value::<SnapshotManifest>(json!({
                "lineage_id": Uuid::nil(),
                "segments": {},
                "extra": 1,
            }))
            .is_err()
        );
    }

    /// The format a peer before lineage ids parses: every key must be a segment manifest
    #[test]
    fn test_segments_parse_as_old_format() {
        let manifest = manifest(Some(lineage_id()));
        let json = serde_json::to_value(manifest.segments()).unwrap();
        let old: HashMap<String, SegmentManifest> = serde_json::from_value(json).unwrap();
        assert_eq!(&old, manifest.segments());
    }
}
