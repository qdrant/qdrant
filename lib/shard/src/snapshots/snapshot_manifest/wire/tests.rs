use std::path::PathBuf;

use segment::data_types::manifest::FileVersion;
use serde_json::json;

use super::*;

fn segment_manifest() -> SegmentManifest {
    SegmentManifest {
        segment_id: "9a3c3b1e-2a4f-4d7e-9a43-0b1f0c6f9f10".to_string(),
        segment_version: 5,
        file_versions: HashMap::from([(PathBuf::from("a.dat"), FileVersion::Version(3))]),
    }
}

fn manifest(generations: Option<ShardGenerations>) -> SnapshotManifest {
    let mut manifest = SnapshotManifest::default();
    manifest.add(segment_manifest());
    manifest.set_generations(generations);
    manifest
}

fn generations_json() -> serde_json::Value {
    json!([
        { "id": "6f0f8a35-8a43-4b26-9b0e-6a1e5b0c2d11", "start": 0 },
        { "id": "0c5ae0d4-4b52-4bd8-a1b6-3b0f6c7e8f21", "start": 3 },
    ])
}

fn generations() -> ShardGenerations {
    serde_json::from_value(generations_json()).unwrap()
}

fn segments_json() -> serde_json::Value {
    json!({ segment_manifest().segment_id: segment_manifest() })
}

#[test]
fn test_without_generations_serializes_as_bare_map() {
    let manifest = manifest(None);
    let json = serde_json::to_value(&manifest).unwrap();
    assert_eq!(json, segments_json());

    let parsed: SnapshotManifest = serde_json::from_value(json).unwrap();
    assert_eq!(parsed, manifest);
}

#[test]
fn test_with_generations_roundtrip() {
    let manifest = manifest(Some(generations()));
    let json = serde_json::to_value(&manifest).unwrap();
    assert_eq!(
        json,
        json!({ "generations": generations_json(), "segments": segments_json() }),
    );

    let parsed: SnapshotManifest = serde_json::from_value(json).unwrap();
    assert_eq!(parsed, manifest);
}

/// A shard without visible generations still has a known history: none in common with anyone
#[test]
fn test_empty_generations_roundtrip() {
    let manifest = manifest(Some(ShardGenerations::default()));
    let json = serde_json::to_value(&manifest).unwrap();
    assert_eq!(json["generations"], json!([]));

    let parsed: SnapshotManifest = serde_json::from_value(json).unwrap();
    assert_eq!(parsed, manifest);
}

#[test]
fn test_parse_old_format() {
    let parsed: SnapshotManifest = serde_json::from_value(segments_json()).unwrap();
    assert_eq!(parsed, manifest(None));
}

#[test]
fn test_parse_empty() {
    let parsed: SnapshotManifest = serde_json::from_value(json!({})).unwrap();
    assert_eq!(parsed, SnapshotManifest::default());

    let parsed: SnapshotManifest = serde_json::from_value(json!({ "segments": {} })).unwrap();
    assert_eq!(parsed, SnapshotManifest::default());

    let parsed: SnapshotManifest =
        serde_json::from_value(json!({ "generations": null, "segments": {} })).unwrap();
    assert_eq!(parsed, SnapshotManifest::default());
}

#[test]
fn test_parse_new_format_without_generations() {
    let parsed: SnapshotManifest =
        serde_json::from_value(json!({ "segments": segments_json() })).unwrap();
    assert_eq!(parsed, manifest(None));
}

#[test]
fn test_parse_rejects_invalid() {
    // Not a segment manifest, and not the new format
    assert!(serde_json::from_value::<SnapshotManifest>(json!({ "generations": [] })).is_err());
    assert!(
        serde_json::from_value::<SnapshotManifest>(json!({
            "generations": [],
            "segments": {},
            "extra": 1,
        }))
        .is_err()
    );
}

/// Errors say what's wrong in the format the manifest is in
#[test]
fn test_parse_error_names_the_problem() {
    let decreasing = json!({
        "generations": [
            { "id": "00000000-0000-0000-0000-00000000000a", "start": 10 },
            { "id": "00000000-0000-0000-0000-00000000000b", "start": 5 },
        ],
        "segments": {},
    });
    let err = serde_json::from_value::<SnapshotManifest>(decreasing).unwrap_err();
    assert!(err.to_string().contains("must not decrease"), "{err}");

    let missing_segments = json!({ "generations": [] });
    let err = serde_json::from_value::<SnapshotManifest>(missing_segments).unwrap_err();
    assert!(err.to_string().contains("segments"), "{err}");
}

/// The format a peer before generations parses: every key must be a segment manifest
#[test]
fn test_segments_parse_as_old_format() {
    let manifest = manifest(Some(generations()));
    let json = serde_json::to_value(manifest.segments()).unwrap();
    let old: HashMap<String, SegmentManifest> = serde_json::from_value(json).unwrap();
    assert_eq!(&old, manifest.segments());
}

#[test]
fn test_same_segments_ignores_generations() {
    assert!(manifest(Some(generations())).same_segments(&manifest(None)));
    assert_ne!(manifest(Some(generations())), manifest(None));
}

#[test]
fn test_max_version() {
    assert_eq!(SnapshotManifest::default().max_version(), 0);
    assert_eq!(manifest(None).max_version(), 5);
}
