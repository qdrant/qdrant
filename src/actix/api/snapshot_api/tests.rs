use mockito::Matcher;
use reqwest::StatusCode;
use segment::data_types::manifest::SegmentManifest;
use shard::generations::ShardGenerations;

use super::*;

const CREATE_PATH: &str = "/collections/test/shards/0/snapshot/partial/create";

fn manifest(generations: Option<ShardGenerations>) -> SnapshotManifest {
    let mut manifest = SnapshotManifest::default();
    manifest.add(SegmentManifest {
        segment_id: "9a3c3b1e-2a4f-4d7e-9a43-0b1f0c6f9f10".to_string(),
        segment_version: 5,
        file_versions: Default::default(),
    });
    manifest.set_generations(generations);
    manifest
}

fn with_generations() -> Matcher {
    Matcher::Regex(r#"^\{"generations":"#.to_string())
}

fn segments_only(manifest: &SnapshotManifest) -> Matcher {
    Matcher::Json(serde_json::to_value(manifest.segments()).unwrap())
}

async fn request(server: &mockito::Server, manifest: &SnapshotManifest) -> reqwest::Response {
    let url = format!("{}{CREATE_PATH}", server.url());
    request_partial_snapshot(&reqwest::Client::new(), &url, manifest)
        .await
        .unwrap()
}

/// A newer write replica accepts the manifest with generations on the first request
#[tokio::test]
async fn test_sends_generations() {
    let manifest = manifest(Some(ShardGenerations::new_shard()));
    let mut server = mockito::Server::new_async().await;

    let accepted = server
        .mock("POST", CREATE_PATH)
        .match_body(with_generations())
        .with_status(200)
        .create_async()
        .await;
    let fallback = server
        .mock("POST", CREATE_PATH)
        .match_body(segments_only(&manifest))
        .with_status(200)
        .expect(0)
        .create_async()
        .await;

    let response = request(&server, &manifest).await;

    assert_eq!(response.status(), StatusCode::OK);
    accepted.assert_async().await;
    fallback.assert_async().await;
}

/// An older write replica rejects generations, and accepts the same manifest as a bare map
#[tokio::test]
async fn test_retries_segments_only_on_bad_request() {
    let manifest = manifest(Some(ShardGenerations::new_shard()));
    let mut server = mockito::Server::new_async().await;

    let rejected = server
        .mock("POST", CREATE_PATH)
        .match_body(with_generations())
        .with_status(400)
        .create_async()
        .await;
    let fallback = server
        .mock("POST", CREATE_PATH)
        .match_body(segments_only(&manifest))
        .with_status(200)
        .create_async()
        .await;

    let response = request(&server, &manifest).await;

    assert_eq!(response.status(), StatusCode::OK);
    rejected.assert_async().await;
    fallback.assert_async().await;
}

/// A manifest without generations is already a bare map, so a 400 is returned as is
#[tokio::test]
async fn test_no_retry_without_generations() {
    let manifest = manifest(None);
    let mut server = mockito::Server::new_async().await;

    let rejected = server
        .mock("POST", CREATE_PATH)
        .match_body(segments_only(&manifest))
        .with_status(400)
        .expect(1)
        .create_async()
        .await;

    let response = request(&server, &manifest).await;

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    rejected.assert_async().await;
}
