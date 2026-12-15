use std::path::{Component, Path};

use actix_files::HiddenFilesPolicy;
use actix_web::dev::HttpServiceFactory;
use actix_web::http::header::HeaderValue;
use actix_web::middleware::DefaultHeaders;
use actix_web::web;

use crate::settings::Settings;

const DEFAULT_STATIC_DIR: &str = "./static";
pub const WEB_UI_PATH: &str = "/dashboard";

pub fn web_ui_folder(settings: &Settings) -> Option<String> {
    let web_ui_enabled = settings.service.enable_static_content.unwrap_or(true);

    if web_ui_enabled {
        let static_folder = settings
            .service
            .static_content_dir
            .clone()
            .unwrap_or_else(|| DEFAULT_STATIC_DIR.to_string());
        let static_folder_path = Path::new(&static_folder);
        if !static_folder_path.exists() || !static_folder_path.is_dir() {
            // enabled BUT folder does not exist
            log::warn!(
                "Static content folder for Web UI '{}' does not exist",
                static_folder_path.display(),
            );
            None
        } else {
            // enabled AND folder exists
            Some(static_folder)
        }
    } else {
        // not enabled
        None
    }
}

pub fn web_ui_factory(static_folder: &str) -> impl HttpServiceFactory + use<> {
    web::scope(WEB_UI_PATH)
        .wrap(DefaultHeaders::new().add(("X-Frame-Options", HeaderValue::from_static("DENY"))))
        .service(
            actix_files::Files::new("/", static_folder)
                .index_file("index.html")
                // Since 0.7.6, actix-files canonicalizes the requested path and rejects it if the
                // *resolved* path contains any dot-prefixed component. Kubernetes mounts ConfigMap
                // files as symlinks into hidden directories
                // (`data.json -> ..data/data.json -> ..2026_01_01_xx/data.json`), so a ConfigMap
                // mounted into the static folder (e.g. the Cloud UI config) would return 404.
                // Allow hidden components in the resolved path (except on Windows, see
                // `RESOLVED_PATH_HIDDEN_FILES_POLICY`), but keep rejecting hidden segments in the
                // request path itself, which is what actix-files 0.7.5 did.
                .hidden_files_policy(RESOLVED_PATH_HIDDEN_FILES_POLICY)
                .path_filter(|path, _| !has_hidden_component(path)),
        )
}

/// Hidden-files policy that actix-files applies to the request path and to the resolved path.
///
/// On Windows, keep rejecting hidden components in the resolved path: an 8.3 short name
/// (e.g. `ENV~1` for `.env`) has no leading dot in the request, so only the resolved-path check
/// catches it (GHSA-8hcm-m7r7-frwc). actix-files 0.7.5 did this check on Windows only.
/// ConfigMap symlink mounts don't exist on Windows, so nothing is lost there.
#[cfg(windows)]
const RESOLVED_PATH_HIDDEN_FILES_POLICY: HiddenFilesPolicy = HiddenFilesPolicy::Deny;

/// Hidden-files policy that actix-files applies to the request path and to the resolved path.
///
/// Elsewhere, allow hidden components in the resolved path so ConfigMap symlinks into
/// `..data/` resolve. Hidden request segments are rejected by the `path_filter`.
#[cfg(not(windows))]
const RESOLVED_PATH_HIDDEN_FILES_POLICY: HiddenFilesPolicy = HiddenFilesPolicy::AllowAll;

fn has_hidden_component(path: &Path) -> bool {
    path.components().any(|component| match component {
        Component::Normal(name) => name.as_encoded_bytes().starts_with(b"."),
        Component::CurDir | Component::ParentDir => true,
        Component::Prefix(_) | Component::RootDir => false,
    })
}

#[cfg(test)]
mod tests {
    use actix_web::App;
    use actix_web::http::StatusCode;
    use actix_web::http::header::{self, HeaderMap};
    use actix_web::test::{self, TestRequest};

    use super::*;

    fn assert_html_custom_headers(headers: &HeaderMap) {
        let content_type = header::HeaderValue::from_static("text/html; charset=utf-8");
        assert_eq!(headers.get(header::CONTENT_TYPE), Some(&content_type));
        let x_frame_options = header::HeaderValue::from_static("DENY");
        assert_eq!(headers.get(header::X_FRAME_OPTIONS), Some(&x_frame_options),);
    }

    #[actix_web::test]
    async fn test_web_ui() {
        let static_dir = String::from("static");
        let mut settings = Settings::new(None).unwrap();
        settings.service.static_content_dir = Some(static_dir.clone());

        let maybe_static_folder = web_ui_folder(&settings);
        if maybe_static_folder.is_none() {
            println!("Skipping test because the static folder was not found.");
            return;
        }

        let static_folder = maybe_static_folder.unwrap();
        let srv = test::init_service(App::new().service(web_ui_factory(&static_folder))).await;

        // Index path (no trailing slash)
        let req = TestRequest::with_uri(WEB_UI_PATH).to_request();
        let res = test::call_service(&srv, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        let headers = res.headers();
        assert_html_custom_headers(headers);
        // Index path (trailing slash)
        let req = TestRequest::with_uri(format!("{WEB_UI_PATH}/").as_str()).to_request();
        let res = test::call_service(&srv, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        let headers = res.headers();
        assert_html_custom_headers(headers);
        // Index path (index.html file)
        let req = TestRequest::with_uri(format!("{WEB_UI_PATH}/index.html").as_str()).to_request();
        let res = test::call_service(&srv, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        let headers = res.headers();
        assert_html_custom_headers(headers);
        // Static asset (favicon.ico)
        let req = TestRequest::with_uri(format!("{WEB_UI_PATH}/favicon.ico").as_str()).to_request();
        let res = test::call_service(&srv, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        let headers = res.headers();
        assert_eq!(
            headers.get(header::CONTENT_TYPE),
            Some(&header::HeaderValue::from_static("image/x-icon")),
        );
        // Non-existing path (404 Not Found)
        let fake_path = uuid::Uuid::new_v4().to_string();
        let srv = test::init_service(App::new().service(web_ui_factory(&fake_path))).await;

        let req = TestRequest::with_uri(WEB_UI_PATH).to_request();
        let res = test::call_service(&srv, req).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let headers = res.headers();
        assert_eq!(headers.get(header::CONTENT_TYPE), None);
        assert_eq!(headers.get(header::CONTENT_LENGTH), None);
    }

    /// Kubernetes mounts ConfigMap files as symlinks into a hidden, timestamped directory:
    /// `data.json -> ..data/data.json`, `..data -> ..2026_12_15_xx`.
    /// Files served through such symlinks must be reachable, while hidden paths requested
    /// directly must still be rejected.
    #[cfg(unix)]
    #[actix_web::test]
    async fn test_web_ui_configmap_symlinks() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs_err::write(root.join("index.html"), "<html></html>").unwrap();
        fs_err::write(root.join(".env"), "secret").unwrap();

        // ConfigMap-style mount at `<static>/cloud`
        let cloud = root.join("cloud");
        let timestamped = cloud.join("..2026_12_15_10_00_00.123456789");
        fs_err::create_dir_all(&timestamped).unwrap();
        fs_err::write(timestamped.join("data.json"), r#"{"ok":true}"#).unwrap();
        symlink("..2026_12_15_10_00_00.123456789", cloud.join("..data")).unwrap();
        symlink("..data/data.json", cloud.join("data.json")).unwrap();

        let srv =
            test::init_service(App::new().service(web_ui_factory(root.to_str().unwrap()))).await;

        let req = TestRequest::with_uri(&format!("{WEB_UI_PATH}/cloud/data.json")).to_request();
        let res = test::call_service(&srv, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(test::read_body(res).await.as_ref(), br#"{"ok":true}"#);

        // Hidden segments in the request path itself are still rejected
        for uri in [
            format!("{WEB_UI_PATH}/.env"),
            format!("{WEB_UI_PATH}/cloud/..data/data.json"),
            format!("{WEB_UI_PATH}/cloud/..2026_12_15_10_00_00.123456789/data.json"),
        ] {
            let req = TestRequest::with_uri(&uri).to_request();
            let res = test::call_service(&srv, req).await;
            assert!(
                res.status().is_client_error(),
                "expected {uri} to be rejected, got {}",
                res.status(),
            );
        }
    }
}
