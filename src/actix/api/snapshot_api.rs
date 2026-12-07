use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use ::common::ambient::AmbientFutureExt;
use ::common::reason::reason;
use ::common::tempfile_ext::MaybeTempPath;
use actix_multipart::form::MultipartForm;
use actix_multipart::form::tempfile::TempFile;
use actix_web::{Responder, Result, delete, get, post, put, web};
use actix_web_validator as valid;
use collection::common::file_utils::move_file;
use collection::common::sha_256;
use collection::common::snapshot_stream::SnapshotStream;
use collection::operations::snapshot_ops::{
    ShardSnapshotLocation, ShardSnapshotRecover, SnapshotPriority, SnapshotRecover,
};
use collection::operations::types::CollectionError;
use collection::operations::verification::new_unchecked_verification_pass;
use collection::shards::shard_holder::shard_not_found_error;
use fs_err as fs;
use fs_err::tokio as tokio_fs;
use futures::{FutureExt as _, StreamExt as _, TryFutureExt as _};
use reqwest::Url;
use schemars::JsonSchema;
use segment::common::BYTES_IN_MB;
use serde::{Deserialize, Serialize};
use shard::generations::ShardGenerations;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::{RecoveryType, SnapshotManifest};
use storage::content_manager::errors::{StorageError, StorageResult};
use storage::content_manager::snapshots::recover::do_recover_from_snapshot;
use storage::content_manager::snapshots::{
    do_create_full_snapshot, do_delete_collection_snapshot, do_delete_full_snapshot,
    do_list_full_snapshots,
};
use storage::content_manager::toc::TableOfContent;
use storage::dispatcher::Dispatcher;
use storage::rbac::AccessRequirements;
use tokio::io::AsyncWriteExt as _;
use uuid::Uuid;
use validator::Validate;

use super::{
    CollectionPath, CollectionShardPath, CollectionShardSnapshotPath, CollectionSnapshotPath,
    StrictCollectionPath,
};
use crate::actix::auth::{ActixAccessManage, ActixAuth};
use crate::actix::helpers::{self, HttpError};
use crate::common;
use crate::common::auth::Auth;
use crate::common::collections::*;
use crate::common::http_client::HttpClient;
use crate::common::snapshots::try_take_partial_snapshot_recovery_lock;
use crate::settings::ServiceConfig;

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct SnapshotUploadingParam {
    pub wait: Option<bool>,
    pub priority: Option<SnapshotPriority>,

    /// Optional SHA256 checksum to verify snapshot integrity before recovery.
    #[serde(default)]
    #[validate(custom(function = "::common::validation::validate_sha256_hash"))]
    pub checksum: Option<String>,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct SnapshottingParam {
    pub wait: Option<bool>,
}

#[derive(MultipartForm)]
pub struct SnapshottingForm {
    snapshot: TempFile,
}

// Actix specific code
pub async fn do_get_full_snapshot(
    toc: &TableOfContent,
    auth: &Auth,
    snapshot_name: &str,
) -> Result<SnapshotStream, HttpError> {
    auth.check_global_access(AccessRequirements::new(), "get_full_snapshot")?;
    let snapshots_storage_manager = toc.get_snapshots_storage_manager()?;
    let snapshot_path =
        snapshots_storage_manager.get_full_snapshot_path(toc.snapshots_path(), snapshot_name)?;
    let snapshot_stream = snapshots_storage_manager
        .get_snapshot_stream(&snapshot_path)
        .await?;
    Ok(snapshot_stream)
}

pub async fn do_save_uploaded_snapshot(
    toc: &TableOfContent,
    collection_name: &str,
    snapshot: TempFile,
) -> Result<Url, StorageError> {
    let filename = snapshot
        .file_name
        // Sanitize the file name:
        // - only take the top level path (no directories such as ../)
        // - require the file name to be valid UTF-8
        .and_then(|x| {
            Path::new(&x)
                .file_name()
                .map(|filename| filename.to_owned())
        })
        .and_then(|x| x.to_str().map(|x| x.to_owned()))
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let collection_snapshot_path = toc.snapshots_path_for_collection(collection_name);
    if !collection_snapshot_path.exists() {
        log::debug!("Creating missing collection snapshots directory for {collection_name}");
        toc.create_snapshots_path(collection_name).await?;
    }

    let path = collection_snapshot_path.join(filename);

    move_file(snapshot.file.path(), &path).await?;

    let absolute_path = fs::canonicalize(&path)?;

    let snapshot_location = Url::from_file_path(&absolute_path).map_err(|_| {
        StorageError::service_error(format!(
            "Failed to convert path to URL: {}",
            absolute_path.display()
        ))
    })?;

    Ok(snapshot_location)
}

// Actix specific code
pub async fn do_get_snapshot(
    toc: &TableOfContent,
    auth: &Auth,
    collection_name: &str,
    snapshot_name: &str,
) -> Result<SnapshotStream, HttpError> {
    let collection_pass = auth.check_collection_access(
        collection_name,
        AccessRequirements::new().extras(),
        "get_snapshot",
    )?;
    let collection: Arc<collection::collection::Collection> =
        toc.get_collection(&collection_pass).await?;
    let snapshot_storage_manager = collection.get_snapshots_storage_manager()?;
    let snapshot_path =
        snapshot_storage_manager.get_snapshot_path(collection.snapshots_path(), snapshot_name)?;
    let snapshot_stream = snapshot_storage_manager
        .get_snapshot_stream(&snapshot_path)
        .await?;
    Ok(snapshot_stream)
}

#[get("/collections/{collection_name}/snapshots")]
async fn list_snapshots(
    dispatcher: web::Data<Dispatcher>,
    collection: valid::Path<CollectionPath>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // Nothing to verify.
    let pass = new_unchecked_verification_pass();

    helpers::time(do_list_snapshots(
        dispatcher.toc(&auth, &pass),
        &auth,
        &collection.collection_name,
    ))
    .await
}

#[post("/collections/{collection_name}/snapshots")]
async fn create_snapshot(
    dispatcher: web::Data<Dispatcher>,
    collection: valid::Path<CollectionPath>,
    params: valid::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // Nothing to verify.
    let pass = new_unchecked_verification_pass();

    let collection_name = collection.into_inner().collection_name;

    let future = async move {
        do_create_snapshot(
            dispatcher.toc(&auth, &pass).clone(),
            &auth,
            &collection_name,
        )
        .await
    };

    helpers::time_or_accept(future, params.wait.unwrap_or(true)).await
}

#[post("/collections/{collection_name}/snapshots/upload")]
async fn upload_snapshot(
    // NOTE: this extractor must come *before* `MultipartForm` so that
    // unauthorized requests are rejected before the body is spooled to disk
    // (GHSA-3v92-w72v-j994).
    early_auth: ActixAccessManage,
    dispatcher: web::Data<Dispatcher>,
    http_client: web::Data<HttpClient>,
    collection: valid::Path<StrictCollectionPath>,
    MultipartForm(form): MultipartForm<SnapshottingForm>,
    params: valid::Query<SnapshotUploadingParam>,
) -> impl Responder {
    let auth = early_auth.auth;
    let wait = params.wait;

    // Nothing to verify.
    let pass = new_unchecked_verification_pass();

    let future = async move {
        let snapshot = form.snapshot;

        if let Some(checksum) = &params.checksum {
            let snapshot_checksum = sha_256::hash_file(snapshot.file.path()).await?;
            if !sha_256::hashes_equal(&snapshot_checksum, checksum) {
                return Err(StorageError::checksum_mismatch(snapshot_checksum, checksum));
            }
        }

        let snapshot_location = do_save_uploaded_snapshot(
            dispatcher.toc(&auth, &pass),
            &collection.collection_name,
            snapshot,
        )
        .await?;

        // Snapshot is a local file, we do not need an API key for that
        let http_client = http_client.client(None)?;

        let snapshot_recover = SnapshotRecover {
            location: snapshot_location,
            priority: params.priority,
            checksum: None,
            api_key: None,
        };

        do_recover_from_snapshot(
            dispatcher.get_ref(),
            &collection.collection_name,
            snapshot_recover,
            auth,
            http_client,
        )
        .await
    };

    helpers::time_or_accept(future, wait.unwrap_or(true)).await
}

#[put("/collections/{collection_name}/snapshots/recover")]
async fn recover_from_snapshot(
    dispatcher: web::Data<Dispatcher>,
    http_client: web::Data<HttpClient>,
    service_config: web::Data<ServiceConfig>,
    collection: valid::Path<CollectionPath>,
    request: valid::Json<SnapshotRecover>,
    params: valid::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    let future = async move {
        let snapshot_recover = request.into_inner();

        if !service_config.enable_snapshot_url_recovery
            && matches!(snapshot_recover.location.scheme(), "http" | "https")
        {
            return Err(StorageError::forbidden(
                "Snapshot recovery from remote URLs is disabled in the configuration",
            ));
        }

        let http_client = http_client.client(snapshot_recover.api_key.as_deref())?;

        do_recover_from_snapshot(
            dispatcher.get_ref(),
            &collection.collection_name,
            snapshot_recover,
            auth,
            http_client,
        )
        .await
    };

    helpers::time_or_accept(future, params.wait.unwrap_or(true)).await
}

#[get("/collections/{collection_name}/snapshots/{snapshot_name}")]
async fn get_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionSnapshotPath>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // Nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionSnapshotPath {
        collection_name,
        snapshot_name,
    } = path.into_inner();
    do_get_snapshot(
        dispatcher.toc(&auth, &pass),
        &auth,
        &collection_name,
        &snapshot_name,
    )
    .await
}

#[get("/snapshots")]
async fn list_full_snapshots(
    dispatcher: web::Data<Dispatcher>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    helpers::time(do_list_full_snapshots(dispatcher.toc(&auth, &pass), auth)).await
}

#[post("/snapshots")]
async fn create_full_snapshot(
    dispatcher: web::Data<Dispatcher>,
    params: valid::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    let future = async move { do_create_full_snapshot(dispatcher.get_ref(), auth.clone()).await };
    helpers::time_or_accept(future, params.wait.unwrap_or(true)).await
}

#[get("/snapshots/{snapshot_name}")]
async fn get_full_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: web::Path<String>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let snapshot_name = path.into_inner();
    do_get_full_snapshot(dispatcher.toc(&auth, &pass), &auth, &snapshot_name).await
}

#[delete("/snapshots/{snapshot_name}")]
async fn delete_full_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: web::Path<String>,
    params: valid::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    let future = async move {
        let snapshot_name = path.into_inner();
        do_delete_full_snapshot(dispatcher.get_ref(), auth, &snapshot_name).await
    };

    helpers::time_or_accept(future, params.wait.unwrap_or(true)).await
}

#[delete("/collections/{collection_name}/snapshots/{snapshot_name}")]
async fn delete_collection_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionSnapshotPath>,
    params: valid::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    let future = async move {
        let CollectionSnapshotPath {
            collection_name,
            snapshot_name,
        } = path.into_inner();

        do_delete_collection_snapshot(dispatcher.get_ref(), auth, &collection_name, &snapshot_name)
            .await
    };

    helpers::time_or_accept(future, params.wait.unwrap_or(true)).await
}

#[get("/collections/{collection_name}/shards/{shard}/snapshots")]
async fn list_shard_snapshots(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionShardPath {
        collection_name,
        shard,
    } = path.into_inner();

    let future = common::snapshots::list_shard_snapshots(
        dispatcher.toc(&auth, &pass).clone(),
        &auth,
        collection_name,
        shard,
    )
    .map_err(Into::into);

    helpers::time(future).await
}

#[post("/collections/{collection_name}/shards/{shard}/snapshots")]
async fn create_shard_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    query: web::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionShardPath {
        collection_name,
        shard,
    } = path.into_inner();
    let future = async move {
        common::snapshots::create_shard_snapshot(
            dispatcher.toc(&auth, &pass).clone(),
            &auth,
            collection_name,
            shard,
        )
        .await
    };

    helpers::time_or_accept(future, query.wait.unwrap_or(true)).await
}

#[get("/collections/{collection_name}/shards/{shard}/snapshot")]
async fn stream_shard_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    ActixAuth(auth): ActixAuth,
) -> Result<SnapshotStream, HttpError> {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionShardPath {
        collection_name,
        shard,
    } = path.into_inner();
    Ok(common::snapshots::stream_shard_snapshot(
        dispatcher.toc(&auth, &pass).clone(),
        &auth,
        collection_name,
        shard,
        None,
    )
    .await?)
}

// TODO: `PUT` (same as `recover_from_snapshot`) or `POST`!?
#[put("/collections/{collection_name}/shards/{shard}/snapshots/recover")]
async fn recover_shard_snapshot(
    dispatcher: web::Data<Dispatcher>,
    http_client: web::Data<HttpClient>,
    service_config: web::Data<ServiceConfig>,
    path: valid::Path<CollectionShardPath>,
    query: web::Query<SnapshottingParam>,
    valid::Json(request): valid::Json<ShardSnapshotRecover>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let future = async move {
        if !service_config.enable_snapshot_url_recovery
            && let ShardSnapshotLocation::Url(url) = &request.location
            && matches!(url.scheme(), "http" | "https")
        {
            return Err(StorageError::forbidden(
                "Snapshot recovery from remote URLs is disabled in the configuration",
            ));
        }

        let CollectionShardPath {
            collection_name: collection,
            shard,
        } = path.into_inner();

        common::snapshots::recover_shard_snapshot(
            dispatcher.toc(&auth, &pass).clone(),
            &auth,
            collection,
            shard,
            request.location,
            request.priority.unwrap_or_default(),
            request.checksum,
            http_client.as_ref().clone(),
            request.api_key,
            // No transfer sender to identify: this is a user request. The shard transfer
            // priority, the only one that clears the shard, cannot be selected here anyway.
            None,
        )
        .await?;

        Ok(true)
    };

    helpers::time_or_accept(future, query.wait.unwrap_or(true)).await
}

// TODO: `POST` (same as `upload_snapshot`) or `PUT`!?
#[post("/collections/{collection_name}/shards/{shard}/snapshots/upload")]
async fn upload_shard_snapshot(
    // NOTE: this extractor must come *before* `MultipartForm` so that
    // unauthorized requests are rejected before the body is spooled to disk
    // (GHSA-3v92-w72v-j994).
    early_auth: ActixAccessManage,
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    query: valid::Query<SnapshotUploadingParam>,
    MultipartForm(form): MultipartForm<SnapshottingForm>,
) -> impl Responder {
    let ActixAccessManage { auth, multipass } = early_auth;
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionShardPath {
        collection_name: collection,
        shard,
    } = path.into_inner();
    let SnapshotUploadingParam {
        wait,
        priority,
        checksum,
    } = query.into_inner();

    // - `recover_shard_snapshot_impl` is *not* cancel safe
    //   - but the task is *spawned* on the runtime and won't be cancelled, if request is cancelled

    let future = cancel::future::spawn_cancel_on_drop(async move |cancel| {
        let collection_pass = multipass.issue_pass(&collection);

        let cancel_safe = async {
            if let Some(checksum) = checksum {
                let snapshot_checksum = sha_256::hash_file(form.snapshot.file.path()).await?;
                if !sha_256::hashes_equal(&snapshot_checksum, &checksum) {
                    return Err(StorageError::checksum_mismatch(snapshot_checksum, checksum));
                }
            }

            let collection = dispatcher
                .toc(&auth, &pass)
                .get_collection(&collection_pass)
                .await?;
            collection.assert_shard_exists(shard).await?;

            Ok(collection)
        };

        let collection = cancel::future::cancel_on_token(cancel.clone(), cancel_safe).await??;

        let snapshot_data =
            SnapshotData::Packed(MaybeTempPath::from(form.snapshot.file.into_temp_path()));

        // `recover_shard_snapshot_impl` is *not* cancel safe
        common::snapshots::recover_shard_snapshot_impl(
            dispatcher.toc(&auth, &pass),
            &collection,
            shard,
            snapshot_data,
            priority.unwrap_or_default(),
            RecoveryType::Full,
            // Direct API recovery is not tracked as a transfer-side recovery
            None,
            cancel,
        )
        .await?;

        Ok(())
    })
    .map(|res| res.map_err(Into::into).and_then(|res| res));

    helpers::time_or_accept(future, wait.unwrap_or(true)).await
}

#[get("/collections/{collection_name}/shards/{shard}/snapshots/{snapshot}")]
async fn download_shard_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardSnapshotPath>,
    ActixAuth(auth): ActixAuth,
) -> Result<impl Responder, HttpError> {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionShardSnapshotPath {
        collection_name: collection,
        shard,
        snapshot,
    } = path.into_inner();
    let collection_pass = auth.check_collection_access(
        &collection,
        AccessRequirements::new().extras(),
        "download_shard_snapshot",
    )?;
    let collection = dispatcher
        .toc(&auth, &pass)
        .get_collection(&collection_pass)
        .await?;
    let snapshots_storage_manager = collection.get_snapshots_storage_manager()?;
    let snapshot_path = collection
        .shards_holder()
        .read()
        .await
        .get_shard_snapshot_path(collection.snapshots_path(), shard, &snapshot)
        .await?;
    let snapshot_stream = snapshots_storage_manager
        .get_snapshot_stream(&snapshot_path)
        .await?;
    Ok(snapshot_stream)
}

#[delete("/collections/{collection_name}/shards/{shard}/snapshots/{snapshot}")]
async fn delete_shard_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardSnapshotPath>,
    query: web::Query<SnapshottingParam>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let CollectionShardSnapshotPath {
        collection_name: collection,
        shard,
        snapshot,
    } = path.into_inner();
    let future = async move {
        common::snapshots::delete_shard_snapshot(
            dispatcher.toc(&auth, &pass).clone(),
            &auth,
            collection,
            shard,
            snapshot,
        )
        .await
        .map(|_| true)
    };

    helpers::time_or_accept(future, query.wait.unwrap_or(true)).await
}

#[derive(Clone, Debug, Deserialize)]
struct PartialSnapshotCreateParam {
    /// Generations of the manifest sent in the body, in the text form of [`ShardGenerations`].
    ///
    /// Older versions accept only a manifest without generations (a bare map of segments), and
    /// ignore query parameters, so a peer that may be older sends the generations here instead.
    generations: Option<String>,
}

#[post("/collections/{collection_name}/shards/{shard}/snapshot/partial/create")]
async fn create_partial_snapshot(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    query: web::Query<PartialSnapshotCreateParam>,
    manifest: web::Json<SnapshotManifest>,
    ActixAuth(auth): ActixAuth,
) -> Result<SnapshotStream, HttpError> {
    let CollectionShardPath {
        collection_name: collection,
        shard,
    } = path.into_inner();
    let PartialSnapshotCreateParam { generations } = query.into_inner();
    let mut manifest = manifest.into_inner();

    let generations = generations
        .map(|generations| ShardGenerations::from_str(&generations))
        .transpose()
        .map_err(|err| StorageError::bad_request(err.to_string()))?;

    match (manifest.generations(), generations) {
        (Some(in_manifest), Some(in_query)) => {
            if in_manifest != &in_query {
                return Err(StorageError::bad_request(format!(
                    "generations in the manifest ({in_manifest}) \
                     don't match the generations parameter ({in_query})",
                ))
                .into());
            }
        }
        (None, Some(in_query)) => manifest.set_generations(Some(in_query)),
        (Some(_), None) | (None, None) => {}
    }

    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let snapshot_stream = common::snapshots::stream_shard_snapshot(
        dispatcher.toc(&auth, &pass).clone(),
        &auth,
        collection,
        shard,
        Some(manifest),
    )
    .unmeasured(reason("Snapshot APIs aren't measured"))
    .await?;

    Ok(snapshot_stream)
}

#[post("/collections/{collection_name}/shards/{shard}/snapshot/partial/recover")]
async fn recover_partial_snapshot(
    // NOTE: this extractor must come *before* `MultipartForm` so that
    // unauthorized requests are rejected before the body is spooled to disk
    // (GHSA-3v92-w72v-j994).
    early_auth: ActixAccessManage,
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    query: valid::Query<SnapshotUploadingParam>,
    MultipartForm(form): MultipartForm<SnapshottingForm>,
) -> impl Responder {
    let ActixAccessManage { auth, multipass } = early_auth;
    let CollectionShardPath {
        collection_name: collection,
        shard,
    } = path.into_inner();

    let SnapshotUploadingParam {
        wait,
        priority,
        checksum,
    } = query.into_inner();

    // nothing to verify.
    let pass = new_unchecked_verification_pass();

    let try_take_recovery_lock_future =
        try_take_partial_snapshot_recovery_lock(&dispatcher, &collection, shard, &auth, &pass);

    let recovery_lock = match try_take_recovery_lock_future.await {
        Ok(recovery_lock) => recovery_lock,

        Err(StorageError::ShardUnavailable { .. }) => {
            return helpers::already_in_progress_response();
        }

        Err(err) => {
            return helpers::process_response_error(err, tokio::time::Instant::now(), None);
        }
    };

    let future = cancel::future::spawn_cancel_on_drop(async move |cancel| {
        let _recovery_lock = recovery_lock;

        let collection_pass = multipass.issue_pass(&collection);

        let cancel_safe = async {
            if let Some(checksum) = checksum {
                let snapshot_checksum = sha_256::hash_file(form.snapshot.file.path()).await?;
                if !sha_256::hashes_equal(&snapshot_checksum, &checksum) {
                    return Err(StorageError::checksum_mismatch(snapshot_checksum, checksum));
                }
            }

            let collection = dispatcher
                .toc(&auth, &pass)
                .get_collection(&collection_pass)
                .await?;
            collection.assert_shard_exists(shard).await?;

            Ok(collection)
        };

        let collection = cancel::future::cancel_on_token(cancel.clone(), cancel_safe).await??;

        let snapshot_data =
            SnapshotData::Packed(MaybeTempPath::from(form.snapshot.file.into_temp_path()));

        // `recover_shard_snapshot_impl` is *not* cancel safe
        common::snapshots::recover_shard_snapshot_impl(
            dispatcher.toc(&auth, &pass),
            &collection,
            shard,
            snapshot_data,
            priority.unwrap_or_default(),
            RecoveryType::Partial,
            // Direct API recovery is not tracked as a transfer-side recovery
            None,
            cancel,
        )
        .await?;

        Ok(())
    })
    .map(|res| res.map_err(Into::into).and_then(|res| res));

    helpers::time_or_accept(future, wait.unwrap_or(true)).await
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
pub struct PartialSnapshotRecoverFrom {
    peer_url: Url,
    api_key: Option<String>,
}

#[post("/collections/{collection_name}/shards/{shard}/snapshot/partial/recover_from")]
async fn recover_partial_snapshot_from(
    dispatcher: web::Data<Dispatcher>,
    http_client: web::Data<HttpClient>,
    service_config: web::Data<ServiceConfig>,
    path: valid::Path<CollectionShardPath>,
    query: web::Query<SnapshottingParam>,
    web::Json(request): web::Json<PartialSnapshotRecoverFrom>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    let CollectionShardPath {
        collection_name,
        shard: shard_id,
    } = path.into_inner();
    let PartialSnapshotRecoverFrom { peer_url, api_key } = request;
    let SnapshottingParam { wait } = query.into_inner();

    if !service_config.enable_snapshot_url_recovery && matches!(peer_url.scheme(), "http" | "https")
    {
        return helpers::process_response_error(
            StorageError::forbidden(
                "Snapshot recovery from remote URLs is disabled in the configuration",
            ),
            tokio::time::Instant::now(),
            None,
        );
    }

    // nothing to verify
    let pass = new_unchecked_verification_pass();

    let try_take_recovery_lock_future = try_take_partial_snapshot_recovery_lock(
        &dispatcher,
        &collection_name,
        shard_id,
        &auth,
        &pass,
    );

    let recovery_lock = match try_take_recovery_lock_future.await {
        Ok(recovery_lock) => recovery_lock,

        Err(StorageError::ShardUnavailable { .. }) => {
            return helpers::already_in_progress_response();
        }

        Err(err) => {
            return helpers::process_response_error(err, tokio::time::Instant::now(), None);
        }
    };

    let future = cancel::future::spawn_cancel_on_drop(async move |cancel| {
        let _recovery_lock = recovery_lock;
        let download_start_time = tokio::time::Instant::now();

        let cancel_safe = async {
            let toc = dispatcher.toc(&auth, &pass);

            let collection_pass = auth
                .check_global_access(AccessRequirements::new().manage(), "recover_partial_snapshot_from")?
                .issue_pass(&collection_name)
                .into_static();

            let collection = toc.get_collection(&collection_pass).await?;
            collection.assert_shard_exists(shard_id).await?;

            let http_client = http_client.client(api_key.as_deref())?;

            let encoded_collection_name = urlencoding::encode(&collection_name);
            let create_snapshot_url = format!(
                "{peer_url}/collections/{encoded_collection_name}/shards/{shard_id}/snapshot/partial/create"
            );

            // Empty snapshot manifest allows us to use partial snapshots even if local shard doesn't exist
            let snapshot_manifest = match collection.get_partial_snapshot_manifest(shard_id).await {
                Ok(manifest) => manifest,
                Err(CollectionError::NotFound { .. }) => SnapshotManifest::default(),
                Err(err) => return Err(StorageError::from(err))
            };

            let download_dir = toc.optional_temp_or_snapshot_temp_path()?;
            let (partial_snapshot_file, partial_snapshot_temp_path) = tempfile::Builder::new()
                .prefix("partial-snapshot")
                .suffix(".download")
                .tempfile_in(&download_dir)?
                .into_parts();
            let partial_snapshot_file = fs::File::from_parts::<&Path>(
                partial_snapshot_file,
                partial_snapshot_temp_path.as_ref(),
            );

            // The write replica may run an older version, which accepts only a bare map of
            // segments and ignores unknown query parameters: send the generations separately
            let create_snapshot_url = match snapshot_manifest.generations() {
                Some(generations) => format!(
                    "{create_snapshot_url}?generations={}",
                    urlencoding::encode(&generations.to_string()),
                ),
                None => create_snapshot_url,
            };

            let response = http_client
                .post(create_snapshot_url)
                .json(snapshot_manifest.segments())
                .send()
                .await?
                .error_for_status()?;

            if response.status() == reqwest::StatusCode::NOT_MODIFIED {
                let shard_holder = collection.shards_holder();
                let shard_holder = shard_holder.read().await;
                let replica_set = shard_holder
                    .get_shard(shard_id)
                    .ok_or_else(|| shard_not_found_error(shard_id))?;

                // The replica is up to date so we bump the recovered timestamp
                // This prevents CM from immediately trying to recover again
                replica_set.partial_snapshot_meta.snapshot_recovered();
                return Err(StorageError::EmptyPartialSnapshot { shard_id });
            }

            let mut partial_snapshot_file =
                tokio::io::BufWriter::new(tokio_fs::File::from_std(partial_snapshot_file));

            let mut partial_snapshot_stream = response.bytes_stream();
            let mut total_bytes_downloaded = 0u64;

            while let Some(chunk) = partial_snapshot_stream.next().await {
                let chunk = chunk?;
                total_bytes_downloaded += chunk.len() as u64;
                partial_snapshot_file.write_all(&chunk).await?;
            }

            partial_snapshot_file.flush().await?;

            StorageResult::Ok((collection, partial_snapshot_temp_path, total_bytes_downloaded))
        };

        let create_partial_snapshot_result =
            cancel::future::cancel_on_token(cancel.clone(), cancel_safe).await?;

        let (collection, partial_snapshot_temp_path, bytes_downloaded) =
            match create_partial_snapshot_result {
                Ok(output) => output,
                Err(StorageError::EmptyPartialSnapshot { .. }) => return Ok(false),
                Err(err) => return Err(err),
            };

        let download_duration = download_start_time.elapsed();
        let total_size_mb = bytes_downloaded as f64 / BYTES_IN_MB as f64;
        let download_speed_mbps = total_size_mb / download_duration.as_secs_f64();

        log::debug!(
            "Partial snapshot download completed: path={}, size={:.2} MB, duration={:.2}s, speed={:.2} MB/s, shard_id={}",
            partial_snapshot_temp_path.display(),
            total_size_mb,
            download_duration.as_secs_f64(),
            download_speed_mbps,
            shard_id
        );

        let snapshot_data =
            SnapshotData::Packed(MaybeTempPath::from(partial_snapshot_temp_path));

        common::snapshots::recover_shard_snapshot_impl(
            dispatcher.toc(&auth, &pass),
            &collection,
            shard_id,
            snapshot_data,
            SnapshotPriority::NoSync,
            RecoveryType::Partial,
            // Direct API recovery is not tracked as a transfer-side recovery
            None,
            cancel,
        )
        .await?;

        Ok(true)
    })
    .map(|res| res.map_err(Into::into).and_then(|res| res));

    helpers::time_or_accept(future, wait.unwrap_or(true)).await
}

#[get("/collections/{collection_name}/shards/{shard}/snapshot/partial/manifest")]
async fn get_partial_snapshot_manifest(
    dispatcher: web::Data<Dispatcher>,
    path: valid::Path<CollectionShardPath>,
    ActixAuth(auth): ActixAuth,
) -> impl Responder {
    let CollectionShardPath {
        collection_name: collection,
        shard,
    } = path.into_inner();
    let pass = new_unchecked_verification_pass();

    let future = async move {
        let collection_pass = auth
            .check_global_access(
                AccessRequirements::new().extras(),
                "get_partial_snapshot_manifest",
            )?
            .issue_pass(&collection);

        dispatcher
            .toc(&auth, &pass)
            .get_collection(&collection_pass)
            .await?
            .get_partial_snapshot_manifest(shard)
            .await
            .map_err(StorageError::from)
    };

    helpers::time(future).await
}

// Configure services
pub fn config_snapshots_api(cfg: &mut web::ServiceConfig) {
    cfg.service(list_snapshots)
        .service(create_snapshot)
        .service(upload_snapshot)
        .service(recover_from_snapshot)
        .service(get_snapshot)
        .service(list_full_snapshots)
        .service(create_full_snapshot)
        .service(get_full_snapshot)
        .service(delete_full_snapshot)
        .service(delete_collection_snapshot)
        .service(list_shard_snapshots)
        .service(create_shard_snapshot)
        .service(stream_shard_snapshot)
        .service(recover_shard_snapshot)
        .service(upload_shard_snapshot)
        .service(download_shard_snapshot)
        .service(delete_shard_snapshot)
        .service(create_partial_snapshot)
        .service(recover_partial_snapshot)
        .service(recover_partial_snapshot_from)
        .service(get_partial_snapshot_manifest);
}
