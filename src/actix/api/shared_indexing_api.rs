//! `/cluster/settings/shared_indexing`: switch shared (remote) indexing on or off at runtime,
//! for the whole cluster. Only the switch: the indexing service is configured in the settings.
//! Other cluster-wide settings may join it under `/cluster/settings/`.

use actix_web::{HttpResponse, get, put, web};
use actix_web_validator::{Json, Query};
use collection::operations::verification::new_unchecked_verification_pass;
use schemars::JsonSchema;
use segment::index::hnsw_index::remote::remote_indexer;
use serde::{Deserialize, Serialize};
use storage::content_manager::errors::StorageError;
use storage::dispatcher::Dispatcher;
use storage::rbac::AccessRequirements;
use storage::shared_indexing::{SetSharedIndexing, SharedIndexingConfig, SharedIndexingStatus};
use validator::Validate;

use crate::actix::auth::ActixAuth;
use crate::actix::helpers;

#[derive(Debug, Deserialize, Serialize, JsonSchema, Validate)]
pub struct SharedIndexingParams {
    /// Wait until the switch is confirmed by consensus on this peer.
    #[serde(default)]
    pub wait: bool,
}

#[get("/cluster/settings/shared_indexing")]
async fn get_shared_indexing(
    dispatcher: web::Data<Dispatcher>,
    ActixAuth(auth): ActixAuth,
) -> HttpResponse {
    // Not a collection level request.
    let pass = new_unchecked_verification_pass();

    helpers::time(async move {
        auth.check_global_access(AccessRequirements::new(), "get_shared_indexing")?;

        let SharedIndexingConfig { enabled } = dispatcher
            .toc(&auth, &pass)
            .shared_indexing()
            .effective_config();
        let configured = remote_indexer().is_some();

        Ok(SharedIndexingStatus {
            configured,
            // Without an indexing service, new builds never go to it, whatever the switch says
            enabled: configured && enabled,
        })
    })
    .await
}

#[put("/cluster/settings/shared_indexing")]
async fn update_shared_indexing(
    dispatcher: web::Data<Dispatcher>,
    ActixAuth(auth): ActixAuth,
    Query(params): Query<SharedIndexingParams>,
    Json(request): Json<SetSharedIndexing>,
) -> HttpResponse {
    // Not a collection level request.
    let pass = new_unchecked_verification_pass();

    helpers::time(async move {
        auth.check_global_access(AccessRequirements::new().manage(), "update_shared_indexing")?;

        // Nothing to switch: the indexing service is not configured, or it is configured but
        // could not be set up, see the startup log
        if remote_indexer().is_none() {
            return Err(StorageError::bad_request(
                "Shared indexing is not configured on this peer, see `indexing_service` in the \
                 settings",
            ));
        }

        dispatcher
            .toc(&auth, &pass)
            .update_shared_indexing_config(SharedIndexingConfig::from(request), params.wait)
            .await?;

        Ok(true)
    })
    .await
}

pub fn config_shared_indexing_api(cfg: &mut web::ServiceConfig) {
    cfg.service(get_shared_indexing)
        .service(update_shared_indexing);
}
