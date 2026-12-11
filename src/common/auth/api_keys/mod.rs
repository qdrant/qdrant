//! The API keys of this node: the keys it accepts, and the key it sends to its peers.

mod key_set;

use std::sync::Arc;

use arc_swap::{ArcSwap, Guard};

pub use self::key_set::ApiKeySet;
use crate::settings::ServiceConfig;

/// The API keys of this node, shared by the REST, gRPC and internal gRPC servers.
#[derive(Clone)]
pub struct ApiKeyStore {
    keys: Arc<ArcSwap<ApiKeySet>>,
}

impl ApiKeyStore {
    /// Load the configured API keys.
    ///
    /// Returns `None` if no key is configured, then authentication is disabled.
    ///
    /// # Errors
    ///
    /// If the configured keys can't be used, Qdrant must not start.
    pub fn init(service_config: &ServiceConfig) -> anyhow::Result<Option<Self>> {
        let Some(keys) =
            ApiKeySet::from_static_config(service_config).map_err(anyhow::Error::msg)?
        else {
            return Ok(None);
        };

        Ok(Some(Self {
            keys: Arc::new(ArcSwap::from_pointee(keys)),
        }))
    }

    /// The keys accepted right now. Keep the guard short-lived, never across an `.await`.
    pub fn current(&self) -> Guard<Arc<ApiKeySet>> {
        self.keys.load()
    }
}
