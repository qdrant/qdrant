//! The API keys of this node: the keys it accepts, and the key it sends to its peers.

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used once key directories are configurable")
)]
mod dir_loader;
#[expect(dead_code, reason = "used once key directories are configurable")]
mod key_dirs;
mod key_set;

use std::sync::Arc;

use api::grpc::internal_api_key::InternalApiKey;
use arc_swap::{ArcSwap, Guard};

pub use self::key_set::ApiKeySet;
use crate::settings::Settings;

/// The API keys of this node, shared by the REST, gRPC and internal gRPC servers, and by
/// everything that talks to peers.
#[derive(Clone)]
pub struct ApiKeyStore {
    /// The keys this node accepts.
    keys: Arc<ArcSwap<ApiKeySet>>,

    /// The keys this node uses towards its peers.
    internal_api_key: InternalApiKey,
}

impl ApiKeyStore {
    /// Load the configured API keys.
    ///
    /// Returns `None` if no key is configured, then authentication is disabled.
    ///
    /// # Errors
    ///
    /// If the configured keys can't be used, Qdrant must not start.
    pub fn init(settings: &Settings) -> anyhow::Result<Option<Self>> {
        let Some(keys) =
            ApiKeySet::from_static_config(&settings.service).map_err(anyhow::Error::msg)?
        else {
            return Ok(None);
        };

        // Peers accept either read-write key, so `alt_api_key` is sent if `api_key` is unset.
        // Any accepted key works for calling back into this node.
        let peer_key = keys.read_write().first();
        let peer_value = peer_key.map(|key| key.value.as_str());
        let internal_api_key = match InternalApiKey::new(peer_value, peer_value) {
            Ok(internal_api_key) => internal_api_key,
            Err(err) if settings.cluster.enabled => {
                let name = peer_key.map(|key| key.name.as_str()).unwrap_or_default();
                anyhow::bail!("`service.{name}` can't be sent to peers: {err}");
            }
            // Not sent to anyone in single node mode
            Err(_) => InternalApiKey::none(),
        };

        Ok(Some(Self {
            keys: Arc::new(ArcSwap::from_pointee(keys)),
            internal_api_key,
        }))
    }

    /// The keys this node uses towards its peers.
    pub fn internal_api_key(&self) -> &InternalApiKey {
        &self.internal_api_key
    }

    /// The keys accepted right now. Keep the guard short-lived, never across an `.await`.
    pub fn current(&self) -> Guard<Arc<ApiKeySet>> {
        self.keys.load()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer_and_callback_key(settings: &Settings) -> (Option<String>, Option<String>) {
        let internal_api_key = ApiKeyStore::init(settings)
            .unwrap()
            .map(|keys| keys.internal_api_key().clone())
            .unwrap_or_else(InternalApiKey::none);
        let peer_key = internal_api_key
            .peer_key()
            .map(|key| key.to_str().unwrap().to_string());
        (peer_key, internal_api_key.callback_key())
    }

    #[test]
    fn empty_api_keys_are_not_sent_to_peers() {
        let mut settings = Settings::new(None).unwrap();

        settings.service.api_key = Some(String::new());
        settings.service.alt_api_key = Some(String::new());
        assert_eq!(peer_and_callback_key(&settings), (None, None));

        settings.service.api_key = Some("x".to_string());
        let x = Some("x".to_string());
        assert_eq!(peer_and_callback_key(&settings), (x.clone(), x));

        // Peers accept either key, so `alt_api_key` is sent if `api_key` is unset
        settings.service.api_key = Some(String::new());
        settings.service.alt_api_key = Some("alt".to_string());
        let alt = Some("alt".to_string());
        assert_eq!(peer_and_callback_key(&settings), (alt.clone(), alt));

        // The read-only key is never sent to peers
        settings.service.alt_api_key = None;
        settings.service.read_only_api_key = Some("ro".to_string());
        assert_eq!(peer_and_callback_key(&settings), (None, None));
    }

    #[test]
    fn api_key_that_cant_be_sent_to_peers_fails_in_cluster_mode() {
        let mut settings = Settings::new(None).unwrap();
        settings.service.api_key = Some("not\nvalid".to_string());

        settings.cluster.enabled = false;
        assert!(ApiKeyStore::init(&settings).unwrap().is_some());

        settings.cluster.enabled = true;
        assert!(ApiKeyStore::init(&settings).is_err());
    }
}
