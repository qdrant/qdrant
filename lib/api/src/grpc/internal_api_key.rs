use std::fmt;
use std::sync::Arc;

use arc_swap::ArcSwap;
use tonic::metadata::AsciiMetadataValue;
use tonic::metadata::errors::InvalidMetadataValue;

/// The API keys this node uses towards its peers.
///
/// Shared by everything that talks to peers, and replaced as a whole when the keys are
/// reloaded, so a rotated key is used without a restart.
#[derive(Clone)]
pub struct InternalApiKey {
    keys: Arc<ArcSwap<Keys>>,
}

#[derive(Default)]
struct Keys {
    /// Sent with every internal request to a peer.
    peer: Option<AsciiMetadataValue>,

    /// Given to a peer so it can call back into the REST API of this node, e.g. to download a
    /// snapshot in a shard transfer. Must be a key this node accepts.
    callback: Option<String>,
}

impl InternalApiKey {
    /// No keys, requests to peers are sent without authentication.
    ///
    /// Deliberately not a `Default` impl, so that sending no key is always an explicit choice.
    pub fn none() -> Self {
        Self {
            keys: Arc::new(ArcSwap::from_pointee(Keys::default())),
        }
    }

    pub fn new(peer: Option<&str>, callback: Option<&str>) -> Result<Self, InvalidMetadataValue> {
        let keys = Self::none();
        keys.set(peer, callback)?;
        Ok(keys)
    }

    /// Replace both keys at once.
    ///
    /// # Errors
    ///
    /// If the peer key can't be sent as gRPC metadata. Nothing is replaced then.
    pub fn set(
        &self,
        peer: Option<&str>,
        callback: Option<&str>,
    ) -> Result<(), InvalidMetadataValue> {
        let peer = peer
            .map(|key| {
                let mut value = AsciiMetadataValue::try_from(key)?;
                value.set_sensitive(true);
                Ok(value)
            })
            .transpose()?;

        self.keys.store(Arc::new(Keys {
            peer,
            callback: callback.map(str::to_string),
        }));

        Ok(())
    }

    /// The key to send with an internal request to a peer.
    pub fn peer_key(&self) -> Option<AsciiMetadataValue> {
        self.keys.load().peer.clone()
    }

    /// The key a peer may use to call back into the REST API of this node.
    pub fn callback_key(&self) -> Option<String> {
        self.keys.load().callback.clone()
    }
}

impl fmt::Debug for InternalApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print the keys themselves
        let keys = self.keys.load();
        f.debug_struct("InternalApiKey")
            .field("peer", &keys.peer.is_some())
            .field("callback", &keys.callback.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_replaces_both_keys() {
        let keys = InternalApiKey::new(Some("a"), Some("b")).unwrap();
        let shared = keys.clone();
        assert_eq!(shared.peer_key().unwrap(), "a");
        assert_eq!(shared.callback_key().as_deref(), Some("b"));

        keys.set(Some("c"), None).unwrap();
        assert_eq!(shared.peer_key().unwrap(), "c");
        assert_eq!(shared.callback_key(), None);
    }

    #[test]
    fn invalid_peer_key_replaces_nothing() {
        let keys = InternalApiKey::new(Some("a"), Some("b")).unwrap();
        assert!(keys.set(Some("not\nvalid"), Some("c")).is_err());
        assert_eq!(keys.peer_key().unwrap(), "a");
        assert_eq!(keys.callback_key().as_deref(), Some("b"));
    }

    #[test]
    fn debug_does_not_print_keys() {
        let keys = InternalApiKey::new(Some("secret-a"), Some("secret-b")).unwrap();
        let debug = format!("{keys:?}");
        assert!(!debug.contains("secret"));
    }
}
