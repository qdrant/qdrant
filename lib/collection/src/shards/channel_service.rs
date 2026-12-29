use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use api::grpc::qdrant::WaitOnConsensusCommitRequest;
use api::grpc::qdrant::qdrant_internal_client::QdrantInternalClient;
use api::grpc::transport_channel_pool::{PoolInterceptor, TransportChannelPool};
use futures::Future;
use futures::future::try_join_all;
use semver::Version;
use tonic::codegen::InterceptedService;
use tonic::transport::{Channel, Uri};
use tonic::{Request, Status};
use url::Url;

mod shared_peers;

pub use shared_peers::{SharedPeerAddresses, SharedPeerMetadata};

use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::shard::PeerId;

#[derive(Clone)]
pub struct ChannelService {
    // Shared with consensus_state
    pub id_to_address: SharedPeerAddresses,
    // Shared with consensus_state
    pub id_to_metadata: SharedPeerMetadata,
    pub channel_pool: Arc<TransportChannelPool>,
    /// Port at which the public REST API is exposed for the current peer.
    pub current_rest_port: u16,
    /// Indicates whether the TLS is enabled for the public REST API.
    pub rest_tls_enabled: bool,

    /// Instance wide API key if configured, must be used with care.
    pub api_key: Option<String>,

    /// Alternative API key, works the same as `api_key`. Intended for rolling key updates.
    pub alt_api_key: Option<String>,
}

impl ChannelService {
    /// Construct a new channel service with the given REST port.
    pub fn new(
        current_rest_port: u16,
        rest_tls_enabled: bool,
        api_key: Option<String>,
        alt_api_key: Option<String>,
    ) -> Self {
        Self {
            id_to_address: Default::default(),
            id_to_metadata: Default::default(),
            channel_pool: Default::default(),
            current_rest_port,
            rest_tls_enabled,
            api_key,
            alt_api_key,
        }
    }

    pub async fn remove_peer(&self, peer_id: PeerId) {
        let removed = self.id_to_address.write().remove(&peer_id);
        if let Some(uri) = removed {
            self.channel_pool.drop_pool(&uri).await;
        }
    }

    /// Wait until all other known peers reach the given commit
    ///
    /// # Errors
    ///
    /// This errors if:
    /// - any of the peers is not on the same term
    /// - waiting takes longer than the specified timeout
    /// - any of the peers cannot be reached
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn await_commit_on_all_peers(
        &self,
        this_peer_id: PeerId,
        commit: u64,
        term: u64,
        timeout: Duration,
    ) -> CollectionResult<()> {
        let requests = self
            .id_to_address
            .read()
            .keys()
            .filter(|id| **id != this_peer_id)
            // The collective timeout at the bottom of this function handles actually timing out.
            // Since an explicit timeout must be given here as well, it is multiplied by two to
            // give the collective timeout some space.
            .map(|peer_id| self.await_commit_on_peer(*peer_id, commit, term, timeout * 2))
            .collect::<Vec<_>>();
        let responses = try_join_all(requests);

        // Handle requests with timeout
        tokio::time::timeout(timeout, responses)
            .await
            // Timeout error
            .map_err(|_elapsed| CollectionError::Timeout {
                description: "Failed to wait for consensus commit on all peers, timed out.".into(),
            })?
            // Await consensus error
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "Failed to wait for consensus commit on peer: {err}"
                ))
            })?;
        Ok(())
    }

    /// Wait until the given peer reaches the given commit
    ///
    /// # Errors
    ///
    /// This errors if the given peer is on a different term. Also errors if the peer cannot be reached.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn await_commit_on_peer(
        &self,
        peer_id: PeerId,
        commit: u64,
        term: u64,
        timeout: Duration,
    ) -> CollectionResult<()> {
        let response = self
            .with_qdrant_client(peer_id, |mut client| async move {
                let request = WaitOnConsensusCommitRequest {
                    commit: commit as i64,
                    term: term as i64,
                    timeout: timeout.as_secs() as i64,
                };
                client.wait_on_consensus_commit(Request::new(request)).await
            })
            .await
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "Failed to wait for consensus commit on peer {peer_id}: {err}"
                ))
            })?
            .into_inner();

        // Create error if wait request failed
        if !response.ok {
            return Err(CollectionError::service_error(format!(
                "Failed to wait for consensus commit on peer {peer_id}, has diverged commit/term or timed out."
            )));
        }
        Ok(())
    }

    pub async fn with_qdrant_client<T, O: Future<Output = Result<T, Status>>>(
        &self,
        peer_id: PeerId,
        f: impl Fn(QdrantInternalClient<InterceptedService<Channel, PoolInterceptor>>) -> O,
    ) -> CollectionResult<T> {
        let address = self
            .id_to_address
            .read()
            .get(&peer_id)
            .ok_or_else(|| CollectionError::service_error("Address for peer ID is not found."))?
            .clone();
        self.channel_pool
            .with_channel(&address, |channel| {
                let client = QdrantInternalClient::new(channel);
                let client = client.max_decoding_message_size(usize::MAX);
                f(client)
            })
            .await
            .map_err(Into::into)
    }

    /// Check whether all peers are running at least the given version
    ///
    /// If the version is not known for any peer, this returns `false`.
    /// Peer versions are known since 1.9 and up.
    pub fn all_peers_at_version(&self, version: &Version) -> bool {
        let id_to_address = self.id_to_address.read();
        let id_to_metadata = self.id_to_metadata.read();

        // Ensure every peer has metadata
        let peers_without_metadata: HashMap<_, _> = id_to_address
            .iter()
            .filter(|(id, _uri)| !id_to_metadata.contains_key(id))
            .collect();

        if !peers_without_metadata.is_empty() {
            log::info!(
                "Not all peers at version:{version} because there are peers without metadata:{peers_without_metadata:?}"
            );
            return false;
        }

        let all = id_to_metadata
            .values()
            .all(|metadata| &metadata.version >= version);

        if !all {
            log::info!("Not all peers at version:{version} peers:{id_to_metadata:?}");
        }

        all
    }

    /// Check whether the specified peer is running at least the given version
    ///
    /// If the version is not known for the peer, this returns `false`.
    /// Peer versions are known since 1.9 and up.
    pub fn peer_is_at_version(&self, peer_id: PeerId, version: &Version) -> bool {
        self.id_to_metadata
            .read()
            .get(&peer_id)
            .is_some_and(|metadata| &metadata.version >= version)
    }

    /// Get the REST address for the current peer.
    pub fn current_rest_address(&self, this_peer_id: PeerId) -> CollectionResult<Url> {
        // Get local peer URI
        let local_peer_uri = self
            .id_to_address
            .read()
            .get(&this_peer_id)
            .cloned()
            .ok_or_else(|| {
                CollectionError::service_error(format!(
                    "Cannot determine REST address, this peer not found in cluster by ID {this_peer_id} ",
                ))
            })?;

        // Construct REST URL from URI
        let mut url = Url::parse(&local_peer_uri.to_string()).expect("Malformed URL");
        url.set_port(Some(self.current_rest_port))
            .map_err(|()| {
                CollectionError::service_error(format!(
                    "Cannot determine REST address, cannot specify port on address {url} for peer ID {this_peer_id}",
                ))
            })?;
        let scheme = if self.rest_tls_enabled {
            "https"
        } else {
            "http"
        };
        url.set_scheme(scheme).map_err(|()| {
            CollectionError::service_error(format!(
                "Cannot determine REST address, cannot set {scheme} scheme on address {url} for peer ID {this_peer_id}",
            ))
        })?;

        Ok(url)
    }

    /// Check whether `url` points at the host of the given peer, or of any known peer if `None`.
    ///
    /// Only compares hosts, because peers may run their REST API on different ports.
    pub fn is_peer_host(&self, url: &Url, peer_id: Option<PeerId>) -> bool {
        let is_host = |peer_uri: &Uri| {
            Url::parse(&peer_uri.to_string()).is_ok_and(|peer_url| peer_url.host() == url.host())
        };

        let id_to_address = self.id_to_address.read();
        match peer_id {
            Some(peer_id) => id_to_address.get(&peer_id).is_some_and(is_host),
            None => id_to_address.values().any(is_host),
        }
    }

    pub fn other_peers(&self, this_peer_id: PeerId) -> Vec<PeerId> {
        self.id_to_address
            .read()
            .keys()
            .filter(|id| **id != this_peer_id)
            .copied()
            .collect()
    }

    pub fn request_timeout(&self) -> Duration {
        self.channel_pool.request_timeout()
    }
}

#[cfg(any(test, feature = "testing"))]
impl Default for ChannelService {
    fn default() -> Self {
        Self {
            id_to_address: Default::default(),
            id_to_metadata: Default::default(),
            channel_pool: Default::default(),
            current_rest_port: 6333,
            rest_tls_enabled: false,
            api_key: None,
            alt_api_key: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::types::PeerMetadata;

    #[test]
    fn test_is_peer_host() {
        let channel_service = ChannelService::default();
        channel_service.id_to_address.write().extend([
            (1, Uri::from_static("http://10.0.0.1:6335")),
            (2, Uri::from_static("http://Node-B.example:6335")),
            (3, Uri::from_static("http://[::1]:6335")),
        ]);

        let is_peer_host =
            |url: &str, peer_id| channel_service.is_peer_host(&Url::parse(url).unwrap(), peer_id);

        // Host of the given peer, on any port and scheme
        assert!(is_peer_host("http://10.0.0.1:6333/collections/a", Some(1)));
        assert!(is_peer_host("https://10.0.0.1:7000/collections/a", Some(1)));
        assert!(is_peer_host("http://node-b.example:6333/", Some(2)));
        assert!(is_peer_host("http://[::1]:6333/", Some(3)));

        // Host of another peer, or of an unknown peer
        assert!(!is_peer_host("http://10.0.0.1:6333/", Some(2)));
        assert!(!is_peer_host("http://10.0.0.1:6333/", Some(4)));

        // Any known peer
        assert!(is_peer_host("http://node-b.example:6333/", None));
        assert!(!is_peer_host("http://10.0.0.2:6333/", None));
        assert!(!is_peer_host(
            "http://169.254.169.254/latest/meta-data/",
            None
        ));
        assert!(!is_peer_host("http://localhost:6333/", None));
    }

    #[test]
    fn all_peers_at_version_requires_metadata_of_every_peer() {
        let channel_service = ChannelService::default();
        let version = Version::new(1, 15, 0);

        for peer_id in [1, 2] {
            let uri = format!("http://peer-{peer_id}").parse().unwrap();
            channel_service.id_to_address.write().insert(peer_id, uri);
        }

        // Metadata of a peer without an address does not stand in for peer 2
        for peer_id in [1, 3] {
            let metadata = PeerMetadata {
                version: version.clone(),
            };
            channel_service
                .id_to_metadata
                .write()
                .insert(peer_id, metadata);
        }

        assert!(!channel_service.all_peers_at_version(&version));

        let metadata = PeerMetadata {
            version: version.clone(),
        };
        channel_service.id_to_metadata.write().insert(2, metadata);

        assert!(channel_service.all_peers_at_version(&version));
    }
}
