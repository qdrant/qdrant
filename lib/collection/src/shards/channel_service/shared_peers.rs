use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use serde::{Deserialize, Serialize};
use tonic::transport::Uri;

use crate::operations::types::PeerMetadata;
use crate::shards::shard::PeerId;

/// Addresses of all known peers.
///
/// [`ChannelService`](super::ChannelService) shares it with the persistent consensus state.
#[derive(Clone, Debug, Default)]
pub struct SharedPeerAddresses(Arc<RwLock<HashMap<PeerId, Uri>>>);

impl SharedPeerAddresses {
    pub fn new(addresses: HashMap<PeerId, Uri>) -> Self {
        Self(Arc::new(RwLock::new(addresses)))
    }

    pub fn read(&self) -> RwLockReadGuard<'_, HashMap<PeerId, Uri>> {
        self.0.read()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, HashMap<PeerId, Uri>> {
        self.0.write()
    }
}

/// Metadata of all known peers.
///
/// [`ChannelService`](super::ChannelService) shares it with the persistent consensus state.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SharedPeerMetadata(Arc<RwLock<HashMap<PeerId, PeerMetadata>>>);

impl SharedPeerMetadata {
    pub fn read(&self) -> RwLockReadGuard<'_, HashMap<PeerId, PeerMetadata>> {
        self.0.read()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, HashMap<PeerId, PeerMetadata>> {
        self.0.write()
    }
}
