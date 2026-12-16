use std::sync::Arc;

use atomic_refcell::AtomicRefCell;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::UserData;

use crate::common::operation_error::OperationResult;
use crate::payload_storage::PayloadStorageRead;
use crate::payload_storage::partial_payload::payload_field_from_bytes;
use crate::types::OwnedPayloadRef;

pub struct PayloadProvider<P: PayloadStorageRead> {
    payload_storage: Arc<AtomicRefCell<P>>,
}

// Manual `Clone` impl: derive would require `P: Clone`, which is not the
// case for `PayloadStorageEnum`. Cloning the provider is just an `Arc`
// bump, no `P: Clone` needed.
impl<P: PayloadStorageRead> Clone for PayloadProvider<P> {
    fn clone(&self) -> Self {
        Self {
            payload_storage: Arc::clone(&self.payload_storage),
        }
    }
}

impl<P: PayloadStorageRead> PayloadProvider<P> {
    pub fn new(payload_storage: Arc<AtomicRefCell<P>>) -> Self {
        Self { payload_storage }
    }

    /// Whether payload reads may wait for the disk or the network, see
    /// [`PayloadStorageRead::is_cold`]. Checks of such a payload are worth batching.
    pub fn is_cold(&self) -> bool {
        self.payload_storage.borrow().is_cold()
    }

    pub fn with_payload<F, G>(&self, point_id: PointOffsetType, callback: F) -> G
    where
        F: FnOnce(OwnedPayloadRef) -> G,
    {
        let guard = self.payload_storage.borrow();
        // ToDo(uio): expose error instead of panic
        // Same panic-on-error policy as the previous Mmap branch -- preserves
        // behaviour. Currently it is possible for `payload_ref` to fail with
        // Err in the on-disk case, but this only happens if the disk or
        // storage is corrupted, in which case the service is no longer
        // usable. Tolerable to panic; downside is the API user is not
        // notified of the failure -- it just times out. The alternative
        // would be to rewrite condition checking to support error reporting,
        // which would require pervasive changes.
        let payload = guard
            .payload_ref(point_id)
            .unwrap_or_else(|err| panic!("Payload storage is corrupted: {err}"));
        callback(payload)
    }

    /// Like [`Self::with_payload`], but the payload may hold only the top-level `field`.
    pub fn with_payload_field<F, G>(&self, point_id: PointOffsetType, field: &str, callback: F) -> G
    where
        F: FnOnce(OwnedPayloadRef) -> G,
    {
        let guard = self.payload_storage.borrow();
        // Same panic-on-error policy as `with_payload`
        let payload = guard
            .payload_ref_field(point_id, field)
            .unwrap_or_else(|err| panic!("Payload storage is corrupted: {err}"));
        callback(payload)
    }

    /// Batched [`Self::with_payload`]: reads the payloads of all `points` in one
    /// pipelined read, so on cold storage their reads overlap instead of each waiting
    /// for the previous one. `callback` gets them in any order.
    pub fn read_payloads<U: UserData>(
        &self,
        points: impl Iterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, OwnedPayloadRef) -> OperationResult<()>,
    ) -> OperationResult<()> {
        let guard = self.payload_storage.borrow();
        guard.read_payloads::<Random, _>(points, |user_data, payload| {
            callback(user_data, OwnedPayloadRef::from(payload))
        })
    }

    /// Batched [`Self::with_payload_field`], see [`Self::read_payloads`].
    pub fn read_payload_fields<U: UserData>(
        &self,
        points: impl Iterator<Item = (U, PointOffsetType)>,
        field: &str,
        mut callback: impl FnMut(U, OwnedPayloadRef) -> OperationResult<()>,
    ) -> OperationResult<()> {
        let guard = self.payload_storage.borrow();
        guard.read_payloads_raw::<Random, _>(points, |user_data, bytes| {
            callback(user_data, payload_field_from_bytes(bytes, field)?)
        })
    }
}
