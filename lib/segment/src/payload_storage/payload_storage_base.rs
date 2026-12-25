use std::path::PathBuf;

use common::generic_consts::AccessPattern;
use common::types::PointOffsetType;
use serde_json::Value;

use crate::common::Flusher;
use crate::common::operation_error::OperationResult;
use crate::json_path::JsonPath;
use crate::types::{IoBackend, OwnedPayloadRef, Payload};

/// Read-only trait for payload data storage.
///
/// Defines all read operations on payload storage. Search and retrieval logic
/// only requires this trait, which makes it possible to implement read-only
/// segments without duplicating storage code.
pub trait PayloadStorageRead {
    fn get(&self, point_offset: PointOffsetType) -> OperationResult<Payload>;

    fn get_sequential(&self, point_offset: PointOffsetType) -> OperationResult<Payload>;

    /// Return a borrowed or owned reference to the payload for `point_offset`.
    ///
    /// In-memory implementations should return `OwnedPayloadRef::Ref(...)` to
    /// avoid a clone on the hot path. On-disk implementations may materialise
    /// a copy and return `OwnedPayloadRef::Owned(...)`.
    ///
    /// For points without payload, return an empty payload via
    /// `OwnedPayloadRef::Owned(...)` so the caller never has to handle `None`.
    fn payload_ref(&self, point_offset: PointOffsetType) -> OperationResult<OwnedPayloadRef<'_>>;

    /// Like [`Self::payload_ref`], but the payload may hold only the top-level `field`.
    ///
    /// Lets storages that parse on read skip materializing the other values.
    fn payload_ref_field(
        &self,
        point_offset: PointOffsetType,
        field: &str,
    ) -> OperationResult<OwnedPayloadRef<'_>> {
        let _ = field;
        self.payload_ref(point_offset)
    }

    fn read_payloads<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffsetType)>,
        callback: impl FnMut(U, Payload) -> OperationResult<()>,
    ) -> OperationResult<()>;

    /// Raw analogue of [`Self::read_payloads`]: hands the callback each payload
    /// in its stored encoding, uncompressed, skipping the parse. `None` for
    /// points that have no payload stored.
    fn read_payloads_raw<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffsetType)>,
        callback: impl FnMut(U, Option<&[u8]>) -> OperationResult<()>,
    ) -> OperationResult<()>;

    /// Length of each payload's [`Self::read_payloads_raw`] bytes, without decoding the
    /// payload where the storage knows it.
    fn read_payload_lens<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffsetType)>,
        callback: impl FnMut(U, Option<usize>) -> OperationResult<()>,
    ) -> OperationResult<()>;

    /// Iterate over all stored payload and apply the provided callback.
    /// Stop iteration if callback returns false or error.
    ///
    /// Points are visited in ascending order of their offsets: building a per-element
    /// index relies on it.
    ///
    /// Required for building payload index.
    fn iter<F>(&self, callback: F) -> OperationResult<()>
    where
        F: FnMut(PointOffsetType, &Payload) -> OperationResult<bool>;

    /// Like [`Self::iter`], but the payloads may hold only the top-level `field`.
    ///
    /// Lets storages that parse on read skip materializing the other values.
    fn iter_field<F>(&self, field: &str, mut callback: F) -> OperationResult<()>
    where
        F: FnMut(PointOffsetType, OwnedPayloadRef<'_>) -> OperationResult<bool>,
    {
        let _ = field;
        self.iter(|point_id, payload| callback(point_id, OwnedPayloadRef::from(payload)))
    }

    /// Return storage size in bytes
    fn get_storage_size_bytes(&self) -> OperationResult<usize>;

    /// Whether the data was opened cold: left on disk and paged in on demand, so
    /// reads may hit the disk. False for heap data and for mmaps populated on open.
    fn is_cold(&self) -> bool;

    /// Backend this storage reads through, `None` when it can only be opened on one. Surfaced
    /// as `payload_storage_io_backend` in [`SegmentInfo`](crate::types::SegmentInfo).
    fn io_backend(&self) -> Option<IoBackend> {
        None
    }
}

/// Trait for payload data storage with mutating operations. Should allow filter checks
pub trait PayloadStorage: PayloadStorageRead {
    /// Overwrite payload for point_id. If payload already exists, replace it
    fn overwrite(&mut self, point_id: PointOffsetType, payload: &Payload) -> OperationResult<()>;

    /// Byte-blob analogue of [`Self::overwrite`]: takes the payload in its stored encoding,
    /// uncompressed, as [`PayloadStorageRead::read_payloads_raw`] hands it out.
    fn overwrite_raw(&mut self, point_id: PointOffsetType, payload: Vec<u8>)
    -> OperationResult<()>;

    /// Set payload for point_id. If payload already exists, merge it with existing
    fn set(&mut self, point_id: PointOffsetType, payload: &Payload) -> OperationResult<()>;

    /// Set payload to a point_id by key. If payload already exists, merge it with existing
    fn set_by_key(
        &mut self,
        point_id: PointOffsetType,
        payload: &Payload,
        key: &JsonPath,
    ) -> OperationResult<()>;

    /// Delete payload by point_id and key
    fn delete(&mut self, point_id: PointOffsetType, key: &JsonPath) -> OperationResult<Vec<Value>>;

    /// Clear all payload of the point
    fn clear(&mut self, point_id: PointOffsetType) -> OperationResult<()>;

    /// Completely delete payload storage, without keeping allocated memory. Pufff!
    #[cfg(test)]
    fn clear_all(&mut self) -> OperationResult<()>;

    /// Return function that forces persistence of current storage state.
    fn flusher(&self) -> Flusher;

    /// Return all files that are used by storage to include in snapshots.
    fn files(&self) -> Vec<PathBuf>;

    /// Returns a list of files, that are immutable, to exclude from partial snapshots.
    fn immutable_files(&self) -> Vec<PathBuf> {
        Vec::new()
    }
}
