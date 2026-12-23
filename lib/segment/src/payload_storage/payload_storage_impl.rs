use std::path::{Path, PathBuf};

use blobstore::config::CreateOptions;
use blobstore::error::BlobstoreError;
use blobstore::{Blob, Blobstore};
use common::ambient::hw::HwMetric;
use common::generic_consts::{AccessPattern, Random, Sequential};
use common::types::PointOffsetType;
use common::universal_io::{MmapFile, Populate, UniversalAppend, UniversalWrite};
use fs_err as fs;
use serde_json::Value;

use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::json_path::JsonPath;
use crate::payload_storage::partial_payload::payload_field_from_bytes;
use crate::payload_storage::{PayloadStorage, PayloadStorageRead};
use crate::types::{OwnedPayloadRef, Payload, PayloadKeyTypeRef};

const STORAGE_PATH: &str = "payload_storage";

impl Blob for Payload {
    fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap()
    }

    fn from_bytes(data: &[u8]) -> Result<Self, BlobstoreError> {
        serde_json::from_slice(data).map_err(|err| {
            BlobstoreError::decode_error(format!("Failed to deserialize payload: {err}"))
        })
    }
}

#[derive(Debug)]
pub struct PayloadStorageImpl<S: UniversalWrite + UniversalAppend + 'static = MmapFile> {
    storage: Blobstore<Payload, S>,
    populate: bool,
}

impl<S> PayloadStorageImpl<S>
where
    S: UniversalWrite + UniversalAppend + 'static,
    S::Fs: Default,
{
    pub fn open_or_create(path: PathBuf, populate: bool) -> OperationResult<Self> {
        let path = storage_dir(path);
        if path.exists() {
            Self::open(path, populate)
        } else {
            // create folder if it does not exist
            fs::create_dir_all(&path).map_err(|_| {
                OperationError::service_error("Failed to create mmap payload storage directory")
            })?;
            Ok(Self::new(path, populate)?)
        }
    }

    fn open(path: PathBuf, populate: bool) -> OperationResult<Self> {
        // TODO(uio): use Populate as argument and propagate in callers
        let storage =
            Blobstore::open(S::Fs::default(), path, Populate::from(populate)).map_err(|err| {
                OperationError::service_error(format!("Failed to open mmap payload storage: {err}"))
            })?;

        Ok(Self { storage, populate })
    }

    fn new(path: PathBuf, populate: bool) -> OperationResult<Self> {
        let storage = Blobstore::new(
            S::Fs::default(),
            path,
            crate::common::blobstore_config::storage_config(CreateOptions::DEFAULT),
        )?;

        // No populate here: a freshly created storage is all holes, populating its
        // preallocated pages only maps zero pages.

        Ok(Self { storage, populate })
    }

    /// Populate all pages in the mmap.
    /// Block until all pages are populated.
    pub fn populate(&self) -> OperationResult<()> {
        self.storage.populate()?;
        Ok(())
    }

    /// Drop disk cache.
    pub fn clear_cache(&self) -> OperationResult<()> {
        self.storage.clear_cache()?;
        Ok(())
    }

    /// Heap RAM held beyond the page cache of the storage files.
    pub fn ram_usage_bytes(&self) -> usize {
        self.storage.ram_usage_bytes()
    }

    /// Don't journal value mappings on flush, see [`Blobstore::disable_journal`].
    pub fn disable_journal(&mut self) {
        self.storage.disable_journal();
    }

    /// Switch to a layout for a storage that is only read from now on, persisted by the next
    /// flush, see [`Blobstore::make_immutable`].
    pub fn make_immutable(&self) -> OperationResult<()> {
        self.storage.make_immutable()?;
        Ok(())
    }
}

impl<S> PayloadStorageRead for PayloadStorageImpl<S>
where
    S: UniversalWrite + UniversalAppend + 'static,
    S::Fs: Default,
{
    fn get(&self, point_offset: PointOffsetType) -> OperationResult<Payload> {
        match self
            .storage
            .get_value::<Random>(point_offset, HwMetric::PayloadIoRead)?
        {
            Some(payload) => Ok(payload),
            None => Ok(Default::default()),
        }
    }

    fn get_sequential(&self, point_offset: PointOffsetType) -> OperationResult<Payload> {
        match self
            .storage
            .get_value::<Sequential>(point_offset, HwMetric::PayloadIoRead)?
        {
            Some(payload) => Ok(payload),
            None => Ok(Default::default()),
        }
    }

    fn payload_ref(&self, point_offset: PointOffsetType) -> OperationResult<OwnedPayloadRef<'_>> {
        let payload = self.get(point_offset)?;
        Ok(OwnedPayloadRef::from(payload))
    }

    fn payload_ref_field(
        &self,
        point_offset: PointOffsetType,
        field: &str,
    ) -> OperationResult<OwnedPayloadRef<'_>> {
        let bytes = self
            .storage
            .get_value_bytes::<Random>(point_offset, HwMetric::PayloadIoRead)?;
        payload_field_from_bytes(bytes.as_deref(), field)
    }

    fn read_payloads<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, Payload) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.storage.read_values::<P, _, _>(
            point_offsets,
            |user_data, _, payload| {
                let payload = payload.unwrap_or_default();
                callback(user_data, payload)
            },
            Some(HwMetric::PayloadIoRead),
        )
    }

    fn read_payloads_raw<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, Option<&[u8]>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.storage.read_values_bytes::<P, _, _>(
            point_offsets,
            |user_data, _, bytes| callback(user_data, bytes),
            Some(HwMetric::PayloadIoRead),
        )
    }

    fn read_payload_lens<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, Option<usize>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.storage.read_value_lens::<P, _, _>(
            point_offsets,
            |user_data, _, len| callback(user_data, len),
            Some(HwMetric::PayloadIoRead),
        )
    }

    fn iter<F>(&self, mut callback: F) -> OperationResult<()>
    where
        F: FnMut(PointOffsetType, &Payload) -> OperationResult<bool>,
    {
        self.storage.iter(
            |point_id, payload| callback(point_id, &payload),
            HwMetric::PayloadIoRead,
        )
    }

    fn iter_field<F>(&self, field: &str, callback: F) -> OperationResult<()>
    where
        F: FnMut(PointOffsetType, OwnedPayloadRef<'_>) -> OperationResult<bool>,
    {
        self.storage.iter_decoded(
            |bytes| payload_field_from_bytes(Some(bytes), field),
            callback,
            HwMetric::PayloadIoRead,
        )
    }

    fn get_storage_size_bytes(&self) -> OperationResult<usize> {
        Ok(self.storage.get_storage_size_bytes()?)
    }

    fn is_cold(&self) -> bool {
        !self.populate
    }
}

impl<S> PayloadStorage for PayloadStorageImpl<S>
where
    S: UniversalWrite + UniversalAppend + 'static,
    S::Fs: Default,
{
    fn overwrite(&mut self, point_id: PointOffsetType, payload: &Payload) -> OperationResult<()> {
        self.storage
            .put_value(point_id, payload, HwMetric::PayloadIoWrite)?;
        Ok(())
    }

    fn overwrite_raw(
        &mut self,
        point_id: PointOffsetType,
        payload: Vec<u8>,
    ) -> OperationResult<()> {
        self.storage
            .put_value_bytes(point_id, payload, HwMetric::PayloadIoWrite)?;
        Ok(())
    }

    fn set(&mut self, point_id: PointOffsetType, payload: &Payload) -> OperationResult<()> {
        match self
            .storage
            .get_value::<Random>(point_id, HwMetric::PayloadIoRead)?
        {
            Some(mut point_payload) => {
                point_payload.merge(payload);
                self.storage
                    .put_value(point_id, &point_payload, HwMetric::PayloadIoWrite)?;
            }
            None => {
                self.storage
                    .put_value(point_id, payload, HwMetric::PayloadIoWrite)?;
            }
        }
        Ok(())
    }

    fn set_by_key(
        &mut self,
        point_id: PointOffsetType,
        payload: &Payload,
        key: &JsonPath,
    ) -> OperationResult<()> {
        match self
            .storage
            .get_value::<Random>(point_id, HwMetric::PayloadIoRead)?
        {
            Some(mut point_payload) => {
                point_payload.merge_by_key(payload, key);
                self.storage
                    .put_value(point_id, &point_payload, HwMetric::PayloadIoWrite)?;
            }
            None => {
                let mut dest_payload = Payload::default();
                dest_payload.merge_by_key(payload, key);
                self.storage
                    .put_value(point_id, &dest_payload, HwMetric::PayloadIoWrite)?;
            }
        }
        Ok(())
    }

    fn delete(
        &mut self,
        point_id: PointOffsetType,
        key: PayloadKeyTypeRef,
    ) -> OperationResult<Vec<Value>> {
        match self
            .storage
            .get_value::<Random>(point_id, HwMetric::PayloadIoRead)?
        {
            Some(mut payload) => {
                let res = payload.remove(key);
                if !res.is_empty() {
                    self.storage
                        .put_value(point_id, &payload, HwMetric::PayloadIoWrite)?;
                }
                Ok(res)
            }
            None => Ok(vec![]),
        }
    }

    fn clear(&mut self, point_id: PointOffsetType) -> OperationResult<()> {
        self.storage.delete_value(point_id)?;
        Ok(())
    }

    #[cfg(test)]
    fn clear_all(&mut self) -> OperationResult<()> {
        self.storage.clear().map_err(|err| {
            OperationError::service_error(format!("Failed to clear mmap payload storage: {err}"))
        })
    }

    fn flusher(&self) -> Flusher {
        let storage_flusher = self.storage.flusher();
        Box::new(move || {
            storage_flusher().map_err(|err| {
                OperationError::service_error(format!(
                    "Failed to flush mmap payload gridstore: {err}"
                ))
            })
        })
    }

    fn files(&self) -> Vec<PathBuf> {
        self.storage.files()
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        self.storage.immutable_files()
    }
}

/// Get storage directory for this payload storage
pub fn storage_dir<P: AsRef<Path>>(segment_path: P) -> PathBuf {
    segment_path.as_ref().join(STORAGE_PATH)
}
