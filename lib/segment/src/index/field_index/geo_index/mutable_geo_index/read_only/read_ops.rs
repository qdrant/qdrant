use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::super::read_ops::GeoIndexRead;
use super::ReadOnlyAppendableGeoIndex;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::geo_hash::GeoHash;
use crate::index::field_index::utils::check_each_sequential;
use crate::index::payload_config::StorageType;
use crate::types::GeoPoint;

impl<S: UniversalRead> GeoIndexRead for ReadOnlyAppendableGeoIndex<S> {
    fn points_count(&self) -> usize {
        self.in_memory_index.points_count()
    }

    fn points_values_count(&self) -> usize {
        self.in_memory_index.points_values_count()
    }

    fn max_values_per_point(&self) -> usize {
        self.in_memory_index.max_values_per_point()
    }

    fn points_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        self.in_memory_index.points_of_hash(hash)
    }

    fn values_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        self.in_memory_index.values_of_hash(hash)
    }

    fn counts_of_hashes_batch<U: UserData>(
        &self,
        hashes: impl Iterator<Item = (U, GeoHash)>,
        f: impl FnMut(U, usize, usize),
    ) -> OperationResult<()> {
        self.in_memory_index.counts_of_hashes_batch(hashes, f)
    }

    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: &dyn Fn(&GeoPoint) -> bool,
    ) -> OperationResult<bool> {
        self.in_memory_index.check_values_any(idx, check_fn)
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        _is_stopped: &AtomicBool,
        check_fn: impl Fn(&GeoPoint) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        check_each_sequential(items, |idx| self.check_values_any(idx, &check_fn), on_match)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<usize> {
        self.in_memory_index.values_count(idx)
    }

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = GeoPoint> + '_>>> {
        self.in_memory_index.get_values(idx)
    }

    fn iterator(
        &self,
        values: Vec<GeoHash>,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + '_>> {
        self.in_memory_index.iterator(values)
    }

    fn points_per_hash_filtered(
        &self,
        filter: &dyn Fn(&(GeoHash, usize)) -> bool,
    ) -> OperationResult<Vec<(GeoHash, usize)>> {
        self.in_memory_index.points_per_hash_filtered(filter)
    }

    fn get_storage_type(&self) -> StorageType {
        StorageType::Gridstore
    }

    fn ram_usage_bytes(&self) -> usize {
        self.in_memory_index.ram_usage_bytes()
    }

    fn is_cold(&self) -> bool {
        false
    }

    fn populate(&self) -> OperationResult<()> {
        Ok(())
    }

    fn clear_cache(&self) -> OperationResult<()> {
        self.storage.clear_cache().map_err(|err| {
            OperationError::service_error(format!(
                "Failed to clear read-only appendable geo index gridstore cache: {err}"
            ))
        })
    }

    fn files(&self) -> Vec<PathBuf> {
        self.storage.files()
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        vec![]
    }

    fn telemetry_index_type(&self) -> &'static str {
        "read_only_appendable_geo"
    }
}
