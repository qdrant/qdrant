use std::path::PathBuf;

use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::cell_checks::CheckGeoCell;
use super::super::read_ops::GeoIndexRead;
use super::OnDiskGeoIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::geo_hash::GeoHash;
use crate::index::payload_config::{ImmutableLayout, StorageType};
use crate::types::GeoPoint;

impl<S: UniversalRead> GeoIndexRead for OnDiskGeoIndex<S> {
    fn points_count(&self) -> usize {
        OnDiskGeoIndex::points_count(self)
    }

    fn points_values_count(&self) -> usize {
        OnDiskGeoIndex::points_values_count(self)
    }

    fn max_values_per_point(&self) -> usize {
        OnDiskGeoIndex::max_values_per_point(self)
    }

    fn points_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        OnDiskGeoIndex::points_of_hash(self, hash)
    }

    fn values_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        OnDiskGeoIndex::values_of_hash(self, hash)
    }

    fn counts_of_hashes_batch<U: UserData>(
        &self,
        hashes: impl Iterator<Item = (U, GeoHash)>,
        f: impl FnMut(U, usize, usize),
    ) -> OperationResult<()> {
        OnDiskGeoIndex::counts_of_hashes_batch(self, hashes, f)
    }

    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: &dyn Fn(&GeoPoint) -> bool,
    ) -> OperationResult<bool> {
        OnDiskGeoIndex::check_values_any(self, idx, |p| check_fn(p))
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&GeoPoint) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        OnDiskGeoIndex::for_each_matching_value(self, items, check_fn, on_match)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<usize> {
        OnDiskGeoIndex::values_count(self, idx)
    }

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = GeoPoint> + '_>>> {
        Ok(OnDiskGeoIndex::get_values(self, idx)?
            .map(|iter| Box::new(iter) as Box<dyn Iterator<Item = GeoPoint> + '_>))
    }

    fn iterator(
        &self,
        values: Vec<GeoHash>,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + '_>> {
        let points = self.all_points(values)?;
        Ok(Box::new(points.into_iter()))
    }

    fn points_by_cell(
        &self,
        hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<(Vec<PointOffsetType>, Vec<PointOffsetType>)> {
        match self.plan_of_shape(hashes.clone(), shape)? {
            Some(plan) => self.points_of_plan(&plan, shape),
            None => OnDiskGeoIndex::points_by_cell(self, hashes, shape),
        }
    }

    fn bytes_by_cell(
        &self,
        hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<Option<u64>> {
        let plan = self.plan_of_shape(hashes, shape)?;
        Ok(plan.map(|plan| plan.price()))
    }

    fn points_per_hash_filtered(
        &self,
        filter: &dyn Fn(&(GeoHash, usize)) -> bool,
    ) -> OperationResult<Vec<(GeoHash, usize)>> {
        OnDiskGeoIndex::points_per_hash(self, |pair| filter(pair))
    }

    fn get_storage_type(&self) -> StorageType {
        StorageType::Mmap {
            layout: ImmutableLayout::Mmap,
        }
    }

    fn ram_usage_bytes(&self) -> usize {
        OnDiskGeoIndex::ram_usage_bytes(self)
    }

    fn is_cold(&self) -> bool {
        self.cold
    }

    fn populate(&self) -> OperationResult<()> {
        OnDiskGeoIndex::populate(self)
    }

    fn clear_cache(&self) -> OperationResult<()> {
        OnDiskGeoIndex::clear_cache(self)
    }

    fn files(&self) -> Vec<PathBuf> {
        OnDiskGeoIndex::files(self)
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        OnDiskGeoIndex::immutable_files(self)
    }

    fn telemetry_index_type(&self) -> &'static str {
        "mmap_geo"
    }
}
