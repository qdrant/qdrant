use std::path::PathBuf;

use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::cell_checks::CheckGeoCell;
use super::super::read_ops::{self, GeoConditionChecker, GeoIndexRead};
use super::ReadOnlyGeoIndex;
use crate::common::operation_error::OperationResult;
use crate::index::UniversalReadExt;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::geo_hash::GeoHash;
use crate::index::field_index::{
    CardinalityEstimation, PayloadBlockCondition, PayloadFieldIndexRead,
};
use crate::index::payload_config::StorageType;
use crate::index::query_optimization::point_sink::PointSink;
use crate::types::{FieldCondition, GeoPoint, PayloadKeyType};

/// Dispatcher impl: forwards every [`GeoIndexRead`] method to the active
/// variant. Helper methods (`match_cardinality`, `large_hashes`, `get_telemetry_data`,
/// `values_is_empty`) are picked up from the trait's default impls — they
/// only depend on the required methods, so no per-variant dispatch is needed.
impl<S: UniversalRead> GeoIndexRead for ReadOnlyGeoIndex<S> {
    fn points_count(&self) -> usize {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::points_count(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::points_count(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::points_count(index),
        }
    }

    fn points_values_count(&self) -> usize {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::points_values_count(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::points_values_count(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::points_values_count(index),
        }
    }

    fn max_values_per_point(&self) -> usize {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::max_values_per_point(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::max_values_per_point(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::max_values_per_point(index),
        }
    }

    fn points_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::points_of_hash(index, hash),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::points_of_hash(index, hash),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::points_of_hash(index, hash),
        }
    }

    fn values_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::values_of_hash(index, hash),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::values_of_hash(index, hash),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::values_of_hash(index, hash),
        }
    }

    fn counts_of_hashes_batch<U: UserData>(
        &self,
        hashes: impl Iterator<Item = (U, GeoHash)>,
        f: impl FnMut(U, usize, usize),
    ) -> OperationResult<()> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => index.counts_of_hashes_batch(hashes, f),
            ReadOnlyGeoIndex::Immutable(index) => index.counts_of_hashes_batch(hashes, f),
            ReadOnlyGeoIndex::OnDisk(index) => index.counts_of_hashes_batch(hashes, f),
        }
    }

    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: &dyn Fn(&GeoPoint) -> bool,
    ) -> OperationResult<bool> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => {
                GeoIndexRead::check_values_any(index, idx, check_fn)
            }
            ReadOnlyGeoIndex::Immutable(index) => {
                GeoIndexRead::check_values_any(index, idx, check_fn)
            }
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::check_values_any(index, idx, check_fn),
        }
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&GeoPoint) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => {
                index.for_each_matching_value(items, check_fn, on_match)
            }
            ReadOnlyGeoIndex::Immutable(index) => {
                index.for_each_matching_value(items, check_fn, on_match)
            }
            ReadOnlyGeoIndex::OnDisk(index) => {
                index.for_each_matching_value(items, check_fn, on_match)
            }
        }
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<usize> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::values_count(index, idx),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::values_count(index, idx),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::values_count(index, idx),
        }
    }

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = GeoPoint> + '_>>> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::get_values(index, idx),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::get_values(index, idx),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::get_values(index, idx),
        }
    }

    fn iterator(
        &self,
        values: Vec<GeoHash>,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + '_>> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::iterator(index, values),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::iterator(index, values),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::iterator(index, values),
        }
    }

    fn points_by_cell(
        &self,
        hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<(Vec<PointOffsetType>, Vec<PointOffsetType>)> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => {
                GeoIndexRead::points_by_cell(index, hashes, shape)
            }
            ReadOnlyGeoIndex::Immutable(index) => {
                GeoIndexRead::points_by_cell(index, hashes, shape)
            }
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::points_by_cell(index, hashes, shape),
        }
    }

    fn bytes_by_cell(
        &self,
        hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<Option<u64>> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => {
                GeoIndexRead::bytes_by_cell(index, hashes, shape)
            }
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::bytes_by_cell(index, hashes, shape),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::bytes_by_cell(index, hashes, shape),
        }
    }

    fn points_per_hash_filtered(
        &self,
        filter: &dyn Fn(&(GeoHash, usize)) -> bool,
    ) -> OperationResult<Vec<(GeoHash, usize)>> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => {
                GeoIndexRead::points_per_hash_filtered(index, filter)
            }
            ReadOnlyGeoIndex::Immutable(index) => {
                GeoIndexRead::points_per_hash_filtered(index, filter)
            }
            ReadOnlyGeoIndex::OnDisk(index) => {
                GeoIndexRead::points_per_hash_filtered(index, filter)
            }
        }
    }

    fn get_storage_type(&self) -> StorageType {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::get_storage_type(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::get_storage_type(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::get_storage_type(index),
        }
    }

    fn ram_usage_bytes(&self) -> usize {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::ram_usage_bytes(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::ram_usage_bytes(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::ram_usage_bytes(index),
        }
    }

    fn is_cold(&self) -> bool {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::is_cold(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::is_cold(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::is_cold(index),
        }
    }

    fn populate(&self) -> OperationResult<()> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::populate(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::populate(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::populate(index),
        }
    }

    fn clear_cache(&self) -> OperationResult<()> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::clear_cache(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::clear_cache(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::clear_cache(index),
        }
    }

    fn files(&self) -> Vec<PathBuf> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::files(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::files(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::files(index),
        }
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::immutable_files(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::immutable_files(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::immutable_files(index),
        }
    }

    fn telemetry_index_type(&self) -> &'static str {
        match self {
            ReadOnlyGeoIndex::Appendable(index) => GeoIndexRead::telemetry_index_type(index),
            ReadOnlyGeoIndex::Immutable(index) => GeoIndexRead::telemetry_index_type(index),
            ReadOnlyGeoIndex::OnDisk(index) => GeoIndexRead::telemetry_index_type(index),
        }
    }
}

impl<S: UniversalReadExt> PayloadFieldIndexRead for ReadOnlyGeoIndex<S> {
    fn count_indexed_points(&self) -> OperationResult<usize> {
        Ok(GeoIndexRead::points_count(self))
    }

    fn filter<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
        match self {
            ReadOnlyGeoIndex::OnDisk(index) => read_ops::filter_eager(index, condition),
            ReadOnlyGeoIndex::Appendable(_) | ReadOnlyGeoIndex::Immutable(_) => {
                read_ops::filter(self, condition)
            }
        }
    }

    fn filter_into(
        &self,
        condition: &FieldCondition,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        read_ops::filter_into(self, condition, sink)
    }

    fn list_bytes(&self, condition: &FieldCondition) -> OperationResult<Option<u64>> {
        read_ops::list_bytes(self, condition)
    }

    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        read_ops::estimate_cardinality(self, condition)
    }

    fn for_each_payload_block(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        read_ops::for_each_payload_block(self, threshold, key, f)
    }

    fn condition_checker<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        let FieldCondition {
            key: _,
            r#match: _,
            range: _,
            geo_radius,
            geo_bounding_box,
            geo_polygon,
            values_count: _,
            is_empty: _,
            is_null: _,
        } = condition;
        if let Some(filter) = *geo_radius {
            let checker = GeoConditionChecker::new(self, filter);
            return Ok(Some(S::condition_checker_geo_radius(checker)));
        }
        if let Some(filter) = *geo_bounding_box {
            let checker = GeoConditionChecker::new(self, filter);
            return Ok(Some(S::condition_checker_geo_bounding_box(checker)));
        }
        if let Some(polygon) = geo_polygon.as_ref() {
            let checker = GeoConditionChecker::new(self, polygon.convert());
            return Ok(Some(S::condition_checker_geo_polygon(checker)));
        }
        Ok(None)
    }
}
