use common::types::PointOffsetType;
use common::universal_io::MmapFile;

use super::super::ValuesCounts;
use super::super::read_ops::{self, NullIndexRead};
use super::MutableNullIndex;
use crate::common::flags::roaring_flags::RoaringFlags;
use crate::common::operation_error::OperationResult;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::{
    CardinalityEstimation, PayloadBlockCondition, PayloadFieldIndexRead,
};
use crate::index::query_optimization::point_sink::{PointSink, push_filtered};
use crate::types::{FieldCondition, PayloadKeyType};

impl NullIndexRead for MutableNullIndex {
    type Flags = RoaringFlags<MmapFile>;

    fn has_values_flags(&self) -> &Self::Flags {
        &self.storage.has_values_flags
    }

    fn is_null_flags(&self) -> &Self::Flags {
        &self.storage.is_null_flags
    }

    fn total_point_count(&self) -> usize {
        self.total_point_count
    }

    fn values_counts(&self) -> OperationResult<Option<&ValuesCounts>> {
        // Its payloads change in place
        Ok(None)
    }

    fn telemetry_index_type(&self) -> &'static str {
        "mutable_null_index"
    }

    fn immutable_files(&self) -> Vec<std::path::PathBuf> {
        Vec::new() // everything is mutable
    }
}

impl PayloadFieldIndexRead for MutableNullIndex {
    fn count_indexed_points(&self) -> OperationResult<usize> {
        Ok(self.indexed_points_count())
    }

    fn filter<'a>(
        &'a self,
        condition: &'a FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
        read_ops::filter(self, condition)
    }

    fn filter_into(
        &self,
        condition: &FieldCondition,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        Ok(push_filtered(self.filter(condition)?, sink))
    }

    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        read_ops::estimate_cardinality(self, condition)
    }

    fn for_each_payload_block(
        &self,
        _threshold: usize,
        _key: PayloadKeyType,
        _f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        // No payload blocks
        Ok(())
    }

    fn condition_checker<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        Ok(read_ops::condition_checker(self, condition)?.map(ConditionCheckerEnum::NullMutable))
    }
}
