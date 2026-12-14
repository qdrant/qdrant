use common::types::PointOffsetType;
use common::universal_io::MmapFile;

use super::super::ValuesCounts;
use super::super::read_ops::{self, NullIndexRead};
use super::ImmutableNullIndex;
use crate::common::flags::roaring_flags::{RoaringFlags, RoaringFlagsRead as _};
use crate::common::operation_error::OperationResult;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::{
    CardinalityEstimation, PayloadBlockCondition, PayloadFieldIndexRead,
};
use crate::index::query_optimization::point_sink::{PointSink, push_filtered};
use crate::types::{FieldCondition, PayloadKeyType};

impl NullIndexRead for ImmutableNullIndex {
    type Flags = RoaringFlags<MmapFile>;

    fn has_values_flags(&self) -> &Self::Flags {
        self.inner.has_values_flags()
    }

    fn is_null_flags(&self) -> &Self::Flags {
        self.inner.is_null_flags()
    }

    fn total_point_count(&self) -> usize {
        self.inner.total_point_count()
    }

    fn values_counts(&self) -> OperationResult<Option<&ValuesCounts>> {
        self.values_counts.get()
    }

    fn files(&self) -> Vec<std::path::PathBuf> {
        let mut files = self.has_values_flags().files();
        files.extend(self.is_null_flags().files());
        // Checked on the local disk, without reading the counts
        let values_counts = self.values_counts.path();
        if values_counts.is_file() {
            files.push(values_counts.to_path_buf());
        }
        files
    }

    fn telemetry_index_type(&self) -> &'static str {
        "immutable_null_index"
    }
}

impl PayloadFieldIndexRead for ImmutableNullIndex {
    #[inline]
    fn count_indexed_points(&self) -> OperationResult<usize> {
        Ok(self.indexed_points_count())
    }

    #[inline]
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

    #[inline]
    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        read_ops::estimate_cardinality(self, condition)
    }

    #[inline]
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
        Ok(read_ops::condition_checker(self, condition)?.map(ConditionCheckerEnum::NullImmutable))
    }
}
