//! Read operations shared by all null index variants.
//!
//! The three concrete null index types ([`MutableNullIndex`],
//! [`ImmutableNullIndex`], [`ReadOnlyNullIndex`]) all expose the same read
//! API on top of the same two-flag layout (`has_values` + `is_null`). The
//! [`NullIndexRead`] trait captures that layout via three accessors
//! (`has_values_flags`, `is_null_flags`, `total_point_count`); every other
//! read method is a default impl computed from those three.
//!
//! Big query methods (filter / cardinality / condition checker) live as free
//! functions over `&impl NullIndexRead` rather than trait methods to avoid
//! name clashes with [`PayloadFieldIndexRead`].
//!
//! [`MutableNullIndex`]: super::mutable_null_index::MutableNullIndex
//! [`ImmutableNullIndex`]: super::immutable_null_index::ImmutableNullIndex
//! [`ReadOnlyNullIndex`]: super::read_only_null_index::ReadOnlyNullIndex
//! [`PayloadFieldIndexRead`]: crate::index::field_index::PayloadFieldIndexRead

use std::path::PathBuf;

use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select, default_check_batched};
use common::types::PointOffsetType;
use roaring::RoaringBitmap;

use super::ValuesCounts;
use super::values_counts::serves_values_count_on;
use crate::common::flags::roaring_flags::RoaringFlagsRead;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::{CardinalityEstimation, PrimaryCondition};
use crate::index::payload_config::{ImmutableLayout, StorageType};
use crate::json_path::JsonPath;
use crate::telemetry::PayloadIndexTelemetry;
use crate::types::{FieldCondition, ValuesCount};

/// Shared read-only surface over the two-flag null index layout.
///
/// Implementers expose four required pieces (`has_values_flags`,
/// `is_null_flags`, `total_point_count`, `telemetry_index_type`); every other
/// read / lifecycle / telemetry method is a default impl derived from those.
pub trait NullIndexRead {
    type Flags: RoaringFlagsRead;

    fn has_values_flags(&self) -> &Self::Flags;
    fn is_null_flags(&self) -> &Self::Flags;
    fn total_point_count(&self) -> usize;

    /// Per-point value counts, to serve `values_count` conditions, read on the
    /// first call. `None` if the index has none: only immutable segments do.
    fn values_counts(&self) -> OperationResult<Option<&ValuesCounts>>;

    /// Per-variant telemetry tag (e.g. `"mutable_null_index"`).
    fn telemetry_index_type(&self) -> &'static str;

    fn values_count(&self, id: PointOffsetType) -> OperationResult<usize> {
        Ok(usize::from(self.has_values_flags().get(id)?))
    }

    fn values_is_empty(&self, id: PointOffsetType) -> OperationResult<bool> {
        Ok(!self.has_values_flags().get(id)?)
    }

    fn values_is_null(&self, id: PointOffsetType) -> OperationResult<bool> {
        self.is_null_flags().get(id)
    }

    fn indexed_points_count(&self) -> usize {
        self.has_values_flags().len()
    }

    /// Zero while neither bitmap is materialized — nothing is held in RAM yet.
    fn ram_usage_bytes(&self) -> usize {
        self.has_values_flags().ram_usage_bytes() + self.is_null_flags().ram_usage_bytes()
    }

    /// Whether the index keeps its primary data on disk. Default `false` —
    /// every current variant serves reads from an in-RAM bitmap (the read-only
    /// one materializes it on first use).
    fn is_cold(&self) -> bool {
        false
    }

    fn populate(&self) -> OperationResult<()> {
        self.has_values_flags().populate()?;
        self.is_null_flags().populate()
    }

    fn clear_cache(&self) -> OperationResult<()> {
        self.has_values_flags().clear_cache()?;
        self.is_null_flags().clear_cache()
    }

    fn files(&self) -> Vec<PathBuf> {
        let mut files = self.has_values_flags().files();
        files.extend(self.is_null_flags().files());
        files
    }

    /// Files that never change after the index is built.
    ///
    /// Default returns [`Self::files`] — correct for immutable and read-only
    /// variants where every backing file is immutable. Mutable variants
    /// override this to return an empty list.
    fn immutable_files(&self) -> Vec<PathBuf> {
        self.files()
    }

    fn get_storage_type(&self) -> StorageType {
        StorageType::Mmap {
            layout: ImmutableLayout::Heap,
        }
    }

    fn get_telemetry_data(&self) -> PayloadIndexTelemetry {
        // `indexed_points_count` is the status file's `len`, so telemetry never
        // forces a bitmap scan.
        let points_count = self.indexed_points_count();
        PayloadIndexTelemetry {
            field_name: None,
            points_count,
            points_values_count: points_count,
            histogram_bucket_size: None,
            index_type: self.telemetry_index_type(),
        }
    }
}

pub(super) fn filter<'a, N: NullIndexRead>(
    null_index: &'a N,
    condition: &'a FieldCondition,
) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
    let FieldCondition {
        key: _,
        r#match: _,
        range: _,
        geo_bounding_box: _,
        geo_radius: _,
        geo_polygon: _,
        values_count,
        is_empty,
        is_null,
    } = condition;

    let has_values_flags = null_index.has_values_flags();
    let is_null_flags = null_index.is_null_flags();
    let total_point_count = null_index.total_point_count();

    let iter: Box<dyn Iterator<Item = PointOffsetType> + 'a> = if let Some(is_empty) = is_empty {
        if *is_empty {
            // Return points that don't have values
            Box::new(has_values_flags.iter_falses()?.chain({
                let end = has_values_flags.len() as PointOffsetType;
                end..total_point_count as u32
            }))
        } else {
            // Return points that have values
            Box::new(has_values_flags.iter_trues()?)
        }
    } else if let Some(is_null) = is_null {
        if *is_null {
            // Return points that have null values
            Box::new(is_null_flags.iter_trues()?)
        } else {
            // Return points that don't have null values
            Box::new(is_null_flags.iter_falses()?.chain({
                let end = is_null_flags.len() as PointOffsetType;
                end..total_point_count as u32
            }))
        }
    } else if let Some(values_count) = values_count {
        match values_count_points(null_index, &condition.key, values_count)? {
            Some(points) => Box::new(points.into_iter()),
            None => return Ok(None),
        }
    } else {
        return Ok(None);
    };

    Ok(Some(iter))
}

/// The points matching a `values_count` condition on `key`, from the value
/// counts of the index. `None` if it has none, or can't serve `key`.
fn values_count_points<N: NullIndexRead>(
    null_index: &N,
    key: &JsonPath,
    values_count: &ValuesCount,
) -> OperationResult<Option<RoaringBitmap>> {
    if !serves_values_count_on(key) {
        return Ok(None);
    }
    let Some(values_counts) = null_index.values_counts()? else {
        return Ok(None);
    };

    let mut points = values_counts.matching_non_zero(values_count);
    if values_count.check_count(0) {
        // Count 0 is the points without values, the ones missing from the payload
        // storage included
        let mut without_values = RoaringBitmap::new();
        without_values.insert_range(0..null_index.total_point_count() as PointOffsetType);
        without_values -= null_index.has_values_flags().get_bitmap()?;
        points |= without_values;
    }
    Ok(Some(points))
}

pub(super) fn estimate_cardinality<N: NullIndexRead>(
    null_index: &N,
    condition: &FieldCondition,
) -> OperationResult<Option<CardinalityEstimation>> {
    let FieldCondition {
        key,
        r#match: _,
        range: _,
        geo_bounding_box: _,
        geo_radius: _,
        geo_polygon: _,
        values_count,
        is_empty,
        is_null,
    } = condition;

    let has_values_flags = null_index.has_values_flags();
    let is_null_flags = null_index.is_null_flags();
    let total_point_count = null_index.total_point_count();

    let estimation = if let Some(is_empty) = is_empty {
        if *is_empty {
            let has_values_count = has_values_flags.count_trues()?;
            // Upper bound: may include soft-deleted offsets (index has no deleted bitslice).
            let estimated = total_point_count.saturating_sub(has_values_count);

            let condition = FieldCondition::new_is_empty(key.clone(), true);
            CardinalityEstimation {
                primary_clauses: vec![],
                min: 0,
                exp: estimated,
                max: estimated,
            }
            .with_primary_clause(PrimaryCondition::from(condition))
        } else {
            let count = has_values_flags.count_trues()?;
            CardinalityEstimation::exact(count).with_primary_clause(PrimaryCondition::from(
                FieldCondition::new_is_empty(key.clone(), false),
            ))
        }
    } else if let Some(is_null) = is_null {
        if *is_null {
            let count = is_null_flags.count_trues()?;
            CardinalityEstimation::exact(count).with_primary_clause(PrimaryCondition::from(
                FieldCondition::new_is_null(key.clone(), true),
            ))
        } else {
            let is_null_count = is_null_flags.count_trues()?;
            // Upper bound: may include soft-deleted offsets (index has no deleted bitslice).
            let estimated = total_point_count.saturating_sub(is_null_count);

            let condition = FieldCondition::new_is_null(key.clone(), false);
            CardinalityEstimation {
                primary_clauses: vec![],
                min: 0,
                exp: estimated,
                max: estimated,
            }
            .with_primary_clause(PrimaryCondition::from(condition))
        }
    } else if let Some(values_count) = values_count {
        let Some(points) = values_count_points(null_index, key, values_count)? else {
            return Ok(None);
        };
        // Upper bound: may include soft-deleted offsets (index has no deleted bitslice).
        CardinalityEstimation::exact(points.len() as usize).with_primary_clause(
            PrimaryCondition::from(FieldCondition::new_values_count(key.clone(), *values_count)),
        )
    } else {
        return Ok(None);
    };

    Ok(Some(estimation))
}

pub(super) fn condition_checker<'a, N: NullIndexRead>(
    null_index: &'a N,
    condition: &FieldCondition,
) -> OperationResult<Option<NullConditionChecker<'a, N>>> {
    // Destructure explicitly (no `..`) so a new field added to
    // `FieldCondition` forces this method to be revisited.
    let FieldCondition {
        key,
        r#match: _,
        range: _,
        geo_radius: _,
        geo_bounding_box: _,
        geo_polygon: _,
        values_count,
        is_empty,
        is_null,
    } = condition;

    if let Some(is_empty) = *is_empty {
        return Ok(Some(NullConditionChecker {
            null_index,
            kind: CheckKind::IsEmpty,
            expected: is_empty,
        }));
    }
    if let Some(is_null) = *is_null {
        return Ok(Some(NullConditionChecker {
            null_index,
            kind: CheckKind::IsNull,
            expected: is_null,
        }));
    }
    if let Some(values_count) = values_count
        && let Some(points) = values_count_points(null_index, key, values_count)?
    {
        return Ok(Some(NullConditionChecker {
            null_index,
            kind: CheckKind::InPoints(points),
            expected: true,
        }));
    }
    Ok(None)
}

pub struct NullConditionChecker<'a, N> {
    null_index: &'a N,
    kind: CheckKind,
    expected: bool,
}

enum CheckKind {
    IsEmpty,
    IsNull,
    /// In a set of points read from the index, e.g. those matching `values_count`
    InPoints(RoaringBitmap),
}

impl<N: NullIndexRead> ConditionChecker for NullConditionChecker<'_, N> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        let actual = match &self.kind {
            CheckKind::IsEmpty => self.null_index.values_is_empty(point_id)?,
            CheckKind::IsNull => self.null_index.values_is_null(point_id)?,
            CheckKind::InPoints(points) => points.contains(point_id),
        };
        Ok(actual == self.expected)
    }

    fn check_batched<K>(&self, ids: &mut [K], select: Select, rest: Rest) -> OperationResult<usize>
    where
        K: CheckItem,
    {
        default_check_batched(ids, select, rest, |id| self.check(id))
    }
}
