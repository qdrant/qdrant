//! Read operations shared by all geo index variants.
//!
//! The three concrete geo index types ([`MutableGeoIndex`],
//! [`ImmutableGeoIndex`], [`OnDiskGeoIndex`]) — and the upcoming
//! [`ReadOnlyGeoIndex`] — all expose the same read API on top of the same
//! geohash-bucket layout. The [`GeoIndexRead`] trait captures that layout
//! via per-variant accessors; query / cardinality / payload-block logic lives
//! as free functions over `&impl GeoIndexRead`, matching the
//! [`NullIndexRead`] / [`BoolIndexRead`] pattern.
//!
//! [`MutableGeoIndex`]: super::mutable_geo_index::MutableGeoIndex
//! [`ImmutableGeoIndex`]: super::immutable_geo_index::ImmutableGeoIndex
//! [`OnDiskGeoIndex`]: super::mmap_geo_index::OnDiskGeoIndex
//! [`ReadOnlyGeoIndex`]: super::read_only_geo_index::ReadOnlyGeoIndex
//! [`NullIndexRead`]: super::super::null_index::NullIndexRead
//! [`BoolIndexRead`]: super::super::bool_index::BoolIndexRead

use std::cmp::{max, min};
use std::iter;
use std::path::PathBuf;

use common::condition_checker::{CheckItem, ConditionChecker, Partitioner, Rest, Select};
use common::types::PointOffsetType;
use common::universal_io::UserData;

use super::GEO_QUERY_MAX_REGION;
use super::cell_checks::CheckGeoCell;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::geo_hash::{
    GeoHash, circle_hashes, common_hash_prefix, geo_hash_to_box, polygon_hashes,
    polygon_hashes_estimation, rectangle_hashes,
};
use crate::index::field_index::stat_tools::estimate_multi_value_selection_cardinality;
use crate::index::field_index::{CardinalityEstimation, PayloadBlockCondition, PrimaryCondition};
use crate::index::payload_config::StorageType;
use crate::index::query_optimization::point_sink::PointSink;
use crate::telemetry::PayloadIndexTelemetry;
use crate::types::{CheckGeoPoint, FieldCondition, GeoPoint, PayloadKeyType};

/// Shared read-only surface over the geo index variants.
///
/// Implementers provide per-variant accessors (counts, hash lookups, value
/// retrieval, iteration over hash regions); every higher-level read operation
/// (`match_cardinality`, `large_hashes`, telemetry, populate / clear_cache /
/// files) is a default impl derived from those.
pub trait GeoIndexRead {
    fn points_count(&self) -> usize;

    fn points_values_count(&self) -> usize;

    /// Maximum number of values per point. Zero if the index is empty.
    fn max_values_per_point(&self) -> usize;

    fn points_of_hash(&self, hash: GeoHash) -> OperationResult<usize>;

    fn values_of_hash(&self, hash: GeoHash) -> OperationResult<usize>;

    /// Batched counterpart of [`Self::points_of_hash`] and [`Self::values_of_hash`].
    /// `f` gets `(user_data, points, values)`.
    fn counts_of_hashes_batch<U: UserData>(
        &self,
        hashes: impl Iterator<Item = (U, GeoHash)>,
        f: impl FnMut(U, usize, usize),
    ) -> OperationResult<()>;

    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: &dyn Fn(&GeoPoint) -> bool,
    ) -> OperationResult<bool>;

    /// Batched counterpart of [`Self::check_values_any`].
    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&GeoPoint) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()>;

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<usize>;

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = GeoPoint> + '_>>>;

    /// Iterator over point IDs covered by any of the given top-level hash
    /// prefixes. Point IDs may repeat across prefixes; callers that need
    /// uniqueness deduplicate themselves.
    fn iterator(
        &self,
        values: Vec<GeoHash>,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + '_>>;

    /// The points with a value in `shape`, which the regions of the given hash prefixes cover, in two
    /// parts: those with a value in a cell that is inside, and those with a value that may be, for
    /// its cell does not tell. A point of several values can be in both parts, and repeat in each.
    ///
    /// Only a variant that reads values from storage tells the cells apart: the values of the
    /// others are as cheap to check. Those return all points as ones that are yet to be checked.
    fn points_by_cell(
        &self,
        hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<(Vec<PointOffsetType>, Vec<PointOffsetType>)> {
        let _ = shape;
        Ok((Vec::new(), self.iterator(hashes)?.collect()))
    }

    /// Bytes to read from storage for [`Self::points_by_cell`], with the price of the requests.
    /// `None` if the points are in RAM, or if it can't be told without a read.
    fn bytes_by_cell(
        &self,
        _hashes: Vec<GeoHash>,
        _shape: &dyn CheckGeoCell,
    ) -> OperationResult<Option<u64>> {
        Ok(None)
    }

    /// Materialise (geohash, points_count) pairs filtered by `filter`. The
    /// Storage variant pushes the filter down to its IO layer; the in-memory
    /// variants apply it post-collect.
    fn points_per_hash_filtered(
        &self,
        filter: &dyn Fn(&(GeoHash, usize)) -> bool,
    ) -> OperationResult<Vec<(GeoHash, usize)>>;

    fn get_storage_type(&self) -> StorageType;

    fn ram_usage_bytes(&self) -> usize;

    fn is_cold(&self) -> bool;

    fn populate(&self) -> OperationResult<()>;

    fn clear_cache(&self) -> OperationResult<()>;

    fn files(&self) -> Vec<PathBuf>;

    fn immutable_files(&self) -> Vec<PathBuf>;

    /// Per-variant telemetry tag (e.g. `"mutable_geo"`).
    fn telemetry_index_type(&self) -> &'static str;

    fn values_is_empty(&self, idx: PointOffsetType) -> OperationResult<bool> {
        Ok(self.values_count(idx)? == 0)
    }

    /// Cardinality estimation for a set of geo-hash regions. Mirrors the
    /// previous inherent method on `GeoIndex`; depends only on the trait's
    /// required accessors so every variant gets the same estimation logic.
    fn match_cardinality(&self, values: &[GeoHash]) -> OperationResult<CardinalityEstimation> {
        let max_values_per_point = self.max_values_per_point();
        if max_values_per_point == 0 {
            return Ok(CardinalityEstimation::exact(0));
        }

        let Some(common_hash) = common_hash_prefix(values) else {
            return Ok(CardinalityEstimation::exact(0));
        };

        let (mut total_points, mut total_values) = (0, 0);
        let (mut sum, mut maximum_per_hash) = (0, 0);
        let requests = iter::once((true, common_hash)).chain(values.iter().map(|&h| (false, h)));
        self.counts_of_hashes_batch(requests, |is_common, points, values_of_hash| {
            if is_common {
                (total_points, total_values) = (points, values_of_hash);
            } else {
                sum += points;
                maximum_per_hash = max(maximum_per_hash, points);
            }
        })?;

        // Assume all selected points have `max_values_per_point` value hits.
        // Therefore number of points can't be less than `total_hits / max_values_per_point`
        // Note: max_values_per_point is never zero here because we check it above
        let min_hits_by_value_groups = sum / max_values_per_point;

        // Assume that we have selected all possible duplications of the points
        let point_duplications = total_values - total_points;
        let possible_non_duplicated = sum.saturating_sub(point_duplications);

        let estimation_min = max(
            max(min_hits_by_value_groups, possible_non_duplicated),
            maximum_per_hash,
        );
        let estimation_max = min(sum, total_points);

        let estimation_exp =
            estimate_multi_value_selection_cardinality(total_points, total_values, sum).round()
                as usize;

        Ok(CardinalityEstimation {
            primary_clauses: vec![],
            min: estimation_min,
            exp: min(estimation_max, max(estimation_min, estimation_exp)),
            max: estimation_max,
        })
    }

    /// Get iterator over smallest geo-hash regions larger than `threshold` points.
    fn large_hashes(
        &self,
        threshold: usize,
    ) -> OperationResult<Box<dyn Iterator<Item = (GeoHash, usize)>>> {
        let filter = |pair: &(GeoHash, usize)| pair.1 > threshold && !pair.0.is_empty();
        let mut large_regions = self.points_per_hash_filtered(&filter)?;

        // smallest regions first
        large_regions.sort_by(|a, b| b.cmp(a));

        let mut edge_region = vec![];
        let mut current_region = GeoHash::default();

        for (region, size) in large_regions {
            if !current_region.starts_with(region) {
                current_region = region;
                edge_region.push((region, size));
            }
        }

        Ok(Box::new(edge_region.into_iter()))
    }

    fn get_telemetry_data(&self) -> PayloadIndexTelemetry {
        PayloadIndexTelemetry {
            field_name: None,
            points_count: self.points_count(),
            points_values_count: self.points_values_count(),
            histogram_bucket_size: None,
            index_type: self.telemetry_index_type(),
        }
    }
}

/// [`GeoIndexRead::counts_of_hashes_batch`] by one lookup per hash, for in-memory variants.
pub(super) fn default_counts_of_hashes_batch<U: UserData, G: GeoIndexRead + ?Sized>(
    geo: &G,
    hashes: impl Iterator<Item = (U, GeoHash)>,
    mut f: impl FnMut(U, usize, usize),
) -> OperationResult<()> {
    for (user_data, hash) in hashes {
        f(
            user_data,
            geo.points_of_hash(hash)?,
            geo.values_of_hash(hash)?,
        );
    }
    Ok(())
}

/// Lazy filter for the in-RAM variants, whose `check_values_any` never fails.
/// A variant that reads values from storage must use [`filter_eager`]: a lazy
/// filter can only turn a failed read into "no match".
pub(super) fn filter<'a, G: GeoIndexRead + ?Sized>(
    geo: &'a G,
    condition: &FieldCondition,
) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
    if let Some(geo_bounding_box) = &condition.geo_bounding_box {
        let geo_hashes = rectangle_hashes(geo_bounding_box, GEO_QUERY_MAX_REGION)?;
        let geo_condition_copy = *geo_bounding_box;
        return Ok(Some(Box::new(geo.iterator(geo_hashes)?.filter(
            move |&point| {
                geo.check_values_any(point, &|geo_point| {
                    geo_condition_copy.check_point(geo_point)
                })
                .unwrap_or(false) // in-RAM variants only, see `filter_eager`
            },
        ))));
    }

    if let Some(geo_radius) = &condition.geo_radius {
        let geo_hashes = circle_hashes(geo_radius, GEO_QUERY_MAX_REGION)?;
        let geo_condition_copy = *geo_radius;
        return Ok(Some(Box::new(geo.iterator(geo_hashes)?.filter(
            move |&point| {
                geo.check_values_any(point, &|geo_point| {
                    geo_condition_copy.check_point(geo_point)
                })
                .unwrap_or(false) // in-RAM variants only, see `filter_eager`
            },
        ))));
    }

    if let Some(geo_polygon) = &condition.geo_polygon {
        let geo_hashes = polygon_hashes(geo_polygon, GEO_QUERY_MAX_REGION)?;
        let geo_condition_copy = geo_polygon.convert();
        return Ok(Some(Box::new(geo.iterator(geo_hashes)?.filter(
            move |&point| {
                geo.check_values_any(point, &|geo_point| {
                    geo_condition_copy.check_point(geo_point)
                })
                .unwrap_or(false) // in-RAM variants only, see `filter_eager`
            },
        ))));
    }

    Ok(None)
}

/// [`filter`] for a variant that reads values from storage: checks every
/// candidate up front in one batched pass, so a failed read fails the query.
pub(super) fn filter_eager<'a, G: GeoIndexRead + ?Sized>(
    geo: &G,
    condition: &FieldCondition,
) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
    let mut points = Vec::new();
    if !filter_into(geo, condition, &mut points)? {
        return Ok(None);
    }
    Ok(Some(Box::new(points.into_iter())))
}

/// Batched counterpart of [`filter`].
pub(super) fn filter_into<G: GeoIndexRead + ?Sized>(
    geo: &G,
    condition: &FieldCondition,
    sink: &mut impl PointSink,
) -> OperationResult<bool> {
    if let Some(geo_bounding_box) = &condition.geo_bounding_box {
        let geo_hashes = rectangle_hashes(geo_bounding_box, GEO_QUERY_MAX_REGION)?;
        push_matching(geo, geo_hashes, geo_bounding_box, sink)?;
        return Ok(true);
    }

    if let Some(geo_radius) = &condition.geo_radius {
        let geo_hashes = circle_hashes(geo_radius, GEO_QUERY_MAX_REGION)?;
        push_matching(geo, geo_hashes, geo_radius, sink)?;
        return Ok(true);
    }

    if let Some(geo_polygon) = &condition.geo_polygon {
        let geo_hashes = polygon_hashes(geo_polygon, GEO_QUERY_MAX_REGION)?;
        push_matching(geo, geo_hashes, &geo_polygon.convert(), sink)?;
        return Ok(true);
    }

    Ok(false)
}

/// Pushes the points with a value in `shape`, which the regions `geo_hashes` cover. Reads the values
/// only of the points whose geohash does not tell.
fn push_matching<G: GeoIndexRead + ?Sized>(
    geo: &G,
    geo_hashes: Vec<GeoHash>,
    shape: &impl CheckGeoCell,
    sink: &mut impl PointSink,
) -> OperationResult<()> {
    let (mut inside, mut unknown) = geo.points_by_cell(geo_hashes, shape)?;
    if geo.max_values_per_point() > 1 {
        // Every point once, as from an index in RAM
        for points in [&mut inside, &mut unknown] {
            points.sort_unstable();
            points.dedup();
        }
        unknown.retain(|point| inside.binary_search(point).is_err());
    }
    sink.extend_from_slice(&inside);
    geo.for_each_matching_value(
        unknown.into_iter().map(|point| (point, point)),
        |value| shape.check_point(value),
        |point, matched| {
            if matched {
                sink.push(point);
            }
        },
    )
}

/// See [`PayloadFieldIndexRead::list_bytes`](crate::index::field_index::PayloadFieldIndexRead::list_bytes).
pub(super) fn list_bytes<G: GeoIndexRead + ?Sized>(
    geo: &G,
    condition: &FieldCondition,
) -> OperationResult<Option<u64>> {
    if let Some(geo_bounding_box) = &condition.geo_bounding_box {
        let geo_hashes = rectangle_hashes(geo_bounding_box, GEO_QUERY_MAX_REGION)?;
        return geo.bytes_by_cell(geo_hashes, geo_bounding_box);
    }

    if let Some(geo_radius) = &condition.geo_radius {
        let geo_hashes = circle_hashes(geo_radius, GEO_QUERY_MAX_REGION)?;
        return geo.bytes_by_cell(geo_hashes, geo_radius);
    }

    if let Some(geo_polygon) = &condition.geo_polygon {
        let geo_hashes = polygon_hashes(geo_polygon, GEO_QUERY_MAX_REGION)?;
        return geo.bytes_by_cell(geo_hashes, &geo_polygon.convert());
    }

    Ok(None)
}

pub(super) fn estimate_cardinality<G: GeoIndexRead + ?Sized>(
    geo: &G,
    condition: &FieldCondition,
) -> OperationResult<Option<CardinalityEstimation>> {
    if let Some(geo_bounding_box) = &condition.geo_bounding_box {
        let Some(geo_hashes) = rectangle_hashes(geo_bounding_box, GEO_QUERY_MAX_REGION).ok() else {
            return Ok(None);
        };
        let mut estimation = geo.match_cardinality(&geo_hashes)?;
        estimation.push_primary_clause(PrimaryCondition::Condition(Box::new(condition.clone())));
        return Ok(Some(estimation));
    }

    if let Some(geo_radius) = &condition.geo_radius {
        let Some(geo_hashes) = circle_hashes(geo_radius, GEO_QUERY_MAX_REGION).ok() else {
            return Ok(None);
        };
        let mut estimation = geo.match_cardinality(&geo_hashes)?;
        estimation.push_primary_clause(PrimaryCondition::Condition(Box::new(condition.clone())));
        return Ok(Some(estimation));
    }

    if let Some(geo_polygon) = &condition.geo_polygon {
        let Some((exterior_hashes, interior_hashes)) =
            polygon_hashes_estimation(geo_polygon, GEO_QUERY_MAX_REGION).ok()
        else {
            return Ok(None);
        };
        let mut exterior_estimation = geo.match_cardinality(&exterior_hashes)?;

        for interior in &interior_hashes {
            let interior_estimation = geo.match_cardinality(interior)?;
            exterior_estimation.min = exterior_estimation
                .min
                .saturating_sub(interior_estimation.max);
            exterior_estimation.max = max(
                exterior_estimation.min,
                exterior_estimation
                    .max
                    .saturating_sub(interior_estimation.min),
            );
            exterior_estimation.exp = max(
                exterior_estimation
                    .exp
                    .saturating_sub(interior_estimation.exp),
                exterior_estimation.min,
            );
        }

        exterior_estimation
            .push_primary_clause(PrimaryCondition::Condition(Box::new(condition.clone())));
        return Ok(Some(exterior_estimation));
    }

    Ok(None)
}

pub(super) fn for_each_payload_block<G: GeoIndexRead + ?Sized>(
    geo: &G,
    threshold: usize,
    key: PayloadKeyType,
    f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
) -> OperationResult<()> {
    geo.large_hashes(threshold)?
        .try_for_each(|(geo_hash, size)| {
            f(PayloadBlockCondition {
                condition: FieldCondition::new_geo_bounding_box(
                    key.clone(),
                    geo_hash_to_box(geo_hash),
                ),
                cardinality: size,
            })
        })
}

pub struct GeoConditionChecker<'a, G: ?Sized, F> {
    geo: &'a G,
    filter: F,
}

impl<'a, G: ?Sized, F> GeoConditionChecker<'a, G, F> {
    pub(super) fn new(geo: &'a G, filter: F) -> Self {
        Self { geo, filter }
    }

    /// The index whose values this checker reads.
    pub fn index(&self) -> &'a G {
        self.geo
    }
}

impl<G, P> ConditionChecker for GeoConditionChecker<'_, G, P>
where
    G: GeoIndexRead + ?Sized,
    P: CheckGeoPoint,
{
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        self.geo
            .check_values_any(point_id, &|value| self.filter.check_point(value))
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        _rest: Rest,
    ) -> OperationResult<usize> {
        let p = Partitioner::new(ids);
        self.geo.for_each_matching_value(
            p.iter().map(|item| (item, item.point_id())),
            |value| self.filter.check_point(value),
            |item, matched| p.write(item, matched == select.is_match()),
        )?;
        Ok(p.finish())
    }
}
