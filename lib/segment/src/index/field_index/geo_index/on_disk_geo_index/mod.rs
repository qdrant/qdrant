use std::collections::BTreeMap;
use std::path::PathBuf;

use ahash::{AHashMap, AHashSet};
use common::bitvec::DeletedBitVec;
use common::types::PointOffsetType;
use common::universal_io::{MmapFile, SortedBlockIndex, TypedStorage, UniversalRead};
use serde::{Deserialize, Serialize};

use crate::index::field_index::geo_hash::{GeoHash, GeoHashRaw};
use crate::index::field_index::on_disk_point_to_values::OnDiskPointToValues;
use crate::types::GeoPoint;

mod lifecycle;
mod live_reload;
mod read_ops;

pub(super) const DELETED_PATH: &str = "deleted.bin";
pub(super) const COUNTS_PER_HASH: &str = "counts_per_hash.bin";
pub(super) const COUNTS_PER_HASH_BLOCK_INDEX: &str = "counts_per_hash_block_index.bin";
pub(super) const POINTS_MAP: &str = "points_map.bin";
pub(super) const POINTS_MAP_BLOCK_INDEX: &str = "points_map_block_index.bin";
pub(super) const POINTS_MAP_IDS: &str = "points_map_ids.bin";
pub(super) const STATS_PATH: &str = "mmap_field_index_stats.json";

#[repr(C)]
#[derive(Copy, Clone, Debug, bytemuck::Pod, bytemuck::Zeroable)]
pub(in super::super) struct Counts {
    pub hash: GeoHashRaw,
    pub points: u32,
    pub values: u32,
}

#[repr(C)]
#[derive(Copy, Clone, Debug, bytemuck::Pod, bytemuck::Zeroable)]
pub(in super::super) struct PointKeyValue {
    pub hash: GeoHashRaw,
    pub ids_start: u32,
    pub ids_end: u32,
}

///
///   points_map
///  ┌─────────────────────────────────────────┐
///  │ (ABC, 10, 20)|(ABD, 20, 40)             │
///  └────────┬──┬──────────┬───┬──────────────┘
///           │  │          │   │
///    ┌──────┘  └────────┐ │   └───────────────────┐
///    │                  │ └───┐                   │
///    │                  │     │                   │
///  ┌─▼──────────────────▼─────▼───────────────────▼──────────┐
///  │ 1, 8, 10, 18, 129, 213, 12, 13, 14, 87, 99, 199         │
///  └─────────────────────────────────────────────────────────┘
///   points_map_ids
///
/// Mmap-backed immutable geo index.
///
/// On-disk state (`counts_per_hash.bin`, `points_map.bin`, `points_map_ids.bin`,
/// `deleted_mask.bin`, `point_to_values.*`, etc.) is written once during
/// [`Self::build`] and not mutated afterwards: `deleted_mask.bin` (legacy
/// `deleted.bin` on older segments) records only the points whose payload was
/// empty at build time.
///
/// Runtime deletions live in the in-memory `Storage::deleted` bitvec. They are
/// **not persisted** — [`Self::flusher`] is a no-op and [`Self::remove_point`]
/// only updates the in-memory bitvec. Callers must re-supply the authoritative
/// deletion set (typically `id_tracker.deleted_point_bitslice()`) via the
/// `deleted_points` argument to [`Self::open`] on reload.
pub struct OnDiskGeoIndex<S: UniversalRead = MmapFile> {
    pub(super) path: PathBuf,
    pub(in super::super) storage: Storage<S>,
    pub(super) points_values_count: usize,
    pub(super) max_values_per_point: usize,
    /// Whether the "no values" mask was read from the compact
    /// `deleted_mask.bin` or the legacy `deleted.bin`.
    pub(super) compact_deleted_mask: bool,
    /// Whether the pages were left on disk at open rather than populated.
    pub(super) cold: bool,
    pub(super) legacy_encoding: bool,
    /// Bounded in-memory overlay for legacy cold indexes that contain points at
    /// remapped upper boundaries (latitude 90 / longitude 180), avoiding loading
    /// the entire cold index into RAM.
    pub(super) legacy_overlay: Option<Box<LegacyBoundaryOverlay>>,
}

pub(super) struct LegacyBoundaryOverlay {
    /// Active point IDs with at least one remapped boundary value.
    pub(super) remapped_points: AHashSet<PointOffsetType>,
    /// New max-precision hashes -> active point IDs for all values of remapped points.
    pub(super) added_points: BTreeMap<GeoHash, Vec<PointOffsetType>>,
    /// Signed deltas (points_delta, values_delta) per prefix hash against on-disk counts.
    pub(super) counts_delta: AHashMap<GeoHash, (i64, i64)>,
    /// Per-point new max-precision hashes, used to update counts_delta on remove_point.
    pub(super) point_new_hashes: AHashMap<PointOffsetType, Vec<GeoHash>>,
}

impl LegacyBoundaryOverlay {
    pub(super) fn ram_usage_bytes(&self) -> usize {
        self.remapped_points.capacity() * size_of::<PointOffsetType>()
            + self.added_points.len() * (size_of::<GeoHash>() + size_of::<Vec<PointOffsetType>>())
            + self
                .added_points
                .values()
                .map(|v| v.capacity() * size_of::<PointOffsetType>())
                .sum::<usize>()
            + self.counts_delta.capacity() * (size_of::<GeoHash>() + size_of::<(i64, i64)>())
            + self.point_new_hashes.capacity()
                * (size_of::<PointOffsetType>() + size_of::<Vec<GeoHash>>())
            + self
                .point_new_hashes
                .values()
                .map(|v| v.capacity() * size_of::<GeoHash>())
                .sum::<usize>()
    }
}

pub(in super::super) struct Storage<S: UniversalRead = MmapFile> {
    /// Stores GeoHash, points count and values count.
    /// Sorted by geohash, so we binary search the region.
    pub(in super::super) counts_per_hash: TypedStorage<S, Counts>,
    /// Optional in-RAM block index over `counts_per_hash`: locating an entry
    /// costs one block read instead of `O(log n)` random reads. Absent on
    /// segments built before the sidecar file was introduced.
    pub(in super::super) counts_per_hash_block_index: Option<SortedBlockIndex<Counts>>,
    /// Stores GeoHash and associated range of offsets in the points_map_ids.
    /// Sorted by geohash, so we binary search the region.
    pub(in super::super) points_map: TypedStorage<S, PointKeyValue>,
    /// Optional in-RAM block index over `points_map`; see
    /// `counts_per_hash_block_index`.
    pub(in super::super) points_map_block_index: Option<SortedBlockIndex<PointKeyValue>>,
    /// A storage of associations between geo-hashes and point ids. (See the diagram above)
    pub(in super::super) points_map_ids: TypedStorage<S, PointOffsetType>,
    /// One-to-many mapping of the PointOffsetType to the GeoPoint.
    pub(in super::super) point_to_values: OnDiskPointToValues<GeoPoint, S>,
    /// In-memory deletion bitmap. Reconstructed at load time as the union of
    /// the build-time empty-payload mask read from disk and the segment-level
    /// deleted bitslice supplied by the id-tracker. Not persisted.
    pub(in super::super) deleted: DeletedBitVec,
}

impl<S: UniversalRead> Storage<S> {
    pub(crate) fn ram_usage_bytes(&self) -> usize {
        let Self {
            counts_per_hash,
            counts_per_hash_block_index,
            points_map,
            points_map_block_index,
            points_map_ids,
            point_to_values,
            deleted,
        } = self;

        counts_per_hash.ram_usage_bytes()
            + counts_per_hash_block_index
                .as_ref()
                .map_or(0, |index| index.ram_usage_bytes())
            + points_map.ram_usage_bytes()
            + points_map_block_index
                .as_ref()
                .map_or(0, |index| index.ram_usage_bytes())
            + points_map_ids.ram_usage_bytes()
            + point_to_values.ram_usage_bytes()
            + deleted.ram_usage_bytes()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct StoredGeoIndexStat {
    pub(super) points_values_count: usize,
    pub(super) max_values_per_point: usize,
    /// Older indexes folded the upper geographic boundaries into the opposite cells.
    #[serde(default)]
    pub(super) inner_upper_boundaries: bool,
}
