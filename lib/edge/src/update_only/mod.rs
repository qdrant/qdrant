//! Update-only shard: a batch writer over an edge-shard directory, the mirror
//! image of [`ReadOnlyEdgeShard`](crate::ReadOnlyEdgeShard). Its whole public
//! surface is [`apply_batch`].
//!
//! Built for the serverless updater's cost model — batches of many tiny
//! operations, remote per-file reads, no long-lived process:
//!
//! * a batch is folded before it is applied: a point is read at most once and
//!   written at most once, however many operations named it;
//! * writers are opened once, at shard open, next to the segments they resume
//!   from; the store components only on the first point actually stored. Every
//!   lookup is one batched pass per component over the whole point set;
//! * there is no WAL: a batch is durable when the storages are flushed;
//! * an upsert's `update_mode` is honored off the same lookup: whether a point
//!   exists is what locating it already answers, so `insert_only` costs
//!   nothing beyond a plain upsert — and less, since the points it rejects are
//!   never read. A conditional upsert carrying a real filter is rejected:
//!   evaluating one needs payload indexes the writer never fetches.
//!
//! Storage is append-only throughout. Updating a point appends it in full and
//! retires its old copy; a deletion writes no point data at all — it records
//! a retirement in the appendable segment's mappings log, or marks the
//! deleted-points bitmask of an immutable one. Every retirement carries the
//! batch version, the highest operation number in the batch, so followers can
//! tell when the copy that replaces a retired one is in view (see
//! [`delete_versions`](segment::id_tracker::delete_versions)).
//!
//! [`apply_batch`]: UpdateOnlyEdgeShard::apply_batch

mod apply;
mod batch;
mod checked_apply_error;
mod holder;
mod lifecycle;
pub(crate) mod locate;
mod metering;
#[cfg(test)]
mod metering_tests;
mod payload_index;
mod preview;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::universal_io::UniversalAppendFs;
use parking_lot::RwLock;
use rayon::ThreadPool;
use segment::id_tracker::IdTrackerRead as _;
use segment::id_tracker::delete_versions::DeleteVersioning;
use segment::segment::update_only::UpdateOnlySegmentEnum;
use segment::types::SegmentConfig;
use uuid::Uuid;

pub use self::apply::{PointApplyKind, PointApplyRecord, PointUsage, UpdateBatchOutcome};
pub use self::batch::{PointUpdates, UpdateBatchPlan};
pub use self::checked_apply_error::CheckedApplyError;
use self::holder::LookupSegmentHolder;
pub use self::metering::{UpdateBytes, UpdateMetering};
pub use self::payload_index::{PayloadIndexOutcome, UnlistedFiles, UnpublishFor, UnpublishOutcome};
pub use self::preview::{PointAction, PointCopy, PointPreview, UpdateBatchPreview};

/// A batch writer over the segments of one shard directory.
///
/// Compared to [`EdgeShard`](crate::EdgeShard), there is no WAL, no
/// optimizers, and no `EdgeConfig` — the write target's own segment config is
/// the only configuration a write needs.
pub struct UpdateOnlyEdgeShard<Fs: UniversalAppendFs> {
    path: PathBuf,
    /// Backend the segments were opened on; live-reloads their lookup
    /// halves after a batch writes to them.
    fs: Fs,
    segments: RwLock<LookupSegmentHolder<Fs>>,
    /// One writer per segment, opened at shard open from the state its
    /// [`LookupSegment`](segment::segment::update_only::LookupSegment)
    /// observed — which also decided whether the segment accepts appends or
    /// deletes only.
    writers: HashMap<Uuid, UpdateOnlySegmentEnum<Fs>>,
    /// Thread pool the per-segment work of a batch runs on: on a remote
    /// backend each segment's reads block on the network, so segments are
    /// visited in parallel.
    pool: Arc<ThreadPool>,
    /// Deferred-points threshold in KB, like the indexing threshold: an
    /// appendable segment's slots past it hold deferred points, invisible to
    /// readers until a rebuild indexes them. `None` writes as if every point
    /// were visible.
    deferred_threshold_kb: Option<usize>,
    /// Whether deletes are recorded with their batch version in the formats
    /// older readers cannot parse, see [`delete_versions`]. From the
    /// `versioned_deletes` feature flag.
    ///
    /// [`delete_versions`]: segment::id_tracker::delete_versions
    delete_versioning: DeleteVersioning,
}

/// One segment's schema, as reported by
/// [`UpdateOnlyEdgeShard::segment_configs`].
pub struct SegmentConfigInfo {
    pub uuid: Uuid,
    /// Whether this segment is the write target — the one every write in a
    /// batch is appended to.
    pub is_write_target: bool,
    pub config: SegmentConfig,
}

impl<Fs: UniversalAppendFs> UpdateOnlyEdgeShard<Fs> {
    /// The backend the segments are read from and written to, e.g. to inspect its IO statistics.
    pub fn fs(&self) -> &Fs {
        &self.fs
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of segments the writer has open.
    pub fn segments_count(&self) -> usize {
        self.segments.read().len()
    }

    /// Live points summed over every segment, deferred ones included. A point whose older copy
    /// stays live beside a deferred one, or after an interrupted move, counts once per copy.
    pub fn available_point_count(&self) -> usize {
        self.segments
            .read()
            .iter()
            .map(|(_, segment)| segment.read().id_tracker.borrow().available_point_count())
            .sum()
    }

    /// The append target; `None` when every appendable is claimed by a rebuild.
    /// Unchanged by [`Self::apply_batch`], so it identifies the segment that received its stores.
    pub fn write_target(&self) -> Option<Uuid> {
        self.segments.read().write_target_uuid()
    }

    /// Every segment's config, cloned out, with the write target marked.
    /// Order is unspecified. The write target's config is the schema a write
    /// must conform to: the named vectors a point carries, and their shapes.
    pub fn segment_configs(&self) -> Vec<SegmentConfigInfo> {
        let segments = self.segments.read();
        let write_target = segments.write_target_uuid();
        segments
            .iter()
            .map(|(uuid, segment)| SegmentConfigInfo {
                uuid,
                is_write_target: Some(uuid) == write_target,
                config: segment.read().segment_config.clone(),
            })
            .collect()
    }
}
