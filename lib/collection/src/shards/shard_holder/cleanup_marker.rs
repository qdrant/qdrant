//! Marker file that tells a local shard holds points outside its hash ring, and must be cleaned.
//!
//! An aborted scale-down leaves copies of the leaving shard in the shards that stay. The abort
//! only writes this marker. A cleanup triggered later deletes the copies, then removes the marker.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::replica_set::stray_points_tracker::StrayPointsTracker;

const CLEANUP_MARKER_FILE: &str = "cleanup_marker.json";

#[derive(Serialize, Deserialize)]
struct Marker {
    /// New on every write, so a cleanup only removes the marker it cleaned for
    id: Uuid,
}

/// Whether a transfer target must be marked for cleanup, because its source is marked
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferCleanup {
    Required,
    NotRequired,
}

impl TransferCleanup {
    pub fn from_flag(cleanup_required: Option<bool>) -> Self {
        match cleanup_required {
            Some(true) => Self::Required,
            Some(false) | None => Self::NotRequired,
        }
    }

    pub fn as_flag(self) -> bool {
        match self {
            Self::Required => true,
            Self::NotRequired => false,
        }
    }
}

/// Writes and removes the cleanup markers of a collection
///
/// Writing a marker doesn't start a cleanup. The caller triggers it once the shard may be cleaned,
/// see `Collection::trigger_marker_cleanup`.
#[derive(Default)]
pub struct CleanupMarkers {
    /// Serializes writing and removing markers of this collection
    lock: parking_lot::Mutex<()>,
}

impl CleanupMarkers {
    /// Mark the local shard of `replica_set` for cleanup, replacing an existing marker
    pub fn mark(&self, replica_set: &ShardReplicaSet) -> CollectionResult<Uuid> {
        self.mark_path(&replica_set.shard_path, &replica_set.stray_points)
    }

    /// Write the marker, then count it in `stray_points`
    ///
    /// Counted under the lock `unmark` takes, so no cleanup removes a marker before a snapshot can
    /// see it was written.
    fn mark_path(
        &self,
        shard_path: &Path,
        stray_points: &StrayPointsTracker,
    ) -> CollectionResult<Uuid> {
        let id = Uuid::new_v4();
        let _guard = self.lock.lock();
        common::fs::atomic_save_json(&marker_path(shard_path), &Marker { id }).map_err(|err| {
            CollectionError::service_error(format!(
                "Failed to write cleanup marker in {}: {err}",
                shard_path.display(),
            ))
        })?;
        stray_points.marker_written();
        Ok(id)
    }

    /// Id of the current marker, `None` if the shard is not marked
    ///
    /// An unreadable marker counts as marked, so it gets cleaned and replaced.
    pub fn read(&self, shard_path: &Path) -> Option<Uuid> {
        read_marker(shard_path)
    }

    /// Remove the marker, only if it still has the given `id`
    ///
    /// Returns `false` if the shard was marked again in the meantime.
    pub fn unmark(&self, shard_path: &Path, id: Uuid) -> CollectionResult<bool> {
        let _guard = self.lock.lock();
        if self.read(shard_path) != Some(id) {
            return Ok(false);
        }
        match fs_err::remove_file(marker_path(shard_path)) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(true),
            Err(err) => Err(CollectionError::service_error(format!(
                "Failed to remove cleanup marker in {}: {err}",
                shard_path.display(),
            ))),
        }
    }
}

fn marker_path(shard_path: &Path) -> PathBuf {
    shard_path.join(CLEANUP_MARKER_FILE)
}

/// Id of the marker in `shard_path`, `None` if there is none
///
/// An unreadable marker counts as marked, so it gets cleaned and replaced.
pub(crate) fn read_marker(shard_path: &Path) -> Option<Uuid> {
    let path = marker_path(shard_path);
    match common::fs::read_json::<Marker>(&path) {
        Ok(marker) => Some(marker.id),
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => {
            log::warn!("Failed to read cleanup marker {}: {err}", path.display());
            Some(Uuid::nil())
        }
    }
}

/// A marker to put in the snapshot of a marked shard, with its path inside the shard snapshot
///
/// The snapshot holds the shard's stray points, so the shard it is restored into must be
/// cleaned too.
pub(crate) fn snapshot_marker() -> CollectionResult<(Vec<u8>, &'static Path)> {
    let marker = serde_json::to_vec(&Marker { id: Uuid::new_v4() }).map_err(|err| {
        CollectionError::service_error(format!("Failed to serialize cleanup marker: {err}"))
    })?;
    Ok((marker, Path::new(CLEANUP_MARKER_FILE)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mark_and_unmark() {
        let dir = tempfile::tempdir().unwrap();
        let markers = CleanupMarkers::default();
        let stray_points = StrayPointsTracker::default();
        assert_eq!(markers.read(dir.path()), None);

        // A snapshot that started before the shard was marked must see the marker
        let watch = stray_points.watch(dir.path());
        let first = markers.mark_path(dir.path(), &stray_points).unwrap();
        assert_eq!(markers.read(dir.path()), Some(first));
        assert!(watch.may_hold_stray_points());

        // Marking again during a cleanup must keep the new marker
        let second = markers.mark_path(dir.path(), &stray_points).unwrap();
        assert!(!markers.unmark(dir.path(), first).unwrap());
        assert_eq!(markers.read(dir.path()), Some(second));

        assert!(markers.unmark(dir.path(), second).unwrap());
        assert_eq!(markers.read(dir.path()), None);
    }

    #[test]
    fn test_unreadable_marker_counts_as_marked() {
        let dir = tempfile::tempdir().unwrap();
        let markers = CleanupMarkers::default();
        fs_err::write(marker_path(dir.path()), b"not json").unwrap();
        assert_eq!(markers.read(dir.path()), Some(Uuid::nil()));
        assert!(markers.unmark(dir.path(), Uuid::nil()).unwrap());
        assert_eq!(markers.read(dir.path()), None);
    }
}
