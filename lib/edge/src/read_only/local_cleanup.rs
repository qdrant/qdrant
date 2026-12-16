//! Removal of the local directories a follower no longer uses.
//!
//! A follower reading through a local mirror of the shard (e.g. a disk cache that keeps its
//! mirrors across opens) leaves the mirrors of everything it drops behind: nothing reopens the
//! files of a segment the leader removed, or of a field index or vector a config reload dropped.
//! [`LocalCleanup`] removes their directories from the mirror. It works on plain paths: the only
//! thing it assumes of the mirror is that the shard file `<shard path>/<rel>` is mirrored under
//! `<local root>/<rel>`.

use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};
use segment::index::UniversalReadExt;
use segment::segment::read_only::ReadOnlySegment;
use shard::files::SEGMENTS_PATH;
use uuid::Uuid;

use crate::read_only::ListedSegment;

type WeakSegment<S> = Weak<RwLock<ReadOnlySegment<S>>>;

/// Removes the local directories of the segments and components a follower dropped.
pub(crate) struct LocalCleanup<S: UniversalReadExt + 'static> {
    /// The local directory mirroring the shard root.
    local_root: PathBuf,
    /// Segments the follower dropped. A reader may still hold one, and its directory stays until
    /// the last one lets go.
    released_segments: Mutex<Vec<(Uuid, WeakSegment<S>)>>,
    /// Shard paths of the directories of dropped components, still to remove.
    unused_dirs: Mutex<Vec<PathBuf>>,
}

impl<S: UniversalReadExt + 'static> LocalCleanup<S> {
    pub(crate) fn new(local_root: PathBuf) -> Self {
        Self {
            local_root,
            released_segments: Mutex::default(),
            unused_dirs: Mutex::default(),
        }
    }

    /// Track segments the follower dropped, so their directories outlive no reader.
    pub(crate) fn segments_released(
        &self,
        segments: impl IntoIterator<Item = (Uuid, Arc<RwLock<ReadOnlySegment<S>>>)>,
    ) {
        let mut released = self.released_segments.lock();
        for (uuid, segment) in segments {
            released.push((uuid, Arc::downgrade(&segment)));
        }
    }

    /// Queue the directories of dropped components, as shard paths.
    pub(crate) fn components_released(&self, dirs: impl IntoIterator<Item = PathBuf>) {
        self.unused_dirs.lock().extend(dirs);
    }

    /// Remove the queued component directories, and every segment directory of the local mirror
    /// that is neither `listed`, nor `held` by the follower, nor still read: those of segments
    /// dropped by this follower as well as by an earlier process.
    ///
    /// Best effort: a failure is logged, and a component directory that failed is retried on the
    /// next call. Must not run concurrently with a load of new segments, which may be creating the
    /// directory of a segment `listed` and `held` do not show yet.
    pub(crate) fn remove_unused(
        &self,
        shard_path: &Path,
        listed: &HashMap<Uuid, ListedSegment>,
        held: &[Uuid],
    ) {
        self.remove_component_dirs(shard_path);
        self.remove_segment_dirs(listed, held);
    }

    fn remove_component_dirs(&self, shard_path: &Path) {
        let dirs = std::mem::take(&mut *self.unused_dirs.lock());
        let mut failed = Vec::new();
        for dir in dirs {
            let Ok(rel) = dir.strip_prefix(shard_path) else {
                log::warn!(
                    "not removing the local mirror of {}: outside the shard {}",
                    dir.display(),
                    shard_path.display(),
                );
                continue;
            };
            let local = self.local_root.join(rel);
            if let Err(err) = remove_dir_if_exists(&local) {
                log::warn!("cannot remove unused local dir {}: {err}", local.display());
                failed.push(dir);
            }
        }
        self.unused_dirs.lock().extend(failed);
    }

    fn remove_segment_dirs(&self, listed: &HashMap<Uuid, ListedSegment>, held: &[Uuid]) {
        let mut keep: HashSet<Uuid> = listed.keys().chain(held).copied().collect();
        {
            let mut released = self.released_segments.lock();
            released.retain(|(_, segment)| segment.strong_count() > 0);
            keep.extend(released.iter().map(|(uuid, _)| *uuid));
        }

        let segments_dir = self.local_root.join(SEGMENTS_PATH);
        let entries = match fs_err::read_dir(&segments_dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == ErrorKind::NotFound => return,
            Err(err) => {
                log::warn!("cannot list local segment dirs: {err}");
                return;
            }
        };
        for entry in entries {
            let path = match entry {
                Ok(entry) => entry.path(),
                Err(err) => {
                    log::warn!("cannot list local segment dirs: {err}");
                    return;
                }
            };
            // Leave alone whatever is not a segment directory.
            let Some(uuid) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| Uuid::parse_str(name).ok())
            else {
                continue;
            };
            if keep.contains(&uuid) || !path.is_dir() {
                continue;
            }
            if let Err(err) = remove_dir_if_exists(&path) {
                log::warn!("cannot remove local dir of segment {uuid}: {err}");
            }
        }
    }
}

fn remove_dir_if_exists(path: &Path) -> std::io::Result<()> {
    match fs_err::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}
