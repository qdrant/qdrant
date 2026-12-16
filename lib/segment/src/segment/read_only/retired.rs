use std::path::PathBuf;

use super::ReadOnlyVectorData;
use crate::index::UniversalReadExt;
use crate::index::field_index::ReadOnlyFieldIndex;

/// Components a config reload swapped out of a [`ReadOnlySegment`](super::ReadOnlySegment),
/// see [`apply_config_reload`](super::ReadOnlySegment::apply_config_reload).
///
/// Freeing them can be slow (large in-RAM indexes, unmapping files, removing
/// disk-cache mirror files), so they are handed back to be dropped once the
/// exclusive lock is released.
#[must_use = "drop the retired components after releasing the exclusive lock"]
pub struct RetiredComponents<S: UniversalReadExt + 'static> {
    pub vectors: Vec<ReadOnlyVectorData<S>>,
    pub field_indexes: Vec<ReadOnlyFieldIndex<S>>,
    /// Directories under the segment path that no component of the segment uses
    /// once the retired ones are dropped: those of vectors and field indexes the
    /// new config no longer has. A component reloaded in place of a retired one at
    /// the same directory keeps it off this list.
    pub unused_dirs: Vec<PathBuf>,
}

impl<S: UniversalReadExt + 'static> RetiredComponents<S> {
    /// Drop the retired components and return the directories they leave unused.
    pub fn release(self) -> Vec<PathBuf> {
        let Self {
            vectors,
            field_indexes,
            unused_dirs,
        } = self;
        drop(vectors);
        drop(field_indexes);
        unused_dirs
    }
}
