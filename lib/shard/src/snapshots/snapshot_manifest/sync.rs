//! Preparing a reader's manifest for a partial snapshot, from the generations of both sides.

use std::collections::HashMap;

use segment::types::SeqNumberType;

use super::SnapshotManifest;
use crate::generations::{ShardHistory, SyncKind};

#[cfg(test)]
mod tests;

impl SnapshotManifest {
    /// Keeps only the files of the reader's manifest that the reader shares with the source.
    ///
    /// `self` is the reader's manifest, and `source` is the source's history, see
    /// [`Self::history`]. The source sends every file whose version in the returned manifest is
    /// missing or older than its own, so the manifest must only claim files that the reader shares
    /// with the source:
    ///
    /// - Forward: the reader's files are all from history the source shares, kept as is.
    /// - Rewind: the reader's files above the fork point may hold updates the source doesn't
    ///   have, so they're removed, and the source sends its own.
    /// - Full: the reader shares no history with the source, so the manifest is empty, and the
    ///   source sends everything.
    ///
    /// A reader with no visible generations keeps its manifest as is, like before generations
    /// existed, and the returned [`SyncKind`] is `None`. The source then compares versions without
    /// checking history, which is correct only if the reader last synced from the source's
    /// history. A source with no visible generations shares none with the reader, so the sync is
    /// full.
    ///
    /// Filtering a filtered manifest again with the same source changes nothing.
    #[must_use]
    pub fn for_partial_snapshot(self, source: &ShardHistory) -> (Option<SyncKind>, Self) {
        let reader = self.history();

        if reader.generations.is_empty() {
            return (None, self);
        }

        let sync_kind = ShardHistory::sync_kind(&reader, source);

        let manifest = match sync_kind {
            SyncKind::Forward { fork_point: _ } => self,
            SyncKind::Rewind { fork_point } => self.without_files_above(fork_point),
            SyncKind::Full => self.without_any_files(),
        };

        (Some(sync_kind), manifest)
    }

    /// The manifest without the files whose versions are above `version`.
    ///
    /// Segments are kept, even without files: the source then sends all files it has for them.
    fn without_files_above(mut self, version: SeqNumberType) -> Self {
        for segment in self.segments.values_mut() {
            let segment_version = segment.segment_version;

            segment.file_versions.retain(|_, file_version| {
                file_version.or_segment_version(segment_version) <= version
            });
        }

        self
    }

    /// The manifest without any segments, so the source sends all of its files.
    fn without_any_files(self) -> Self {
        let Self {
            generations,
            segments: _,
        } = self;

        Self::new(generations, HashMap::new())
    }
}
