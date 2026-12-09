//! Preparing a reader's manifest for a partial snapshot, from the generations of both sides.

use segment::types::SeqNumberType;

use super::SnapshotManifest;
use crate::generations::{ShardGenerations, SyncKind};

#[cfg(test)]
mod tests;

impl SnapshotManifest {
    /// The reader's manifest, as the source compares it with its own files to build a partial
    /// snapshot.
    ///
    /// `self` is the reader's manifest. `source` and `source_version` are the source's
    /// generations and current version. The source sends every file whose version in the
    /// returned manifest is missing or older than its own, so the manifest must only claim files
    /// that the reader shares with the source:
    ///
    /// - Forward: the reader's files are all from history the source shares, kept as is.
    /// - Rewind: the reader's files above the fork point may hold updates the source doesn't
    ///   have, so they're removed, and the source sends its own.
    /// - Full: the reader shares no history with the source, so the manifest is empty, and the
    ///   source sends everything.
    ///
    /// A reader whose history is unknown, without generations or with an empty visible list,
    /// keeps its manifest as is, like before generations existed. Its sync is only as safe as
    /// the caller's choice of source. The returned [`SyncKind`] is `None` then.
    ///
    /// Filtering a filtered manifest again with the same source changes nothing.
    #[must_use]
    pub fn for_partial_snapshot(
        self,
        source: &ShardGenerations,
        source_version: SeqNumberType,
    ) -> (Option<SyncKind>, Self) {
        let reader_version = self.max_version();

        let Some(reader) = self.generations.as_ref() else {
            return (None, self);
        };

        if reader.visible(reader_version).generations().is_empty() {
            return (None, self);
        }

        let sync_kind = ShardGenerations::sync_kind(reader, reader_version, source, source_version);

        let manifest = match sync_kind {
            SyncKind::Forward { fork_point: _ } => self,
            SyncKind::Rewind { fork_point } => self.without_files_above(fork_point),
            SyncKind::Full => {
                let Self {
                    generations,
                    segments: _,
                } = self;

                Self {
                    generations,
                    segments: Default::default(),
                }
            }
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
}
