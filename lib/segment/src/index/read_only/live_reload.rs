use common::sorted_slice::SortedSlice;
use common::types::PointOffsetType;
use common::universal_io::{CachedReadFs, PreloadFuture, UniversalReadFs};

use super::VectorIndexReadEnum;
use crate::common::live_reload::LiveReload;
use crate::common::operation_error::OperationResult;
use crate::index::UniversalReadExt;

impl<S: UniversalReadExt> LiveReload for VectorIndexReadEnum<S> {
    type File = S;

    fn live_preload<Fs: CachedReadFs<File = S>>(
        &self,
        _fs: &Fs,
    ) -> OperationResult<Vec<PreloadFuture>> {
        // Nothing to stage: the persisted variants are immutable after build,
        // and the mutable-RAM sparse index ingests through the already-reloaded
        // vector storage.
        Ok(Vec::new())
    }

    fn apply_deletions(
        &mut self,
        _deleted_points: &SortedSlice<'_, PointOffsetType>,
    ) -> OperationResult<()> {
        // Deletions are served from the id tracker, nothing here tracks them
        Ok(())
    }

    /// No-op for the persisted variants: read-only vector indexes are immutable —
    /// the HNSW graph and the compressed sparse inverted indexes are built once,
    /// and plain has no index files at all. Deletions and newly appended points
    /// are served from the shared id-tracker and vector storage, which reload
    /// separately, so those indexes have no on-disk state to refresh.
    ///
    /// The mutable-RAM sparse index is the exception: it is rebuilt from the
    /// vector storage at open rather than loaded, so newly appended points must
    /// be folded into its inverted index to stay searchable. Deletions still
    /// need no index surgery — stale postings are filtered at search time via
    /// the deleted bitslices.
    fn live_reload<Fs: UniversalReadFs<File = S>>(
        &mut self,
        _fs: &Fs,
        _deleted_points: &SortedSlice<'_, PointOffsetType>,
        new_points: &SortedSlice<'_, PointOffsetType>,
    ) -> OperationResult<()> {
        match self {
            Self::SparseMutableRam(index) => index.live_reload(new_points),
            Self::Plain(_)
            | Self::Hnsw(_)
            | Self::Ladder(_)
            | Self::SparseCompressedImmutableRamF32(_)
            | Self::SparseCompressedImmutableRamF16(_)
            | Self::SparseCompressedImmutableRamU8(_)
            | Self::SparseCompressedStoredF32(_)
            | Self::SparseCompressedStoredF16(_)
            | Self::SparseCompressedStoredU8(_) => Ok(()),
        }
    }
}
