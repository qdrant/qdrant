use common::sorted_slice::SortedSlice;
use common::types::PointOffsetType;
use common::universal_io::{CachedReadFs, PreloadFuture, UniversalRead, UniversalReadFs};

use super::ReadOnlyChunkedMultiDenseVectorStorage;
use crate::common::live_reload::LiveReload;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::primitive::PrimitiveVectorElement;

impl<T: PrimitiveVectorElement, S: UniversalRead> LiveReload
    for ReadOnlyChunkedMultiDenseVectorStorage<T, S>
{
    type File = S;

    fn live_preload<Fs: CachedReadFs<File = S>>(
        &self,
        fs: &Fs,
    ) -> OperationResult<Vec<PreloadFuture>> {
        let mut futs = self.vectors.live_preload(fs)?;
        futs.extend(self.offsets.live_preload(fs)?);
        self.deleted.live_preload(fs)?;
        Ok(futs)
    }

    fn apply_deletions(
        &mut self,
        deleted_points: &SortedSlice<'_, PointOffsetType>,
    ) -> OperationResult<()> {
        self.vectors.apply_deletions(deleted_points)?;
        self.offsets.apply_deletions(deleted_points)?;
        self.deleted.insert_all(deleted_points);
        Ok(())
    }

    /// Reload the vectors and offsets, apply `deleted_points`, and fold in the
    /// persisted deletion of each appended offset — a live point may have a
    /// deleted vector slot recorded only on disk.
    fn live_reload<Fs: UniversalReadFs<File = S>>(
        &mut self,
        fs: &Fs,
        deleted_points: &SortedSlice<'_, PointOffsetType>,
        new_points: &SortedSlice<'_, PointOffsetType>,
    ) -> OperationResult<()> {
        // Offsets first: they say how many inner vectors the new points use.
        self.offsets.live_reload(fs, deleted_points, new_points)?;
        // The vectors must cover the furthest range any new point uses. The last
        // point's range is not enough: an empty slot (a point without this
        // vector) owns no vectors and is stored at offset 0, and a point grown
        // past its capacity is relocated past later points.
        let mut vectors_end = 0usize;
        self.offsets
            .for_each_in_batch(new_points, |_, offsets| {
                if let Some(offset) = offsets.first()
                    && offset.count > 0
                {
                    let end = offset.offset as usize + offset.count as usize;
                    vectors_end = vectors_end.max(end);
                }
            })
            .map_err(|err| {
                OperationError::service_error(format!(
                    "Offsets of published points are missing: {err}",
                ))
            })?;
        self.vectors.live_reload_to(fs, vectors_end)?;
        self.deleted.insert_all(deleted_points);
        self.deleted.reload_appended(fs, new_points)?;

        Ok(())
    }
}
