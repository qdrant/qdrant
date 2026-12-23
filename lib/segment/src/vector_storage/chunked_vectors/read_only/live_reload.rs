use std::path::Path;
use std::sync::atomic::Ordering;

use common::sorted_slice::SortedSlice;
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OkUnchanged, PreloadFuture, TypedStorage, UniversalRead, UniversalReadFs,
};
use futures::FutureExt;

use super::super::chunks::{chunk_name, chunk_open_options, list_chunk_files, read_chunks_from};
use super::ReadOnlyChunkedVectors;
use crate::common::live_reload::LiveReload;
use crate::common::operation_error::{OperationError, OperationResult};

/// Chunk handles opened by a reload, applied only once the new length is known
/// to be covered by them.
struct ReopenedChunks<S, T> {
    /// Chunks below this index are kept as they are.
    fresh_from: usize,
    /// Fresh handle for the chunk the previous length ends in, if it changed and its tail was
    /// not applied in place.
    watermark: Option<(usize, TypedStorage<S, T>)>,
    new_chunks: Vec<TypedStorage<S, T>>,
}

/// Reload sized from the id tracker delta rather than the status file.
///
/// The status file is replaced atomically at a fixed size, so a caching
/// filesystem can serve it newer than the chunk lengths of the listing snapshot
/// the reload is staged against. The id tracker is capped at that same
/// snapshot, and the writer publishes a point only after its data is durable,
/// so the snapshot chunks always cover what `new_points` refers to. Writers
/// that live reload supports never rewrite an existing offset, so the delta
/// covers all growth.
impl<T: bytemuck::Pod + Send, S: UniversalRead> LiveReload for ReadOnlyChunkedVectors<T, S> {
    type File = S;

    /// A watermark chunk the writer appended to keeps its handle if the backend can stage its
    /// tail on it, see [`stage_watermark_tail`](ReadOnlyChunkedVectors::stage_watermark_tail).
    /// Otherwise the reload opens a fresh handle for it.
    fn live_preload<Fs: CachedReadFs<File = S>>(
        &self,
        fs: &Fs,
    ) -> OperationResult<Vec<PreloadFuture>> {
        let num_files = list_chunk_files(fs, &self.directory)?.len();
        let last_chunk = self.watermark_chunk();
        let mut futs = Vec::new();
        self.watermark_staged.store(false, Ordering::Relaxed);

        let fresh_from = if last_chunk < self.chunks.len().min(num_files) {
            let path = chunk_name(&self.directory, last_chunk);
            match self.stage_watermark_tail(fs, &path)? {
                Some(fut) => {
                    futs.push(fut);
                    self.watermark_staged.store(true, Ordering::Relaxed);
                }
                None => fs.reschedule_open(
                    &path,
                    Some(chunk_open_options(self.advice, self.populate, false)),
                    None,
                ),
            }
            last_chunk + 1
        } else {
            last_chunk
        };

        // Prefetch the rest of the chunks the reload may open.
        for chunk_id in fresh_from..num_files {
            fs.schedule_open(
                &chunk_name(&self.directory, chunk_id),
                Some(chunk_open_options(self.advice, self.populate, false)),
                None,
            );
        }
        Ok(futs)
    }

    fn apply_deletions(
        &mut self,
        _deleted_points: &SortedSlice<'_, PointOffsetType>,
    ) -> OperationResult<()> {
        // Deletions are served from the id tracker, nothing here tracks them
        Ok(())
    }

    /// Grow the view to cover every offset in `new_points`, one vector per
    /// point offset.
    fn live_reload<Fs: UniversalReadFs<File = S>>(
        &mut self,
        fs: &Fs,
        _deleted_points: &SortedSlice<'_, PointOffsetType>,
        new_points: &SortedSlice<'_, PointOffsetType>,
    ) -> OperationResult<()> {
        match new_points.last() {
            Some(&last_point) => self.live_reload_to(fs, last_point as usize + 1),
            None => Ok(()),
        }
    }
}

impl<T: bytemuck::Pod + Send, S: UniversalRead> ReadOnlyChunkedVectors<T, S> {
    /// Grow the view to `new_len` vectors; a no-op when it already holds them.
    ///
    /// For storages not indexed by point offset, such as the inner vectors of a
    /// multivector storage, where the caller derives `new_len` from the
    /// published points. Staged by [`LiveReload::live_preload`].
    pub fn live_reload_to<Fs: UniversalReadFs<File = S>>(
        &mut self,
        fs: &Fs,
        new_len: usize,
    ) -> OperationResult<()> {
        if new_len <= self.len {
            return Ok(());
        }

        // The watermark chunk takes its staged tail in place, or gets a fresh handle.
        let watermark = if std::mem::take(self.watermark_staged.get_mut()) {
            let last_chunk = self.watermark_chunk();
            self.chunks[last_chunk].live_reload()?;
            None
        } else {
            self.reopen_watermark(fs)?
        };

        let reopened = self.reopen_chunks(fs, watermark)?;
        let capacity = self.capacity_with(&reopened)?;
        if capacity < new_len {
            return Err(OperationError::service_error(format!(
                "Chunked vectors in {} hold {capacity} vectors, but {new_len} are published",
                self.directory.display(),
            )));
        }

        self.apply(reopened, new_len);
        Ok(())
    }

    /// Stage the tail of the watermark chunk on its open handle, if the listing shows that the
    /// chunk grew and the backend can ([`UniversalRead::live_preload_tail`]).
    ///
    /// The tail starts at the published length, below which the vectors never change: a caching
    /// handle keeps the blocks it holds of them, and the rest of the chunk is fetched by the
    /// preload, before any reader asks for it. What the handle held past the published length is
    /// fetched again, since the writer replaces the vectors of a batch that failed.
    ///
    /// A chunk that did not grow is not an appended one: the preallocating writer fills its
    /// chunks in place, and a truncated chunk shrinks. Those keep getting a fresh handle.
    fn stage_watermark_tail<Fs: CachedReadFs<File = S>>(
        &self,
        fs: &Fs,
        path: &Path,
    ) -> OperationResult<Option<PreloadFuture>> {
        let chunk = &self.chunks[self.watermark_chunk()];
        let grew = match fs.cached_file_info(path) {
            Some(info) => info.size > chunk.inner.len::<u8>()?,
            None => false,
        };
        if !grew {
            return Ok(None);
        }
        let published = (self.len % self.config.chunk_size_vectors) * self.config.dim;
        let staged = chunk.live_preload_tail(published as u64, |path| fs.cached_file_info(path))?;
        Ok(staged.map(FutureExt::boxed))
    }

    /// First chunk that can have changed: the one the next append lands in.
    fn watermark_chunk(&self) -> usize {
        self.config.get_chunk_index(self.len)
    }

    /// Fresh handle for the watermark chunk, if it is held and changed.
    fn reopen_watermark<Fs: UniversalReadFs<File = S>>(
        &self,
        fs: &Fs,
    ) -> OperationResult<Option<(usize, TypedStorage<S, T>)>> {
        let last_chunk = self.watermark_chunk();
        if last_chunk >= self.chunks.len() {
            return Ok(None);
        }
        let fresh_chunk = TypedStorage::open(
            fs,
            &chunk_name(&self.directory, last_chunk),
            chunk_open_options(self.advice, self.populate, false),
            Default::default(),
        )
        .ok_unchanged()?;
        Ok(fresh_chunk.map(|chunk| (last_chunk, chunk)))
    }

    /// Open the chunks past the watermark one, which can have gained vectors, without touching
    /// `self`.
    fn reopen_chunks<Fs: UniversalReadFs<File = S>>(
        &self,
        fs: &Fs,
        watermark: Option<(usize, TypedStorage<S, T>)>,
    ) -> OperationResult<ReopenedChunks<S, T>> {
        let last_chunk = self.watermark_chunk();
        let fresh_from = if last_chunk < self.chunks.len() {
            last_chunk + 1
        } else {
            last_chunk
        };

        let new_chunks = read_chunks_from(
            fs,
            &self.directory,
            fresh_from,
            self.advice,
            self.populate,
            false,
        )?;

        Ok(ReopenedChunks {
            fresh_from,
            watermark,
            new_chunks,
        })
    }

    /// Vectors the chunks would hold once `reopened` is applied.
    fn capacity_with(&self, reopened: &ReopenedChunks<S, T>) -> OperationResult<usize> {
        let ReopenedChunks {
            fresh_from,
            watermark,
            new_chunks,
        } = reopened;

        let last_chunk = self.watermark_chunk();
        let watermark = watermark.as_ref().map(|(_, chunk)| chunk);
        let kept = self
            .chunks
            .get(last_chunk..*fresh_from)
            .unwrap_or_default()
            .iter()
            .map(|chunk| watermark.unwrap_or(chunk));

        chunks_capacity(
            last_chunk,
            self.config.chunk_size_vectors,
            self.config.dim,
            kept.chain(new_chunks),
        )
    }

    fn apply(&mut self, reopened: ReopenedChunks<S, T>, new_len: usize) {
        let ReopenedChunks {
            fresh_from,
            watermark,
            new_chunks,
        } = reopened;

        if let Some((idx, chunk)) = watermark {
            self.chunks[idx] = chunk;
        }
        self.chunks.truncate(fresh_from);
        self.chunks.extend(new_chunks);
        self.len = new_len;
    }
}

/// Vectors held contiguously by `chunks`, the chunks starting at `first_chunk`;
/// every chunk before it is full. Counting stops at the first chunk that is not
/// full, since a later one cannot extend a contiguous run past it.
pub(in crate::vector_storage::chunked_vectors) fn chunks_capacity<
    'a,
    S: UniversalRead + 'a,
    T: bytemuck::Pod + Send + 'a,
>(
    first_chunk: usize,
    chunk_size_vectors: usize,
    dim: usize,
    chunks: impl IntoIterator<Item = &'a TypedStorage<S, T>>,
) -> OperationResult<usize> {
    let mut capacity = first_chunk * chunk_size_vectors;
    for chunk in chunks {
        let held = (chunk.len()? as usize / dim).min(chunk_size_vectors);
        capacity += held;
        if held < chunk_size_vectors {
            break;
        }
    }
    Ok(capacity)
}
