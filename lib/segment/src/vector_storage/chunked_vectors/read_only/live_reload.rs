use std::hash::{Hash as _, Hasher as _};

use common::sorted_slice::SortedSlice;
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, FileInfo, OkUnchanged, PreloadFuture, TypedStorage, UniversalRead,
    UniversalReadFs,
};
use futures::FutureExt as _;

use super::super::chunks::{chunk_name, chunk_open_options, list_chunk_files, read_chunks_from};
use super::super::config::{ChunkLayout, config_file, load_config};
use super::{ReadOnlyChunkedVectors, ReloadState};
use crate::common::live_reload::LiveReload;
use crate::common::operation_error::{OperationError, OperationResult};

/// Chunk handles opened by a reload, applied only once the new length is known
/// to be covered by them.
struct ReopenedChunks<S, T> {
    /// Chunks below this index are kept as they are.
    fresh_from: usize,
    /// Fresh handle for the chunk the previous length ends in, if it changed and was not grown
    /// in place.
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

    /// In an [append-only](ChunkLayout::AppendOnly) directory, a chunk the writer grew keeps its
    /// handle if the backend can stage the growth on it
    /// ([`UniversalRead::live_preload_growth`]): the blocks a caching handle holds survive the
    /// reload, and the appended vectors are fetched here, before any reader asks for them. Any
    /// other change to the chunk, another layout, or a backend that cannot, opens a fresh handle.
    fn live_preload<Fs: CachedReadFs<File = S>>(
        &self,
        fs: &Fs,
    ) -> OperationResult<Vec<PreloadFuture>> {
        let num_files = list_chunk_files(fs, &self.directory)?.len();
        let last_chunk = self.watermark_chunk();
        let mut futs = Vec::new();
        let mut reload = self.reload.lock();
        reload.grown_in_place = None;
        reload.refresh_layout(fs, &config_file(&self.directory))?;
        let append_only = reload.layout == ChunkLayout::AppendOnly;

        let fresh_from = if last_chunk < self.chunks.len().min(num_files) {
            let path = chunk_name(&self.directory, last_chunk);
            let chunk = &self.chunks[last_chunk];
            let grew = match fs.cached_file_info(&path) {
                Some(info) => info.size > chunk.inner.len::<u8>()?,
                None => false,
            };
            let staged = if append_only && grew {
                chunk.live_preload_growth(|path| fs.cached_file_info(path))?
            } else {
                None
            };
            match staged {
                Some(fut) => {
                    futs.push(fut.boxed());
                    reload.grown_in_place = Some(last_chunk);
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

        // Only a growth staged for the chunk the next append still lands in applies.
        let last_chunk = self.watermark_chunk();
        let grown_in_place = self.reload.get_mut().grown_in_place.take() == Some(last_chunk);
        if grown_in_place {
            self.chunks[last_chunk].live_reload()?;
        }

        let reopened = self.reopen_chunks(fs, grown_in_place)?;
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

    /// First chunk that can have changed: the one the next append lands in.
    fn watermark_chunk(&self) -> usize {
        self.config.get_chunk_index(self.len)
    }

    /// Open the chunks that can have gained vectors, without touching `self`. A watermark chunk
    /// already grown in place is kept.
    fn reopen_chunks<Fs: UniversalReadFs<File = S>>(
        &self,
        fs: &Fs,
        watermark_grown_in_place: bool,
    ) -> OperationResult<ReopenedChunks<S, T>> {
        let last_chunk = self.watermark_chunk();

        let (fresh_from, watermark) = if watermark_grown_in_place {
            (last_chunk + 1, None)
        } else if last_chunk < self.chunks.len() {
            let fresh_chunk = TypedStorage::open(
                fs,
                &chunk_name(&self.directory, last_chunk),
                chunk_open_options(self.advice, self.populate, false),
                Default::default(),
            )
            .ok_unchanged()?;
            (last_chunk + 1, fresh_chunk.map(|chunk| (last_chunk, chunk)))
        } else {
            (last_chunk, None)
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

impl ReloadState {
    /// Re-read the directory's layout if the config file's listing changed since it was last
    /// read: a small read, once per open and once per takeover.
    fn refresh_layout<Fs: CachedReadFs>(
        &mut self,
        fs: &Fs,
        config_path: &std::path::Path,
    ) -> OperationResult<()> {
        let Some(listed) = fs.cached_file_info(config_path) else {
            return Ok(());
        };
        let FileInfo {
            size,
            last_modified,
            etag,
        } = listed;
        let mut hasher = std::hash::DefaultHasher::new();
        (size, last_modified, etag).hash(&mut hasher);
        let fingerprint = hasher.finish();
        if self.config_listed == Some(fingerprint) {
            return Ok(());
        }
        if let Some(config) = load_config(fs, config_path)? {
            self.layout = config.layout;
        }
        self.config_listed = Some(fingerprint);
        Ok(())
    }
}
