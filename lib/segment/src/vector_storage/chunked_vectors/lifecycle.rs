use std::path::Path;

use common::mmap::AdviceSetting;
use common::universal_io::{
    OpenOptions, Populate, StoredStruct, UniversalKind, UniversalReadFs, UniversalWrite,
    UniversalWriteFs,
};

use super::ChunkedVectors;
use super::chunks::read_chunks;
use super::config::{ChunkLayout, Status, ensure_config, status_file};
use super::read_only::ReadOnlyChunkedVectors;
use super::read_only::live_reload::chunks_capacity;
use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};

impl<T, S> ChunkedVectors<T, S>
where
    T: bytemuck::Pod + Send,
    S: UniversalWrite + Send + 'static,
{
    pub fn storage_kind() -> UniversalKind {
        S::kind()
    }

    pub fn open(
        fs: S::Fs,
        directory: &Path,
        dim: usize,
        advice: AdviceSetting,
        populate: Populate,
    ) -> OperationResult<Self> {
        fs_err::create_dir_all(directory)?;
        let status_path = status_file(directory);
        if !fs.exists(&status_path)? {
            fs.create(&status_path, size_of::<Status>())?;
        }

        let status: StoredStruct<S, Status> = StoredStruct::open(
            &fs,
            status_path,
            OpenOptions {
                writeable: true,
                need_sequential: false,
                populate,
                advice: AdviceSetting::Global,
            },
            Default::default(),
        )?;

        let config = ensure_config::<T, _>(&fs, directory, dim, ChunkLayout::Preallocated)?;
        let chunks = read_chunks(&fs, directory, advice, populate, true)?;

        // Chunks are created at full size, so a status claiming more vectors than they hold is
        // corrupt, for example from a damaged snapshot
        let capacity = chunks_capacity(0, config.chunk_size_vectors, config.dim, &chunks)?;
        if status.len > capacity {
            return Err(OperationError::service_error(format!(
                "Chunked vectors status claims {} vectors, but its chunks hold {capacity}",
                status.len,
            )));
        }

        let layout = config.layout;
        let inner = ReadOnlyChunkedVectors {
            config,
            len: status.len,
            chunks,
            directory: directory.to_owned(),
            advice,
            populate,
            reload: parking_lot::Mutex::new(super::read_only::ReloadState::new(layout)),
        };
        Ok(Self { inner, status, fs })
    }

    pub fn flusher(&self) -> Flusher {
        Box::new({
            let status_flusher = self.status.flusher();
            let chunks_flushers: Vec<_> = self
                .inner
                .chunks
                .iter()
                .map(|chunk| chunk.flusher())
                .collect();
            move || {
                for flusher in chunks_flushers {
                    flusher()?;
                }
                status_flusher()?;
                Ok(())
            }
        })
    }
}
