//! The layout of a launch: what it uploads (slab ids, job descriptors, tiles, parameters), and
//! the counts the size of every launch buffer follows from.

use common::types::PointOffsetType;

use super::kernels::{Binding, Tile};
use super::launch::LaunchJob;
use super::vectors::{OTHER_STORAGE_BINDINGS, VALUE_BYTES};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::vector_storage::matrix_scorer::MatrixCols;

/// Words per job in the jobs buffer: first slab row of the rows, rows, first slab row of the
/// columns, columns, first partial slot, first result row, whether a row skips its own position
/// (1 for `Rows`), 0. As `Job` in `pipnn_common.comp`.
pub(super) const JOB_WORDS: usize = 8;
/// Words per tile: job, row tile, column tile, 0.
const TILE_WORDS: usize = 4;
/// Slab rows, tiles, result rows, where the jobs of the result rows start in the jobs buffer.
const PARAMS_WORDS: usize = 4;
/// The least a launch buffer holds: `gpu::Buffer::new` rejects 0 bytes.
pub(super) const MIN_BUFFER_BYTES: u64 = 16;

/// Which side of a job its columns are.
#[derive(Clone, Copy, Debug)]
pub(super) enum JobKind {
    /// Its rows: the columns are the rows' slab rows, and a row skips its own position.
    Rows,
    /// Other points, gathered into the slab after the rows.
    Other,
}

/// What a job adds to a launch.
#[derive(Clone, Copy, Debug)]
pub(super) struct JobShape {
    pub rows: usize,
    pub cols: usize,
    pub kind: JobKind,
}

impl JobShape {
    pub fn of(job: &LaunchJob<'_>) -> Self {
        let rows = job.rows.len();
        match job.cols {
            MatrixCols::Rows => Self {
                rows,
                cols: rows,
                kind: JobKind::Rows,
            },
            MatrixCols::Other(cols) => Self {
                rows,
                cols: cols.len(),
                kind: JobKind::Other,
            },
        }
    }
}

/// Where a launch buffer has a host-visible twin of its size.
pub(super) enum HostMirror {
    None,
    /// A staging buffer the launch's data is uploaded through.
    Upload,
    /// A buffer the results are copied into to be read on the host.
    Download,
}

impl HostMirror {
    pub fn of(binding: Binding) -> Self {
        match binding {
            Binding::SlabIds | Binding::Jobs | Binding::Tiles | Binding::Params => Self::Upload,
            Binding::ResultScores | Binding::ResultCols => Self::Download,
            Binding::Values
            | Binding::Slab
            | Binding::SlabValues
            | Binding::PartialScores
            | Binding::PartialCols => Self::None,
        }
    }
}

/// The bytes of a launch buffer of `bytes` and of its host-visible twins, if it has any: one
/// for an upload, two for a download, since the picks of a launch keep theirs while the next
/// launch of the call runs.
pub(super) fn with_host_mirror(binding: Binding, bytes: u64) -> u64 {
    match HostMirror::of(binding) {
        HostMirror::None => bytes,
        HostMirror::Upload => bytes.saturating_mul(2),
        HostMirror::Download => bytes.saturating_mul(3),
    }
}

/// What the buffers of a launch hold.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct LaunchCounts {
    pub jobs: usize,
    /// Rows of the slab: each job's rows, and the columns of an `Other` job.
    pub slab_rows: usize,
    /// Rows of the result: each job's rows.
    pub result_rows: usize,
    pub tiles: usize,
    /// `k` per (row, column tile) of each job.
    pub partial_slots: usize,
    /// Rows the slab is allocated past `slab_rows`, see `Tile::slab_pad_rows`.
    pub slab_pad_rows: usize,
}

impl LaunchCounts {
    pub fn of_jobs(jobs: &[LaunchJob<'_>], tile: Tile, k: usize) -> Self {
        let mut counts = Self::default();
        for job in jobs {
            counts.add(JobShape::of(job), tile, k);
        }
        counts
    }

    pub fn of_job(shape: JobShape, tile: Tile, k: usize) -> Self {
        let mut counts = Self::default();
        counts.add(shape, tile, k);
        counts
    }

    fn add(&mut self, shape: JobShape, tile: Tile, k: usize) {
        let JobShape { rows, cols, kind } = shape;
        self.slab_pad_rows = self.slab_pad_rows.max(tile.slab_pad_rows());
        let slab_cols = match kind {
            JobKind::Rows => 0,
            JobKind::Other => cols,
        };
        let col_tiles = cols.div_ceil(tile.cols());
        self.jobs += 1;
        self.slab_rows = self
            .slab_rows
            .saturating_add(rows)
            .saturating_add(slab_cols);
        self.result_rows = self.result_rows.saturating_add(rows);
        self.tiles = self
            .tiles
            .saturating_add(rows.div_ceil(tile.rows()).saturating_mul(col_tiles));
        self.partial_slots = self
            .partial_slots
            .saturating_add(rows.saturating_mul(col_tiles).saturating_mul(k));
    }

    /// Bytes of the launch buffer at `binding` (`None` for the vectors' values, which aren't
    /// one), for rows of `row_bytes` and `k` picks per row.
    pub fn bytes(&self, binding: Binding, row_bytes: usize, k: usize) -> Option<u64> {
        let word = size_of::<u32>() as u64;
        let times = |count: usize, per: u64| (count as u64).saturating_mul(per);
        let bytes = match binding {
            Binding::Values => return None,
            Binding::SlabIds => times(self.slab_rows, word),
            Binding::SlabValues => times(self.slab_rows, VALUE_BYTES as u64),
            Binding::Slab => times(
                self.slab_rows.saturating_add(self.slab_pad_rows),
                row_bytes as u64,
            ),
            Binding::Jobs => times(self.jobs, JOB_WORDS as u64 * word)
                .saturating_add(times(self.result_rows, word)),
            Binding::Tiles => times(self.tiles, TILE_WORDS as u64 * word),
            Binding::PartialScores | Binding::PartialCols => times(self.partial_slots, word),
            Binding::ResultScores | Binding::ResultCols => {
                times(self.result_rows, (k as u64).saturating_mul(word))
            }
            Binding::Params => PARAMS_WORDS as u64 * word,
        };
        Some(bytes.max(MIN_BUFFER_BYTES))
    }

    /// Bytes of every launch buffer and of their host-visible twins.
    pub fn total_bytes(&self, row_bytes: usize, k: usize) -> u64 {
        BufferBytes::of_counts(self, row_bytes, k).total()
    }
}

/// Bytes of each launch buffer, by binding: `None` for the vectors' values, which aren't one.
#[derive(Clone, Copy, Debug)]
pub(super) struct BufferBytes([Option<u64>; OTHER_STORAGE_BINDINGS]);

impl BufferBytes {
    /// The bytes `bytes` gives each binding.
    pub fn new(bytes: impl FnMut(Binding) -> Option<u64>) -> Self {
        Self(Binding::ALL.map(bytes))
    }

    /// The buffers a launch of `counts` needs, for rows of `row_bytes` and `k` picks per row.
    pub fn of_counts(counts: &LaunchCounts, row_bytes: usize, k: usize) -> Self {
        Self::new(|binding| counts.bytes(binding, row_bytes, k))
    }

    pub fn get(&self, binding: Binding) -> Option<u64> {
        self.0[binding.index()]
    }

    /// Each buffer the larger of the two.
    #[must_use]
    pub fn max(self, other: Self) -> Self {
        Self(Binding::ALL.map(|binding| self.get(binding).max(other.get(binding))))
    }

    /// Bytes of every buffer and of their host-visible twins.
    pub fn total(&self) -> u64 {
        Binding::ALL
            .into_iter()
            .filter_map(|binding| Some(with_host_mirror(binding, self.get(binding)?)))
            .fold(0, u64::saturating_add)
    }
}

/// What a launch uploads, as the kernels read it.
pub(super) struct LaunchData {
    slab_ids: Vec<PointOffsetType>,
    /// `JOB_WORDS` per job, then the job of each result row.
    jobs: Vec<u32>,
    tiles: Vec<u32>,
    params: [u32; PARAMS_WORDS],
}

impl LaunchData {
    /// The data of `jobs`, whose points must be below `points`.
    pub fn new(
        jobs: &[LaunchJob<'_>],
        tile: Tile,
        k: usize,
        points: usize,
    ) -> OperationResult<Self> {
        let counts = LaunchCounts::of_jobs(jobs, tile, k);
        let mut slab_ids = Vec::with_capacity(counts.slab_rows);
        let mut job_words = Vec::with_capacity(jobs.len() * JOB_WORDS + counts.result_rows);
        let mut tiles = Vec::with_capacity(counts.tiles * TILE_WORDS);
        // The launch up to the job at hand
        let mut before = LaunchCounts::default();
        for (index, job) in jobs.iter().enumerate() {
            let shape = JobShape::of(job);
            let slab_row = slab_ids.len();
            slab_ids.extend_from_slice(job.rows);
            let (slab_col, skip_self) = match job.cols {
                MatrixCols::Rows => (slab_row, 1),
                MatrixCols::Other(cols) => {
                    slab_ids.extend_from_slice(cols);
                    (slab_row + shape.rows, 0)
                }
            };
            let col_tiles = shape.cols.div_ceil(tile.cols());
            for row_tile in 0..shape.rows.div_ceil(tile.rows()) {
                for col_tile in 0..col_tiles {
                    tiles.extend([word(index)?, word(row_tile)?, word(col_tile)?, 0]);
                }
            }
            job_words.extend([
                word(slab_row)?,
                word(shape.rows)?,
                word(slab_col)?,
                word(shape.cols)?,
                word(before.partial_slots)?,
                word(before.result_rows)?,
                skip_self,
                0,
            ]);
            before.add(shape, tile, k);
        }
        if let Some(&id) = slab_ids.iter().find(|&&id| id as usize >= points) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: point {id} of a launch is past the {points} stored vectors",
            )));
        }
        let row_jobs_at = word(job_words.len())?;
        for (index, job) in jobs.iter().enumerate() {
            let index = word(index)?;
            job_words.extend(std::iter::repeat_n(index, job.rows.len()));
        }
        let params = [
            word(counts.slab_rows)?,
            word(counts.tiles)?,
            word(counts.result_rows)?,
            row_jobs_at,
        ];
        Ok(Self {
            slab_ids,
            jobs: job_words,
            tiles,
            params,
        })
    }

    /// What the launch uploads into the buffer at `binding`, if anything.
    pub fn upload(&self, binding: Binding) -> Option<&[u32]> {
        match binding {
            Binding::SlabIds => Some(&self.slab_ids),
            Binding::Jobs => Some(&self.jobs),
            Binding::Tiles => Some(&self.tiles),
            Binding::Params => Some(&self.params),
            Binding::Values
            | Binding::Slab
            | Binding::SlabValues
            | Binding::PartialScores
            | Binding::PartialCols
            | Binding::ResultScores
            | Binding::ResultCols => None,
        }
    }
}

/// A count or offset as a 32-bit word of a buffer.
pub(super) fn word(value: usize) -> OperationResult<u32> {
    u32::try_from(value).map_err(|_| {
        OperationError::service_error(format!("GPU PiPNN: {value} exceeds a 32-bit word"))
    })
}
