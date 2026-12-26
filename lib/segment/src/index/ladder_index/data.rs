use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

use common::generic_consts::Sequential;
use common::mmap::{Advice, AdviceSetting};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OpenOptions, Populate, ReadRange, UniversalRead, UniversalReadFs, read_whole_via,
};

use super::cells::{CellPoints, CellTable, Shape, cell_dirs};
use super::codes::Coder;
use super::config::{
    LADDER_CELLS_FILE, LADDER_CODER_FILE, LADDER_FINAL_BLOCKS_FILE, LADDER_FINAL_FILE,
    LADDER_FORMAT_VERSION, LADDER_LEAVES_FILE, LADDER_POINT_CODES_FILE, LADDER_RECORDS_FILE,
    LADDER_ROUTER_FILE, LadderConfig, PointMap,
};
use super::env::FinalNesting;
use super::final_code::{FinalCoder, MAX_FINAL_BITS, MIN_FINAL_BITS};
use super::final_order::{FinalOrder, SortedBlocks};
use super::router::Router;
use crate::common::operation_error::{OperationError, OperationResult};

/// An opened ladder index: the coders and the leaf table in RAM, the records in `S`.
pub struct LadderData<S: UniversalRead> {
    pub(super) config: LadderConfig,
    pub(super) coder: Coder,
    pub(super) final_coder: FinalCoder,
    /// First record of every leaf, and the record count after the last one.
    pub(super) leaf_offsets: Vec<u32>,
    /// Coded leaf centroids: what a search ranks the leaves by.
    pub(super) router: Router,
    /// The cells inside the leaves, if the index has them.
    pub(super) cells: Option<CellTable<S>>,
    /// Stage records by leaf.
    pub(super) records: S,
    /// Stage codes by point offset, after the place of the final record.
    pub(super) point_codes: S,
    /// The place of every point offset as [`LadderConfig::point_map`] says, and the same in RAM
    /// once a search needed it.
    point_map_file: S,
    point_map: OnceLock<Vec<u32>>,
    /// The points by cell, once a search needed them.
    cell_points: OnceLock<CellPoints>,
    /// Final records, by place.
    pub(super) finals: S,
    /// Where these places are not the offsets of the points.
    pub(super) sorted_blocks: SortedBlocks,
}

impl<S: UniversalRead> fmt::Debug for LadderData<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            config,
            coder: _,
            final_coder: _,
            leaf_offsets: _,
            router: _,
            cells: _,
            records: _,
            point_codes: _,
            point_map_file: _,
            point_map: _,
            cell_points: _,
            finals: _,
            sorted_blocks: _,
        } = self;
        f.debug_struct("LadderData")
            .field("config", config)
            .finish_non_exhaustive()
    }
}

/// Files read in pieces at search: opened cold.
fn records_open_options() -> OpenOptions {
    OpenOptions {
        writeable: false,
        need_sequential: false,
        populate: Populate::No,
        advice: AdviceSetting::Advice(Advice::Random),
    }
}

fn f32s(bytes: &[u8]) -> Vec<f32> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect()
}

impl<S: UniversalRead> LadderData<S> {
    /// Whether the vector index directory `path` holds a complete ladder index.
    pub fn exists(fs: &impl UniversalReadFs<File = S>, path: &Path) -> OperationResult<bool> {
        Ok(fs.exists(&LadderConfig::get_config_path(path))?)
    }

    /// Schedule background prefetch of the files [`Self::open`] reads whole. The records are
    /// opened cold and read in pieces.
    pub fn preopen(fs: &impl CachedReadFs<File = S>, path: &Path) -> OperationResult<()>
    where
        S: 'static,
    {
        fs.schedule_open(&LadderConfig::get_config_path(path), None, None);
        fs.schedule_open(&path.join(LADDER_CODER_FILE), None, None);
        fs.schedule_open(&path.join(LADDER_LEAVES_FILE), None, None);
        fs.schedule_open(&path.join(LADDER_ROUTER_FILE), None, None);
        CellTable::preopen(fs, &path.join(LADDER_CELLS_FILE))?;
        // Which of these files are there the config tells
        fs.schedule_open(&path.join(LADDER_FINAL_BLOCKS_FILE), None, None);
        for file in [
            LADDER_RECORDS_FILE,
            LADDER_POINT_CODES_FILE,
            PointMap::Leaves.file(),
            PointMap::Records.file(),
            LADDER_FINAL_FILE,
        ] {
            fs.schedule_open(&path.join(file), Some(records_open_options()), None);
        }
        Ok(())
    }

    pub fn open(fs: &impl UniversalReadFs<File = S>, path: &Path) -> OperationResult<Self> {
        let config_path = LadderConfig::get_config_path(path);
        let config = LadderConfig::load_universal(fs, &config_path)?.ok_or_else(|| {
            OperationError::service_error(format!("no ladder index at {}", path.display()))
        })?;
        if config.version != LADDER_FORMAT_VERSION {
            return Err(OperationError::service_error(format!(
                "ladder index at {} has format version {}, expected {LADDER_FORMAT_VERSION}",
                path.display(),
                config.version,
            )));
        }
        let LadderConfig {
            version: _,
            dim,
            indexed_vector_count: _,
            leaf_count,
            record_count,
            stored_dirs,
            stage_bytes,
            final_bits,
            final_nesting,
            final_code_bytes,
            final_slots,
            cell_count,
            point_map,
            final_order,
        } = config;

        let corrupted = |file: &str| {
            OperationError::service_error(format!(
                "ladder index file {file} at {} does not match its config",
                path.display(),
            ))
        };
        if stored_dirs != dim || !(MIN_FINAL_BITS..=MAX_FINAL_BITS).contains(&final_bits) {
            return Err(corrupted(LADDER_CODER_FILE));
        }

        // Coder: `dim` variances (f64), the mean, all `dim` directions (f32)
        let coder = read_whole_via(fs, path.join(LADDER_CODER_FILE), |bytes| {
            Ok(bytes.into_owned())
        })?;
        let eig_bytes = dim * size_of::<f64>();
        let mean_bytes = dim * size_of::<f32>();
        let dirs_bytes = stored_dirs * dim * size_of::<f32>();
        if coder.len() != eig_bytes + mean_bytes + dirs_bytes {
            return Err(corrupted(LADDER_CODER_FILE));
        }
        let eig: Vec<f64> = coder[..eig_bytes]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|chunk| f64::from_le_bytes(*chunk))
            .collect();
        let mean = f32s(&coder[eig_bytes..eig_bytes + mean_bytes]);
        let dirs = f32s(&coder[eig_bytes + mean_bytes..]);
        drop(coder);
        let coder = Coder::new(mean.clone(), &dirs, &eig);
        if (0..stage_bytes.len()).any(|stage| coder.bytes(stage) != stage_bytes[stage]) {
            return Err(corrupted(LADDER_CODER_FILE));
        }
        let stage_levels = match final_nesting {
            FinalNesting::InStageRecords => coder.levels(stage_bytes.len() - 1),
            FinalNesting::SelfContained => &[],
        };
        let final_coder = FinalCoder::new(mean, dirs, &eig, final_bits, stage_levels);
        if final_coder.code_bytes() != final_code_bytes {
            return Err(corrupted(LADDER_CODER_FILE));
        }

        let router = read_whole_via(fs, path.join(LADDER_ROUTER_FILE), |bytes| {
            Ok(bytes.into_owned())
        })?;
        let router = Router::from_hot_bytes(&router, dim, leaf_count, coder.tree())
            .map_err(OperationError::service_error)?;

        // Leaf table: `leaf_count + 1` record offsets (u32)
        let leaves = read_whole_via(fs, path.join(LADDER_LEAVES_FILE), |bytes| {
            Ok(bytes.into_owned())
        })?;
        let offsets_bytes = (leaf_count + 1) * size_of::<u32>();
        if leaves.len() != offsets_bytes {
            return Err(corrupted(LADDER_LEAVES_FILE));
        }
        let leaf_offsets: Vec<u32> = leaves[..offsets_bytes]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| u32::from_le_bytes(*chunk))
            .collect();
        drop(leaves);
        if !leaf_offsets.is_sorted() || leaf_offsets.last().copied() != Some(record_count as u32) {
            return Err(corrupted(LADDER_LEAVES_FILE));
        }

        let cells = if cell_count > 0 {
            let shape = Shape {
                dirs: cell_dirs(coder.coded()),
                cells: cell_count,
                leaf_offsets: &leaf_offsets,
            };
            let cells = CellTable::open(fs, &path.join(LADDER_CELLS_FILE), shape)?;
            Some(cells.ok_or_else(|| corrupted(LADDER_CELLS_FILE))?)
        } else {
            None
        };

        let open = |file: &str, bytes: usize| -> OperationResult<S> {
            let opened = fs.open(path.join(file), records_open_options(), Default::default())?;
            if opened.len::<u8>()? != bytes as u64 {
                return Err(corrupted(file));
            }
            Ok(opened)
        };
        let records = open(LADDER_RECORDS_FILE, record_count * config.record_bytes())?;
        let point_codes = open(
            LADDER_POINT_CODES_FILE,
            final_slots * config.point_code_bytes(),
        )?;
        let point_map_file = open(point_map.file(), final_slots * size_of::<u32>())?;
        let finals = open(LADDER_FINAL_FILE, final_slots * config.final_record_bytes())?;
        let sorted_blocks = match final_order {
            FinalOrder::Offsets => SortedBlocks::default(),
            FinalOrder::Places => {
                read_whole_via(fs, path.join(LADDER_FINAL_BLOCKS_FILE), |bytes| {
                    Ok(SortedBlocks::from_bytes(&bytes, final_slots))
                })?
                .ok_or_else(|| corrupted(LADDER_FINAL_BLOCKS_FILE))?
            }
        };

        Ok(Self {
            config,
            coder,
            final_coder,
            leaf_offsets,
            router,
            cells,
            records,
            point_codes,
            point_map_file,
            point_map: OnceLock::new(),
            cell_points: OnceLock::new(),
            finals,
            sorted_blocks,
        })
    }

    /// The place of every point offset, `u32::MAX` for an offset without a point. The first call
    /// reads the whole file, 4 bytes a point, and keeps it in RAM.
    fn point_map(&self) -> OperationResult<&[u32]> {
        if let Some(map) = self.point_map.get() {
            return Ok(map);
        }
        let bytes = self.config.final_slots * size_of::<u32>();
        let mut map = Vec::with_capacity(self.config.final_slots);
        self.point_map_file
            .read_batch::<Sequential, u8, (), OperationError>(
                [((), ReadRange::new(0, bytes as u64))],
                Sequential,
                |(), bytes| {
                    map.extend(
                        bytes
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|chunk| u32::from_le_bytes(*chunk)),
                    );
                    Ok(())
                },
            )?;
        Ok(self.point_map.get_or_init(|| map))
    }

    /// The own leaves of `points`, `None` for an offset without a point.
    pub(super) fn leaves_of(
        &self,
        points: &[PointOffsetType],
    ) -> OperationResult<impl Iterator<Item = Option<usize>>> {
        let map = self.point_map()?;
        Ok(points.iter().map(move |&id| {
            let place = map.get(id as usize).copied().filter(|&at| at != u32::MAX)?;
            Some(match self.config.point_map {
                PointMap::Leaves => place as usize,
                PointMap::Records => self.leaf_offsets.partition_point(|&first| first <= place) - 1,
            })
        }))
    }

    /// The own records of `points`. `None` if the index does not know them.
    pub(super) fn records_of_points(
        &self,
        points: &[PointOffsetType],
    ) -> OperationResult<Option<Vec<u32>>> {
        match self.config.point_map {
            PointMap::Leaves => Ok(None),
            PointMap::Records => {
                let map = self.point_map()?;
                let records = self.config.record_count as u32;
                Ok(Some(
                    points
                        .iter()
                        .filter_map(|&id| map.get(id as usize).copied())
                        .filter(|&record| record < records)
                        .collect(),
                ))
            }
        }
    }

    /// The points whose own records are in every cell. The first call reads the map of points and
    /// keeps both in RAM. `None` if the index does not know the records or has no cells.
    pub(super) fn cell_points(&self) -> OperationResult<Option<&CellPoints>> {
        let Some(table) = &self.cells else {
            return Ok(None);
        };
        match self.config.point_map {
            PointMap::Leaves => Ok(None),
            PointMap::Records => {
                let map = self.point_map()?;
                let points = self
                    .cell_points
                    .get_or_init(|| CellPoints::new(map, &table.cells));
                Ok(Some(points))
            }
        }
    }

    /// After a search: what the next ones may need is read in the background.
    pub(super) fn read_ahead(&self)
    where
        S: 'static,
    {
        if let Some(table) = &self.cells {
            table.read_rest();
        }
    }

    pub fn config(&self) -> &LadderConfig {
        &self.config
    }

    /// Heap bytes of the parts kept in RAM.
    pub fn ram_bytes(&self) -> usize {
        // The coders keep the directions, which dominate them: all for the final codes, the
        // coded ones for the stages
        (self.config.dim + self.coder.coded()) * self.config.dim * size_of::<f32>()
            + self.leaf_offsets.len() * size_of::<u32>()
            + self.router.ram_bytes()
            + self.cells.as_ref().map_or(0, CellTable::ram_bytes)
            + self.point_map.get().map_or(0, Vec::len) * size_of::<u32>()
            + self.cell_points.get().map_or(0, CellPoints::ram_bytes)
            + self.sorted_blocks.ram_bytes()
    }
}
