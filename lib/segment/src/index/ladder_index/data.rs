use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

use common::mmap::{Advice, AdviceSetting};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OpenOptions, Populate, UniversalRead, UniversalReadFs, read_whole_via,
};

use super::cells::{CellTable, Column, LeafPoints, Shape, cell_dirs};
use super::codes::Coder;
use super::config::{
    LADDER_CELLS_FILE, LADDER_CODER_FILE, LADDER_FINAL_BLOCKS_FILE, LADDER_FINAL_FILE,
    LADDER_FORMAT_VERSION, LADDER_LEAF_POINTS_FILE, LADDER_LEAVES_FILE, LADDER_POINT_CODES_FILE,
    LADDER_RECORDS_FILE, LADDER_ROUTER_FILE, LadderConfig, PointMap, PointsByLeaf,
};
use super::env::{FinalNesting, RestOfCodes, cell_table_knobs};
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
    /// The place of every point offset as [`LadderConfig::point_map`] says, `u32::MAX` for an offset
    /// without a point.
    point_map: Column<S>,
    /// The points by leaf. In an index without a file of them, once a search needed them.
    leaf_points: OnceLock<LeafPoints<S>>,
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
            point_map: _,
            leaf_points: _,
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

fn u32s(bytes: &[u8]) -> impl Iterator<Item = u32> {
    let words = bytes.as_chunks::<4>().0.iter();
    words.map(|word| u32::from_le_bytes(*word))
}

/// The place of the point offset `id` in the bytes of the map, if there is a point.
fn place_of(map: &[[u8; 4]], id: PointOffsetType) -> Option<u32> {
    map.get(id as usize)
        .map(|place| u32::from_le_bytes(*place))
        .filter(|&place| place != u32::MAX)
}

/// How a search learns the records of the points of a filter.
pub(super) enum RecordsOfPoints {
    /// These are they, in no order.
    Known(Vec<u32>),
    /// From the points of the leaves near the query.
    ByLeaf,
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
            LADDER_LEAF_POINTS_FILE,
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
            points_by_leaf,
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

        // Leaf table: `leaf_count + 1` record offsets (u32), and as many for the points by leaf
        let leaves = read_whole_via(fs, path.join(LADDER_LEAVES_FILE), |bytes| {
            Ok(bytes.into_owned())
        })?;
        let offsets_bytes = (leaf_count + 1) * size_of::<u32>();
        let tables = match points_by_leaf {
            PointsByLeaf::PointMap => 1,
            PointsByLeaf::File => 2,
        };
        if leaves.len() != tables * offsets_bytes {
            return Err(corrupted(LADDER_LEAVES_FILE));
        }
        let mut leaf_offsets: Vec<u32> = u32s(&leaves).collect();
        let first_words = leaf_offsets.split_off(leaf_count + 1);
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
        let knobs = cell_table_knobs();
        let word = LeafPoints::<S>::word_bytes();
        let point_map = Column::stored(
            open(point_map.file(), final_slots * word)?,
            0..final_slots * word,
            word,
            &knobs,
        );
        let leaf_points = match points_by_leaf {
            PointsByLeaf::PointMap => OnceLock::new(),
            PointsByLeaf::File => {
                let bytes = first_words.last().map_or(0, |&end| end as usize * word);
                if !first_words.is_sorted() {
                    return Err(corrupted(LADDER_LEAVES_FILE));
                }
                let file = open(LADDER_LEAF_POINTS_FILE, bytes)?;
                let words = Column::stored(file, 0..bytes, word, &knobs);
                OnceLock::from(LeafPoints::new(first_words, words))
            }
        };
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
            point_map,
            leaf_points,
            finals,
            sorted_blocks,
        })
    }

    /// The own leaves of `points`, `None` for an offset without a point. The first call reads the map
    /// of all points, 4 bytes each, and keeps it in RAM.
    pub(super) fn leaves_of(
        &self,
        points: &[PointOffsetType],
    ) -> OperationResult<impl Iterator<Item = Option<usize>>> {
        let (map, _) = self.point_map.whole()?.as_chunks();
        Ok(points.iter().map(move |&id| {
            let place = place_of(map, id)?;
            Some(match self.config.point_map {
                PointMap::Leaves => place as usize,
                PointMap::Records => self.leaf_offsets.partition_point(|&first| first <= place) - 1,
            })
        }))
    }

    /// How a search learns the own records of `points`. `None` if the index does not know them.
    ///
    /// The map of all points tells at once, when it is in RAM. Until then the searches read the points
    /// of the leaves near them, and the map only if that is not enough.
    pub(super) fn records_of_points(
        &self,
        points: &[PointOffsetType],
    ) -> OperationResult<Option<RecordsOfPoints>> {
        match self.config.point_map {
            PointMap::Leaves => return Ok(None),
            PointMap::Records => {}
        }
        match (self.point_map.in_ram_now(), self.config.points_by_leaf) {
            (Some(_), PointsByLeaf::PointMap | PointsByLeaf::File)
            | (None, PointsByLeaf::PointMap) => {
                let records = self.all_records_of(points.iter().copied())?;
                Ok(Some(RecordsOfPoints::Known(records)))
            }
            (None, PointsByLeaf::File) => {
                self.point_map.will_be_needed();
                Ok(Some(RecordsOfPoints::ByLeaf))
            }
        }
    }

    /// The own records of `points` in an index that knows them. The first call reads the map of all
    /// points, 4 bytes each, and keeps it in RAM.
    pub(super) fn all_records_of(
        &self,
        points: impl Iterator<Item = PointOffsetType>,
    ) -> OperationResult<Vec<u32>> {
        let (map, _) = self.point_map.whole()?.as_chunks();
        let records = self.config.record_count as u32;
        let places = points.filter_map(|id| place_of(map, id));
        Ok(places.filter(|&record| record < records).collect())
    }

    /// The points whose own records are in every leaf. `None` if the index does not know the records or
    /// has no cells. In an index without a file of them the first call reads the map of all points.
    pub(super) fn leaf_points(&self) -> OperationResult<Option<&LeafPoints<S>>> {
        if self.cells.is_none() {
            return Ok(None);
        }
        if let Some(points) = self.leaf_points.get() {
            return Ok(Some(points));
        }
        match self.config.point_map {
            PointMap::Leaves => Ok(None),
            PointMap::Records => {
                let records = u32s(self.point_map.whole()?);
                let points = self
                    .leaf_points
                    .get_or_init(|| LeafPoints::from_records(records, &self.leaf_offsets));
                Ok(Some(points))
            }
        }
    }

    /// After a search: what the next ones may need is read in the background.
    pub(super) fn read_ahead(&self)
    where
        S: 'static,
    {
        match cell_table_knobs().rest {
            RestOfCodes::InBackground => {}
            RestOfCodes::Never => return,
        }
        if let Some(table) = &self.cells {
            table.read_rest();
        }
        if let Some(points) = self.leaf_points.get() {
            points.read_rest();
        }
        self.point_map.read_rest();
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
            + self.point_map.ram_bytes()
            + self.leaf_points.get().map_or(0, LeafPoints::ram_bytes)
            + self.sorted_blocks.ram_bytes()
    }
}
