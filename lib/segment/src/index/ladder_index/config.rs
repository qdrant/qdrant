use std::path::{Path, PathBuf};

use common::fs::atomic_save_json;
use common::universal_io::{OkNotFound, UniversalReadFs, read_json_via};
use serde::{Deserialize, Serialize};

use super::env::FinalNesting;
use super::final_order::FinalOrder;
use crate::common::operation_error::OperationResult;

/// Written last by a build, so its presence marks a complete ladder index.
pub const LADDER_CONFIG_FILE: &str = "ladder_config.json";
/// Variances, mean and the coded directions of the stage codes.
pub const LADDER_CODER_FILE: &str = "ladder_coder.bin";
/// First record of every leaf, and with [`PointsByLeaf::File`] then the first word of every leaf in
/// that file. Read whole at open.
pub const LADDER_LEAVES_FILE: &str = "ladder_leaves.bin";
/// Table of coded leaf centroids a search ranks the leaves by. Read whole at open.
pub const LADDER_ROUTER_FILE: &str = "ladder_router.bin";
/// Leaf centroids as the build computed them. Kept for diagnostics, not read by a search.
pub const LADDER_CENTROIDS_FILE: &str = "ladder_centroids.bin";
/// Stage records by leaf. Read by leaf at search.
pub const LADDER_RECORDS_FILE: &str = "ladder_records.bin";
/// Stage codes by point offset: what the leaf records hold, for a filter whose points lie in a
/// few runs of offsets. Read by point at search.
pub const LADDER_POINT_CODES_FILE: &str = "ladder_point_codes.bin";
/// Own leaf of every point offset, in an index with [`PointMap::Leaves`]. Read whole by the first
/// search that needs it, as the next one.
pub const LADDER_POINT_LEAVES_FILE: &str = "ladder_point_leaves.bin";
/// Place of the own record of every point offset, in an index with [`PointMap::Records`]: a search
/// with a listed filter picks the records it reads by it.
pub const LADDER_POINT_RECORDS_FILE: &str = "ladder_point_records.bin";
/// The points by leaf, see [`LeafPoints`](super::cells::LeafPoints): what a search with a filter reads
/// of the leaves near the query in place of a map of all points.
pub const LADDER_LEAF_POINTS_FILE: &str = "ladder_leaf_points.bin";
/// Table of the cells inside the leaves: an unfiltered search picks what it reads by them. Read
/// whole at open. Absent when the index was built without cells.
pub const LADDER_CELLS_FILE: &str = "ladder_cells.bin";
/// Final codes, external id and version of the points, in the order [`FinalOrder`] tells. Read by point
/// at search.
pub const LADDER_FINAL_FILE: &str = "ladder_final.bin";
/// The blocks of point offsets whose final records are not at them, in an index with
/// [`FinalOrder::Places`]. Read whole at open.
pub const LADDER_FINAL_BLOCKS_FILE: &str = "ladder_final_blocks.bin";

pub const LADDER_FORMAT_VERSION: u32 = 7;

/// Stages of the coder a record holds.
pub const RECORD_STAGES: usize = 2;
/// Bytes of the point offset a record starts with.
pub const RECORD_ID_BYTES: usize = size_of::<u32>();
/// Bytes of the place of a final record, before the stage codes of its point.
pub const PLACE_BYTES: usize = size_of::<u32>();
/// Bytes after the codes of a final record: the kind of the external id, the id, the version.
pub const FINAL_TAIL_BYTES: usize = 1 + size_of::<u128>() + size_of::<u64>();

/// What the index knows of the place of a point among the leaves.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PointMap {
    /// Its own leaf. Indexes built before the records were kept.
    #[default]
    Leaves,
    /// Its own record, which tells the leaf and the cell too.
    Records,
}

impl PointMap {
    /// The file with a `u32` per point offset, `u32::MAX` for an offset without a point.
    pub fn file(self) -> &'static str {
        match self {
            PointMap::Leaves => LADDER_POINT_LEAVES_FILE,
            PointMap::Records => LADDER_POINT_RECORDS_FILE,
        }
    }
}

/// Where a search finds the points of a leaf.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PointsByLeaf {
    /// In the map of all points. An index without cells, or built before there was a file.
    #[default]
    PointMap,
    /// In [`LADDER_LEAF_POINTS_FILE`].
    File,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct LadderConfig {
    pub version: u32,
    pub dim: usize,
    /// Points with records, not counting their copies.
    pub indexed_vector_count: usize,
    pub leaf_count: usize,
    /// Records of all leaves, copies included.
    pub record_count: usize,
    /// Directions stored in the coder file.
    pub stored_dirs: usize,
    /// Bytes of each stage in a record.
    pub stage_bytes: [usize; RECORD_STAGES],
    /// Bits of a direction in the final codes, those the stage records hold included.
    pub final_bits: usize,
    pub final_nesting: FinalNesting,
    /// Bytes of the bits of a point the final file stores.
    pub final_code_bytes: usize,
    /// Records of the final file: one per point offset of the storage at build.
    pub final_slots: usize,
    /// Cells of all leaves; 0 for an index without them.
    #[serde(default)]
    pub cell_count: usize,
    #[serde(default)]
    pub point_map: PointMap,
    #[serde(default)]
    pub points_by_leaf: PointsByLeaf,
    #[serde(default)]
    pub final_order: FinalOrder,
}

impl LadderConfig {
    pub fn get_config_path(path: &Path) -> PathBuf {
        path.join(LADDER_CONFIG_FILE)
    }

    pub fn record_bytes(&self) -> usize {
        RECORD_ID_BYTES + self.point_code_bytes()
    }

    /// Bytes of the stage codes of a point, with the place of its final record before them if it has
    /// one.
    pub fn point_code_bytes(&self) -> usize {
        self.place_bytes() + self.stage_bytes.iter().sum::<usize>()
    }

    /// Bytes before the stage codes of a point in the file of these.
    pub fn place_bytes(&self) -> usize {
        match self.final_order {
            FinalOrder::Offsets => 0,
            FinalOrder::Places => PLACE_BYTES,
        }
    }

    pub fn final_record_bytes(&self) -> usize {
        self.final_code_bytes + FINAL_TAIL_BYTES
    }

    pub fn load_universal<Fs: UniversalReadFs>(
        fs: &Fs,
        path: &Path,
    ) -> OperationResult<Option<Self>> {
        Ok(read_json_via(fs, path).ok_not_found()?)
    }

    pub fn save(&self, path: &Path) -> OperationResult<()> {
        Ok(atomic_save_json(path, self)?)
    }
}

/// Files of the ladder index `config` in the vector index directory `path`.
pub fn ladder_files(path: &Path, config: &LadderConfig) -> Vec<PathBuf> {
    let mut files = vec![
        path.join(LADDER_CONFIG_FILE),
        path.join(LADDER_CODER_FILE),
        path.join(LADDER_LEAVES_FILE),
        path.join(LADDER_ROUTER_FILE),
        path.join(LADDER_CENTROIDS_FILE),
        path.join(LADDER_RECORDS_FILE),
        path.join(LADDER_POINT_CODES_FILE),
        path.join(config.point_map.file()),
        path.join(LADDER_FINAL_FILE),
    ];
    if config.cell_count > 0 {
        files.push(path.join(LADDER_CELLS_FILE));
    }
    match config.points_by_leaf {
        PointsByLeaf::PointMap => (),
        PointsByLeaf::File => files.push(path.join(LADDER_LEAF_POINTS_FILE)),
    }
    match config.final_order {
        FinalOrder::Offsets => (),
        FinalOrder::Places => files.push(path.join(LADDER_FINAL_BLOCKS_FILE)),
    }
    files
}
