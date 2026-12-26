use std::path::{Path, PathBuf};

use common::fs::atomic_save_json;
use common::universal_io::{OkNotFound, UniversalReadFs, read_json_via};
use serde::{Deserialize, Serialize};

use crate::common::operation_error::OperationResult;

/// Written last by a build, so its presence marks a complete ladder index.
pub const LADDER_CONFIG_FILE: &str = "ladder_config.json";
/// Variances, mean and the coded directions of the stage codes.
pub const LADDER_CODER_FILE: &str = "ladder_coder.bin";
/// First record of every leaf. Read whole at open.
pub const LADDER_LEAVES_FILE: &str = "ladder_leaves.bin";
/// Table of coded leaf centroids a search ranks the leaves by. Read whole at open.
pub const LADDER_ROUTER_FILE: &str = "ladder_router.bin";
/// Stage records by leaf. Read by leaf at search.
pub const LADDER_RECORDS_FILE: &str = "ladder_records.bin";
/// Stage codes by point offset: what the leaf records hold, for a filter whose points lie in a
/// few runs of offsets. Read by point at search.
pub const LADDER_POINT_CODES_FILE: &str = "ladder_point_codes.bin";
/// Place of the own record of every point offset, `u32::MAX` for an offset without a point: a search
/// with a listed filter picks the records it reads by it. Read whole by the first search that needs it.
pub const LADDER_POINT_RECORDS_FILE: &str = "ladder_point_records.bin";
/// Table of the cells inside the leaves: a search picks what it reads by them. Read whole at open.
pub const LADDER_CELLS_FILE: &str = "ladder_cells.bin";
/// Codes of every principal direction of the points, each point with its external id and version. Read
/// by place at search.
pub const LADDER_FINAL_FILE: &str = "ladder_final.bin";

pub const LADDER_FORMAT_VERSION: u32 = 8;

/// Stages of the coder a record holds.
pub const RECORD_STAGES: usize = 2;
/// Bytes of the point offset a record starts with.
pub const RECORD_ID_BYTES: usize = size_of::<u32>();
/// Bytes of the place of a final record, before the stage codes of its point.
pub const PLACE_BYTES: usize = size_of::<u32>();
/// Bytes after the codes of a final record: the kind of the external id, the id, the version.
pub const FINAL_TAIL_BYTES: usize = 1 + size_of::<u128>() + size_of::<u64>();

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct LadderConfig {
    pub version: u32,
    pub dim: usize,
    /// Points with records, not counting their copies.
    pub indexed_vector_count: usize,
    pub leaf_count: usize,
    /// Records of all leaves, copies included.
    pub record_count: usize,
    /// Bytes of each stage in a record.
    pub stage_bytes: [usize; RECORD_STAGES],
    /// Bytes of the final code of a point.
    pub final_code_bytes: usize,
    /// Records of the final file: one per point offset of the storage at build.
    pub final_slots: usize,
    /// Cells of all leaves.
    pub cell_count: usize,
}

impl LadderConfig {
    pub fn get_config_path(path: &Path) -> PathBuf {
        path.join(LADDER_CONFIG_FILE)
    }

    pub fn record_bytes(&self) -> usize {
        RECORD_ID_BYTES + self.point_code_bytes()
    }

    /// Bytes of the stage codes of a point, after the place of its final record.
    pub fn point_code_bytes(&self) -> usize {
        PLACE_BYTES + self.stage_bytes.iter().sum::<usize>()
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

/// Files of a ladder index in the vector index directory `path`.
pub fn ladder_files(path: &Path) -> Vec<PathBuf> {
    [
        LADDER_CONFIG_FILE,
        LADDER_CODER_FILE,
        LADDER_LEAVES_FILE,
        LADDER_ROUTER_FILE,
        LADDER_CELLS_FILE,
        LADDER_RECORDS_FILE,
        LADDER_POINT_CODES_FILE,
        LADDER_POINT_RECORDS_FILE,
        LADDER_FINAL_FILE,
    ]
    .into_iter()
    .map(|file| path.join(file))
    .collect()
}
