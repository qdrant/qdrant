//! Development tool: brings a ladder index of format version 4 to the current one without
//! clustering again. What the newer format adds is derived from the files of the old one: the
//! table of coded centroids from the centroids, the stage codes by point offset from the leaf
//! records.

use std::io::{self, BufReader, Read as _, Write as _};
use std::path::Path;

use common::fs::{atomic_save, atomic_save_json};
use fs_err::File;

use super::config::{
    LADDER_CENTROIDS_FILE, LADDER_CODER_FILE, LADDER_FORMAT_VERSION, LADDER_LEAVES_FILE,
    LADDER_POINT_CODES_FILE, LADDER_RECORDS_FILE, LADDER_ROUTER_FILE, LadderConfig,
    RECORD_ID_BYTES,
};
use super::router::Router;
use super::tree::Tree;
use crate::common::operation_error::{OperationError, OperationResult};

/// The format version this tool reads.
const FROM_VERSION: u32 = 4;

fn f32s(bytes: &[u8]) -> Vec<f32> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect()
}

/// Upgrades the ladder index in the vector index directory `path` in place. An index of the
/// current version is left as it is.
pub fn upgrade_ladder_index(path: &Path) -> OperationResult<()> {
    let config_path = LadderConfig::get_config_path(path);
    let mut config: LadderConfig =
        serde_json::from_reader(BufReader::new(File::open(&config_path)?))
            .map_err(|err| OperationError::service_error(format!("ladder config: {err}")))?;
    if config.version == LADDER_FORMAT_VERSION {
        return Ok(());
    }
    if config.version != FROM_VERSION {
        return Err(OperationError::service_error(format!(
            "ladder index of format version {} cannot be upgraded, only {FROM_VERSION}",
            config.version,
        )));
    }
    let dim = config.dim;
    let leaf_count = config.leaf_count;

    // The old leaf table: record offsets, then the f32 centroids
    let leaves = fs_err::read(path.join(LADDER_LEAVES_FILE))?;
    let offsets_bytes = (leaf_count + 1) * size_of::<u32>();
    if leaves.len() != offsets_bytes + leaf_count * dim * size_of::<f32>() {
        return Err(OperationError::service_error(
            "ladder leaf table does not match its config",
        ));
    }
    let centroids = f32s(&leaves[offsets_bytes..]);

    // Mean and directions of the base, after the variances
    let coder = fs_err::read(path.join(LADDER_CODER_FILE))?;
    let mean_start = dim * size_of::<f64>();
    let dirs_start = mean_start + dim * size_of::<f32>();
    if coder.len() < dirs_start {
        return Err(OperationError::service_error(
            "ladder coder does not match its config",
        ));
    }
    let mean = f32s(&coder[mean_start..dirs_start]);
    let dirs = f32s(&coder[dirs_start..]);
    drop(coder);

    let router = Router::build(dim, &centroids, &mean, &dirs, &Tree::build())
        .map_err(OperationError::service_error)?;
    atomic_save(&path.join(LADDER_ROUTER_FILE), |writer| {
        writer.write_all(&router.to_hot_bytes())
    })?;
    atomic_save(&path.join(LADDER_CENTROIDS_FILE), |writer| {
        writer.write_all(&leaves[offsets_bytes..])
    })?;

    // Stage codes by point offset, from the leaf records. The copies of a point carry the same
    // codes as its own record.
    let record_bytes = config.record_bytes();
    let code_bytes = config.point_code_bytes();
    let mut codes = vec![0u8; config.final_slots * code_bytes];
    let mut records =
        BufReader::with_capacity(1 << 20, File::open(path.join(LADDER_RECORDS_FILE))?);
    let mut record = vec![0u8; record_bytes];
    for _ in 0..config.record_count {
        records.read_exact(&mut record)?;
        let (id, stages) = record.split_at(RECORD_ID_BYTES);
        let id = u32::from_le_bytes([id[0], id[1], id[2], id[3]]) as usize;
        let slot = codes
            .get_mut(id * code_bytes..(id + 1) * code_bytes)
            .ok_or_else(|| {
                OperationError::service_error(format!(
                    "ladder leaf record of point offset {id} past the final records"
                ))
            })?;
        slot.copy_from_slice(stages);
    }
    atomic_save(
        &path.join(LADDER_POINT_CODES_FILE),
        |writer| -> io::Result<()> { writer.write_all(&codes) },
    )?;
    drop(codes);

    // Only now the old leaf table loses its centroids, and the config names the new version
    atomic_save(&path.join(LADDER_LEAVES_FILE), |writer| {
        writer.write_all(&leaves[..offsets_bytes])
    })?;
    config.version = LADDER_FORMAT_VERSION;
    atomic_save_json(&config_path, &config)?;
    Ok(())
}
