//! Validation of segments restored from an untrusted snapshot.
//!
//! Load and search trust some on-disk structures to be well-formed. We build those ourselves,
//! but a snapshot may contain anything, so we check them before a restored segment can be loaded.

use std::path::Path;

use common::ambient;
use common::fs::{atomic_save_json, read_json};
use common::reason::reason;
use common::storage_version::StorageVersion;
use common::universal_io::{MmapFile, MmapFs};
use fs_err as fs;
use half::f16;
use sparse::common::types::{QuantizedU8, Weight};
use sparse::index::inverted_index::InvertedIndex;
use sparse::index::inverted_index::inverted_index_compressed_mmap::InvertedIndexCompressedMmap;

use super::snapshot::SEGMENT_MANIFEST_FILE_NAME;
use super::{Segment, SegmentVersion};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::manifest::SegmentManifest;
use crate::index::field_index::full_text_index;
use crate::index::payload_config::{PayloadConfig, PayloadIndexType};
use crate::index::sparse_index::sparse_index_config::SparseIndexConfig;
use crate::json_path::JsonPath;
use crate::segment_constructor::{get_payload_index_path, get_vector_index_path};
use crate::types::{PayloadFieldSchema, PayloadSchemaParams, VectorName, VectorStorageDatatype};

/// Validate a segment restored from a snapshot, before it is loaded.
pub(super) fn validate_restored_segment(segment_path: &Path) -> OperationResult<()> {
    let _scope = ambient::unmeasured_guard(reason("Validating a segment restored from a snapshot"));

    // Payload indexes don't depend on the segment state, so validate them whatever its version.
    // Loading a legacy segment only migrates its state, and opens payload indexes as usual.
    let payload_index_path = get_payload_index_path(segment_path);
    let payload_config_path = PayloadConfig::get_config_path(&payload_index_path);
    // A payload config that fails to load fails loading the segment, leave that to the load
    if let Ok(Some(payload_config)) = PayloadConfig::load_universal(&MmapFs, &payload_config_path) {
        for (field, index) in payload_config.indices.iter() {
            validate_full_text_index(field, &index.schema, segment_path, &payload_index_path)?;
        }
    }

    // Legacy segment states predate sparse vectors, see `load_segment`
    if let Some(version) = SegmentVersion::load_universal(&MmapFs, segment_path)?
        && version.major == 0
        && version.minor <= 5
    {
        return Ok(());
    }

    let state = Segment::load_state(segment_path)?;
    for (vector_name, sparse_config) in &state.config.sparse_vector_data {
        let index_path = get_vector_index_path(segment_path, vector_name);
        validate_sparse_vector_index(vector_name, &sparse_config.index, segment_path, &index_path)?;
    }

    Ok(())
}

/// Validate the posting lists of a persisted sparse vector index. Remove an invalid index, so
/// loading the segment rebuilds it from the vector storage. Read-only segments can't rebuild it,
/// and fail to load instead.
///
/// Validates exactly what is loaded, see `open_or_create_sparse_vector_index`,
/// `SparseVectorIndex::plan` and, for read-only segments, `VectorIndexReadEnum::open_sparse`.
fn validate_sparse_vector_index(
    vector_name: &VectorName,
    config: &SparseIndexConfig,
    segment_path: &Path,
    path: &Path,
) -> OperationResult<()> {
    if !config.index_type.is_persisted() {
        // Built from the vector storage on load
        return Ok(());
    }

    // Both persisted index types use the same file format
    let result = match config.datatype.unwrap_or_default() {
        VectorStorageDatatype::Float32 => validate_compressed_index::<f32>(config, path),
        VectorStorageDatatype::Float16 => validate_compressed_index::<f16>(config, path),
        VectorStorageDatatype::Uint8 => validate_compressed_index::<QuantizedU8>(config, path),
        // Never loaded, rebuilding doesn't help
        VectorStorageDatatype::Turbo1
        | VectorStorageDatatype::Turbo2
        | VectorStorageDatatype::Turbo4
        | VectorStorageDatatype::Turbo8
        | VectorStorageDatatype::Turbo16 => {
            return Err(OperationError::validation_error(format!(
                "Sparse vector index {vector_name:?} does not support turbo datatypes",
            )));
        }
    };

    if let Err(err) = result {
        log::warn!(
            "Sparse vector index {vector_name:?} from snapshot is invalid, removing it to rebuild on load: {err}",
        );
        remove_invalid_index(segment_path, path)?;
    }

    Ok(())
}

/// Validate the posting lists of a persisted full-text index. Remove an invalid index, so loading
/// the segment rebuilds it from the payload storage. Read-only segments can't rebuild it, and load
/// without it instead.
///
/// Validates the posting lists as loaded, see `IndexSelector::text_new` and, for read-only
/// segments, `ReadOnlyFullTextIndex::open_immutable`.
fn validate_full_text_index(
    field: &JsonPath,
    schema: &PayloadFieldSchema,
    segment_path: &Path,
    payload_index_path: &Path,
) -> OperationResult<()> {
    let params = schema.expand();
    let PayloadSchemaParams::Text(config) = params.as_ref() else {
        // Only full-text indexes have posting lists
        return Ok(());
    };

    let path = PayloadIndexType::FullTextIndex.storage_dir(payload_index_path, field);
    if let Err(err) = full_text_index::validate_postings(&path, config, schema.memory_placement()) {
        log::warn!(
            "Full-text index of payload field {field} from snapshot is invalid, removing it to rebuild on load: {err}",
        );
        remove_invalid_index(segment_path, &path)?;
    }

    Ok(())
}

/// Remove the directory of an invalid index, and its files from the manifest of a segment restored
/// from a partial snapshot.
///
/// The manifest lists the files that the segment has after the snapshot is merged into a shard.
/// If it still listed the removed files, they would look like files that are missing,
/// or the shard would keep its own older ones.
fn remove_invalid_index(segment_path: &Path, index_path: &Path) -> OperationResult<()> {
    fs::remove_dir_all(index_path)?;

    // Only partial snapshots have a manifest
    let manifest_path = segment_path.join(SEGMENT_MANIFEST_FILE_NAME);
    if !manifest_path.exists() {
        return Ok(());
    }

    let mut manifest: SegmentManifest = read_json(&manifest_path)?;
    manifest
        .file_versions
        .retain(|file, _version| !segment_path.join(file).starts_with(index_path));

    atomic_save_json(&manifest_path, &manifest)?;
    Ok(())
}

fn validate_compressed_index<W: Weight>(
    config: &SparseIndexConfig,
    path: &Path,
) -> OperationResult<()> {
    type Index<W> = InvertedIndexCompressedMmap<W, MmapFile>;

    // An index with another version is not loaded, but rebuilt or rejected
    let version = <Index<W> as InvertedIndex>::Version::load_universal(&MmapFs, path)?;
    if version != Some(<Index<W> as InvertedIndex>::Version::current()) {
        return Ok(());
    }

    // Read-only segments take the datatype from the stored index config instead, so it must match
    // to validate the same layout they load
    let stored_config = SparseIndexConfig::load(&SparseIndexConfig::get_config_path(path))?;
    if stored_config.datatype.unwrap_or_default() != config.datatype.unwrap_or_default() {
        return Err(OperationError::validation_error(
            "datatype of the stored sparse index config does not match the segment config",
        ));
    }

    let index = Index::<W>::open_ro(&MmapFs, path)?;
    index.validate()?;

    // Unpacking and validating pulled the whole index into the page cache, drop it again if the
    // index is meant to stay on disk
    if config.memory_placement().is_cold() {
        index.clear_cache()?;
    }

    Ok(())
}
