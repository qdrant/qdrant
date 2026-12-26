use std::io::{self, Write};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::bitvec::{BitSliceExt as _, BitVec};
use common::fs::atomic_save;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use rayon::prelude::*;

use super::cells::{Divided, LeafPointsWriter, divide};
use super::codes::Coder;
use super::config::{
    FINAL_TAIL_BYTES, LADDER_CELLS_FILE, LADDER_CENTROIDS_FILE, LADDER_CODER_FILE,
    LADDER_FINAL_BLOCKS_FILE, LADDER_FINAL_FILE, LADDER_FORMAT_VERSION, LADDER_LEAF_POINTS_FILE,
    LADDER_LEAVES_FILE, LADDER_POINT_CODES_FILE, LADDER_RECORDS_FILE, LADDER_ROUTER_FILE,
    LadderConfig, PLACE_BYTES, PointMap, PointsByLeaf, RECORD_ID_BYTES, RECORD_STAGES,
};
use super::encode::Encoder;
use super::env::{FinalNesting, cell_records, final_bits, final_nested};
use super::final_code::{FinalCoder, MAX_FINAL_BITS, MIN_FINAL_BITS};
use super::final_order::{FinalOrder, Places};
use super::leaves::{Leaves, lay_out};
use super::pca::pca;
use super::points::StoragePoints;
use super::projection::Projection;
use super::router::Router;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::named_vectors::CowVector;
use crate::id_tracker::IdTrackerRead;
use crate::vector_storage::VectorStorageRead;

/// Own points of a leaf, on average.
const LEAF_POINTS: f64 = 150.0;
/// SOAR copies per point, on average.
const COPIES_PER_POINT: f64 = 1.5;
/// Points the mean and the principal directions are taken from.
const PCA_SAMPLE: usize = 300_000;
const SEED: u64 = 20_261_214;
/// Leaves whose records are put together before they are written.
const WRITE_LEAVES: usize = 1024;

/// Builds the ladder index of the vectors of `vector_storage` that are not deleted into the
/// directory `path`. Runs on the current rayon pool; the files do not depend on its size.
///
/// The final records of the points of each of the `blocks` of offsets stay together: these are ascending
/// and take in all offsets.
pub(super) fn build_ladder<V, I>(
    path: &Path,
    vector_storage: &V,
    id_tracker: &I,
    blocks: &[Range<PointOffsetType>],
    kept_block_bytes: usize,
    stopped: &AtomicBool,
) -> OperationResult<LadderConfig>
where
    V: VectorStorageRead + Sync,
    I: IdTrackerRead + Sync,
{
    let started = Instant::now();
    let point_deleted = id_tracker.deleted_point_bitslice();
    let final_slots = vector_storage.total_vector_count();
    let mut indexed = BitVec::repeat(false, final_slots);
    let mut ids: Vec<PointOffsetType> = Vec::with_capacity(final_slots);
    for id in 0..final_slots as PointOffsetType {
        if !vector_storage.is_deleted_vector(id)
            && !point_deleted.get_bit(id as usize).unwrap_or(false)
        {
            indexed.set(id as usize, true);
            ids.push(id);
        }
    }
    let count = ids.len();
    let Some(&first) = ids.first() else {
        return Err(OperationError::service_error(
            "ladder index needs at least one vector",
        ));
    };
    let dim = match vector_storage.get_vector::<Random>(first) {
        CowVector::Dense(vector) => vector.len(),
        CowVector::Sparse(_) | CowVector::MultiDense(_) => {
            return Err(OperationError::service_error(
                "ladder index supports dense vectors only",
            ));
        }
    };
    let points = StoragePoints::new(vector_storage, &ids, dim);

    // Mean and principal directions, then the coders over them
    let pca = pca(&points, PCA_SAMPLE, SEED);
    let coder = Coder::new(pca.mean.clone(), &pca.dirs, &pca.eig);
    let final_bits = final_bits().clamp(MIN_FINAL_BITS, MAX_FINAL_BITS);
    let final_nesting = final_nested();
    let final_coder = FinalCoder::new(
        pca.mean.clone(),
        pca.dirs.clone(),
        &pca.eig,
        final_bits,
        match final_nesting {
            FinalNesting::InStageRecords => coder.levels(RECORD_STAGES - 1),
            FinalNesting::SelfContained => &[],
        },
    );
    let stage_bytes: [usize; RECORD_STAGES] = std::array::from_fn(|stage| coder.bytes(stage));
    log::debug!(
        "ladder build of {count} vectors: principal directions in {:.1} s, {} of them in the \
         stage codes",
        started.elapsed().as_secs_f64(),
        coder.coded(),
    );
    check_process_stopped(stopped)?;

    // The leaves and the records in them: the own points of a leaf, then the copies
    let leaf_count = ((count as f64 / LEAF_POINTS).round() as usize).clamp(1, count);
    let Leaves {
        own,
        centers,
        copies,
    } = lay_out(&points, leaf_count, COPIES_PER_POINT, SEED, stopped)?;
    let mut own_leaf = vec![0u32; count];
    for (leaf, points) in (0u32..).zip(&own) {
        for &point in points {
            own_leaf[point as usize] = leaf;
        }
    }
    let record_count = count + copies.len();
    if u32::try_from(record_count).is_err() {
        return Err(OperationError::service_error(format!(
            "ladder index of {record_count} records does not fit u32 offsets"
        )));
    }
    let mut records = own;
    for (point, leaf) in copies {
        records[leaf as usize].push(point);
    }

    let router = Router::build(dim, &centers, &pca.mean, &pca.dirs, coder.tree())
        .map_err(OperationError::service_error)?;
    let cells = match cell_records() {
        Some(cell_records) => {
            let cells_started = Instant::now();
            let by = Divided {
                centers: &centers,
                router: &router,
                mean: &pca.mean,
                dirs: &pca.dirs,
                coded: coder.coded(),
                tree: coder.tree(),
                cell_records,
            };
            let (cells, codes) = divide(&points, &mut records, &by, SEED, stopped)?;
            log::debug!(
                "ladder build: {} cells in {:.1} s",
                cells.count(),
                cells_started.elapsed().as_secs_f64()
            );
            Some((cells, codes))
        }
        None => None,
    };

    fs_err::create_dir_all(path)?;

    let write_started = Instant::now();
    atomic_save(&path.join(LADDER_CODER_FILE), |writer| -> io::Result<()> {
        for value in &pca.eig {
            writer.write_all(&value.to_le_bytes())?;
        }
        write_f32s(writer, &pca.mean)?;
        write_f32s(writer, &pca.dirs)
    })?;
    atomic_save(&path.join(LADDER_ROUTER_FILE), |writer| {
        writer.write_all(&router.to_hot_bytes())
    })?;
    if let Some((cells, codes)) = &cells {
        atomic_save(&path.join(LADDER_CELLS_FILE), |writer| {
            writer.write_all(&cells.to_bytes(codes))
        })?;
    }
    atomic_save(&path.join(LADDER_CENTROIDS_FILE), |writer| {
        write_f32s(writer, &centers)
    })?;
    drop(centers);
    // The own record of every point offset
    let mut record_of_slot = vec![u32::MAX; final_slots];
    let mut record = 0u32;
    for (leaf, points) in (0u32..).zip(&records) {
        for &point in points {
            if own_leaf[point as usize] == leaf {
                record_of_slot[ids[point as usize] as usize] = record;
            }
            record += 1;
        }
    }
    // The same by leaf, where there are cells to look at the points of
    let points_by_leaf =
        match &cells {
            Some(_) => {
                let mut writer = LeafPointsWriter::with_capacity(leaf_count, count, record_count);
                for (leaf, points) in (0u32..).zip(&records) {
                    writer.push_leaf(points.iter().map(|&point| {
                        (own_leaf[point as usize] == leaf).then(|| ids[point as usize])
                    }));
                }
                Some(writer)
            }
            None => None,
        };
    drop(own_leaf);
    atomic_save(&path.join(LADDER_LEAVES_FILE), |writer| -> io::Result<()> {
        let mut offset = 0u32;
        writer.write_all(&offset.to_le_bytes())?;
        for leaf in &records {
            offset += leaf.len() as u32;
            writer.write_all(&offset.to_le_bytes())?;
        }
        for word in points_by_leaf.iter().flat_map(|points| &points.first_word) {
            writer.write_all(&word.to_le_bytes())?;
        }
        Ok(())
    })?;
    let points_by_leaf = match points_by_leaf {
        Some(LeafPointsWriter {
            first_word: _,
            words,
        }) => {
            atomic_save(&path.join(LADDER_LEAF_POINTS_FILE), |writer| {
                writer.write_all(&words)
            })?;
            PointsByLeaf::File
        }
        None => PointsByLeaf::PointMap,
    };
    let point_map = PointMap::Records;
    atomic_save(&path.join(point_map.file()), |writer| -> io::Result<()> {
        for record in &record_of_slot {
            writer.write_all(&record.to_le_bytes())?;
        }
        Ok(())
    })?;
    // Final codes, external id and version of the points. A search reads them instead of the vector
    // storage and the id tracker.
    let final_record_bytes = final_coder.code_bytes() + FINAL_TAIL_BYTES;
    let places = Places::new(
        &record_of_slot,
        blocks,
        kept_block_bytes / final_record_bytes,
    );
    drop(record_of_slot);
    if let Some(places) = &places {
        atomic_save(&path.join(LADDER_FINAL_BLOCKS_FILE), |writer| {
            writer.write_all(&places.sorted.to_bytes())
        })?;
    }
    check_process_stopped(stopped)?;
    let encoder = Encoder {
        vector_storage,
        id_tracker,
        indexed: &indexed,
        coder: &coder,
        final_coder: &final_coder,
        projection: Projection::new(&pca.dirs, dim),
        stage_bytes,
        offsets: places.as_ref().map(|places| places.offsets.as_slice()),
    };
    let mut codes = Vec::new();
    atomic_save(&path.join(LADDER_FINAL_FILE), |writer| -> io::Result<()> {
        codes = encoder.write_finals(writer)?;
        Ok(())
    })?;
    let final_order = match &places {
        Some(_) => FinalOrder::Places,
        None => FinalOrder::Offsets,
    };
    let places = places.map(|places| places.of_offsets);
    check_process_stopped(stopped)?;

    // The stage codes by point offset, and in the records of the leaves. The place of the final record
    // comes before them
    let code_bytes: usize = stage_bytes.iter().sum();
    let push_codes = |slot: usize, out: &mut Vec<u8>| {
        if let Some(places) = &places {
            out.extend_from_slice(&places[slot].to_le_bytes());
        }
        out.extend_from_slice(&codes[slot * code_bytes..][..code_bytes]);
    };
    atomic_save(
        &path.join(LADDER_POINT_CODES_FILE),
        |writer| -> io::Result<()> {
            let mut out = Vec::with_capacity(PLACE_BYTES + code_bytes);
            for slot in 0..final_slots {
                out.clear();
                push_codes(slot, &mut out);
                writer.write_all(&out)?;
            }
            Ok(())
        },
    )?;
    atomic_save(
        &path.join(LADDER_RECORDS_FILE),
        |writer| -> io::Result<()> {
            for leaves in records.chunks(WRITE_LEAVES) {
                let bytes: Vec<Vec<u8>> = leaves
                    .par_iter()
                    .map(|leaf| {
                        let record_bytes = RECORD_ID_BYTES + PLACE_BYTES + code_bytes;
                        let mut out = Vec::with_capacity(leaf.len() * record_bytes);
                        for &point in leaf {
                            let slot = ids[point as usize];
                            out.extend_from_slice(&slot.to_le_bytes());
                            push_codes(slot as usize, &mut out);
                        }
                        out
                    })
                    .collect();
                for leaf in bytes {
                    writer.write_all(&leaf)?;
                }
            }
            Ok(())
        },
    )?;
    drop(codes);
    check_process_stopped(stopped)?;
    log::debug!(
        "ladder build: codes and files in {:.1} s",
        write_started.elapsed().as_secs_f64()
    );

    // The config last: it marks the index as complete
    let config = LadderConfig {
        version: LADDER_FORMAT_VERSION,
        dim,
        indexed_vector_count: count,
        leaf_count,
        record_count,
        // All of them: the final codes take every direction
        stored_dirs: dim,
        stage_bytes,
        final_bits,
        final_nesting,
        final_code_bytes: final_coder.code_bytes(),
        final_slots,
        cell_count: cells.as_ref().map_or(0, |(cells, _)| cells.count()),
        point_map,
        points_by_leaf,
        final_order,
    };
    config.save(&LadderConfig::get_config_path(path))?;
    log::info!(
        "ladder index of {count} vectors built: {record_count} records in {leaf_count} leaves, {:.1} s",
        started.elapsed().as_secs_f64(),
    );
    Ok(config)
}

fn write_f32s(writer: &mut impl Write, values: &[f32]) -> io::Result<()> {
    for value in values {
        writer.write_all(&value.to_le_bytes())?;
    }
    Ok(())
}
