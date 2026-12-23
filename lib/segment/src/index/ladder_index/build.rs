use std::io::{self, Write as _};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::bitvec::BitSliceExt as _;
use common::fs::atomic_save;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use rayon::prelude::*;

use super::codes::Coder;
use super::config::{
    FINAL_TAIL_BYTES, LADDER_CENTROIDS_FILE, LADDER_CODER_FILE, LADDER_FINAL_FILE,
    LADDER_FORMAT_VERSION, LADDER_LEAVES_FILE, LADDER_POINT_CODES_FILE, LADDER_POINT_LEAVES_FILE,
    LADDER_RECORDS_FILE, LADDER_ROUTER_FILE, LadderConfig, RECORD_STAGES,
};
use super::env::{FinalNesting, final_bits, final_nested, kmeans_training};
use super::final_code::{FinalCoder, MAX_FINAL_BITS, MIN_FINAL_BITS, write_tail};
use super::router::Router;
use super::{kmeans, pca};
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::named_vectors::CowVector;
use crate::id_tracker::IdTrackerRead;
use crate::vector_storage::VectorStorageRead;

/// Own points of a leaf, on average.
const LEAF_POINTS: f64 = 150.0;
/// Lloyd iterations of the flat k-means, before the pass that only assigns.
const KMEANS_ITERATIONS: usize = 8;
/// SOAR copies per point, on average.
const COPIES_PER_POINT: f64 = 1.5;
/// Points the mean and the principal directions are taken from.
const PCA_SAMPLE: usize = 300_000;
const SEED: u64 = 20_261_214;
/// Point offsets whose final records are coded at once.
const FINAL_CHUNK: usize = 1024;

/// Builds the ladder index of the vectors of `vector_storage` that are not deleted into the
/// directory `path`. Runs on the current rayon pool.
pub(super) fn build_ladder<V, I>(
    path: &Path,
    vector_storage: &V,
    id_tracker: &I,
    stopped: &AtomicBool,
) -> OperationResult<LadderConfig>
where
    V: VectorStorageRead + Sync,
    I: IdTrackerRead + Sync,
{
    let started = Instant::now();
    let point_deleted = id_tracker.deleted_point_bitslice();
    let is_indexed = |id: PointOffsetType| {
        !vector_storage.is_deleted_vector(id)
            && !point_deleted.get_bit(id as usize).unwrap_or(false)
    };
    let final_slots = vector_storage.total_vector_count();
    let ids: Vec<PointOffsetType> = (0..final_slots as PointOffsetType)
        .filter(|&id| is_indexed(id))
        .collect();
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
    let vector = |index: usize, out: &mut [f32]| {
        match vector_storage.get_vector::<Random>(ids[index]) {
            CowVector::Dense(vector) => out.copy_from_slice(&vector),
            // Checked on the first vector, a storage holds one kind
            CowVector::Sparse(_) | CowVector::MultiDense(_) => out.fill(0.0),
        }
    };

    // Mean and principal directions, then the coder over them
    let pca = pca::pca(dim, count, &vector, PCA_SAMPLE, SEED);
    let coder = Coder::new(pca.mean.clone(), &pca.dirs, &pca.eig);
    // All of them: the final codes take every direction
    let stored_dirs = dim;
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
        "ladder build of {count} vectors: pca in {:.1} s, {} directions in the stage codes",
        started.elapsed().as_secs_f64(),
        coder.coded(),
    );
    check_process_stopped(stopped)?;

    // Leaves: flat k-means, empty leaves refilled, leaves in the order of a recursive bisection
    let leaf_count = ((count as f64 / LEAF_POINTS).round() as usize).clamp(1, count);
    let clusters = kmeans::flat_kmeans(
        dim,
        count,
        &vector,
        leaf_count,
        KMEANS_ITERATIONS,
        SEED,
        kmeans_training(),
    );
    let mut assign = clusters.assign;
    kmeans::split_empty(dim, &vector, &mut assign, leaf_count, SEED);
    let members = kmeans::members(&assign, leaf_count);
    drop(assign);
    let cluster_means = kmeans::means(dim, &vector, &members);
    let order = kmeans::bisect_order(&cluster_means, dim, SEED);
    let mut centroids = vec![0f32; leaf_count * dim];
    let mut leaf_of = vec![0u32; count];
    let mut lists: Vec<Vec<u32>> = Vec::with_capacity(leaf_count);
    for (leaf, &cluster) in order.iter().enumerate() {
        let cluster = cluster as usize;
        centroids[leaf * dim..(leaf + 1) * dim]
            .copy_from_slice(&cluster_means[cluster * dim..(cluster + 1) * dim]);
        for &point in &members[cluster] {
            leaf_of[point as usize] = leaf as u32;
        }
        lists.push(members[cluster].clone());
    }
    drop(members);
    drop(cluster_means);
    log::debug!(
        "ladder build of {count} vectors: {leaf_count} leaves at {:.1} s",
        started.elapsed().as_secs_f64(),
    );
    check_process_stopped(stopped)?;

    // SOAR copies, after the own points of their leaf
    let (copies, _stats) =
        kmeans::soar_copies(dim, count, &vector, &leaf_of, &centroids, COPIES_PER_POINT);
    for &(point, leaf) in &copies {
        lists[leaf as usize].push(point);
    }
    let record_count = count + copies.len();
    drop(copies);
    if u32::try_from(record_count).is_err() {
        return Err(OperationError::service_error(format!(
            "ladder index of {record_count} records does not fit u32 offsets"
        )));
    }
    check_process_stopped(stopped)?;

    // Stage codes of every point, once
    let code_bytes: usize = stage_bytes.iter().sum();
    let mut codes = vec![0u8; count * code_bytes];
    codes.par_chunks_mut(code_bytes).enumerate().for_each_init(
        || vec![0f32; dim],
        |buffer, (index, out)| {
            vector(index, buffer);
            let (stage0, stage1) = out.split_at_mut(stage_bytes[0]);
            coder.encode(buffer, &mut [stage0, stage1]);
        },
    );
    check_process_stopped(stopped)?;

    fs_err::create_dir_all(path)?;

    atomic_save(&path.join(LADDER_CODER_FILE), |writer| -> io::Result<()> {
        for value in &pca.eig {
            writer.write_all(&value.to_le_bytes())?;
        }
        for value in &pca.mean {
            writer.write_all(&value.to_le_bytes())?;
        }
        for value in &pca.dirs[..stored_dirs * dim] {
            writer.write_all(&value.to_le_bytes())?;
        }
        Ok(())
    })?;

    atomic_save(&path.join(LADDER_LEAVES_FILE), |writer| -> io::Result<()> {
        let mut offset = 0u32;
        writer.write_all(&offset.to_le_bytes())?;
        for list in &lists {
            offset += list.len() as u32;
            writer.write_all(&offset.to_le_bytes())?;
        }
        Ok(())
    })?;
    let router = Router::build(dim, &centroids, &pca.mean, &pca.dirs, coder.tree())
        .map_err(OperationError::service_error)?;
    atomic_save(&path.join(LADDER_ROUTER_FILE), |writer| {
        writer.write_all(&router.to_hot_bytes())
    })?;
    atomic_save(
        &path.join(LADDER_CENTROIDS_FILE),
        |writer| -> io::Result<()> {
            for value in &centroids {
                writer.write_all(&value.to_le_bytes())?;
            }
            Ok(())
        },
    )?;

    atomic_save(
        &path.join(LADDER_RECORDS_FILE),
        |writer| -> io::Result<()> {
            for list in &lists {
                for &point in list {
                    let point = point as usize;
                    writer.write_all(&ids[point].to_le_bytes())?;
                    writer.write_all(&codes[point * code_bytes..(point + 1) * code_bytes])?;
                }
            }
            Ok(())
        },
    )?;

    // The same stage codes by point offset
    atomic_save(
        &path.join(LADDER_POINT_CODES_FILE),
        |writer| -> io::Result<()> {
            let empty = vec![0u8; code_bytes];
            let mut indexed = ids.iter().copied().enumerate().peekable();
            for slot in 0..final_slots as PointOffsetType {
                match indexed.next_if(|&(_, id)| id == slot) {
                    Some((index, _)) => {
                        writer.write_all(&codes[index * code_bytes..(index + 1) * code_bytes])?;
                    }
                    None => writer.write_all(&empty)?,
                }
            }
            Ok(())
        },
    )?;
    drop(codes);

    // The own leaf of every point offset
    atomic_save(
        &path.join(LADDER_POINT_LEAVES_FILE),
        |writer| -> io::Result<()> {
            let mut indexed = ids.iter().copied().enumerate().peekable();
            for slot in 0..final_slots as PointOffsetType {
                let leaf = match indexed.next_if(|&(_, id)| id == slot) {
                    Some((index, _)) => leaf_of[index],
                    None => u32::MAX,
                };
                writer.write_all(&leaf.to_le_bytes())?;
            }
            Ok(())
        },
    )?;
    drop(leaf_of);

    // Final codes, external id and version of every point offset. A search reads them instead
    // of the vector storage and the id tracker.
    let final_code_bytes = final_coder.code_bytes();
    let final_record_bytes = final_code_bytes + FINAL_TAIL_BYTES;
    atomic_save(&path.join(LADDER_FINAL_FILE), |writer| -> io::Result<()> {
        let mut chunk = vec![0u8; FINAL_CHUNK * final_record_bytes];
        for start in (0..final_slots).step_by(FINAL_CHUNK) {
            let end = (start + FINAL_CHUNK).min(final_slots);
            let chunk = &mut chunk[..(end - start) * final_record_bytes];
            chunk
                .par_chunks_mut(final_record_bytes)
                .enumerate()
                .for_each(|(index, record)| {
                    let id = (start + index) as PointOffsetType;
                    let (codes, tail) = record.split_at_mut(final_code_bytes);
                    let point = match vector_storage.get_vector::<Random>(id) {
                        CowVector::Dense(vector) if is_indexed(id) => {
                            final_coder.encode(&vector, codes);
                            id_tracker
                                .external_id(id)
                                .zip(id_tracker.internal_version(id))
                        }
                        CowVector::Dense(_) | CowVector::Sparse(_) | CowVector::MultiDense(_) => {
                            codes.fill(0);
                            None
                        }
                    };
                    write_tail(point, tail);
                });
            writer.write_all(chunk)?;
        }
        Ok(())
    })?;
    check_process_stopped(stopped)?;

    // The config last: it marks the index as complete
    let config = LadderConfig {
        version: LADDER_FORMAT_VERSION,
        dim,
        indexed_vector_count: count,
        leaf_count,
        record_count,
        stored_dirs,
        stage_bytes,
        final_bits,
        final_nesting,
        final_code_bytes,
        final_slots,
    };
    config.save(&LadderConfig::get_config_path(path))?;
    log::info!(
        "ladder index of {count} vectors built: {record_count} records in {leaf_count} leaves, {:.1} s",
        started.elapsed().as_secs_f64(),
    );
    Ok(config)
}
