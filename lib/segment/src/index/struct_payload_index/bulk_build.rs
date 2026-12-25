//! Building the indexes of several fields in one pass over the payload storage.

use std::sync::atomic::AtomicBool;

use common::ambient::ThreadPoolExt as _;
#[cfg(target_os = "linux")]
use common::cpu::linux_low_thread_priority;
use common::generic_consts::Sequential;
use common::progress_tracker::ProgressTracker;
use common::types::PointOffsetType;
use itertools::Itertools as _;
use rayon::ThreadPool;
use rayon::prelude::*;
use serde_json::{Map, Value};

use super::StructPayloadIndex;
use super::build::field_builders;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::id_tracker::IdTrackerRead;
use crate::index::PayloadIndex as _;
use crate::index::field_index::index_selector::wipe_field_dirs;
use crate::index::field_index::{FieldIndex, FieldIndexBuilder, FieldIndexBuilderTrait as _};
use crate::payload_storage::PayloadStorageRead;
use crate::payload_storage::partial_payload::payload_fields_from_bytes;
use crate::types::{PayloadContainer as _, PayloadFieldSchema, PayloadKeyType};

/// Points parsed by one task.
const CHUNK_SIZE: usize = 128;

/// Chunks parsed ahead, per thread. Two such windows are in memory at once: the one being
/// indexed and the next one.
const CHUNKS_PER_THREAD: usize = 2;

/// Fields built in one pass even with fewer threads. Reading and parsing the payloads again costs
/// more than keeping a few more builders in memory.
const MIN_FIELDS_PER_PASS: usize = 8;

/// A field to index, with its schema and the progress of its build.
pub type FieldToIndex = (PayloadKeyType, PayloadFieldSchema, ProgressTracker);

type BuiltField = (PayloadKeyType, PayloadFieldSchema, Vec<FieldIndex>);

/// Payloads of consecutive points in ascending order, holding only the indexed top-level keys.
type Chunk = Vec<(PointOffsetType, Map<String, Value>)>;

impl StructPayloadIndex {
    /// Index several fields on up to `threads` threads.
    ///
    /// Each payload is read and parsed once for a whole batch of fields, instead of once per
    /// field. Only the builders of one batch are in memory at the same time.
    pub fn set_indexed_bulk(
        &mut self,
        fields: Vec<FieldToIndex>,
        threads: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<()> {
        let mut to_build = Vec::with_capacity(fields.len());
        for (field, payload_schema, progress) in fields {
            self.drop_index_if_incompatible(&field, &payload_schema)?;
            if self.config.indices.contains_key(&field) {
                // Kept or reloaded from its files, without reading the payloads
                progress.start();
                self.set_indexed(&field, payload_schema)?;
            } else {
                to_build.push((field, payload_schema, progress));
            }
        }
        if to_build.is_empty() {
            return Ok(());
        }

        let threads = threads.max(1);
        let pool = build_thread_pool(threads)?;
        let batch_size = fields_per_pass(to_build.len(), threads);
        let mut to_build = to_build.into_iter();
        loop {
            let batch: Vec<_> = to_build.by_ref().take(batch_size).collect();
            if batch.is_empty() {
                return Ok(());
            }
            for (field, payload_schema, indexes) in self.build_batch(batch, &pool, stopped)? {
                self.apply_index(field, payload_schema, indexes)?;
            }
        }
    }

    /// Build the indexes of `fields` in one pass over the payloads, without applying them.
    fn build_batch(
        &self,
        fields: Vec<FieldToIndex>,
        pool: &ThreadPool,
        stopped: &AtomicBool,
    ) -> OperationResult<Vec<BuiltField>> {
        let mut builds: Vec<_> = fields
            .into_iter()
            .map(|field| self.start_field_build(field))
            .try_collect()?;

        // Builders read only paths under the first key of their field
        let keys: Vec<String> = builds
            .iter()
            .map(|build| build.field.first_key.clone())
            .unique()
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();

        let payload_storage = self.payload.borrow();
        let id_tracker = self.id_tracker.borrow();
        let (payload_storage, id_tracker) = (&*payload_storage, &*id_tracker);
        let total = id_tracker.total_point_count();

        let window = pool.current_num_threads() * CHUNKS_PER_THREAD * CHUNK_SIZE;

        // The closures given to rayon must enter the caller's scope on their thread
        pool.ambient_install(|handoff| {
            let parse_window = |start: usize| -> OperationResult<Vec<Chunk>> {
                let end = start.saturating_add(window).min(total);
                (start..end)
                    .into_par_iter()
                    .step_by(CHUNK_SIZE)
                    .with_max_len(1)
                    .map(|start| {
                        let _scope = handoff.enter_guard();
                        let end = (start + CHUNK_SIZE).min(end);
                        let points = start as PointOffsetType..end as PointOffsetType;
                        parse_chunk(payload_storage, id_tracker, points, &keys)
                    })
                    .collect()
            };

            let mut chunks = parse_window(0)?;
            for next_start in (window..total.saturating_add(window)).step_by(window) {
                check_process_stopped(stopped)?;

                // Parse the next window while indexing this one, so that a slow field does not
                // leave the other threads idle
                let (next_chunks, indexed) = rayon::join(
                    || parse_window(next_start),
                    || -> OperationResult<()> {
                        builds
                            .par_iter_mut()
                            .with_max_len(1)
                            .try_for_each(|build| {
                                let _scope = handoff.enter_guard();
                                chunks.iter().try_for_each(|chunk| build.add_chunk(chunk))
                            })?;
                        // Freeing the parsed values takes a noticeable time too
                        chunks.into_par_iter().with_max_len(1).for_each(drop);
                        Ok(())
                    },
                );
                indexed?;
                chunks = next_chunks?;
            }

            builds
                .into_par_iter()
                .with_max_len(1)
                .map(|build| {
                    let _scope = handoff.enter_guard();
                    check_process_stopped(stopped)?;
                    build.finalize()
                })
                .collect()
        })
    }

    fn start_field_build(&self, field: FieldToIndex) -> OperationResult<FieldBuild> {
        let (field, payload_schema, progress) = field;
        progress.start();

        // Same as in `build_field_indexes`: a build must start from a clean slate
        wipe_field_dirs(&self.path, &field)?;

        let id_tracker = self.id_tracker.borrow();
        let builders = field_builders(
            &self.selector(&payload_schema),
            &field,
            &payload_schema,
            id_tracker.deleted_point_bitslice(),
            id_tracker.total_point_count(),
            self.journaled,
        )?;
        Ok(FieldBuild {
            field,
            payload_schema,
            builders,
            progress,
        })
    }
}

/// How many of `num_fields` fields to build in each pass over the payloads: up to one per thread,
/// but at least [`MIN_FIELDS_PER_PASS`], split evenly over the passes.
fn fields_per_pass(num_fields: usize, threads: usize) -> usize {
    let passes = num_fields.div_ceil(threads.max(MIN_FIELDS_PER_PASS));
    num_fields.div_ceil(passes.max(1))
}

/// Field whose indexes are being built.
struct FieldBuild {
    field: PayloadKeyType,
    payload_schema: PayloadFieldSchema,
    builders: Vec<FieldIndexBuilder>,
    progress: ProgressTracker,
}

impl FieldBuild {
    fn add_chunk(&mut self, chunk: &Chunk) -> OperationResult<()> {
        for (point_id, payload) in chunk {
            for builder in &mut self.builders {
                let values = payload.get_value(builder.input_path(&self.field));
                builder.add_point(*point_id, &values)?;
            }
        }
        Ok(())
    }

    fn finalize(self) -> OperationResult<BuiltField> {
        let Self {
            field,
            payload_schema,
            builders,
            progress,
        } = self;
        let indexes = builders
            .into_iter()
            .map(|builder| builder.finalize())
            .try_collect()?;
        drop(progress); // Marks the field as finished
        Ok((field, payload_schema, indexes))
    }
}

/// Read the payloads of the live points in `points`, parsing only the top-level `keys`.
/// Points without a stored payload are skipped.
fn parse_chunk(
    payload_storage: &impl PayloadStorageRead,
    id_tracker: &impl IdTrackerRead,
    points: std::ops::Range<PointOffsetType>,
    keys: &[&str],
) -> OperationResult<Chunk> {
    let mut chunk = Vec::with_capacity(points.len());
    let live_points = points
        .filter(|&point_id| !id_tracker.is_deleted_point(point_id))
        .map(|point_id| (point_id, point_id));
    payload_storage.read_payloads_raw::<Sequential, _>(live_points, |point_id, bytes| {
        if let Some(bytes) = bytes {
            chunk.push((point_id, payload_fields_from_bytes(bytes, keys)?));
        }
        Ok(())
    })?;
    // Builders need ascending points, but batched reads may complete in any order
    chunk.sort_unstable_by_key(|&(point_id, _)| point_id);
    Ok(chunk)
}

/// On Linux the threads run at low priority, like the HNSW build ones, to interfere less with
/// serving traffic.
fn build_thread_pool(threads: usize) -> OperationResult<ThreadPool> {
    let pool = rayon::ThreadPoolBuilder::new()
        .thread_name(|idx| format!("field-build-{idx}"))
        .num_threads(threads)
        .start_handler(|_| {
            #[cfg(target_os = "linux")]
            if let Err(err) = linux_low_thread_priority() {
                log::debug!(
                    "Failed to set low thread priority for field indexing, ignoring: {err}"
                );
            }
        })
        .build()?;
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_fields_over_passes() {
        // (fields, threads, fields per pass)
        let cases = [
            (1, 1, 1),
            (8, 1, 8),
            (9, 1, 5),
            (24, 1, 8),
            (24, 8, 8),
            (24, 16, 12),
            (24, 32, 24),
        ];
        for (num_fields, threads, expected) in cases {
            let per_pass = fields_per_pass(num_fields, threads);
            assert_eq!(per_pass, expected, "{num_fields} fields, {threads} threads");
        }
    }
}
