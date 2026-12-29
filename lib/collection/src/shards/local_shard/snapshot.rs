use std::borrow::Cow;
use std::mem::DropGuard;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::save_on_disk::SaveOnDisk;
use common::tar_ext;
use common::types::PointOffsetType;
use fs_err as fs;
use parking_lot::{RwLock, RwLockUpgradableReadGuard};
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::manifest::SegmentManifest;
use segment::entry::StorageSegmentEntry;
use segment::types::{SegmentConfig, SeqNumberType, SnapshotFormat};
use shard::files::{APPLIED_SEQ_FILE, SEGMENT_MANIFEST_FILE, SEGMENTS_PATH, WAL_PATH};
use shard::generations::{ShardGenerations, ShardHistory};
use shard::locked_segment::LockedSegment;
use shard::operations::OperationWithClockTag;
use shard::payload_index_schema::PayloadIndexSchema;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::segment_holder::{FlushMode, SegmentHolder, SegmentId, TmpSegmentAbsorbLimits};
use shard::snapshots::snapshot_manifest::{self, SnapshotManifest};
use shard::snapshots::snapshot_utils::SnapshotUtils;
use shard::wal::SerdeWal;
use tokio::sync::OwnedMutexGuard;
use tokio_util::task::AbortOnDropHandle;
use wal::{Wal, WalOptions};

use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::local_shard::optimizers_trigger::TriggerOptimizersOnDrop;
use crate::shards::local_shard::{LocalShard, LocalShardClocks};
use crate::update_workers::applied_seq::AppliedSeqHandler;

impl LocalShard {
    pub async fn snapshot_manifest(&self) -> CollectionResult<SnapshotManifest> {
        let segments = self.segments.clone();
        let generations = self.generations.clone();
        let task = {
            let _runtime = self.search_runtime.tokio_handle().enter();

            cancel::blocking::spawn_cancel_on_drop(move |_| {
                Self::build_snapshot_manifest(&segments.read(), &generations)
            })
        };

        Ok(task.await??)
    }

    /// Manifest of `segments`, with `generations` judged against the manifest's own versions, so
    /// they describe exactly these files.
    ///
    /// A partial snapshot compares the reader's manifest against the generations of this
    /// manifest, see [`SnapshotManifest::for_partial_snapshot`].
    fn build_snapshot_manifest(
        segments: &SegmentHolder,
        generations: &ShardGenerations,
    ) -> OperationResult<SnapshotManifest> {
        let segments = segments.segment_manifests()?;
        let generations = generations.visible(snapshot_manifest::max_version(&segments));
        Ok(SnapshotManifest::new(generations, segments))
    }

    pub fn restore_snapshot(snapshot_path: &Path) -> CollectionResult<()> {
        log::info!("Restoring shard snapshot {}", snapshot_path.display());
        SnapshotUtils::restore_unpacked_snapshot(snapshot_path)?;
        ShardHistory::restore(snapshot_path)?;
        Ok(())
    }

    /// Create snapshot for local shard into `target_path`
    pub async fn get_snapshot_creator(
        &self,
        temp_path: &Path,
        tar: &tar_ext::BuilderExt,
        format: SnapshotFormat,
        manifest: Option<SnapshotManifest>,
        save_wal: bool,
    ) -> CollectionResult<impl Future<Output = CollectionResult<()>> + use<>> {
        let segments = self.segments.clone();
        let wal = self.wal.wal.clone();
        // The pin set this shard's flush worker consults before acknowledging the WAL. Taken here
        // rather than in the blocking task below, which cannot await the update handler lock.
        let wal_ack_pins = self.update_handler.lock().await.wal_ack_pins.clone();
        let payload_index_schema = self.payload_index_schema.clone();

        let shard_path = self.path.clone();
        let generations = self.generations.clone();

        let segments_path = Self::segments_path(&self.path);
        let (segment_config, deferred_internal_id, absorb_limits) = {
            let collection_config = self.collection_config.read().await;
            (
                collection_config.to_base_segment_config(),
                collection_config.params.get_deferred_point_id(
                    &collection_config.hnsw_config,
                    collection_config
                        .optimizer_config
                        .get_deferred_points_threshold_bytes(),
                ),
                TmpSegmentAbsorbLimits {
                    max_points: self.shared_storage_config.temp_segment_absorb_max_points,
                    indexing_threshold_kb: collection_config
                        .optimizer_config
                        .get_indexing_threshold_kb(),
                },
            )
        };

        let applied_seq_handler = self.applied_seq_handler.clone();
        let applied_seq_path = applied_seq_handler.path().to_path_buf();
        let update_sender = self.update_sender.clone();

        let tar = tar.clone();
        let temp_path = temp_path.to_path_buf();

        // For snapshots that exclude the WAL (e.g. shard transfer), capture the clock maps before
        // plunging and archive these captured maps instead of the persisted clock files (see the
        // blocking task below).
        //
        // The persisted clocks track the WAL *write* position and therefore run ahead of the applied
        // segment state. With no WAL in the snapshot, a recovered shard cannot replay operations to
        // catch up, so archiving the persisted (too new) clocks would leave it with a recovery point
        // ahead of its data, causing later WAL-delta recovery to skip operations.
        //
        // The plunger waits until all updates submitted before it have been applied to the segments.
        // By capturing the clocks *before* the plunger, the segments snapshotted below are guaranteed
        // to include every operation reflected in the captured clocks, so the archived clocks are
        // never ahead of the snapshot data.
        let (plunger_notify, pinned_clocks) = if !save_wal {
            // Capture oldest before newest, so that a concurrent cutoff update (which advances newest
            // before oldest) can never make the captured oldest exceed the captured newest.
            let oldest_clocks = self.wal.oldest_clocks.lock().await.clone();
            let newest_clocks = self.wal.newest_clocks.lock().await.clone();

            // We still need to make sure that all updates submitted by this point have made it to the
            // segments. So we use the Plunger to achieve that. It will notify us when all submitted
            // updates so far have been processed.
            let plunger_notify = self.plunge_async().await?;

            (Some(plunger_notify), Some((newest_clocks, oldest_clocks)))
        } else {
            (None, None)
        };

        let future = async move {
            if let Some(plunger_notify) = plunger_notify {
                // Plunging is enough as `snapshot_all_segments` will flush all to disk
                plunger_notify.await?;
            }

            let handle = tokio::task::spawn_blocking(move || {
                // Snapshotting proxies every segment and routes writes that arrive meanwhile into
                // a temporary segment. An optimizer signal sent while all segments are proxied sees
                // no original segments to optimize and spawns nothing. Trigger the optimizers again
                // once this task ends and the segments are unproxied, so a leftover temporary
                // segment doesn't keep the shard yellow until the next write. Held by the blocking
                // task, so it also fires if the snapshot fails or its caller is cancelled.
                let _trigger_optimizers = TriggerOptimizersOnDrop::new(update_sender);

                // Do not change segments while snapshotting

                // For snapshots that include the WAL, pin the WAL acknowledge
                // version. The WAL is added as very last step and we want to
                // keep all changes that are still coming in until the WAL is
                // captured. Not doing this would result in a snapshot that is
                // inconsistent with the WAL.
                //
                // Pinned at the WAL's current first index, so nothing that is still in the WAL is
                // truncated while the snapshot runs. The segment files are copied from this point
                // in time, so every operation applied meanwhile only survives in the WAL archived
                // at the end. The lock is taken and released right here; the task locks the WAL
                // itself further down, once the segments are captured.
                let wal_ack_pin =
                    save_wal.then(|| wal_ack_pins.pin(wal.blocking_lock().first_index()));

                // If the shard maintains a segment manifest (`segments_manifest.json`), include it
                // in the snapshot so out-of-process readers can discover segments without scanning
                // the filesystem. It lives next to (not inside) the `segments/` directory, so older
                // versions of Qdrant that don't know about it are unaffected. Captured before
                // proxying: proxies preserve the wrapped segments' UUIDs, which are exactly the
                // segment directories written into the snapshot, so the manifest matches the
                // snapshot contents.
                if let Some(segment_manifest) = segments.read().segment_manifest_for_snapshot() {
                    let segment_manifest_json =
                        serde_json::to_vec(&segment_manifest).map_err(|err| {
                            CollectionError::service_error(format!(
                                "failed to serialize segment manifest into JSON: {err}"
                            ))
                        })?;
                    tar.blocking_append_data(
                        &segment_manifest_json,
                        Path::new(SEGMENT_MANIFEST_FILE),
                    )
                    .map_err(|err| {
                        CollectionError::service_error(format!(
                            "failed to archive segment manifest: {err}"
                        ))
                    })?;
                }

                // Compare the reader's manifest with this shard's files only as far as both share
                // a history. This shard's history is read before its segments are snapshotted.
                // Updates in between only raise its version, so the fork point here is never above
                // the fork point of the snapshotted data: at worst, more files are sent.
                let manifest = match manifest {
                    Some(manifest) => {
                        let source =
                            ShardHistory::new(segments.read().max_segment_version(), &generations);
                        let (sync_kind, manifest) = manifest.for_partial_snapshot(&source);
                        log::debug!(
                            "Partial snapshot of shard at version {}: {sync_kind:?}",
                            source.version,
                        );
                        Some(manifest)
                    }
                    None => None,
                };

                let snapshot_version = snapshot_all_segments(
                    segments.clone(),
                    &segments_path,
                    Some(segment_config),
                    payload_index_schema,
                    deferred_internal_id,
                    &temp_path,
                    &tar.descend(Path::new(SEGMENTS_PATH))?,
                    format,
                    manifest.as_ref(),
                    Some(&applied_seq_handler),
                    absorb_limits,
                )?;

                // The generations are judged against the snapshotted segments, so that the
                // recovered shard's new generation starts where its data does
                let snapshot_history = ShardHistory::new(snapshot_version, &generations);
                let snapshot_generations_json =
                    serde_json::to_vec(&snapshot_history).map_err(|err| {
                        CollectionError::service_error(format!(
                            "failed to serialize shard generations into JSON: {err}"
                        ))
                    })?;
                tar.blocking_append_data(&snapshot_generations_json, ShardHistory::file_name())
                    .map_err(|err| {
                        CollectionError::service_error(format!(
                            "failed to archive shard generations: {err}"
                        ))
                    })?;

                // Staging delay: widen the window between snapshotting the segments and archiving
                // the clocks for WAL-less snapshots. The WAL lock is not held yet, so concurrent
                // updates can advance (and, with a short flush interval, persist) the clocks past
                // the just-snapshotted segment data, reproducing the "clocks ahead of data" hazard
                // this path guards against. Exercised by `wal_less_snapshot_clocks_test`.
                #[cfg(feature = "staging")]
                if !save_wal {
                    let delay_secs: f64 =
                        std::env::var("QDRANT__STAGING__SNAPSHOT_SHARD_SEGMENTS_DELAY")
                            .ok()
                            .and_then(|str| str.parse().ok())
                            .unwrap_or(0.0);

                    if delay_secs > 0.0 {
                        log::debug!("Staging: Delaying shard clock snapshot for {delay_secs}s");
                        std::thread::sleep(std::time::Duration::from_secs_f64(delay_secs));
                        log::debug!("Staging: Delay complete, snapshotting shard clocks");
                    }
                }

                let wal_guard = wal.blocking_lock_owned();

                // Archive the clock maps. For WAL-inclusive snapshots, copy the persisted clock
                // files from disk; any operations the clocks are ahead of are present in the WAL and
                // replayed on recovery. For WAL-less snapshots, archive the clocks captured before
                // the plunger above, which the snapshotted segments are guaranteed to include.
                match &pinned_clocks {
                    Some((newest_clocks, oldest_clocks)) => {
                        LocalShardClocks::archive_data_from(newest_clocks, oldest_clocks, &tar)?;
                    }
                    None => {
                        LocalShardClocks::archive_data(&shard_path, &tar)?;
                    }
                }

                // Staging delay
                #[cfg(feature = "staging")]
                {
                    let delay_secs: f64 =
                        std::env::var("QDRANT__STAGING__SNAPSHOT_SHARD_CLOCKS_DELAY")
                            .ok()
                            .and_then(|str| str.parse().ok())
                            .unwrap_or(0.0);

                    if delay_secs > 0.0 {
                        log::debug!("Staging: Delaying snapshotting WAL for {delay_secs}s");
                        std::thread::sleep(std::time::Duration::from_secs_f64(delay_secs));
                        log::debug!("Staging: Delay complete, snapshotting WAL");
                    }
                }

                if save_wal {
                    // snapshot all shard's WAL
                    Self::snapshot_wal(wal_guard, &tar)?;
                    // snapshot applied_seq, it is preferred to save applied_seq later,
                    // as higher applied_seq means more updates will be processed on restore,
                    // which is more safe than having applied_seq too old.
                    Self::snapshot_applied_seq(applied_seq_path, &tar)?;
                } else {
                    Self::snapshot_empty_wal(wal_guard, &temp_path, &tar)?;
                }

                // Explicitly release WAL pin, WAL it is captured now
                drop(wal_ack_pin);

                CollectionResult::Ok(())
            });

            AbortOnDropHandle::new(handle).await??;

            Ok(())
        };

        Ok(future)
    }

    /// Create empty WAL which is compatible with currently stored data
    ///
    /// # Panics
    ///
    /// This function panics if called within an asynchronous execution context.
    fn snapshot_empty_wal(
        wal_guard: OwnedMutexGuard<SerdeWal<OperationWithClockTag>>,
        temp_path: &Path,
        tar: &tar_ext::BuilderExt,
    ) -> CollectionResult<()> {
        let wal_segment_capacity = wal_guard.segment_capacity();
        let wal_last_index = wal_guard.last_index();

        // Empty snapshot only need indexes to be correct
        drop(wal_guard);

        let temp_dir = tempfile::tempdir_in(temp_path).map_err(|err| {
            CollectionError::service_error(format!(
                "Can not create temporary directory for WAL: {err}",
            ))
        })?;

        Wal::generate_empty_wal_starting_at_index(
            temp_dir.path(),
            &WalOptions {
                segment_capacity: wal_segment_capacity,
                segment_queue_len: 0,
                retain_closed: NonZeroUsize::new(1).unwrap(),
            },
            wal_last_index,
        )
        .map_err(|err| {
            CollectionError::service_error(format!("Error while create empty WAL: {err}"))
        })?;

        tar.blocking_append_dir_all(temp_dir.path(), Path::new(WAL_PATH))
            .map_err(|err| {
                CollectionError::service_error(format!("Error while archiving WAL: {err}"))
            })
    }

    /// snapshot WAL
    ///
    /// # Panics
    ///
    /// This function panics if called within an asynchronous execution context.
    fn snapshot_wal(
        mut wal_guard: OwnedMutexGuard<SerdeWal<OperationWithClockTag>>,
        tar: &tar_ext::BuilderExt,
    ) -> CollectionResult<()> {
        wal_guard.flush()?;
        let source_wal_path = wal_guard.path();

        let tar = tar.descend(Path::new(WAL_PATH))?;
        for entry in fs::read_dir(source_wal_path).map_err(|err| {
            CollectionError::service_error(format!("Can't read WAL directory: {err}",))
        })? {
            let entry = entry.map_err(|err| {
                CollectionError::service_error(format!("Can't read WAL directory: {err}",))
            })?;

            let file_name = entry.file_name();
            if file_name == ".wal" {
                // This sentinel file is used for WAL locking. Trying to archive
                // or open it will cause the following error on Windows:
                // > The process cannot access the file because another process
                // > has locked a portion of the file. (os error 33)
                // https://github.com/qdrant/wal/blob/7c9202d0874/src/lib.rs#L125-L145
                continue;
            }

            if file_name.as_encoded_bytes().starts_with(b"tmp-") {
                // WAL's background `SegmentCreatorV2` thread pre-allocates
                // upcoming segments as `tmp-open-<id>` and atomically renames
                // them to `open-<id>` even while `wal_guard` is held. Temporary
                // files are never valid WAL segments (`Wal::open` removes any
                // `tmp-*` files), and racing with their rename fails archiving
                // with `NotFound` (especially visible on Windows).
                continue;
            }

            tar.blocking_append_file(&entry.path(), Path::new(&file_name))
                .map_err(|err| {
                    CollectionError::service_error(format!("Error while archiving WAL: {err}"))
                })?;
        }
        Ok(())
    }

    /// snapshot the applied_seq file
    fn snapshot_applied_seq(
        applied_seq_path: PathBuf,
        tar: &tar_ext::BuilderExt,
    ) -> CollectionResult<()> {
        if applied_seq_path.exists() {
            tar.blocking_append_file(applied_seq_path.as_path(), Path::new(APPLIED_SEQ_FILE))
                .map_err(|err| {
                    CollectionError::service_error(format!(
                        "Error while archiving applied_seq: {err}"
                    ))
                })?;
        }
        Ok(())
    }
}

/// Take a snapshot of all segments into `snapshot_dir_path`
///
/// It is recommended to provide collection parameters. This function internally creates a
/// temporary segment, which will source the configuration from it.
///
/// Shortcuts at the first failing segment snapshot.
///
/// Returns the highest version among the snapshotted segments, or 0 without segments.
///
/// See [`SegmentHolder::unproxy_all_segments`] for `absorb_limits`.
#[expect(clippy::too_many_arguments)]
pub fn snapshot_all_segments(
    segments: LockedSegmentHolder,
    segments_path: &Path,
    segment_config: Option<SegmentConfig>,
    payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
    deferred_internal_id: Option<PointOffsetType>,
    temp_dir: &Path,
    tar: &tar_ext::BuilderExt,
    format: SnapshotFormat,
    manifest: Option<&SnapshotManifest>,
    applied_seq_handler: Option<&AppliedSeqHandler>,
    absorb_limits: TmpSegmentAbsorbLimits,
) -> OperationResult<SeqNumberType> {
    // Snapshotting may take long-running read locks on segments blocking incoming writes, do
    // this through proxied segments to allow writes to continue.

    // Updates keep flowing into the proxies' shared write segment while we snapshot, so the
    // flush inside must not claim an operation that is still being applied to it. Read here
    // rather than at flush time: too low only costs a re-flush on the next pass.
    let applied_up_to = applied_seq_handler.map(AppliedSeqHandler::applied_op_num);

    let mut max_version = 0;

    proxy_all_segments_and_apply(
        segments,
        applied_up_to,
        segments_path,
        segment_config,
        payload_index_schema,
        deferred_internal_id,
        absorb_limits,
        |segment| {
            let read_segment = segment.read();
            max_version = max_version.max(read_segment.version());
            let request_segment_manifest = if let Some(manifest) = manifest {
                let segment_id = read_segment.segment_id()?;
                Some(
                    manifest
                        .get(&segment_id)
                        .map(Cow::Borrowed)
                        .unwrap_or_else(|| Cow::Owned(SegmentManifest::empty(segment_id))),
                )
            } else {
                None
            };
            let segment_manifest_ref = request_segment_manifest.as_deref();
            read_segment.take_snapshot(temp_dir, tar, format, segment_manifest_ref)?;
            Ok(())
        },
    )?;

    Ok(max_version)
}

/// Segments proxied by [`SegmentHolder::proxy_all_segments`] that still have to be unproxied
struct ProxiedSegments<'a> {
    segments_lock: RwLockUpgradableReadGuard<'a, SegmentHolder>,
    /// Proxies not unproxied yet
    proxy_ids: Vec<SegmentId>,
}

/// Temporarily proxify all segments and apply function `f` to it.
///
/// Intended to smoothly accept writes while performing long-running read operations on each
/// segment, such as during snapshotting. It should prevent blocking reads on segments for any
/// significant amount of time.
///
/// This calls function `f` on all segments, but each segment is temporarily proxified while
/// the function is called.
///
/// All segments are proxified at the same time on start. That ensures each wrapped (proxied)
/// segment is kept at the same point in time. Each segment is unproxied one by one, right
/// after function `f` has been applied. That helps keeping proxies as shortlived as possible.
///
/// A read lock is kept during the whole process to prevent external actors from messing with
/// the segment holder while segments are in proxified state. That means no other actors can
/// take a write lock while this operation is running.
///
/// As part of this process, a new segment is created. All proxies direct their writes to this
/// segment. The segment is added to the collection if it has any operations, otherwise it is
/// deleted when all segments are unproxied again. If it fits within `absorb_limits`, its points
/// are moved into another appendable segment instead, and it is deleted as well.
///
/// It is recommended to provide collection parameters. The segment configuration will be
/// sourced from it.
///
/// Before snapshotting all segments are forcefully flushed to ensure all data is persisted.
#[expect(clippy::too_many_arguments)]
pub fn proxy_all_segments_and_apply<F>(
    segments: LockedSegmentHolder,
    applied_up_to: Option<SeqNumberType>,
    segments_path: &Path,
    segment_config: Option<SegmentConfig>,
    payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
    deferred_internal_id: Option<PointOffsetType>,
    absorb_limits: TmpSegmentAbsorbLimits,
    mut operation: F,
) -> OperationResult<()>
where
    F: FnMut(&RwLock<dyn StorageSegmentEntry>) -> OperationResult<()>,
{
    let segments_lock = segments.upgradable_read();

    // Proxy all segments
    // Proxied segments are sorted by flush ordering
    log::trace!("Proxying all shard segments to apply function");
    let (proxies, tmp_segment_id, segments_lock) = SegmentHolder::proxy_all_segments(
        segments_lock,
        segments_path,
        segment_config,
        payload_index_schema,
        deferred_internal_id,
    )?;

    let unproxy_all = |proxied: ProxiedSegments| {
        let ProxiedSegments {
            segments_lock,
            proxy_ids,
        } = proxied;
        log::trace!("Unproxying all shard segments");
        SegmentHolder::unproxy_all_segments(
            &segments,
            segments_lock,
            &proxy_ids,
            tmp_segment_id,
            absorb_limits,
        )
    };
    let unproxy_on_drop = |proxied: ProxiedSegments| {
        let proxy_ids = proxied.proxy_ids.clone();
        if let Err(err) = unproxy_all(proxied) {
            log::error!(
                "Failed to unproxy shard segments, proxy segments {proxy_ids:?} may be left behind: {err}",
            );
        }
    };

    // Unproxy all segments on every exit, including early returns below, so proxy segments are
    // never left behind
    let proxied = ProxiedSegments {
        segments_lock,
        proxy_ids: proxies.iter().map(|(segment_id, _)| *segment_id).collect(),
    };
    let mut guard = DropGuard::new(proxied, unproxy_on_drop);

    // Flush all pending changes of each segment, now wrapped segments won't change anymore.
    // Segment snapshots rely on this: they don't pack the pending changes logs of unwrapped
    // proxies, whose changes this persists into the wrapped segments.
    //
    // Segment manifests rely on this too. Their file observations take a file whose size and
    // modification time didn't change as unchanged. Storages write through mmap, and Linux
    // updates the modification time only on the first write to a clean page. Later writes to
    // a page that is already dirty keep it. Flushing writes back and cleans every page, so the
    // next write updates the modification time again. Without this flush, a partial snapshot
    // could skip a file that changed since the reader last received it. For the same reason, only
    // partial snapshots record file observations, after this flush. Other segment manifests may be
    // built while pages are dirty, so they only look observations up.
    // See <https://github.com/qdrant/qdrant/pull/11894>.
    guard
        .segments_lock
        .flush_all_up_to(FlushMode::Sync, true, applied_up_to)
        .inspect_err(|err| log::error!("Failed to flush proxied shard segments: {err}"))?;

    // Apply provided function
    log::trace!("Applying function on all proxied shard segments");

    // Proxied segments are sorted by flush ordering, important because the operation we apply
    // might explicitly flush segments
    for (segment_id, proxy_segment) in &proxies {
        // Get segment to snapshot
        let op_result = match proxy_segment {
            LockedSegment::Proxy(proxy_segment) => {
                let wrapped_segment = proxy_segment.read().wrapped_segment.clone();
                let segment = wrapped_segment.get();
                operation(segment)
            }
            // All segments to snapshot should be proxy, warn if this is not the case
            LockedSegment::Original(segment) => {
                debug_assert!(
                    false,
                    "Reached non-proxy segment while applying function to proxies, this should not happen, ignoring",
                );
                // Call provided function on segment
                operation(segment.as_ref())
            }
        };

        op_result.map_err(|err| {
            OperationError::service_error(format!(
                "Applying function to a proxied shard segment {segment_id} failed: {err}"
            ))
        })?;

        // Try to unproxy/release this segment since we don't use it anymore
        // Unproxying now lets us release the segment earlier, prevent unnecessary writes to the temporary segment.
        // Make sure to keep at least one proxy segment to maintain access to the points in the shared write segment.
        // The last proxy and the shared write segment will be promoted into the segment_holder atomically
        // by `unproxy_all` afterwards to maintain the read consistency.
        if guard.proxy_ids.len() > 1 {
            // Unproxying takes the lock by value, so disarm the guard and arm it again after
            let ProxiedSegments {
                segments_lock,
                mut proxy_ids,
            } = DropGuard::dismiss(guard);
            let result = SegmentHolder::try_unproxy_segment(&segments, segments_lock, *segment_id);
            if result.is_ok() {
                proxy_ids.retain(|proxy_id| proxy_id != segment_id);
            }
            // Both sides hold the lock, `Err` means the segment stays proxied
            let (Ok(segments_lock) | Err(segments_lock)) = result;
            let proxied = ProxiedSegments {
                segments_lock,
                proxy_ids,
            };
            guard = DropGuard::new(proxied, unproxy_on_drop);
        }
    }
    log::trace!("Function was applied to all proxied shard segments");

    // Unproxy the remaining segments here rather than on drop, to return the error
    unproxy_all(DropGuard::dismiss(guard))
}
