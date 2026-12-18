mod dir_lock;
mod optimize;
#[cfg(feature = "serverless")]
mod payload_schema;
#[cfg(feature = "serverless")]
mod serverless;
mod shard_read;
mod snapshots;
mod update;
mod update_log;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::reason::Reason;
use common::save_on_disk::SaveOnDisk;
use fs_err as fs;
use parking_lot::Mutex;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::entry::{NonAppendableSegmentEntry as _, ReadSegmentEntry as _};
use segment::pending_changes::PersistedProxyChanges;
use segment::segment_constructor::{build_segment, load_segment, normalize_segment_dir};
use segment::types::SeqNumberType;
use shard::files::{SEGMENTS_PATH, WAL_PATH, segment_manifest_path};
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::segment_holder::{FlushMode, PostFlushOutcome, SegmentHolder};
use shard::segment_manifest::SegmentsManifest;
use shard::wal::SerdeWal;
use uuid::Uuid;
use wal::WalOptions;

use self::dir_lock::ShardDirLock;
pub use self::dir_lock::is_shard_locked;
use self::update_log::UpdateLog;
use crate::config::optimizers::EdgeOptimizersConfig;
use crate::config::shard::{EDGE_CONFIG_FILE, EdgeConfig};
use crate::read_view::build_segment_pool;

#[derive(Debug)]
pub struct EdgeShard {
    path: PathBuf,
    /// Shared so long-lived closures (e.g. the optimizer's live vector-name provider) can read the
    /// current config after `&self` borrows expire.
    config: Arc<SaveOnDisk<EdgeConfig>>,
    update_log: Mutex<UpdateLog>,
    segments: LockedSegmentHolder,
    /// Segment manifest (`segments/manifest.json`), kept in sync with the live segment set so a
    /// read-only follower can discover segments without scanning. `Some` only when the
    /// `write_segment_manifest` feature flag is enabled.
    segment_manifest: Option<SaveOnDisk<SegmentsManifest>>,
    /// Fixed-size pool used to run per-segment reads in parallel. Sized from
    /// [`EdgeConfig::max_search_threads`].
    search_pool: Arc<rayon::ThreadPool>,
    /// Exclusive lock on the shard directory, held for the shard's lifetime. Declared last so it
    /// is released only after everything above is dropped.
    _dir_lock: ShardDirLock,
}

impl EdgeShard {
    /// Create a new edge shard at `path` with the given configuration.
    ///
    /// Creates `path` (and any missing parents) if it does not exist yet. Fails if another handle
    /// holds the directory ([`is_shard_locked`]), or if the shard already exists (i.e. the
    /// segments directory contains any segment).
    /// Configuration is required and is persisted to `edge_config.json`. WAL
    /// behavior follows `config.wal_enabled` and `config.wal_options` (defaults to 32 MiB segments
    /// when unset).
    pub fn new(path: &Path, config: EdgeConfig) -> OperationResult<Self> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        fs::create_dir_all(path).map_err(|err| {
            OperationError::service_error(format!("failed to create edge shard directory: {err}"))
        })?;
        // Before the occupancy check: it normalizes segment directories, which deletes those a
        // live handle may still be building.
        let dir_lock = ShardDirLock::acquire(path)?;

        if has_existing_segments(path) {
            return Err(OperationError::service_error(
                "cannot create edge shard: path already contains segment data",
            ));
        }

        let update_log = if config.wal_enabled() {
            // A new shard has no stored versions to number after.
            open_wal(path, config.wal_options.clone().unwrap_or_default(), 0)?
        } else {
            UpdateLog::Disabled {
                last_operation_id: 0,
            }
        };
        let segments_path = ensure_segments_dir(path)?;
        config.save(path)?;

        let mut segments = SegmentHolder::default();
        ensure_appendable_segment(&mut segments, &segments_path, &config)?;

        let search_pool = build_segment_pool(
            "edge-search",
            config.search_thread_count(),
            config.search_pool_core,
        )?;

        let config_path = path.join(EDGE_CONFIG_FILE);
        let config = Arc::new(
            SaveOnDisk::new(&config_path, config)
                .map_err(|e| OperationError::service_error(e.to_string()))?,
        );

        let segment_manifest = init_segment_manifest(path, &segments)?;

        Ok(Self {
            path: path.into(),
            config,
            update_log: parking_lot::Mutex::new(update_log),
            segments: LockedSegmentHolder::new(segments),
            segment_manifest,
            search_pool,
            _dir_lock: dir_lock,
        })
    }

    /// Load an edge shard from existing files at `path`.
    ///
    /// Every tunable parameter resolves through the fallback chain
    /// **provided → persisted (`edge_config.json`) → derived from segments → default**, so a
    /// parameter left unspecified (`None`) keeps whatever the shard already has, while an
    /// explicitly provided value overwrites it and existing segments converge to it through the
    /// optimizers. The resolved config is persisted to `edge_config.json`.
    ///
    /// `vectors` and `sparse_vectors` define the stored data and cannot be changed here: if
    /// provided (non-empty), they are validated for compatibility against the loaded segments;
    /// if not, they are taken from the persisted config or the segments themselves.
    ///
    /// Fails if `path` is not an existing directory, if another handle holds it
    /// ([`is_shard_locked`]), or if no segments exist and no config can be loaded or inferred.
    ///
    /// WAL operations not yet persisted by the segments, e.g. those left by a crash, are re-applied
    /// before the shard is returned. With the WAL disabled, an existing WAL (e.g. from a restored
    /// snapshot) is still re-applied, then persisted into the segments and removed.
    ///
    /// To override WAL options (e.g. for embedded/mobile deployments where
    /// the default 32 MiB segment capacity is too large), set
    /// [`EdgeConfig::wal_options`] on the supplied config.
    pub fn load(path: &Path, config: Option<EdgeConfig>) -> OperationResult<Self> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        if !path.is_dir() {
            return Err(OperationError::service_error(format!(
                "cannot load edge shard: directory {} does not exist",
                path.display(),
            )));
        }

        // Reading existing on-disk state can fail in ways that all mean "present
        // but won't open": a persisted `edge_config.json` that exists but can't be
        // read or parsed (corrupt, or inaccessible — permission/`ENOTDIR`/`ELOOP`),
        // and segments that won't load. Tag both so the FFI surfaces `Unreadable`
        // and the caller refuses to recreate over recoverable data. The WAL open
        // after them is left untagged here because the `wal` crate stringifies
        // its error — the FFI classifies it (a held lock -> `ShardLocked`, a
        // corrupt WAL -> `Unreadable`).
        let resolved = resolve_initial_config(path, config).map_err(mark_unreadable)?;

        // Nothing to load and nothing to create from: fail before creating `segments/`, so asking
        // "is there a shard here?" with `load(path, None)` leaves the directory as it was.
        if resolved.is_none() && !path.join(SEGMENTS_PATH).exists() {
            return Err(OperationError::service_error(NO_CONFIG_AND_NO_SEGMENTS));
        }

        // Before `segments/` is created, read or normalized: see `dir_lock`. Only the config file
        // has been read so far.
        let dir_lock = ShardDirLock::acquire(path)?;

        let segments_path = ensure_segments_dir(path)?;
        let (mut segments, derived) = load_segments(&segments_path).map_err(mark_unreadable)?;

        let config = match (resolved, derived) {
            (Some(resolved), Some(derived)) => {
                let merged = resolved.fill_unspecified_from(&derived);
                // The tunables converge to the merged config via the optimizers, but the vector
                // definitions must actually match the stored data.
                //
                // Category: the data reads fine — it's the provided `config` that
                // contradicts what's stored, so this is a bad-argument case ("fix
                // your config"), NOT `Unreadable`. Do-not-overwrite would be the
                // wrong advice here, but so is a generic error: a consumer following
                // the "recreate unless `Unreadable`" contract would clobber intact,
                // readable data on a mere config typo. Carried as a typed
                // `ValidationError` so the FFI classifies it by variant into
                // `InvalidArgument` ("fix your input, retry"), symmetric to the
                // `InconsistentStorage`->`Unreadable` mapping.
                merged
                    .check_compatible_with_segment_config(&derived.plain_segment_config())
                    .map_err(|err| {
                        OperationError::validation_error(format!(
                            "config is incompatible with existing segments: {err}"
                        ))
                    })?;
                merged
            }
            (Some(resolved), None) => resolved,
            (None, Some(derived)) => derived,
            (None, None) => {
                return Err(OperationError::service_error(NO_CONFIG_AND_NO_SEGMENTS));
            }
        };

        ensure_appendable_segment(&mut segments, &segments_path, &config)?;

        let update_log = if config.wal_enabled() || path.join(WAL_PATH).exists() {
            open_wal(
                path,
                config.wal_options.clone().unwrap_or_default(),
                max_segment_version(&segments),
            )?
        } else {
            UpdateLog::Disabled {
                last_operation_id: max_segment_version(&segments),
            }
        };

        let search_pool = build_segment_pool(
            "edge-search",
            config.search_thread_count(),
            config.search_pool_core,
        )?;

        let config_path = path.join(EDGE_CONFIG_FILE);
        let config = Arc::new(
            SaveOnDisk::new(&config_path, config)
                .map_err(|e| OperationError::service_error(e.to_string()))?,
        );

        let segment_manifest = init_segment_manifest(path, &segments)?;

        let shard = Self {
            path: path.into(),
            config,
            update_log: parking_lot::Mutex::new(update_log),
            segments: LockedSegmentHolder::new(segments),
            segment_manifest,
            search_pool,
            _dir_lock: dir_lock,
        };

        shard.replay_wal()?;
        if !shard.config.read().wal_enabled() {
            shard.remove_wal()?;
        }

        Ok(shard)
    }

    /// Rebuild and persist the segment manifest from the current live segment set, when enabled.
    /// Cheap and idempotent: only writes when the set differs from what's persisted. Preserves an
    /// out-of-process optimizer's marks for still-live segments.
    pub(crate) fn update_segment_manifest(&self) -> OperationResult<()> {
        let Some(manifest) = &self.segment_manifest else {
            return Ok(());
        };

        let rebuilt = {
            let holder = self.segments.read();
            SegmentsManifest::from_segment_holder(&holder)
        };
        // Merge under the write lock (see `SegmentsManifest::sync`).
        manifest
            .write_optional(|previous| {
                let current = rebuilt.preserving(previous);
                (*previous != current).then_some(current)
            })
            .map_err(|err| OperationError::service_error(err.to_string()))?;
        Ok(())
    }

    pub fn config(&self) -> parking_lot::RwLockReadGuard<'_, EdgeConfig> {
        self.config.read()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Update global HNSW config and persist. Does not change per-vector HNSW.
    pub fn set_hnsw_config(&self, hnsw_config: segment::types::HnswConfig) -> OperationResult<()> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        self.config
            .write(|cfg| cfg.set_hnsw_config(hnsw_config))
            .map_err(|e| OperationError::service_error(e.to_string()))
    }

    /// Update HNSW config for a named vector and persist.
    /// Fails if the vector does not exist. Immutable fields (e.g. size, distance) cannot be changed.
    pub fn set_vector_hnsw_config(
        &self,
        vector_name: &str,
        hnsw_config: segment::types::HnswConfig,
    ) -> OperationResult<()> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        // Run the fallible mutation on a clone *inside* the config lock via
        // write_optional, rather than read()-clone-mutate-then-write(). The
        // latter releases the read lock before writing, so a concurrent config
        // update between the two would be silently overwritten (a lost-update
        // TOCTOU). Returning None on failure aborts the persist+swap.
        let mut mutation = Ok(());
        self.config
            .write_optional(|cfg| {
                let mut updated = cfg.clone();
                match updated.set_vector_hnsw_config(vector_name, hnsw_config) {
                    Ok(()) => Some(updated),
                    Err(e) => {
                        mutation = Err(e);
                        None
                    }
                }
            })
            .map_err(|e| OperationError::service_error(e.to_string()))
            .and(mutation)
    }

    /// Update optimizer config and persist.
    pub fn set_optimizers_config(&self, optimizers: EdgeOptimizersConfig) -> OperationResult<()> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        self.config
            .write(|cfg| cfg.set_optimizers_config(optimizers))
            .map_err(|e| OperationError::service_error(e.to_string()))
    }

    /// Persist the WAL and all segments to disk.
    ///
    /// Blocks until the WAL and segment locks are free, so a flush issued
    /// concurrently with an in-flight `update`/`optimize` waits for it and then
    /// persists, rather than spuriously failing with a "lock busy" error — the
    /// same blocking-lock semantics those operations already use. Still fallible:
    /// a genuine WAL/segment flush I/O error is surfaced instead of panicking.
    ///
    /// Must not be called while already holding the `update_log` mutex or a `segments`
    /// guard on the same thread — parking_lot locks are non-reentrant and would
    /// self-deadlock. No current caller does (the FFI boundary, `Drop`, the
    /// Python bindings, and tests all invoke it without holding those locks).
    pub fn flush(&self) -> OperationResult<()> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        self.update_log.lock().flush()?;

        let persisted_version = self.segments.read().flush_all(FlushMode::Sync, true)?;

        // Keeps the newest closed segment, which `Wal::open` needs to restore operation numbering.
        self.update_log.lock().ack(persisted_version)?;

        Ok(())
    }

    /// Switch a shard with the WAL disabled from the WAL found on load to plain numbering: persist
    /// what the WAL replay applied, then delete the WAL.
    fn remove_wal(&self) -> OperationResult<()> {
        let mut update_log = self.update_log.lock();
        if let UpdateLog::Disabled {
            last_operation_id: _,
        } = *update_log
        {
            return Ok(());
        }

        let segments = self.segments.read();
        segments.flush_all(FlushMode::Sync, true)?;
        // Replacing the log closes the WAL, so its directory can be removed.
        *update_log = UpdateLog::Disabled {
            last_operation_id: max_segment_version(&segments),
        };
        fs::remove_dir_all(self.path.join(WAL_PATH)).map_err(|err| {
            OperationError::service_error(format!("failed to remove WAL directory: {err}"))
        })
    }
}

impl Drop for EdgeShard {
    fn drop(&mut self) {
        if let Err(e) = self.flush() {
            log::error!("EdgeShard flush during drop failed: {e}");
        }
    }
}

/// Initialize the segment manifest from the current segments, when the `write_segment_manifest`
/// feature flag is enabled. Returns `None` (and writes nothing) when disabled.
fn init_segment_manifest(
    path: &Path,
    segments: &SegmentHolder,
) -> OperationResult<Option<SaveOnDisk<SegmentsManifest>>> {
    if !common::flags::feature_flags().write_segment_manifest {
        return Ok(None);
    }

    // `SaveOnDisk::new` persists immediately — read the existing manifest first so an
    // optimizer's marks survive a (re)load. An unreadable manifest is replaced, as before.
    let manifest_path = segment_manifest_path(path);
    let rebuilt = SegmentsManifest::from_segment_holder(segments);
    let manifest = match fs::read(&manifest_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<SegmentsManifest>(&bytes).ok())
    {
        Some(previous) => rebuilt.preserving(&previous),
        None => rebuilt,
    };
    let manifest = SaveOnDisk::new(manifest_path, manifest)
        .map_err(|err| OperationError::service_error(err.to_string()))?;
    Ok(Some(manifest))
}

fn has_existing_segments(path: &Path) -> bool {
    let segments_path = path.join(SEGMENTS_PATH);
    let Ok(entries) = fs::read_dir(&segments_path) else {
        return false;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if !p.is_dir() {
            continue;
        }
        if p.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with('.'))
        {
            continue;
        }
        if normalize_segment_dir(&p).ok().flatten().is_some() {
            return true;
        }
    }
    false
}

/// Opens the shard's WAL, creating it if `wal/` does not exist yet.
///
/// A WAL created over segments that already store versions up to `stored_version` (a WAL-less
/// shard whose config was lost, so the derived config enables the WAL; or a deleted `wal/`)
/// starts numbering after them. An empty WAL would number from 0, below the stored versions, and
/// every later update to a stored point would be skipped as older than the point.
fn open_wal(
    path: &Path,
    wal_options: WalOptions,
    stored_version: SeqNumberType,
) -> OperationResult<UpdateLog> {
    let wal_path = path.join(WAL_PATH);
    if !wal_path.exists() {
        fs::create_dir(&wal_path).map_err(|err| {
            OperationError::service_error(format!("failed to create WAL directory: {err}"))
        })?;
        if stored_version > 0 {
            wal::Wal::generate_empty_wal_starting_at_index(&wal_path, &wal_options, stored_version)
                .map_err(|err| {
                    OperationError::service_error(format!(
                        "failed to create WAL {} after version {stored_version}: {err}",
                        wal_path.display(),
                    ))
                })?;
        }
    }

    let wal = SerdeWal::new(&wal_path, wal_options).map_err(|err| {
        OperationError::service_error(format!("failed to open WAL {}: {err}", wal_path.display(),))
    })?;
    Ok(UpdateLog::Wal(Box::new(wal)))
}

fn ensure_segments_dir(path: &Path) -> OperationResult<PathBuf> {
    let segments_path = path.join(SEGMENTS_PATH);
    if !segments_path.exists() {
        fs::create_dir(&segments_path).map_err(|err| {
            OperationError::service_error(format!("failed to create segments directory: {err}"))
        })?;
    }
    Ok(segments_path)
}

/// Highest operation number applied to any of the segments.
fn max_segment_version(segments: &SegmentHolder) -> SeqNumberType {
    segments
        .iter()
        .map(|(_, segment)| segment.get().read().version())
        .max()
        .unwrap_or(0)
}

/// What `load` reports for a directory that holds no shard and got no config to start one.
const NO_CONFIG_AND_NO_SEGMENTS: &str = "edge config is not provided and no segments were loaded";

/// Tag an error from reading existing on-disk shard data so the FFI boundary
/// classifies it as `EdgeError::Unreadable` — the caller must not recreate over
/// data it cannot read. Covers both corrupt/unparseable data and the case where
/// the path exists but cannot be accessed (permission, `ENOTDIR`, `ELOOP`, …):
/// either way, overwriting would be the wrong reaction.
///
/// Carried as a typed [`OperationError::InconsistentStorage`] (not a marker
/// string) so the FFI classifies it by variant and surfaces the underlying
/// cause as the `reason`, with no internal sentinel text leaking to hosts.
fn mark_unreadable(err: OperationError) -> OperationError {
    OperationError::inconsistent_storage(err.to_string())
}

/// The provided → persisted layers of the config fallback chain (the derived-from-segments layer
/// is applied by [`EdgeShard::load`] once the segments are loaded).
fn resolve_initial_config(
    path: &Path,
    config: Option<EdgeConfig>,
) -> OperationResult<Option<EdgeConfig>> {
    let persisted = match EdgeConfig::load(path) {
        Some(Ok(c)) => Some(c),
        Some(Err(e)) => return Err(e),
        None => None,
    };
    Ok(match (config, persisted) {
        // Operation numbers come from the WAL when it is enabled and from the segments when it is
        // not, so switching modes on an existing shard could number new updates below stored data
        (Some(provided), Some(persisted))
            if provided.wal_enabled.is_some()
                && provided.wal_enabled() != persisted.wal_enabled() =>
        {
            return Err(OperationError::validation_error(format!(
                "wal_enabled cannot be changed after the shard is created \
                 (the shard was created with wal_enabled={})",
                persisted.wal_enabled(),
            )));
        }
        // Provided config wins, but parameters it leaves unspecified keep their persisted values
        (Some(provided), Some(persisted)) => Some(provided.fill_unspecified_from(&persisted)),
        (Some(provided), None) => Some(provided),
        (None, persisted) => persisted,
    })
}

/// Scan a `segments/` directory and return the valid, complete segment directories keyed by UUID.
///
/// Skips non-directories, hidden (`.`-prefixed) entries, and (via [`normalize_segment_dir`])
/// `.deleted` leftovers and segments without a written `version.info`. Shared by [`EdgeShard`]
/// loading and by the read-only follower's live_reload, so both observe the same segment set.
pub(crate) fn scan_segment_dirs(segments_path: &Path) -> OperationResult<HashMap<Uuid, PathBuf>> {
    let segments_dir = fs::read_dir(segments_path).map_err(|err| {
        OperationError::service_error(format!("failed to read segments directory: {err}"))
    })?;

    let mut result = HashMap::new();

    for entry in segments_dir {
        let entry = entry.map_err(|err| {
            OperationError::service_error(format!(
                "failed to read entry in segments directory: {err}",
            ))
        })?;

        let segment_path = entry.path();

        if !segment_path.is_dir() {
            log::warn!(
                "Skipping non-directory segment entry {}",
                segment_path.display(),
            );
            continue;
        }

        if segment_path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with('.'))
        {
            log::warn!(
                "Skipping hidden segment directory {}",
                segment_path.display(),
            );
            continue;
        }

        let Some((segment_path, segment_uuid)) = normalize_segment_dir(&segment_path)? else {
            continue;
        };

        result.insert(segment_uuid, segment_path);
    }

    Ok(result)
}

/// Load all segments and fold their configs into a single derived [`EdgeConfig`] — the
/// derived-from-segments layer of the config fallback chain. Segments are folded in UUID order so
/// the derivation is deterministic, and each segment is checked for compatibility against the
/// previously loaded ones.
fn load_segments(segments_path: &Path) -> OperationResult<(SegmentHolder, Option<EdgeConfig>)> {
    let mut segments = SegmentHolder::default();
    let mut derived: Option<EdgeConfig> = None;

    let mut segment_dirs: Vec<_> = scan_segment_dirs(segments_path)?.into_iter().collect();
    segment_dirs.sort_unstable_by_key(|(segment_uuid, _)| *segment_uuid);

    for (segment_uuid, segment_path) in segment_dirs {
        let mut segment = load_segment(
            &segment_path,
            segment_uuid,
            None,
            &AtomicBool::new(false),
            false,
        )
        .map_err(|err| {
            OperationError::service_error(format!(
                "failed to load segment {}: {err}",
                segment_path.display(),
            ))
        })?;

        let segment_cfg = segment.config();
        if let Some(acc) = derived.as_ref() {
            acc.check_compatible_with_segment_config(segment_cfg)
                .map_err(|err| {
                    OperationError::service_error(format!(
                        "segment {} is incompatible with previously loaded segments: {err}",
                        segment_path.display(),
                    ))
                })?;
        }
        derived = Some(EdgeConfig::fold_from_segment_config(derived, segment_cfg));

        segment.check_consistency_and_repair().map_err(|err| {
            OperationError::service_error(format!(
                "failed to repair segment {}: {err}",
                segment_path.display(),
            ))
        })?;

        // Replay pending changes persisted by proxy segments onto this segment. Buffered proxy
        // state that made it to disk does not hold back the WAL acknowledge, so it must be
        // recovered here, before WAL replay. The log files are only safe to remove once the
        // segment durably persists past `recovered.ready_at`; that is deferred to a post-flush
        // action.
        let recovered = segment::pending_changes::recover_pending_changes(
            &mut segment,
            PersistedProxyChanges::Replay,
        )
        .map_err(|err| {
            OperationError::service_error(format!(
                "failed to recover pending proxy changes of segment {}: {err}",
                segment_path.display(),
            ))
        })?;

        segments.add_new(segment);

        if !recovered.log_files.is_empty() {
            segments.register_post_flush_action(
                recovered.ready_at,
                recovered.ready_at,
                move || {
                    for path in &recovered.log_files {
                        fs::remove_file(path)?;
                    }
                    Ok(PostFlushOutcome::Done)
                },
            );
        }
    }

    Ok((segments, derived))
}

fn ensure_appendable_segment(
    segments: &mut SegmentHolder,
    segments_path: &Path,
    config: &EdgeConfig,
) -> OperationResult<()> {
    if segments.has_appendable_segment() {
        return Ok(());
    }

    // Edge has no shard-level index schema; the segments are the source of truth. Seed the new
    // segment with the union of indexes present in the loaded ones, like the optimizer does for
    // its CoW segment via `replicate_field_indexes`.
    let indexed_fields: HashMap<_, _> = segments
        .iter()
        .flat_map(|(_, segment)| segment.get().read().get_indexed_fields())
        .collect();

    let (mut segment, token) =
        build_segment(segments_path, &config.plain_segment_config(), None, true)?;
    for (key, schema) in &indexed_fields {
        segment.create_field_index(0, key, Some(schema))?;
    }
    segments.sync_segment_manifest(Some(token))?;
    segments.add_new(segment);

    debug_assert!(segments.has_appendable_segment());
    Ok(())
}
