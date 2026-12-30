use std::path::{Path, PathBuf};

use common::tar_unpack::tar_unpack_file;
use fs_err as fs;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::pending_changes::is_pending_changes_log_file;
use segment::segment::Segment;

use crate::files::{
    ShardDataFiles, get_shard_data_files, segments_path, snapshot_generations_path,
};
use crate::snapshots::snapshot_manifest::SnapshotManifest;

pub struct SnapshotUtils;

impl SnapshotUtils {
    /// Unpacks and restores a shard snapshot from the given archive into the target path.
    ///
    /// Used by Edge shards, which don't keep generations: the snapshot's generations file is
    /// removed, see [`ShardHistory::restore`](crate::generations::ShardHistory::restore).
    ///
    /// `snapshot_path` - path to the snapshot archive.
    /// `target_path` - path to the directory where the snapshot should be unpacked.
    pub fn unpack_snapshot(snapshot_path: &Path, target_path: &Path) -> OperationResult<()> {
        if !target_path.exists() {
            fs::create_dir_all(target_path)?;
        }

        tar_unpack_file(snapshot_path, target_path)?;
        Self::restore_unpacked_snapshot(target_path)?;

        let snapshot_generations_path = snapshot_generations_path(target_path);
        if snapshot_generations_path.exists() {
            fs::remove_file(snapshot_generations_path)?;
        }

        Ok(())
    }

    /// Restores internals of an unpacked shard snapshot inplace.
    ///
    /// `snapshot_path` - path to the directory, where snapshot was unpacked to.
    pub fn restore_unpacked_snapshot(snapshot_path: &Path) -> OperationResult<()> {
        // Read dir first as the directory contents would change during restore
        let entries = fs::read_dir(segments_path(snapshot_path))?.collect::<Result<Vec<_>, _>>()?;

        // Filter out hidden entries. The segment manifest (`segments_manifest.json`) lives next to
        // the `segments/` directory rather than inside it, so it is not encountered here; it is
        // regenerated from the loaded segments when the shard's segment holder is built.
        let entries = entries.into_iter().filter(|entry| {
            let file_name = entry.file_name();
            let is_hidden = file_name.to_str().is_some_and(|s| s.starts_with('.'));
            if is_hidden {
                log::debug!(
                    "Ignoring hidden segment in local shard during snapshot recovery: {}",
                    entry.path().display(),
                );
            }
            !is_hidden
        });

        for entry in entries {
            Segment::restore_snapshot_in_place(&entry.path())?;
        }

        Ok(())
    }

    /// Checks that each file a partial snapshot needs is either in the snapshot, or in the shard it
    /// would be merged into.
    ///
    /// The source leaves a file out of the snapshot if the shard claimed to have it. But the shard
    /// can change after it sent its manifest: for example, the optimizer can replace a segment and
    /// delete its files. Merging the snapshot would then produce a segment with missing files.
    ///
    /// This only checks that the files exist. It doesn't detect files with other contents,
    /// for example if a shard transfer replaced the shard, but a segment kept its ID.
    ///
    /// `snapshot_path` must be a snapshot that was already restored in place,
    /// see [`Self::restore_unpacked_snapshot`].
    pub fn check_missing_files(
        shard_path: &Path,
        snapshot_path: &Path,
        snapshot_manifest: &SnapshotManifest,
    ) -> OperationResult<()> {
        let shard_segments_path = segments_path(shard_path);
        let snapshot_segments_path = segments_path(snapshot_path);

        for (segment_id, segment_manifest) in snapshot_manifest.iter() {
            let shard_segment_path = shard_segments_path.join(segment_id);
            let snapshot_segment_path = snapshot_segments_path.join(segment_id);

            for (file, _version) in segment_manifest.file_versions() {
                // The source always sends pending changes logs. If one is not in the snapshot,
                // the source deleted it after listing it, because it was no longer needed.
                if is_pending_changes_log_file(file) {
                    continue;
                }

                let file_exists = snapshot_segment_path.join(file).exists()
                    || shard_segment_path.join(file).exists();

                if !file_exists {
                    return Err(OperationError::validation_error(format!(
                        "partial snapshot doesn't match the shard, which probably changed after \
                         the snapshot was requested: file {} of segment {segment_id} is neither \
                         in the snapshot nor in the shard",
                        file.display(),
                    )));
                }
            }
        }

        Ok(())
    }

    /// Create a plan to merge an existing shard with a partial snapshot.
    /// This function doesn't actually perform any file operations; it just prepares the plan.
    ///
    /// Plan can be executed either by either sync or async file operations.
    pub fn partial_snapshot_merge_plan(
        shard_path: &Path,
        shard_manifest: &SnapshotManifest,
        snapshot_path: &Path,
        snapshot_manifest: &SnapshotManifest,
    ) -> SnapshotMergePlan {
        let mut move_files = Vec::new();
        let mut replace_directories = Vec::new();
        let mut merge_directories = Vec::new();
        let mut delete_files = Vec::new();
        let mut delete_directories = Vec::new();

        let segments_path = segments_path(shard_path);

        for (segment_id, local_segment_manifest) in shard_manifest.iter() {
            let segment_path = segments_path.join(segment_id);

            // Delete local segment, if it's not present in partial snapshot
            let Some(segment_manifest) = snapshot_manifest.get(segment_id) else {
                delete_directories.push(segment_path);
                continue;
            };

            for (file, _local_version) in local_segment_manifest.file_versions() {
                let snapshot_version = segment_manifest.file_version(file);
                let is_removed = snapshot_version.is_none();

                if is_removed {
                    // If `file` is a regular file, delete it from disk, if it was
                    // *removed* from the snapshot
                    let path = segment_path.join(file);
                    delete_files.push(path);
                }

                // Snapshots don't include tracker journals, opening would replay the local one
                // onto the tracker the snapshot replaces
                if let Some(journal) = blobstore::tracker_journal_path(&segment_path.join(file))
                    && journal.exists()
                {
                    delete_files.push(journal);
                }
            }
        }

        let ShardDataFiles {
            wal_path: from_wal_path,
            segments_path: from_segments_path,
            // The segment manifest is regenerated when the holder is built, so it is not part of the
            // partial-snapshot merge plan.
            segment_manifest_path: _,
            newest_clocks_path: from_newest_clocks_path,
            oldest_clocks_path: from_oldest_clocks_path,
            applied_seq_path: from_applied_seq_path,
            generations_path: from_generations_path,
        } = get_shard_data_files(snapshot_path);

        let ShardDataFiles {
            wal_path: to_wal_path,
            segments_path: to_segments_path,
            segment_manifest_path: _,
            newest_clocks_path: to_newest_clocks_path,
            oldest_clocks_path: to_oldest_clocks_path,
            applied_seq_path: to_applied_seq_path,
            generations_path: to_generations_path,
        } = get_shard_data_files(shard_path);

        merge_directories.push((from_segments_path, to_segments_path));
        replace_directories.push((from_wal_path, to_wal_path));

        if from_newest_clocks_path.exists() {
            move_files.push((from_newest_clocks_path, to_newest_clocks_path));
        }

        if from_oldest_clocks_path.exists() {
            move_files.push((from_oldest_clocks_path, to_oldest_clocks_path));
        }

        if from_applied_seq_path.exists() {
            move_files.push((from_applied_seq_path, to_applied_seq_path));
        }

        // The recovered shard's generations, written when the snapshot was restored, see
        // `ShardHistory::restore`. Without them, from an older version, the shard must not
        // keep its own: it starts a new generation when it's loaded.
        if from_generations_path.exists() {
            move_files.push((from_generations_path, to_generations_path));
        } else if to_generations_path.exists() {
            delete_files.push(to_generations_path);
        }

        SnapshotMergePlan {
            move_files,
            replace_directories,
            merge_directories,
            delete_files,
            delete_directories,
        }
    }
}

#[derive(Debug, Default)]
pub struct SnapshotMergePlan {
    pub move_files: Vec<(PathBuf, PathBuf)>,
    pub replace_directories: Vec<(PathBuf, PathBuf)>,
    pub merge_directories: Vec<(PathBuf, PathBuf)>,
    pub delete_files: Vec<PathBuf>,
    pub delete_directories: Vec<PathBuf>,
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use segment::data_types::manifest::{FileVersion, SegmentManifest};
    use segment::pending_changes::pending_changes_log_path;
    use uuid::Uuid;

    use super::*;
    use crate::files::generations_path;

    /// Merging a partial snapshot removes the local journal of a Gridstore tracker, as opening
    /// would replay it onto the tracker the snapshot replaces
    #[test]
    fn test_partial_snapshot_merge_plan_removes_tracker_journals() {
        let shard_dir = tempfile::Builder::new().tempdir().unwrap();
        let snapshot_dir = tempfile::Builder::new().tempdir().unwrap();

        let segment_id = "segment";
        let storage_dir = segments_path(shard_dir.path())
            .join(segment_id)
            .join("payload_storage");
        fs::create_dir_all(&storage_dir).unwrap();
        fs::write(storage_dir.join("tracker.dat"), []).unwrap();
        fs::write(storage_dir.join("tracker_journal.dat"), []).unwrap();

        let mut manifest = SnapshotManifest::default();
        manifest.add(SegmentManifest {
            segment_id: segment_id.to_string(),
            segment_version: 1,
            file_versions: HashMap::from([(
                PathBuf::from("payload_storage/tracker.dat"),
                FileVersion::Version(1),
            )]),
        });

        let plan = SnapshotUtils::partial_snapshot_merge_plan(
            shard_dir.path(),
            &manifest,
            snapshot_dir.path(),
            &manifest,
        );
        assert_eq!(plan.delete_files, [storage_dir.join("tracker_journal.dat")]);
    }

    /// Each file must be in the snapshot or in the shard, except pending changes logs
    #[test]
    fn test_check_missing_files() {
        let shard_dir = tempfile::Builder::new().tempdir().unwrap();
        let snapshot_dir = tempfile::Builder::new().tempdir().unwrap();

        let segment_id = "segment";
        let shard_segment = segments_path(shard_dir.path()).join(segment_id);
        let snapshot_segment = segments_path(snapshot_dir.path()).join(segment_id);
        fs::create_dir_all(&shard_segment).unwrap();
        fs::create_dir_all(&snapshot_segment).unwrap();

        let skipped = PathBuf::from("skipped.dat");
        let sent = PathBuf::from("sent.dat");
        let log = pending_changes_log_path(Path::new(""), 0, Uuid::new_v4());
        fs::write(shard_segment.join(&skipped), []).unwrap();
        fs::write(snapshot_segment.join(&sent), []).unwrap();

        let mut manifest = SnapshotManifest::default();
        manifest.add(SegmentManifest {
            segment_id: segment_id.to_string(),
            segment_version: 1,
            file_versions: HashMap::from([
                (skipped.clone(), FileVersion::Version(1)),
                (sent, FileVersion::Version(1)),
                (log, FileVersion::Unversioned),
            ]),
        });

        let check_missing_files =
            || SnapshotUtils::check_missing_files(shard_dir.path(), snapshot_dir.path(), &manifest);
        check_missing_files().unwrap();

        fs::remove_file(shard_segment.join(&skipped)).unwrap();
        let err = check_missing_files().unwrap_err();
        assert!(matches!(err, OperationError::ValidationError { .. }));
        assert!(err.to_string().contains("skipped.dat"), "{err}");
    }

    /// Edge unpacks a snapshot without the generations file, which only server shards use
    #[test]
    fn test_unpack_snapshot_removes_snapshot_generations() {
        let source_dir = tempfile::Builder::new().tempdir().unwrap();
        fs::create_dir_all(segments_path(source_dir.path())).unwrap();
        fs::write(snapshot_generations_path(source_dir.path()), "{}").unwrap();

        let archive_dir = tempfile::Builder::new().tempdir().unwrap();
        let archive_path = archive_dir.path().join("shard.snapshot");
        let mut builder = tar::Builder::new(fs::File::create(&archive_path).unwrap());
        builder.append_dir_all(".", source_dir.path()).unwrap();
        builder.finish().unwrap();
        drop(builder);

        let target_dir = tempfile::Builder::new().tempdir().unwrap();
        SnapshotUtils::unpack_snapshot(&archive_path, target_dir.path()).unwrap();

        assert!(segments_path(target_dir.path()).is_dir());
        assert!(!snapshot_generations_path(target_dir.path()).exists());
        assert!(!generations_path(target_dir.path()).exists());
    }

    /// The recovered shard takes the generations restored into the snapshot, or none if the
    /// snapshot has none. It never keeps its own.
    #[test]
    fn test_partial_snapshot_merge_plan_replaces_generations() {
        let shard_dir = tempfile::Builder::new().tempdir().unwrap();
        let snapshot_dir = tempfile::Builder::new().tempdir().unwrap();
        let manifest = SnapshotManifest::default();

        let shard_generations = generations_path(shard_dir.path());
        let snapshot_generations = generations_path(snapshot_dir.path());
        fs::write(&shard_generations, "[]").unwrap();

        let plan = SnapshotUtils::partial_snapshot_merge_plan(
            shard_dir.path(),
            &manifest,
            snapshot_dir.path(),
            &manifest,
        );
        assert_eq!(plan.delete_files, std::slice::from_ref(&shard_generations));
        assert!(plan.move_files.is_empty());

        // A shard without generations, such as an Edge shard, has nothing to delete
        let edge_dir = tempfile::Builder::new().tempdir().unwrap();
        let plan = SnapshotUtils::partial_snapshot_merge_plan(
            edge_dir.path(),
            &manifest,
            snapshot_dir.path(),
            &manifest,
        );
        assert!(plan.delete_files.is_empty());

        fs::write(&snapshot_generations, "[]").unwrap();

        let plan = SnapshotUtils::partial_snapshot_merge_plan(
            shard_dir.path(),
            &manifest,
            snapshot_dir.path(),
            &manifest,
        );
        assert!(plan.delete_files.is_empty());
        assert_eq!(plan.move_files, [(snapshot_generations, shard_generations)]);
    }
}
