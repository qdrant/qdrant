use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;

use common::bitvec::BitVec;
use common::fs::OneshotFile;
use common::types::PointOffsetType;
use fs_err::File;
use itertools::Itertools;
use parking_lot::Mutex;

use super::change::{MappingChange, read_entry, write_entry};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::id_tracker::point_mappings::PointMappings;
use crate::types::PointIdType;

const FILE_MAPPINGS: &str = "mutable_id_tracker.mappings";

pub(crate) fn mappings_path(segment_path: &Path) -> PathBuf {
    segment_path.join(FILE_MAPPINGS)
}

/// Store new mapping changes, appending them to the given file
pub(super) fn store_mapping_changes(
    mappings_path: &Path,
    changes: &Vec<MappingChange>,
    persisted_mappings_size: &AtomicU64,
) -> OperationResult<()> {
    // Create or open file in append mode to write new changes to the end
    let file = File::options()
        .create(true)
        .append(true)
        .open(mappings_path)?;

    // Ensure correct file length to not corrupt mappings when appending
    let file_len = file
        .metadata()
        .map_err(|err| {
            OperationError::service_error(format!(
                "Failed to get ID tracker mappings file size: {err}"
            ))
        })?
        .len();
    let file_start_appending = persisted_mappings_size.load(std::sync::atomic::Ordering::Relaxed);
    match file_len.cmp(&file_start_appending) {
        // File size is what we expect, continue normally
        Ordering::Equal => {}
        // File is larger than expected, previous flush might not have completed properly
        // Clean up by truncating to what we expect, then append
        // May happen if system is out of disk space and the file cannot be grown
        Ordering::Greater => {
            file.set_len(file_start_appending)
                .map_err(|err| OperationError::service_error(
                    format!("Failed to truncate mutable ID tracker mappings file that is too large, ignoring: {err}"),
                ))?;
        }
        // File is smaller than expected, indicates a bug we cannot recover from
        Ordering::Less => {
            return Err(OperationError::service_error(format!(
                "Mutable ID tracker mappings file size is less than persisted mappings size, cannot append new mappings (file size: {file_len}, persisted mappings size: {file_start_appending})",
            )));
        }
    }

    let mut writer = BufWriter::new(file);

    log::trace!("writing mapping changes to {mappings_path:?}: {changes:?}");

    write_mapping_changes(&mut writer, changes).map_err(|err| {
        OperationError::service_error(format!(
            "Failed to persist ID tracker point mappings ({}): {err}",
            mappings_path.display(),
        ))
    })?;

    writer.flush()?;
    let mut file = writer.into_inner().map_err(|err| {
        OperationError::service_error(format!(
            "Failed to flush ID tracker point mappings write buffer: {err}"
        ))
    })?;

    // Get new persisted size as a position after writing all changes.
    // Stream position is used here to handle cases where the pending changes are shorter than non-persisted part.
    let new_persisted_size = file.stream_position().map_err(|err| {
        OperationError::service_error(format!(
            "Failed to get new persisted size of ID tracker mappings: {err}"
        ))
    })?;

    // Explicitly fsync file contents to ensure durability
    file.sync_all().map_err(|err| {
        OperationError::service_error(format!("Failed to fsync ID tracker point mappings: {err}"))
    })?;

    // Update persisted mappings size.
    persisted_mappings_size.store(new_persisted_size, std::sync::atomic::Ordering::Relaxed);

    Ok(())
}

/// Serializes pending point mapping changes into the given writer
///
/// ## File format
///
/// All entries have a variable size and are simply concatenated. Each entry has a 1-byte header
/// which specifies the change type and implies the length of the entry.
///
/// See [`read_entry`] and [`write_entry`] for more details.
fn write_mapping_changes<W: Write>(
    mut writer: W,
    changes: &Vec<MappingChange>,
) -> OperationResult<()> {
    for &change in changes {
        write_entry(&mut writer, change)?;
    }

    // Explicitly flush writer to catch IO errors
    writer.flush()?;

    Ok(())
}

/// Mappings loaded from the mappings log, see [`load_mappings`].
pub(super) struct LoadedMappings {
    pub mappings: PointMappings,
    /// Points whose last insert in the log was abandoned and that stay on their previous copy,
    /// see [`replay_mappings`]. Ordered by external id.
    pub abandoned_relocations: Vec<PointIdType>,
    /// Byte offset just past the last complete entry, the expected length of the log.
    pub read_to: u64,
}

/// Load point mappings from the given file.
/// Returns loaded point mappings and the number of bytes read from the file.
///
/// If the file ends with an unfinished flush, it is truncated from the file: an incomplete entry,
/// zeros, or both. See [`read_mappings_iter`] and [`is_torn_insert`].
pub(super) fn load_mappings(
    mappings_path: &Path,
    deferred_internal_id: Option<PointOffsetType>,
    has_version: impl Fn(PointOffsetType) -> bool,
) -> OperationResult<LoadedMappings> {
    let file = OneshotFile::open(mappings_path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::new(file);

    let ReplayedMappings {
        mappings,
        abandoned_relocations,
        torn_bytes,
    } = replay_mappings(&mut reader, deferred_internal_id, has_version)?;

    let read_to = reader.stream_position()? - torn_bytes;
    reader.into_inner().drop_cache()?;

    // If reader is not fully exhausted, there's an unfinished flush at the end, truncate the file
    // It can happen on crash while flushing. We must truncate the file here to not corrupt new
    // entries we append to the file
    debug_assert!(read_to <= file_len, "cannot read past the end of the file");
    if read_to < file_len {
        log::warn!(
            "Mutable ID tracker mappings file ends with an unfinished flush, removing last {} bytes and assuming automatic recovery by WAL",
            file_len - read_to,
        );
        let file = File::options()
            .write(true)
            .truncate(false)
            .open(mappings_path)?;
        file.set_len(read_to)?;
        file.sync_all()?;
    }

    Ok(LoadedMappings {
        mappings,
        abandoned_relocations,
        read_to,
    })
}

/// Iterate over mapping changes from the given reader
///
/// Each non-errorous item is a tuple of the mapping change and the number of bytes read so far.
///
/// The iterator ends when the end of the file is reached, or when an error occurred. An incomplete
/// entry and a tail of only zeros both count as the end of the file, and the reader is left at the
/// start of them. Zeros are what a power loss leaves if the new file size reached the disk but the
/// new contents did not. No entry starts with a zero byte.
///
/// ## Error
///
/// An error item is returned if reading a mapping change fails due to malformed data. Then the
/// iterator will not produce any more items.
pub(super) fn read_mappings_iter<R>(
    mut reader: R,
) -> impl Iterator<Item = OperationResult<MappingChange>>
where
    R: Read + Seek,
{
    let mut position = reader.stream_position().unwrap_or(0);

    // Keep reading until end of file or error
    std::iter::from_fn(move || match read_entry(&mut reader) {
        Ok((entry, read_bytes)) => {
            position += read_bytes;
            Some(Ok(entry))
        }
        // Done reading if end of file is reached
        // Explicitly seek to after last read entry, allows to detect if full file was read
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            match reader.seek(io::SeekFrom::Start(position)) {
                Ok(_) => None,
                Err(err) => Some(Err(err.into())),
            }
        }
        Err(err) if err.kind() == io::ErrorKind::InvalidData => {
            match seek_to_zero_tail(&mut reader, position) {
                Ok(true) => None,
                // Propagate deserialization error
                Ok(false) => Some(Err(err.into())),
                Err(err) => Some(Err(err.into())),
            }
        }
        Err(err) => Some(Err(err.into())),
    })
    // Can't read any more data reliably after first error
    .take_while_inclusive(|item| item.is_ok())
}

/// Whether there are only zeros from `position` to the end of the file. If so, the reader is left at
/// `position`.
fn seek_to_zero_tail<R: Read + Seek>(reader: &mut R, position: u64) -> io::Result<bool> {
    reader.seek(io::SeekFrom::Start(position))?;

    for byte in BufReader::new(&mut *reader).bytes() {
        if byte? != 0 {
            return Ok(false);
        }
    }

    reader.seek(io::SeekFrom::Start(position))?;
    Ok(true)
}

/// Whether `change`, the last entry in the log, is an insert of which only the first part was
/// written, the rest reading as zeros.
///
/// Such an entry parses, but names a lower slot than was written, and maybe another point. Slots are
/// handed out in order and never reused, so an insert either claims a slot above all slots before
/// it, or relinks a point to a slot it already holds. Anything else was not written completely.
///
/// A torn delete can't be recognized, as it names no slot.
fn is_torn_insert(mappings: &PointMappings, change: MappingChange) -> bool {
    match change {
        MappingChange::Insert(external_id, internal_id) => {
            (internal_id as usize) < mappings.total_point_count()
                && !mappings.heads(&external_id).contains(&internal_id)
        }
        MappingChange::Delete(_) | MappingChange::DeleteVersioned(_, _) => false,
    }
}

/// Read point mappings from the given reader
///
/// Returns loaded point mappings, see [`replay_mappings`].
#[cfg(test)]
pub(super) fn read_mappings<R>(
    reader: R,
    deferred_internal_id: Option<PointOffsetType>,
    has_version: impl Fn(PointOffsetType) -> bool,
) -> OperationResult<PointMappings>
where
    R: Read + Seek,
{
    Ok(replay_mappings(reader, deferred_internal_id, has_version)?.mappings)
}

/// Result of [`replay_mappings`].
struct ReplayedMappings {
    mappings: PointMappings,
    /// See [`LoadedMappings::abandoned_relocations`].
    abandoned_relocations: Vec<PointIdType>,
    /// Size of the last entry if it was not applied because it is torn, see [`is_torn_insert`].
    /// The reader is left after this entry.
    torn_bytes: u64,
}

/// Replay the mappings log from the given reader.
///
/// `has_version` tells whether a slot has a persisted version. An insert into a slot without one
/// is abandoned: its flush stopped between mappings and versions. For a point still linked
/// elsewhere, which is how an append-only mutation relocates a point to a fresh slot of the same
/// segment, the abandoned insert is not applied and the point stays on its previous copy, the
/// last one fully persisted. Linking the fresh slot would tombstone the previous copy, and the
/// inconsistency fix would then drop the point altogether. A point linked nowhere else is linked
/// as before, and the inconsistency fix drops it.
///
/// `has_version` is only reliable on the first load after the crash: a later version write for a
/// higher slot zero-fills the abandoned slot's entry and makes it look committed.
///
/// Returns the mappings, and the points whose last insert was abandoned and that stay on their
/// previous copy. The log still names the abandoned slot as theirs: the caller has to relink them
/// to their previous copy in the log, see
/// [`MutableIdTracker::open`](super::MutableIdTracker::open).
///
/// See <https://github.com/qdrant/qdrant/pull/11633> for how points were lost and why keeping the
/// previous copy is safe, and <https://github.com/qdrant/qdrant/pull/11641> for the relink.
fn replay_mappings<R>(
    reader: R,
    deferred_internal_id: Option<PointOffsetType>,
    has_version: impl Fn(PointOffsetType) -> bool,
) -> OperationResult<ReplayedMappings>
where
    R: Read + Seek,
{
    // Replay the persisted change log through the canonical mutators rather
    // than accumulating into a single flat map per id-type. A flat
    // `external -> internal` map can only hold one head per external id, so it
    // collapses the active+deferred coexistence case (the same external id
    // linked first to an active slot, then to a deferred one via sequential
    // `set_link`) down to the last write, silently dropping the other head and
    // orphaning its slot. The log *is* the sequence of `set_link`/`drop` calls
    // that produced the live in-memory state, so replaying it through those
    // same functions reconstructs that state exactly — both heads, the
    // shadowed bit, and `deferred_deleted_count` — with no logic duplication.
    let mut mappings = PointMappings::new(
        BitVec::new(),
        Vec::new(),
        BTreeMap::new(),
        BTreeMap::new(),
        deferred_internal_id,
    );

    // Points whose last insert so far was abandoned while they stayed on their previous copy
    let mut abandoned = HashSet::new();

    let mut torn_bytes = 0;

    let mut changes = read_mappings_iter(reader).peekable();
    while let Some(change) = changes.next() {
        let change = change?;

        if changes.peek().is_none() && is_torn_insert(&mappings, change) {
            torn_bytes = change.operation_size() as u64;
            break;
        }

        match change {
            MappingChange::Insert(external_id, internal_id)
                if !has_version(internal_id) && mappings.heads(&external_id).next().is_some() =>
            {
                // Keep the slot allocated: its storages may already hold data written for it
                mappings.reserve_slot(internal_id);
                abandoned.insert(external_id);
            }
            MappingChange::Insert(external_id, internal_id) => {
                mappings.set_link(external_id, internal_id);
                abandoned.remove(&external_id);
            }
            MappingChange::Delete(external_id) | MappingChange::DeleteVersioned(external_id, _) => {
                mappings.drop(external_id);
                abandoned.remove(&external_id);
            }
        }
    }

    let mut abandoned_relocations = abandoned.into_iter().collect_vec();
    abandoned_relocations.sort_unstable();

    Ok(ReplayedMappings {
        mappings,
        abandoned_relocations,
        torn_bytes,
    })
}

pub(super) fn reconcile_persisted_mapping_changes(
    pending: &Mutex<Vec<MappingChange>>,
    changes: &[MappingChange],
) {
    let mut pending = pending.lock();

    // Count how many entries are equal in both lists
    // With concurrent flushers it is possible that the beginning of the lists doesn't match. Since
    // each event is idempotent it is not a problem, and we can store everything again in the next
    // iteration.
    let count = pending
        .iter()
        .zip(changes)
        .take_while(|(pending, persisted)| pending == persisted)
        .count();

    pending.drain(0..count);
}
