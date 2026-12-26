use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::io::{self, BufReader, Cursor, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;

use byteorder::ReadBytesExt as _;
use common::bitvec::BitVec;
use common::fs::{OneshotFile, sync_parent_dir};
use common::types::PointOffsetType;
use fs_err::File;
use itertools::Itertools;
use parking_lot::Mutex;

use super::change::{
    MAPPING_FRAME_HEADER_SIZE, MAPPING_FRAME_TAG, MAX_MAPPING_FRAME_PAYLOAD, MappingChange,
    encode_framed_changes, frame_header_crc, read_entry, read_entry_with_tag,
};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::id_tracker::point_mappings::{FileEndianess, PointMappings};
use crate::types::PointIdType;

const FILE_MAPPINGS: &str = "mutable_id_tracker.mappings";

pub(crate) fn mappings_path(segment_path: &Path) -> PathBuf {
    segment_path.join(FILE_MAPPINGS)
}

/// Store new mapping changes, appending them to the given file as a CRC32C-framed batch.
pub(super) fn store_mapping_changes(
    mappings_path: &Path,
    changes: &[MappingChange],
    persisted_mappings_size: &AtomicU64,
) -> OperationResult<()> {
    if changes.is_empty() {
        return Ok(());
    }

    // Create or open file in append mode to write new changes to the end
    let mut file = File::options()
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
            // Use a separate writable handle because an append-only handle cannot truncate on Windows.
            File::options()
                .write(true)
                .truncate(false)
                .open(mappings_path)
                .and_then(|f| f.set_len(file_start_appending))
                .map_err(|err| {
                    OperationError::service_error(format!(
                        "Failed to truncate mutable ID tracker mappings file that is too large: {err}"
                    ))
                })?;
        }
        // File is smaller than expected, indicates a bug we cannot recover from
        Ordering::Less => {
            return Err(OperationError::service_error(format!(
                "Mutable ID tracker mappings file size is less than persisted mappings size, cannot append new mappings (file size: {file_len}, persisted mappings size: {file_start_appending})",
            )));
        }
    }

    log::trace!("writing mapping changes to {mappings_path:?}: {changes:?}");

    // Serialize all entries into a single CRC32C-framed buffer so appending them happens in one
    // write call and any torn or zero-filled flush is detected atomically on load.
    let mut buffer = Vec::new();
    encode_framed_changes(changes, &mut buffer).map_err(|err| {
        OperationError::service_error(format!(
            "Failed to serialize ID tracker point mappings ({}): {err}",
            mappings_path.display(),
        ))
    })?;

    file.write_all(&buffer).map_err(|err| {
        OperationError::service_error(format!(
            "Failed to persist ID tracker point mappings ({}): {err}",
            mappings_path.display(),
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

    // Persist the directory entry for a newly created file. Keyed on `file_start_appending == 0`
    // rather than `!exists()` so a retry after a failed first flush also syncs the directory.
    if file_start_appending == 0 {
        sync_parent_dir(mappings_path)?;
    }

    // Update persisted mappings size.
    persisted_mappings_size.store(new_persisted_size, std::sync::atomic::Ordering::Relaxed);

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
/// If the file ends with an incomplete, torn, or zero-filled tail from an unfinished flush,
/// it is truncated from the file.
pub(super) fn load_mappings(
    mappings_path: &Path,
    deferred_internal_id: Option<PointOffsetType>,
    has_version: impl Fn(PointOffsetType) -> bool,
) -> OperationResult<LoadedMappings> {
    let file = OneshotFile::open(mappings_path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::new(file);

    let (mappings, abandoned_relocations) =
        replay_mappings(&mut reader, deferred_internal_id, has_version)?;

    let read_to = reader.stream_position()?;
    reader.into_inner().drop_cache()?;

    // If reader is not fully exhausted, there's an incomplete or torn tail at the end, truncate the file
    // It can happen on crash or power loss while flushing. We must truncate the file here to not
    // corrupt new entries we append to the file
    debug_assert!(read_to <= file_len, "cannot read past the end of the file");
    if read_to < file_len {
        log::warn!(
            "Mutable ID tracker mappings file ends with incomplete entry, removing last {} bytes and assuming automatic recovery by WAL",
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

/// One decoded record from the mappings log stream.
pub(super) enum MappingRecord {
    /// A single entry from a legacy unframed log, with the byte offset where it started.
    Legacy {
        change: MappingChange,
        start_offset: u64,
    },
    /// Entries decoded from a CRC32C-verified framed batch.
    Framed(Vec<MappingChange>),
    /// All bytes from `offset` to EOF are `0x00`, indicating a file whose size reached disk on
    /// power loss before its newly appended contents did. The reader is positioned at `offset`.
    ZeroTail,
}

/// Returns `true` if every remaining byte in `reader` up to EOF is `0x00`.
fn is_all_zero_to_eof<R: Read>(reader: &mut R) -> io::Result<bool> {
    let mut buf = [0u8; 4096];
    loop {
        let read = reader.read(&mut buf)?;
        if read == 0 {
            return Ok(true);
        }
        if buf[..read].iter().any(|&b| b != 0) {
            return Ok(false);
        }
    }
}

/// Decode all legacy entries packed inside a CRC32C-verified frame payload.
fn decode_frame_payload(payload: &[u8]) -> io::Result<Vec<MappingChange>> {
    let mut cursor = Cursor::new(payload);
    let mut entries = Vec::new();
    while (cursor.position() as usize) < payload.len() {
        let (entry, _) = read_entry(&mut cursor)?;
        entries.push(entry);
    }
    if entries.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Corrupted ID tracker mapping storage, empty mapping frame payload",
        ));
    }
    Ok(entries)
}

/// Read the next record from a mappings log stream, supporting both legacy unframed entries
/// (tags `1..=6`) and CRC32C-framed batches (tag `7`).
///
/// On an incomplete trailing entry/frame, a torn trailing frame whose CRC fails at the end of the
/// file, or an all-zero tail to EOF, rewinds `reader` to `position` and returns `Ok(None)` (or
/// `Ok(Some(MappingRecord::ZeroTail))` for an all-zero tail).
fn read_next_record<R: Read + Seek>(
    reader: &mut R,
    position: &mut u64,
    end_pos: u64,
) -> io::Result<Option<MappingRecord>> {
    let remaining = end_pos.saturating_sub(*position);
    if remaining == 0 {
        return Ok(None);
    }

    let tag = match reader.read_u8() {
        Ok(tag) => tag,
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            reader.seek(io::SeekFrom::Start(*position))?;
            return Ok(None);
        }
        Err(err) => return Err(err),
    };

    if tag == MAPPING_FRAME_TAG {
        if remaining < MAPPING_FRAME_HEADER_SIZE as u64 {
            reader.seek(io::SeekFrom::Start(*position))?;
            return Ok(None);
        }

        let payload_len = reader.read_u32::<FileEndianess>()?;
        let payload_crc = reader.read_u32::<FileEndianess>()?;
        let header_crc = reader.read_u32::<FileEndianess>()?;

        // Verify the header CRC before trusting `payload_len` or `payload_crc`. A mid-file bit
        // flip in `payload_len` (even one that stretches past EOF) fails here while non-zero bytes
        // follow the header, so it errors loudly instead of silently truncating valid frames.
        // Only a zero-extended tail from a power loss mid-header has all zeros after the header.
        if header_crc != frame_header_crc(payload_len, payload_crc) {
            if is_all_zero_to_eof(reader)? {
                reader.seek(io::SeekFrom::Start(*position))?;
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Corrupted ID tracker mapping storage, CRC32C mismatch in mapping frame header",
            ));
        }

        if payload_len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Corrupted ID tracker mapping storage, empty mapping frame",
            ));
        }
        if payload_len as usize > MAX_MAPPING_FRAME_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "Corrupted ID tracker mapping storage, frame payload length {payload_len} exceeds sanity limit {MAX_MAPPING_FRAME_PAYLOAD}"
                ),
            ));
        }

        let frame_size = MAPPING_FRAME_HEADER_SIZE as u64 + u64::from(payload_len);
        if frame_size > remaining {
            // `payload_len` passed `header_crc`, so this is genuinely an incomplete trailing frame.
            reader.seek(io::SeekFrom::Start(*position))?;
            return Ok(None);
        }

        let mut payload = vec![0u8; payload_len as usize];
        reader.read_exact(&mut payload)?;

        let actual_crc = crc32c::crc32c(&payload);
        if actual_crc != payload_crc {
            // A CRC mismatch on the trailing frame (or followed only by zero-extended tail bytes)
            // is an unfinished flush; non-zero bytes after it indicate mid-file corruption.
            let is_tail = frame_size == remaining || is_all_zero_to_eof(reader)?;
            if is_tail {
                reader.seek(io::SeekFrom::Start(*position))?;
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Corrupted ID tracker mapping storage, CRC32C mismatch in mapping frame",
            ));
        }

        let entries = decode_frame_payload(&payload)?;
        *position += frame_size;
        return Ok(Some(MappingRecord::Framed(entries)));
    }

    if tag == 0 {
        if is_all_zero_to_eof(reader)? {
            reader.seek(io::SeekFrom::Start(*position))?;
            return Ok(Some(MappingRecord::ZeroTail));
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Corrupted ID tracker mapping storage, got malformed mapping change byte 0x00",
        ));
    }

    match read_entry_with_tag(tag, reader) {
        Ok((change, read_bytes)) => {
            let start_offset = *position;
            *position += read_bytes;
            Ok(Some(MappingRecord::Legacy {
                change,
                start_offset,
            }))
        }
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            reader.seek(io::SeekFrom::Start(*position))?;
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// Stream [`MappingRecord`]s from `reader`, rewinding to the last complete record on a torn or
/// zero-filled tail.
pub(super) fn read_mapping_records<R>(
    mut reader: R,
) -> impl Iterator<Item = OperationResult<MappingRecord>>
where
    R: Read + Seek,
{
    let init = (|| -> io::Result<(u64, u64)> {
        let start = reader.stream_position()?;
        let end = reader.seek(io::SeekFrom::End(0))?;
        reader.seek(io::SeekFrom::Start(start))?;
        Ok((start, end))
    })();

    let (mut position, end_pos, mut init_err) = match init {
        Ok((start, end)) => (start, end, None),
        Err(err) => (0, 0, Some(err)),
    };
    let mut done = false;

    std::iter::from_fn(move || {
        if done {
            return None;
        }
        if let Some(err) = init_err.take() {
            done = true;
            return Some(Err(OperationError::from(err)));
        }

        match read_next_record(&mut reader, &mut position, end_pos) {
            Ok(Some(MappingRecord::ZeroTail)) => {
                done = true;
                Some(Ok(MappingRecord::ZeroTail))
            }
            Ok(Some(record)) => Some(Ok(record)),
            Ok(None) => {
                done = true;
                None
            }
            Err(err) => {
                done = true;
                Some(Err(OperationError::from(err)))
            }
        }
    })
}

/// Iterate over mapping changes from the given reader
///
/// The iterator ends when the end of the file is reached, at a torn/zero-filled tail, or when an
/// error occurred. On normal termination or a torn/zero-filled tail, the reader is positioned
/// immediately after the last complete entry or frame.
///
/// ## Error
///
/// An error item is returned if reading a mapping change fails due to malformed data. Then the
/// iterator will not produce any more items.
#[cfg(test)]
pub(super) fn read_mappings_iter<R>(
    reader: R,
) -> impl Iterator<Item = OperationResult<MappingChange>>
where
    R: Read + Seek,
{
    use std::collections::VecDeque;

    let mut records = read_mapping_records(reader);
    let mut buffered: VecDeque<MappingChange> = VecDeque::new();

    std::iter::from_fn(move || {
        loop {
            if let Some(change) = buffered.pop_front() {
                return Some(Ok(change));
            }
            match records.next()? {
                Ok(MappingRecord::Legacy {
                    change,
                    start_offset: _,
                }) => return Some(Ok(change)),
                Ok(MappingRecord::Framed(entries)) => {
                    buffered.extend(entries);
                }
                Ok(MappingRecord::ZeroTail) => return None,
                Err(err) => return Some(Err(err)),
            }
        }
    })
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
    Ok(replay_mappings(reader, deferred_internal_id, has_version)?.0)
}

fn apply_mapping_change(
    mappings: &mut PointMappings,
    abandoned: &mut HashSet<PointIdType>,
    has_version: &impl Fn(PointOffsetType) -> bool,
    change: MappingChange,
) {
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
    mut reader: R,
    deferred_internal_id: Option<PointOffsetType>,
    has_version: impl Fn(PointOffsetType) -> bool,
) -> OperationResult<(PointMappings, Vec<PointIdType>)>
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

    // Hold the last legacy unframed entry until we see what follows it: on a pre-upgrade unframed
    // log whose tail was zero-filled mid-entry by a power loss, an `Insert` whose slot bytes were
    // zeroed can look syntactically valid while naming a slot already owned by another point.
    // Newly written batches are CRC32C-framed and never reach this fallback.
    let mut pending_legacy: Option<(MappingChange, u64)> = None;
    let mut rewind_to: Option<u64> = None;

    for record in read_mapping_records(&mut reader) {
        match record? {
            MappingRecord::Legacy {
                change,
                start_offset,
            } => {
                if let Some((prev, _)) = pending_legacy.replace((change, start_offset)) {
                    apply_mapping_change(&mut mappings, &mut abandoned, &has_version, prev);
                }
            }
            MappingRecord::Framed(entries) => {
                if let Some((prev, _)) = pending_legacy.take() {
                    apply_mapping_change(&mut mappings, &mut abandoned, &has_version, prev);
                }
                for change in entries {
                    apply_mapping_change(&mut mappings, &mut abandoned, &has_version, change);
                }
            }
            MappingRecord::ZeroTail => {
                if let Some((prev, start_offset)) = pending_legacy.take() {
                    let is_torn_legacy_insert = matches!(
                        prev,
                        MappingChange::Insert(external_id, internal_id)
                            if mappings
                                .external_id(internal_id)
                                .is_some_and(|owner| owner != external_id)
                    );
                    if is_torn_legacy_insert {
                        log::warn!(
                            "Dropping torn legacy mapping entry at offset {start_offset} before zero-filled tail",
                        );
                        rewind_to = Some(start_offset);
                    } else {
                        apply_mapping_change(&mut mappings, &mut abandoned, &has_version, prev);
                    }
                }
                break;
            }
        }
    }

    if let Some((prev, _)) = pending_legacy.take() {
        apply_mapping_change(&mut mappings, &mut abandoned, &has_version, prev);
    }

    if let Some(offset) = rewind_to {
        reader.seek(io::SeekFrom::Start(offset))?;
    }

    let mut abandoned = abandoned.into_iter().collect_vec();
    abandoned.sort_unstable();

    Ok((mappings, abandoned))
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
