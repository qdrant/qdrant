use std::io::{self, Read, Write};

use byteorder::{ReadBytesExt, WriteBytesExt};
use common::types::PointOffsetType;
use uuid::Uuid;

use crate::common::operation_error::OperationResult;
use crate::id_tracker::point_mappings::FileEndianess;
use crate::types::{PointIdType, SeqNumberType};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum MappingChange {
    Insert(PointIdType, PointOffsetType),
    Delete(PointIdType),
    /// A delete with the version of the batch that wrote it, see
    /// [`delete_versions`](crate::id_tracker::delete_versions). Means the same as a plain
    /// [`Delete`](Self::Delete) to everyone but a follower that gates deletes.
    DeleteVersioned(PointIdType, SeqNumberType),
}

impl MappingChange {
    fn change_type(&self) -> MappingChangeType {
        match self {
            Self::Insert(PointIdType::NumId(_), _) => MappingChangeType::InsertNum,
            Self::Insert(PointIdType::Uuid(_), _) => MappingChangeType::InsertUuid,
            Self::Delete(PointIdType::NumId(_)) => MappingChangeType::DeleteNum,
            Self::Delete(PointIdType::Uuid(_)) => MappingChangeType::DeleteUuid,
            Self::DeleteVersioned(PointIdType::NumId(_), _) => {
                MappingChangeType::DeleteNumVersioned
            }
            Self::DeleteVersioned(PointIdType::Uuid(_), _) => {
                MappingChangeType::DeleteUuidVersioned
            }
        }
    }
}

/// Leading tag byte of a CRC32C-framed batch of [`MappingChange`] entries.
///
/// Framed batches are backward-compatible with legacy unframed logs whose entries start with tag
/// bytes `1..=6` ([`MappingChangeType`]):
///
/// ```text
/// +------------------+------------------+------------------+-----------------+-------------------------------------+
/// | tag: u8 (= 0x07) | payload_len: u32 | payload_crc: u32 | header_crc: u32 | payload: serialized legacy entries  |
/// +------------------+------------------+------------------+-----------------+-------------------------------------+
/// ```
///
/// `header_crc` is the CRC32C of the preceding 9 header bytes (`tag`, `payload_len`, `payload_crc`),
/// so a mid-file bit flip in `payload_len` (even one that stretches past EOF) is detected as header
/// corruption rather than mistaken for an incomplete trailing frame.
///
/// A frame is always non-empty (`payload_len > 0`), so a zero-filled tail from an unfinished flush
/// can never decode as a valid frame, and any partial/zeroed byte inside a frame fails CRC32C
/// instead of silently morphing into a different insert or delete.
pub(super) const MAPPING_FRAME_TAG: u8 = 7;

/// Size in bytes of a framed batch header
/// (`tag: u8` + `payload_len: u32` + `payload_crc: u32` + `header_crc: u32`).
pub(super) const MAPPING_FRAME_HEADER_SIZE: usize =
    size_of::<u8>() + size_of::<u32>() + size_of::<u32>() + size_of::<u32>();

/// Maximum payload size of a single framed batch in bytes, keeping lengths bounded well below
/// `u32::MAX` while fitting millions of entries in a single frame.
pub(super) const MAX_MAPPING_FRAME_PAYLOAD: usize = 64 * 1024 * 1024;

/// Compute the CRC32C checksum covering a frame's leading `tag`, `payload_len`, and `payload_crc`.
pub(super) fn frame_header_crc(payload_len: u32, payload_crc: u32) -> u32 {
    let mut header = [0u8; size_of::<u8>() + size_of::<u32>() + size_of::<u32>()];
    header[0] = MAPPING_FRAME_TAG;
    header[1..5].copy_from_slice(&payload_len.to_le_bytes());
    header[5..9].copy_from_slice(&payload_crc.to_le_bytes());
    crc32c::crc32c(&header)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum MappingChangeType {
    InsertNum = 1,
    InsertUuid = 2,
    DeleteNum = 3,
    DeleteUuid = 4,
    DeleteNumVersioned = 5,
    DeleteUuidVersioned = 6,
}

const _: () = assert!(MappingChangeType::from_byte(MAPPING_FRAME_TAG).is_none());

impl MappingChangeType {
    pub(super) const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            x if x == Self::InsertNum as u8 => Some(Self::InsertNum),
            x if x == Self::InsertUuid as u8 => Some(Self::InsertUuid),
            x if x == Self::DeleteNum as u8 => Some(Self::DeleteNum),
            x if x == Self::DeleteUuid as u8 => Some(Self::DeleteUuid),
            x if x == Self::DeleteNumVersioned as u8 => Some(Self::DeleteNumVersioned),
            x if x == Self::DeleteUuidVersioned as u8 => Some(Self::DeleteUuidVersioned),
            _ => None,
        }
    }

    /// Get size of the persisted operation in bytes
    ///
    /// +-----------------------+-----------------------+------------------+
    /// | MappingChangeType: u8 | Number/UUID: u64/u128 | Internal ID: u32 |
    /// +-----------------------+-----------------------+------------------+
    ///
    /// Deletion changes are serialized as follows:
    ///
    /// +-----------------------+-----------------------+
    /// | MappingChangeType: u8 | Number/UUID: u64/u128 |
    /// +-----------------------+-----------------------+
    ///
    /// Versioned deletion changes are serialized as follows:
    ///
    /// +-----------------------+-----------------------+--------------+
    /// | MappingChangeType: u8 | Number/UUID: u64/u128 | Version: u64 |
    /// +-----------------------+-----------------------+--------------+
    const fn operation_size(self) -> usize {
        match self {
            Self::InsertNum => size_of::<u8>() + size_of::<u64>() + size_of::<u32>(),
            Self::InsertUuid => size_of::<u8>() + size_of::<u128>() + size_of::<u32>(),
            Self::DeleteNum => size_of::<u8>() + size_of::<u64>(),
            Self::DeleteUuid => size_of::<u8>() + size_of::<u128>(),
            Self::DeleteNumVersioned => size_of::<u8>() + size_of::<u64>() + size_of::<u64>(),
            Self::DeleteUuidVersioned => size_of::<u8>() + size_of::<u128>() + size_of::<u64>(),
        }
    }
}

/// Deserialize a single mapping change entry from the given reader
///
/// This function reads exact one entry which means after calling this function, the reader
/// will be at the start of the next entry.
///
/// The number of bytes read is returned on successful read.
pub(super) fn read_entry<R: Read>(reader: &mut R) -> io::Result<(MappingChange, u64)> {
    let change_type = reader.read_u8()?;
    read_entry_with_tag(change_type, reader)
}

/// Deserialize a single mapping change entry whose leading `change_type` byte has already been
/// read from `reader`.
///
/// The returned byte count includes the leading `change_type` byte.
pub(super) fn read_entry_with_tag<R: Read>(
    change_type: u8,
    reader: &mut R,
) -> io::Result<(MappingChange, u64)> {
    let change_type = MappingChangeType::from_byte(change_type).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Corrupted ID tracker mapping storage, got malformed mapping change byte {change_type:#04X}"),
        )
    })?;

    // Size of persisted operation in bytes
    let operation_size = change_type.operation_size() as u64;

    match change_type {
        MappingChangeType::InsertNum => {
            let external_id = PointIdType::NumId(reader.read_u64::<FileEndianess>()?);
            let internal_id = reader.read_u32::<FileEndianess>()? as PointOffsetType;
            Ok((
                MappingChange::Insert(external_id, internal_id),
                operation_size,
            ))
        }
        MappingChangeType::InsertUuid => {
            let external_id =
                PointIdType::Uuid(Uuid::from_u128_le(reader.read_u128::<FileEndianess>()?));
            let internal_id = reader.read_u32::<FileEndianess>()? as PointOffsetType;
            Ok((
                MappingChange::Insert(external_id, internal_id),
                operation_size,
            ))
        }
        MappingChangeType::DeleteNum => {
            let external_id = PointIdType::NumId(reader.read_u64::<FileEndianess>()?);
            Ok((MappingChange::Delete(external_id), operation_size))
        }
        MappingChangeType::DeleteUuid => {
            let external_id =
                PointIdType::Uuid(Uuid::from_u128_le(reader.read_u128::<FileEndianess>()?));
            Ok((MappingChange::Delete(external_id), operation_size))
        }
        MappingChangeType::DeleteNumVersioned => {
            let external_id = PointIdType::NumId(reader.read_u64::<FileEndianess>()?);
            let version = reader.read_u64::<FileEndianess>()?;
            Ok((
                MappingChange::DeleteVersioned(external_id, version),
                operation_size,
            ))
        }
        MappingChangeType::DeleteUuidVersioned => {
            let external_id =
                PointIdType::Uuid(Uuid::from_u128_le(reader.read_u128::<FileEndianess>()?));
            let version = reader.read_u64::<FileEndianess>()?;
            Ok((
                MappingChange::DeleteVersioned(external_id, version),
                operation_size,
            ))
        }
    }
}

/// Encode `changes` as one or more CRC32C-framed batches into `out`.
///
/// Nothing is appended if `changes` is empty, preserving the invariant that every frame carries a
/// non-empty payload.
pub(super) fn encode_framed_changes(
    changes: &[MappingChange],
    out: &mut Vec<u8>,
) -> OperationResult<()> {
    if changes.is_empty() {
        return Ok(());
    }

    let mut idx = 0;
    while idx < changes.len() {
        let header_start = out.len();
        out.extend_from_slice(&[0u8; MAPPING_FRAME_HEADER_SIZE]);
        out[header_start] = MAPPING_FRAME_TAG;
        let payload_start = out.len();

        while idx < changes.len() {
            let entry_size = changes[idx].change_type().operation_size();
            let current_payload_len = out.len() - payload_start;
            if current_payload_len > 0
                && current_payload_len + entry_size > MAX_MAPPING_FRAME_PAYLOAD
            {
                break;
            }
            write_entry(&mut *out, changes[idx])?;
            idx += 1;
        }

        let payload = &out[payload_start..];
        debug_assert!(!payload.is_empty());
        let payload_len = u32::try_from(payload.len()).expect("frame payload fits in u32");
        let payload_crc = crc32c::crc32c(payload);
        let header_crc = frame_header_crc(payload_len, payload_crc);

        out[header_start + 1..header_start + 5].copy_from_slice(&payload_len.to_le_bytes());
        out[header_start + 5..header_start + 9].copy_from_slice(&payload_crc.to_le_bytes());
        out[header_start + 9..header_start + 13].copy_from_slice(&header_crc.to_le_bytes());
    }

    Ok(())
}

/// Serialize a single mapping change and write it into the given writer
///
/// # File format
///
/// Each change entry has a variable size. We first write a 1-byte header to define the change
/// type. The change type implies how long the entry is.
///
/// Insertion changes are serialized as follows:
///
/// +-----------------------+-----------------------+------------------+
/// | MappingChangeType: u8 | Number/UUID: u64/u128 | Internal ID: u32 |
/// +-----------------------+-----------------------+------------------+
///
/// Deletion changes are serialized as follows:
///
/// +-----------------------+-----------------------+
/// | MappingChangeType: u8 | Number/UUID: u64/u128 |
/// +-----------------------+-----------------------+
///
/// Versioned deletion changes add the version of the delete:
///
/// +-----------------------+-----------------------+--------------+
/// | MappingChangeType: u8 | Number/UUID: u64/u128 | Version: u64 |
/// +-----------------------+-----------------------+--------------+
pub(super) fn write_entry<W: Write>(mut writer: W, change: MappingChange) -> OperationResult<()> {
    // Byte to identity type of change
    writer.write_u8(change.change_type() as u8)?;

    // Serialize mapping change
    match change {
        MappingChange::Insert(PointIdType::NumId(external_id), internal_id) => {
            writer.write_u64::<FileEndianess>(external_id)?;
            writer.write_u32::<FileEndianess>(internal_id)?;
        }
        MappingChange::Insert(PointIdType::Uuid(external_id), internal_id) => {
            writer.write_u128::<FileEndianess>(external_id.to_u128_le())?;
            writer.write_u32::<FileEndianess>(internal_id)?;
        }
        MappingChange::Delete(PointIdType::NumId(external_id)) => {
            writer.write_u64::<FileEndianess>(external_id)?;
        }
        MappingChange::Delete(PointIdType::Uuid(external_id)) => {
            writer.write_u128::<FileEndianess>(external_id.to_u128_le())?;
        }
        MappingChange::DeleteVersioned(PointIdType::NumId(external_id), version) => {
            writer.write_u64::<FileEndianess>(external_id)?;
            writer.write_u64::<FileEndianess>(version)?;
        }
        MappingChange::DeleteVersioned(PointIdType::Uuid(external_id), version) => {
            writer.write_u128::<FileEndianess>(external_id.to_u128_le())?;
            writer.write_u64::<FileEndianess>(version)?;
        }
    }

    Ok(())
}
