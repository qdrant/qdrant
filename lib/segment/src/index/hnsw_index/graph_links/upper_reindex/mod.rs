//! Compact sidecar of a compressed graph links file: the reindex entries of
//! the points on levels > 0 only, written in serverless-compatible
//! deployments.
//!
//! Level 0 of the links file is indexed by point id directly, so the reindex
//! table is only needed on levels > 0, i.e. for about `1/m` of the points.
//! When this file exists, [`super::GraphLinksFile`] decodes it at open and
//! keeps these entries in RAM, and never reads the full table (4 bytes per
//! point) inside the links file. Without it, the reader looks entries up in
//! that table on each hop, prefetched into the disk cache.
//!
//! The links file itself is unchanged and still contains the full table, which
//! the mmap/RAM reader ([`super::view::GraphLinksView`]) uses.
//!
//! [Header], followed by zstd-compressed data:
//!
//! | Field         | Type             | Description                                               |
//! | ------------- | ---------------- | --------------------------------------------------------- |
//! | `point_count` | `u64`            | Number of points in the graph, to match the links file.   |
//! | `count`       | `u64`            | Number of points on levels > 0.                           |
//! | `deltas`      | `u32` × `count`  | Zigzag delta from the previous point id, byte-shuffled.   |
//!
//! The point ids are listed in the order of their reindexed position, i.e.
//! the `i`-th id is the point with reindex entry `i`. The serializer orders
//! points by level (descending), then by id, so within a level the ids grow,
//! and their deltas are small. The reader requires this order: it keeps only
//! the sets of points on each level in RAM and derives the reindexed
//! positions from them (see [`UpperReindex`]).
//!
//! Byte-shuffling: the first bytes of all values, then all second bytes, and
//! so on, so the mostly-zero high bytes compress to almost nothing.

use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};

use common::fs::atomic_save;
use common::types::PointOffsetType;
use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

pub(super) use self::lookup::UpperReindex;
use self::lookup::upper_level_lens;
use super::GraphLinks;
use crate::common::operation_error::{OperationError, OperationResult};

mod id_set;
mod lookup;

pub const UPPER_REINDEX_FILE: &str = "links_upper_reindex.bin";

const MAGIC: [u8; 8] = *b"QDRANTUR";
const FORMAT_VERSION: u32 = 1;
const PLANES_COUNT: usize = size_of::<PointOffsetType>();
const COUNTS_SIZE: usize = 2 * size_of::<u64>();

pub fn upper_reindex_path(dir: &Path) -> PathBuf {
    dir.join(UPPER_REINDEX_FILE)
}

#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
struct Header {
    magic: [u8; 8],
    version: U32,
}

/// Where [`UpperReindex`] was loaded from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpperReindexSource {
    /// The full reindex table inside the links file.
    LinksFile,
    /// The [`UPPER_REINDEX_FILE`] sidecar.
    Sidecar,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpperReindexFile {
    Present,
    Absent,
}

/// Number of points on levels > 0, given the level offsets of a links file
/// (see [`super::view::GraphLinksView::level_offsets`]).
pub(super) fn upper_count(level_offsets: &[u64], point_count: u64) -> OperationResult<u64> {
    let count = match level_offsets {
        [_, level1_start, level2_start, ..] => level2_start.checked_sub(*level1_start),
        _ => Some(0),
    };
    count.filter(|&count| count <= point_count).ok_or_else(|| {
        OperationError::inconsistent_storage(format!(
            "Graph links level offsets do not fit {point_count} points",
        ))
    })
}

/// Ids of the points on levels > 0, ordered by their reindexed position.
fn back_index(
    reindex: &[PointOffsetType],
    upper_count: u64,
) -> OperationResult<Vec<PointOffsetType>> {
    const UNSET: PointOffsetType = PointOffsetType::MAX;
    let mut back_index = vec![UNSET; upper_count as usize];
    for (point_id, &reindexed) in (0..).zip(reindex) {
        if let Some(slot) = back_index.get_mut(reindexed as usize) {
            if *slot != UNSET {
                return Err(OperationError::inconsistent_storage(format!(
                    "Graph links reindex entry {reindexed} is used twice",
                )));
            }
            *slot = point_id;
        }
    }
    if back_index.contains(&UNSET) {
        return Err(OperationError::inconsistent_storage(
            "Graph links reindex table misses points on levels > 0",
        ));
    }
    Ok(back_index)
}

fn zigzag(delta: i32) -> u32 {
    ((delta << 1) ^ (delta >> 31)) as u32
}

fn unzigzag(value: u32) -> i32 {
    (value >> 1) as i32 ^ -((value & 1) as i32)
}

fn encode(back_index: &[PointOffsetType], point_count: u64) -> std::io::Result<Vec<u8>> {
    let header = Header {
        magic: MAGIC,
        version: U32::new(FORMAT_VERSION),
    };
    let mut encoder =
        zstd::Encoder::new(header.as_bytes().to_vec(), zstd::DEFAULT_COMPRESSION_LEVEL)?;
    encoder.include_checksum(true)?;
    let mut writer = BufWriter::new(encoder);
    writer.write_all(U64::new(point_count).as_bytes())?;
    writer.write_all(U64::new(back_index.len() as u64).as_bytes())?;

    let mut previous: PointOffsetType = 0;
    let deltas: Vec<u32> = back_index
        .iter()
        .map(|&point_id| {
            let delta = zigzag(point_id.wrapping_sub(previous) as i32);
            previous = point_id;
            delta
        })
        .collect();
    for byte in 0..PLANES_COUNT {
        for delta in &deltas {
            writer.write_all(&delta.to_le_bytes()[byte..=byte])?;
        }
    }
    writer.into_inner()?.finish()
}

fn decode(
    bytes: &[u8],
    expected_point_count: u64,
    max_count: u64,
) -> Result<Vec<PointOffsetType>, String> {
    let (header, payload) =
        Header::ref_from_prefix(bytes).map_err(|_| "file is shorter than the header")?;
    if header.magic != MAGIC {
        return Err("unexpected magic".to_string());
    }
    if header.version.get() != FORMAT_VERSION {
        return Err(format!("unsupported version {}", header.version.get()));
    }

    // A small corrupted payload can expand to any size.
    let capacity = usize::try_from(max_count)
        .ok()
        .and_then(|count| count.checked_mul(PLANES_COUNT))
        .and_then(|deltas| deltas.checked_add(COUNTS_SIZE))
        .ok_or_else(|| format!("{max_count} points on levels > 0 do not fit in memory"))?;
    let raw = zstd::bulk::decompress(payload, capacity).map_err(|err| err.to_string())?;
    let (point_count, rest) =
        U64::read_from_prefix(&raw).map_err(|_| "point count is truncated")?;
    if point_count.get() != expected_point_count {
        return Err(format!(
            "written for {} points, the links file has {expected_point_count}",
            point_count.get(),
        ));
    }
    let (count, planes) = U64::read_from_prefix(rest).map_err(|_| "count is truncated")?;
    let count = count.get() as usize;
    if Some(planes.len()) != count.checked_mul(PLANES_COUNT) {
        return Err("delta bytes do not match the count".to_string());
    }

    let mut previous: PointOffsetType = 0;
    Ok((0..count)
        .map(|index| {
            let bytes: [u8; PLANES_COUNT] =
                std::array::from_fn(|byte| planes[byte * count + index]);
            previous = previous.wrapping_add(unzigzag(u32::from_le_bytes(bytes)) as u32);
            previous
        })
        .collect())
}

/// Write the [`UPPER_REINDEX_FILE`] sidecar for `links` into `dir`.
pub fn save_upper_reindex(dir: &Path, links: &GraphLinks) -> OperationResult<()> {
    let view = links.view();
    let point_count = view.reindex.len() as u64;
    let back_index = back_index(view.reindex, upper_count(&view.level_offsets, point_count)?)?;
    // The reader relies on the serializer order: fail here rather than write
    // a sidecar it would reject.
    upper_level_lens(&view.level_offsets)
        .and_then(|level_lens| UpperReindex::from_back_index(&back_index, &level_lens, point_count))
        .map_err(|err| {
            OperationError::service_error(format!("Can't write {UPPER_REINDEX_FILE}: {err}"))
        })?;
    let bytes = encode(&back_index, point_count)?;
    atomic_save(&upper_reindex_path(dir), |writer| {
        writer.write_all(&bytes)?;
        OperationResult::Ok(())
    })
}

#[cfg(test)]
mod tests;
