//! Ordered (e2i-run streaming) and random-order iteration over the mapping.

use std::borrow::Cow;

use common::bitvec::{BitSlice, BitSliceExt as _};
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::{ReadRange, UniversalRead};
use itertools::Itertools as _;
use rand::distr::{Distribution as _, Uniform};
use uuid::Uuid;

use super::DiskMappingReader;
use crate::id_tracker::disk_id_tracker::on_disk_format::{decode_num_entry, decode_uuid_entry};
use crate::types::PointIdType;

impl<S: UniversalRead> DiskMappingReader<S> {
    /// Ordered iterator over the e2i runs starting at `external_id`, yielding
    /// build-time-live points. Deletion is applied by the caller.
    pub fn iter_from(&self, external_id: Option<PointIdType>) -> E2iIter<'_, S> {
        E2iIter::new(self, external_id)
    }
}

/// Random-order iterator over live `(external_id, offset)` pairs: each offset
/// is visited at most once, and a full drain covers every live point.
///
/// Aimed at small `take(limit)` sampling — a full drain pays coupon-collector
/// cost plus one `i2e` read per yielded point. Best-effort: a storage error is
/// logged and the offset skipped.
pub fn iter_random<'a, S: UniversalRead>(
    reader: &'a DiskMappingReader<S>,
    deleted: &'a BitSlice,
) -> impl Iterator<Item = (PointIdType, PointOffsetType)> + 'a {
    let total = reader.total_point_count() as usize;

    // `Uniform` rejects an empty range; the `take(total)` below keeps the
    // iterator empty when there are no points, so the dummy 0..1 range is
    // never sampled.
    let uniform = Uniform::new(0, total.max(1)).expect("sampling range is non-empty");
    let sampled = uniform.sample_iter(rand::rng()).unique().take(total);
    sampled.filter_map(move |offset| {
        if deleted.get_bit(offset).unwrap_or(false) {
            return None;
        }
        let offset = offset as PointOffsetType;
        // Sampling iteration stays best-effort: log and skip on a storage error.
        match reader.external_id(offset) {
            Ok(external_id) => external_id.map(|external_id| (external_id, offset)),
            Err(err) => {
                log::error!("disk id tracker random iteration lookup failed: {err}");
                None
            }
        }
    })
}

/// Which run the [`E2iIter`] is currently walking.
enum Phase {
    Num,
    Uuid,
    Done,
}

/// Upper bound of `E2iIter::read_ahead`, in e2i blocks: about the bytes of one round of the object-store pipeline (`BLOB_PIPELINE_CAPACITY`).
const MAX_READ_AHEAD_BLOCKS: u64 = 256;

/// Lazy, block-streaming iterator over the e2i runs (numeric then UUID).
pub struct E2iIter<'a, S: UniversalRead> {
    reader: &'a DiskMappingReader<S>,
    phase: Phase,
    /// Index within the current run.
    index: u64,
    /// Raw entries of the current run, from index `window_start`.
    window: Cow<'a, [u8]>,
    window_start: u64,
    /// Blocks the next read takes, doubling up to [`MAX_READ_AHEAD_BLOCKS`].
    /// A short scan reads what it uses, a long one takes few round trips.
    read_ahead: u64,
}

impl<'a, S: UniversalRead> E2iIter<'a, S> {
    fn new(reader: &'a DiskMappingReader<S>, external_id: Option<PointIdType>) -> Self {
        let (phase, index) = match external_id {
            None => (Phase::Num, 0),
            Some(PointIdType::NumId(key)) => match reader.num_start_index(key) {
                Ok(index) => (Phase::Num, index),
                Err(err) => {
                    log::error!("disk id tracker iter_from(num) failed: {err}");
                    (Phase::Done, 0)
                }
            },
            Some(PointIdType::Uuid(uuid)) => match reader.uuid_start_index(uuid.as_u128()) {
                Ok(index) => (Phase::Uuid, index),
                Err(err) => {
                    log::error!("disk id tracker iter_from(uuid) failed: {err}");
                    (Phase::Done, 0)
                }
            },
        };
        Self {
            reader,
            phase,
            index,
            window: Cow::Borrowed(&[]),
            window_start: 0,
            read_ahead: 1,
        }
    }

    /// Decode entry `self.index` of the current run and advance past it.
    fn next_entry<const N: usize>(
        &mut self,
        count: u64,
        block_size: u32,
        run_offset: u64,
        decode: fn(&[u8; N]) -> (u128, PointOffsetType),
    ) -> Option<(u128, PointOffsetType)> {
        let size = N as u64;
        let window_end = self.window_start + self.window.len() as u64 / size;
        if !(self.window_start..window_end).contains(&self.index) {
            let block_size = u64::from(block_size);
            let start = self.index / block_size * block_size;
            let end = (start + self.read_ahead * block_size).min(count);
            let range = ReadRange::new(run_offset + start * size, (end - start) * size);
            match self.reader.e2i.read::<_, u8>(range, Random) {
                Ok(bytes) => self.window = bytes,
                Err(err) => {
                    log::error!("disk id tracker block read failed: {err}");
                    return None;
                }
            }
            self.window_start = start;
            self.read_ahead = (self.read_ahead * 2).min(MAX_READ_AHEAD_BLOCKS);
        }
        let entry = &self.window.as_chunks::<N>().0[(self.index - self.window_start) as usize];
        self.index += 1;
        Some(decode(entry))
    }
}

impl<S: UniversalRead> Iterator for E2iIter<'_, S> {
    type Item = (PointIdType, PointOffsetType);

    fn next(&mut self) -> Option<Self::Item> {
        let header = &self.reader.e2i_header;
        loop {
            match self.phase {
                Phase::Num => {
                    if self.index >= header.num_count {
                        self.phase = Phase::Uuid;
                        self.index = 0;
                        self.window = Cow::Borrowed(&[]);
                        continue;
                    }
                    let Some((key, offset)) = self.next_entry(
                        header.num_count,
                        header.num_block_size,
                        header.num_run_offset,
                        decode_num_entry,
                    ) else {
                        self.phase = Phase::Done;
                        return None;
                    };
                    return Some((PointIdType::NumId(key as u64), offset));
                }
                Phase::Uuid => {
                    if self.index >= header.uuid_count {
                        self.phase = Phase::Done;
                        return None;
                    }
                    let Some((key, offset)) = self.next_entry(
                        header.uuid_count,
                        header.uuid_block_size,
                        header.uuid_run_offset,
                        decode_uuid_entry,
                    ) else {
                        self.phase = Phase::Done;
                        return None;
                    };
                    return Some((PointIdType::Uuid(Uuid::from_u128(key)), offset));
                }
                Phase::Done => return None,
            }
        }
    }
}
