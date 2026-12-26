//! The codes of the points: the stage codes and the final records, in one pass over the vectors.

use std::io::{self, Write};

use common::bitvec::BitSlice;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use rayon::prelude::*;

use super::codes::Coder;
use super::config::{FINAL_TAIL_BYTES, RECORD_STAGES};
use super::final_code::{FinalCoder, write_tail};
use super::projection::Projection;
use crate::data_types::named_vectors::CowVector;
use crate::id_tracker::IdTrackerRead;
use crate::vector_storage::VectorStorageRead;

/// Points coded before their final records are written.
const CHUNK: usize = 16_384;
/// Vectors projected together: they and their projections stay in L2.
const TILE: usize = 32;

/// Codes the points of a storage.
pub struct Encoder<'a, V, I> {
    pub vector_storage: &'a V,
    pub id_tracker: &'a I,
    /// By offset: whether the index holds the point.
    pub indexed: &'a BitSlice,
    pub coder: &'a Coder,
    pub final_coder: &'a FinalCoder,
    /// On the directions of `final_coder`.
    pub projection: Projection,
    pub stage_bytes: [usize; RECORD_STAGES],
    /// The point offset at every place of the final records, if that is not the place itself.
    pub offsets: Option<&'a [PointOffsetType]>,
}

impl<V, I> Encoder<'_, V, I>
where
    V: VectorStorageRead + Sync,
    I: IdTrackerRead + Sync,
{
    /// Writes the final records by place to `writer` and returns the stage codes by point offset: zeros
    /// for an offset without a point.
    pub fn write_finals(&self, writer: &mut impl Write) -> io::Result<Vec<u8>> {
        let slots = self.indexed.len();
        let code_bytes: usize = self.stage_bytes.iter().sum();
        let record_bytes = self.final_coder.code_bytes() + FINAL_TAIL_BYTES;
        let mut by_offset = vec![0u8; slots * code_bytes];
        let mut finals = vec![0u8; CHUNK.min(slots) * record_bytes];
        let mut stages = vec![0u8; CHUNK.min(slots) * code_bytes];
        for first in (0..slots).step_by(CHUNK) {
            let count = CHUNK.min(slots - first);
            let finals = &mut finals[..count * record_bytes];
            let stages = &mut stages[..count * code_bytes];
            finals
                .par_chunks_mut(TILE * record_bytes)
                .zip(stages.par_chunks_mut(TILE * code_bytes))
                .enumerate()
                .for_each_init(TileWork::default, |work, (tile, (finals, stages))| {
                    self.encode_tile(first + tile * TILE, finals, stages, work);
                });
            writer.write_all(finals)?;
            for (place, stages) in (first..).zip(stages.chunks_exact(code_bytes)) {
                let offset = self.offset_at(place) as usize;
                by_offset[offset * code_bytes..][..code_bytes].copy_from_slice(stages);
            }
        }
        Ok(by_offset)
    }

    /// The point offset at a place of the final records.
    fn offset_at(&self, place: usize) -> PointOffsetType {
        self.offsets
            .map_or(place as PointOffsetType, |offsets| offsets[place])
    }

    /// Codes the points at the places from `first` on: a final record of each into `finals`, its stage
    /// codes into `stages`.
    fn encode_tile(&self, first: usize, finals: &mut [u8], stages: &mut [u8], work: &mut TileWork) {
        let TileWork {
            slots,
            vectors,
            along,
        } = work;
        let code_bytes: usize = self.stage_bytes.iter().sum();
        let record_bytes = self.final_coder.code_bytes() + FINAL_TAIL_BYTES;
        // Zeros are the record and the codes of an offset without a point
        finals.fill(0);
        stages.fill(0);
        slots.clear();
        vectors.clear();
        for slot in 0..finals.len() / record_bytes {
            let id = self.offset_at(first + slot);
            if !self.indexed[id as usize] {
                continue;
            }
            match self.vector_storage.get_vector::<Random>(id) {
                CowVector::Dense(vector) => {
                    slots.push(slot);
                    vectors.extend_from_slice(&vector);
                }
                // A storage holds one kind, and the build has checked its first vector
                CowVector::Sparse(_) | CowVector::MultiDense(_) => {}
            }
        }
        if slots.is_empty() {
            return;
        }
        let dim = vectors.len() / slots.len();
        along.clear();
        along.resize(vectors.len(), 0.0);
        self.projection.project(vectors, along);
        for (&slot, along) in slots.iter().zip(along.chunks_exact(dim)) {
            let record = &mut finals[slot * record_bytes..(slot + 1) * record_bytes];
            let (codes, tail) = record.split_at_mut(self.final_coder.code_bytes());
            let cells = self.final_coder.encode(along, codes);
            let id = self.offset_at(first + slot);
            let point = self
                .id_tracker
                .external_id(id)
                .zip(self.id_tracker.internal_version(id));
            write_tail(point, tail);
            let stages = &mut stages[slot * code_bytes..(slot + 1) * code_bytes];
            let (stage0, stage1) = stages.split_at_mut(self.stage_bytes[0]);
            self.coder.encode_cells(&cells, &mut [stage0, stage1]);
        }
    }
}

/// Buffers of one thread.
#[derive(Default)]
struct TileWork {
    /// The places of the tile whose points have a vector, from its first on.
    slots: Vec<usize>,
    vectors: Vec<f32>,
    /// The projections of the vectors on all directions.
    along: Vec<f32>,
}
