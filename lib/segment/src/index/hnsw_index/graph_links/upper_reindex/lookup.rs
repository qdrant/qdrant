use common::types::PointOffsetType;

use super::id_set::RankedIdSet;
use super::{UPPER_REINDEX_FILE, decode, upper_count};
use crate::common::operation_error::{OperationError, OperationResult};

/// Reindex entries of the points on levels > 0, held in RAM.
///
/// Stores no reindexed positions: they follow from the order the serializer
/// writes the reindex table in, by level (highest first), then by point id.
/// So the position of a point whose highest level is `L` is the number of
/// points on levels > `L`, plus the number of points with exactly level `L`
/// and a lower id.
///
/// What is stored are the nested sets of points on each level, as
/// [`RankedIdSet`]s:
/// - `sets[0]`: ids of the points on levels >= 1;
/// - `sets[k]`, `k >= 1`: points on levels >= `k + 1`, as their ranks in
///   `sets[k - 1]`.
///
/// Level `L + 1` holds about `1/m` of the points of level `L`, so the higher
/// sets are small: in total about 1.3 bytes per point on levels > 0 at
/// `m = 16`, instead of 8 bytes for `(point_id, reindexed)` pairs.
#[derive(Debug)]
pub(in super::super) struct UpperReindex {
    sets: Vec<RankedIdSet>,
}

impl UpperReindex {
    /// Build from the ids of the points on levels > 0, ordered by their
    /// reindexed position, given the number of points on each level from 1
    /// up (see [`upper_level_lens`]).
    ///
    /// Fails if the ids are not in the serializer order (by level, then by
    /// id), if any is listed twice, or if any is not below `point_count`.
    pub(super) fn from_back_index(
        back_index: &[PointOffsetType],
        level_lens: &[usize],
        point_count: u64,
    ) -> Result<Self, String> {
        let upper_count = level_lens.first().copied().unwrap_or(0);
        if back_index.len() != upper_count {
            return Err(format!(
                "{} points listed, the links file has {upper_count} points on levels > 0",
                back_index.len(),
            ));
        }
        // Points with exactly level `L` are `back_index[lens[L + 1]..lens[L]]`.
        let exact_level_bounds = level_lens.iter().zip(level_lens.iter().skip(1).chain([&0]));
        for (level, (&end, &start)) in (1..).zip(exact_level_bounds) {
            let ids = back_index.get(start..end).ok_or_else(|| {
                format!("level {level} has {end} points, more than the level below")
            })?;
            if let Some(pair) = ids.windows(2).find(|pair| pair[0] >= pair[1]) {
                return Err(format!(
                    "points of level {level} are not ordered by id: {} before {}",
                    pair[0], pair[1],
                ));
            }
        }

        let mut sets = Vec::with_capacity(level_lens.len());
        // Ids of the points on the previous level, sorted.
        let mut previous: Vec<PointOffsetType> = Vec::new();
        for (index, &len) in level_lens.iter().enumerate() {
            let mut ids = back_index[..len].to_vec();
            ids.sort_unstable();
            let set = if index == 0 {
                if let Some(&last) = ids.last()
                    && u64::from(last) >= point_count
                {
                    return Err(format!("point id {last} is out of {point_count} points"));
                }
                RankedIdSet::from_ascending(&ids)
            } else {
                // `ids` is a subset of `previous`: both are prefixes of
                // `back_index`, the checks above make it shorter.
                let ranks = ids
                    .iter()
                    .map(|id| {
                        let rank = previous.binary_search(id).map_err(|_| {
                            format!(
                                "point {id} of level {} is not on the level below",
                                index + 1
                            )
                        })?;
                        Ok(rank as PointOffsetType)
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                RankedIdSet::from_ascending(&ranks)
            };
            let set = set.map_err(|err| format!("level {}: {err}", index + 1))?;
            sets.push(set);
            previous = ids;
        }
        Ok(Self { sets })
    }

    /// Decode the [`UPPER_REINDEX_FILE`] sidecar of a links file with the
    /// given point count and level offsets.
    pub(in super::super) fn from_sidecar(
        bytes: &[u8],
        point_count: u64,
        level_offsets: &[u64],
    ) -> OperationResult<Self> {
        // Bounds the decoded size: checked to fit `point_count`.
        let upper_count = upper_count(level_offsets, point_count)?;
        let result = upper_level_lens(level_offsets).and_then(|level_lens| {
            let back_index = decode(bytes, point_count, upper_count)?;
            Self::from_back_index(&back_index, &level_lens, point_count)
        });
        result.map_err(|err| {
            OperationError::inconsistent_storage(format!("{UPPER_REINDEX_FILE}: {err}"))
        })
    }

    /// Reindexed position of `point_id`, or `None` if the point is on level 0
    /// only.
    pub(in super::super) fn get(&self, point_id: PointOffsetType) -> Option<PointOffsetType> {
        let (first, higher) = self.sets.split_first()?;
        let mut rank = first.search(point_id).ok()?;
        for set in higher {
            match set.search(rank as PointOffsetType) {
                Ok(higher_rank) => rank = higher_rank,
                // The point's highest level is the one before `set`.
                Err(below) => return Some((set.len() + rank - below) as PointOffsetType),
            }
        }
        // On the highest level: no points come before it.
        Some(rank as PointOffsetType)
    }

    /// Heap memory held, in bytes.
    #[cfg(test)]
    pub(in super::super) fn heap_bytes(&self) -> usize {
        self.sets.capacity() * size_of::<RankedIdSet>()
            + self.sets.iter().map(RankedIdSet::heap_bytes).sum::<usize>()
    }
}

/// Number of points on each level from 1 up, given the level offsets of a
/// links file (see [`super::super::view::GraphLinksView::level_offsets`]).
pub(super) fn upper_level_lens(level_offsets: &[u64]) -> Result<Vec<usize>, String> {
    let upper = level_offsets.get(1..).unwrap_or_default();
    upper
        .windows(2)
        .map(|pair| {
            pair[1]
                .checked_sub(pair[0])
                .and_then(|len| usize::try_from(len).ok())
                .ok_or_else(|| "graph links level offsets are not ascending".to_string())
        })
        .collect()
}
