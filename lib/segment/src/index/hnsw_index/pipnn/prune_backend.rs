//! Where the final prune of a level can run besides the CPU, such as a GPU.
//!
//! PiPNN keeps the loop over a level's points ([`prune`](super::prune)); a backend only prunes
//! batches of points, which PiPNN exports as a [`PruneBatch`].

use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};

use crate::common::operation_error::OperationResult;

/// Where the final prune of a level can run besides the CPU, such as a GPU.
pub(crate) trait PruneBackend: Sync {
    /// A pruner for one level of `points` points, each with at most `max_candidates` candidates
    /// and at most `level_m` links. `None` if the backend doesn't take the level: the CPU prunes
    /// all of it.
    fn level(
        &self,
        points: usize,
        max_candidates: usize,
        level_m: usize,
    ) -> Option<Box<dyn LevelPruner + '_>>;
}

/// The final prune of one level on a backend, batch after batch, from one thread. `Send`, because a
/// pruner may run on another rayon thread, e.g. to overlap the export with the GPU or to share a
/// level between the CPU and the GPU.
pub(crate) trait LevelPruner: Send {
    /// Most points of a batch, at least 1.
    fn batch_points(&self) -> usize;

    /// One list per point of `batch`, in its order: the links the heuristic picks
    /// ([`LinksContainer::fill_from_sorted_with_heuristic`]) with the backend's own pair scores.
    /// `Err` on any failure of the backend, which then declines every later level; the caller
    /// prunes this batch and the rest of the level on the CPU.
    ///
    /// [`LinksContainer::fill_from_sorted_with_heuristic`]: crate::index::hnsw_index::links_container::LinksContainer::fill_from_sorted_with_heuristic
    fn prune(&mut self, batch: &PruneBatch) -> OperationResult<Vec<Vec<PointOffsetType>>>;
}

/// The candidates of a batch of points as the CPU prune takes them: per point best first by
/// reservoir score, ties to the lower id, without the point itself or deleted points.
#[derive(Debug)]
#[cfg_attr(
    not(any(test, feature = "gpu")),
    expect(dead_code, reason = "read only by the GPU prune")
)]
pub(crate) struct PruneBatch {
    /// All points' candidates, point after point.
    ids: Vec<PointOffsetType>,
    /// Their reservoir scores.
    scores: Vec<ScoreType>,
    /// `points + 1` entries: where each point's candidates start, then the end.
    firsts: Vec<usize>,
    level_m: usize,
}

impl PruneBatch {
    /// `lists[i]`: the candidates of the batch's i-th point, ordered as above.
    #[must_use]
    pub fn from_lists(lists: Vec<Vec<ScoredPointOffset>>, level_m: usize) -> Self {
        let total = lists.iter().map(Vec::len).sum();
        let mut ids = Vec::with_capacity(total);
        let mut scores = Vec::with_capacity(total);
        let mut firsts = Vec::with_capacity(lists.len() + 1);
        for list in lists {
            debug_assert!(
                list.windows(2).all(|pair| {
                    pair[0].score > pair[1].score
                        || (pair[0].score == pair[1].score && pair[0].idx < pair[1].idx)
                }),
                "candidates must be best first, ties to the lower id",
            );
            firsts.push(ids.len());
            for candidate in list {
                ids.push(candidate.idx);
                scores.push(candidate.score);
            }
        }
        firsts.push(ids.len());
        Self {
            ids,
            scores,
            firsts,
            level_m,
        }
    }
}

#[cfg(any(test, feature = "gpu"))]
impl PruneBatch {
    pub fn points(&self) -> usize {
        self.firsts.len() - 1
    }

    pub fn level_m(&self) -> usize {
        self.level_m
    }

    pub fn ids(&self) -> &[PointOffsetType] {
        &self.ids
    }

    pub fn scores(&self) -> &[ScoreType] {
        &self.scores
    }

    pub fn firsts(&self) -> &[usize] {
        &self.firsts
    }

    /// Ids and scores of the candidates of point `i`.
    pub fn candidates(&self, i: usize) -> (&[PointOffsetType], &[ScoreType]) {
        let range = self.firsts[i]..self.firsts[i + 1];
        (&self.ids[range.clone()], &self.scores[range])
    }
}

/// Tests only: the links `fill_from_sorted_with_heuristic` picks for each point of `batch` with
/// pair scores `score(candidate, link)`. The reference of every prune test.
#[cfg(test)]
pub(crate) fn heuristic_links(
    batch: &PruneBatch,
    mut score: impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
) -> Vec<Vec<PointOffsetType>> {
    use crate::index::hnsw_index::links_container::LinksContainer;

    (0..batch.points())
        .map(|i| {
            let (ids, scores) = batch.candidates(i);
            let mut container = LinksContainer::with_capacity(batch.level_m());
            container.fill_from_sorted_with_heuristic(
                ids.iter()
                    .zip(scores)
                    .map(|(&idx, &score)| ScoredPointOffset { idx, score }),
                batch.level_m(),
                &mut score,
            );
            container.into_vec()
        })
        .collect()
}
