use std::cell::Cell;
use std::cmp::Ordering;
use std::iter::Copied;
use std::num::NonZeroU32;

use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use ordered_float::OrderedFloat;

use crate::common::vector_utils::TrySetCapacityExact as _;

/// Neighbour-selection ("not closer than base") test.
///
/// A candidate is dropped when an already selected link is closer to it than the
/// target is. The comparison is strict, *except* between candidates that are
/// exactly equidistant from the target: without that exception a group of
/// byte-identical vectors is mutually non-pruning and fills every link slot,
/// turning the group into a sink with no edges leaving it.
///
/// Restricting the non-strict comparison to `candidate_score == existing_score`
/// keeps ordinary (non-duplicate) candidates unaffected: for them the equality
/// case has measure zero.
#[inline]
fn is_redundant(
    candidate_to_existing: ScoreType,
    candidate_score: ScoreType,
    existing_score: ScoreType,
) -> bool {
    if candidate_score == existing_score {
        candidate_to_existing >= candidate_score
    } else {
        candidate_to_existing > candidate_score
    }
}

pub struct LinksContainer {
    links: Vec<PointOffsetType>,
    /// Number of links that have been processed by the heuristic.
    processed_by_heuristic: u32,
}

impl LinksContainer {
    pub fn with_capacity(m: usize) -> Self {
        Self {
            links: Vec::with_capacity(m),
            processed_by_heuristic: 0,
        }
    }

    pub fn push(&mut self, link: PointOffsetType) {
        self.links.push(link);
    }

    pub fn links(&self) -> &[PointOffsetType] {
        &self.links
    }

    pub fn iter(&self) -> Copied<std::slice::Iter<'_, u32>> {
        self.links.iter().copied()
    }

    pub fn into_vec(self) -> Vec<PointOffsetType> {
        self.links
    }

    /// Put points into the container.
    pub fn fill_from(&mut self, points: impl Iterator<Item = PointOffsetType>) {
        self.links.clear();
        self.links.extend(points);
        self.processed_by_heuristic = 0;
    }

    /// Clear the cached heuristic-processed prefix count.
    ///
    /// Call after [`Self::fill_from_sorted_with_heuristic`] when the candidate scores used to
    /// order the forward fill can differ from the `score` function passed to later
    /// [`Self::connect_with_heuristic`] calls (for example, PQ ADC search vs SDC internal scoring).
    pub fn invalidate_heuristic_cache(&mut self) {
        self.processed_by_heuristic = 0;
    }

    /// Put `m` candidates selected by the heuristic into the container.
    pub fn fill_from_sorted_with_heuristic(
        &mut self,
        candidates: impl Iterator<Item = ScoredPointOffset>,
        level_m: usize,
        mut score: impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
    ) {
        self.links.clear();
        if level_m == 0 {
            // Unlikely.
            self.processed_by_heuristic = 0;
            return;
        }
        // Scores of the already selected links, to detect exact ties (see `is_redundant`).
        let mut selected_scores: Vec<ScoreType> = Vec::with_capacity(level_m);
        'outer: for candidate in candidates {
            for (&existing, &existing_score) in self.links.iter().zip(&selected_scores) {
                if is_redundant(
                    score(candidate.idx, existing),
                    candidate.score,
                    existing_score,
                ) {
                    continue 'outer;
                }
            }
            self.links.push(candidate.idx);
            selected_scores.push(candidate.score);
            if self.links.len() >= level_m {
                break;
            }
        }
        self.processed_by_heuristic = self.links.len() as u32;
    }

    /// Connect new point to links, so that links contains only closest points.
    pub fn connect(
        &mut self,
        new_point_id: PointOffsetType,
        target_point_id: PointOffsetType,
        level_m: usize,
        mut score: impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
    ) {
        // Invalidate assumptions about the heuristic eagerly.
        self.processed_by_heuristic = 0;

        // ToDo: binary search here ? (most likely does not worth it)
        let new_to_target = score(target_point_id, new_point_id);

        let mut id_to_insert = self.links.len();
        for (i, &item) in self.links.iter().enumerate() {
            let target_to_link = score(target_point_id, item);
            if target_to_link < new_to_target {
                id_to_insert = i;
                break;
            }
        }

        if self.links.len() < level_m {
            self.links.insert(id_to_insert, new_point_id);
        } else if id_to_insert != self.links.len() {
            self.links.pop();
            self.links.insert(id_to_insert, new_point_id);
        }
    }

    /// Append one point to the container. If the container is full, run the heuristic.
    ///
    /// This is a reference implementation for testing.
    #[cfg(test)]
    fn connect_with_heuristic_simple(
        &mut self,
        new_point_id: PointOffsetType,
        target_point_id: PointOffsetType,
        level_m: usize,
        mut score: impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
    ) {
        if self.links.len() < level_m {
            self.links.push(new_point_id);
        } else {
            let mut candidates = Vec::with_capacity(level_m + 1);
            for &idx in &self.links {
                candidates.push(ScoredPointOffset {
                    idx,
                    score: score(target_point_id, idx),
                });
            }
            candidates.push(ScoredPointOffset {
                idx: new_point_id,
                score: score(target_point_id, new_point_id),
            });
            candidates.sort_unstable_by(|a, b| b.cmp(a));
            self.fill_from_sorted_with_heuristic(candidates.into_iter(), level_m, score);
        }
    }

    /// Append one point to the container. If the container is full, run the heuristic.
    ///
    /// Matches [`Self::connect_with_heuristic_simple`] for distinct scores, and deterministically
    /// keeps already-processed links ahead of newly arriving points on exact score ties, while
    /// reusing the heuristic-processed prefix to avoid redundant distance evaluations.
    pub fn connect_with_heuristic(
        &mut self,
        new_point_id: PointOffsetType,
        target_point_id: PointOffsetType,
        level_m: usize,
        mut score: impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
        items: &mut ItemsBuffer,
    ) {
        if level_m == 0 {
            // Unlikely.
            return;
        }

        if self.links.len() < level_m {
            self.links.push(new_point_id);
            return;
        }

        items.0.clear();
        items.0.try_set_capacity_exact(level_m + 1).unwrap();
        for (order, &link) in self.links.iter().enumerate() {
            items.0.push(Item {
                idx: link,
                score: Cell::new(None),
                order: if order < self.processed_by_heuristic as usize {
                    NonZeroU32::new(order as u32 + 1)
                } else {
                    None
                },
            });
        }
        items.0.push(Item {
            idx: new_point_id,
            score: Cell::new(None),
            order: None,
        });
        items
            .0
            .sort_unstable_by(|a, b| cmp_items(a, b, target_point_id, &mut score));

        self.links.clear();

        // The code below is similar to `fill_from_sorted_with_heuristic` with
        // two notable differences:
        //
        // (A) If both items have already been processed by the heuristic, the
        // score check is skipped as it is known to pass.
        //
        // (B) Instead of having separate input iterator (`candidates`) and
        // intermediate vector for the processed items (`self.links`), this
        // implementation reads and updates the same vector in-place:
        // - `items[read]` is the next candidate to be processed.
        // - `items[0..write]` are already processed items.
        // Since `read` ≤ `write`, there are no collisions, so this approach is
        // sound.
        let mut write = 0;
        'outer: for read in 0..items.0.len() {
            let candidate = items.0[read].clone();
            for existing in &items.0[0..write] {
                if candidate.order.is_some() && existing.order.is_some() {
                    continue; // See (A).
                }
                if is_redundant(
                    score(candidate.idx, existing.idx),
                    candidate.cached_score(target_point_id, &mut score),
                    existing.cached_score(target_point_id, &mut score),
                ) {
                    continue 'outer;
                }
            }

            self.links.push(candidate.idx);
            items.0[write] = candidate;
            write += 1;
            if write >= level_m {
                break;
            }
        }
        self.processed_by_heuristic = self.links.len() as u32;
    }
}

/// Internal buffer to avoid allocations.
#[derive(Default)]
pub struct ItemsBuffer(Vec<Item>);

#[derive(Debug, Clone)]
struct Item {
    idx: PointOffsetType,
    score: Cell<Option<ScoreType>>,
    /// Order is used to avoid recomputing the score for items known be sorted.
    order: Option<NonZeroU32>,
}

impl Item {
    /// Get the score. This value is lazy/cached: it's computed no more than once.
    fn cached_score<F>(&self, query: PointOffsetType, score: F) -> ScoreType
    where
        F: FnOnce(PointOffsetType, PointOffsetType) -> ScoreType,
    {
        if let Some(score) = self.score.get() {
            score
        } else {
            let score = score(query, self.idx);
            self.score.set(Some(score));
            score
        }
    }
}

#[inline]
fn cmp_items(
    a: &Item,
    b: &Item,
    target_point_id: PointOffsetType,
    score: &mut impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
) -> Ordering {
    if let (Some(a_order), Some(b_order)) = (a.order, b.order) {
        // Both items processed by the heuristic, compare their order
        // to avoid recomputing the score.
        return a_order.cmp(&b_order);
    }
    OrderedFloat(b.cached_score(target_point_id, &mut *score))
        .cmp(&OrderedFloat(a.cached_score(target_point_id, &mut *score)))
        .then_with(|| a.order.is_none().cmp(&b.order.is_none()))
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
    use itertools::Itertools as _;
    use rand::SeedableRng as _;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom as _;

    use super::*;
    use crate::data_types::vectors::DenseVector;
    use crate::fixtures::index_fixtures::{TestRawScorerProducer, random_vector};
    use crate::types::Distance;

    #[test]
    #[ignore]
    fn test_candidate_selection_heuristics() {
        const NUM_VECTORS: usize = 100;
        const DIM: usize = 16;
        const M: usize = 16;

        let mut rng = StdRng::seed_from_u64(42);

        let vector_holder =
            TestRawScorerProducer::new(DIM, Distance::Euclid, NUM_VECTORS, false, &mut rng);

        let mut candidates: FixedLengthPriorityQueue<ScoredPointOffset> =
            FixedLengthPriorityQueue::new(NUM_VECTORS);

        let new_vector_to_insert = random_vector(&mut rng, DIM);

        let scorer = vector_holder.scorer(new_vector_to_insert);

        for i in 0..NUM_VECTORS {
            candidates.push(ScoredPointOffset {
                idx: i as PointOffsetType,
                score: scorer.score_point(i as PointOffsetType).unwrap(),
            });
        }

        let sorted_candidates_vec = candidates.clone().into_sorted_vec();

        for x in sorted_candidates_vec.iter().take(M) {
            eprintln!("sorted_candidates = ({}, {})", x.idx, x.score);
        }

        let mut links_container = LinksContainer::with_capacity(M);
        links_container.fill_from_sorted_with_heuristic(
            candidates.into_iter_sorted(),
            M,
            |a, b| scorer.score_internal(a, b),
        );
        let selected_candidates = links_container.links().to_vec();

        for x in &selected_candidates {
            eprintln!("selected_candidates = {x}");
        }
    }

    #[test]
    fn test_connect_new_point() {
        let m = 6;

        // ○ 10 K
        //
        //
        //
        //
        //
        //
        //
        //
        //
        //
        //                 ○ 9 H
        //
        //
        //
        //
        //
        //           ○ 7 I
        //                        ● 6 G
        //
        //
        //           ○ 8 J                                         ○ 4 E
        //
        //
        //                                                          ● 3 D
        //
        //
        //                                            ◉ Target             ○ 5 F
        //   Y
        //   ▲
        //   │                                  ● 1 B
        //   └──▶ X
        //                                         ○ 2 C
        let points: Vec<DenseVector> = vec![
            vec![21.79, 07.18], //   Target
            vec![20.58, 05.46], // + 1 B
            vec![21.19, 04.51], //   2 C   closer to B than to the target
            vec![24.73, 08.24], // + 3 D
            vec![24.55, 09.98], //   4 E   closer to D than to the target
            vec![26.11, 06.85], //   5 F   closer to D than to the target
            vec![17.64, 11.14], // + 6 G
            vec![14.97, 11.52], //   7 I   closer to G than to the target
            vec![14.97, 09.60], //   8 J   closer to B and G than to the target
            vec![16.23, 14.32], //   9 H   closer to G than to the target
            vec![12.69, 19.13], //  10 K   closer to G than to the target
        ];

        let scorer = |a: PointOffsetType, b: PointOffsetType| {
            -((points[a as usize][0] - points[b as usize][0]).powi(2)
                + (points[a as usize][1] - points[b as usize][1]).powi(2))
            .sqrt()
        };

        let mut insert_ids = (1..points.len() as PointOffsetType).collect_vec();

        let mut candidates = FixedLengthPriorityQueue::new(insert_ids.len());
        for &id in &insert_ids {
            candidates.push(ScoredPointOffset {
                idx: id,
                score: scorer(0, id),
            });
        }

        let mut res = LinksContainer::with_capacity(m);
        res.fill_from_sorted_with_heuristic(candidates.into_iter_sorted(), m, scorer);

        assert_eq!(&res.links(), &[1, 3, 6]);

        let mut rng = StdRng::seed_from_u64(42);

        let mut links_container = LinksContainer::with_capacity(m);
        insert_ids.shuffle(&mut rng);
        for &id in &insert_ids {
            links_container.connect(id, 0, m, scorer);
        }
        assert_eq!(links_container.links(), &vec![1, 2, 3, 4, 5, 6]);
    }

    /// A group of byte-identical vectors must not consume each other's whole link
    /// budget: every copy is equidistant from every other, so under a strictly
    /// greater comparison none of them prunes any other and the group ends up as a
    /// sink at level 0 with no edges leaving it.
    #[test]
    fn test_exact_duplicates_do_not_fill_the_link_list() {
        const M: usize = 6;
        const COPIES: usize = 8;

        // Point 0 is the target. Points 1..=COPIES are byte-identical to it.
        // The remaining points are ordinary neighbours, all a little further away.
        let mut points: Vec<DenseVector> = vec![vec![0.0, 0.0]; COPIES + 1];
        points.extend([
            vec![1.0, 0.0],
            vec![0.0, 1.0],
            vec![-1.0, 0.0],
            vec![0.0, -1.0],
        ]);
        let scorer = |a: PointOffsetType, b: PointOffsetType| {
            -((points[a as usize][0] - points[b as usize][0]).powi(2)
                + (points[a as usize][1] - points[b as usize][1]).powi(2))
            .sqrt()
        };

        let mut candidates = FixedLengthPriorityQueue::new(points.len() - 1);
        for id in 1..points.len() as PointOffsetType {
            candidates.push(ScoredPointOffset {
                idx: id,
                score: scorer(0, id),
            });
        }

        let mut container = LinksContainer::with_capacity(M);
        container.fill_from_sorted_with_heuristic(candidates.into_iter_sorted(), M, scorer);

        let copies = container
            .links()
            .iter()
            .filter(|&&idx| idx as usize <= COPIES)
            .count();
        assert_eq!(
            copies,
            1,
            "only one of {COPIES} identical copies should be kept, got {:?}",
            container.links(),
        );
        assert!(
            container.links().len() > 1,
            "the rest of the budget should go to real neighbours, got {:?}",
            container.links(),
        );
    }

    #[test]
    fn test_connect_new_point_with_heuristic() {
        let mut rng = StdRng::seed_from_u64(42);

        const NUM_VECTORS: usize = 20;
        const DIM: usize = 128;
        const M: usize = 5;
        const TARGET_TRIALS: usize = 1_000;
        const MAX_ATTEMPTS: usize = 2_000;

        let mut accepted = 0;
        for _ in 0..MAX_ATTEMPTS {
            if accepted == TARGET_TRIALS {
                break;
            }
            let vector_holder =
                TestRawScorerProducer::new(DIM, Distance::Euclid, NUM_VECTORS, false, &mut rng);
            let _scope = ambient::test_guard();
            let scorer = vector_holder.scorer(random_vector(&mut rng, DIM));

            let mut candidate_indices: Vec<_> = (0..NUM_VECTORS as u32).collect();
            candidate_indices.shuffle(&mut rng);

            let query_idx = candidate_indices.pop().unwrap();
            let score = |a: u32, b: u32| scorer.score_internal(a, b);
            if !candidate_indices
                .iter()
                .map(|&idx| OrderedFloat(score(query_idx, idx)))
                .all_unique()
            {
                continue;
            }
            accepted += 1;

            let scored_offfset = |idx: u32| ScoredPointOffset {
                idx,
                score: score(query_idx, idx),
            };

            let mut container = LinksContainer::with_capacity(M);
            container.fill_from_sorted_with_heuristic(
                candidate_indices
                    .iter()
                    .copied()
                    .map(scored_offfset)
                    .take(5)
                    .sorted_by(|a, b| b.cmp(a)),
                M,
                score,
            );

            let mut reference_container = LinksContainer::with_capacity(M);
            reference_container.fill_from_sorted_with_heuristic(
                candidate_indices
                    .iter()
                    .copied()
                    .map(scored_offfset)
                    .take(5)
                    .sorted_by(|a, b| b.cmp(a)),
                M,
                score,
            );

            let mut items = ItemsBuffer::default();
            for &candidate_idx in candidate_indices.iter().skip(5) {
                container.connect_with_heuristic(candidate_idx, query_idx, M, score, &mut items);
                reference_container.connect_with_heuristic_simple(
                    candidate_idx,
                    query_idx,
                    M,
                    score,
                );
                assert_eq!(container.links, reference_container.links);
            }
        }
        assert_eq!(
            accepted, TARGET_TRIALS,
            "expected {TARGET_TRIALS} distinct-score trials within {MAX_ATTEMPTS} attempts, accepted {accepted}",
        );
    }

    #[test]
    fn test_connect_with_heuristic_caches_first_link() {
        const M: usize = 32;
        const TARGET: PointOffsetType = 0;

        let make_filled = || {
            let mut container = LinksContainer::with_capacity(M);
            let candidates = (1..=M as PointOffsetType).map(|id| ScoredPointOffset {
                idx: id,
                score: -(id as ScoreType),
            });
            container.fill_from_sorted_with_heuristic(candidates, M, |_, _| -1000.0);
            container
        };

        // Case 1: worse-than-last candidate must perform zero pairwise evaluations
        // (proves index 0 is cached, not treated as unprocessed).
        {
            let mut container = make_filled();
            let mut reference = make_filled();
            let mut items = ItemsBuffer::default();
            let mut pairwise_evals = 0usize;

            let base_score = |a: PointOffsetType, b: PointOffsetType| -> ScoreType {
                if a == TARGET {
                    -(b as ScoreType)
                } else if b == TARGET {
                    -(a as ScoreType)
                } else {
                    -1000.0
                }
            };
            let mut counting_score = |a: PointOffsetType, b: PointOffsetType| -> ScoreType {
                if a != TARGET && b != TARGET {
                    pairwise_evals += 1;
                }
                base_score(a, b)
            };

            container.connect_with_heuristic(33, TARGET, M, &mut counting_score, &mut items);
            reference.connect_with_heuristic_simple(33, TARGET, M, base_score);
            assert_eq!(pairwise_evals, 0);
            assert_eq!(container.links(), reference.links());
        }

        // Case 2: mid-list candidate pruned by `links[0]` must perform exactly one
        // pairwise evaluation (against `links[0]`) and skip all processed-vs-processed pairs.
        {
            let mut container = make_filled();
            let mut reference = make_filled();
            let mut items = ItemsBuffer::default();
            let mut pairwise_evals = 0usize;

            let base_score = |a: PointOffsetType, b: PointOffsetType| -> ScoreType {
                if a == TARGET {
                    if b == 33 { -16.5 } else { -(b as ScoreType) }
                } else if b == TARGET {
                    if a == 33 { -16.5 } else { -(a as ScoreType) }
                } else if (a == 33 && b == 1) || (a == 1 && b == 33) {
                    -0.1
                } else {
                    -1000.0
                }
            };
            let mut counting_score = |a: PointOffsetType, b: PointOffsetType| -> ScoreType {
                if a != TARGET && b != TARGET {
                    pairwise_evals += 1;
                }
                base_score(a, b)
            };

            container.connect_with_heuristic(33, TARGET, M, &mut counting_score, &mut items);
            reference.connect_with_heuristic_simple(33, TARGET, M, base_score);
            assert_eq!(pairwise_evals, 1);
            assert_eq!(container.links(), reference.links());
        }
    }

    #[test]
    fn test_connect_with_heuristic_tied_scores_preserve_order() {
        const TARGET: PointOffsetType = 0;

        // 1. Direct comparator total-preorder assertion (`cmp_items`).
        let a = Item {
            idx: 1,
            score: Cell::new(None),
            order: NonZeroU32::new(1),
        };
        let b = Item {
            idx: 2,
            score: Cell::new(None),
            order: NonZeroU32::new(2),
        };
        let x = Item {
            idx: 5,
            score: Cell::new(None),
            order: None,
        };
        let mut tie_score = |_t: PointOffsetType, _id: PointOffsetType| -1.0;
        assert_eq!(cmp_items(&a, &b, TARGET, &mut tie_score), Ordering::Less);
        assert_eq!(cmp_items(&a, &x, TARGET, &mut tie_score), Ordering::Less);
        assert_eq!(cmp_items(&b, &x, TARGET, &mut tie_score), Ordering::Less);
        assert_eq!(cmp_items(&x, &a, TARGET, &mut tie_score), Ordering::Greater);
        assert_eq!(cmp_items(&x, &b, TARGET, &mut tie_score), Ordering::Greater);

        // 2. End-to-end tie-pruning regression under asymmetric pairwise scores.
        {
            const M: usize = 4;
            let mut pairwise_evals = 0usize;
            let raw_score = |a: PointOffsetType, b: PointOffsetType| -> ScoreType {
                match (a, b) {
                    (TARGET, 1 | 2 | 5) => -1.0,
                    (TARGET, 3) => -3.0,
                    (TARGET, 4) => -4.0,
                    (2, 1) => -2.0,
                    (1, 2) => -0.5,
                    (5, 1) => -1.0,
                    (5, 2) => -2.0,
                    _ => -1000.0,
                }
            };

            let mut container = LinksContainer::with_capacity(M);
            let initial = [
                ScoredPointOffset {
                    idx: 1,
                    score: -1.0,
                },
                ScoredPointOffset {
                    idx: 2,
                    score: -1.0,
                },
                ScoredPointOffset {
                    idx: 3,
                    score: -3.0,
                },
                ScoredPointOffset {
                    idx: 4,
                    score: -4.0,
                },
            ];
            container.fill_from_sorted_with_heuristic(initial.into_iter(), M, raw_score);
            assert_eq!(container.links(), &[1, 2, 3, 4]);

            let mut items = ItemsBuffer::default();
            container.connect_with_heuristic(
                5,
                TARGET,
                M,
                |p, q| {
                    if p != TARGET && q != TARGET {
                        pairwise_evals += 1;
                    }
                    raw_score(p, q)
                },
                &mut items,
            );
            assert_eq!(container.links(), &[1, 2, 3, 4]);
            assert_eq!(pairwise_evals, 1);
        }

        // 3. Mixed signed-zero `-0.0` / `+0.0` regression.
        {
            const M: usize = 2;
            let mut pairwise_evals = 0usize;
            let raw_score = |a: PointOffsetType, b: PointOffsetType| -> ScoreType {
                match (a, b) {
                    (TARGET, 1) => -0.0,
                    (TARGET, 2) => -1.0,
                    (TARGET, 3) => 0.0,
                    (2, 1) | (1, 2) => -2.0,
                    (3, 1) | (1, 3) => -0.0,
                    (3, 2) | (2, 3) => -2.0,
                    _ => -1000.0,
                }
            };

            let mut container = LinksContainer::with_capacity(M);
            let initial = [
                ScoredPointOffset {
                    idx: 1,
                    score: -0.0,
                },
                ScoredPointOffset {
                    idx: 2,
                    score: -1.0,
                },
            ];
            container.fill_from_sorted_with_heuristic(initial.into_iter(), M, raw_score);
            assert_eq!(container.links(), &[1, 2]);

            let mut items = ItemsBuffer::default();
            container.connect_with_heuristic(
                3,
                TARGET,
                M,
                |p, q| {
                    if p != TARGET && q != TARGET {
                        pairwise_evals += 1;
                    }
                    raw_score(p, q)
                },
                &mut items,
            );
            assert_eq!(container.links(), &[1, 2]);
            assert_eq!(pairwise_evals, 1);
        }
    }

    #[test]
    fn test_connect_with_heuristic_after_forward_scorer_mismatch() {
        const M: usize = 2;
        const TARGET: PointOffsetType = 0;

        // Cycle-free 5-point geometry:
        // 0 (T) = (1.25, -0.5) snapping to centroid (0, 0)
        // 1 (A) = (1, 1), 2 (B) = (3, 0), 3 (X) = (0, -4), 4 (Y) = (0, 10)
        let target_raw = [1.25f32, -0.5f32];
        let centroids = [
            [0.0f32, 0.0f32],
            [1.0f32, 1.0f32],
            [3.0f32, 0.0f32],
            [0.0f32, -4.0f32],
            [0.0f32, 10.0f32],
        ];
        let neg_sq_l2 = |u: [f32; 2], v: [f32; 2]| -> ScoreType {
            let dx = u[0] - v[0];
            let dy = u[1] - v[1];
            -(dx * dx + dy * dy)
        };
        let adc = |id: PointOffsetType| neg_sq_l2(target_raw, centroids[id as usize]);
        let sdc = |a: PointOffsetType, b: PointOffsetType| {
            neg_sq_l2(centroids[a as usize], centroids[b as usize])
        };

        // Forward fill with ADC scores keeps [A, B] because SDC(B, A) = -5.0 < ADC(T, B) = -3.3125.
        let mut container = LinksContainer::with_capacity(M);
        let forward_candidates = [
            ScoredPointOffset {
                idx: 1,
                score: adc(1),
            },
            ScoredPointOffset {
                idx: 2,
                score: adc(2),
            },
        ];
        container.fill_from_sorted_with_heuristic(forward_candidates.into_iter(), M, sdc);
        assert_eq!(container.links(), &[1, 2]);

        // Invalidate stale ADC prefix before SDC backlink passes.
        container.invalidate_heuristic_cache();

        let mut reference = LinksContainer::with_capacity(M);
        reference.fill_from([1, 2].into_iter());

        let mut items = ItemsBuffer::default();
        container.connect_with_heuristic(3, TARGET, M, sdc, &mut items);
        reference.connect_with_heuristic_simple(3, TARGET, M, sdc);
        assert_eq!(container.links(), &[1, 3]);
        assert_eq!(container.links(), reference.links());

        // Subsequent worse point Y (`SDC = -100.0`) reuses the valid SDC prefix with 0 pairwise evals.
        let mut pairwise_evals = 0usize;
        container.connect_with_heuristic(
            4,
            TARGET,
            M,
            |a, b| {
                if a != TARGET && b != TARGET {
                    pairwise_evals += 1;
                }
                sdc(a, b)
            },
            &mut items,
        );
        assert_eq!(container.links(), &[1, 3]);
        assert_eq!(pairwise_evals, 0);
    }
}
