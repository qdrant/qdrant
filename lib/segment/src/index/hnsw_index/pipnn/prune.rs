//! Final prune: cuts each point's reservoir down to the degree limit of its level.
//!
//! Uses the HNSW heuristic (RobustPrune with alpha 1) as HNSW insertion runs it
//! (`link_with_heuristic`): the candidates best first, then
//! [`LinksContainer::fill_from_sorted_with_heuristic`], which drops a candidate that scores higher
//! against a link already selected than against the point. The pair scores are those of
//! `score_internal` of the scorer HNSW insertion uses, so quantized vectors are used where
//! configured.
//!
//! - **Candidates keep their reservoir scores**, in the reservoir's order: best first, ties to the
//!   lower id. These come from the matrix kernels, which round differently than `score_internal`
//!   for original vectors (f32, f16, u8) and TurboQuant through f32, and for an edge the point
//!   didn't pick itself from the reverse pick. Measured against rescoring every candidate with
//!   `score_internal` (GIST 100K and 1M, dbpedia 100K, f32 and Turbo16, with duplicate vectors
//!   grouped), the links of 0.03 to 0.07% of the points differ and recall@10 doesn't change.
//!   Rescoring mattered only for exact duplicate vectors, whose ties the heuristic breaks by
//!   exact equality: a link to a copy of the point scores against the other candidates exactly as
//!   the point does, so rounding in the candidates' own scores drops about half of them. The build groups exact duplicates into one
//!   point before partitioning (`duplicates.rs`), so they don't reach the prune. Distinct
//!   vectors whose quantized codes tie still can, and lose some links the same way; rescoring
//!   wasn't measured for them.
//! - **Skipped candidates:** the point itself, and deleted points or vectors, which HNSW search
//!   never finds either. Reservoirs never hold the point itself or NaN scores, and the caller
//!   passes only points that aren't deleted, so none of these should occur.
//!
//! # Memory and Parallelism
//!
//! The heuristic reads the vectors of the candidates it compares, and is bound by memory
//! bandwidth, not compute. Scores are computed from the stored vectors in place: copying the
//! candidates' vectors together first doesn't help, since loading them from DRAM dominates. Only
//! one point's candidates are held per thread at a time, and the result holds at most `level_m`
//! ids per point.
//!
//! Points are pruned in jobs of [`POINTS_PER_JOB`] consecutive points on the current rayon pool,
//! each writing to its own range of the result. A point's links only depend on its reservoir and
//! on `score_internal`, so the result doesn't depend on the number of threads.
//!
//! # Backends
//!
//! A [`PruneBackend`] can prune a level in batches instead, see [`prune`]. Each batch is exported
//! as a [`PruneBatch`] on the current rayon pool while the backend prunes the batch before it,
//! and the backend's links are taken as they come. Progress is added per batch. The CPU prunes
//! whatever the backend declines, and the rest of the level after an error of the backend. Host
//! memory while a batch is built: about 16 B per candidate (its entry in the point's list, then
//! its id and score in the batch) plus 24 B per point, next to the batch the backend holds (8 B
//! per candidate). The backend's batch size bounds both.
//!
//! # Progress
//!
//! Each job adds its points to the counter of the final prune once it's done, see
//! [`progress`](super::progress).

use std::sync::atomic::AtomicBool;

use common::ambient;
use common::condition_checker::ConditionChecker as _;
use common::reason::reason;
use common::types::{PointOffsetType, ScoredPointOffset};
use rayon::prelude::*;

use super::hash_prune::Reservoirs;
use super::progress::Counter;
use super::prune_backend::{PruneBackend, PruneBatch};
use super::vectors::IndexBuildVectors;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::links_container::LinksContainer;
use crate::vector_storage::NotDeletedChecker;

/// Points pruned per job, and between checks of the stop flag.
///
/// The same number HNSW insertion runs per job (`HNSW_BUILD_MAX_PAR_LEN`): about 8 ms of work on
/// GIST (1M x 960 at level 0, 10.3 s on 12 threads, so about 124 µs per point and
/// thread). Stopping takes no longer than that, and a level of a million points gives 16k jobs to
/// balance over the threads.
const POINTS_PER_JOB: usize = 64;

/// Links of `points` (the points of one level, sorted, distinct, non-deleted), at most `level_m`
/// each, chosen from their reservoirs by the HNSW heuristic. In the order of `points`.
///
/// If `backend` takes the level, it prunes it in batches of its own size, in the order of
/// `points`, and the CPU prunes the rest if it fails (or declines). Each point is counted once.
///
/// Scores pairs as `score_internal` of HNSW insertion's scorer does, with a
/// [`IndexBuildVectors::pair_scorer`] of `source`, which reads no original vector when it is
/// quantized. Skips candidates that `not_deleted` rejects.
///
/// Runs in parallel on the current rayon pool, and checks `stopped` before every
/// [`POINTS_PER_JOB`] points. Adds all of `points` to `progress` by the time it returns, each job
/// its own once it's done. Fails if a scorer over the original vectors can't be created.
#[expect(clippy::too_many_arguments, reason = "the inputs of the final prune")]
pub(super) fn prune(
    reservoirs: &Reservoirs,
    points: &[PointOffsetType],
    level_m: usize,
    source: IndexBuildVectors<'_>,
    not_deleted: &NotDeletedChecker<'_>,
    backend: Option<&dyn PruneBackend>,
    stopped: &AtomicBool,
    progress: Counter<'_>,
) -> OperationResult<Vec<Vec<PointOffsetType>>> {
    check_process_stopped(stopped)?;
    let pruner = backend
        .filter(|_| level_m > 0)
        .and_then(|backend| backend.level(points.len(), reservoirs.capacity(), level_m));
    let Some(mut pruner) = pruner else {
        return prune_on_cpu(
            reservoirs,
            points,
            level_m,
            source,
            not_deleted,
            stopped,
            progress,
        );
    };
    let mut links = Vec::with_capacity(points.len());
    let export = |chunk: &[PointOffsetType]| {
        PruneBatch::from_lists(
            chunk
                .par_iter()
                .map(|&point| {
                    let _scope = ambient::unmeasured_guard(reason("Internal operation"));
                    candidates(reservoirs, point, not_deleted)
                })
                .collect(),
            level_m,
        )
    };
    let mut chunks = points.chunks(pruner.batch_points().max(1));
    let mut exported = chunks.next().map(|chunk| (chunk, export(chunk)));
    while let Some((chunk, batch)) = exported.take() {
        check_process_stopped(stopped)?;
        // The next batch is exported while the backend prunes this one, which stays on this
        // thread: its ambient scope is the caller's
        let mut next = None;
        let pruned = rayon::in_place_scope(|scope| {
            scope.spawn(|_| next = chunks.next().map(|chunk| (chunk, export(chunk))));
            pruner.prune(&batch)
        });
        // The backend logs its own errors; a wrong count is one too
        let failure = match pruned {
            Ok(batch_links) if batch_links.len() == chunk.len() => {
                links.extend(batch_links);
                progress.add(chunk.len() as u64);
                exported = next;
                continue;
            }
            Ok(batch_links) => {
                format!("{} lists for {} points", batch_links.len(), chunk.len())
            }
            Err(error) => error.to_string(),
        };
        log::debug!(
            "PiPNN prune backend failed after {} of {} points, the rest of the level on the \
                 CPU: {failure}",
            links.len(),
            points.len(),
        );
        break;
    }
    // Releases the backend's level before the CPU prunes the rest
    drop(pruner);
    let rest = prune_on_cpu(
        reservoirs,
        &points[links.len()..],
        level_m,
        source,
        not_deleted,
        stopped,
        progress,
    )?;
    links.extend(rest);
    Ok(links)
}

/// The CPU's prune of `points`, see [`prune`].
fn prune_on_cpu(
    reservoirs: &Reservoirs,
    points: &[PointOffsetType],
    level_m: usize,
    source: IndexBuildVectors<'_>,
    not_deleted: &NotDeletedChecker<'_>,
    stopped: &AtomicBool,
    progress: Counter<'_>,
) -> OperationResult<Vec<Vec<PointOffsetType>>> {
    debug_assert!(
        points.is_sorted_by(|a, b| a < b),
        "points must be sorted and distinct",
    );
    check_process_stopped(stopped)?;
    // Empty lists don't allocate
    let mut links = vec![Vec::new(); points.len()];
    if level_m == 0 || points.is_empty() {
        progress.add(points.len() as u64);
        return Ok(links);
    }

    points
        .par_chunks(POINTS_PER_JOB)
        .zip(links.par_chunks_mut(POINTS_PER_JOB))
        // Every job stealable until the end, see `HNSW_BUILD_MAX_PAR_LEN`
        .with_max_len(1)
        .try_for_each(|(points, links)| -> OperationResult<()> {
            check_process_stopped(stopped)?;
            let Some(&first) = points.first() else {
                return Ok(());
            };
            let _scope = ambient::unmeasured_guard(reason("Internal operation"));
            // One scorer per job: over the originals, making one copies a point's vector
            let scorer = source.pair_scorer(first)?;
            // Reused, so each point's links are allocated once, at their size
            let mut container = LinksContainer::with_capacity(level_m);
            for (&point, links) in points.iter().zip(links) {
                container.fill_from_sorted_with_heuristic(
                    candidates(reservoirs, point, not_deleted).into_iter(),
                    level_m,
                    |a, b| scorer.score(a, b),
                );
                *links = container.links().to_vec();
            }
            progress.add(points.len() as u64);
            Ok(())
        })?;
    Ok(links)
}

/// The candidates of `point` that can become links, best first by their reservoir scores, ties to
/// the lower id. Leaves out the point itself and deleted points and vectors.
fn candidates(
    reservoirs: &Reservoirs,
    point: PointOffsetType,
    not_deleted: &NotDeletedChecker<'_>,
) -> Vec<ScoredPointOffset> {
    let mut candidates = reservoirs.candidates(point);
    candidates
        .retain(|candidate| candidate.idx != point && not_deleted.check_infallible(candidate.idx));
    candidates
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common::bitvec::BitVec;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom as _;
    use rand::{RngExt as _, SeedableRng as _};
    use rstest::rstest;
    use tempfile::TempDir;

    use super::*;
    use crate::common::operation_error::OperationError;
    use crate::data_types::vectors::{VectorElementType, VectorRef};
    use crate::index::hnsw_index::pipnn::progress::TestCounter;
    use crate::index::hnsw_index::pipnn::prune_backend::{LevelPruner, heuristic_links};
    use crate::index::hnsw_index::point_scorer::FilteredScorer;
    use crate::types::{
        BinaryQuantization, BinaryQuantizationConfig, BinaryQuantizationEncoding, Distance,
        QuantizationConfig, ScalarQuantizationConfig, TurboQuantBitSize,
        TurboQuantQuantizationConfig, TurboQuantization,
    };
    use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
    use crate::vector_storage::quantized::quantized_vectors::{
        QuantizedVectors, QuantizedVectorsStorageType,
    };
    use crate::vector_storage::{VectorStorage as _, VectorStorageEnum, VectorStorageRead as _};

    /// Points in the storage.
    const POINTS: usize = 400;
    /// Low, so the heuristic drops many candidates.
    const DIM: usize = 16;
    /// Reservoir slots, as at level 0 with m = 16 and a reservoir factor of 2. Room for all
    /// candidates, so the reservoirs keep every one.
    const CAPACITY: usize = 64;
    /// Nearest and random other points that become the candidates of most points.
    const NEAREST: usize = 24;
    const RANDOM: usize = 8;
    /// Small enough that many points reach it.
    const LEVEL_M: usize = 6;

    #[derive(Clone, Copy, Debug)]
    enum Data {
        /// Uniform in `[-1, 1)`.
        Random,
        /// Integers in `-3..=3`: many equal scores, so the tie rule matters.
        Integer,
    }

    struct Fixture {
        storage: VectorStorageEnum,
        quantized: Option<QuantizedVectors>,
        deleted: BitVec,
        /// The points of the level: every id but those `% 4 == 3`, so the ids have gaps, as on
        /// upper levels.
        points: Vec<PointOffsetType>,
        _dir: TempDir,
    }

    impl Fixture {
        fn new(data: Data, distance: Distance, quantization: Option<QuantizationConfig>) -> Self {
            let mut rng = StdRng::seed_from_u64(42);
            let mut storage = new_volatile_dense_vector_storage(DIM, distance);
            for id in 0..POINTS as PointOffsetType {
                let vector: Vec<VectorElementType> = match data {
                    Data::Random => (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect(),
                    Data::Integer => (0..DIM)
                        .map(|_| f32::from(rng.random_range(-3i8..=3)))
                        .collect(),
                };
                let vector = distance.preprocess_vector::<VectorElementType>(vector);
                storage.insert_vector(id, VectorRef::from(&vector)).unwrap();
            }
            let dir = tempfile::tempdir().unwrap();
            let quantized = quantization.map(|config| {
                QuantizedVectors::create(
                    &storage,
                    &config,
                    QuantizedVectorsStorageType::Immutable,
                    &dir.path().join("quantized"),
                    1,
                    &AtomicBool::new(false),
                )
                .unwrap()
            });
            Self {
                storage,
                quantized,
                deleted: BitVec::repeat(false, POINTS),
                points: (0..POINTS as PointOffsetType)
                    .filter(|p| p % 4 != 3)
                    .collect(),
                _dir: dir,
            }
        }

        fn source(&self) -> IndexBuildVectors<'_> {
            IndexBuildVectors::new(&self.storage, self.quantized.as_ref())
        }

        fn not_deleted(&self) -> NotDeletedChecker<'_> {
            self.storage.not_deleted_checker(&self.deleted)
        }

        /// The scorer of HNSW insertion for `point`, which picks quantized or original vectors.
        fn scorer(&self, point: PointOffsetType) -> FilteredScorer<'_> {
            FilteredScorer::new_internal(
                point,
                &self.storage,
                self.quantized.as_ref(),
                None,
                self.storage.not_deleted_checker(&self.deleted),
            )
            .unwrap()
        }

        /// The same over the original vectors, as if there were no quantization.
        fn original_scorer(&self, point: PointOffsetType) -> FilteredScorer<'_> {
            FilteredScorer::new_internal(
                point,
                &self.storage,
                None::<&QuantizedVectors>,
                None,
                self.storage.not_deleted_checker(&self.deleted),
            )
            .unwrap()
        }

        fn is_deleted(&self, point: PointOffsetType) -> bool {
            self.deleted[point as usize] || self.storage.is_deleted_vector(point)
        }

        /// Candidates of each point of the level, scored by `score_internal`, as an exact kernel
        /// scores them:
        /// - none for every 10th point, one random other point for every 10th after it,
        /// - otherwise its [`NEAREST`] nearest points and [`RANDOM`] random others.
        ///
        /// Checks that the prune scores every pair bit for bit as `score_internal`, in argument
        /// order.
        fn candidates(&self, seed: u64) -> Vec<Vec<ScoredPointOffset>> {
            let mut rng = StdRng::seed_from_u64(seed);
            let scorer = self.scorer(0);
            let pairs = self.source().pair_scorer(0).unwrap();
            self.points
                .iter()
                .enumerate()
                .map(|(i, &point)| {
                    let mut others: Vec<_> = self
                        .points
                        .iter()
                        .filter(|&&other| other != point)
                        .map(|&idx| {
                            let score = scorer.score_internal(point, idx);
                            assert_eq!(pairs.score(point, idx).to_bits(), score.to_bits());
                            ScoredPointOffset { idx, score }
                        })
                        .collect();
                    match i % 10 {
                        0 => Vec::new(),
                        1 => vec![others[rng.random_range(0..others.len())]],
                        _ => {
                            others.sort_by(|a, b| {
                                b.score.total_cmp(&a.score).then(a.idx.cmp(&b.idx))
                            });
                            let (nearest, rest) = others.split_at_mut(NEAREST);
                            rest.shuffle(&mut rng);
                            nearest.iter().chain(&rest[..RANDOM]).copied().collect()
                        }
                    }
                })
                .collect()
        }

        /// Reservoirs holding exactly `candidates`, each in a bucket of its own.
        fn reservoirs(&self, candidates: &[Vec<ScoredPointOffset>]) -> Reservoirs {
            let reservoirs = Reservoirs::new(&self.points, CAPACITY);
            for (&point, candidates) in self.points.iter().zip(candidates) {
                assert!(candidates.len() <= CAPACITY);
                for (hash, candidate) in candidates.iter().enumerate() {
                    reservoirs.insert(point, candidate.idx, hash as u16, candidate.score);
                }
            }
            reservoirs
        }

        /// [`prune`], which must add all of its points to the progress if it succeeds, and none
        /// if stopped before.
        fn prune(
            &self,
            reservoirs: &Reservoirs,
            level_m: usize,
            stopped: &AtomicBool,
        ) -> OperationResult<Vec<Vec<PointOffsetType>>> {
            let counter = TestCounter::default();
            let links = prune(
                reservoirs,
                &self.points,
                level_m,
                self.source(),
                &self.not_deleted(),
                None,
                stopped,
                counter.counter(),
            );
            let want = if links.is_ok() { self.points.len() } else { 0 };
            assert_eq!(counter.load(), want as u64, "progress");
            links
        }

        /// Prunes reservoirs holding `candidates`, and checks the guarantees of [`prune`].
        fn pruned(
            &self,
            candidates: &[Vec<ScoredPointOffset>],
            level_m: usize,
        ) -> Vec<Vec<PointOffsetType>> {
            let links = self
                .prune(
                    &self.reservoirs(candidates),
                    level_m,
                    &AtomicBool::new(false),
                )
                .unwrap();
            self.check_links(candidates, &links, level_m);
            links
        }

        /// One list per point, each with at most `level_m` distinct links among its candidates,
        /// neither itself nor deleted, and its best candidate first if it may have any.
        #[track_caller]
        fn check_links(
            &self,
            candidates: &[Vec<ScoredPointOffset>],
            links: &[Vec<PointOffsetType>],
            level_m: usize,
        ) {
            assert_eq!(links.len(), self.points.len());
            for ((&point, candidates), links) in self.points.iter().zip(candidates).zip(links) {
                assert!(links.len() <= level_m, "{point}: {links:?}");
                let distinct: HashSet<_> = links.iter().collect();
                assert_eq!(distinct.len(), links.len(), "{point}: {links:?}");
                for link in links {
                    assert_ne!(*link, point, "{point} links to itself");
                    assert!(!self.is_deleted(*link), "{point} links to deleted {link}");
                    assert!(
                        candidates.iter().any(|c| c.idx == *link),
                        "{point} links to {link}, which isn't its candidate",
                    );
                }
                if level_m > 0 {
                    let best = self.sorted(candidates).first().map(|&(idx, _)| idx);
                    assert_eq!(links.first(), best.as_ref(), "{point}");
                }
            }
        }

        /// The candidates that aren't deleted, with their given scores, best first, ties to the
        /// lower id.
        fn sorted(&self, candidates: &[ScoredPointOffset]) -> Vec<(PointOffsetType, f32)> {
            let mut scored: Vec<_> = candidates
                .iter()
                .filter(|c| !self.is_deleted(c.idx))
                .map(|c| (c.idx, c.score))
                .collect();
            scored.sort_by(|a, b| {
                b.1.partial_cmp(&a.1)
                    .expect("no NaN in the tests")
                    .then(a.0.cmp(&b.0))
            });
            scored
        }

        /// The links HNSW's heuristic picks on its own for every point, as `link_with_heuristic`
        /// runs it, over the candidates sorted by their given scores, and pair scores from a
        /// scorer made for the point.
        fn expected<'a>(
            &'a self,
            candidates: &[Vec<ScoredPointOffset>],
            level_m: usize,
            scorer: impl Fn(PointOffsetType) -> FilteredScorer<'a>,
        ) -> Vec<Vec<PointOffsetType>> {
            self.points
                .iter()
                .zip(candidates)
                .map(|(&point, candidates)| {
                    heuristic(self.sorted(candidates).into_iter(), level_m, &scorer(point))
                })
                .collect()
        }
    }

    /// [`LinksContainer::fill_from_sorted_with_heuristic`] over `(candidate, score)` pairs.
    fn heuristic(
        sorted: impl Iterator<Item = (PointOffsetType, f32)>,
        level_m: usize,
        scorer: &FilteredScorer<'_>,
    ) -> Vec<PointOffsetType> {
        let mut container = LinksContainer::with_capacity(level_m);
        container.fill_from_sorted_with_heuristic(
            sorted.map(|(idx, score)| ScoredPointOffset { idx, score }),
            level_m,
            |a, b| scorer.score_internal(a, b),
        );
        container.into_vec()
    }

    #[expect(deprecated, reason = "always_ram")]
    fn scalar() -> QuantizationConfig {
        ScalarQuantizationConfig {
            r#type: Default::default(),
            quantile: None,
            always_ram: None,
            memory: None,
        }
        .into()
    }

    #[expect(deprecated, reason = "always_ram")]
    fn binary(encoding: BinaryQuantizationEncoding) -> QuantizationConfig {
        QuantizationConfig::Binary(BinaryQuantization {
            binary: BinaryQuantizationConfig {
                always_ram: None,
                memory: None,
                encoding: Some(encoding),
                query_encoding: None,
            },
        })
    }

    #[expect(deprecated, reason = "always_ram")]
    fn turbo(bits: TurboQuantBitSize) -> QuantizationConfig {
        QuantizationConfig::Turbo(TurboQuantization {
            turbo: TurboQuantQuantizationConfig {
                always_ram: None,
                memory: None,
                bits: Some(bits),
            },
        })
    }

    /// Equal links, reporting the first point that differs instead of all of them.
    #[track_caller]
    fn assert_same_links(
        points: &[PointOffsetType],
        got: &[Vec<PointOffsetType>],
        want: &[Vec<PointOffsetType>],
    ) {
        assert_eq!(got.len(), want.len(), "number of points");
        if let Some(i) = (0..got.len()).find(|&i| got[i] != want[i]) {
            panic!("point {}: got {:?}, want {:?}", points[i], got[i], want[i]);
        }
    }

    /// Number of points whose links differ.
    fn differing(a: &[Vec<PointOffsetType>], b: &[Vec<PointOffsetType>]) -> usize {
        a.iter().zip(b).filter(|(a, b)| a != b).count()
    }

    /// The same links as HNSW's heuristic run on its own for every point, also where scores tie.
    /// The heuristic drops candidates, and stops at `level_m` for many points.
    #[rstest]
    fn original_vectors(
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid, Distance::Manhattan)]
        distance: Distance,
        #[values(Data::Random, Data::Integer)] data: Data,
    ) {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(data, distance, None);
        let candidates = fixture.candidates(1);
        let links = fixture.pruned(&candidates, LEVEL_M);
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        assert_same_links(&fixture.points, &links, &expected);

        // Both the heuristic and the limit matter
        let full = links.iter().filter(|links| links.len() == LEVEL_M).count();
        let dropped = (candidates.iter().zip(&links))
            .filter(|&(candidates, links)| {
                let sorted: Vec<_> = (fixture.sorted(candidates).into_iter())
                    .map(|(idx, _)| idx)
                    .collect();
                !sorted.starts_with(links)
            })
            .count();
        assert!(
            full >= 10 && dropped >= 10,
            "{full} full, {dropped} dropped"
        );
    }

    /// The heuristic scores with the quantized vectors, like HNSW insertion: the original vectors
    /// would give other links.
    #[rstest]
    fn scalar_quantization(
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
    ) {
        let _scope = ambient::test_guard();
        check_quantized(&Fixture::new(Data::Random, distance, Some(scalar())));
    }

    /// Popcount scores, with many ties.
    #[rstest]
    fn binary_quantization(
        #[values(
            BinaryQuantizationEncoding::OneBit,
            BinaryQuantizationEncoding::TwoBits
        )]
        encoding: BinaryQuantizationEncoding,
        #[values(Distance::Dot, Distance::Euclid)] distance: Distance,
    ) {
        let _scope = ambient::test_guard();
        check_quantized(&Fixture::new(
            Data::Random,
            distance,
            Some(binary(encoding)),
        ));
    }

    /// The heuristic on the quantized scores, which differ from the originals' for some points.
    fn check_quantized(fixture: &Fixture) {
        let candidates = fixture.candidates(1);
        let links = fixture.pruned(&candidates, LEVEL_M);
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        assert_same_links(&fixture.points, &links, &expected);

        let original = fixture.expected(&candidates, LEVEL_M, |p| fixture.original_scorer(p));
        let changed = differing(&original, &expected);
        assert!(changed > 0, "the originals give the same links");
    }

    /// With quantized vectors, the prune reads no original vector: it gives the same links over
    /// a storage without any, where reading one panics.
    #[test]
    fn no_original_vectors() {
        let _scope = ambient::test_guard();
        let quantization = Some(turbo(TurboQuantBitSize::Bits4));
        let mut fixture = Fixture::new(Data::Random, Distance::Euclid, quantization);
        let candidates = fixture.candidates(1);
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        fixture.storage = new_volatile_dense_vector_storage(DIM, Distance::Euclid);
        let links = fixture.pruned(&candidates, LEVEL_M);
        assert_same_links(&fixture.points, &links, &expected);
    }

    /// The candidates keep their reservoir scores, even where they are unrelated to the real
    /// ones: here random and positive.
    #[rstest]
    fn keeps_the_reservoir_scores(
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
        #[values(None, Some(scalar()))] quantization: Option<QuantizationConfig>,
    ) {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, distance, quantization);
        let mut candidates = fixture.candidates(1);
        let mut rng = StdRng::seed_from_u64(2);
        for candidate in candidates.iter_mut().flatten() {
            candidate.score = rng.random_range(0.0..1.0);
        }
        let links = fixture.pruned(&candidates, LEVEL_M);
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        assert_same_links(&fixture.points, &links, &expected);

        // Rescoring with `score_internal` would pick other links
        let mut rescored = candidates;
        let scorer = fixture.scorer(0);
        for (&point, candidates) in fixture.points.iter().zip(&mut rescored) {
            for candidate in candidates {
                candidate.score = scorer.score_internal(point, candidate.idx);
            }
        }
        let rescored = fixture.expected(&rescored, LEVEL_M, |p| fixture.scorer(p));
        let changed = differing(&rescored, &expected);
        assert!(
            changed * 2 > fixture.points.len(),
            "{changed} points changed"
        );
    }

    /// Degree limits of 0, 1, below the candidates, and above all of them.
    #[rstest]
    fn degree_limits(#[values(0, 1, 3, 1000)] level_m: usize) {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, Distance::Euclid, Some(scalar()));
        let candidates = fixture.candidates(1);
        let links = fixture.pruned(&candidates, level_m);
        let expected = fixture.expected(&candidates, level_m, |p| fixture.scorer(p));
        assert_same_links(&fixture.points, &links, &expected);

        match level_m {
            0 => assert!(links.iter().all(Vec::is_empty)),
            // `check_links` has the best candidate first, so that's all
            1 => assert!(
                links
                    .iter()
                    .zip(&candidates)
                    .all(|(links, candidates)| links.len() == candidates.len().min(1))
            ),
            // Only the heuristic limits the links
            1000 => assert!(
                links
                    .iter()
                    .zip(&candidates)
                    .any(|(links, candidates)| links.len() > LEVEL_M
                        && links.len() < candidates.len())
            ),
            _ => {}
        }
    }

    /// Points without candidates, or with only deleted ones, have no links, and deleted points,
    /// or points with deleted vectors, are never linked.
    #[test]
    fn deleted_candidates_and_points_without_candidates() {
        let _scope = ambient::test_guard();
        let mut fixture = Fixture::new(Data::Random, Distance::Dot, None);
        let candidates = fixture.candidates(1);

        // The candidates of every 10th point after the one without any, and some others
        let mut rng = StdRng::seed_from_u64(3);
        let mut deleted = HashSet::new();
        for (i, candidates) in candidates.iter().enumerate() {
            for candidate in candidates {
                if i % 10 == 1 || rng.random_bool(0.05) {
                    deleted.insert(candidate.idx);
                }
            }
        }
        assert!(deleted.len() > 20);
        // Points of the level aren't deleted, but test it anyway: half as points, half as
        // vectors
        for (i, &point) in deleted.iter().enumerate() {
            if i % 2 == 0 {
                fixture.deleted.set(point as usize, true);
            } else {
                fixture.storage.delete_vector(point).unwrap();
            }
        }

        let links = fixture.pruned(&candidates, LEVEL_M);
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        assert_same_links(&fixture.points, &links, &expected);
        for (i, links) in links.iter().enumerate() {
            assert!(links.iter().all(|link| !deleted.contains(link)));
            if i % 10 <= 1 {
                assert!(links.is_empty(), "{}: {links:?}", fixture.points[i]);
            } else {
                assert!(!links.is_empty(), "{}", fixture.points[i]);
            }
        }
    }

    /// Links come in the order of the points: each point's only candidate is the next point.
    #[test]
    fn links_in_the_order_of_points() {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, Distance::Cosine, None);
        let points = &fixture.points;
        let scorer = fixture.scorer(0);
        let next = |i: usize| points[(i + 1) % points.len()];
        let candidates: Vec<_> = (0..points.len())
            .map(|i| {
                vec![ScoredPointOffset {
                    idx: next(i),
                    score: scorer.score_internal(points[i], next(i)),
                }]
            })
            .collect();
        let links = fixture.pruned(&candidates, LEVEL_M);
        for (i, links) in links.iter().enumerate() {
            assert_eq!(links, &[next(i)], "point {}", points[i]);
        }
    }

    /// The same links from any number of threads, in pools that never entered an ambient scope.
    #[test]
    fn same_links_on_any_number_of_threads() {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, Distance::Euclid, Some(scalar()));
        let candidates = fixture.candidates(4);
        let reservoirs = fixture.reservoirs(&candidates);
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        // Several jobs
        assert!(fixture.points.len() > 4 * POINTS_PER_JOB);
        for threads in [1, 2, 7] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap();
            let links = pool
                .install(|| fixture.prune(&reservoirs, LEVEL_M, &AtomicBool::new(false)))
                .unwrap();
            assert_same_links(&fixture.points, &links, &expected);
        }
    }

    #[rstest]
    fn stopped(#[values(0, LEVEL_M)] level_m: usize) {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, Distance::Dot, None);
        let reservoirs = fixture.reservoirs(&fixture.candidates(1));
        let result = fixture.prune(&reservoirs, level_m, &AtomicBool::new(true));
        assert!(matches!(result, Err(OperationError::Cancelled { .. })));
    }

    /// Points per batch of the test backend: several batches, the last one partial.
    const BATCH_POINTS: usize = 37;

    #[derive(Clone, Copy, Debug)]
    enum Kind {
        Takes,
        FailsAtBatch(usize),
        StopsAfterBatch(usize),
        Declines,
    }

    /// A backend that prunes with the CPU's heuristic, and misbehaves as `kind` says.
    struct TestBackend<'a> {
        kind: Kind,
        source: IndexBuildVectors<'a>,
        stopped: &'a AtomicBool,
        calls: AtomicUsize,
    }

    impl TestBackend<'_> {
        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl PruneBackend for TestBackend<'_> {
        fn level(
            &self,
            _points: usize,
            _max_candidates: usize,
            _level_m: usize,
        ) -> Option<Box<dyn LevelPruner + '_>> {
            match self.kind {
                Kind::Declines => None,
                Kind::Takes | Kind::FailsAtBatch(_) | Kind::StopsAfterBatch(_) => {
                    Some(Box::new(TestPruner { backend: self }))
                }
            }
        }
    }

    struct TestPruner<'a, 'b> {
        backend: &'a TestBackend<'b>,
    }

    impl LevelPruner for TestPruner<'_, '_> {
        fn batch_points(&self) -> usize {
            BATCH_POINTS
        }

        fn prune(&mut self, batch: &PruneBatch) -> OperationResult<Vec<Vec<PointOffsetType>>> {
            assert_eq!(batch.firsts().len(), batch.points() + 1);
            assert_eq!(batch.ids().len(), *batch.firsts().last().unwrap());
            assert_eq!(batch.scores().len(), batch.ids().len());
            assert_eq!(batch.level_m(), LEVEL_M);
            let call = self.backend.calls.fetch_add(1, Ordering::Relaxed) + 1;
            match self.backend.kind {
                Kind::FailsAtBatch(n) if call == n => {
                    return Err(OperationError::service_error("test backend failure"));
                }
                Kind::StopsAfterBatch(n) if call == n => {
                    self.backend.stopped.store(true, Ordering::Relaxed);
                }
                Kind::Takes | Kind::FailsAtBatch(_) | Kind::StopsAfterBatch(_) | Kind::Declines => {
                }
            }
            let pairs = self.backend.source.pair_scorer(0)?;
            Ok(heuristic_links(batch, |a, b| pairs.score(a, b)))
        }
    }

    /// Whatever the backend does, every point is pruned once, with the CPU's links, and counted
    /// once; a stop ends the prune.
    #[rstest]
    fn backend_batches_and_fallback(
        #[values(
            Kind::Takes,
            Kind::FailsAtBatch(3),
            Kind::StopsAfterBatch(1),
            Kind::Declines
        )]
        kind: Kind,
    ) {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Integer, Distance::Euclid, None);
        let candidates = fixture.candidates(1);
        let reservoirs = fixture.reservoirs(&candidates);
        let stopped = AtomicBool::new(false);
        let backend = TestBackend {
            kind,
            source: fixture.source(),
            stopped: &stopped,
            calls: AtomicUsize::new(0),
        };
        let counter = TestCounter::default();
        let result = prune(
            &reservoirs,
            &fixture.points,
            LEVEL_M,
            fixture.source(),
            &fixture.not_deleted(),
            Some(&backend),
            &stopped,
            counter.counter(),
        );
        match kind {
            Kind::StopsAfterBatch(_) => {
                assert!(matches!(result, Err(OperationError::Cancelled { .. })));
                assert_eq!(backend.calls(), 1);
                return;
            }
            Kind::Takes => assert_eq!(backend.calls(), fixture.points.len().div_ceil(BATCH_POINTS)),
            Kind::FailsAtBatch(n) => assert_eq!(backend.calls(), n),
            Kind::Declines => assert_eq!(backend.calls(), 0),
        }
        let expected = fixture.expected(&candidates, LEVEL_M, |p| fixture.scorer(p));
        assert_same_links(&fixture.points, &result.unwrap(), &expected);
        assert_eq!(
            counter.load(),
            fixture.points.len() as u64,
            "each point counted once",
        );
    }

    #[test]
    fn no_points() {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, Distance::Dot, None);
        let reservoirs = Reservoirs::new(&[], CAPACITY);
        let counter = TestCounter::default();
        let links = prune(
            &reservoirs,
            &[],
            LEVEL_M,
            fixture.source(),
            &fixture.not_deleted(),
            None,
            &AtomicBool::new(false),
            counter.counter(),
        )
        .unwrap();
        assert!(links.is_empty());
        assert_eq!(counter.load(), 0);
    }

    #[test]
    fn one_point() {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(Data::Random, Distance::Dot, None);
        let reservoirs = Reservoirs::new(&[7], CAPACITY);
        let counter = TestCounter::default();
        let links = prune(
            &reservoirs,
            &[7],
            LEVEL_M,
            fixture.source(),
            &fixture.not_deleted(),
            None,
            &AtomicBool::new(false),
            counter.counter(),
        )
        .unwrap();
        assert_eq!(links, vec![Vec::<PointOffsetType>::new()]);
        assert_eq!(counter.load(), 1);
    }
}
