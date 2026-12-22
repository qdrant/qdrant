//! Coherence of the level-0 search implementations on graphs with inline
//! vectors.
//!
//! The same search exists in several implementations, kept separate on
//! purpose (each is tuned for its IO model):
//!
//! - in RAM: [`GraphLayers::search_with_vectors`], the reference;
//! - batched rounds: [`GraphLayersBatched::search_with_vectors`];
//! - streaming: [`streaming::search_with_vectors`].
//!
//! An optimization of one of them must not make it drift away from the
//! others. Every variant runs on the same graphs, filters, entries and
//! queries, and is compared with its *peer* in [`CASES`]: the closest other
//! variant. How close they must be depends on how they differ ([`Tier`]):
//!
//! - [`Tier::Exact`]: same steps, different code. Same results, and the same
//!   points expanded, except where the link budgets differ.
//! - [`Tier::SameSteps`]: same steps, different IO model. The same points
//!   expanded, except for intended differences, with a small tolerance for
//!   the order in which reads complete. This is the sharp check: a changed
//!   limit or neighbor selection changes the expanded points.
//! - [`Tier::Parallel`]: more candidates expanded at a time, so the search
//!   path differs. The work (vectors scored) stays within a ratio of the
//!   peer.
//!
//! In all tiers, the recall of the exact top is not worse than the
//! reference's, minus a small margin.
//!
//! Intended differences are listed in code: [`terminal_read`],
//! [`links_scoring`] and [`link_budget`]. A new variant goes into
//! [`Variant`] and [`CASES`]; the exhaustive matches make the test cover it.

use std::cell::RefCell;
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

use common::ambient;
use common::bitvec::BitVec;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use common::universal_io::{MmapFs, UniversalRead};
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng};
use tempfile::{Builder, TempDir};

use super::create_graph_layer_builder_fixture;
use crate::data_types::vectors::VectorElementType;
use crate::fixtures::cold_fs_fixtures::ColdFs;
use crate::fixtures::index_fixtures::{TestRawScorerProducer, random_vector};
use crate::index::hnsw_index::graph_layers::{GraphLayers, SearchAlgorithm, SearchEntry};
use crate::index::hnsw_index::graph_layers_batched::GraphLayersBatched;
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::graph_links::{GraphLinksFormat, GraphLinksResidency};
use crate::index::hnsw_index::point_scorer::{FilteredBytesScorer, FilteredScorer};
use crate::index::hnsw_index::{GraphWithVectorsScorers, HnswM, streaming};
use crate::types::Distance;
use crate::vector_storage::query_scorer::QueryScorerBytes;
use crate::vector_storage::{DEFAULT_STOPPED, RawScorerBuilder};

const NUM_POINTS: usize = 1000;
const M: usize = 8;
const DIM: usize = 8;
const TOP: usize = 5;
/// Small enough that the search path matters for the recall.
const EF: usize = 10;
const QUERIES: usize = 20;
const DISTANCE: Distance = Distance::Cosine;

/// Allowed recall loss against the reference, out of `QUERIES * TOP`.
const RECALL_MARGIN: usize = QUERIES * TOP / 50;
/// [`Tier::SameSteps`]: allowed share of expanded points that differ from
/// the peer's, beyond intended differences.
const PATH_TOLERANCE: f64 = 0.02;
/// [`Tier::Exact`]: allowed share of expanded points that differ from the
/// peer's, where the [`link_budget`] differs and binds.
const BUDGET_PATH_TOLERANCE: f64 = 0.2;

/// A level-0 search implementation, with its parameters.
#[derive(Clone, Copy, Debug)]
enum Variant {
    /// [`GraphLayers::search_with_vectors`]: the reference.
    InRam,
    /// [`GraphLayersBatched::search_with_vectors`] over mmap.
    Batched { batch_size: usize },
    /// [`streaming::search_with_vectors`] over a disk cache over a blob
    /// store, as on network backends.
    Streaming { window: usize },
}

/// How close a variant must be to its peer.
#[derive(Clone, Copy, Debug)]
enum Tier {
    /// Same results, same points expanded. Where the [`link_budget`] differs
    /// and binds: same points expanded, up to [`BUDGET_PATH_TOLERANCE`].
    Exact,
    /// Same points expanded, up to intended differences and
    /// [`PATH_TOLERANCE`].
    SameSteps,
    /// Vectors scored (base and links) within this ratio of the peer's.
    Parallel { work: (f64, f64) },
}

/// A variant, and the variant (index in [`CASES`]) it is compared with.
struct Case {
    variant: Variant,
    peer: Option<(usize, Tier)>,
}

const CASES: &[Case] = &[
    Case {
        variant: Variant::InRam,
        peer: None,
    },
    Case {
        variant: Variant::Batched { batch_size: 1 },
        peer: Some((0, Tier::Exact)),
    },
    Case {
        variant: Variant::Batched { batch_size: 16 },
        // Candidates a sequential search would have pruned are expanded too.
        peer: Some((0, Tier::Parallel { work: (0.67, 4.0) })),
    },
    Case {
        variant: Variant::Streaming { window: 1 },
        peer: Some((1, Tier::SameSteps)),
    },
    Case {
        variant: Variant::Streaming { window: 16 },
        // Same parallelism, but in completion order instead of rounds.
        peer: Some((2, Tier::Parallel { work: (0.67, 1.5) })),
    },
];

/// Intended difference: whether a variant reads the first candidate below
/// the lower bound, for its base vector (so it expands one more point).
fn terminal_read(variant: Variant) -> bool {
    match variant {
        Variant::InRam | Variant::Batched { .. } => true,
        // It would cost one more round trip.
        Variant::Streaming { .. } => false,
    }
}

/// Which link vectors a variant scores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinksScoring {
    /// Only of the neighbors that match the filter.
    Matches,
    /// Of all unvisited neighbors, before filtering: link vectors are only
    /// available while an entry is parsed, and the filter is checked in a
    /// batch afterwards.
    AllUnvisited,
}

/// Intended difference: link vector counts are not comparable across kinds.
fn links_scoring(variant: Variant, algorithm: SearchAlgorithm) -> LinksScoring {
    match (variant, algorithm) {
        (
            Variant::InRam | Variant::Batched { .. } | Variant::Streaming { .. },
            SearchAlgorithm::Hnsw,
        )
        | (Variant::InRam, SearchAlgorithm::Acorn) => LinksScoring::Matches,
        (Variant::Batched { .. } | Variant::Streaming { .. }, SearchAlgorithm::Acorn) => {
            LinksScoring::AllUnvisited
        }
    }
}

/// Which links use up the per-node link limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkBudget {
    /// Links that are visited or match the filter.
    VisitedAndMatches,
    /// Only unvisited links that match the filter.
    UnvisitedMatches,
}

/// Intended difference: only the in-RAM HNSW search counts visited links, see
/// [`crate::index::hnsw_index::link_budget`]. ACORN has its own limits, which
/// are the same in all variants.
fn link_budget(variant: Variant, algorithm: SearchAlgorithm) -> LinkBudget {
    match (variant, algorithm) {
        (Variant::InRam, SearchAlgorithm::Hnsw) => LinkBudget::VisitedAndMatches,
        (Variant::Batched { .. } | Variant::Streaming { .. }, SearchAlgorithm::Hnsw)
        | (
            Variant::InRam | Variant::Batched { .. } | Variant::Streaming { .. },
            SearchAlgorithm::Acorn,
        ) => LinkBudget::UnvisitedMatches,
    }
}

/// Graphs to search: the regular one, and one where most nodes have more
/// than `m0` links (merged extra links, as payload index blocks add), so the
/// per-node limits bind and ACORN takes its tail-bridge path.
#[derive(Clone, Copy, Debug)]
enum GraphKind {
    Regular,
    ExtraLinks,
}

impl GraphKind {
    /// Whether nodes have more links than the per-node limit.
    fn exceeds_link_limit(self) -> bool {
        match self {
            GraphKind::Regular => false,
            GraphKind::ExtraLinks => true,
        }
    }
}

#[test]
fn test_search_coherence_regular() {
    check_coherence(GraphKind::Regular);
}

#[test]
fn test_search_coherence_extra_links() {
    check_coherence(GraphKind::ExtraLinks);
}

/// The graph, in RAM and as files.
struct Fixture {
    vector_holder: TestRawScorerProducer,
    in_ram: GraphLayers,
    dir: TempDir,
}

fn build_fixture(kind: GraphKind, rng: &mut StdRng) -> Fixture {
    let dir = Builder::new().prefix("graph_dir").tempdir().unwrap();
    let (vector_holder, mut builder) =
        create_graph_layer_builder_fixture(NUM_POINTS, M, DIM, false, true, DISTANCE, rng);
    match kind {
        GraphKind::Regular => {}
        GraphKind::ExtraLinks => {
            // Like payload index blocks: a sub-graph per block, appended to
            // the links of its points. Every point is in two blocks.
            for modulus in [2, 3] {
                for block in 0..modulus {
                    let mut extra =
                        GraphLayersBuilder::new(NUM_POINTS, HnswM::new2(M), 16, 10, false);
                    for idx in (0..NUM_POINTS as PointOffsetType).filter(|i| i % modulus == block) {
                        extra.set_levels(idx, 0);
                        extra.link_new_point(idx, vector_holder.internal_scorer(idx));
                    }
                    builder.merge_from_other(extra);
                }
            }
        }
    }
    let graph_links_vectors = vector_holder.graph_links_vectors();
    let in_ram = builder
        .into_graph_layers(
            dir.path(),
            GraphLinksFormat::CompressedWithVectors
                .with_param_for_tests(graph_links_vectors.as_ref()),
            true,
        )
        .unwrap();
    match kind {
        GraphKind::Regular => {}
        GraphKind::ExtraLinks => {
            let over_m0 = (0..NUM_POINTS as PointOffsetType)
                .filter(|&idx| in_ram.links.links(idx, 0).count() > 2 * M)
                .count();
            assert!(
                over_m0 * 2 > NUM_POINTS,
                "expected most nodes to exceed m0 links, got {over_m0}",
            );
        }
    }
    Fixture {
        vector_holder,
        in_ram,
        dir,
    }
}

/// Totals of a variant over all queries of one (algorithm, filter, entry).
#[derive(Clone, Copy, Debug, Default)]
struct Stats {
    /// Results that are in the exact top.
    found: usize,
    /// Base vectors scored: points expanded on level 0.
    base_scored: usize,
    /// Link vectors scored: neighbors considered.
    links_scored: usize,
    /// Points expanded by only one of this variant and its peer, beyond
    /// intended differences.
    path_diff: usize,
    /// Queries whose results differ from the peer's.
    results_diff: usize,
}

fn check_coherence(kind: GraphKind) {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let fixture = build_fixture(kind, &mut rng);
    let path = fixture.dir.path();
    let batched = GraphLayersBatched::open(&MmapFs, path, GraphLinksResidency::Cold).unwrap();
    let cold = ColdFs::new(path);
    let cold_graph = GraphLayersBatched::open(&cold.fs, path, GraphLinksResidency::Cold).unwrap();
    let graphs = Graphs {
        in_ram: &fixture.in_ram,
        batched: &batched,
        streaming: &cold_graph,
    };

    // "Deleted" points stand for points that don't match a filter.
    let filters: [(&str, BitVec); 4] = [
        ("none", BitVec::repeat(false, NUM_POINTS)),
        ("1/3", (0..NUM_POINTS).map(|idx| idx % 3 == 0).collect()),
        ("3/4", (0..NUM_POINTS).map(|idx| idx % 4 != 0).collect()),
        ("7/8", (0..NUM_POINTS).map(|idx| idx % 8 != 0).collect()),
    ];

    let mut failures = Vec::new();
    for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
        for (filter_name, deleted) in &filters {
            for seeds in [false, true] {
                let ctx = format!(
                    "{kind:?}, {algorithm:?}, filter={filter_name}, entry={}",
                    if seeds { "seeds" } else { "point" },
                );
                let mut stats = [Stats::default(); CASES.len()];
                for _ in 0..QUERIES {
                    let query = random_vector(&mut rng, DIM);
                    let query = DISTANCE.preprocess_vector::<VectorElementType>(query);
                    run_query(
                        &fixture,
                        &graphs,
                        algorithm,
                        deleted,
                        seeds,
                        &query,
                        &mut rng,
                        &mut stats,
                        &mut failures,
                    );
                }
                eprintln!("{ctx}");
                for (case, s) in CASES.iter().zip(&stats) {
                    eprintln!(
                        "  {variant:<28} found {:>3}/{}  base {:>5}  links {:>6}  path diff {:>3}",
                        s.found,
                        QUERIES * TOP,
                        s.base_scored,
                        s.links_scored,
                        s.path_diff,
                        variant = format!("{:?}", case.variant),
                    );
                }
                check_stats(&ctx, kind, algorithm, &stats, &mut failures);
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Compare the totals of each variant with its peer's.
fn check_stats(
    ctx: &str,
    kind: GraphKind,
    algorithm: SearchAlgorithm,
    stats: &[Stats],
    failures: &mut Vec<String>,
) {
    let reference = stats[0];
    for (case, s) in CASES.iter().zip(stats) {
        let variant = case.variant;
        if s.found + RECALL_MARGIN < reference.found {
            failures.push(format!(
                "{ctx}, {variant:?}: recall {} < reference {} - {RECALL_MARGIN}",
                s.found, reference.found,
            ));
        }
        let Some((peer_idx, tier)) = case.peer else {
            continue;
        };
        let peer = CASES[peer_idx].variant;
        let p = stats[peer_idx];
        match tier {
            Tier::Exact => {
                let budget_differs = kind.exceeds_link_limit()
                    && link_budget(variant, algorithm) != link_budget(peer, algorithm);
                if budget_differs {
                    let allowed = (p.base_scored as f64 * BUDGET_PATH_TOLERANCE).ceil() as usize;
                    if s.path_diff > allowed {
                        failures.push(format!(
                            "{ctx}, {variant:?}: {} points expanded differ from {peer:?} \
                             (of {}) with another link budget, allowed {allowed}",
                            s.path_diff, p.base_scored,
                        ));
                    }
                } else if s.results_diff > 0 || s.path_diff > 0 {
                    failures.push(format!(
                        "{ctx}, {variant:?}: differs from {peer:?}: results in {} queries, \
                         {} points expanded",
                        s.results_diff, s.path_diff,
                    ));
                }
            }
            Tier::SameSteps => {
                let allowed = (p.base_scored as f64 * PATH_TOLERANCE).ceil() as usize;
                if s.path_diff > allowed {
                    failures.push(format!(
                        "{ctx}, {variant:?}: {} points expanded differ from {peer:?} \
                         (of {}), allowed {allowed}",
                        s.path_diff, p.base_scored,
                    ));
                }
            }
            Tier::Parallel { work } => {
                let mut checks = vec![("base vectors scored", s.base_scored, p.base_scored)];
                if links_scoring(variant, algorithm) == links_scoring(peer, algorithm) {
                    checks.push(("link vectors scored", s.links_scored, p.links_scored));
                }
                for (what, value, peer_value) in checks {
                    let ratio = value as f64 / peer_value.max(1) as f64;
                    if !(work.0..=work.1).contains(&ratio) {
                        failures.push(format!(
                            "{ctx}, {variant:?}: {what} {value} is {ratio:.2}x that of \
                             {peer:?} {peer_value}, allowed {work:?}",
                        ));
                    }
                }
            }
        }
    }
}

/// The graph opened by each implementation.
struct Graphs<'a, B: UniversalRead, S: UniversalRead> {
    in_ram: &'a GraphLayers,
    batched: &'a GraphLayersBatched<B>,
    streaming: &'a GraphLayersBatched<S>,
}

/// What a variant did on one query.
struct Run {
    result: Vec<ScoredPointOffset>,
    /// Points expanded, as hashes of their base vectors.
    expanded: Vec<u64>,
}

/// Run one query on all variants and add up their stats.
#[allow(clippy::too_many_arguments)]
fn run_query<B: UniversalRead, S: UniversalRead>(
    fixture: &Fixture,
    graphs: &Graphs<B, S>,
    algorithm: SearchAlgorithm,
    deleted: &BitVec,
    seeds: bool,
    query: &[VectorElementType],
    rng: &mut StdRng,
    stats: &mut [Stats],
    failures: &mut Vec<String>,
) {
    let stop = &DEFAULT_STOPPED;
    let vector_holder = &fixture.vector_holder;
    let links_scorer = FilteredScorer::new(
        query.to_vec().into(),
        vector_holder.storage(),
        vector_holder.quantized_vectors(),
        None,
        deleted,
    )
    .unwrap();
    let links_scorer_bytes = links_scorer.scorer_bytes().unwrap();
    let base_scorer = vector_holder
        .storage()
        .build_raw_scorer(query.to_vec().into())
        .unwrap();

    // Exact top of the matching points.
    let mut exact = FixedLengthPriorityQueue::new(TOP);
    for idx in (0..NUM_POINTS as PointOffsetType).filter(|&i| !deleted[i as usize]) {
        exact.push(ScoredPointOffset {
            idx,
            score: base_scorer.score_point(idx).unwrap(),
        });
    }
    let exact = exact.into_sorted_vec();

    let entry = if seeds {
        // As `HnswGraph::get_entry_point` makes them from filtered points.
        SearchEntry::Seeds(
            (0..3)
                .map(|_| {
                    loop {
                        let idx = rng.random_range(0..NUM_POINTS as PointOffsetType);
                        if !deleted[idx as usize] {
                            let score = links_scorer.score_point(idx).unwrap();
                            break ScoredPointOffset { idx, score };
                        }
                    }
                })
                .collect(),
        )
    } else {
        SearchEntry::Point(
            fixture
                .in_ram
                .entry_points
                .get_entry_point(|idx| !deleted[idx as usize])
                .unwrap(),
        )
    };

    let mut runs = Vec::with_capacity(CASES.len());
    for (case, stats) in CASES.iter().zip(stats.iter_mut()) {
        let variant = case.variant;
        let base = Recording::new(base_scorer.scorer_bytes().unwrap());
        let links = Recording::new(links_scorer_bytes.scorer_bytes);
        let links_bytes = FilteredBytesScorer {
            scorer_bytes: &links,
            filters: links_scorer_bytes.filters,
        };
        let scorers = GraphWithVectorsScorers {
            links: &links_scorer,
            links_bytes: &links_bytes,
            base: &base,
        };
        let result = match variant {
            Variant::InRam => graphs
                .in_ram
                .search_with_vectors(TOP, EF, algorithm, scorers, &entry, stop),
            Variant::Batched { batch_size } => graphs
                .batched
                .search_with_vectors(TOP, EF, algorithm, scorers, &entry, batch_size, stop),
            Variant::Streaming { window } => streaming::search_with_vectors(
                graphs.streaming,
                TOP,
                EF,
                algorithm,
                scorers,
                &entry,
                window,
                stop,
            ),
        }
        .unwrap();

        if let Some(p) = result.iter().find(|p| deleted[p.idx as usize]) {
            failures.push(format!(
                "{variant:?}, {algorithm:?}: {p:?} doesn't pass the filter"
            ));
        }
        if !result.is_sorted_by(|a, b| a.score >= b.score) {
            failures.push(format!("{variant:?}, {algorithm:?}: results not sorted"));
        }
        let expanded = base.seen.into_inner();
        stats.found += result.iter().filter(|p| exact.contains(p)).count();
        stats.base_scored += expanded.len();
        stats.links_scored += links.seen.into_inner().len();
        runs.push(Run { result, expanded });
    }

    for (i, case) in CASES.iter().enumerate() {
        let Some((peer_idx, _)) = case.peer else {
            continue;
        };
        let (run, peer_run) = (&runs[i], &runs[peer_idx]);
        if run.result != peer_run.result {
            stats[i].results_diff += 1;
        }
        let own: HashSet<_> = run.expanded.iter().collect();
        let peer: HashSet<_> = peer_run.expanded.iter().collect();
        let only_own = own.difference(&peer).count();
        let only_peer = peer.difference(&own).count();
        // Intended: one point expanded more by a variant with terminal read.
        let (own_terminal, peer_terminal) = (
            usize::from(terminal_read(case.variant)),
            usize::from(terminal_read(CASES[peer_idx].variant)),
        );
        let only_own = only_own.saturating_sub(own_terminal.saturating_sub(peer_terminal));
        let only_peer = only_peer.saturating_sub(peer_terminal.saturating_sub(own_terminal));
        stats[i].path_diff += only_own + only_peer;
    }
}

/// Passes scoring through, and records the vectors it scores as hashes of
/// their bytes: all variants read the same graph file, so the same point
/// has the same hash.
struct Recording<'a> {
    inner: &'a dyn QueryScorerBytes,
    seen: RefCell<Vec<u64>>,
}

impl<'a> Recording<'a> {
    fn new(inner: &'a dyn QueryScorerBytes) -> Self {
        Self {
            inner,
            seen: RefCell::new(Vec::new()),
        }
    }
}

impl QueryScorerBytes for Recording<'_> {
    fn score_bytes(&self, bytes: &[u8]) -> ScoreType {
        let mut hasher = DefaultHasher::new();
        bytes.hash(&mut hasher);
        self.seen.borrow_mut().push(hasher.finish());
        self.inner.score_bytes(bytes)
    }
}
