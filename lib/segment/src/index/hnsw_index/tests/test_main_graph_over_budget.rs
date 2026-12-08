use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::PointOffsetType;
use fs_err as fs;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng as _};
use tap::Tap as _;
use tempfile::Builder;

use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use crate::entry::entry_point::SegmentEntry;
use crate::fixtures::index_fixtures::random_vector;
use crate::index::hnsw_index::config::HnswGraphConfig;
use crate::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs};
use crate::index::{PayloadIndex as _, VectorIndexEnum, VectorIndexRead as _};
use crate::json_path::JsonPath;
use crate::payload_json;
use crate::segment::Segment;
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    Condition, Distance, FieldCondition, Filter, HnswConfig, HnswGlobalConfig, Match,
    PayloadSchemaType, SearchParams, SeqNumberType,
};

const DIM: usize = 16;
const POINTS: usize = 2_000;
const PAYLOAD_M: usize = 16;
const TAGS_KEY: &str = "tags";
/// Every point at a multiple of this has no tags, so it is in no payload block: only a main
/// graph links it.
const UNTAGGED_EVERY: usize = 10;
/// Full-scan threshold, below the points of every tag.
const THRESHOLD_POINTS: usize = 64;

/// How the tagged points are tagged.
#[derive(Clone, Copy)]
struct Tags {
    /// Number of different tags.
    count: usize,
    /// Tags of one point, all different.
    per_point: usize,
}

/// About 216 points per tag, and 10.8 times the points of the segment in all the blocks of
/// the field: above its budget of 8 times.
const OVER_BUDGET: Tags = Tags {
    count: 100,
    per_point: 12,
};

/// About 240 points per tag, and 3.6 times the points of the segment in all the blocks.
const WITHIN_BUDGET: Tags = Tags {
    count: 30,
    per_point: 4,
};

fn vectors(rng: &mut StdRng) -> Vec<Vec<f32>> {
    std::iter::repeat_with(|| random_vector(rng, DIM))
        .take(POINTS)
        .collect()
}

/// A segment of `vectors`, in order. Segments of the same vectors have the same points, with
/// the same versions, whatever their tags.
fn make_segment(path: &Path, vectors: &[Vec<f32>], tags: Tags) -> Segment {
    let Tags { count, per_point } = tags;
    let mut rng = StdRng::seed_from_u64(count as u64);
    let mut segment = build_simple_segment(path, DIM, Distance::Dot).unwrap();
    for (row, vector) in vectors.iter().enumerate() {
        let op_num = row as SeqNumberType;
        let id = (row as u64).into();
        segment
            .upsert_point(op_num, id, only_default_vector(vector))
            .unwrap();
        let point_tags: Vec<String> = if row % UNTAGGED_EVERY == 0 {
            Vec::new()
        } else {
            rand::seq::index::sample(&mut rng, count, per_point)
                .iter()
                .map(|tag| format!("t{tag}"))
                .collect()
        };
        let payload = payload_json! {TAGS_KEY: point_tags};
        segment.set_full_payload(op_num, id, &payload).unwrap();
    }
    segment
        .payload_index
        .borrow_mut()
        .set_indexed(&JsonPath::new(TAGS_KEY), PayloadSchemaType::Keyword)
        .unwrap();
    segment
}

/// Build with `m = 0`: no main graph is asked for.
fn build_index<R: Rng + ?Sized>(
    rng: &mut R,
    path: &Path,
    segment: &Segment,
    old_indices: &[Arc<AtomicRefCell<VectorIndexEnum>>],
) -> HNSWIndex {
    let full_scan_threshold_kb = THRESHOLD_POINTS * DIM * size_of::<f32>() / 1024;
    let hnsw_config = HnswConfig {
        m: 0,
        ef_construct: Some(64),
        full_scan_threshold: full_scan_threshold_kb,
        max_indexing_threads: 1,
        payload_m: Some(PAYLOAD_M),
        ..Default::default()
    };
    HNSWIndex::build(
        HnswIndexOpenArgs {
            path,
            id_tracker: segment.id_tracker.clone(),
            vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_storage
                .clone(),
            quantized_vectors: Default::default(),
            payload_index: Arc::clone(&segment.payload_index),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit: &mut ResourcePermit::dummy(1),
            old_indices,
            gpu_device: None,
            rng,
            stopped: &AtomicBool::new(false),
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default().tap_mut(|flags| {
                flags.incremental_hnsw_building = true;
            }),
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )
    .unwrap()
}

/// The config saved with the graph built at `path`.
fn saved_config(path: &Path) -> HnswGraphConfig {
    let json = fs::read(HnswGraphConfig::get_config_path(path)).unwrap();
    serde_json::from_slice(&json).unwrap()
}

/// How many of the points without tags have links.
fn linked_untagged_points(index: &HNSWIndex) -> usize {
    let links = &index.graph().links;
    (0..POINTS)
        .step_by(UNTAGGED_EVERY)
        .filter(|&point| !links.links_empty(point as PointOffsetType, 0))
        .count()
}

fn levels(index: &HNSWIndex) -> Vec<usize> {
    let links = &index.graph().links;
    (0..POINTS)
        .map(|point| links.point_level(point as PointOffsetType))
        .collect()
}

/// Share of the exact results that the graph finds, over 30 queries with `filter`.
fn recall(index: &HNSWIndex, rng: &mut StdRng, filter: Option<&Filter>) -> f64 {
    let top = 10;
    let search = |query: &QueryVector, exact| {
        let params = SearchParams {
            hnsw_ef: Some(64),
            exact,
            ..Default::default()
        };
        let mut found = index
            .search(&[query], filter, top, Some(&params), &Default::default())
            .unwrap();
        found.pop().unwrap()
    };
    let (mut hits, mut expected) = (0, 0);
    for _ in 0..30 {
        let query = QueryVector::from(random_vector(rng, DIM));
        let exact = search(&query, true);
        let found = search(&query, false);
        expected += exact.len();
        hits += exact
            .iter()
            .filter(|point| found.iter().any(|other| other.idx == point.idx))
            .count();
    }
    hits as f64 / expected as f64
}

fn tag_filter(tag: usize) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        JsonPath::new(TAGS_KEY),
        Match::from(format!("t{tag}")),
    )))
}

/// A field whose blocks hold more points than its budget: the build was asked for no main
/// graph, and builds one, with the `m` of the payload links. Points in no block are linked,
/// and filters are searched well, also those whose blocks were left out.
#[test]
fn test_field_over_budget_gets_a_main_graph() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("over_budget").tempdir().unwrap();

    let vectors = vectors(&mut rng);
    let segment = make_segment(&dir.path().join("segment"), &vectors, OVER_BUDGET);
    let hnsw_path = dir.path().join("hnsw");
    let index = build_index(&mut rng, &hnsw_path, &segment, &[]);

    let config = saved_config(&hnsw_path);
    assert_eq!(
        (config.m, config.m0, config.payload_m),
        (PAYLOAD_M, 2 * PAYLOAD_M, Some(PAYLOAD_M)),
    );
    assert_eq!(linked_untagged_points(&index), POINTS / UNTAGGED_EVERY);

    let unfiltered = recall(&index, &mut rng, None);
    assert!(unfiltered >= 0.9, "unfiltered recall {unfiltered:.3}");
    for tag in [0, OVER_BUDGET.count / 2, OVER_BUDGET.count - 1] {
        let filtered = recall(&index, &mut rng, Some(&tag_filter(tag)));
        assert!(filtered >= 0.9, "recall {filtered:.3} with tag {tag}");
    }
}

/// A field within its budget: the build stays without a main graph, as asked. Points in no
/// block have no links.
#[test]
fn test_field_within_budget_gets_no_main_graph() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("within_budget").tempdir().unwrap();

    let vectors = vectors(&mut rng);
    let segment = make_segment(&dir.path().join("segment"), &vectors, WITHIN_BUDGET);
    let hnsw_path = dir.path().join("hnsw");
    let index = build_index(&mut rng, &hnsw_path, &segment, &[]);

    let config = saved_config(&hnsw_path);
    assert_eq!(
        (config.m, config.m0, config.payload_m),
        (0, 0, Some(PAYLOAD_M)),
    );
    assert_eq!(linked_untagged_points(&index), 0);

    let filtered = recall(&index, &mut rng, Some(&tag_filter(0)));
    assert!(filtered >= 0.9, "recall {filtered:.3}");
}

/// The next build of a segment over budget decides the same, so it heals the graph with the
/// main graph it was not asked for: the points keep their levels. A build from scratch draws
/// new ones.
#[test]
fn test_graph_with_added_main_graph_is_healed() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("over_budget_heal").tempdir().unwrap();

    let vectors = vectors(&mut rng);
    let segment = make_segment(&dir.path().join("segment"), &vectors, OVER_BUDGET);
    let old = build_index(&mut rng, &dir.path().join("hnsw_old"), &segment, &[]);
    let old_levels = levels(&old);

    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(old)))];
    let healed_path = dir.path().join("hnsw_healed");
    let healed = build_index(&mut rng, &healed_path, &segment, &old_indices);
    assert_eq!(saved_config(&healed_path).m, PAYLOAD_M);
    assert_eq!(levels(&healed), old_levels);
    assert_eq!(linked_untagged_points(&healed), POINTS / UNTAGGED_EVERY);

    let fresh = build_index(&mut rng, &dir.path().join("hnsw_fresh"), &segment, &[]);
    assert_ne!(levels(&fresh), old_levels);
}

/// An old graph built on the other side of the budget is not reused: one has a main graph,
/// and the other must not.
#[test]
fn test_old_graph_is_not_reused_across_the_budget() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let dir = Builder::new().prefix("across_budget").tempdir().unwrap();

    let vectors = vectors(&mut rng);
    let over = make_segment(&dir.path().join("segment_over"), &vectors, OVER_BUDGET);
    let within = make_segment(&dir.path().join("segment_within"), &vectors, WITHIN_BUDGET);

    // Within the budget, then over it: the main graph is built from scratch
    let old = build_index(&mut rng, &dir.path().join("hnsw_within"), &within, &[]);
    let old_levels = levels(&old);
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(old)))];
    let path = dir.path().join("hnsw_within_then_over");
    let index = build_index(&mut rng, &path, &over, &old_indices);
    assert_eq!(saved_config(&path).m, PAYLOAD_M);
    assert_eq!(linked_untagged_points(&index), POINTS / UNTAGGED_EVERY);
    assert_ne!(levels(&index), old_levels);

    // Over the budget, then within it: no link of the old main graph is kept
    let old = build_index(&mut rng, &dir.path().join("hnsw_over"), &over, &[]);
    let old_levels = levels(&old);
    let old_indices = [Arc::new(AtomicRefCell::new(VectorIndexEnum::Hnsw(old)))];
    let path = dir.path().join("hnsw_over_then_within");
    let index = build_index(&mut rng, &path, &within, &old_indices);
    assert_eq!(saved_config(&path).m, 0);
    assert_eq!(linked_untagged_points(&index), 0);
    assert_ne!(levels(&index), old_levels);
}
