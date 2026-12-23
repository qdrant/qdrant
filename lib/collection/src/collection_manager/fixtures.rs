use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use common::ambient;
use common::types::DeferredBehavior;
use rand::RngExt;
use rand::rngs::ThreadRng;
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_vector};
use segment::entry::entry_point::SegmentEntry;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::build_segment;
use segment::segment_constructor::simple_segment_constructor::{
    VECTOR1_NAME, VECTOR2_NAME, build_segment_with_two_named_vecs, build_simple_segment,
};
use segment::types::{Distance, HnswGlobalConfig, Payload, PointIdType, SeqNumberType};
use shard::operations::optimization::OptimizerThresholds;
use shard::optimizers::config::SegmentOptimizerConfig;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::update::upsert_points;

use crate::collection_manager::holders::segment_holder::{LockedSegment, SegmentHolder};
use crate::collection_manager::optimizers::indexing_optimizer::IndexingOptimizer;
use crate::collection_manager::optimizers::merge_optimizer::MergeOptimizer;
use crate::config::CollectionParams;
use crate::operations::point_ops::PointStructPersisted;
use crate::operations::types::VectorsConfig;
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::optimizers_builder::build_segment_optimizer_config;

pub const TEST_TIMEOUT: Duration = Duration::from_secs(10);

pub fn empty_segment(path: &Path) -> Segment {
    build_simple_segment(path, 4, Distance::Dot).unwrap()
}

/// A generator for random point IDs
#[derive(Default)]
pub(crate) struct PointIdGenerator {
    thread_rng: ThreadRng,
    used: HashSet<u64>,
}

impl PointIdGenerator {
    #[inline]
    pub fn random(&mut self) -> PointIdType {
        self.thread_rng.random_range(1..u64::MAX).into()
    }

    #[inline]
    pub fn unique(&mut self) -> PointIdType {
        for _ in 0..100_000 {
            let id = self.random();
            if let PointIdType::NumId(num) = id
                && self.used.insert(num)
            {
                return id;
            }
        }
        panic!("failed to generate unique point ID after 100000 attempts");
    }
}

pub fn random_multi_vec_segment(
    path: &Path,
    opnum: SeqNumberType,
    num_vectors: u64,
    dim1: usize,
    dim2: usize,
) -> Segment {
    let mut id_gen = PointIdGenerator::default();
    let mut segment = build_segment_with_two_named_vecs(path, dim1, dim2, Distance::Dot).unwrap();
    let mut rnd = rand::rng();
    let payload_key = "number";
    let keyword_key = "keyword";
    let _scope = ambient::test_guard();
    for _ in 0..num_vectors {
        let random_vector1: Vec<_> = (0..dim1).map(|_| rnd.random_range(0.0..1.0)).collect();
        let random_vector2: Vec<_> = (0..dim2).map(|_| rnd.random_range(0.0..1.0)).collect();
        let mut vectors = NamedVectors::default();
        vectors.insert(VECTOR1_NAME.to_owned(), random_vector1.into());
        vectors.insert(VECTOR2_NAME.to_owned(), random_vector2.into());

        let point_id: PointIdType = id_gen.unique();
        let payload_value = rnd.random_range(1..1_000);
        let random_keyword = format!("keyword_{}", rnd.random_range(1..10));
        let payload: Payload =
            payload_json! {payload_key: vec![payload_value], keyword_key: random_keyword};
        segment.upsert_point(opnum, point_id, vectors).unwrap();
        segment
            .set_payload(opnum, point_id, &payload, &None)
            .unwrap();
    }
    segment
}

pub fn random_segment(path: &Path, opnum: SeqNumberType, num_vectors: u64, dim: usize) -> Segment {
    let segment = build_simple_segment(path, dim, Distance::Dot).unwrap();
    fill_random(segment, opnum, num_vectors, dim)
}

/// Like [`random_segment`], but with `vector_config` parameter.
pub fn random_segment_with_config(
    path: &Path,
    opnum: SeqNumberType,
    num_vectors: u64,
    config: &SegmentOptimizerConfig,
) -> Segment {
    let config = config.plain_segment_config();
    let dim = config.vector_data[DEFAULT_VECTOR_NAME].size;
    let segment = build_segment(path, &config, None, true).unwrap().0;
    fill_random(segment, opnum, num_vectors, dim)
}

fn fill_random(
    mut segment: Segment,
    opnum: SeqNumberType,
    num_vectors: u64,
    dim: usize,
) -> Segment {
    let mut id_gen = PointIdGenerator::default();
    let mut rnd = rand::rng();
    let payload_key = "number";
    let _scope = ambient::test_guard();
    for _ in 0..num_vectors {
        let random_vector: Vec<_> = (0..dim).map(|_| rnd.random_range(0.0..1.0)).collect();
        let point_id: PointIdType = id_gen.unique();
        let payload_value = rnd.random_range(1..1_000);
        let payload: Payload = payload_json! {payload_key: vec![payload_value]};
        segment
            .upsert_point(opnum, point_id, only_default_vector(&random_vector))
            .unwrap();
        segment
            .set_payload(opnum, point_id, &payload, &None)
            .unwrap();
    }
    segment
}

pub fn build_segment_1(path: &Path) -> Segment {
    let mut segment1 = empty_segment(path);

    let vec1 = vec![1.0, 0.0, 1.0, 1.0];
    let vec2 = vec![1.0, 0.0, 1.0, 0.0];
    let vec3 = vec![1.0, 1.0, 1.0, 1.0];
    let vec4 = vec![1.0, 1.0, 0.0, 1.0];
    let vec5 = vec![1.0, 0.0, 0.0, 0.0];

    let _scope = ambient::test_guard();

    segment1
        .upsert_point(1, 1.into(), only_default_vector(&vec1))
        .unwrap();
    segment1
        .upsert_point(2, 2.into(), only_default_vector(&vec2))
        .unwrap();
    segment1
        .upsert_point(3, 3.into(), only_default_vector(&vec3))
        .unwrap();
    segment1
        .upsert_point(4, 4.into(), only_default_vector(&vec4))
        .unwrap();
    segment1
        .upsert_point(5, 5.into(), only_default_vector(&vec5))
        .unwrap();

    let payload_key = "color";

    let payload_option1 = payload_json! {payload_key: vec!["red".to_owned()]};
    let payload_option2 = payload_json! {payload_key: vec!["red".to_owned(), "blue".to_owned()]};
    let payload_option3 = payload_json! {payload_key: vec!["blue".to_owned()]};

    segment1
        .set_payload(6, 1.into(), &payload_option1, &None)
        .unwrap();
    segment1
        .set_payload(6, 2.into(), &payload_option1, &None)
        .unwrap();
    segment1
        .set_payload(6, 3.into(), &payload_option3, &None)
        .unwrap();
    segment1
        .set_payload(6, 4.into(), &payload_option2, &None)
        .unwrap();
    segment1
        .set_payload(6, 5.into(), &payload_option2, &None)
        .unwrap();

    segment1
}

pub fn build_segment_2(path: &Path) -> Segment {
    let mut segment2 = empty_segment(path);

    let vec4 = vec![1.0, 1.0, 0.0, 1.0];
    let vec5 = vec![1.0, 0.0, 0.0, 0.0];

    let vec11 = vec![1.0, 1.0, 1.0, 1.0];
    let vec12 = vec![1.0, 1.0, 1.0, 0.0];
    let vec13 = vec![1.0, 0.0, 1.0, 1.0];
    let vec14 = vec![1.0, 0.0, 0.0, 1.0];
    let vec15 = vec![1.0, 1.0, 0.0, 0.0];

    let _scope = ambient::test_guard();

    segment2
        .upsert_point(7, 4.into(), only_default_vector(&vec4))
        .unwrap();
    segment2
        .upsert_point(8, 5.into(), only_default_vector(&vec5))
        .unwrap();

    segment2
        .upsert_point(11, 11.into(), only_default_vector(&vec11))
        .unwrap();
    segment2
        .upsert_point(12, 12.into(), only_default_vector(&vec12))
        .unwrap();
    segment2
        .upsert_point(13, 13.into(), only_default_vector(&vec13))
        .unwrap();
    segment2
        .upsert_point(14, 14.into(), only_default_vector(&vec14))
        .unwrap();
    segment2
        .upsert_point(15, 15.into(), only_default_vector(&vec15))
        .unwrap();

    segment2
}

pub fn build_test_holder(path: &Path) -> LockedSegmentHolder {
    let segment1 = build_segment_1(path);
    let segment2 = build_segment_2(path);

    let mut holder = SegmentHolder::default();

    let _sid1 = holder.add_new(segment1);
    let _sid2 = holder.add_new(segment2);

    LockedSegmentHolder::new(holder)
}

pub(crate) fn get_merge_optimizer(
    segment_path: &Path,
    collection_temp_dir: &Path,
    dim: usize,
    optimizer_thresholds: Option<OptimizerThresholds>,
) -> MergeOptimizer {
    let collection_params = CollectionParams {
        vectors: VectorsConfig::Single(VectorParamsBuilder::new(dim as u64, Distance::Dot).build()),
        ..CollectionParams::empty()
    };
    let hnsw_config = Default::default();
    let segment_config =
        build_segment_optimizer_config(&collection_params, &hnsw_config, &Default::default());

    MergeOptimizer::new(
        5,
        optimizer_thresholds.unwrap_or(OptimizerThresholds {
            max_segment_size_kb: 100_000,
            memmap_threshold_kb: 1_000_000,
            indexing_threshold_kb: 1_000_000,
            deferred_internal_id: None,
        }),
        segment_path.to_owned(),
        collection_temp_dir.to_owned(),
        segment_config,
        HnswGlobalConfig::default(),
    )
}

pub(crate) fn get_indexing_optimizer(
    segment_path: &Path,
    collection_temp_dir: &Path,
    dim: usize,
) -> IndexingOptimizer {
    let collection_params = CollectionParams {
        vectors: VectorsConfig::Single(VectorParamsBuilder::new(dim as u64, Distance::Dot).build()),
        ..CollectionParams::empty()
    };
    let hnsw_config = Default::default();
    let segment_config =
        build_segment_optimizer_config(&collection_params, &hnsw_config, &Default::default());

    IndexingOptimizer::new(
        2,
        OptimizerThresholds {
            max_segment_size_kb: 100_000,
            memmap_threshold_kb: 100,
            indexing_threshold_kb: 100,
            deferred_internal_id: None,
        },
        segment_path.to_owned(),
        collection_temp_dir.to_owned(),
        segment_config,
        HnswGlobalConfig::default(),
    )
}

/// Runs `read` while an upsert of `point` moves it out of the non-appendable segment that holds it
/// into an appendable one, and returns the result of `read`.
///
/// The order is the one that hides the point from a read of all segments at once: the appendable
/// segments are read before the move, the segment that held the point after it. The test holds
/// that segment as any earlier read would. The upsert, then `read`, wait for it, in this order;
/// the read of the appendable segments waits for neither.
///
/// `gathers_statistics`: `read` first visits all segments for statistics, and lists the segments
/// again to read them. The upsert then starts between the two.
// The locks held across the awaits are what forces the order
#[allow(clippy::await_holding_lock)]
pub async fn read_while_point_moves<T: Send + 'static>(
    holder: &LockedSegmentHolder,
    point: PointStructPersisted,
    gathers_statistics: bool,
    read: impl Future<Output = T> + Send + 'static,
) -> T {
    let step = || tokio::time::sleep(Duration::from_millis(200));
    let id = point.id;
    let holds = |segment: &LockedSegment| {
        let segment = segment.get();
        let segment = segment.read();
        segment.has_point(id, DeferredBehavior::VisibleOnly)
    };
    let (non_appendable, appendable) = holder.read().split_segments();
    let source = non_appendable.iter().find(|segment| holds(segment));
    let source = source
        .expect("a non-appendable segment holds the point")
        .clone();
    assert!(!appendable.iter().any(holds));

    // The same segments, for the upsert not to need the holder that `read` waits for
    let mut twin = SegmentHolder::default();
    for segment in non_appendable.iter().chain(&appendable) {
        twin.add_new_locked(segment.clone());
    }

    let start_upsert = || {
        let earlier_read = source.get().read();
        let upsert = std::thread::spawn(move || {
            let _scope = ambient::test_guard();
            upsert_points(&twin, 1_000_000, &[point], None).unwrap()
        });
        (earlier_read, upsert)
    };

    let (read, earlier_read, upsert) = if gathers_statistics {
        // Stop the statistics at the appendable segments, then the holder's lock stops the read
        let stops: Vec<_> = appendable.iter().map(|s| s.get().write()).collect();
        let read = tokio::spawn(read);
        step().await;
        let stop = holder.write();
        drop(stops);
        std::thread::sleep(Duration::from_millis(200));
        let (earlier_read, upsert) = start_upsert();
        std::thread::sleep(Duration::from_millis(200));
        drop(stop);
        (read, earlier_read, upsert)
    } else {
        let (earlier_read, upsert) = start_upsert();
        step().await;
        (tokio::spawn(read), earlier_read, upsert)
    };
    step().await;
    drop(earlier_read);
    upsert.join().unwrap();
    let result = read.await.unwrap();

    assert!(
        !holds(&source) && appendable.iter().any(holds),
        "the upsert moved the point"
    );
    result
}
