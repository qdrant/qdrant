use std::collections::HashSet;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::bitvec::BitVec;
use common::budget::ResourcePermit;
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::{PointOffsetType, TelemetryDetail};
use rand::SeedableRng;
use rand::rngs::StdRng;
use tempfile::Builder;

use crate::data_types::query_context::QueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use crate::entry::entry_point::{NonAppendableSegmentEntry, SegmentEntry};
use crate::fixtures::index_fixtures::random_vector;
use crate::id_tracker::IdTrackerRead;
use crate::index::VectorIndexRead;
use crate::index::hnsw_index::get_num_indexing_threads;
use crate::index::hnsw_index::hnsw::{HNSWIndex, HnswIndexOpenArgs};
use crate::segment::Segment;
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{Distance, HnswConfig, HnswGlobalConfig, SearchParams, SeqNumberType};
use crate::vector_storage::VectorStorageRead;

#[allow(deprecated)] // HnswConfig::on_disk is still used in this fixture.
fn build_indexed_segment(
    dim: usize,
    num_vectors: usize,
    full_scan_threshold_kb: usize,
) -> (
    tempfile::TempDir,
    tempfile::TempDir,
    Segment,
    HNSWIndex,
    Vec<Vec<f32>>,
) {
    let stopped = AtomicBool::new(false);
    let mut rng = StdRng::seed_from_u64(42);
    let seg_dir = Builder::new()
        .prefix("segment_plain_fallback")
        .tempdir()
        .unwrap();
    let hnsw_dir = Builder::new()
        .prefix("hnsw_plain_fallback")
        .tempdir()
        .unwrap();

    let mut segment = build_simple_segment(seg_dir.path(), dim, Distance::Cosine).unwrap();
    let mut vectors = Vec::with_capacity(num_vectors);
    for n in 0..num_vectors {
        let vector = random_vector(&mut rng, dim);
        segment
            .upsert_point(
                n as SeqNumberType,
                (n as u64).into(),
                only_default_vector(&vector),
            )
            .unwrap();
        vectors.push(vector);
    }

    let hnsw_config = HnswConfig {
        memory: None,
        m: 16,
        ef_construct: Some(128),
        full_scan_threshold: full_scan_threshold_kb,
        max_indexing_threads: 1,
        on_disk: Some(false),
        payload_m: None,
        inline_storage: None,
        indexing_algorithm: None,
        indexing_effort: None,
    };

    let mut permit =
        ResourcePermit::dummy(get_num_indexing_threads(hnsw_config.max_indexing_threads) as u32);
    let hnsw_index = HNSWIndex::build(
        HnswIndexOpenArgs {
            path: hnsw_dir.path(),
            id_tracker: segment.id_tracker.clone(),
            vector_storage: segment.vector_data[DEFAULT_VECTOR_NAME]
                .vector_storage
                .clone(),
            quantized_vectors: Default::default(),
            payload_index: segment.payload_index.clone(),
            hnsw_config,
        },
        VectorIndexBuildArgs {
            permit: &mut permit,
            old_indices: &[],
            gpu_device: None,
            rng: &mut rng,
            stopped: &stopped,
            hnsw_global_config: &HnswGlobalConfig::default(),
            feature_flags: FeatureFlags::default(),
            inline_vectors: false,
            progress: ProgressTracker::new_for_test(),
        },
    )
    .unwrap();

    (seg_dir, hnsw_dir, segment, hnsw_index, vectors)
}

#[test]
fn unfiltered_hnsw_falls_back_to_plain_after_point_deletions() {
    let _scope = ambient::test_guard();

    // 32 * 4 = 128 bytes per vector -> full_scan_threshold = 10 KB == 80 vectors.
    let (_seg_dir, _hnsw_dir, mut segment, hnsw_index, vectors) =
        build_indexed_segment(32, 120, 10);
    let query = QueryVector::Nearest(vectors[0].clone().into());
    let approx_params = SearchParams {
        hnsw_ef: Some(512),
        exact: false,
        ..Default::default()
    };
    let exact_params = SearchParams {
        exact: true,
        ..Default::default()
    };

    // Healthy-segment control: 120 live points >= 80 uses HNSW graph.
    let qc = QueryContext::default();
    let sqc = qc.get_segment_query_context();
    let vqc = sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let healthy_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc)
        .unwrap();
    assert!(!healthy_res[0].is_empty() && healthy_res[0].len() <= 120);
    assert!(healthy_res[0].iter().all(|p| p.idx < 120));
    let tel_before = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_before.unfiltered_hnsw.count, 1);
    assert_eq!(tel_before.unfiltered_plain.count, 0);

    // Delete 105 points via id_tracker only (leaving 15 live < 80 threshold).
    for n in 15..120u64 {
        segment.delete_point(200 + n, n.into()).unwrap();
    }
    assert_eq!(segment.id_tracker.borrow().available_point_count(), 15);
    assert_eq!(
        segment.vector_data[DEFAULT_VECTOR_NAME]
            .vector_storage
            .borrow()
            .available_vector_count(),
        120
    );

    let exact_res = hnsw_index
        .search(&[&query], None, 1000, Some(&exact_params), &vqc)
        .unwrap();
    let exact_ids: HashSet<PointOffsetType> = exact_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(exact_ids.len(), 15);

    let approx_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc)
        .unwrap();
    let approx_ids: HashSet<PointOffsetType> = approx_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(approx_ids, exact_ids);

    let tel_after = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_after.unfiltered_exact.count, 1);
    assert_eq!(
        tel_after.unfiltered_plain.count, 1,
        "expected unfiltered search to fall back to plain scan when live points (15) < full_scan_threshold (80)"
    );
    assert_eq!(
        tel_after.unfiltered_hnsw.count, 1,
        "unfiltered_hnsw counter must not increment after falling below full_scan_threshold"
    );
}

#[test]
fn unfiltered_hnsw_falls_back_after_heavy_point_deletions() {
    let _scope = ambient::test_guard();

    // 180 stored vectors, threshold 80, only 6 live points after ID-tracker deletions.
    let (_seg_dir, _hnsw_dir, mut segment, hnsw_index, vectors) =
        build_indexed_segment(32, 180, 10);
    let query = QueryVector::Nearest(vectors[0].clone().into());
    let approx_params = SearchParams {
        hnsw_ef: Some(4096),
        exact: false,
        ..Default::default()
    };
    let exact_params = SearchParams {
        exact: true,
        ..Default::default()
    };

    for n in 6..180u64 {
        segment.delete_point(300 + n, n.into()).unwrap();
    }
    assert_eq!(segment.id_tracker.borrow().available_point_count(), 6);
    assert_eq!(
        segment.vector_data[DEFAULT_VECTOR_NAME]
            .vector_storage
            .borrow()
            .available_vector_count(),
        180
    );

    let qc = QueryContext::default();
    let sqc = qc.get_segment_query_context();
    let vqc = sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);

    let exact_res = hnsw_index
        .search(&[&query], None, 1000, Some(&exact_params), &vqc)
        .unwrap();
    let exact_ids: HashSet<PointOffsetType> = exact_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(exact_ids.len(), 6);

    let approx_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc)
        .unwrap();
    let approx_ids: HashSet<PointOffsetType> = approx_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(
        approx_ids, exact_ids,
        "unfiltered approximate search (ef=4096) missed live points after 96.7% id_tracker deletions"
    );

    let tel = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel.unfiltered_exact.count, 1);
    assert_eq!(
        tel.unfiltered_plain.count, 1,
        "expected unfiltered search with 6 live points (< 80) to fall back to plain scan"
    );
    assert_eq!(tel.unfiltered_hnsw.count, 0);
}

#[test]
fn unfiltered_hnsw_falls_back_to_plain_with_proxy_deleted_mask() {
    let _scope = ambient::test_guard();

    // 120 live points in segment, threshold = 80 vectors.
    let (_seg_dir, _hnsw_dir, _segment, hnsw_index, vectors) = build_indexed_segment(32, 120, 10);
    let query = QueryVector::Nearest(vectors[0].clone().into());
    let approx_params = SearchParams {
        hnsw_ef: Some(512),
        exact: false,
        ..Default::default()
    };
    let exact_params = SearchParams {
        exact: true,
        ..Default::default()
    };

    // Healthy proxy deletion mask: 5 deleted, 115 visible (>= 80) stays on HNSW.
    let mut healthy_proxy_deleted = BitVec::repeat(false, 120);
    for idx in 115..120 {
        healthy_proxy_deleted.set(idx, true);
    }
    let qc = QueryContext::default();
    let healthy_sqc = qc
        .get_segment_query_context()
        .with_deleted_points(&healthy_proxy_deleted);
    let healthy_vqc = healthy_sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let healthy_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &healthy_vqc)
        .unwrap();
    assert!(!healthy_res[0].is_empty() && healthy_res[0].len() <= 115);
    assert!(healthy_res[0].iter().all(|p| p.idx < 115));
    let tel_healthy = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_healthy.unfiltered_hnsw.count, 1);
    assert_eq!(tel_healthy.unfiltered_plain.count, 0);

    // Heavy proxy deletion mask: 105 deleted, 15 visible (< 80) triggers plain scan.
    let mut proxy_deleted = BitVec::repeat(false, 120);
    for idx in 15..120 {
        proxy_deleted.set(idx, true);
    }
    let sqc = qc
        .get_segment_query_context()
        .with_deleted_points(&proxy_deleted);
    let vqc = sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);

    let exact_res = hnsw_index
        .search(&[&query], None, 1000, Some(&exact_params), &vqc)
        .unwrap();
    let exact_ids: HashSet<PointOffsetType> = exact_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(exact_ids.len(), 15);

    let approx_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc)
        .unwrap();
    let approx_ids: HashSet<PointOffsetType> = approx_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(approx_ids, exact_ids);

    let tel_heavy = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(
        tel_heavy.unfiltered_plain.count, 1,
        "expected proxy deletion mask leaving 15 visible points (< 80) to trigger plain scan"
    );
    assert_eq!(tel_heavy.unfiltered_hnsw.count, 1);

    // Short proxy deletion mask: len=50 (< total_points=120), all false.
    // `NotDeletedChecker` treats offsets 50..120 as deleted, so only 50 points are visible (< 80).
    let short_proxy_deleted = BitVec::repeat(false, 50);
    let short_sqc = qc
        .get_segment_query_context()
        .with_deleted_points(&short_proxy_deleted);
    let short_vqc = short_sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);

    let short_exact_res = hnsw_index
        .search(&[&query], None, 1000, Some(&exact_params), &short_vqc)
        .unwrap();
    let short_exact_ids: HashSet<PointOffsetType> =
        short_exact_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(short_exact_ids.len(), 50);

    let short_approx_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &short_vqc)
        .unwrap();
    let short_approx_ids: HashSet<PointOffsetType> =
        short_approx_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(short_approx_ids, short_exact_ids);

    let tel_short = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(
        tel_short.unfiltered_plain.count, 2,
        "expected short proxy deletion mask (50 visible < 80) to trigger plain scan"
    );
    assert_eq!(tel_short.unfiltered_hnsw.count, 1);
}

#[test]
fn unfiltered_hnsw_threshold_zero_keeps_graph_search() {
    let _scope = ambient::test_guard();

    let (_seg_dir, _hnsw_dir, mut segment, hnsw_index, vectors) = build_indexed_segment(32, 120, 0);
    let query = QueryVector::Nearest(vectors[0].clone().into());
    let approx_params = SearchParams {
        hnsw_ef: Some(512),
        exact: false,
        ..Default::default()
    };

    for n in 15..120u64 {
        segment.delete_point(200 + n, n.into()).unwrap();
    }

    let qc = QueryContext::default();
    let sqc = qc.get_segment_query_context();
    let vqc = sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let _ = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc)
        .unwrap();

    let tel = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel.unfiltered_plain.count, 0);
    assert_eq!(tel.unfiltered_hnsw.count, 1);

    // Also verify threshold == 0 keeps graph search when a heavy proxy deletion mask is present.
    let mut proxy_deleted = BitVec::repeat(false, 120);
    for idx in 15..120 {
        proxy_deleted.set(idx, true);
    }
    let proxy_sqc = qc
        .get_segment_query_context()
        .with_deleted_points(&proxy_deleted);
    let proxy_vqc = proxy_sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let _ = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &proxy_vqc)
        .unwrap();

    let tel_proxy = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_proxy.unfiltered_plain.count, 0);
    assert_eq!(tel_proxy.unfiltered_hnsw.count, 2);
}

#[test]
fn unfiltered_hnsw_proxy_mask_union_boundaries_and_padding() {
    let _scope = ambient::test_guard();

    // 120 points, threshold = 80 vectors.
    let (_seg_dir, _hnsw_dir, mut segment, hnsw_index, vectors) =
        build_indexed_segment(32, 120, 10);
    let query = QueryVector::Nearest(vectors[0].clone().into());
    let approx_params = SearchParams {
        hnsw_ef: Some(512),
        exact: false,
        ..Default::default()
    };
    let exact_params = SearchParams {
        exact: true,
        ..Default::default()
    };
    let qc = QueryContext::default();

    // Exact boundary: 80 visible points (== threshold) stays on HNSW.
    let mut boundary_live = BitVec::repeat(false, 120);
    for idx in 80..120 {
        boundary_live.set(idx, true);
    }
    let sqc_eq = qc
        .get_segment_query_context()
        .with_deleted_points(&boundary_live);
    let vqc_eq = sqc_eq.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let res_eq = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc_eq)
        .unwrap();
    assert!(!res_eq[0].is_empty() && res_eq[0].len() <= 80);
    assert!(res_eq[0].iter().all(|p| p.idx < 80));
    let tel_eq = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_eq.unfiltered_hnsw.count, 1);
    assert_eq!(tel_eq.unfiltered_plain.count, 0);

    // One below boundary: 79 visible points (< threshold) falls back to plain scan.
    let mut boundary_below = boundary_live;
    boundary_below.set(79, true);
    let sqc_lt = qc
        .get_segment_query_context()
        .with_deleted_points(&boundary_below);
    let vqc_lt = sqc_lt.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let res_lt = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc_lt)
        .unwrap();
    assert_eq!(res_lt[0].len(), 79);
    assert!(res_lt[0].iter().all(|p| p.idx < 79));
    let tel_lt = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_lt.unfiltered_hnsw.count, 1);
    assert_eq!(tel_lt.unfiltered_plain.count, 1);

    // Long proxy mask with trailing `false` padding past total_points (256 > 120).
    // Only 20 of the 120 real points remain visible (< 80).
    let mut long_proxy = BitVec::repeat(false, 256);
    for idx in 20..120 {
        long_proxy.set(idx, true);
    }
    let sqc_long = qc
        .get_segment_query_context()
        .with_deleted_points(&long_proxy);
    let vqc_long = sqc_long.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let res_long = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc_long)
        .unwrap();
    assert_eq!(res_long[0].len(), 20);
    assert!(res_long[0].iter().all(|p| p.idx < 20));
    let tel_long = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_long.unfiltered_hnsw.count, 1);
    assert_eq!(tel_long.unfiltered_plain.count, 2);

    // A real proxy mask includes wrapped-segment deletions and pending proxy deletions.
    // The tracker deletes 0..30 (90 remain), the proxy additionally deletes 30..60
    // and the combined mask leaves 60 points (< 80).
    for n in 0..30u64 {
        segment.delete_point(200 + n, n.into()).unwrap();
    }
    assert_eq!(segment.id_tracker.borrow().available_point_count(), 90);
    let mut union_proxy = BitVec::repeat(false, 120);
    for idx in 0..60 {
        union_proxy.set(idx, true);
    }
    let sqc_union = qc
        .get_segment_query_context()
        .with_deleted_points(&union_proxy);
    let vqc_union = sqc_union.get_vector_context(DEFAULT_VECTOR_NAME, None);

    let exact_res = hnsw_index
        .search(&[&query], None, 1000, Some(&exact_params), &vqc_union)
        .unwrap();
    let exact_ids: HashSet<PointOffsetType> = exact_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(exact_ids.len(), 60);

    let approx_res = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc_union)
        .unwrap();
    let approx_ids: HashSet<PointOffsetType> = approx_res[0].iter().map(|p| p.idx).collect();
    assert_eq!(approx_ids, exact_ids);

    let tel_union = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel_union.unfiltered_exact.count, 1);
    assert_eq!(tel_union.unfiltered_hnsw.count, 1);
    assert_eq!(
        tel_union.unfiltered_plain.count, 3,
        "expected wrapped point + proxy deletion union (60 visible < 80) to trigger plain scan"
    );
}

#[test]
fn unfiltered_hnsw_proxy_combines_point_and_vector_deletions() {
    let _scope = ambient::test_guard();
    let (_seg_dir, _hnsw_dir, mut segment, hnsw_index, vectors) =
        build_indexed_segment(32, 120, 10);
    let query = QueryVector::Nearest(vectors[45].clone().into());
    let approx_params = SearchParams {
        hnsw_ef: Some(512),
        exact: false,
        ..Default::default()
    };
    let exact_params = SearchParams {
        exact: true,
        ..Default::default()
    };

    // The wrapped tracker and vector storage each report 105 available.
    // The proxy mask includes wrapped point deletions and leaves 90 visible.
    // Applying vector deletions as well leaves 75, below threshold 80.
    for n in 0..15u64 {
        segment
            .delete_vector(200 + n, n.into(), DEFAULT_VECTOR_NAME)
            .unwrap();
    }
    for n in 15..30u64 {
        segment.delete_point(300 + n, n.into()).unwrap();
    }
    assert_eq!(segment.id_tracker.borrow().available_point_count(), 105);
    assert_eq!(
        segment.vector_data[DEFAULT_VECTOR_NAME]
            .vector_storage
            .borrow()
            .available_vector_count(),
        105
    );
    let mut proxy_deleted = BitVec::repeat(false, 120);
    for idx in 15..45 {
        proxy_deleted.set(idx, true);
    }
    let qc = QueryContext::default();
    let sqc = qc
        .get_segment_query_context()
        .with_deleted_points(&proxy_deleted);
    let vqc = sqc.get_vector_context(DEFAULT_VECTOR_NAME, None);
    let exact = hnsw_index
        .search(&[&query], None, 1000, Some(&exact_params), &vqc)
        .unwrap();
    let exact_ids: HashSet<PointOffsetType> = exact[0].iter().map(|p| p.idx).collect();
    assert_eq!(exact_ids, (45..120).collect());

    let approx = hnsw_index
        .search(&[&query], None, 1000, Some(&approx_params), &vqc)
        .unwrap();
    let approx_ids: HashSet<PointOffsetType> = approx[0].iter().map(|p| p.idx).collect();
    let tel = hnsw_index.get_telemetry_data(TelemetryDetail::default());
    assert_eq!(tel.unfiltered_exact.count, 1);
    assert_eq!(tel.unfiltered_plain.count, 1);
    assert_eq!(tel.unfiltered_hnsw.count, 0);
    assert_eq!(approx_ids, exact_ids);
}
