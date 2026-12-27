//! A geo index without the lists of the points of its blocks, as of an older version.

use super::*;
use crate::index::{PayloadIndex as _, PayloadIndexRead as _};
use crate::segment_constructor::load_segment;

#[test]
fn a_geo_index_without_lists_is_asked_point_by_point() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(80);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 5, &centers);
    let dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let segment = with_ladder_enabled(|| build(&vectors, dir.path()));

    let filter = west_of(0.6);
    // Whether one that checks points one at a time reads the points of the filter before
    let is_listed = |segment: &Segment| {
        segment.payload_index.borrow().with_view(|view| {
            let context = view.filter_context_for_serial_checks(&filter).unwrap();
            !context.reads_cold_index()
        })
    };
    let recall = |segment: &Segment| {
        let exact = SearchParams {
            exact: true,
            ..Default::default()
        };
        let mut hits = 0;
        for query in &queries {
            let nearest = search(segment, query, Some(&filter), Some(&exact));
            let found = search(segment, query, Some(&filter), None);
            assert_eq!(found.len(), TOP);
            hits += found.iter().filter(|id| nearest.contains(id)).count();
        }
        hits as f64 / (queries.len() * TOP) as f64
    };
    assert!(is_listed(&segment));
    let with_lists = recall(&segment);

    let files = segment.payload_index.borrow().files();
    let is_list = |file: &&std::path::PathBuf| {
        let name = file.file_name().unwrap().to_string_lossy();
        name.starts_with("points_map_block_points")
    };
    let lists: Vec<_> = files.iter().filter(is_list).cloned().collect();
    assert_eq!(lists.len(), 2, "{files:?}");
    let (path, uuid) = (segment.data_path(), segment.uuid);
    drop(segment);
    for list in lists {
        fs_err::remove_file(list).unwrap();
    }
    let segment = load_segment(&path, uuid, None, &AtomicBool::new(false), false).unwrap();
    assert!(!is_listed(&segment));
    let without_lists = recall(&segment);
    println!("recall {with_lists} with lists, {without_lists} without");
    assert!(with_lists >= 0.8 && without_lists >= 0.8);
}
