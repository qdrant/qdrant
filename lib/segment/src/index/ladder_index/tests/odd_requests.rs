//! Segments and requests that a ladder index is easy to get wrong for.

use super::*;
use crate::index::ladder_index::ladder_build_wanted;
use crate::types::VectorStorageDatatype;

/// Points close to a query may all be deleted: the search looks farther then.
#[test]
fn deleted_points_do_not_hide_the_others() {
    /// Enough leaves for a search to read some of them only.
    const MANY: usize = 12_000;
    const FEW_CENTERS: usize = 20;
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(7);
    let centers: Vec<Vec<f32>> = (0..FEW_CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, MANY, &centers);
    let queries = clustered(&mut rng, 5, &centers);
    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let mut segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    let exact = SearchParams {
        exact: true,
        ..Default::default()
    };

    let mut op_num = MANY as u64 + 1;
    let mut hits = 0;
    for query in &queries {
        let score =
            |row: usize| -> f32 { query.iter().zip(&vectors[row]).map(|(a, b)| a * b).sum() };
        let mut nearest: Vec<usize> = (0..MANY).collect();
        nearest.sort_by(|&a, &b| score(b).total_cmp(&score(a)));
        for &row in &nearest[..700] {
            segment.delete_point(op_num, point_id(row)).unwrap();
            op_num += 1;
        }
        let expected = search(&segment, query, None, Some(&exact));
        let found = search(&segment, query, None, None);
        assert_eq!(found.len(), TOP);
        hits += found.iter().filter(|id| expected.contains(id)).count();
    }
    let recall = hits as f64 / (queries.len() * TOP) as f64;
    assert!(recall >= 0.9, "recall {recall}");
}

/// Vectors with squares that do not fit `f32`: the index is built, opened, and searched.
#[test]
fn huge_components_do_not_stop_a_build() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(9);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let usual = clustered(&mut rng, POINTS, &centers);
    let query = &usual[3];
    for (scale, only) in [
        (1e18f32, None),
        (1e30, None),
        (1e18, Some(5)),
        (1e30, Some(5)),
    ] {
        let mut vectors = usual.clone();
        for (row, vector) in vectors.iter_mut().enumerate() {
            if only.is_none_or(|only| only == row) {
                vector.iter_mut().for_each(|x| *x *= scale);
            }
        }
        let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
        let segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
        let found = search(&segment, query, None, None);
        assert_eq!(found.len(), TOP);
        // The squared lengths still fit
        if scale == 1e18 {
            let exact = SearchParams {
                exact: true,
                ..Default::default()
            };
            let nearest = search(&segment, query, None, Some(&exact));
            let hits = found.iter().filter(|id| nearest.contains(id)).count();
            assert!(hits * 10 >= TOP * 8, "{only:?}: {hits} of {TOP}");
        }
    }
}

/// The plain scan answers what the ladder does not, and the segment is indexed all the same.
#[test]
fn indexed_only_searches_get_answers() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(8);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let segments_dir = Builder::new().prefix("ladder_segments").tempdir().unwrap();
    let segment = with_ladder_enabled(|| build(&vectors, segments_dir.path()));
    // Every segment is over this threshold
    let query_context = QueryContext::new(0, ambient::current());
    let nearest = QueryVector::Nearest(VectorInternal::Dense(vectors[0].clone()));
    let recommend = QueryVector::RecommendBestScore(RecoQuery::new(
        vec![VectorInternal::Dense(vectors[0].clone())],
        vec![],
    ));
    for (query, exact) in [(&nearest, false), (&nearest, true), (&recommend, false)] {
        let params = SearchParams {
            exact,
            indexed_only: true,
            ..Default::default()
        };
        let found = segment
            .search_batch(
                DEFAULT_VECTOR_NAME,
                &[query],
                &WithPayload::from(false),
                &false.into(),
                None,
                TOP,
                Some(&params),
                &query_context.get_segment_query_context(),
            )
            .unwrap();
        assert_eq!(found[0].len(), TOP);
        assert_eq!(found[0][0].id, point_id(0));
    }
}

/// A ladder is built for the vectors whose scores are its dot products, and where an index is wanted.
#[test]
fn a_ladder_is_built_where_it_can_answer() {
    let hnsw = |m: usize, payload_m: Option<usize>| {
        Indexes::Hnsw(HnswConfig {
            m,
            payload_m,
            ..Default::default()
        })
    };
    let wanted = |distance, datatype, index| {
        let config = VectorDataConfig {
            size: DIM,
            distance,
            storage_type: VectorStorageType::Mmap,
            index,
            quantization_config: None,
            multivector_config: None,
            datatype,
        };
        with_ladder_enabled(|| ladder_build_wanted(&config, 100_000))
    };
    let bytes = Some(VectorStorageDatatype::Uint8);
    let half = Some(VectorStorageDatatype::Float16);
    assert!(wanted(Distance::Cosine, None, hnsw(16, None)));
    assert!(wanted(Distance::Cosine, half, hnsw(16, None)));
    assert!(wanted(Distance::Dot, bytes, hnsw(16, None)));
    // Bytes are not normalized
    assert!(!wanted(Distance::Cosine, bytes, hnsw(16, None)));
    assert!(!wanted(Distance::Euclid, None, hnsw(16, None)));
    // No links for all points, but for those of a tenant; no links at all; no index
    assert!(wanted(Distance::Dot, None, hnsw(0, Some(16))));
    assert!(!wanted(Distance::Dot, None, hnsw(0, None)));
    assert!(!wanted(Distance::Dot, None, hnsw(0, Some(0))));
    assert!(!wanted(Distance::Dot, None, Indexes::Plain {}));
}
