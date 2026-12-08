use std::sync::atomic::AtomicBool;

use common::ambient;
use common::types::{PointOffsetType, ScoreType};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::SearchScratch;
use crate::common::sparse_vector::RemappedSparseVector;
use crate::index::inverted_index::InvertedIndex;
use crate::index::inverted_index::inverted_index_ram_builder::InvertedIndexBuilder;
use crate::index::search_context::SearchContext;
use crate::index::tests::common::{build_index, match_all, random_sparse_vector};

fn query<I: InvertedIndex>(index: &I, query: RemappedSparseVector) {
    let is_stopped = AtomicBool::new(false);
    let _scope = ambient::test_guard();
    let top = 10;
    let mut scratch = SearchScratch::new_for_test();
    let mut search_context =
        SearchContext::new(query.clone(), top, index, &mut scratch, &is_stopped, 1).unwrap();

    let result = search_context.search(&match_all);
    let docs: Vec<_> = result.iter().map(|x| x.idx).collect();
    drop(search_context);

    let mut search_context =
        SearchContext::new(query, top, index, &mut scratch, &is_stopped, 1).unwrap();
    let plain_result = search_context.plain_search(&docs);

    assert_eq!(result, plain_result);
}

/// Run regular search and then palin search and compare the results
#[test]
fn test_search_vs_plain() {
    let count = 1000;
    let density = 32;
    let vocab1 = 32;
    let vocab2 = 512;

    // Expected posting length = count * density / vocab1 / 2 = 1000 * 32 / 32 / 2 = 500
    // Expected posting length = count * density / vocab2 / 2 = 1000 * 32 / 512 / 2 = 62.5

    let index = build_index::<f32>(count, density, vocab1, vocab2);

    let freq_query = RemappedSparseVector {
        indices: vec![1],
        values: vec![1.0],
    };

    let freq_query2 = RemappedSparseVector {
        indices: vec![0, 1, 2],
        values: vec![1.0, 1.0, 1.0],
    };

    let infreq_query = RemappedSparseVector {
        indices: vec![100],
        values: vec![1.0],
    };

    let infreq_query2 = RemappedSparseVector {
        indices: vec![101, 102, 103],
        values: vec![1.0, 1.0, 1.0],
    };

    query(&index.index, freq_query);
    query(&index.index, freq_query2);
    query(&index.index, infreq_query);
    query(&index.index, infreq_query2);
}

/// Search returns the points and scores of a brute force top over the points that share a
/// dimension with the query, for positive, negative, and mixed query weights, with and
/// without a filter.
#[test]
fn test_search_matches_brute_force() {
    let mut rng = StdRng::seed_from_u64(7);
    let points: Vec<_> = (0..30_000)
        .map(|_| {
            let mut vector = random_sparse_vector(&mut rng, 8, 16, 2048);
            vector.sort_by_indices();
            vector
        })
        .collect();
    let index = InvertedIndexBuilder::build_from_iterator(
        points
            .iter()
            .enumerate()
            .map(|(id, vector)| (id as PointOffsetType, vector.clone())),
    );

    let is_stopped = AtomicBool::new(false);
    let _scope = ambient::test_guard();
    let mut scratch = SearchScratch::new_for_test();
    let filters: [fn(PointOffsetType) -> bool; 2] = [match_all, |id| id % 3 != 0];

    for _ in 0..30 {
        let mut query = random_sparse_vector(&mut rng, 4, 16, 2048);
        query.sort_by_indices();
        match rng.random_range(0..3) {
            0 => {}
            1 => query.values.iter_mut().for_each(|value| *value = -*value),
            _ => query.values.iter_mut().for_each(|value| {
                if rng.random_bool(0.5) {
                    *value = -*value;
                }
            }),
        }

        for filter in filters {
            // Score of each point that passes the filter and shares a dimension with the query
            let scores: Vec<Option<ScoreType>> = points
                .iter()
                .enumerate()
                .map(|(id, vector)| {
                    if !filter(id as PointOffsetType) {
                        return None;
                    }
                    query.score(vector).filter(|&score| score != 0.0)
                })
                .collect();
            let mut expected: Vec<ScoreType> = scores.iter().flatten().copied().collect();
            expected.sort_by(|a, b| b.total_cmp(a));

            for top in [1, 10, 31, 32, 100] {
                let result =
                    SearchContext::new(query.clone(), top, &index, &mut scratch, &is_stopped, 1)
                        .unwrap()
                        .search(&filter);
                assert_eq!(result.len(), expected.len().min(top), "top {top}");
                for (point, expected) in result.iter().zip(&expected) {
                    assert!((point.score - expected).abs() < 1e-4, "top {top}");
                    let own_score = scores[point.idx as usize]
                        .unwrap_or_else(|| panic!("point {} must not match", point.idx));
                    assert!((point.score - own_score).abs() < 1e-4, "top {top}");
                }
            }
        }
    }
}
