//! The final records in the order of the leaves.

use super::*;
use crate::index::ladder_index::env::with_kept_block_bytes;
use crate::index::ladder_index::final_order::{FinalOrder, SortedBlocks};

fn matching(field: &str, value: &str) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(field),
        value.to_owned().into(),
    ))
}

fn index_config(segment: &Segment) -> LadderConfig {
    let path = segment.data_path().join("vector_index");
    LadderConfig::load_universal(
        &common::universal_io::MmapFs,
        &LadderConfig::get_config_path(&path),
    )
    .unwrap()
    .unwrap()
}

/// Whatever the order of the final records, a search finds the same points with the same versions, by
/// every plan of a filter.
#[test]
fn final_records_are_found_in_any_order() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let default_knobs = filter_knobs();
    let mut rng = StdRng::seed_from_u64(79);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 3, &centers);

    // The records of all points together, and of a third of them: more than those of the small owners,
    // less than those of the large one
    let whole = 4 << 20;
    let third = 200 * POINTS / 3;
    let dirs: [_; 4] =
        std::array::from_fn(|_| Builder::new().prefix("ladder_segments").tempdir().unwrap());
    let built = |dir: usize, tenants: Tenants, kept: usize| {
        with_ladder_enabled(|| {
            with_kept_block_bytes(kept, || build_with(&vectors, dirs[dir].path(), tenants))
        })
    };
    let by_offset = built(0, Tenants::Owners, whole);
    let large_sorted = built(1, Tenants::Owners, third);
    let all_sorted = built(2, Tenants::Owners, 0);
    let without_tenants = built(3, Tenants::None, third);

    assert_eq!(index_config(&by_offset).final_order, FinalOrder::Offsets);
    for (segment, blocks, points) in [
        (&large_sorted, 1, POINTS / 3 * 2),
        (&all_sorted, 11, POINTS),
        (&without_tenants, 1, POINTS),
    ] {
        let config = index_config(segment);
        assert_eq!(config.final_order, FinalOrder::Places);
        assert_eq!(config.final_slots, POINTS);
        let path = segment
            .data_path()
            .join("vector_index/ladder_final_blocks.bin");
        let sorted = SortedBlocks::from_bytes(&fs_err::read(path).unwrap(), POINTS).unwrap();
        assert_eq!(sorted.blocks().len(), blocks);
        assert_eq!(
            sorted.blocks().iter().map(|x| x.len()).sum::<usize>(),
            points
        );
    }

    let few: AHashSet<PointIdType> = (0..50).map(|row| point_id(row * 31)).collect();
    let rank = Condition::Field(FieldCondition::new_range(
        JsonPath::new("rank"),
        Range {
            lt: Some(((POINTS / 4) as f64).into()),
            gt: None,
            gte: None,
            lte: None,
        },
    ));
    let filters = [
        None,
        Some(Filter::new_must(matching("owner", "o3"))),
        Some(Filter::new_must(matching("owner", "large"))),
        Some(Filter {
            must: Some(vec![matching("owner", "large"), rank.clone()]),
            should: None,
            min_should: None,
            must_not: None,
        }),
        Some(Filter::new_must(matching("group", "g2"))),
        Some(Filter::new_must(rank)),
        Some(Filter::new_must(Condition::HasId(HasIdCondition::from(
            few,
        )))),
        Some(west_of(0.7)),
    ];
    let knobs_of = |narrow_bytes: usize, leaf_bytes: usize| LadderFilterKnobs {
        narrow_bytes,
        leaf_bytes,
        ..default_knobs
    };
    for knobs in [
        default_knobs,
        knobs_of(0, default_knobs.leaf_bytes),
        knobs_of(0, 0),
    ] {
        set_filter_knobs_for_test(knobs);
        let read_only = |segment: &Segment| {
            let cold = ColdFs::new(&segment.data_path());
            let path = segment.data_path();
            let opened =
                ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None)
                    .unwrap();
            (cold, opened)
        };
        let cold = [&by_offset, &large_sorted, &all_sorted].map(read_only);
        for (index, filter) in filters.iter().enumerate() {
            let exact = SearchParams {
                exact: true,
                ..Default::default()
            };
            let mut hits = 0;
            for query in &queries {
                let nearest = search(&by_offset, query, filter.as_ref(), Some(&exact));
                assert_eq!(nearest.len(), TOP);
                let expected = search(&by_offset, query, filter.as_ref(), None);
                hits += expected.iter().filter(|id| nearest.contains(id)).count();
                for segment in [&large_sorted, &all_sorted] {
                    assert_eq!(search(segment, query, filter.as_ref(), None), expected);
                }
                for (cold, segment) in &cold {
                    let (found, _) = cold.measure(|| search(segment, query, filter.as_ref(), None));
                    assert_eq!(found, expected);
                }
                // The offsets are others here, and so are the leaves
                let nearest = search(&without_tenants, query, filter.as_ref(), Some(&exact));
                let found = search(&without_tenants, query, filter.as_ref(), None);
                hits += found.iter().filter(|id| nearest.contains(id)).count();
            }
            let recall = hits as f64 / (2 * queries.len() * TOP) as f64;
            println!("{knobs:?}, filter {index}: recall {recall}");
            assert!(recall >= 0.8, "filter {index}: recall {recall}");
        }
    }
    set_filter_knobs_for_test(default_knobs);
}
