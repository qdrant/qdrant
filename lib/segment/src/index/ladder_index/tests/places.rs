//! The final records in the order of the leaves.

use super::*;
use crate::index::ladder_index::config::{
    LADDER_POINT_CODES_FILE, LADDER_POINT_RECORDS_FILE, PLACE_BYTES,
};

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

/// A `u32` from the start of every `stride` bytes of a file of the index.
fn first_u32s(segment: &Segment, file: &str, stride: usize) -> Vec<u32> {
    let path = segment.data_path().join("vector_index").join(file);
    let bytes = fs_err::read(path).unwrap();
    let values = bytes.chunks_exact(stride);
    values
        .map(|value| u32::from_le_bytes([value[0], value[1], value[2], value[3]]))
        .collect()
}

/// The final records of a tenant lie together, in the order of its leaf records, and every plan of a
/// filter finds them with their versions.
#[test]
fn final_records_lie_by_tenant_and_leaf() {
    let _knobs = KNOBS.lock();
    let _scope = ambient::test_guard();
    let default_knobs = filter_knobs();
    let mut rng = StdRng::seed_from_u64(79);
    let centers: Vec<Vec<f32>> = (0..CENTERS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();
    let vectors = clustered(&mut rng, POINTS, &centers);
    let queries = clustered(&mut rng, 3, &centers);

    let dirs: [_; 2] =
        std::array::from_fn(|_| Builder::new().prefix("ladder_segments").tempdir().unwrap());
    let built = |dir: usize, tenants: Tenants| {
        with_ladder_enabled(|| build_with(&vectors, dirs[dir].path(), tenants))
    };
    let with_tenants = built(0, Tenants::Owners);
    let without_tenants = built(1, Tenants::None);

    // The runs of points whose records and places ascend together: one for each tenant
    for (segment, blocks) in [(&with_tenants, 11), (&without_tenants, 1)] {
        let config = index_config(segment);
        assert_eq!(config.final_slots, POINTS);
        let places = first_u32s(segment, LADDER_POINT_CODES_FILE, config.point_code_bytes());
        let records = first_u32s(segment, LADDER_POINT_RECORDS_FILE, PLACE_BYTES);
        let mut offsets = vec![usize::MAX; POINTS];
        for (offset, &place) in places.iter().enumerate() {
            offsets[place as usize] = offset;
        }
        assert!(offsets.iter().all(|&offset| offset < POINTS));
        let descents = offsets
            .windows(2)
            .filter(|pair| records[pair[0]] > records[pair[1]]);
        assert_eq!(descents.count(), blocks - 1);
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
    for leaf_bytes in [default_knobs.leaf_bytes, 0] {
        let knobs = LadderFilterKnobs {
            leaf_bytes,
            coverage: default_knobs.coverage,
            check_bytes: default_knobs.check_bytes,
        };
        set_filter_knobs_for_test(knobs);
        for (index, filter) in filters.iter().enumerate() {
            let exact = SearchParams {
                exact: true,
                ..Default::default()
            };
            let mut hits = 0;
            // The offsets of the two are others, and so are the leaves
            for segment in [&with_tenants, &without_tenants] {
                let path = segment.data_path();
                let cold = ColdFs::new(&path);
                let read_only =
                    ReadOnlySegment::<ColdFile>::open(&cold.fs, &path, segment.uuid, None, None)
                        .unwrap();
                for query in &queries {
                    let nearest = search(segment, query, filter.as_ref(), Some(&exact));
                    assert_eq!(nearest.len(), TOP);
                    let found = search(segment, query, filter.as_ref(), None);
                    hits += found.iter().filter(|id| nearest.contains(id)).count();
                    assert_eq!(search(&read_only, query, filter.as_ref(), None), found);
                }
            }
            let recall = hits as f64 / (2 * queries.len() * TOP) as f64;
            println!("{knobs:?}, filter {index}: recall {recall}");
            assert!(recall >= 0.8, "filter {index}: recall {recall}");
        }
    }
    set_filter_knobs_for_test(default_knobs);
}
