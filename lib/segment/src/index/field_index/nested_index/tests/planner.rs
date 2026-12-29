//! The read planner on per-element indexes held cold (`memory: cold`).

use super::*;
use crate::segment::{FilteredReadPlan, StreamRead};

/// A rare value whose elements cluster on few points, like a label in the frames of a few
/// videos. Converting its element count to points assumes the elements spread randomly,
/// so the estimate is far above the true count. In RAM the planner then streams, which is
/// cheap enough. On a cold index every streamed check is a disk round trip, while the index
/// reads one short posting list, so the planner must take the index.
#[test]
fn cold_nested_index_prefers_index_over_serial_checks() {
    let _scope = ambient::test_guard();
    let num_points = 400u64;
    let num_offers = 50;
    let rare_points = [7u64, 300];

    for memory in [None, Some(Memory::Cold)] {
        let dir = Builder::new().prefix("nested_planner").tempdir().unwrap();
        let mut segment =
            build_simple_segment(&dir.path().join("source"), 2, Distance::Dot).unwrap();
        for id in 0..num_points {
            let shop = if rare_points.contains(&id) {
                "rare".to_string()
            } else {
                format!("common_{}", id % 4)
            };
            let offers = vec![json!({ "shop": shop }); num_offers];
            segment
                .upsert_point(id + 1, id.into(), only_default_vector(&[1.0, 1.0]))
                .unwrap();
            segment
                .set_full_payload(
                    id + 1,
                    id.into(),
                    &serde_json::from_value(json!({ "offers": offers })).unwrap(),
                )
                .unwrap();
        }
        segment
            .create_field_index(
                num_points + 1,
                &JsonPath::from_str("offers[].shop").unwrap(),
                Some(&schema(PayloadSchemaType::Keyword, true, memory)),
            )
            .unwrap();
        // Indexes of sealed segments are opened in their configured memory mode
        let segment = optimize(&segment, &dir.path().join("optimized"));

        let filter: Filter = serde_json::from_value(json!({
            "must": [{"nested": {
                "key": "offers",
                "filter": {"must": [{"key": "shop", "match": {"value": "rare"}}]},
            }}]
        }))
        .unwrap();

        let limit = Some(10);
        let matches = segment
            .read_filtered(
                None,
                limit,
                Some(&filter),
                &AtomicBool::new(false),
                DeferredBehavior::WithDeferred,
            )
            .unwrap();
        let expected: Vec<ExtendedPointId> = rare_points.into_iter().map(Into::into).collect();
        assert_eq!(matches, expected, "{memory:?}");

        segment.with_view(|view| {
            let estimation = view.payload_index.estimate_cardinality(&filter).unwrap();
            // The random-spread assumption: far more than the 2 points that match
            assert!(estimation.exp > 50, "{estimation:?}");
            // The clause counts the points of its condition, not the elements of the index
            let [clause] = estimation.primary_clauses.as_slice() else {
                panic!("{estimation:?}");
            };
            assert_eq!(clause.exp, estimation.exp, "{estimation:?}");

            let cold = memory.is_some_and(|memory| memory.is_cold());
            let filter_io = view.payload_index.filter_io(&filter, &estimation);
            if cold {
                // One cold field per check, one page of its posting list
                let filter_io = filter_io.expect("checks read a cold index");
                assert_eq!(filter_io.reads_per_check, 1, "{filter_io:?}");
                assert_eq!(filter_io.prepare_reads, 1, "{filter_io:?}");
                // The per-element posting list yields exactly the matching points
                assert_eq!(filter_io.index_checks, 0, "{filter_io:?}");

                // A second element condition makes the posting list candidates only
                let candidates_filter: Filter = serde_json::from_value(json!({
                    "must": [{"nested": {
                        "key": "offers",
                        "filter": {
                            "must": [{"key": "shop", "match": {"value": "rare"}}],
                            "must_not": [{"key": "shop", "match": {"value": "common_0"}}],
                        },
                    }}]
                }))
                .unwrap();
                let estimation = view
                    .payload_index
                    .estimate_cardinality(&candidates_filter)
                    .unwrap();
                let filter_io = view
                    .payload_index
                    .filter_io(&candidates_filter, &estimation)
                    .expect("checks read a cold index");
                assert_eq!(
                    filter_io.index_checks,
                    view.payload_index
                        .materialization_cost(&estimation)
                        .unwrap(),
                    "{filter_io:?}",
                );
                assert_ne!(filter_io.index_checks, 0, "{filter_io:?}");
            } else {
                assert_eq!(filter_io, None);
            }
            let pre_filter = view.should_pre_filter(&filter, &estimation, limit);
            assert_eq!(
                pre_filter, cold,
                "{memory:?}: in RAM the planner streams, on cold storage it reads the index: \
                 {estimation:?}",
            );
        });
    }
}

/// A `HasVector` primary clause isn't read through an index: the index path falls back to
/// checking every point, so the planner must price it as a full scan, not as the posting
/// lists of the other primary clauses. With most points matching, a short scroll streams.
#[test]
fn cold_has_vector_should_prices_index_path_as_full_scan() {
    let _scope = ambient::test_guard();
    let num_points = 400u64;
    let rare_points = [7u64, 300];

    let dir = Builder::new()
        .prefix("has_vector_planner")
        .tempdir()
        .unwrap();
    let mut segment = build_simple_segment(&dir.path().join("source"), 2, Distance::Dot).unwrap();
    for id in 0..num_points {
        let shop = if rare_points.contains(&id) {
            "rare".to_string()
        } else {
            format!("common_{}", id % 4)
        };
        segment
            .upsert_point(id + 1, id.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        segment
            .set_full_payload(
                id + 1,
                id.into(),
                &serde_json::from_value(json!({ "shop": shop })).unwrap(),
            )
            .unwrap();
    }
    segment
        .create_field_index(
            num_points + 1,
            &JsonPath::from_str("shop").unwrap(),
            Some(&schema(
                PayloadSchemaType::Keyword,
                false,
                Some(Memory::Cold),
            )),
        )
        .unwrap();
    // Indexes of sealed segments are opened in their configured memory mode
    let segment = optimize(&segment, &dir.path().join("optimized"));

    let filter: Filter = serde_json::from_value(json!({
        "should": [
            {"has_vector": DEFAULT_VECTOR_NAME},
            {"key": "shop", "match": {"value": "rare"}},
        ]
    }))
    .unwrap();

    let limit = Some(10);
    let matches = segment
        .read_filtered(
            None,
            limit,
            Some(&filter),
            &AtomicBool::new(false),
            DeferredBehavior::WithDeferred,
        )
        .unwrap();
    assert_eq!(matches.len(), 10);

    segment.with_view(|view| {
        let estimation = view.payload_index.estimate_cardinality(&filter).unwrap();
        // Both conditions are primary clauses, and together they mean the filter
        assert_eq!(estimation.primary_clauses.len(), 2, "{estimation:?}");

        let filter_io = view
            .payload_index
            .filter_io(&filter, &estimation)
            .expect("checks read a cold index");
        let available = view.id_tracker.available_point_count();
        assert_eq!(filter_io.prepare_reads, 0, "{filter_io:?}");
        assert_eq!(filter_io.index_checks, available, "{filter_io:?}");

        assert!(
            !view.should_pre_filter(&filter, &estimation, limit),
            "a short scroll streams instead of scanning the segment: {estimation:?}",
        );
    });
}

/// The estimate of a clustered nested value is far above its true count, so the planner
/// streams. Once the stream has seen how few points match, it switches to the index instead
/// of walking the rest of the segment. A value the estimate is about right for streams to the
/// end.
#[test]
fn overestimated_stream_falls_back_to_index() {
    let _scope = ambient::test_guard();
    let num_points = 100u64;
    let num_offers = 20;
    let rare_points = [7u64, 60];

    let dir = Builder::new()
        .prefix("nested_stream_fallback")
        .tempdir()
        .unwrap();
    let mut segment = build_simple_segment(&dir.path().join("source"), 2, Distance::Dot).unwrap();
    for id in 0..num_points {
        let shop = if rare_points.contains(&id) {
            "rare".to_string()
        } else {
            format!("common_{}", id % 4)
        };
        let offers = vec![json!({ "shop": shop }); num_offers];
        segment
            .upsert_point(id + 1, id.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        segment
            .set_full_payload(
                id + 1,
                id.into(),
                &serde_json::from_value(json!({ "offers": offers })).unwrap(),
            )
            .unwrap();
    }
    segment
        .create_field_index(
            num_points + 1,
            &JsonPath::from_str("offers[].shop").unwrap(),
            Some(&schema(PayloadSchemaType::Keyword, true, None)),
        )
        .unwrap();
    let segment = optimize(&segment, &dir.path().join("optimized"));

    let shop_filter = |shop: &str| -> Filter {
        serde_json::from_value(json!({
            "must": [{"nested": {
                "key": "offers",
                "filter": {"must": [{"key": "shop", "match": {"value": shop}}]},
            }}]
        }))
        .unwrap()
    };
    let limit = 5;
    let is_stopped = AtomicBool::new(false);

    for (shop, abandoned) in [("rare", true), ("common_1", false)] {
        let filter = shop_filter(shop);
        let expected: Vec<ExtendedPointId> = (0..num_points)
            .filter(|id| {
                if rare_points.contains(id) {
                    shop == "rare"
                } else {
                    shop == format!("common_{}", id % 4)
                }
            })
            .take(limit)
            .map(ExtendedPointId::from)
            .collect();

        let matches = segment
            .read_filtered(
                None,
                Some(limit),
                Some(&filter),
                &is_stopped,
                DeferredBehavior::WithDeferred,
            )
            .unwrap();
        assert_eq!(matches, expected, "{shop}");

        segment.with_view(|view| {
            let estimation = view.payload_index.estimate_cardinality(&filter).unwrap();
            let FilteredReadPlan::Stream {
                fallback: Some(fallback),
                ..
            } = view.plan_filtered_read(&filter, &estimation, Some(limit))
            else {
                panic!("{shop}: the planner streams: {estimation:?}");
            };

            let read = view
                .filtered_read_by_id_stream_with_fallback(
                    None,
                    Some(limit),
                    &filter,
                    Some(&fallback),
                    &is_stopped,
                    DeferredBehavior::WithDeferred,
                )
                .unwrap();
            match read {
                StreamRead::Abandoned { checks } => {
                    assert!(abandoned, "{shop}: {fallback:?} {estimation:?}");
                    // Abandoned long before the end of the segment
                    assert!(
                        checks < num_points as usize / 2,
                        "{shop}: {checks} {fallback:?}"
                    );
                }
                StreamRead::Complete(points) => {
                    assert!(!abandoned, "{shop}: {fallback:?} {estimation:?}");
                    assert_eq!(points, expected, "{shop}");
                }
            }
        });
    }
}
