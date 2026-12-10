// Deprecated storage placement params (`on_disk`) are still handled here for backward compatibility
#![allow(deprecated)]

use std::sync::atomic::AtomicBool;

use common::ambient;
use common::flags::FeatureFlags;
use segment::data_types::index::{KeywordIndexParams, KeywordIndexType};
use segment::data_types::vectors::only_default_vector;
use segment::entry::entry_point::{NonAppendableSegmentEntry, SegmentEntry};
use segment::index::PayloadIndexRead;
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    Condition, Distance, FieldCondition, Filter, HnswGlobalConfig, Match, PayloadFieldSchema,
    PayloadSchemaParams, VectorStorageType,
};
use tempfile::Builder;

/// After a tenant's key is removed from most of its points, the estimate the query planner uses
/// to choose between an exact scan and graph search must still include the real match count.
#[test]
fn test_on_disk_keyword_estimate_after_payload_delete() {
    let num_points: u64 = 1_000;
    let tenants = 10;
    let kept = 10; // of tenant t0's 100 points
    let stopped = AtomicBool::new(false);
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let temp_dir = Builder::new().prefix("segment_temp_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let tenant = JsonPath::new("tenant");

    let mut appendable = build_simple_segment(dir.path(), 4, Distance::Cosine).unwrap();
    for n in 0..num_points {
        appendable
            .upsert_point(n, n.into(), only_default_vector(&[1.0, 0.0, 0.0, 0.0]))
            .unwrap();
        let payload = payload_json! {"tenant": format!("t{}", n % tenants)};
        appendable.set_full_payload(n, n.into(), &payload).unwrap();
    }
    let on_disk =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Keyword(KeywordIndexParams {
            r#type: KeywordIndexType::Keyword,
            is_tenant: None,
            on_disk: Some(true),
            memory: None,
            enable_hnsw: None,
            prefix: None,
            nested: None,
        }));
    appendable
        .create_field_index(num_points, &tenant, Some(&on_disk))
        .unwrap();

    // Mmap vector storage makes the built segment non-appendable, like the optimizer's output.
    let mut config = appendable.segment_config.clone();
    config
        .vector_data
        .values_mut()
        .for_each(|v| v.storage_type = VectorStorageType::Mmap);
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[&appendable], &stopped).unwrap();
    let mut segment: Segment = builder.build_for_test(dir.path());

    let tenant0 = (0..num_points).filter(|n| n % tenants == 0);
    for (i, n) in tenant0.skip(kept).enumerate() {
        segment
            .delete_payload(num_points + 1 + i as u64, n.into(), &tenant)
            .unwrap();
    }

    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        tenant.clone(),
        Match::from("t0".to_string()),
    )));
    let estimate = segment
        .payload_index
        .borrow()
        .with_view(|v| v.estimate_cardinality(&filter))
        .unwrap();
    assert!(
        estimate.min <= kept && kept <= estimate.max,
        "estimate {}..={} for {kept} matching points",
        estimate.min,
        estimate.max,
    );
}
