//! Driving a shard's payload indexes from an explicit schema, for serverless only.
//!
//! The serverless indexer optimizes copies of segments without their WAL, while the collection's
//! payload indexes can change. These calls give segments exactly the given schema's indexes.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::budget::ResourceBudget;
use common::reason::Reason;
use segment::common::operation_error::{OperationResult, check_process_stopped};
use segment::types::{PayloadFieldSchema, PayloadKeyType};
use shard::optimizers::config::LargeSegmentConfig;
use shard::segment_holder::SegmentId;

use crate::{EdgeLargeSegment, EdgeScope, EdgeShard, Scoped};

#[derive(Clone, Copy)]
enum Conform<'a> {
    Every,
    /// A rebuild's CoW segment, writes or not, and a load's fresh appendable start with their
    /// sources' indexes; `existing` are the segments from before the rebuild.
    AppendablesNewOrEmpty {
        existing: &'a HashSet<SegmentId>,
    },
}

impl EdgeShard {
    /// Like [`optimize_with_budget`](Self::optimize_with_budget), but every segment it builds gets
    /// exactly `payload_schema`'s indexes, not the union of its sources' indexes.
    pub fn optimize_with_payload_schema(
        &self,
        budget: ResourceBudget,
        payload_schema: HashMap<PayloadKeyType, PayloadFieldSchema>,
    ) -> OperationResult<bool> {
        self.with(&EdgeScope::new())
            .optimize_with_payload_schema(budget, payload_schema)
    }

    /// Like [`optimize_with_payload_schema`](Self::optimize_with_payload_schema), and vectors
    /// a new segment holds at least `large_segment`'s threshold of get its params.
    pub fn optimize_with_large_segment(
        &self,
        budget: ResourceBudget,
        payload_schema: HashMap<PayloadKeyType, PayloadFieldSchema>,
        large_segment: EdgeLargeSegment,
    ) -> OperationResult<bool> {
        self.with(&EdgeScope::new()).optimize_with_large_segment(
            budget,
            payload_schema,
            large_segment,
        )
    }

    /// Gives every segment exactly `payload_schema`'s indexes at the segment's own version, so
    /// segments built elsewhere, above this shard's operation numbers, take the change too.
    pub fn conform_payload_schema(
        &self,
        payload_schema: &HashMap<PayloadKeyType, PayloadFieldSchema>,
    ) -> OperationResult<()> {
        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        self.conform_segments(payload_schema, Conform::Every, &AtomicBool::new(false))
    }

    /// Stops between field index operations when `stopped` is set; a field index being built
    /// runs to the end.
    fn conform_segments(
        &self,
        payload_schema: &HashMap<PayloadKeyType, PayloadFieldSchema>,
        which: Conform,
        stopped: &AtomicBool,
    ) -> OperationResult<()> {
        let segments = self.segments.read();
        for (id, segment) in segments.iter() {
            check_process_stopped(stopped)?;
            let segment = segment.get();
            let mut segment = segment.write();
            match which {
                Conform::Every => {}
                Conform::AppendablesNewOrEmpty { existing } => {
                    let populated = segment.available_point_count() > 0;
                    if !segment.is_appendable() || (existing.contains(&id) && populated) {
                        continue;
                    }
                }
            }
            let op_num = segment.version();
            for field in segment.get_indexed_fields().into_keys() {
                if !payload_schema.contains_key(&field) {
                    check_process_stopped(stopped)?;
                    segment.delete_field_index(op_num, &field)?;
                }
            }
            for (field, schema) in payload_schema {
                check_process_stopped(stopped)?;
                segment.create_field_index(op_num, field, Some(schema))?;
            }
        }
        Ok(())
    }
}

impl Scoped<'_, EdgeShard> {
    /// [`EdgeShard::optimize_with_payload_schema`] in this scope, see
    /// [`optimize`](Self::optimize). When cancelled while conforming segments to the schema, some
    /// segments may have only part of it; [`EdgeShard::conform_payload_schema`] completes it.
    pub fn optimize_with_payload_schema(
        &self,
        budget: ResourceBudget,
        payload_schema: HashMap<PayloadKeyType, PayloadFieldSchema>,
    ) -> OperationResult<bool> {
        self.optimize_conforming(budget, payload_schema, None)
    }

    /// [`EdgeShard::optimize_with_large_segment`] in this scope.
    pub fn optimize_with_large_segment(
        &self,
        budget: ResourceBudget,
        payload_schema: HashMap<PayloadKeyType, PayloadFieldSchema>,
        large_segment: EdgeLargeSegment,
    ) -> OperationResult<bool> {
        let large_segment = large_segment.optimizer_config(&self.shard.config())?;
        self.optimize_conforming(budget, payload_schema, Some(large_segment))
    }

    fn optimize_conforming(
        &self,
        budget: ResourceBudget,
        payload_schema: HashMap<PayloadKeyType, PayloadFieldSchema>,
        large_segment: Option<LargeSegmentConfig>,
    ) -> OperationResult<bool> {
        let shard = self.shard;
        let existing: HashSet<SegmentId> = shard.segments.read().iter().map(|(id, _)| id).collect();
        let optimized_any = shard.optimize_with(
            budget,
            Some(payload_schema.clone()),
            large_segment,
            self.scope.is_stopped(),
        )?;

        let _scope = ambient::unmeasured_guard(Reason::EDGE_UNMEASURED);
        shard.conform_segments(
            &payload_schema,
            Conform::AppendablesNewOrEmpty {
                existing: &existing,
            },
            self.scope.is_stopped(),
        )?;
        Ok(optimized_any)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::AtomicBool;

    use segment::common::operation_error::OperationError;
    use segment::json_path::JsonPath;
    use segment::types::{PayloadFieldSchema, PayloadSchemaType};
    use shard::operations::CollectionUpdateOperations::FieldIndexOperation;
    use shard::operations::{CreateIndex, FieldIndexOperations};
    use shard::segment_holder::SegmentId;

    use super::Conform;
    use crate::EdgeShard;
    use crate::test_helpers::{point, test_config, upsert};

    /// A rebuild's CoW segment that took writes still has its sources' indexes.
    #[test]
    fn conforming_after_a_rebuild_reaches_a_new_appendable_with_points() {
        let dir = tempfile::Builder::new()
            .prefix("edge-conform-new")
            .tempdir()
            .unwrap();
        let field: JsonPath = "k".parse().unwrap();
        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        shard
            .update(FieldIndexOperation(FieldIndexOperations::CreateIndex(
                CreateIndex {
                    field_name: field.clone(),
                    field_schema: Some(PayloadFieldSchema::FieldType(PayloadSchemaType::Integer)),
                },
            )))
            .unwrap();
        upsert(&shard, (1..=10).map(point).collect());
        let indexed = |shard: &EdgeShard| {
            shard
                .segments
                .read()
                .iter()
                .map(|(_, segment)| {
                    segment
                        .get()
                        .read()
                        .get_indexed_fields()
                        .contains_key(&field)
                })
                .collect::<Vec<_>>()
        };

        let existing: HashSet<SegmentId> = shard.segments.read().iter().map(|(id, _)| id).collect();
        let conform = |existing: &HashSet<SegmentId>| {
            shard
                .conform_segments(
                    &HashMap::new(),
                    Conform::AppendablesNewOrEmpty { existing },
                    &AtomicBool::new(false),
                )
                .unwrap();
        };
        conform(&existing);
        assert!(indexed(&shard).iter().all(|&indexed| indexed));

        conform(&HashSet::new());
        let indexed = indexed(&shard);
        assert!(
            !indexed.is_empty() && !indexed.contains(&true),
            "{indexed:?}"
        );
    }

    /// A cancelled conform stops before creating any index.
    #[test]
    fn conforming_stops_when_cancelled() {
        let dir = tempfile::Builder::new()
            .prefix("edge-conform-cancel")
            .tempdir()
            .unwrap();
        let field: JsonPath = "k".parse().unwrap();
        let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
        upsert(&shard, (1..=10).map(point).collect());
        let schema = HashMap::from([(
            field.clone(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
        )]);

        let result = shard.conform_segments(&schema, Conform::Every, &AtomicBool::new(true));
        assert!(
            matches!(result, Err(OperationError::Cancelled { .. })),
            "{result:?}"
        );
        assert!(shard.segments.read().iter().all(|(_, segment)| {
            !segment
                .get()
                .read()
                .get_indexed_fields()
                .contains_key(&field)
        }));
    }
}
