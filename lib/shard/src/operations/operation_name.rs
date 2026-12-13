use std::fmt;

use crate::operations::payload_ops::PayloadOps;
use crate::operations::point_ops::PointOperations;
use crate::operations::vector_name_ops::VectorNameOperations;
use crate::operations::vector_ops::VectorOperations;
use crate::operations::{CollectionUpdateOperations, FieldIndexOperations};

impl CollectionUpdateOperations {
    /// A stable, human-readable name for the operation, including its inner variant.
    ///
    /// Used for audit logging and for reporting slow operations during WAL recovery.
    pub fn operation_name(&self) -> &'static str {
        match self {
            CollectionUpdateOperations::PointOperation(op) => match op {
                PointOperations::UpsertPoints(_) => "upsert_points",
                PointOperations::UpsertPointsConditional(_) => "upsert_points_conditional",
                PointOperations::DeletePoints { .. } => "delete_points",
                PointOperations::DeletePointsByFilter(_) => "delete_points_by_filter",
                PointOperations::SyncPoints(_) => "sync_points",
                PointOperations::UpsertPointsRaw(_) => "upsert_points_raw",
                PointOperations::SyncPointsRaw(_) => "sync_points_raw",
            },
            CollectionUpdateOperations::VectorOperation(op) => match op {
                VectorOperations::UpdateVectors(_) => "update_vectors",
                VectorOperations::DeleteVectors(_, _) => "delete_vectors",
                VectorOperations::DeleteVectorsByFilter(_, _) => "delete_vectors_by_filter",
            },
            CollectionUpdateOperations::PayloadOperation(op) => match op {
                PayloadOps::SetPayload(_) => "set_payload",
                PayloadOps::DeletePayload(_) => "delete_payload",
                PayloadOps::ClearPayload { .. } => "clear_payload",
                PayloadOps::ClearPayloadByFilter(_) => "clear_payload_by_filter",
                PayloadOps::OverwritePayload(_) => "overwrite_payload",
            },
            CollectionUpdateOperations::FieldIndexOperation(op) => match op {
                FieldIndexOperations::CreateIndex(_) => "create_field_index",
                FieldIndexOperations::DeleteIndex(_) => "delete_field_index",
            },
            CollectionUpdateOperations::VectorNameOperation(op) => match op {
                VectorNameOperations::CreateVectorName(_) => "create_vector_name",
                VectorNameOperations::DeleteVectorName(_) => "delete_vector_name",
            },
            #[cfg(feature = "staging")]
            CollectionUpdateOperations::StagingOperation(_) => "debug",
        }
    }
}

impl CollectionUpdateOperations {
    /// A short description of the operation that is safe to write to logs and error messages.
    ///
    /// Contains the operation name and the number of affected points, but never point
    /// contents: no vectors, payloads or filter values. Use it instead of `{operation:?}`
    /// wherever the output may end up in logs.
    pub fn log_summary(&self) -> OperationLogSummary<'_> {
        OperationLogSummary { operation: self }
    }
}

/// See [`CollectionUpdateOperations::log_summary`].
pub struct OperationLogSummary<'a> {
    operation: &'a CollectionUpdateOperations,
}

impl fmt::Display for OperationLogSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = self.operation.operation_name();
        match self.operation.point_ids() {
            Some(ids) => write!(f, "{name} ({} point(s))", ids.len()),
            None => write!(f, "{name}"),
        }
    }
}

impl fmt::Debug for OperationLogSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Prints only the [`CollectionUpdateOperations::log_summary`], never point contents.
impl fmt::Debug for CollectionUpdateOperations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.log_summary(), f)
    }
}

#[cfg(test)]
mod tests {
    use segment::json_path::JsonPath;
    use segment::types::{Condition, FieldCondition, Filter, Match, Payload};
    use serde_json::json;

    use crate::operations::payload_ops::{PayloadOps, SetPayloadOp};
    use crate::operations::point_ops::{
        BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
        PointStructRawPersisted,
    };
    use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};

    const SECRET: &str = "very-secret-payload-value";

    fn payload() -> Payload {
        let serde_json::Value::Object(map) = json!({ "key": SECRET }) else {
            unreachable!()
        };
        Payload::from(map)
    }

    #[test]
    fn log_summary_omits_point_contents() {
        let upsert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsBatch(BatchPersisted {
                ids: vec![1.into(), 2.into()],
                vectors: BatchVectorStructPersisted::Single(vec![vec![0.5; 8], vec![0.5; 8]]),
                payloads: Some(vec![Some(payload()), None]),
            }),
        ));
        let summary = upsert.log_summary().to_string();
        assert_eq!(summary, "upsert_points (2 point(s))");

        let set_by_filter =
            CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload: payload(),
                points: None,
                filter: Some(Filter::default()),
                key: None,
            }));
        let summary = set_by_filter.log_summary().to_string();
        assert_eq!(summary, "set_payload");
        assert!(!summary.contains(SECRET));
    }

    #[test]
    fn operation_debug_omits_point_contents() {
        let set_by_filter =
            CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload: payload(),
                points: None,
                filter: Some(Filter::new_must(Condition::Field(
                    FieldCondition::new_match(
                        JsonPath::new("key"),
                        Match::from(SECRET.to_string()),
                    ),
                ))),
                key: None,
            }));
        let debug = format!("{set_by_filter:?}");
        assert_eq!(debug, "set_payload");

        let with_clock_tag = OperationWithClockTag::new(set_by_filter, None);
        let debug = format!("{with_clock_tag:?} {with_clock_tag:#?}");
        assert!(!debug.contains(SECRET), "{debug}");
        assert!(debug.contains("set_payload"), "{debug}");
    }

    #[test]
    fn raw_point_debug_omits_payload_values() {
        let point = PointStructRawPersisted {
            id: 1.into(),
            vectors: Default::default(),
            payload: Some(payload()),
            payload_raw: None,
        };
        let debug = format!("{point:?}");
        assert!(!debug.contains(SECRET), "{debug}");
        assert!(debug.contains("1 key(s)"), "{debug}");
    }

    #[test]
    fn batch_vectors_debug_is_truncated() {
        let vectors =
            BatchVectorStructPersisted::Single(vec![vec![1.0, 2.0, 3.0, 4.0, 12345.0]; 10]);
        let debug = format!("{vectors:?}");
        assert!(!debug.contains("12345"), "{debug}");
        assert!(debug.contains("... x 10"), "{debug}");
    }
}
