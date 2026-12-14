//! Prototype of an index-served "exact set match" operator.
//!
//! This is a proof-of-concept used to benchmark an exact array/set match
//! against the current `must` + `values_count` idiom. It is **not** wired into
//! the public `Match` enum, REST, gRPC, or Edge yet — it only implements the
//! core engine algorithm so the two approaches can be compared on equal data.
//!
//! Semantics: a point matches iff the set of distinct indexed values of `key`
//! equals the given set. Evaluation is fully index-served:
//!
//! 1. Intersect the posting lists of every requested value (points that contain
//!    all of them), reusing the same `FieldIndexRead::filter` path as the real
//!    query planner.
//! 2. Keep only points whose distinct `values_count` equals the set size, using
//!    the index's O(1) per-point count instead of reading the JSON payload.

use ahash::AHashSet;
use common::types::PointOffsetType;

use super::StructPayloadIndexReadView;
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::FieldIndexRead;
use crate::payload_storage::PayloadStorageRead;
use crate::types::{FieldCondition, Match, PayloadKeyType, ValueVariants};
use crate::vector_storage::VectorStorageRead;

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// Index-served exact set match: returns the offsets of points whose
    /// distinct values of `key` equal exactly the (deduplicated) `values` set.
    ///
    /// Returns an empty result if `key` is not indexed or `values` is empty.
    pub fn exact_set_match(
        &self,
        key: &PayloadKeyType,
        values: &[ValueVariants],
    ) -> OperationResult<Vec<PointOffsetType>> {
        let Some(field_indexes) = self.field_indexes.get(key) else {
            return Ok(Vec::new());
        };
        if field_indexes.is_empty() || values.is_empty() {
            return Ok(Vec::new());
        }

        // Deduplicate the requested values: set semantics means the target size
        // is the number of distinct values asked for.
        let mut unique_values: Vec<&ValueVariants> = Vec::with_capacity(values.len());
        for value in values {
            if !unique_values.contains(&value) {
                unique_values.push(value);
            }
        }
        let target_count = unique_values.len();

        // 1. Intersect posting lists of all requested values.
        let mut candidates: Option<AHashSet<PointOffsetType>> = None;
        for value in &unique_values {
            let condition =
                FieldCondition::new_match(key.clone(), Match::new_value((*value).clone()));

            let mut postings = None;
            for field_index in field_indexes {
                if let Some(points) = field_index.filter(&condition)? {
                    postings = Some(points);
                    break;
                }
            }

            // A requested value that is not in the index at all means no point
            // can have the exact set: the intersection is empty.
            let Some(postings) = postings else {
                return Ok(Vec::new());
            };

            let set: AHashSet<PointOffsetType> = postings.collect();
            candidates = Some(match candidates.take() {
                None => set,
                Some(prev) => {
                    // Retain membership against the smaller side.
                    let (mut keep, probe) = if prev.len() <= set.len() {
                        (prev, set)
                    } else {
                        (set, prev)
                    };
                    keep.retain(|point| probe.contains(point));
                    keep
                }
            });

            if candidates.as_ref().is_some_and(|set| set.is_empty()) {
                return Ok(Vec::new());
            }
        }

        let candidates = candidates.unwrap_or_default();

        // 2. Keep only points with no extra values, using the index's O(1)
        //    distinct count rather than a payload read.
        let count_index = &field_indexes[0];
        let mut result: Vec<PointOffsetType> = Vec::new();
        for point in candidates {
            if count_index.values_count(point)? == target_count {
                result.push(point);
            }
        }

        result.sort_unstable();
        Ok(result)
    }
}
