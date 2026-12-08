//! Whether per-point filter checks read cold field indexes (`memory: cold`).
//!
//! The read planner (`should_pre_filter`) uses it to price a check: on cold storage a check
//! made one at a time waits for a disk round trip, while the index path reads posting
//! lists sequentially and checks its candidates in batches whose reads overlap.

use super::StructPayloadIndexReadView;
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::FieldIndexRead;
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::types::{Condition, Filter, IsEmptyCondition, IsNullCondition, MinShould};
use crate::vector_storage::VectorStorageRead;

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// Whether checking a point against `filter`, nested under `nested_path`, may read a
    /// cold field index.
    ///
    /// Errs on the side of cold: a condition counts as cold if any index of its field is
    /// cold, and a nested condition if any of its fields is, even when the check ends up
    /// reading the payload instead.
    ///
    /// Payload storage isn't considered: payload is on disk by default (`on_disk_payload`),
    /// where it is mostly served from the page cache, and pricing every unindexed check as a
    /// disk read would change plans for most collections.
    pub(super) fn filter_reads_cold(
        &self,
        filter: &Filter,
        nested_path: Option<&JsonPath>,
    ) -> bool {
        let Filter {
            should,
            min_should,
            must,
            must_not,
        } = filter;
        let min_should = min_should.as_ref().map(
            |MinShould {
                 conditions,
                 min_count: _,
             }| conditions,
        );
        [
            should.as_ref(),
            min_should,
            must.as_ref(),
            must_not.as_ref(),
        ]
        .into_iter()
        .flatten()
        .flatten()
        .any(|condition| self.condition_reads_cold(condition, nested_path))
    }

    fn condition_reads_cold(&self, condition: &Condition, nested_path: Option<&JsonPath>) -> bool {
        match condition {
            Condition::Field(field_condition) => {
                self.field_reads_cold(&field_condition.key, nested_path)
            }
            Condition::IsEmpty(IsEmptyCondition { is_empty }) => {
                self.field_reads_cold(&is_empty.key, nested_path)
            }
            Condition::IsNull(IsNullCondition { is_null }) => {
                self.field_reads_cold(&is_null.key, nested_path)
            }
            Condition::Nested(nested) => {
                let full_path = JsonPath::extend_or_new(nested_path, &nested.array_key());
                self.filter_reads_cold(nested.filter(), Some(&full_path))
            }
            Condition::Filter(filter) => self.filter_reads_cold(filter, nested_path),
            // Answered from the id tracker, vector storage presence flags, or point sets
            // held in memory
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => false,
        }
    }

    /// Whether a condition on `key` is checked through a cold field index.
    fn field_reads_cold(&self, key: &JsonPath, nested_path: Option<&JsonPath>) -> bool {
        let full_key = JsonPath::extend_or_new(nested_path, key);
        self.field_indexes
            .get(&full_key)
            .is_some_and(|indexes| indexes.iter().any(F::is_cold))
    }
}
