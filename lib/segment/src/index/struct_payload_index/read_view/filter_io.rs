//! Disk IO of evaluating a filter on cold field indexes (`memory: cold`), see [`FilterIo`].
//!
//! The read planner (`should_pre_filter`) uses it to price its two paths: on cold storage a
//! check made one at a time waits for a disk round trip per cold index it reads, while the
//! index path reads posting lists sequentially and checks its candidates in batches whose
//! reads overlap.

use super::StructPayloadIndexReadView;
use super::filtering::primary_clauses_match_filter;
use super::materialization::reads_posting_list;
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::{CardinalityEstimation, FieldIndexRead, PrimaryCondition};
use crate::index::query_optimization::expected_checks::COLD_SERIAL_TO_BATCHED_CHECKS_RATIO;
use crate::index::query_optimization::filter_io::FilterIo;
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::types::{Condition, Filter, IsEmptyCondition, IsNullCondition, MinShould};
use crate::vector_storage::VectorStorageRead;

/// Posting-list entries in one disk page: 4 KiB of `u32` point offsets.
const POSTING_ENTRIES_PER_PAGE: usize = 4096 / size_of::<u32>();

/// Disk round trips to read a posting list of `posting_len` entries sequentially.
fn posting_reads(posting_len: usize) -> usize {
    posting_len.div_ceil(POSTING_ENTRIES_PER_PAGE)
}

/// Disk round trips of checking `checks` points in batches, whose reads overlap.
fn batched_reads(checks: usize) -> usize {
    checks.div_ceil(COLD_SERIAL_TO_BATCHED_CHECKS_RATIO)
}

/// Disk round trips and candidates of reading one primary clause.
struct PrimaryRead {
    reads: usize,
    candidates: usize,
}

impl<'a, P, I, V, F> StructPayloadIndexReadView<'a, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// See [`crate::index::PayloadIndexRead::filter_io`].
    pub(super) fn estimate_filter_io(
        &self,
        filter: &Filter,
        estimation: &CardinalityEstimation,
    ) -> OperationResult<Option<FilterIo>> {
        let mut cold_fields = Vec::new();
        self.collect_cold_fields(filter, None, &mut cold_fields);
        let reads_per_check = cold_fields.len();

        let available = self.available_point_count();
        if reads_per_check == 0 {
            return Ok(None);
        }
        if estimation.primary_clauses.is_empty() {
            // A full scan: every point is checked against the filter
            return Ok(Some(FilterIo {
                prepare_reads: 0,
                reads_per_check,
                index_checks: available,
            }));
        }

        let mut prepare_reads = 0usize;
        let mut candidates = 0usize;
        for clause in &estimation.primary_clauses {
            let PrimaryRead {
                reads,
                candidates: clause_candidates,
            } = self.primary_read(clause, available)?;
            prepare_reads = prepare_reads.saturating_add(reads);
            candidates = candidates.saturating_add(clause_candidates);
        }

        let index_checks = if primary_clauses_match_filter(filter, estimation) {
            0
        } else {
            candidates.min(available)
        };
        Ok(Some(FilterIo {
            prepare_reads,
            reads_per_check,
            index_checks,
        }))
    }

    /// Mirrors [`Self::query_field`]: the first index of the field that answers the
    /// condition reads it.
    fn primary_read(
        &self,
        clause: &PrimaryCondition,
        available: usize,
    ) -> OperationResult<PrimaryRead> {
        let condition = match clause {
            PrimaryCondition::Condition(condition) => condition,
            // Point sets held in memory
            PrimaryCondition::Ids(ids) => {
                return Ok(PrimaryRead {
                    reads: 0,
                    candidates: ids.resolved_point_offsets.len(),
                });
            }
            PrimaryCondition::Points(resolved) => {
                return Ok(PrimaryRead {
                    reads: 0,
                    candidates: resolved.len(),
                });
            }
            // Not read through an index: every point is a candidate
            PrimaryCondition::HasVector(_) => {
                return Ok(PrimaryRead {
                    reads: 0,
                    candidates: available,
                });
            }
        };

        let indexes = self.field_indexes.get(&condition.key);
        for index in indexes.into_iter().flatten() {
            let Some(estimation) = index.estimate_cardinality(condition)? else {
                continue;
            };
            let candidates = estimation.exp;
            let reads = if !index.is_cold() {
                0
            } else if reads_posting_list(condition) {
                // Nested indexes list elements, not points, so this undercounts their pages
                posting_reads(candidates)
            } else {
                // Checked point by point in one batched pass, see `query_field`
                batched_reads(candidates)
            };
            return Ok(PrimaryRead { reads, candidates });
        }
        // No index answers it: the index path falls back to a full scan
        Ok(PrimaryRead {
            reads: 0,
            candidates: available,
        })
    }

    /// Collects the distinct fields, nested under `nested_path`, whose conditions in `filter`
    /// may be checked through a cold field index.
    ///
    /// Errs on the side of cold: a field counts as cold if any of its indexes is, even when the
    /// check ends up reading the payload instead, and every cold field counts, even when a check
    /// stops at an earlier condition.
    ///
    /// Payload storage isn't considered: payload is on disk by default (`on_disk_payload`),
    /// where it is mostly served from the page cache, and pricing every unindexed check as a
    /// disk read would change plans for most collections.
    fn collect_cold_fields(
        &self,
        filter: &Filter,
        nested_path: Option<&JsonPath>,
        cold_fields: &mut Vec<JsonPath>,
    ) {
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
        let conditions = [
            should.as_ref(),
            min_should,
            must.as_ref(),
            must_not.as_ref(),
        ]
        .into_iter()
        .flatten()
        .flatten();
        for condition in conditions {
            self.collect_condition_cold_fields(condition, nested_path, cold_fields);
        }
    }

    fn collect_condition_cold_fields(
        &self,
        condition: &Condition,
        nested_path: Option<&JsonPath>,
        cold_fields: &mut Vec<JsonPath>,
    ) {
        let key = match condition {
            Condition::Field(field_condition) => &field_condition.key,
            Condition::IsEmpty(IsEmptyCondition { is_empty }) => &is_empty.key,
            Condition::IsNull(IsNullCondition { is_null }) => &is_null.key,
            Condition::Nested(nested) => {
                let full_path = JsonPath::extend_or_new(nested_path, &nested.array_key());
                return self.collect_cold_fields(nested.filter(), Some(&full_path), cold_fields);
            }
            Condition::Filter(filter) => {
                return self.collect_cold_fields(filter, nested_path, cold_fields);
            }
            // Answered from the id tracker, vector storage presence flags, or point sets
            // held in memory
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => return,
        };
        let full_key = JsonPath::extend_or_new(nested_path, key);
        let is_cold = self
            .field_indexes
            .get(&full_key)
            .is_some_and(|indexes| indexes.iter().any(F::is_cold));
        if is_cold && !cold_fields.contains(&full_key) {
            cold_fields.push(full_key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_posting_and_batched_reads() {
        assert_eq!(posting_reads(0), 0);
        assert_eq!(posting_reads(1), 1);
        assert_eq!(posting_reads(1024), 1);
        assert_eq!(posting_reads(1025), 2);
        assert_eq!(batched_reads(16), 1);
        assert_eq!(batched_reads(17), 2);
    }
}
