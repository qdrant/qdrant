//! Compact workload summary of a collection, for telemetry and the anonymous usage report.
//!
//! Its size is fixed: it doesn't depend on the number of points, shards, segments or named vectors.

use std::time::Instant;

use common::types::{DetailsLevel, TelemetryDetail};
use schemars::JsonSchema;
use segment::common::anonymize::Anonymize;
use segment::common::operation_time_statistics::OperationDurationStatistics;
use segment::telemetry::VectorIndexSearchesTelemetry;
use segment::types::SegmentInfo;
use serde::Serialize;
use shard::locked_segment::LockedSegment;
use shard::segment_holder::locked::LockedSegmentHolder;

use crate::operations::types::{CollectionError, CollectionResult};

/// What a collection holds on this node, and which searches it ran here.
#[derive(Serialize, Clone, Debug, Default, PartialEq, JsonSchema, Anonymize)]
pub struct CollectionWorkloadTelemetry {
    #[anonymize(with = round_size)]
    pub num_points: usize,
    /// Vectors under all vector names, dense and sparse.
    #[anonymize(with = round_size)]
    pub num_vectors: usize,
    /// The part of `num_vectors` that is in an HNSW or a sparse index.
    #[anonymize(with = round_size)]
    pub num_indexed_vectors: usize,
    #[anonymize(with = round_size)]
    pub vectors_size_bytes: usize,
    /// Allocated payload storage, so small payloads are overestimated.
    #[anonymize(with = round_size)]
    pub payloads_size_bytes: usize,
    pub searches: SearchesWorkloadTelemetry,
}

/// Searches by how they were executed. Kinds that never ran are absent.
///
/// These count searches of a single segment, so one request usually counts multiple times. The
/// counters live in the segments: they restart with the node, and are lost when a segment is
/// optimized. So they can go down over time.
// The kinds are the ones of `VectorIndexSearchesTelemetry`. `default` keeps them out of the
// schema's `required` list.
#[derive(Serialize, Clone, Debug, Default, PartialEq, JsonSchema, Anonymize)]
pub struct SearchesWorkloadTelemetry {
    /// Full scan, because there is no index or it wasn't worth using.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub unfiltered_plain: SearchKindTelemetry,
    /// Full scan, because the request asked for an exact search.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub unfiltered_exact: SearchKindTelemetry,
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub unfiltered_hnsw: SearchKindTelemetry,
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub unfiltered_sparse: SearchKindTelemetry,
    /// Scan of the points that match the filter, because there is no vector index.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub filtered_plain: SearchKindTelemetry,
    /// Scan of the points that match the filter, because the request asked for an exact search.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub filtered_exact: SearchKindTelemetry,
    /// Scan of the points that match the filter, because they are too few to use the vector index.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub filtered_small_cardinality: SearchKindTelemetry,
    /// Filtered HNSW search, without ACORN.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub filtered_large_cardinality: SearchKindTelemetry,
    /// Filtered HNSW search, with ACORN.
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub filtered_acorn: SearchKindTelemetry,
    #[serde(default, skip_serializing_if = "SearchKindTelemetry::is_empty")]
    pub filtered_sparse: SearchKindTelemetry,
}

#[derive(Serialize, Clone, Debug, Default, PartialEq, JsonSchema, Anonymize)]
pub struct SearchKindTelemetry {
    pub count: usize,
    #[anonymize(false)]
    pub total_duration_micros: u64,
}

/// Round to two significant digits, and to a multiple of 10.
///
/// The default anonymization of `usize` keeps numbers up to about 30 000 as they are, which would
/// give the exact size of most collections. Anything but zero stays distinguishable from zero.
fn round_size(size: &usize) -> usize {
    let size = *size;
    if size == 0 {
        return 0;
    }
    let step = 10usize.pow(size.ilog10().saturating_sub(1).max(1));
    let steps = size / step + usize::from(size % step >= step / 2);
    steps.max(1).saturating_mul(step)
}

impl CollectionWorkloadTelemetry {
    /// Summarize the segments of all `shards`.
    ///
    /// Blocking. Locks one segment at a time, and only reads counters that segments maintain
    /// anyway. Fails if it isn't done by `deadline`.
    pub(crate) fn collect(
        shards: &[LockedSegmentHolder],
        deadline: Instant,
    ) -> CollectionResult<Self> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        let timeout_error = || CollectionError::timeout(timeout, "workload telemetry");
        let remaining = || deadline.saturating_duration_since(Instant::now());

        let mut workload = Self::default();
        for shard in shards {
            // Don't hold the segment holder while waiting for its segments: an optimization that
            // waits to write to the holder would block all new searches.
            let segments: Vec<LockedSegment> = shard
                .try_read_for(remaining())
                .ok_or_else(timeout_error)?
                .iter()
                .map(|(_id, segment)| segment.clone())
                .collect();

            for segment in segments {
                if remaining().is_zero() {
                    return Err(timeout_error());
                }
                let segment = segment.get();
                let segment = segment
                    .try_read_for(remaining())
                    .ok_or_else(timeout_error)?;

                // `size_info` and not `info`, which may build payload indices
                workload.add_segment(&segment.size_info());

                // Level 1 has the total duration
                let detail = TelemetryDetail::new(DetailsLevel::Level1, false);
                for searches in segment.vector_index_searches(detail) {
                    workload.searches.add_vector_index(searches);
                }
            }
        }
        Ok(workload)
    }

    fn add_segment(&mut self, info: &SegmentInfo) {
        let Self {
            num_points,
            num_vectors,
            num_indexed_vectors,
            vectors_size_bytes,
            payloads_size_bytes,
            searches: _,
        } = self;

        // Indices also count vectors that were deleted since they were built
        let indexed: usize = info
            .vector_data
            .values()
            .map(|vector| vector.num_indexed_vectors.min(vector.num_vectors))
            .sum();

        *num_points += info.num_points;
        *num_vectors += info.num_vectors;
        *num_indexed_vectors += indexed.min(info.num_vectors);
        *vectors_size_bytes += info.vectors_size_bytes;
        *payloads_size_bytes += info.payloads_size_bytes;
    }
}

impl SearchesWorkloadTelemetry {
    fn add_vector_index(&mut self, searches: VectorIndexSearchesTelemetry) {
        let VectorIndexSearchesTelemetry {
            index_name: _,
            unfiltered_plain,
            unfiltered_hnsw,
            unfiltered_sparse,
            filtered_plain,
            filtered_small_cardinality,
            filtered_large_cardinality,
            filtered_acorn,
            filtered_exact,
            filtered_sparse,
            unfiltered_exact,
        } = searches;

        self.unfiltered_plain.add(&unfiltered_plain);
        self.unfiltered_exact.add(&unfiltered_exact);
        self.unfiltered_hnsw.add(&unfiltered_hnsw);
        self.unfiltered_sparse.add(&unfiltered_sparse);
        self.filtered_plain.add(&filtered_plain);
        self.filtered_exact.add(&filtered_exact);
        self.filtered_small_cardinality
            .add(&filtered_small_cardinality);
        self.filtered_large_cardinality
            .add(&filtered_large_cardinality);
        self.filtered_acorn.add(&filtered_acorn);
        self.filtered_sparse.add(&filtered_sparse);
    }
}

impl SearchKindTelemetry {
    fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn add(&mut self, statistics: &OperationDurationStatistics) {
        self.count += statistics.count;
        self.total_duration_micros += statistics.total_duration_micros.unwrap_or(0);
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use common::ambient;
    use segment::data_types::query_context::QueryContext;
    use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector};
    use segment::entry::ReadSegmentEntry;
    use segment::types::{Condition, Filter, HasIdCondition, PointIdType};
    use shard::segment_holder::SegmentHolder;
    use tempfile::Builder;

    use super::*;
    use crate::collection_manager::fixtures::random_segment;

    #[test]
    fn test_round_size() {
        for (size, expected) in [
            (0, 0),
            (1, 10),
            (14, 10),
            (15, 20),
            (99, 100),
            (123, 120),
            (995, 1000),
            (12_345, 12_000),
            (987_654_321, 990_000_000),
        ] {
            assert_eq!(round_size(&size), expected, "{size}");
        }
        round_size(&usize::MAX); // doesn't panic
        // Keeps the order, so indexed vectors can't exceed all vectors
        assert!((0..20_000).map(|size| round_size(&size)).is_sorted());
    }

    /// A shard with `segments` segments of 100 points, each searched twice with a filter and once
    /// without.
    fn shard(path: &Path, segments: usize) -> LockedSegmentHolder {
        let _scope = ambient::test_guard();
        let query = QueryVector::from(vec![1.0; 4]);
        let query_context = QueryContext::default();
        let filter = Filter::new_must(Condition::HasId(HasIdCondition::from(
            std::iter::once(PointIdType::from(1)).collect::<ahash::AHashSet<_>>(),
        )));

        let mut holder = SegmentHolder::default();
        for _ in 0..segments {
            let segment = random_segment(path, 1, 100, 4);
            for filter in [None, Some(&filter), Some(&filter)] {
                segment
                    .search_batch(
                        DEFAULT_VECTOR_NAME,
                        &[&query],
                        &false.into(),
                        &false.into(),
                        filter,
                        5,
                        None,
                        &query_context.get_segment_query_context(),
                    )
                    .unwrap();
            }
            holder.add_new(segment);
        }
        LockedSegmentHolder::new(holder)
    }

    fn soon() -> Instant {
        Instant::now() + Duration::from_millis(50)
    }

    #[test]
    fn test_collect_sums_all_segments() {
        let dir = Builder::new().prefix("workload").tempdir().unwrap();
        let shards = [shard(dir.path(), 2), shard(dir.path(), 1)];
        let deadline = Instant::now() + Duration::from_secs(10);
        let workload = CollectionWorkloadTelemetry::collect(&shards, deadline).unwrap();

        assert_eq!(workload.num_points, 300);
        assert_eq!(workload.num_vectors, 300);
        assert_eq!(workload.num_indexed_vectors, 0);
        assert_eq!(workload.vectors_size_bytes, 300 * 4 * size_of::<f32>());
        assert_eq!(workload.searches.unfiltered_plain.count, 3);
        assert_eq!(workload.searches.filtered_plain.count, 6);
        assert!(workload.searches.unfiltered_hnsw.is_empty());
    }

    #[test]
    fn test_collect_gives_up_on_busy_shard() {
        let dir = Builder::new().prefix("workload").tempdir().unwrap();
        let shards = [shard(dir.path(), 1)];

        let holder_guard = shards[0].write();
        let result = CollectionWorkloadTelemetry::collect(&shards, soon());
        assert!(matches!(result, Err(CollectionError::Timeout { .. })));
        drop(holder_guard);

        let segment = shards[0].read().iter().next().unwrap().1.clone();
        let segment = segment.get();
        let segment_guard = segment.write();
        std::thread::scope(|scope| {
            let collect = scope.spawn(|| {
                CollectionWorkloadTelemetry::collect(
                    &shards,
                    Instant::now() + Duration::from_secs(1),
                )
            });
            std::thread::sleep(Duration::from_millis(100));
            // The holder stays available while waiting for a segment
            drop(shards[0].write());
            assert!(!collect.is_finished());
            assert!(matches!(
                collect.join().unwrap(),
                Err(CollectionError::Timeout { .. }),
            ));
        });
        drop(segment_guard);
    }

    #[test]
    fn test_size_is_bounded() {
        let kind = SearchKindTelemetry {
            count: usize::MAX,
            total_duration_micros: u64::MAX,
        };
        let largest = CollectionWorkloadTelemetry {
            num_points: usize::MAX,
            num_vectors: usize::MAX,
            num_indexed_vectors: usize::MAX,
            vectors_size_bytes: usize::MAX,
            payloads_size_bytes: usize::MAX,
            searches: SearchesWorkloadTelemetry {
                unfiltered_plain: kind.clone(),
                unfiltered_exact: kind.clone(),
                unfiltered_hnsw: kind.clone(),
                unfiltered_sparse: kind.clone(),
                filtered_plain: kind.clone(),
                filtered_exact: kind.clone(),
                filtered_small_cardinality: kind.clone(),
                filtered_large_cardinality: kind.clone(),
                filtered_acorn: kind.clone(),
                filtered_sparse: kind,
            },
        };
        let json = serde_json::to_string(&largest).unwrap();
        assert!(json.len() < 1300, "{} bytes", json.len());
    }
}
