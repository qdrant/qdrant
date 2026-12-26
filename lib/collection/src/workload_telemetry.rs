use schemars::JsonSchema;
use segment::common::anonymize::Anonymize;
use segment::telemetry::{SegmentTelemetry, VectorIndexSearchesTelemetry};
use serde::Serialize;

use crate::shards::telemetry::ReplicaSetTelemetry;

/// Segment telemetry of a collection, summed over all segments and vector names on this node.
#[derive(Serialize, Clone, Debug, Default, JsonSchema, Anonymize)]
pub struct CollectionWorkloadTelemetry {
    /// Segments that exist now, not the configured target. Includes temporary segments of running
    /// optimizations.
    #[anonymize(false)]
    pub num_segments: usize,
    #[anonymize(with = round_size)]
    pub num_vectors: usize,
    /// The part of `num_vectors` that is in an HNSW or a sparse index.
    #[anonymize(with = round_size)]
    pub num_indexed_vectors: usize,
    /// Searches of single segments, so one request usually counts multiple times. Restarts with
    /// the node, and loses the searches of a segment when it is optimized.
    pub searches: VectorIndexSearchesTelemetry,
}

impl CollectionWorkloadTelemetry {
    /// Expects telemetry with segments, so of `DetailsLevel::Level4`.
    ///
    /// `None` if there are no local shards, or if one has no segments because it isn't loaded.
    pub fn from_shards(shards: &[ReplicaSetTelemetry]) -> Option<Self> {
        let mut workload = None;
        for shard in shards.iter().filter_map(|shard| shard.local.as_ref()) {
            let segments = shard.segments.as_ref()?;
            let workload = workload.get_or_insert_with(Self::default);
            segments.iter().for_each(|segment| workload.add(segment));
        }
        workload
    }

    fn add(&mut self, segment: &SegmentTelemetry) {
        let info = &segment.info;
        // Indices also count vectors that were deleted since they were built
        let num_indexed_vectors: usize = info
            .vector_data
            .values()
            .map(|vector| vector.num_indexed_vectors.min(vector.num_vectors))
            .sum();
        self.num_segments += 1;
        // Proxy segments subtract their pending deletes from the total only, not per vector name
        self.num_vectors += info.num_vectors;
        self.num_indexed_vectors += num_indexed_vectors.min(info.num_vectors);

        for searches in &segment.vector_index_searches {
            self.searches = add_searches(self.searches.clone(), searches.clone());
        }
    }
}

fn add_searches(
    total: VectorIndexSearchesTelemetry,
    other: VectorIndexSearchesTelemetry,
) -> VectorIndexSearchesTelemetry {
    VectorIndexSearchesTelemetry {
        index_name: None,
        unfiltered_plain: total.unfiltered_plain + other.unfiltered_plain,
        unfiltered_hnsw: total.unfiltered_hnsw + other.unfiltered_hnsw,
        unfiltered_sparse: total.unfiltered_sparse + other.unfiltered_sparse,
        filtered_plain: total.filtered_plain + other.filtered_plain,
        filtered_small_cardinality: total.filtered_small_cardinality
            + other.filtered_small_cardinality,
        filtered_large_cardinality: total.filtered_large_cardinality
            + other.filtered_large_cardinality,
        filtered_acorn: total.filtered_acorn + other.filtered_acorn,
        filtered_exact: total.filtered_exact + other.filtered_exact,
        filtered_sparse: total.filtered_sparse + other.filtered_sparse,
        unfiltered_exact: total.unfiltered_exact + other.unfiltered_exact,
    }
}

/// Round to two significant digits, and to a multiple of 10.
///
/// The default anonymization keeps numbers up to about 30 000 exact.
fn round_size(size: &usize) -> usize {
    let size = *size;
    if size == 0 {
        return 0;
    }
    let step = 10usize.pow(size.ilog10().saturating_sub(1).max(1));
    let steps = size / step + usize::from(size % step >= step / 2);
    steps.max(1).saturating_mul(step)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_size() {
        for (size, expected) in [(0, 0), (1, 10), (15, 20), (995, 1000), (12_345, 12_000)] {
            assert_eq!(round_size(&size), expected, "{size}");
        }
    }
}
