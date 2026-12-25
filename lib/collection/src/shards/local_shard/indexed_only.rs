use std::collections::HashMap;
use std::time::{Duration, Instant};

use segment::common::BYTES_IN_KB;
use segment::types::VectorNameBuf;
use shard::locked_segment::LockedSegment;
use shard::optimizers::config::DEFAULT_INDEXING_THRESHOLD_KB;

use crate::config::CollectionConfigInternal;
use crate::operations::types::{CollectionError, CollectionResult};

/// Returns the number of vectors which will be excluded from requests with `indexed_only` enabled.
/// Note: For vectors names without any excluded vectors, we return `0` instead of skipping them in the output.
///
/// This effectively counts vectors in large unindexed segments.
///
/// Fails if the segments can't be locked within `timeout`.
pub fn get_index_only_excluded_vectors(
    segment_holder: &[LockedSegment],
    collection_config: &CollectionConfigInternal,
    timeout: Duration,
) -> CollectionResult<HashMap<VectorNameBuf, usize>> {
    let start = Instant::now();
    let indexing_threshold = collection_config
        .optimizer_config
        .indexing_threshold
        .unwrap_or(DEFAULT_INDEXING_THRESHOLD_KB);

    // Threshold in kilobytes below which we allow full-search.
    let search_optimized_threshold_bytes = indexing_threshold.max(collection_config.hnsw_config.full_scan_threshold)
        // convert KB to bytes
        * BYTES_IN_KB;

    let mut index_only_excluded: HashMap<VectorNameBuf, usize> = HashMap::with_capacity(1);

    for segment in segment_holder {
        let segment_guard = segment
            .get()
            .try_read_for(timeout.saturating_sub(start.elapsed()))
            .ok_or_else(|| CollectionError::timeout(timeout, "indexed-only excluded vectors"))?;

        for vector_name in segment_guard.vector_names() {
            let Some(segment_config) = segment_guard.config().vector_data.get(&vector_name) else {
                continue;
            };

            // Filter out only large segments that do not support full-scan, as smaller segments can
            // be searched quickly without using an index and are included in index-only searches.
            let is_excluded = if segment_config.index.is_indexed() {
                false
            } else {
                match segment_guard.available_vectors_size_in_bytes(&vector_name) {
                    Ok(size_bytes) => size_bytes > search_optimized_threshold_bytes,
                    Err(err) => {
                        log::error!("Failed to get vector size from segment: {err}");
                        false
                    }
                }
            };

            let entry = index_only_excluded.entry(vector_name).or_insert(0);
            if is_excluded {
                *entry += segment_guard.available_point_count_without_deferred();
            }
        }
    }

    Ok(index_only_excluded)
}
